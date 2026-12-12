//! `bedside summary`, `bedside jobs` and `bedside export`.
//!
//! Data comes from the daemon (local socket, or `--host` name/address), which
//! includes the open hour; without a daemon the local chunk files and the
//! WAL (the open hour) are read directly.
use crate::config::Config;
use crate::energy::{self, Params};
use crate::proto::{self, Conn, RFrame, RSeries, resp};
use crate::series::{Threshold, threshold_for, unit_of, unit_suffix};
use crate::store::{self, ChunkReader, QueryResult};
use crate::{elog, json, sys};
use std::fmt::Write as _;
use std::io::{self, Write};

/// Max buckets per series fetched for statistics (percentiles use bucket
/// averages, so they are exact while one bucket holds one sample).
const MAX_BUCKETS: i64 = 50_000;

/// Why there is no history without a daemon in a build without storage.
pub const NO_FILES: &str = "this bedside was built without the storage feature, so it has no files to read without one";

fn bad_args(msg: String) -> io::Error {
    elog!("{msg}");
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

pub struct Source<'a> {
    cfg: &'a Config,
    pub(crate) conn: Option<Conn>,
    #[cfg(feature = "storage")]
    wal: Option<(crate::db::Db, crate::series::Registry)>,
    info: String,
    pub names: Vec<String>,
    pub interval: u32,
    pub label: String,
    /// where the files are read without a daemon: the data directory and
    /// its tiers, or a host's copy in the collector's store
    root: std::path::PathBuf,
    tiers: store::Tiers,
    /// reading a host's collector copy (no agents or jobs there)
    copy: bool,
}

/// The address, token and encryption setting for `--host` (a `[hosts]`
/// name, else an address with none), or the local socket.
fn host_of<'a>(cfg: &'a Config, host: Option<&'a str>) -> (&'a str, &'a str, crate::auth::Encrypt) {
    match host {
        Some(h) => cfg.hosts.iter().find(|x| x.name == h).map_or((h, "", crate::auth::Encrypt::Off), |x| (x.addr.as_str(), x.token.as_str(), x.encrypt)),
        None => (cfg.socket.as_str(), "", crate::auth::Encrypt::Off),
    }
}

impl<'a> Source<'a> {
    pub fn open(cfg: &'a Config, host: Option<&'a str>) -> io::Result<Source<'a>> {
        let (addr, token, enc) = host_of(cfg, host);
        match crate::auth::open(addr, token, enc, 5000) {
            Ok(mut cn) => {
                let mut b = Vec::new();
                proto::simple(&mut b, proto::req::INFO);
                proto::simple(&mut b, proto::req::SUBSCRIBE);
                cn.send(&b)?;
                let info = String::from_utf8_lossy(&cn.await_frame(resp::INFO, proto::ms(5000))?).into_owned();
                let dir = cn.await_frame(resp::DIRECTORY, proto::ms(5000))?;
                // reconnect without the live subscription
                drop(cn);
                let cn = crate::auth::open(addr, token, enc, 5000)?;
                let mut r = crate::codec::Reader::new(&dir);
                let corrupt = |_| io::Error::from(crate::codec::Corrupt);
                r.u32le().map_err(corrupt)?;
                let n = r.u16le().map_err(corrupt)?;
                let mut names = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    names.push(proto::read_str16(&mut r).map_err(corrupt)?.to_string());
                    r.u32le().map_err(corrupt)?;
                }
                let mut s = Source {
                    cfg,
                    conn: Some(cn),
                    #[cfg(feature = "storage")]
                    wal: None,
                    info,
                    names,
                    interval: 1,
                    label: String::new(),
                    root: cfg.data_dir.clone(),
                    tiers: cfg.tiers,
                    copy: false,
                };
                s.interval = remote_interval(s.num("interval"));
                s.label = s.get("host").unwrap_or(addr).to_string();
                Ok(s)
            }
            Err(e) => {
                if let proto::ConnError::Auth(m) = &e {
                    elog!("{addr}: auth failed: {}", proto::why(m));
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "AuthFailed"));
                }
                if let Some(h) = host {
                    #[cfg(feature = "collector")]
                    if let Some(s) = Self::open_copy(cfg, h, &e) {
                        return Ok(s);
                    }
                    let _ = h;
                    elog!("cannot connect to {addr}");
                    return Err(e.into());
                }
                let mut info = format!("baseline_watts={}\npsu_efficiency={}\ncurrency={}\n", cfg.baseline_watts, cfg.psu_efficiency, cfg.currency);
                if let Some(p) = cfg.price_per_kwh {
                    let _ = writeln!(info, "price_per_kwh={p}");
                }
                #[cfg(feature = "storage")]
                let wal = crate::db::Db::read_wal(&cfg.data_dir, cfg.tiers);
                #[cfg(feature = "storage")]
                let names = local_names(&cfg.data_dir, wal.as_ref().map(|(_, r)| r));
                // no files to read: only the agents and jobs answers work
                #[cfg(not(feature = "storage"))]
                let names = Vec::new();
                Ok(Source {
                    cfg,
                    conn: None,
                    #[cfg(feature = "storage")]
                    wal,
                    info,
                    names,
                    interval: cfg.interval,
                    label: format!("{} (files, no daemon)", sys::hostname()),
                    root: cfg.data_dir.clone(),
                    tiers: cfg.tiers,
                    copy: false,
                })
            }
        }
    }

    /// Host `h` did not answer: its copy in the collector's store, when
    /// this machine runs a collector that has one (said on stderr, and in
    /// the label every report prints).
    #[cfg(feature = "collector")]
    fn open_copy(cfg: &'a Config, h: &str, e: &proto::ConnError) -> Option<Source<'a>> {
        if !cfg.collector.on() {
            return None;
        }
        let c = crate::collector::copy::open(&cfg.collector_dir(), h)?;
        let now = sys::now();
        let label = format!("{h} ({})", c.label(now));
        elog!("{h} does not answer ({}); reading the collector's copy (history until {})", proto::conn_why(e), sys::fmt_local(c.until()));
        let mut info = c.info.clone();
        if !info.is_empty() && !info.ends_with('\n') {
            info.push('\n');
        }
        Some(Source {
            cfg,
            conn: None,
            #[cfg(feature = "storage")]
            wal: None,
            names: c.names(),
            interval: c.interval(),
            label,
            tiers: c.tiers(now),
            root: c.dir,
            info,
            copy: true,
        })
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.info.lines().find_map(|l| l.split_once('=').filter(|(k, _)| *k == key).map(|(_, v)| v))
    }

    pub fn num(&self, key: &str) -> Option<f64> {
        self.get(key)?.parse().ok()
    }

    pub fn params(&self) -> Params {
        Params { baseline_watts: self.num("baseline_watts").unwrap_or(30.0), psu_efficiency: self.num("psu_efficiency").unwrap_or(0.9) }
    }

    pub fn query(&mut self, names: &[&str], start: i64, end: i64, step: u32) -> io::Result<RFrame> {
        if let Some(cn) = &mut self.conn {
            let mut b = Vec::new();
            proto::encode_query(&mut b, start, end, step, names);
            cn.send(&b)?;
            let (ty, payload) = cn.await_any(&[resp::RESULT, resp::COMPACT], proto::ms(60_000))?;
            let f = proto::decode_any(ty, &payload)?;
            // callers index series by position: a daemon must answer every name
            if f.series.len() != names.len() {
                return Err(crate::codec::Corrupt.into());
            }
            return Ok(f);
        }
        self.files_readable()?;
        let tier = store::pick_tier(&self.tiers, start, step, sys::now());
        self.query_local_tier(names, start, end, step, &tier)
    }

    fn query_local_tier(&self, names: &[&str], start: i64, end: i64, step: u32, tier: &store::Tier) -> io::Result<RFrame> {
        // the daemon's limits: a huge --since must not allocate gigabytes
        proto::check_query(start, end, step, names).map_err(io::Error::other)?;
        let mut res = QueryResult::new(names, start, end, step, tier.name);
        store::query_files(&self.root, tier, &mut res);
        // the open hour, from the WAL cached when Source was opened
        #[cfg(feature = "storage")]
        if let Some((db, reg)) = &self.wal {
            db.add_open_to_result(reg, &mut res);
        }
        Ok(RFrame::from_result(&res))
    }

    pub fn jobs_json(&mut self, since: i64) -> io::Result<String> {
        self.not_copy("jobs")?;
        if let Some(cn) = &mut self.conn {
            let mut b = Vec::new();
            proto::encode_jobs(&mut b, since);
            return Ok(String::from_utf8_lossy(&cn.request(&b, resp::JOBS, proto::ms(30_000))?).into_owned());
        }
        let mut out = String::from("{\"live\":[],\"done\":[");
        crate::features::jobs_offline_summaries(&self.cfg.data_dir.join("jobs"), since, &mut out);
        out.push_str("]}");
        Ok(out)
    }

    /// The `g` answer (JSON); without a daemon, the per-day table from the
    /// state file.
    pub fn agents_json(&mut self, since: i64, flags: u8) -> io::Result<String> {
        self.not_copy("agents")?;
        let supported = self.get("agents").is_some();
        if let Some(cn) = &mut self.conn {
            if !supported {
                elog!("{}", crate::features::agents_off_msg());
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "NoAgents"));
            }
            let mut b = Vec::new();
            proto::encode_agents(&mut b, since, flags);
            return Ok(String::from_utf8_lossy(&cn.request(&b, resp::AGENTS, proto::ms(30_000))?).into_owned());
        }
        Ok(crate::features::agents_offline_json(&self.cfg.data_dir, sys::now(), since))
    }

    /// Without a daemon the history is in the files, which a build without
    /// storage cannot read: Err (reported) for any metrics query then. The
    /// agents and jobs answers do not need it.
    fn files_readable(&self) -> io::Result<()> {
        if cfg!(feature = "storage") {
            return Ok(());
        }
        elog!("no daemon at {}, and {}", self.cfg.socket, NO_FILES);
        Err(io::Error::new(io::ErrorKind::InvalidInput, "NoDaemon"))
    }

    /// The finest step worth asking for from `start` on: the sampling
    /// interval, or for a collector copy the interval of the tier that
    /// holds `start` (1 or 15 minutes), so that a bucket is never finer
    /// than the data and coverage and energy count whole buckets.
    pub fn step_floor(&self, start: i64) -> u32 {
        if !self.copy {
            return self.interval;
        }
        store::pick_tier(&self.tiers, start, 60, sys::now()).interval.max(self.interval)
    }

    /// A collector copy holds the metrics only.
    pub(crate) fn not_copy(&self, what: &str) -> io::Result<()> {
        if !self.copy {
            return Ok(());
        }
        elog!("{}: the collector keeps no {what}, only the metrics", self.label);
        Err(io::Error::new(io::ErrorKind::NotFound, "NoCopy"))
    }

    fn is_remote(&self) -> bool {
        self.conn.is_some()
    }
}

/// Series names from the WAL and the newest raw chunks (no daemon running).
fn local_names(root: &std::path::Path, wal_reg: Option<&crate::series::Registry>) -> Vec<String> {
    let dir = store::tier_dir(root, "raw");
    let mut list: Vec<String> = Vec::new();
    if let Some(reg) = wal_reg {
        list.extend(reg.list.iter().map(|s| s.name.clone()));
    }
    for &start in store::list_chunks(&dir).iter().rev().take(3) {
        let Ok(data) = store::read_chunk(&dir, start) else { continue };
        let Ok(mut cr) = ChunkReader::open(&data) else { continue };
        while let Ok(Some(e)) = cr.next_entry() {
            if !list.iter().any(|n| *n == e.name) {
                list.push(e.name.to_string());
            }
        }
    }
    list
}

/// The daemon's sampling interval, clamped to 1 s .. 1 day: 0 divided by
/// zero in `summary`, and a huge value is not an interval.
fn remote_interval(v: Option<f64>) -> u32 {
    // f64::max/min ignore NaN
    v.unwrap_or(1.0).max(1.0).min(86400.0) as u32
}

pub fn pick_step(interval: u32, span: i64, cap: i64) -> u32 {
    let interval = interval.max(1);
    let per = span.saturating_add(cap - 1).div_euclid(cap);
    // at most a year per bucket (a span of thousands of years is not data)
    let step = per.clamp(interval as i64, (365 * 86400).max(interval as i64)) as u32;
    // round to a whole multiple of the interval (and of a minute past a minute)
    if step > 60 { step.div_ceil(60) * 60 } else { step.div_ceil(interval) * interval }
}

pub(crate) fn parse_since(arg: Option<&str>, default: &str) -> io::Result<i64> {
    since_at(arg.unwrap_or(default), sys::now()).map_err(bad_args)
}

/// The start `--since TXT` names at `now`: a time in the past. A time at or
/// after `now` leaves nothing to report (and `summary` used to print its
/// coverage as NaN), so it is refused like a malformed one.
fn since_at(txt: &str, now: i64) -> Result<i64, String> {
    match sys::parse_time(txt, now) {
        Some(t) if t < now => Ok(t),
        Some(_) => Err(format!("--since '{txt}' is not in the past: nothing to report")),
        None => Err(format!("bad --since '{txt}' (use 7d, 12h, 30m or YYYY-MM-DD[ HH:MM])")),
    }
}

/// % of the samples expected in `nb` buckets of `step` s at one per
/// `interval` s that `samples` are; 0 for no buckets (never NaN or inf).
fn coverage_pct(samples: f64, step: u32, interval: u32, nb: u64) -> f64 {
    let expected = step as f64 / interval.max(1) as f64 * nb as f64;
    if expected > 0.0 { 100.0 * samples / expected } else { 0.0 }
}

fn json_num(out: &mut String, v: Option<f64>) {
    match v {
        Some(x) if x.is_finite() => {
            let _ = write!(out, "{x:.3}");
        }
        _ => out.push_str("null"),
    }
}

fn wanted(name: &str) -> bool {
    !name.starts_with("c.") // per-core: see cpu
}

fn percentile_idx(len: usize, p: f64) -> usize {
    (p * (len - 1) as f64).round() as usize
}

/// Select (p5, p50, p95) on scaled `i32` values in O(n) via partial integer
/// selection (half the memory and no `f64::total_cmp` bit-mangling).
fn percentiles_5_50_95_i32(vals: &mut [i32]) -> (i32, i32, i32) {
    let len = vals.len();
    if len <= 16 {
        vals.sort_unstable();
        return (vals[percentile_idx(len, 0.05)], vals[percentile_idx(len, 0.50)], vals[percentile_idx(len, 0.95)]);
    }
    let i5 = percentile_idx(len, 0.05);
    let i50 = percentile_idx(len, 0.50);
    let i95 = percentile_idx(len, 0.95);
    let (lo, mid, hi) = vals.select_nth_unstable(i50);
    let p50 = *mid;
    let p5 = if i5 < i50 { *lo.select_nth_unstable(i5).1 } else { p50 };
    let p95 = if i95 > i50 { *hi.select_nth_unstable(i95 - i50 - 1).1 } else { p50 };
    (p5, p50, p95)
}

/// Query `names` in batches sized to fit within `proto::MAX_FRAME`, reducing
/// chunk reads and RPC round-trips by 10-60x compared to one series per query.
fn query_batched(src: &mut Source, names: &[&str], start: i64, end: i64, step: u32, mut on_frame: impl FnMut(RFrame)) -> io::Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let span = end.saturating_sub(start).max(0) as u64;
    let nb = span.div_ceil(step.max(1) as u64);
    let budget = (proto::MAX_FRAME as u64).saturating_sub(4096);
    let mut i = 0;
    while i < names.len() {
        let mut size: u64 = 24;
        let mut j = i;
        while j < names.len() {
            let add = 6 + names[j].len() as u64 + nb * 16;
            if j > i && size + add > budget {
                break;
            }
            size += add;
            j += 1;
        }
        let f = src.query(&names[i..j], start, end, step)?;
        on_frame(f);
        i = j;
    }
    Ok(())
}

/// Convert an `Agg` with `n > 0` to its wire-compatible rounded `i32` average,
/// skipping float division and rounding on the common single-sample bucket.
#[inline]
fn agg_avg_i32(a: &store::Agg) -> i32 {
    if a.n == 1 && a.min == a.max { proto::clamp32(a.min) } else { proto::clamp32((a.sum / a.n as f64).round() as i64) }
}

/// A series' buckets as the reports read them: from a daemon's answer
/// (`RSeries`) or from a local query (`SeriesResult`), so both take the
/// same code.
trait Buckets {
    /// the scale of the raw values (at least 1)
    fn scale(&self) -> u32;
    fn nb(&self) -> usize;
    /// samples in bucket `i` (0 or less: no data)
    fn n(&self, i: usize) -> i32;
    /// raw average and maximum of bucket `i` (one with samples)
    fn avg_max(&self, i: usize) -> (i32, i32);

    /// Real value of bucket `i`'s average, if it has data.
    fn avg(&self, i: usize) -> Option<f64> {
        (self.n(i) > 0).then(|| self.avg_max(i).0 as f64 / self.scale() as f64)
    }

    /// (index, raw average, raw maximum, samples) of each bucket with data.
    fn data(&self) -> impl Iterator<Item = (usize, i32, i32, f64)> + '_ {
        (0..self.nb()).filter_map(move |i| {
            let n = self.n(i);
            (n > 0).then(|| {
                let (avg, max) = self.avg_max(i);
                (i, avg, max, n as f64)
            })
        })
    }
}

impl Buckets for RSeries {
    fn scale(&self) -> u32 {
        self.scale.max(1)
    }
    fn nb(&self) -> usize {
        self.b.len()
    }
    fn n(&self, i: usize) -> i32 {
        self.b.get(i).map_or(0, |b| b.n)
    }
    fn avg_max(&self, i: usize) -> (i32, i32) {
        (self.b[i].avg, self.b[i].max)
    }
}

impl Buckets for store::SeriesResult {
    fn scale(&self) -> u32 {
        self.scale.max(1)
    }
    fn nb(&self) -> usize {
        self.aggs.len()
    }
    fn n(&self, i: usize) -> i32 {
        self.aggs.get(i).map_or(0, |a| a.n.min(i32::MAX as i64) as i32)
    }
    fn avg_max(&self, i: usize) -> (i32, i32) {
        let a = &self.aggs[i];
        (agg_avg_i32(a), proto::clamp32(a.max))
    }
}

/// Slices of `nb` buckets from `start`, at most `slice_nb` each, as (first
/// bucket, count). When the step divides `chunk_secs`, slices are whole
/// chunks and the first one ends at a chunk boundary, so each chunk file on
/// disk is read once.
fn slices(start: i64, nb: usize, step64: i64, slice_nb: usize, chunk_secs: i64) -> Vec<(usize, usize)> {
    let aligned = chunk_secs >= step64 && chunk_secs % step64 == 0;
    let mut slice_nb = slice_nb.max(1).min(nb);
    if slice_nb < nb && aligned {
        let chunk_b = (chunk_secs / step64) as usize;
        if slice_nb >= chunk_b {
            slice_nb = (slice_nb / chunk_b) * chunk_b;
        }
    }
    let mut out = Vec::new();
    let mut i0 = 0usize;
    while i0 < nb {
        let mut cnt = slice_nb.min(nb - i0);
        if i0 == 0 && cnt < nb && aligned {
            let rem_s = start.rem_euclid(chunk_secs);
            if rem_s != 0 {
                let to_boundary = ((chunk_secs - rem_s) / step64) as usize;
                let chunk_b = (chunk_secs / step64) as usize;
                if to_boundary > 0 && to_boundary < cnt {
                    cnt = to_boundary + ((cnt - to_boundary) / chunk_b) * chunk_b;
                }
            }
        }
        out.push((i0, cnt));
        i0 += cnt;
    }
    out
}

/// Time-sliced local file query reusing a single L3-resident `QueryResult` and
/// `FileQuerySession` (zero `RFrame`/`Bucket` conversion, zero repeated chunk reads).
fn query_local_sliced(
    src: &Source,
    names: &[&str],
    start: i64,
    end: i64,
    step: u32,
    max_slice_nb: usize,
    mut on_slice: impl FnMut(&QueryResult) -> io::Result<()>,
) -> io::Result<String> {
    // before the early return below: an empty report is not an answer
    src.files_readable()?;
    let tier = store::pick_tier(&src.tiers, start, step, sys::now());
    let tier_name = tier.name.to_string();
    if names.is_empty() || end <= start {
        return Ok(tier_name);
    }
    let step64 = step.max(1) as i64;
    let nb = (end - start + step64 - 1).div_euclid(step64) as usize;
    let mut session = store::FileQuerySession::new(&src.root, tier, names);
    let mut res = QueryResult::new(names, start, start, step, tier.name);
    for (i0, cnt) in slices(start, nb, step64, max_slice_nb, tier.chunk_secs as i64) {
        let s0 = start + i0 as i64 * step64;
        let s1 = (s0 + cnt as i64 * step64).min(end);
        res.reset(s0, s1);
        session.fill(&mut res);
        #[cfg(feature = "storage")]
        if let Some((db, reg)) = &src.wal {
            db.add_open_to_result(reg, &mut res);
        }
        on_slice(&res)?;
    }
    Ok(tier_name)
}

/// Query all `names` together in time slices that fit within `proto::MAX_FRAME`,
/// aligned to chunk boundaries when possible so every chunk file on disk is read
/// once instead of once per series batch.
///
/// Returns `Ok(true)` if all slices were delivered to `on_slice`, or `Ok(false)`
/// (before calling `on_slice`) if the caller should fall back to `query_batched`.
fn query_time_sliced(
    src: &mut Source,
    names: &[&str],
    start: i64,
    end: i64,
    step: u32,
    mut on_slice: impl FnMut(RFrame) -> io::Result<()>,
) -> io::Result<bool> {
    if names.is_empty() || end <= start {
        return Ok(true);
    }
    let step64 = step.max(1) as i64;
    let nb = (end - start + step64 - 1).div_euclid(step64) as usize;
    let hdr: u64 = 24 + names.iter().map(|n| 6 + n.len() as u64).sum::<u64>();
    let per_bucket = names.len() as u64 * 16;
    let budget = (proto::MAX_FRAME as u64).saturating_sub(4096);
    if hdr + per_bucket > budget {
        return Ok(false);
    }
    let slice_nb = ((budget - hdr) / per_bucket) as usize;
    let chunk_secs: i64 = if step < 60 {
        3600
    } else if step < 900 {
        86400
    } else {
        7 * 86400
    };
    for (i0, cnt) in slices(start, nb, step64, slice_nb, chunk_secs) {
        let s0 = start + i0 as i64 * step64;
        let s1 = (s0 + cnt as i64 * step64).min(end);
        let f = src.query(names, s0, s1, step)?;
        if i0 == 0 && i0 + cnt < nb {
            let safe = f.tier == "raw" || (f.tier == "1m" && step >= 60) || (f.tier == "15m" && step >= 900);
            if !safe {
                return Ok(false);
            }
        }
        on_slice(f)?;
    }
    Ok(true)
}

// ---------------------------------------------------------------- summary

struct Stats {
    name: String,
    unit: &'static str,
    avg: f64,
    p5: f64,
    p50: f64,
    p95: f64,
    max: f64,
    thr: Option<f64>,
    /// % of time above thr
    above: Option<f64>,
}

struct SeriesAccum {
    name: String,
    scale: u32,
    thr: Option<f64>,
    sum: f64,
    n: f64,
    mx_raw: i32,
    above: f64,
    vals: Vec<i32>,
}

impl SeriesAccum {
    fn new(name: String, thresholds: &[Threshold]) -> Self {
        let thr = threshold_for(&name, thresholds);
        SeriesAccum { name, scale: 0, thr, sum: 0.0, n: 0.0, mx_raw: i32::MIN, above: 0.0, vals: Vec::new() }
    }

    fn feed(&mut self, s: &impl Buckets) {
        let s_scale = s.scale();
        for (_, raw_avg, raw_max, w) in s.data() {
            if self.scale == 0 {
                self.scale = s_scale;
            }
            let (avg_raw, max_raw) = if s_scale == self.scale {
                (raw_avg, raw_max)
            } else {
                (store::rescale(raw_avg as i64, s_scale, self.scale) as i32, store::rescale(raw_max as i64, s_scale, self.scale) as i32)
            };
            let scale = self.scale as f64;
            let v = avg_raw as f64 / scale;
            self.vals.push(avg_raw);
            self.sum += v * w;
            self.n += w;
            if max_raw > self.mx_raw {
                self.mx_raw = max_raw;
            }
            if let Some(t) = self.thr
                && v > t
            {
                self.above += w;
            }
        }
    }

    fn finish(mut self) -> Option<Stats> {
        if self.vals.is_empty() {
            return None;
        }
        let scale = self.scale.max(1) as f64;
        let (p5, p50, p95) = percentiles_5_50_95_i32(&mut self.vals);
        Some(Stats {
            unit: unit_suffix(unit_of(&self.name)),
            name: self.name,
            avg: self.sum / self.n,
            p5: p5 as f64 / scale,
            p50: p50 as f64 / scale,
            p95: p95 as f64 / scale,
            max: self.mx_raw as f64 / scale,
            thr: self.thr,
            above: self.thr.map(|_| 100.0 * self.above / self.n),
        })
    }
}

fn compute_stats(s: &RSeries, thresholds: &[Threshold]) -> Option<Stats> {
    let mut acc = SeriesAccum::new(s.name.clone(), thresholds);
    acc.vals.reserve(s.b.len());
    acc.feed(s);
    acc.finish()
}

/// Series used for coding-agent totals (tokens per minute, cost per hour):
/// in, out, cache read, cache write, reasoning, USD.
const AGENT_SERIES: [&str; 6] = ["tok.in", "tok.out", "tok.cache_r", "tok.cache_w", "tok.reason", "tok.cost"];

/// Accumulate one coding-agent rate series into its total over the range.
fn agent_series_total(s: &impl Buckets, k: usize, interval: u32) -> f64 {
    let iv = interval.max(1) as f64;
    let per = if k == 5 { 3600.0 } else { 60.0 };
    let scale = s.scale() as f64;
    s.data().map(|(_, avg, _, w)| (avg as f64 / scale) * w * iv / per).sum()
}

/// Series of the hour-of-day breakdown.
const HOURLY: [&str; 3] = ["cpu", "load1", "mem.used"];

/// Feed a series slice into an hour-of-day `(weighted_sum, weight)` accumulator.
fn feed_by_hour(sum: &mut [(f64, f64); 24], s: &impl Buckets, start: i64, step: u32, hour_of: &dyn Fn(i64) -> u32) {
    let scale = s.scale() as f64;
    for (i, avg, _, w) in s.data() {
        let mid = start + i as i64 * step as i64 + step as i64 / 2;
        let h = (hour_of(mid) % 24) as usize;
        sum[h].0 += (avg as f64 / scale) * w;
        sum[h].1 += w;
    }
}

/// Mean of each local hour of the day (0..23), weighted by samples: bucket
/// `i` covers `[start + i*step, +step)` and counts for the hour its middle
/// falls in. `hour_of` maps a Unix time to its local hour, so DST changes
/// are followed (the repeated hour of a fall-back night gets both, a
/// skipped spring-forward hour nothing). None for buckets over an hour.
fn by_hour(s: &RSeries, start: i64, step: u32, hour_of: &dyn Fn(i64) -> u32) -> Option<[Option<f64>; 24]> {
    if step == 0 || step > 3600 {
        return None;
    }
    let mut sum = [(0.0f64, 0.0f64); 24];
    feed_by_hour(&mut sum, s, start, step, hour_of);
    Some(sum.map(|(v, n)| (n > 0.0).then(|| v / n)))
}

/// Cached local-hour lookup: reuses `localtime_r` across each 15-minute UTC
/// block whenever the local offset is 15-minute aligned (all modern IANA and
/// POSIX zones), falling back to a direct call otherwise.
struct LocalHourCache(std::cell::Cell<(i64, u32, bool)>);

impl LocalHourCache {
    fn new() -> Self {
        Self(std::cell::Cell::new((i64::MIN, 0, false)))
    }
    fn hour(&self, t: i64) -> u32 {
        let q = t.div_euclid(900);
        let (prev_q, prev_h, ok) = self.0.get();
        if ok && q == prev_q {
            return prev_h;
        }
        let tm = sys::local_tm(t);
        let off = (t - q * 900) as u32;
        let aligned = (tm.min % 15) * 60 + tm.sec == off;
        self.0.set((q, tm.hour, aligned));
        tm.hour
    }
}

/// The local hour of a Unix time (on the machine running bedside).
#[cfg(test)]
fn local_hour(t: i64) -> u32 {
    sys::local_tm(t).hour
}

#[derive(Default)]
struct EnergyStats {
    kwh: f64,
    covered_s: f64,
    avg_w: f64,
    idle_w: Option<f64>,
    method: Option<energy::Method>,
}

/// Wall energy over a query's buckets, as `WallPlan` estimates it.
#[derive(Default)]
struct EnergyAcc {
    es: EnergyStats,
    joules: f64,
    ws: Vec<f64>,
}

impl EnergyAcc {
    /// Add buckets `0..nb` of `series`; `inputs` are the plan's series (the
    /// samples of a bucket: the most-covered input).
    fn feed<S: Buckets>(&mut self, plan: &energy::WallPlan, series: &[S], inputs: &[usize], nb: usize, interval: u32, step: u32) {
        for i in 0..nb {
            let Some(wl) = plan.eval(|idx| series[idx].avg(i)) else { continue };
            let n = inputs.iter().map(|&idx| series[idx].n(i)).max().unwrap_or(0);
            if n <= 0 {
                continue;
            }
            self.es.method = Some(wl.method);
            // rollup buckets count samples of the underlying interval
            let covered = (n as f64 * interval as f64).min(step as f64);
            self.joules += wl.w * covered;
            self.es.covered_s += covered;
            self.ws.push(wl.w);
        }
    }

    fn finish(mut self) -> EnergyStats {
        let mut es = self.es;
        es.kwh = self.joules / 3.6e6;
        if es.covered_s > 0.0 {
            es.avg_w = self.joules / es.covered_s;
        }
        if !self.ws.is_empty() {
            let idx5 = percentile_idx(self.ws.len(), 0.05);
            es.idle_w = Some(*self.ws.select_nth_unstable_by(idx5, f64::total_cmp).1);
        }
        es
    }
}

fn compute_energy_from(f: &RFrame, all_names: &[String], params: Params, interval: u32, step: u32) -> EnergyStats {
    if f.series.is_empty() {
        return EnergyStats::default();
    }
    let plan = energy::WallPlan::new(all_names, |nm| f.series.iter().position(|s| s.name == nm), params);
    let inputs: Vec<usize> = (0..f.series.len()).collect();
    let mut acc = EnergyAcc { ws: Vec::with_capacity(f.nb as usize), ..EnergyAcc::default() };
    acc.feed(&plan, &f.series, &inputs, f.nb as usize, interval, step);
    acc.finish()
}

/// What `summary` adds up while the slices of its query arrive.
struct SummaryAcc<'a> {
    accs: Vec<SeriesAccum>,
    cpu_idx: Option<usize>,
    cpu_n: f64,
    nb_total: u64,
    hourly_idxs: [Option<usize>; 3],
    hour_sums: [[(f64, f64); 24]; 3],
    /// positions of AGENT_SERIES (when the host has them)
    agent_idxs: Option<[Option<usize>; 6]>,
    ag_totals: [f64; 6],
    wall_plan: Option<energy::WallPlan>,
    energy_idxs: Vec<usize>,
    energy: EnergyAcc,
    interval: u32,
    step: u32,
    hour_of: &'a dyn Fn(i64) -> u32,
}

impl SummaryAcc<'_> {
    /// One slice: `series` in query order, `nb` buckets of `f_step` from `f_start`.
    fn feed<S: Buckets>(&mut self, series: &[S], f_start: i64, f_step: u32, nb: usize) {
        self.nb_total += nb as u64;
        for (acc, s) in self.accs.iter_mut().zip(series) {
            acc.feed(s);
        }
        if let Some(ci) = self.cpu_idx {
            self.cpu_n += series[ci].data().fold(0.0, |acc, (.., w)| acc + w);
        }
        if f_step > 0 && f_step <= 3600 {
            for (k, idx) in self.hourly_idxs.iter().enumerate() {
                if let Some(si) = idx {
                    feed_by_hour(&mut self.hour_sums[k], &series[*si], f_start, f_step, self.hour_of);
                }
            }
        }
        if let Some(idxs) = &self.agent_idxs {
            for (k, idx) in idxs.iter().enumerate() {
                if let Some(si) = idx {
                    self.ag_totals[k] += agent_series_total(&series[*si], k, self.interval);
                }
            }
        }
        if let Some(plan) = &self.wall_plan {
            self.energy.feed(plan, series, &self.energy_idxs, nb, self.interval, self.step);
        }
    }
}

/// What `bedside summary` reports, before it is formatted.
struct Summary {
    label: String,
    /// the range: `start` is aligned down to a bucket boundary
    start: i64,
    end: i64,
    step: u32,
    tier: String,
    /// % of the range's `cpu` samples recorded (0 without `cpu`)
    coverage: f64,
    stats: Vec<Stats>,
    energy: EnergyStats,
    /// totals of AGENT_SERIES over the range (None: the host records none)
    agents: Option<[f64; 6]>,
    /// mean by local hour of day of the HOURLY series the host has
    hours: Vec<(&'static str, [Option<f64>; 24])>,
    price: Option<f64>,
    currency: String,
}

pub fn summary(cfg: &Config, host: Option<&str>, since: Option<&str>, as_json: bool) -> io::Result<()> {
    let start_raw = parse_since(since, "7d")?;
    let mut src = Source::open(cfg, host)?;
    let now = sys::now();
    let s = compute_summary(&mut src, &cfg.thresholds, start_raw, now)?;
    write_out(&if as_json { summary_json(&s, &cfg.thresholds) } else { summary_text(&s) })
}

/// Statistics of every series from `start_raw` to `now`.
fn compute_summary(src: &mut Source, thresholds: &[Threshold], start_raw: i64, now: i64) -> io::Result<Summary> {
    let step = pick_step(src.step_floor(start_raw), now - start_raw, MAX_BUCKETS);
    let start = start_raw - start_raw.rem_euclid(step as i64);
    let wanted_names: Vec<String> = src.names.iter().filter(|n| wanted(n)).cloned().collect();
    let energy_inputs = energy::inputs(&src.names);
    let has_agents = src.names.iter().any(|n| n == "tok.in");
    let mut query_names: Vec<&str> = wanted_names.iter().map(String::as_str).collect();
    for inp in &energy_inputs {
        if !query_names.contains(&inp.as_str()) {
            query_names.push(inp.as_str());
        }
    }
    if has_agents {
        for &a in &AGENT_SERIES {
            if !query_names.contains(&a) {
                query_names.push(a);
            }
        }
    }
    let interval = src.interval;
    let wanted_count = wanted_names.len();
    let hour_cache = LocalHourCache::new();
    let hour_of = |t: i64| hour_cache.hour(t);
    let params = src.params();
    let all_names = src.names.clone();

    let est_nb = (now.saturating_sub(start).max(0) as u64).div_ceil(step.max(1) as u64).min(MAX_BUCKETS as u64) as usize;
    let accs: Vec<SeriesAccum> = wanted_names
        .iter()
        .map(|n| {
            let mut a = SeriesAccum::new(n.clone(), thresholds);
            a.vals.reserve(est_nb);
            a
        })
        .collect();
    let energy_idxs: Vec<usize> = energy_inputs.iter().filter_map(|e| query_names.iter().position(|&n| n == e)).collect();
    let wall_plan = (!energy_idxs.is_empty()).then(|| energy::WallPlan::new(&all_names, |nm| query_names.iter().position(|&q| q == nm), params));
    let mut acc = SummaryAcc {
        accs,
        cpu_idx: wanted_names.iter().position(|n| n == "cpu"),
        cpu_n: 0.0,
        nb_total: 0,
        hourly_idxs: std::array::from_fn(|k| wanted_names.iter().position(|n| n == HOURLY[k])),
        hour_sums: [[(0.0, 0.0); 24]; 3],
        agent_idxs: has_agents.then(|| std::array::from_fn(|k| query_names.iter().position(|&n| n == AGENT_SERIES[k]))),
        ag_totals: [0.0; 6],
        energy: EnergyAcc { ws: Vec::with_capacity(if wall_plan.is_some() { est_nb } else { 0 }), ..EnergyAcc::default() },
        wall_plan,
        energy_idxs,
        interval,
        step,
        hour_of: &hour_of,
    };

    let mut tier = String::new();
    let sliced = if !src.is_remote() {
        // Keep the reusable QueryResult L3-resident (~4-10 MB) and skip RFrame/Bucket conversion.
        let max_slice = (327_680 / query_names.len().max(1)).clamp(256, 4096);
        tier = query_local_sliced(src, &query_names, start, now, step, max_slice, |res| {
            acc.feed(&res.series, res.start, res.step, res.nb);
            Ok(())
        })?;
        true
    } else {
        query_time_sliced(src, &query_names, start, now, step, |f| {
            acc.feed(&f.series, f.start, f.step, f.nb as usize);
            tier = f.tier;
            Ok(())
        })?
    };

    let (stats, coverage, hours, es) = if sliced {
        let stats: Vec<Stats> = std::mem::take(&mut acc.accs).into_iter().filter_map(SeriesAccum::finish).collect();
        let coverage = if acc.cpu_idx.is_some() { coverage_pct(acc.cpu_n, step, interval, acc.nb_total) } else { 0.0 };
        let mut hours = Vec::new();
        if step > 0 && step <= 3600 {
            for (k, idx) in acc.hourly_idxs.iter().enumerate() {
                if idx.is_some() {
                    hours.push((HOURLY[k], acc.hour_sums[k].map(|(v, n)| (n > 0.0).then(|| v / n))));
                }
            }
        }
        (stats, coverage, hours, std::mem::take(&mut acc.energy).finish())
    } else {
        // Rare fallback: remote daemon query spanning across a retention boundary.
        let mut stats = Vec::with_capacity(wanted_count);
        let mut coverage = 0.0;
        let mut hours: Vec<(&'static str, [Option<f64>; 24])> = Vec::new();
        let mut nb_fb = 0u32;
        let mut energy_series: Vec<Option<RSeries>> = (0..energy_inputs.len()).map(|_| None).collect();
        let mut seen = 0usize;
        query_batched(src, &query_names, start, now, step, |f| {
            tier = f.tier;
            nb_fb = f.nb;
            let f_start = f.start;
            let f_step = f.step;
            for s in f.series {
                let is_wanted = seen < wanted_count;
                seen += 1;
                if is_wanted {
                    if s.name == "cpu" {
                        let n = s.b.iter().filter(|b| b.n > 0).fold(0.0, |acc, b| acc + b.n as f64);
                        coverage = coverage_pct(n, step, interval, nb_fb as u64);
                    }
                    if let Some(st) = compute_stats(&s, thresholds) {
                        stats.push(st);
                    }
                    if let Some(k) = HOURLY.iter().position(|h| *h == s.name)
                        && let Some(hs) = by_hour(&s, f_start, f_step, &hour_of)
                    {
                        hours.push((HOURLY[k], hs));
                    }
                }
                if has_agents && let Some(k) = AGENT_SERIES.iter().position(|a| *a == s.name) {
                    acc.ag_totals[k] = agent_series_total(&s, k, interval);
                }
                if let Some(pos) = energy_inputs.iter().position(|e| e == &s.name) {
                    energy_series[pos] = Some(s);
                }
            }
        })?;
        hours.sort_by_key(|(n, _)| HOURLY.iter().position(|h| h == n));
        let ef = RFrame { start, step, nb: nb_fb, tier: tier.clone(), series: energy_series.into_iter().flatten().collect() };
        let es = compute_energy_from(&ef, &all_names, params, interval, step);
        (stats, coverage, hours, es)
    };
    Ok(Summary {
        label: src.label.clone(),
        start,
        end: now,
        step,
        tier,
        coverage,
        stats,
        energy: es,
        agents: has_agents.then_some(acc.ag_totals),
        hours,
        price: src.num("price_per_kwh"),
        currency: src.get("currency").unwrap_or("$").to_string(),
    })
}

/// `summary --json`: `thresholds` are the [thresholds] entries in effect.
fn summary_json(s: &Summary, thresholds: &[Threshold]) -> String {
    let Summary { label, start, end, step, tier, coverage, stats, energy: es, agents: ag, hours, price, currency: cur } = s;
    let price = *price;
    let mut o = String::new();
    let _ = write!(o, "{{\"host\":{},\"start\":{start},\"end\":{end},\"step\":{step},\"tier\":{},\"coverage_pct\":", json::quote(label), json::quote(tier));
    json_num(&mut o, Some(*coverage));
    o.push_str(",\"series\":[");
    for (i, s) in stats.iter().enumerate() {
        if i > 0 {
            o.push(',');
        }
        let _ = write!(o, "{{\"name\":{},\"unit\":{}", json::quote(&s.name), json::quote(s.unit));
        for (k, v) in [("avg", s.avg), ("p5", s.p5), ("p50", s.p50), ("p95", s.p95), ("max", s.max)] {
            let _ = write!(o, ",\"{k}\":");
            json_num(&mut o, Some(v));
        }
        o.push_str(",\"threshold\":");
        json_num(&mut o, s.thr);
        o.push_str(",\"above_pct\":");
        json_num(&mut o, s.above);
        o.push('}');
    }
    o.push_str("],\"energy\":{\"kwh\":");
    json_num(&mut o, Some(es.kwh));
    o.push_str(",\"avg_w\":");
    json_num(&mut o, Some(es.avg_w));
    o.push_str(",\"covered_s\":");
    json_num(&mut o, Some(es.covered_s));
    o.push_str(",\"cost\":");
    json_num(&mut o, price.map(|p| es.kwh * p));
    let _ = write!(o, ",\"currency\":{},\"idle_w\":", json::quote(cur));
    json_num(&mut o, es.idle_w);
    o.push_str(",\"idle_kwh_year\":");
    json_num(&mut o, es.idle_w.map(|w| w * 8.766));
    o.push_str(",\"idle_cost_year\":");
    json_num(&mut o, es.idle_w.zip(price).map(|(w, p)| w * 8.766 * p));
    let _ = write!(o, ",\"method\":{}}}", json::quote(es.method.map_or("none", |m| m.tag())));
    // coding-agent tokens from the per-minute series (null: none recorded)
    o.push_str(",\"agents\":");
    match &ag {
        Some(a) => {
            let _ = write!(
                o,
                "{{\"tokens\":{:.0},\"in\":{:.0},\"out\":{:.0},\"cache_r\":{:.0},\"cache_w\":{:.0},\"reason\":{:.0},\"cost_usd\":",
                a[0] + a[1] + a[2] + a[3],
                a[0],
                a[1],
                a[2],
                a[3],
                a[4]
            );
            json_num(&mut o, Some(a[5]));
            o.push('}');
        }
        None => o.push_str("null"),
    }
    // local hour of day -> mean, 24 entries each (null = no data)
    o.push_str(",\"by_hour\":{");
    for (k, (name, hs)) in hours.iter().enumerate() {
        if k > 0 {
            o.push(',');
        }
        let _ = write!(o, "{}:[", json::quote(name));
        for (h, v) in hs.iter().enumerate() {
            if h > 0 {
                o.push(',');
            }
            json_num(&mut o, *v);
        }
        o.push(']');
    }
    // the [thresholds] entries in effect (before the built-in defaults)
    o.push_str("},\"thresholds\":[");
    for (k, t) in thresholds.iter().enumerate() {
        if k > 0 {
            o.push(',');
        }
        let _ = write!(o, "{{\"pattern\":{},\"limit\":", json::quote(&t.pattern));
        json_num(&mut o, t.limit);
        o.push('}');
    }
    o.push_str("]}\n");
    o
}

/// `summary` as text.
fn summary_text(s: &Summary) -> String {
    let Summary { label, start, end, step, tier, coverage, stats, energy: es, agents: ag, hours, price, currency: cur } = s;
    let price = *price;
    let mut o = String::new();
    let _ = writeln!(o, "{}  ·  {} → {}  ·  coverage {coverage:.1}%  ·  {tier} tier, {step}s buckets\n", label, sys::fmt_local(*start), sys::fmt_local(*end));
    let _ = writeln!(o, "{:<18} {:>6} {:>9} {:>9} {:>9} {:>9} {:>9}  time above", "series", "unit", "avg", "p5", "p50", "p95", "max");
    for s in stats {
        let above = match (s.above, s.thr) {
            (Some(p), Some(t)) => format!("{p:>5.1}% >{t}"),
            _ => String::new(),
        };
        let _ = writeln!(o, "{:<18} {:>6} {:>9.1} {:>9.1} {:>9.1} {:>9.1} {:>9.1}  {above}", s.name, s.unit, s.avg, s.p5, s.p50, s.p95, s.max);
    }
    o.push('\n');
    match es.method {
        Some(m) => {
            let _ = writeln!(o, "energy   {:.2} kWh over {:.1} h  ·  avg {:.0} W  ·  {}", es.kwh, es.covered_s / 3600.0, es.avg_w, m.text());
            if let Some(p) = price {
                let _ = writeln!(o, "cost     {cur}{:.2} at {cur}{p}/kWh", es.kwh * p);
            }
            if let Some(w) = es.idle_w {
                let _ = write!(o, "idle     floor (p5) {w:.0} W  ·  {:.0} kWh/year", w * 8.766);
                if let Some(p) = price {
                    let _ = write!(o, "  ·  {cur}{:.0}/year", w * 8.766 * p);
                }
                o.push('\n');
            }
        }
        None => o.push_str("energy   no power series recorded\n"),
    }
    if let Some(a) = ag {
        use crate::textfmt::count;
        let _ = writeln!(
            o,
            "agents   {} tokens (in {} · out {} · cache read {} · cache write {})  ·  est. ${:.2}",
            count(a[0] + a[1] + a[2] + a[3]),
            count(a[0]),
            count(a[1]),
            count(a[2]),
            count(a[3]),
            a[5]
        );
    }
    hour_table(&mut o, hours);
    o
}

/// `--metrics a,b,g0.*`: names as given, globs expanded in the host's
/// series order; each series once.
fn expand_metrics(list: &str, names: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for item in list.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        if crate::series::is_glob(item) {
            for n in names.iter().filter(|n| crate::series::glob_match(item.as_bytes(), n.as_bytes())) {
                if !out.contains(n) {
                    out.push(n.clone());
                }
            }
        } else if !out.iter().any(|o| o == item) {
            out.push(item.to_string());
        }
    }
    out
}

/// "by hour of day (local), averages:" and a row per hour with data.
fn hour_table(o: &mut String, hours: &[(&str, [Option<f64>; 24])]) {
    if hours.is_empty() {
        return;
    }
    o.push_str("\nby hour of day (local), averages:\nhour");
    for (name, _) in hours {
        let label = if *name == "mem.used" { "mem.used G" } else { name };
        let _ = write!(o, " {label:>10}");
    }
    o.push('\n');
    for h in 0..24 {
        if hours.iter().all(|(_, hs)| hs[h].is_none()) {
            continue;
        }
        let _ = write!(o, "{h:02}  ");
        for (name, hs) in hours {
            match hs[h] {
                Some(v) if *name == "mem.used" => {
                    let _ = write!(o, " {:>10.1}", v / 1024.0);
                }
                Some(v) if *name == "load1" => {
                    let _ = write!(o, " {:>10.2}", v);
                }
                Some(v) => {
                    let _ = write!(o, " {:>10.1}", v);
                }
                None => {
                    let _ = write!(o, " {:>10}", "-");
                }
            }
        }
        o.push('\n');
    }
}

pub(crate) fn write_out(s: &str) -> io::Result<()> {
    let mut so = io::stdout().lock();
    match so.write_all(s.as_bytes()).and_then(|_| so.flush()) {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        r => r,
    }
}

// ---------------------------------------------------------------- jobs

#[derive(Default)]
struct JobRow {
    key: String,
    count: usize,
    live: usize,
    wall: f64,
    res_core_s: f64,
    used_core_s: f64,
    p95_max: f64,
    mem_peak: f64,
    res_mem: f64,
    vram_peak: f64,
    gpu_s: f64,
    wh: f64,
    last_end: f64,
}

/// Hours up to two days ("47h59m"), then days.
fn dur(s: f64) -> String {
    sys::Dur { s: s.max(0.0) as u64, secs: true, days_from: 2 * 86400 }.to_string()
}

pub fn jobs(cfg: &Config, host: Option<&str>, since: Option<&str>, by: Option<&str>, as_json: bool) -> io::Result<()> {
    let since = parse_since(since, "7d")?;
    let mut src = Source::open(cfg, host)?;
    let text = src.jobs_json(since)?;
    if as_json && by.is_none() {
        return write_out(&format!("{text}\n"));
    }
    let key_field = match by {
        None => None,
        Some(b @ ("label" | "as" | "repo")) => Some(b),
        Some("agent" | "requester") => Some("as"),
        Some(_) => return Err(bad_args("--by takes label, as (requester) or repo".into())),
    };
    // the reply comes from the socket or the network: anything but an
    // object is Corrupt
    let v = json::parse(&text).map_err(|_| io::Error::from(crate::codec::Corrupt))?;
    if !matches!(v, json::Value::Obj(_)) {
        return Err(crate::codec::Corrupt.into());
    }
    let mut rows: Vec<JobRow> = Vec::new();
    let now = sys::now() as f64;
    for part in ["live", "done"] {
        let Some(arr) = v.get(part).and_then(json::Value::as_arr) else { continue };
        for m in arr.iter().filter(|o| matches!(o, json::Value::Obj(_))) {
            let num = |k: &str| m.num_of(k).unwrap_or(0.0);
            let key = m.str_of(key_field.unwrap_or("lease"));
            let idx = match key_field.and_then(|_| rows.iter().position(|r| r.key == key)) {
                Some(i) => i,
                None => {
                    let label = m.str_of("label");
                    let k = if key_field.is_none() && !label.is_empty() { label } else { key };
                    rows.push(JobRow { key: k.to_string(), ..Default::default() });
                    rows.len() - 1
                }
            };
            let r = &mut rows[idx];
            let wall = num("wall");
            r.count += 1;
            if part == "live" {
                r.live += 1;
            }
            r.wall += wall;
            r.res_core_s += num("res_cores") * wall;
            r.used_core_s += num("cores_avg") * wall;
            r.p95_max = r.p95_max.max(num("cores_p95"));
            r.mem_peak = r.mem_peak.max(num("mem_peak"));
            r.res_mem = r.res_mem.max(num("res_mem"));
            r.vram_peak = r.vram_peak.max(num("vram_peak"));
            r.gpu_s += num("gpu_active_s");
            r.wh += num("e_wh");
            r.last_end = r.last_end.max(if m.get("end").is_some() { num("end") } else { now });
        }
    }
    rows.sort_by(|x, y| y.wh.total_cmp(&x.wh));
    let price = src.num("price_per_kwh");
    let cur = src.get("currency").unwrap_or("$").to_string();
    let mut o = String::new();
    if as_json {
        o.push('[');
        for (i, r) in rows.iter().enumerate() {
            if i > 0 {
                o.push(',');
            }
            let _ = write!(
                o,
                "{{\"key\":{},\"jobs\":{},\"live\":{},\"wall_s\":{:.0},\"reserved_core_h\":{:.2},\"used_core_h\":{:.2},\"cores_p95_max\":{:.2},\"mem_peak\":{:.0},\"res_mem\":{:.0},\"vram_peak\":{:.0},\"gpu_active_s\":{:.0},\"wh\":{:.2},\"cost\":",
                json::quote(&r.key),
                r.count,
                r.live,
                r.wall,
                r.res_core_s / 3600.0,
                r.used_core_s / 3600.0,
                r.p95_max,
                r.mem_peak,
                r.res_mem,
                r.vram_peak,
                r.gpu_s,
                r.wh
            );
            json_num(&mut o, price.map(|p| r.wh / 1000.0 * p));
            o.push('}');
        }
        o.push_str("]\n");
        return write_out(&o);
    }
    let _ = writeln!(o, "{}  ·  jobs since {}{}\n", src.label, sys::fmt_local(since), if src.is_remote() { "" } else { " (finished jobs only)" });
    let _ = writeln!(
        o,
        "{:<30} {:>4} {:>8} {:>13} {:>5} {:>15} {:>7} {:>6} {:>9} {:>8}",
        key_field.unwrap_or("job"),
        "n",
        "wall",
        "core-h used/res",
        "p95",
        "mem peak/res",
        "vram",
        "gpu-h",
        "energy",
        "cost"
    );
    for r in &rows {
        job_row(&mut o, r, price, &cur);
    }
    if rows.is_empty() {
        o.push_str(crate::features::jobs_empty_note(&v, src.get("jobs")));
        o.push('\n');
    }
    write_out(&o)
}

/// One line of the `jobs` table.
fn job_row(o: &mut String, r: &JobRow, price: Option<f64>, cur: &str) {
    let key = if r.key.is_empty() { "(none)" } else { sys::str_prefix(&r.key, 30) };
    let mem = format!("{}/{}", sys::human_bytes(r.mem_peak.max(0.0)), if r.res_mem > 0.0 { sys::human_bytes(r.res_mem) } else { "-".into() });
    let _ = writeln!(
        o,
        "{key:<30} {:>4} {:>8} {:>13} {:>5.1} {mem:>15} {:>7} {:>6.1} {:>9} {:>8}{}",
        r.count,
        dur(r.wall),
        format!("{:.1}/{:.1}", r.used_core_s / 3600.0, r.res_core_s / 3600.0),
        r.p95_max,
        if r.vram_peak > 0.0 { sys::human_bytes(r.vram_peak) } else { "-".into() },
        r.gpu_s / 3600.0,
        format!("{:.1}Wh", r.wh),
        price.map_or("-".into(), |p| format!("{cur}{:.4}", r.wh / 1000.0 * p)),
        if r.live > 0 { "  (running)" } else { "" }
    );
}

// ---------------------------------------------------------------- export

const DIGITS2: &[u8; 200] = b"\
0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

#[inline]
fn push_u64(out: &mut Vec<u8>, mut v: u64) {
    if v < 100 {
        if v < 10 {
            out.push(b'0' + v as u8);
        } else {
            let d = (v as usize) * 2;
            out.extend_from_slice(&DIGITS2[d..d + 2]);
        }
        return;
    }
    if v < 10_000 {
        let hi = (v / 100) as usize;
        let lo = (v % 100) as usize;
        if hi < 10 {
            out.push(b'0' + hi as u8);
        } else {
            out.extend_from_slice(&DIGITS2[hi * 2..hi * 2 + 2]);
        }
        out.extend_from_slice(&DIGITS2[lo * 2..lo * 2 + 2]);
        return;
    }
    let mut buf = [0u8; 20];
    let mut i = 20;
    while v >= 100 {
        let d = ((v % 100) as usize) * 2;
        v /= 100;
        i -= 2;
        buf[i] = DIGITS2[d];
        buf[i + 1] = DIGITS2[d + 1];
    }
    if v < 10 {
        i -= 1;
        buf[i] = b'0' + v as u8;
    } else {
        let d = (v as usize) * 2;
        i -= 2;
        buf[i] = DIGITS2[d];
        buf[i + 1] = DIGITS2[d + 1];
    }
    out.extend_from_slice(&buf[i..]);
}

#[inline]
fn push_i64(out: &mut Vec<u8>, v: i64) {
    if v < 0 {
        out.push(b'-');
        push_u64(out, v.unsigned_abs());
    } else {
        push_u64(out, v as u64);
    }
}

/// Format `(v as f64) / (scale as f64)` byte-identically to Rust's `f64`
/// `Display`, without invoking `std::fmt` for the standard power-of-10 scales.
#[inline]
fn push_scaled(out: &mut Vec<u8>, v: i32, scale: u32) {
    match scale {
        1 => push_i64(out, v as i64),
        10 => {
            if v == 0 {
                out.push(b'0');
                return;
            }
            if v < 0 {
                out.push(b'-');
            }
            let a = v.unsigned_abs() as u64;
            let int = a / 10;
            let frac = a % 10;
            push_u64(out, int);
            if frac != 0 {
                out.push(b'.');
                out.push(b'0' + frac as u8);
            }
        }
        100 | 1000 => {
            if v == 0 {
                out.push(b'0');
                return;
            }
            if v < 0 {
                out.push(b'-');
            }
            let a = v.unsigned_abs() as u64;
            let s = scale as u64;
            let int = a / s;
            let mut frac = a % s;
            push_u64(out, int);
            if frac == 0 {
                return;
            }
            out.push(b'.');
            let mut width = if scale == 100 { 2usize } else { 3usize };
            while frac.is_multiple_of(10) {
                frac /= 10;
                width -= 1;
            }
            let mut fb = [b'0'; 3];
            let mut f = frac;
            for k in (0..width).rev() {
                fb[k] = b'0' + (f % 10) as u8;
                f /= 10;
            }
            out.extend_from_slice(&fb[..width]);
        }
        _ => {
            let _ = write!(out, "{}", v as f64 / scale.max(1) as f64);
        }
    }
}

#[inline]
fn push_2d(out: &mut Vec<u8>, v: u32) {
    out.push(b'0' + ((v / 10) % 10) as u8);
    out.push(b'0' + (v % 10) as u8);
}

#[inline]
fn push_4d(out: &mut Vec<u8>, v: i32) {
    if !(0..=9999).contains(&v) {
        let _ = write!(out, "{v:04}");
        return;
    }
    let u = v as u32;
    out.push(b'0' + (u / 1000) as u8);
    out.push(b'0' + ((u / 100) % 10) as u8);
    out.push(b'0' + ((u / 10) % 10) as u8);
    out.push(b'0' + (u % 10) as u8);
}

/// Copy a slice's bucket averages into `slab` (series-major, `snb` per
/// series; `proto::NONE` without data) and their scales into `scales`;
/// `has_row[i]` is set when one of the first `n_export` series has data.
fn fill_slab<S: Buckets>(series: &[S], snb: usize, n_export: usize, slab: &mut Vec<i32>, scales: &mut [u32], has_row: &mut Vec<u8>) {
    slab.resize(series.len() * snb, proto::NONE);
    has_row.clear();
    has_row.resize(snb, 0);
    for (si, s) in series.iter().enumerate() {
        scales[si] = s.scale();
        let dst = &mut slab[si * snb..(si + 1) * snb];
        for (i, d) in dst.iter_mut().enumerate().take(s.nb()) {
            if s.n(i) > 0 {
                *d = s.avg_max(i).0;
                if si < n_export {
                    has_row[i] = 1;
                }
            } else {
                *d = proto::NONE;
            }
        }
    }
}

pub fn export_csv(
    cfg: &Config,
    host: Option<&str>,
    since: Option<&str>,
    until: Option<&str>,
    step_arg: Option<&str>,
    metrics: Option<&str>,
    with_wall: bool,
) -> io::Result<()> {
    let start_raw = parse_since(since, "1d")?;
    let end = match until {
        Some(u) => sys::parse_time(u, sys::now()).ok_or_else(|| bad_args(format!("bad --until '{u}' (use 7d, 12h, 30m or YYYY-MM-DD[ HH:MM])")))?,
        None => sys::now(),
    };
    // the store cannot hold times outside ±2^62 s; refusing them here keeps
    // the bucket arithmetic below from overflowing
    if !sys::sane_time(start_raw) || !sys::sane_time(end) {
        return Err(bad_args("--since or --until is out of range".into()));
    }
    if end <= start_raw {
        return Err(bad_args("--until must be later than --since".into()));
    }
    let mut src = Source::open(cfg, host)?;
    let plan = export_plan(&src.names, src.step_floor(start_raw), start_raw, end, step_arg, metrics, with_wall)?;
    let params = src.params();
    let mut so = io::stdout().lock();
    let r = export_rows(&mut src, &plan, params, &mut |b| so.write_all(b)).and_then(|_| so.flush());
    match r {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        r => r,
    }
}

/// What `bedside export` writes: the bucket grid and the columns.
#[derive(Debug, PartialEq)]
struct ExportPlan {
    /// the first bucket (aligned down to `step`), and the end of the range
    start: i64,
    end: i64,
    step: u32,
    nb: usize,
    /// the exported columns
    names: Vec<String>,
    /// the series the wall estimate reads (empty without `--wall`)
    energy_inputs: Vec<String>,
    /// `names`, then the energy inputs not among them
    query_names: Vec<String>,
    /// a `wall_w` column: `--wall` and the host has power inputs
    has_wall: bool,
}

/// The export of `[start_raw, end)` from a host with series `all_names`
/// sampled every `interval` s: a `--step` (at least the interval, and at
/// most 200 000 rows) and the columns.
fn export_plan(
    all_names: &[String],
    interval: u32,
    start_raw: i64,
    end: i64,
    step_arg: Option<&str>,
    metrics: Option<&str>,
    with_wall: bool,
) -> io::Result<ExportPlan> {
    let span = end - start_raw;
    let mut step = match step_arg {
        Some(s) => {
            let bad = || bad_args(format!("bad --step '{s}' (use a duration such as 10s, 1m or 1h)"));
            let v = sys::parse_duration(s).ok_or_else(bad)?;
            u32::try_from(v).map_err(|_| bad())?.max(1)
        }
        None => pick_step(interval, span, 200_000),
    };
    step = step.max(interval);
    if span / step as i64 > 200_000 {
        step = pick_step(interval, span, 200_000);
    }
    let start = start_raw - start_raw.rem_euclid(step as i64);
    // before the columns are allocated (daemon or not)
    proto::check_query::<&str>(start, end, step, &[]).map_err(io::Error::other)?;
    let names: Vec<String> = match metrics {
        // names, or globs (`g0.*`, `stall.*`) over the series the host has
        Some(list) => expand_metrics(list, all_names),
        None => all_names.iter().filter(|n| wanted(n)).cloned().collect(),
    };
    let nb = (end - start + step as i64 - 1).div_euclid(step as i64) as usize;
    let energy_inputs = if with_wall { energy::inputs(all_names) } else { Vec::new() };
    let has_wall = with_wall && !energy_inputs.is_empty();
    let mut query_names = names.clone();
    for inp in &energy_inputs {
        if !query_names.contains(inp) {
            query_names.push(inp.clone());
        }
    }
    Ok(ExportPlan { start, end, step, nb, names, energy_inputs, query_names, has_wall })
}

/// The CSV text of `plan`, handed to `sink` in pieces of about 64 KiB.
fn export_rows(src: &mut Source, plan: &ExportPlan, params: Params, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<()> {
    let ExportPlan { start, end, step, nb, ref names, ref energy_inputs, ref query_names, has_wall } = *plan;
    let query_names: Vec<&str> = query_names.iter().map(String::as_str).collect();
    let n_export = names.len();
    let all_names = src.names.clone();
    let wall_plan = has_wall.then(|| energy::WallPlan::new(&all_names, |nm| query_names.iter().position(|&q| q == nm), params));

    let mut out: Vec<u8> = Vec::with_capacity(128 * 1024);
    let mut cached_min: i64 = i64::MIN;
    let mut min_prefix = Vec::with_capacity(20);
    let mut min_ok = false;

    let mut write_ts = |out: &mut Vec<u8>, t: i64| {
        let min_key = t.div_euclid(60);
        let sec = (t - min_key * 60) as u32;
        if min_key != cached_min || !min_ok {
            let tm = sys::local_tm(t);
            min_prefix.clear();
            push_4d(&mut min_prefix, tm.year);
            min_prefix.push(b'-');
            push_2d(&mut min_prefix, tm.mon);
            min_prefix.push(b'-');
            push_2d(&mut min_prefix, tm.mday);
            min_prefix.push(b'T');
            push_2d(&mut min_prefix, tm.hour);
            min_prefix.push(b':');
            push_2d(&mut min_prefix, tm.min);
            min_prefix.push(b':');
            cached_min = min_key;
            min_ok = tm.sec == sec;
            out.extend_from_slice(&min_prefix);
            push_2d(out, tm.sec);
        } else {
            out.extend_from_slice(&min_prefix);
            push_2d(out, sec);
        }
        out.push(b',');
        push_i64(out, t);
    };

    out.extend_from_slice(b"time,unix");
    for n in names {
        out.push(b',');
        out.extend_from_slice(n.as_bytes());
    }
    if has_wall {
        out.extend_from_slice(b",wall_w");
    }
    out.push(b'\n');

    // Compact L3-resident 4-byte i32 slab (n_query x slice_nb) + per-row presence
    // bitmap so the CSV row loop avoids 16-byte Bucket/32-byte Agg cache strides.
    let mut slab: Vec<i32> = Vec::new();
    let mut scales: Vec<u32> = vec![1; query_names.len()];
    let mut has_row: Vec<u8> = Vec::new();

    let emit_slab = |so: &mut dyn FnMut(&[u8]) -> io::Result<()>,
                     out: &mut Vec<u8>,
                     write_ts: &mut dyn FnMut(&mut Vec<u8>, i64),
                     slab: &[i32],
                     scales: &[u32],
                     has_row: &[u8],
                     slice_start: i64,
                     slice_step: i64,
                     snb: usize|
     -> io::Result<()> {
        for (i, &present) in has_row.iter().enumerate().take(snb) {
            if present == 0 {
                continue;
            }
            out.reserve(n_export * 12 + 64);
            write_ts(out, slice_start + i as i64 * slice_step);
            for si in 0..n_export {
                out.push(b',');
                let v = slab[si * snb + i];
                if v != proto::NONE {
                    push_scaled(out, v, scales[si]);
                }
            }
            if let Some(plan) = &wall_plan {
                out.push(b',');
                if let Some(w) = plan.eval(|idx| {
                    let v = slab[idx * snb + i];
                    (v != proto::NONE).then(|| v as f64 / scales[idx] as f64)
                }) {
                    let _ = write!(out, "{:.1}", w.w);
                }
            }
            out.push(b'\n');
            if out.len() >= 65536 {
                so(out)?;
                out.clear();
            }
        }
        Ok(())
    };

    let sliced = if !src.is_remote() {
        // 1 chunk (3600 buckets = ~10 MB QueryResult + 1.3 MB i32 slab) stays L3-resident.
        let max_slice = (327_680 / query_names.len().max(1)).clamp(256, 3600);
        query_local_sliced(src, &query_names, start, end, step, max_slice, |res| {
            let snb = res.nb;
            if snb == 0 || n_export == 0 {
                return Ok(());
            }
            fill_slab(&res.series, snb, n_export, &mut slab, &mut scales, &mut has_row);
            emit_slab(sink, &mut out, &mut write_ts, &slab, &scales, &has_row, res.start, res.step as i64, snb)
        })?;
        true
    } else {
        query_time_sliced(src, &query_names, start, end, step, |f| {
            let snb = f.nb as usize;
            if snb == 0 || n_export == 0 {
                return Ok(());
            }
            fill_slab(&f.series, snb, n_export, &mut slab, &mut scales, &mut has_row);
            emit_slab(sink, &mut out, &mut write_ts, &slab, &scales, &has_row, f.start, f.step as i64, snb)
        })?
    };

    if !sliced {
        // Rare fallback: remote daemon query spanning across a retention boundary.
        let mut cols: Vec<(u32, Vec<i32>)> = Vec::with_capacity(n_export);
        let mut wall_series_cols: Vec<Option<(u32, Vec<i32>)>> = (0..energy_inputs.len()).map(|_| None).collect();
        let mut seen = 0usize;
        query_batched(src, &query_names, start, end, step, |f| {
            for s in f.series {
                let scale = s.scale.max(1);
                let mut col = vec![proto::NONE; nb];
                for (dst, bk) in col.iter_mut().zip(&s.b) {
                    if bk.n > 0 {
                        *dst = bk.avg;
                    }
                }
                if let Some(pos) = energy_inputs.iter().position(|e| e == &s.name) {
                    if seen < n_export {
                        wall_series_cols[pos] = Some((scale, col.clone()));
                    } else {
                        wall_series_cols[pos] = Some((scale, col));
                        seen += 1;
                        continue;
                    }
                }
                if seen < n_export {
                    cols.push((scale, col));
                }
                seen += 1;
            }
        })?;
        let fb_wall = has_wall.then(|| energy::WallPlan::new(&all_names, |nm| energy_inputs.iter().position(|e| e == nm), params));
        for i in 0..nb {
            if cols.iter().all(|(_, c)| c[i] == proto::NONE) {
                continue;
            }
            let t = start + i as i64 * step as i64;
            write_ts(&mut out, t);
            for (scale, c) in &cols {
                out.push(b',');
                let v = c[i];
                if v != proto::NONE {
                    push_scaled(&mut out, v, *scale);
                }
            }
            if let Some(plan) = &fb_wall {
                out.push(b',');
                if let Some(w) = plan.eval(|idx| {
                    let (sc, v) = wall_series_cols[idx].as_ref()?;
                    let x = v[i];
                    (x != proto::NONE).then(|| x as f64 / *sc as f64)
                }) {
                    let _ = write!(out, "{:.1}", w.w);
                }
            }
            out.push(b'\n');
            if out.len() >= 65536 {
                sink(&out)?;
                out.clear();
            }
        }
    }
    if !out.is_empty() {
        sink(&out)?;
    }
    Ok(())
}

// ---------------------------------------------------------------- ports

/// `bedside ports`: the listening TCP and UDP sockets and their processes,
/// from the daemon (`t`), or read here when no daemon runs.
pub fn ports(cfg: &Config, host: Option<&str>, as_json: bool) -> io::Result<()> {
    let l = listening(cfg, host)?;
    let text = if as_json { ports_json(&l) } else { ports_table(&l) };
    write_out(&text)
}

fn listening(cfg: &Config, host: Option<&str>) -> io::Result<proto::listening::Listening> {
    let (addr, token, enc) = host_of(cfg, host);
    match crate::auth::open(addr, token, enc, 5000) {
        Ok(mut cn) => {
            let mut b = Vec::new();
            proto::simple(&mut b, proto::req::LISTENING);
            match cn.request(&b, resp::LISTENING, proto::ms(30_000)) {
                Ok(p) => Ok(proto::listening::parse(&p)?),
                Err(proto::ConnError::Server(e)) if e.name() == proto::err::UNKNOWN_REQUEST => {
                    elog!("{addr}: the daemon is older than the listening-sockets request; upgrade bedside there");
                    Err(io::Error::new(io::ErrorKind::Unsupported, "UnknownRequest"))
                }
                Err(e) => Err(e.into()),
            }
        }
        Err(proto::ConnError::Auth(m)) => {
            elog!("{addr}: auth failed: {}", proto::why(&m));
            Err(io::Error::new(io::ErrorKind::InvalidInput, "AuthFailed"))
        }
        Err(e) if host.is_some() => {
            elog!("cannot connect to {addr}");
            Err(e.into())
        }
        // no daemon here: read them ourselves
        Err(_) => crate::listening::Collector::new().collect(true).map_err(io::Error::other),
    }
}

fn ports_table(l: &proto::listening::Listening) -> String {
    let rows: Vec<[String; 6]> = l
        .listeners
        .iter()
        .map(|r| {
            let n = |v: Option<u32>| v.map_or("-".to_string(), |v| v.to_string());
            // from another host's daemon too: no terminal escapes
            let name = if r.name.is_empty() { "-".to_string() } else { crate::procs::no_controls(r.name.clone(), '?') };
            let args = crate::procs::no_controls(r.args.clone().unwrap_or_default(), ' ');
            [r.proto.name().to_string(), r.addr.to_string(), r.port.to_string(), n(r.pid), name, args]
        })
        .collect();
    let head = ["PROTO", "ADDRESS", "PORT", "PID", "PROCESS", "COMMAND"];
    let mut w = head.map(str::len);
    for r in &rows {
        for (i, c) in r.iter().enumerate().take(5) {
            w[i] = w[i].max(c.chars().count());
        }
    }
    let mut o = String::new();
    let line = |o: &mut String, cells: [&str; 6]| {
        for (i, c) in cells.iter().enumerate().take(5) {
            // numbers right-aligned
            if i == 2 || i == 3 {
                let _ = write!(o, "{c:>width$}  ", width = w[i]);
            } else {
                let _ = write!(o, "{c:<width$}  ", width = w[i]);
            }
        }
        o.push_str(cells[5]);
        let end = o.trim_end().len();
        o.truncate(end);
        o.push('\n');
    };
    line(&mut o, head);
    for r in &rows {
        line(&mut o, [&r[0], &r[1], &r[2], &r[3], &r[4], &r[5]]);
    }
    if l.more > 0 {
        let _ = writeln!(o, "({} more not shown)", l.more);
    }
    if !l.complete {
        // the host's OS, from where its list came, not this build's
        let mac = matches!(l.source.as_str(), "libproc" | "helper");
        let _ = writeln!(
            o,
            "({} processes of other users could not be read: their sockets {}; run the daemon as root{} to see them)",
            l.unreadable,
            if mac { "are missing" } else { "show no process" },
            if l.source == "libproc" { " or install the macOS helper" } else { "" }
        );
    }
    o
}

fn ports_json(l: &proto::listening::Listening) -> String {
    let mut o = format!("{{\"t\":{},\"complete\":{},\"unreadable\":{},\"more\":{},\"source\":", l.time, l.complete, l.unreadable, l.more);
    json::write_str(&mut o, &l.source);
    o.push_str(",\"listening\":[");
    let n = |v: Option<u32>| v.map_or("null".to_string(), |v| v.to_string());
    for (i, r) in l.listeners.iter().enumerate() {
        if i > 0 {
            o.push(',');
        }
        let _ = write!(
            o,
            "{{\"proto\":\"{}\",\"addr\":\"{}\",\"port\":{},\"pid\":{},\"ppid\":{},\"uid\":{},\"name\":",
            r.proto.name(),
            r.addr,
            r.port,
            n(r.pid),
            n(r.ppid),
            n(r.uid)
        );
        json::write_str(&mut o, &r.name);
        o.push_str(",\"args\":");
        match &r.args {
            Some(a) => json::write_str(&mut o, a),
            None => o.push_str("null"),
        }
        o.push('}');
    }
    o.push_str("]}\n");
    o
}

#[cfg(test)]
mod ports_tests {
    use super::*;

    /// Names and command lines lose their control characters; the note
    /// follows the host's OS (its source), not this build's.
    #[test]
    fn ports_table_is_safe_and_names_the_hosts_limits() {
        let mut l = proto::listening::Listening::default();
        let mut r = proto::listening::Listener::new(proto::listening::Proto::Tcp, "::1".parse().unwrap(), 80);
        r.name = "ev\u{1b}[2Jil".into();
        r.args = Some("x\u{9b}31m y".into());
        l.listeners.push(r);
        l.complete = false;
        l.unreadable = 3;
        l.source = "procfs".into();
        let t = ports_table(&l);
        assert!(!t.contains('\u{1b}') && !t.contains('\u{9b}'), "{t:?}");
        assert!(t.contains("show no process") && !t.contains("helper"), "{t}");
        l.source = "libproc".into();
        let t = ports_table(&l);
        assert!(t.contains("are missing") && t.contains("macOS helper"), "{t}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pick_step_rules() {
        assert_eq!(pick_step(1, 3600, 50_000), 1);
        assert_eq!(pick_step(1, 7 * 86400, 50_000), 13);
        assert_eq!(pick_step(1, 60 * 86400, 50_000), 120);
        assert_eq!(pick_step(2, 3 * 86400, 100_000), 4);
    }
    #[test]
    fn durations_and_truncate() {
        assert_eq!(dur(65.0), "1m05s");
        assert_eq!(dur(7200.0), "2h00m");
        assert_eq!(dur(90000.0), "25h00m");
        assert_eq!(dur(3.0 * 86400.0), "3d00h");
        assert_eq!(sys::str_prefix("héllo", 2), "h");
    }
    #[test]
    fn remote_interval_and_huge_spans_saturate() {
        assert_eq!(remote_interval(None), 1);
        assert_eq!(remote_interval(Some(0.0)), 1);
        assert_eq!(remote_interval(Some(-5.0)), 1);
        assert_eq!(remote_interval(Some(f64::NAN)), 1);
        assert_eq!(remote_interval(Some(1e30)), 86400);
        assert_eq!(remote_interval(Some(f64::INFINITY)), 86400);
        assert_eq!(remote_interval(Some(2.0)), 2);
        // regression: span + cap - 1 overflowed
        assert_eq!(pick_step(1, i64::MAX, 50_000), 365 * 86400);
        assert_eq!(dur(-1e300), "0m00s");
        assert_eq!(dur(f64::NAN), "0m00s");
    }
    #[test]
    fn jobs_table_row() {
        let r = JobRow {
            key: "steer-collect".into(),
            count: 1,
            used_core_s: 0.1 * 3600.0,
            res_core_s: 0.25 * 3600.0,
            p95_max: 0.25,
            wh: 0.25,
            ..Default::default()
        };
        let mut o = String::new();
        job_row(&mut o, &r, Some(0.125), "$");
        assert!(o.contains(" 0.1/0.2 "), "{o}");
        assert!(o.contains("  0.2 "), "{o}");
        assert!(o.contains("0.2Wh"), "{o}");
    }

    fn series_of(name: &str, scale: u32, vals: &[Option<i32>]) -> RSeries {
        let b = vals
            .iter()
            .map(|v| match v {
                Some(x) => proto::Bucket { n: 1, min: *x, avg: *x, max: *x },
                None => proto::Bucket { n: 0, min: proto::NONE, avg: proto::NONE, max: proto::NONE },
            })
            .collect();
        RSeries { name: name.into(), scale, b }
    }

    /// America/New_York in 2026 without a tz database: EST (UTC-5), EDT
    /// (UTC-4) from 2026-03-08 07:00 UTC to 2026-11-01 06:00 UTC.
    const SPRING: i64 = 1_772_953_200;
    const FALL: i64 = 1_793_512_800;
    fn ny_hour(t: i64) -> u32 {
        let off = if (SPRING..FALL).contains(&t) { -4 * 3600 } else { -5 * 3600 };
        ((t + off).rem_euclid(86400) / 3600) as u32
    }

    #[test]
    fn hour_of_day_means_are_weighted_and_follow_dst() {
        // 15-minute buckets from 2026-03-08 00:00 EST across spring forward:
        // local 00, 01, then 03 (02:00 does not exist that night)
        let start = SPRING - 2 * 3600;
        let vals: Vec<Option<i32>> = (0..12).map(|i| Some(i / 4 * 100 + 10)).collect();
        let hs = by_hour(&series_of("cpu", 10, &vals), start, 900, &ny_hour).unwrap();
        assert_eq!((hs[0], hs[1], hs[2], hs[3]), (Some(1.0), Some(11.0), None, Some(21.0)));
        // fall back: 01:00-02:00 local happens twice and both count for 01
        let start = FALL - 2 * 3600; // 00:00 EDT
        let vals: Vec<Option<i32>> = (0..3).map(|i| Some((i + 1) * 10)).collect();
        let hs = by_hour(&series_of("load1", 100, &vals), start, 3600, &ny_hour).unwrap();
        assert_eq!(hs[0], Some(0.1));
        assert_eq!(hs[1], Some(0.25), "01 EDT (0.2) and 01 EST (0.3)");
        assert_eq!(hs[2], None);
        // weights: n samples per bucket; missing buckets are skipped
        let mut s = series_of("mem.used", 1, &[Some(1000), Some(4000), None]);
        s.b[1].n = 3;
        let hs = by_hour(&s, SPRING + 3600 * 5, 60, &ny_hour).unwrap();
        assert_eq!(hs[ny_hour(SPRING + 3600 * 5) as usize], Some(3250.0));
        // buckets wider than an hour cannot be split by hour
        assert!(by_hour(&s, 0, 7200, &ny_hour).is_none());
    }

    /// The real conversion (localtime_r) across both 2026 New York changes,
    /// run in a child process with a POSIX TZ rule (no tz database needed,
    /// and this process's own TZ is left alone).
    #[test]
    fn local_hour_follows_the_tz_rules() {
        if std::env::var_os("BEDSIDE_TZ_CHILD").is_some() {
            let cache = LocalHourCache::new();
            for t in (SPRING - 6 * 3600..SPRING + 6 * 3600).chain(FALL - 6 * 3600..FALL + 6 * 3600).step_by(300) {
                assert_eq!(local_hour(t), ny_hour(t), "t={t}");
                assert_eq!(cache.hour(t), ny_hour(t), "cached t={t}");
            }
            return;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "report::tests::local_hour_follows_the_tz_rules", "--test-threads=1"])
            .env("BEDSIDE_TZ_CHILD", "1")
            .env("TZ", "EST5EDT,M3.2.0,M11.1.0")
            .output()
            .unwrap();
        assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(String::from_utf8_lossy(&out.stdout).contains("1 passed"));
    }

    #[test]
    fn export_metrics_expand_globs() {
        let names: Vec<String> = ["cpu", "stall.io", "g0.t", "stall.mem", "g0.pw"].iter().map(|s| s.to_string()).collect();
        assert_eq!(expand_metrics("cpu,stall.*", &names), ["cpu", "stall.io", "stall.mem"]);
        assert_eq!(expand_metrics("g0.*, g0.t,nope", &names), ["g0.t", "g0.pw", "nope"]);
        assert!(expand_metrics("x*", &names).is_empty());
    }

    #[test]
    fn hour_table_prints_hours_with_data() {
        let mut cpu = [None; 24];
        cpu[3] = Some(41.25);
        let mut mem = [None; 24];
        mem[3] = Some(2048.0);
        mem[17] = Some(1024.0);
        let mut o = String::new();
        hour_table(&mut o, &[("cpu", cpu), ("mem.used", mem)]);
        assert_eq!(o, "\nby hour of day (local), averages:\nhour        cpu mem.used G\n03         41.2        2.0\n17            -        1.0\n");
    }

    #[test]
    fn scaled_csv_matches_f64_display() {
        let mut buf = Vec::new();
        for scale in [1u32, 10, 100, 1000, 7] {
            for v in [0, 1, -1, 5, -5, 10, -10, 15, -15, 100, -100, 105, -105, 150, 999, 1000, -1000, 123456, -987654, i32::MAX, i32::MIN + 1] {
                buf.clear();
                push_scaled(&mut buf, v, scale);
                let got = std::str::from_utf8(&buf).unwrap();
                let want = format!("{}", v as f64 / scale as f64);
                assert_eq!(got, want, "v={v} scale={scale}");
            }
        }
    }

    /// An hour of 1 s samples, sealed into chunk files, read without a
    /// daemon: `cpu` 20 % for half an hour, then 60 % with its last six
    /// minutes missing; a 100 W plug; 60 input tokens a minute at $2 an
    /// hour; a per-core series. Returns the data dir and the hour.
    #[cfg(feature = "storage")]
    fn hour_of_data() -> (crate::store::TmpDir, i64) {
        use crate::codec::MISSING;
        use crate::db::Db;
        let data = crate::store::TmpDir::new("report");
        let hour = (sys::now() / 3600 - 3) * 3600;
        let mut reg = crate::series::Registry::new();
        let mut db = Db::new(&data.0, store::Tiers::default()).unwrap();
        db.quiet = true;
        db.recover(&mut reg, hour).unwrap();
        for (n, scale) in [("cpu", 10), ("c.0", 10), ("p.wall", 1), ("tok.in", 1), ("tok.cost", 100)] {
            reg.add(n, scale);
        }
        // the append past the hour seals it
        for t in hour..hour + 3600 + 10 {
            let off = t - hour;
            let cpu = if off < 1800 {
                200
            } else if off < 3240 {
                600
            } else {
                MISSING
            };
            db.append(&mut reg, t, &[cpu, 5, 100, 60, 200]).unwrap();
        }
        db.close();
        (data, hour)
    }

    fn local_cfg(data: &std::path::Path) -> Config {
        Config { data_dir: data.to_path_buf(), socket: data.join("no-daemon").to_string_lossy().into_owned(), interval: 1, ..Config::default() }
    }

    /// Without storage and without a daemon there is no history to read:
    /// `summary` and `export` fail (they used to print empty reports, and
    /// `--metrics` read the chunk files), while the agents and jobs answers,
    /// which come from their own state files, still work.
    #[cfg(not(feature = "storage"))]
    #[test]
    fn without_storage_offline_metrics_reports_fail_but_agents_and_jobs_work() {
        let data = crate::store::TmpDir::new("report-nostore");
        let cfg = local_cfg(&data.0);
        assert!(summary(&cfg, None, Some("1h"), false).is_err());
        assert!(summary(&cfg, None, Some("1h"), true).is_err());
        for metrics in [None, Some("cpu"), Some("")] {
            assert!(export_csv(&cfg, None, Some("1h"), None, None, metrics, false).is_err(), "{metrics:?}");
        }
        let mut src = Source::open(&cfg, None).unwrap();
        assert!(src.query(&["cpu"], 0, 60, 1).is_err());
        assert!(src.agents_json(0, 0).unwrap().contains("\"offline\":true"));
        assert_eq!(src.jobs_json(0).unwrap(), "{\"live\":[],\"done\":[]}");
    }

    /// A `--since` at or after now names an empty range: refused, with a
    /// message saying so, rather than reported (summary printed "coverage
    /// NaN%").
    #[test]
    fn since_must_be_in_the_past() {
        let now = 1_800_000_000;
        assert_eq!(since_at("1h", now), Ok(now - 3600));
        assert_eq!(since_at("1700000000", now), Ok(1_700_000_000));
        for txt in ["0m", "1900000000", "2099-01-01"] {
            let e = since_at(txt, now).unwrap_err();
            assert!(e.contains("not in the past"), "{txt}: {e}");
        }
        assert!(since_at("soon", now).unwrap_err().starts_with("bad --since"));
    }

    #[test]
    fn coverage_of_no_buckets_is_zero_not_nan() {
        assert_eq!(coverage_pct(0.0, 60, 1, 0), 0.0);
        assert_eq!(coverage_pct(5.0, 0, 1, 10), 0.0);
        assert_eq!(coverage_pct(30.0, 60, 0, 1), 50.0);
        assert_eq!(coverage_pct(30.0, 60, 2, 1), 100.0);
    }

    /// Every report that takes `--since` refuses one in the future, before
    /// it reads anything.
    #[test]
    fn reports_refuse_a_future_since() {
        let data = crate::store::TmpDir::new("report-future");
        let cfg = local_cfg(&data.0);
        for since in ["2099-01-01", "0s"] {
            let s = Some(since);
            for e in [
                summary(&cfg, None, s, false).unwrap_err(),
                summary(&cfg, None, s, true).unwrap_err(),
                export_csv(&cfg, None, s, None, None, None, false).unwrap_err(),
                export_csv(&cfg, None, s, Some("2099-02-01"), None, None, false).unwrap_err(),
                jobs(&cfg, None, s, None, false).unwrap_err(),
            ] {
                assert_eq!(e.kind(), io::ErrorKind::InvalidInput, "{since}: {e}");
                assert!(e.to_string().contains("not in the past"), "{since}: {e}");
            }
            #[cfg(feature = "agents")]
            {
                let e = crate::agents::report::run(&cfg, None, s, None, false, false, 0).unwrap_err();
                assert!(e.to_string().contains("not in the past"), "{since}: {e}");
            }
        }
    }

    /// A range that ends before it starts (a caller past the CLI's check)
    /// has no buckets: its coverage is 0, not NaN.
    #[cfg(feature = "storage")]
    #[test]
    fn summary_of_an_empty_range_has_finite_coverage() {
        let (data, hour) = hour_of_data();
        let cfg = local_cfg(&data.0);
        let mut src = Source::open(&cfg, None).unwrap();
        for (start, end) in [(hour + 7200, hour + 3600), (hour + 60, hour + 60)] {
            let s = compute_summary(&mut src, &[], start, end).unwrap();
            assert!(s.coverage.is_finite(), "{start}..{end}: {}", s.coverage);
            let text = summary_text(&s);
            assert!(!text.contains("NaN") && !text.contains("inf"), "{text}");
            assert!(!summary_json(&s, &[]).contains("NaN"));
        }
    }

    #[cfg(feature = "storage")]
    #[test]
    fn summary_computes_stats_energy_agents_and_hours() {
        let (data, hour) = hour_of_data();
        let cfg = local_cfg(&data.0);
        let mut src = Source::open(&cfg, None).unwrap();
        let thr = [Threshold { pattern: "cpu".into(), limit: Some(50.0) }];
        let s = compute_summary(&mut src, &thr, hour + 7, hour + 3600).unwrap();
        // 1 s buckets: the start is not moved
        assert_eq!((s.start, s.end, s.step, s.tier.as_str()), (hour + 7, hour + 3600, 1, "raw"));
        let close = |a: f64, b: f64| (a - b).abs() < 1e-9;
        // 3593 buckets, 3233 with cpu samples
        assert!(close(s.coverage, 100.0 * 3233.0 / 3593.0), "{}", s.coverage);
        let names: Vec<&str> = s.stats.iter().map(|x| x.name.as_str()).collect();
        assert_eq!(names, ["cpu", "p.wall", "tok.in", "tok.cost"], "per-core series are left out");
        let cpu = &s.stats[0];
        assert_eq!(cpu.unit, "%");
        assert!(close(cpu.avg, (1793.0 * 20.0 + 1440.0 * 60.0) / 3233.0), "{}", cpu.avg);
        // 1793 buckets at 20 and 1440 at 60: the median is 20
        assert_eq!((cpu.p5, cpu.p50, cpu.p95, cpu.max), (20.0, 20.0, 60.0, 60.0));
        assert_eq!(cpu.thr, Some(50.0));
        assert!(close(cpu.above.unwrap(), 100.0 * 1440.0 / 3233.0));
        assert_eq!(s.stats[3].avg, 2.0);
        // the plug: 100 W over 3593 s
        assert_eq!(s.energy.method, Some(energy::Method::Plug));
        assert!(close(s.energy.kwh, 100.0 * 3593.0 / 3.6e6) && close(s.energy.covered_s, 3593.0));
        assert_eq!((s.energy.avg_w, s.energy.idle_w), (100.0, Some(100.0)));
        // tokens a minute and dollars an hour, summed over the range
        let ag = s.agents.unwrap();
        assert!(close(ag[0], 3593.0) && close(ag[5], 2.0 * 3593.0 / 3600.0), "{ag:?}");
        assert_eq!(&ag[1..5], &[0.0; 4]);
        // only cpu of the hourly series, averaged by local hour
        assert_eq!(s.hours.len(), 1);
        assert_eq!(s.hours[0].0, "cpu");
        let mut want = [(0.0, 0.0); 24];
        for t in hour + 7..hour + 3240 {
            let h = local_hour(t) as usize;
            want[h].0 += if t - hour < 1800 { 20.0 } else { 60.0 };
            want[h].1 += 1.0;
        }
        for (h, (v, n)) in want.iter().enumerate() {
            match s.hours[0].1[h] {
                Some(got) => assert!(n > &0.0 && close(got, v / n), "hour {h}: {got}"),
                None => assert_eq!(*n, 0.0, "hour {h}"),
            }
        }
        // the computed data is what both outputs show
        assert_eq!((s.price, s.currency.as_str()), (None, "$"));
        let j = summary_json(&s, &thr);
        let v = json::parse(&j).unwrap();
        assert_eq!(v.get("series").and_then(json::Value::as_arr).map(|a| a.len()), Some(4));
        assert_eq!(v.get("agents").and_then(|a| a.num_of("in")), Some(3593.0));
        let t = summary_text(&s);
        assert!(t.contains("energy   0.10 kWh over 1.0 h  ·  avg 100 W"), "{t}");
        assert!(t.contains("\nagents   3.6k tokens (in 3.6k · out 0 · cache read 0 · cache write 0)  ·  est. $2.00\n"), "{t}");
    }

    #[test]
    fn export_plan_picks_step_start_and_columns() {
        let names: Vec<String> = ["cpu", "c.0", "p.wall", "g0.pw", "mem.used"].iter().map(|s| s.to_string()).collect();
        let p = export_plan(&names, 2, 1000, 4600, Some("1m"), None, false).unwrap();
        assert_eq!((p.start, p.end, p.step, p.nb), (960, 4600, 60, 61));
        assert_eq!(p.names, ["cpu", "p.wall", "g0.pw", "mem.used"]);
        assert!(p.energy_inputs.is_empty() && !p.has_wall);
        assert_eq!(p.query_names, p.names);
        // a step under the interval is the interval; none: the finest under 200 000 rows
        assert_eq!(export_plan(&names, 2, 1000, 4600, Some("1s"), None, false).unwrap().step, 2);
        assert_eq!(export_plan(&names, 1, 0, 86400, None, None, false).unwrap().step, 1);
        assert_eq!(export_plan(&names, 1, 0, 30 * 86400, None, None, false).unwrap().step, 13);
        // too many rows for the step asked
        assert_eq!(export_plan(&names, 1, 0, 30 * 86400, Some("1s"), None, false).unwrap().step, 13);
        // --wall reads the power inputs, also when they are not exported
        let p = export_plan(&names, 1, 0, 600, Some("1m"), Some("cpu,g0.*"), true).unwrap();
        assert_eq!(p.names, ["cpu", "g0.pw"]);
        assert_eq!(p.energy_inputs, ["p.wall", "g0.pw"]);
        assert_eq!(p.query_names, ["cpu", "g0.pw", "p.wall"]);
        assert!(p.has_wall);
        let no_power: Vec<String> = vec!["cpu".into()];
        assert!(!export_plan(&no_power, 1, 0, 600, None, None, true).unwrap().has_wall);
        for bad in ["1x", "-5s", "200000d"] {
            assert!(export_plan(&names, 1, 0, 600, Some(bad), None, false).is_err(), "{bad}");
        }
    }

    #[cfg(feature = "storage")]
    #[test]
    fn export_rows_write_minute_averages_and_wall() {
        let (data, hour) = hour_of_data();
        let cfg = local_cfg(&data.0);
        let mut src = Source::open(&cfg, None).unwrap();
        // the last minutes of cpu data and the minutes without it
        let plan = export_plan(&src.names, src.interval, hour + 3180 + 30, hour + 3600, Some("1m"), Some("cpu,tok.*,nope"), true).unwrap();
        assert_eq!((plan.start, plan.nb), (hour + 3180, 7));
        let mut out = Vec::new();
        export_rows(&mut src, &plan, Params::default(), &mut |b| {
            out.extend_from_slice(b);
            Ok(())
        })
        .unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "time,unix,cpu,tok.in,tok.cost,nope,wall_w");
        assert_eq!(lines.len(), 8, "{text}");
        for (i, l) in lines[1..].iter().enumerate() {
            let t = hour + 3180 + 60 * i as i64;
            let (stamp, rest) = l.split_once(',').unwrap();
            let tm = sys::local_tm(t);
            assert_eq!(stamp, format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}", tm.year, tm.mon, tm.mday, tm.hour, tm.min, tm.sec));
            let cpu = if i == 0 { "60" } else { "" };
            assert_eq!(rest, format!("{t},{cpu},60,2,,100.0"), "row {i}");
        }
    }
}
