//! Coding agents: live sessions, token usage and cost, from the logs the
//! agents already write (one adapter per format, see `parse`).
//!
//! The daemon calls `Tracker::tick` every sample. Every `scan_secs` (5 s) a
//! pass stats the logs that changed, reads only what was appended (bounded
//! per pass) and turns usage into per-minute token series and a per-day
//! table. Where the system says which files and directories changed
//! (inotify, FSEvents: `watch`), only those are stat'ed and listed, and
//! everything else every 30 minutes in case an event was missed. Elsewhere
//! (Windows, network filesystems) logs written in the last 15 minutes are
//! stat'ed every pass and the others once a minute, and log directories
//! every 30 s, listed again only when their mtime changed. Running
//! agent processes are only looked at when a client asks for the live
//! session list (`g`). Nothing here needs a provider login: only files on
//! disk are read, and never the credential files next to them. OpenCode's
//! sessions are in a SQLite database, read with the `sqlite3` shell when it
//! changes (`opencode`).
pub mod backfill;
pub mod opencode;
pub mod parse;
pub mod prices;
pub mod procs;
pub mod report;
pub mod tail;
pub mod watch;

use crate::json;
use crate::series::{Registry, Sample};
use crate::sys;
use parse::{Found, KINDS, Kind, Limit, NKINDS, Usage};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use tail::Tail;

/// The daemon does not track agents (no `agents=` info key).
pub const MSG_OFF: &str = "agent tracking is off on this host (agents = false in its bedside config)";

/// A log written to in this window keeps being stat'ed every pass.
const HOT_SECS: i64 = 900;
/// Other logs are stat'ed about once a minute (a resumed session).
const COLD_STAT_SECS: i64 = 60;
const DISCOVER_SECS: i64 = 30;
/// Watched logs and directories (see `watch`) are stat'ed only when an
/// event names them, and this often in case one was missed.
const RESCAN_SECS: i64 = 1800;
/// A session whose log was written in the last 5 minutes is active (`ses.*`).
pub const ACTIVE_SECS: i64 = 300;
/// ... and working when written in the last 30 s (or its processes are busy).
const WORKING_SECS: i64 = 30;
/// An open turn (see `Ctx::turn_open`) keeps a running session "working"
/// this long after its log's last write.
const OPEN_SECS: i64 = 1800;
/// Usage dated more than this before the pass is history only: it goes to
/// the per-day table, not to the per-minute series.
const LIVE_LAG_SECS: i64 = 600;
const SAVE_SECS: i64 = 300;
pub const STATE_FILE: &str = "state";
/// What changed since the state file was written (`F`, `S`, `D`, `U`, `P`,
/// `L`, `O` lines), appended at each save in batches that end with an `E`
/// line; compacted into the state file daily, when it grows past the
/// state file's size, and when logs leave the state file (cold, deleted).
pub const JOURNAL_FILE: &str = "journal";
/// Counted Claude responses (`K` lines), appended at each save and rewritten
/// when old ones are forgotten (at most daily): the state file stays small
/// and is not rewritten for them every few minutes.
pub const SEEN_FILE: &str = "seen";
/// Every file of the agents' state (a newer build's are all left alone).
pub const STATE_FILES: [&str; 5] = [STATE_FILE, COLD_FILE, DAYS_FILE, SEEN_FILE, JOURNAL_FILE];
/// Per-day rows (`D` lines) older than the last three days: rewritten only
/// when one of them changes (a day ends, a backfill, the retention), so a
/// year of them does not ride along in every state file write.
pub const DAYS_FILE: &str = "days";
/// Days kept in the state file itself: today and the two before (a late
/// Claude cost figure or a slow log still changes them).
const RECENT_DAYS: i64 = 3;
/// Logs not written for a week (`C` lines): rewritten at most daily, and
/// only when they changed, so a year of logs does not ride along in every
/// state file write. A week: past the window in which Claude responses are
/// remembered (`parse::SEEN_SECS`) and a session is usually resumed.
pub const COLD_FILE: &str = "cold";
const COLD_SECS: i64 = 7 * 86400;
const COLD_EVERY_SECS: i64 = 86400;
/// ... or sooner when this many quiet logs wait in the state file (the
/// first start reads a year of them)
const COLD_BATCH: usize = 256;
/// The format of the state, cold, days, seen and journal files: their first
/// line is `bedside-agents <FORMAT>`. A change an older build would misread
/// (count tokens twice, drop a file's meaning) raises it; a build that finds
/// a higher one leaves the files alone (see `Tracker::load`), and reads the
/// older ones it knows. 2: the state file is completed by the journal (an
/// older build would read logs again from the offsets the state file holds).
pub const FORMAT: u32 = 2;
const MAGIC: &str = "bedside-agents";

/// The first line of the agents' files.
pub fn header() -> String {
    format!("{MAGIC} {FORMAT}\n")
}

/// The format version on a file's first line (`None`: not an agents file).
pub fn format_of(text: &str) -> Option<u32> {
    let first = text.lines().next()?;
    let v = first.strip_prefix(MAGIC)?.strip_prefix(' ')?;
    v.split_whitespace().next()?.parse().ok()
}

/// The token series of one kind (and of the host totals): tokens per minute
/// (scale 1) and the cost in USD per hour (scale 1000).
pub const TOK_FIELDS: [&str; 6] = ["in", "out", "cache_r", "cache_w", "reason", "cost"];
pub const COST_SCALE: u32 = 1000;

pub struct Opts {
    pub home: PathBuf,
    /// overrides for ~/.claude and ~/.codex ($CLAUDE_CONFIG_DIR, $CODEX_HOME)
    pub claude_dir: Option<PathBuf>,
    pub codex_dir: Option<PathBuf>,
    /// OpenCode's data directory ($XDG_DATA_HOME/opencode) and $OPENCODE_DB
    pub opencode_dir: Option<PathBuf>,
    pub opencode_db: Option<PathBuf>,
    /// where the state file lives (<data>/agents)
    pub dir: PathBuf,
    pub retention: i64,
    pub scan_secs: i64,
    pub read_per_pass: usize,
    /// learn of changes from the system (`watch`) instead of polling
    pub watch: bool,
}

impl Opts {
    pub fn from_config(cfg: &crate::config::Config) -> Opts {
        let env = |k: &str| sys::getenv(k).map(PathBuf::from);
        Opts {
            home: PathBuf::from(sys::home()),
            claude_dir: env("CLAUDE_CONFIG_DIR"),
            codex_dir: env("CODEX_HOME"),
            opencode_dir: env("XDG_DATA_HOME").filter(|p| p.is_absolute()).map(|p| p.join("opencode")),
            opencode_db: env("OPENCODE_DB").filter(|p| p.is_absolute()),
            dir: cfg.data_dir.join("agents"),
            retention: cfg.agents_retention,
            scan_secs: cfg.agents_scan.max(1),
            read_per_pass: cfg.agents_read_kib.max(64) * 1024,
            watch: cfg.agents_watch,
        }
    }
}

/// Where each kind's logs are: a base directory and path patterns below it
/// (directory names or `*`, then a file glob).
pub fn roots(o: &Opts) -> Vec<(Kind, PathBuf, &'static [&'static str])> {
    let h = &o.home;
    let claude = o.claude_dir.clone().unwrap_or_else(|| h.join(".claude"));
    let codex = o.codex_dir.clone().unwrap_or_else(|| h.join(".codex"));
    vec![
        (Kind::Claude, claude.join("projects"), &["*", "*.jsonl"]),
        (Kind::Claude, claude.join("projects"), &["*", "*", "subagents", "*.jsonl"]),
        (Kind::Claude, h.join(".config/claude/projects"), &["*", "*.jsonl"]),
        (Kind::Claude, h.join(".config/claude/projects"), &["*", "*", "subagents", "*.jsonl"]),
        (Kind::Codex, codex.join("sessions"), &["*", "*", "*", "rollout-*.jsonl"]),
        (Kind::Pi, h.join(".pi/agent/sessions"), &["*", "*.jsonl"]),
        (Kind::Pi, h.join(".omp/agent/sessions"), &["*", "*.jsonl"]),
        (Kind::Pi, h.join(".omp/agent/sessions"), &["*", "*", "*.jsonl"]),
        (Kind::Copilot, h.join(".copilot/session-state"), &["*", "events.jsonl"]),
        (Kind::Agy, h.join(".gemini/antigravity-cli/brain"), &["*", ".system_generated", "logs", "transcript_full.jsonl"]),
        (Kind::Grok, h.join(".grok/sessions"), &["*", "*", "events.jsonl"]),
    ]
}

/// A Grok session's other files, read when its events log grew: new turns
/// from `usage.json`, the working directory from the project folder's name
/// (the path, percent-encoded) and the title from `summary.json`.
fn grok_side_files(f: &mut Tail, found: &mut Found) {
    let Some(dir) = f.path.parent() else { return };
    if let Ok(t) = sys::read_file(dir.join("usage.json"), 16 << 20) {
        parse::grok_usage(&String::from_utf8_lossy(&t), &mut f.ctx, found);
    }
    if f.ctx.cwd.is_empty()
        && let Some(p) = dir.parent().and_then(|p| p.file_name()).map(|n| n.to_string_lossy().into_owned())
    {
        f.ctx.cwd = percent_decode(&p);
    }
    if f.ctx.title.is_empty()
        && let Ok(t) = sys::read_file(dir.join("summary.json"), 1 << 20)
        && let Ok(v) = json::parse(&String::from_utf8_lossy(&t))
    {
        f.ctx.title = sys::str_prefix(v.str_of("generated_title"), 200).to_string();
    }
}

/// "%2Fhome%2Fx" -> "/home/x" (bytes that do not decode stay as they are).
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(x) = u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
        {
            out.push(x);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// oh-my-pi keeps copies of other machines' sessions in
/// `~/.omp/agent/sessions/remote-<host>/`: those are counted on their own
/// machine (and rewritten on every sync), never here.
fn is_remote_mirror(base: &Path, p: &Path) -> bool {
    base.ends_with(".omp/agent/sessions")
        && p.strip_prefix(base).ok().and_then(|r| r.components().next()).is_some_and(|c| c.as_os_str().to_string_lossy().starts_with("remote-"))
}

/// One row of the per-day table: a local day, kind, model and repository.
#[derive(Clone, Default, Debug, PartialEq)]
pub struct DayRow {
    pub u: Usage,
    pub reqs: u64,
    pub sessions: u64,
    pub active_min: u64,
    /// tokens of responses without a cost (the model has no price): a row
    /// partly priced by logged costs still names its model in `unpriced`
    pub unpriced: u64,
}

impl DayRow {
    /// Some of its tokens have no cost: counted as such, or (a row saved
    /// before that was counted) no cost at all.
    fn has_unpriced(&self) -> bool {
        self.unpriced > 0 || (self.u.cost.is_none() && self.u.tokens() > 0)
    }

    fn add(&mut self, o: &DayRow) {
        self.u.add(&o.u);
        self.unpriced = self.unpriced.saturating_add(o.unpriced);
        // saturating, like `Usage::add`: sums of log data must not abort
        self.reqs = self.reqs.saturating_add(o.reqs);
        self.sessions = self.sessions.saturating_add(o.sessions);
        self.active_min = self.active_min.saturating_add(o.active_min);
    }
}

pub type DayKey = (String, Kind, String, String);

#[derive(Default)]
struct DirEnt {
    mtime_ns: i128,
    /// which directory: one removed and made again is another
    ino: u64,
    dirs: Vec<String>,
    files: Vec<String>,
    seen: bool,
    /// changes are reported (`watch`): listed again only after an event
    watched: bool,
    /// an event said its entries changed
    invalid: bool,
}

/// Per-kind series ids, registered when the kind first shows activity.
#[derive(Clone, Copy)]
struct Ids {
    tok: [u32; 6],
    ses: u32,
}

pub struct Tracker {
    /// why nothing is saved (the files are a newer build's format)
    unsaved: Option<String>,
    /// `agents-backfill`: every event accounted, kept here
    capture: Option<Vec<backfill::Captured>>,
    /// the seen file holds every key but `seen.fresh` (else: rewrite it)
    seen_written: bool,
    /// hash of the days file's text as last written (0: not yet)
    days_hash: u64,
    /// the state file's generation (its `G` line; the journal's must match)
    generation: u64,
    /// bytes of the journal (0: none yet: the next save compacts), and of
    /// the state file as last written
    journal_len: u64,
    state_len: u64,
    /// the local day of the last compaction (the state file's `G` line); a
    /// compaction is due (logs left the state file, or the journal has a
    /// torn tail)
    compact_day: String,
    compact_due: bool,
    /// Claude response keys in the journal (`K` lines), not yet in the seen
    /// file: it gets them at the next compaction, before the state file, so
    /// it never holds a key whose response the state file and the accepted
    /// journal have not counted
    journal_keys: Vec<(u64, i64)>,
    /// recent day rows, and the hash of the `P`, `L` and `O` lines, as the
    /// state file and journal hold them
    saved_days: BTreeMap<DayKey, DayRow>,
    saved_misc: u64,
    /// bytes written to the state file and journal (tests and bench)
    pub state_bytes: u64,
    /// hash of the cold file's text as last written or read, and when the
    /// logs in it were last chosen (0: not since the start)
    cold_hash: u64,
    cold_t: i64,
    /// last time old keys were forgotten
    seen_pruned_t: i64,
    o: Opts,
    files: Vec<Tail>,
    /// sorted: a Claude session's subagent logs are a range of it
    index: BTreeMap<PathBuf, usize>,
    dirs: HashMap<PathBuf, DirEnt>,
    start_t: i64,
    last_pass_t: i64,
    next_discover: i64,
    last_save_t: i64,
    dirty: bool,
    loaded: bool,
    discover_synced: bool,
    /// usage counted into the series this pass, and the rates it gives
    acc: [Usage; NKINDS],
    rates: [[f64; 6]; NKINDS],
    ses: [u32; NKINDS],
    ids: [Option<Ids>; NKINDS],
    tot_ids: Option<(Ids, u32)>,
    lim_ids: HashMap<String, u32>,
    pub days: BTreeMap<DayKey, DayRow>,
    pub limits: Vec<(Kind, Limit)>,
    /// tokens per minute of the last hour, all kinds (minute, tokens)
    spark: Minutes,
    repos: HashMap<String, (String, String)>,
    /// `.git` lookups of the current pass or live request (see git_root_cached)
    git_dirs: GitDirs,
    buf: Vec<u8>,
    /// live list: the last process scan, and CPU times for rates
    procs_at_ns: u64,
    procs: Vec<procs::Agent>,
    cpu_prev: HashMap<(i32, u64), (u64, u64)>,
    cpu_pct: HashMap<(i32, u64), f64>,
    /// OpenCode databases (their sessions are entries of `files` with the
    /// path `<db>#<session id>`, which are never stat'ed or read)
    oc: Vec<opencode::Db>,
    /// Claude responses counted from any log (see `parse::Seen`)
    seen: parse::Seen,
    /// change notification (None: polling), whether it was tried, and the
    /// events of the pass
    watch: Option<watch::Watch>,
    watch_tried: bool,
    evs: Vec<watch::Ev>,
    /// a directory's watch was added or removed: the logs' `watched`
    /// flags are set again
    watch_changed: bool,
    /// the next full look at watched directories (and an event loss asks
    /// for one now)
    next_rescan: i64,
    /// cost accounting of the last passes (bench and tests): stats, opens
    /// and directory reads of logs, log directories and OpenCode databases
    pub fs_ops: u64,
    pub pass_ns: u64,
    pub bytes_read: u64,
    pub passes: u64,
}

/// Modification time in ns (a directory's or database's version).
fn mtime_ns(m: &std::fs::Metadata) -> i128 {
    use crate::sys::MetadataExt;
    m.mtime() as i128 * 1_000_000_000 + m.mtime_nsec() as i128
}

fn local_day(ts: i64) -> String {
    let tm = sys::local_tm(ts);
    format!("{:04}-{:02}-{:02}", tm.year, tm.mon, tm.mday)
}

/// The local day `n` calendar days before the day of `now`. Counted from
/// local noon: `now - n * 86400` lands on the wrong day near midnight when
/// a DST change made a day 23 or 25 hours long (or 23.5, 24.5).
fn local_day_back(now: i64, n: i64) -> String {
    let tm = sys::local_tm(now);
    let noon = now - (tm.hour * 3600 + tm.min * 60 + tm.sec) as i64 + 12 * 3600;
    local_day(noon - n * 86400)
}

/// The repository of a working directory: its git root, or for a linked
/// worktree the main repository and the worktree's name.
#[cfg(test)]
pub fn git_root(cwd: &str) -> (String, String) {
    git_root_cached(cwd, &mut HashMap::new())
}

/// What a directory's `.git` says, by directory (None: it has none).
type GitDirs = HashMap<PathBuf, Option<(String, String)>>;

/// `git_root`, looking at each directory's `.git` once per `dirs`: the
/// working directories of a host's logs share their parents, and a stat
/// under an automounted path (/home on macOS) takes milliseconds.
fn git_root_cached(cwd: &str, dirs: &mut GitDirs) -> (String, String) {
    if cwd.is_empty() {
        return (String::new(), String::new());
    }
    let mut p = Path::new(cwd);
    for _ in 0..40 {
        let found = match dirs.get(p) {
            Some(r) => r.clone(),
            None => {
                let r = dot_git(p);
                dirs.insert(p.to_path_buf(), r.clone());
                r
            }
        };
        if let Some(r) = found {
            return r;
        }
        match p.parent() {
            Some(q) if q != p => p = q,
            _ => break,
        }
    }
    (cwd.to_string(), String::new())
}

/// The repository `p/.git` makes `p` part of, if there is one.
fn dot_git(p: &Path) -> Option<(String, String)> {
    let g = p.join(".git");
    let m = std::fs::symlink_metadata(&g).ok()?;
    if m.is_dir() {
        return Some((p.to_string_lossy().into_owned(), String::new()));
    }
    let wt = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    if let Some(txt) = sys::read_small(&g)
        && let Some(gd) = txt.trim().strip_prefix("gitdir:")
        && let Some((main, _)) = gd.trim().split_once("/.git/worktrees/")
    {
        return Some((main.to_string(), wt));
    }
    Some((p.to_string_lossy().into_owned(), String::new()))
}

pub use crate::textfmt::base;

fn q(s: &str) -> String {
    json::quote(s)
}

fn usage_json(o: &mut String, u: &Usage) {
    let _ = write!(
        o,
        "\"in\":{},\"out\":{},\"cache_r\":{},\"cache_w\":{},\"reason\":{},\"tok\":{},\"cost\":",
        u.inp,
        u.out,
        u.cache_r,
        u.cache_w,
        u.reason,
        u.tokens()
    );
    match u.cost {
        Some(c) => {
            let _ = write!(o, "{:.4}", c);
        }
        None => o.push_str("null"),
    }
}

impl Tracker {
    pub fn new(o: Opts) -> Tracker {
        let now = sys::now();
        let mut t = Tracker {
            o,
            unsaved: None,
            files: Vec::new(),
            capture: None,
            seen_written: false,
            days_hash: 0,
            generation: 0,
            journal_len: 0,
            state_len: 0,
            compact_day: String::new(),
            compact_due: false,
            journal_keys: Vec::new(),
            saved_days: BTreeMap::new(),
            saved_misc: 0,
            state_bytes: 0,
            cold_hash: 0,
            cold_t: 0,
            seen_pruned_t: 0,
            index: BTreeMap::new(),
            dirs: HashMap::new(),
            start_t: now,
            last_pass_t: 0,
            next_discover: 0,
            last_save_t: now,
            dirty: false,
            loaded: false,
            discover_synced: false,
            acc: Default::default(),
            rates: [[0.0; 6]; NKINDS],
            ses: [0; NKINDS],
            ids: [None; NKINDS],
            tot_ids: None,
            lim_ids: HashMap::new(),
            days: BTreeMap::new(),
            limits: Vec::new(),
            spark: Vec::new(),
            repos: HashMap::new(),
            git_dirs: HashMap::new(),
            buf: Vec::new(),
            procs_at_ns: 0,
            procs: Vec::new(),
            cpu_prev: HashMap::new(),
            cpu_pct: HashMap::new(),
            oc: Vec::new(),
            seen: parse::Seen::default(),
            watch: None,
            watch_tried: false,
            evs: Vec::new(),
            watch_changed: false,
            next_rescan: 0,
            fs_ops: 0,
            pass_ns: 0,
            bytes_read: 0,
            passes: 0,
        };
        t.load();
        t
    }

    /// Kinds that have logs on this host (the info key `agents`).
    /// The info's `agents=` value: the kinds whose logs exist here, or
    /// "none".
    pub fn info_value(&self) -> String {
        let k: Vec<&str> = self.kinds_present().iter().map(|k| k.name()).collect();
        if k.is_empty() { "none".to_string() } else { k.join(",") }
    }

    pub fn kinds_present(&self) -> Vec<Kind> {
        let mut k: Vec<Kind> = self.files.iter().filter_map(|f| f.kind).collect();
        k.sort();
        k.dedup();
        k
    }

    fn repo_of(&mut self, cwd: &str) -> (String, String) {
        if let Some(r) = self.repos.get(cwd) {
            return r.clone();
        }
        let r = git_root_cached(cwd, &mut self.git_dirs);
        if self.repos.len() > 4096 {
            self.repos.clear();
        }
        self.repos.insert(cwd.to_string(), r.clone());
        r
    }

    // ------------------------------------------------------------ discovery

    /// List a directory (cached while its mtime stays the same).
    /// Returns `(entry, changed)`.
    fn list(&mut self, p: &Path) -> (Option<&DirEnt>, bool) {
        // a watched directory no event named: as it was (no stat)
        if self.dirs.get(p).is_some_and(|d| d.watched && !d.invalid) {
            let ent = self.dirs.get_mut(p).expect("checked");
            ent.seen = true;
            return (Some(ent), false);
        }
        self.fs_ops += 1;
        // watched before it is looked at: nothing created meanwhile is
        // missed, and a directory made again after this has its old
        // watch's removal events to say so. Asked each time it is listed
        // again (an event named it): a directory removed and created
        // again lost its inotify watch.
        let watched = self.watch.as_mut().is_some_and(|w| w.dir(p));
        let Ok(m) = std::fs::metadata(p) else { return (None, false) };
        if !m.is_dir() {
            return (None, false);
        }
        let was = self.dirs.get(p).is_some_and(|d| d.watched);
        self.watch_changed |= watched != was;
        let mt = mtime_ns(&m);
        let ino = {
            use crate::sys::MetadataExt;
            m.ino()
        };
        // made again: listed again even when its time is the same (coarse
        // timestamps), and its logs are other files (written before its
        // watch was set up): stat'ed
        let replaced = self.dirs.get(p).is_some_and(|d| d.ino != ino);
        if replaced {
            for f in self.files.iter_mut().filter(|f| f.path.parent() == Some(p)) {
                f.poke = true;
            }
        }
        let stale = replaced || self.dirs.get(p).is_none_or(|d| d.mtime_ns != mt);
        if let Some(d) = self.dirs.get_mut(p) {
            d.watched = watched;
            d.invalid = false;
        }
        if stale {
            self.fs_ops += 1;
            let mut e = DirEnt { mtime_ns: mt, ino, watched, ..DirEnt::default() };
            if let Ok(rd) = std::fs::read_dir(p) {
                for x in rd.flatten() {
                    let Ok(name) = x.file_name().into_string() else { continue };
                    match x.file_type() {
                        Ok(ft) if ft.is_dir() => e.dirs.push(name),
                        Ok(ft) if ft.is_file() => e.files.push(name),
                        _ => {}
                    }
                }
            }
            self.dirs.insert(p.to_path_buf(), e);
        }
        let d = self.dirs.get_mut(p);
        if let Some(ent) = d {
            ent.seen = true;
            return (Some(ent), stale);
        }
        (None, stale)
    }

    /// Refresh directory metadata only (no filename globbing or PathBuf joins);
    /// returns true when any visited directory was created or changed.
    fn check_walk(&mut self, dir: &mut PathBuf, pat: &[&str]) -> bool {
        let Some((seg, rest)) = pat.split_first() else { return false };
        let (ent, mut changed) = self.list(dir);
        let Some(ent) = ent else { return changed };
        if rest.is_empty() {
            return changed;
        }
        let subs: Vec<String> = if *seg == "*" {
            ent.dirs.iter().filter(|d| !d.starts_with('.')).cloned().collect()
        } else {
            ent.dirs.iter().filter(|d| d == seg).cloned().collect()
        };
        for s in subs {
            dir.push(&s);
            changed |= self.check_walk(dir, rest);
            dir.pop();
        }
        changed
    }

    /// Collect matching files from the already-refreshed `self.dirs` cache
    /// (zero extra `stat` syscalls).
    fn collect_cached(&self, dir: &mut PathBuf, pat: &[&str], out: &mut Vec<PathBuf>) {
        let Some((seg, rest)) = pat.split_first() else { return };
        let Some(ent) = self.dirs.get(dir.as_path()) else { return };
        if rest.is_empty() {
            for f in &ent.files {
                if crate::series::glob_match(seg.as_bytes(), f.as_bytes()) {
                    out.push(dir.join(f));
                }
            }
            return;
        }
        for d in &ent.dirs {
            let ok = if *seg == "*" { !d.starts_with('.') } else { d == seg };
            if ok {
                dir.push(d);
                self.collect_cached(dir, rest, out);
                dir.pop();
            }
        }
    }

    fn discover(&mut self, now: i64) {
        for d in self.dirs.values_mut() {
            d.seen = false;
        }
        let rs = roots(&self.o);
        let mut any_changed = false;
        let mut pbuf = PathBuf::new();
        for (_, base, pat) in &rs {
            pbuf.clear();
            pbuf.push(base);
            any_changed |= self.check_walk(&mut pbuf, pat);
        }
        self.discover_opencode();
        let vanished = self.dirs.values().any(|d| !d.seen);
        // the trees FSEvents watches: again when a root came or went (a
        // new stream asks for a full look, see `take_events`)
        if self.watch.is_some() && (any_changed || vanished || !self.discover_synced) {
            let mut bases: Vec<PathBuf> = rs.iter().map(|(_, b, _)| b.clone()).collect();
            bases.push(self.opencode_dir());
            if let Some(w) = &mut self.watch {
                w.set_roots(&bases, &mut self.evs);
            }
        }
        if vanished {
            if let Some(w) = &mut self.watch {
                for (p, _) in self.dirs.iter().filter(|(_, d)| !d.seen && d.watched) {
                    w.forget(p);
                    self.watch_changed = true;
                }
            }
            self.dirs.retain(|_, d| d.seen);
        }
        if std::mem::take(&mut self.watch_changed) {
            for f in &mut self.files {
                f.watched = f.kind != Some(Kind::OpenCode) && f.path.parent().and_then(|d| self.dirs.get(d)).is_some_and(|d| d.watched);
            }
        }
        if self.discover_synced && !any_changed && !vanished {
            // steady state: no directory mtime changed and no dir vanished;
            // only prune expired OpenCode sessions if any.
            let cutoff = now - self.o.retention;
            if self.files.iter().any(|f| f.kind == Some(Kind::OpenCode) && f.mtime < cutoff) {
                self.files.retain(|f| f.kind != Some(Kind::OpenCode) || f.mtime >= cutoff);
                self.reindex();
            }
            return;
        }
        let mut found: Vec<(Kind, PathBuf)> = Vec::new();
        for (kind, base, pat) in rs {
            let mut v = Vec::new();
            pbuf.clear();
            pbuf.push(&base);
            self.collect_cached(&mut pbuf, pat, &mut v);
            if kind == Kind::Pi {
                v.retain(|p| !is_remote_mirror(&base, p));
            }
            found.extend(v.into_iter().map(|p| (kind, p)));
        }
        for f in &mut self.files {
            // an OpenCode session stays until it is older than the retention
            f.gone = f.kind != Some(Kind::OpenCode) || f.mtime < now - self.o.retention;
        }
        for (kind, p) in found {
            if let Some(&i) = self.index.get(&p) {
                self.files[i].gone = false;
                continue;
            }
            let mut t = Tail::new(p.clone(), kind);
            t.watched = p.parent().and_then(|d| self.dirs.get(d)).is_some_and(|d| d.watched);
            self.fs_ops += 1;
            if let Ok(m) = std::fs::metadata(&p) {
                use crate::sys::MetadataExt;
                if m.mtime() < now - self.o.retention
                    && let Ok((dev, ino)) = tail::id_of(&m, &p)
                {
                    // first sight of a log older than the retention: only
                    // what is appended from now on counts
                    t.dev = dev;
                    t.ino = ino;
                    t.off = m.len();
                    t.next_stat = now + COLD_STAT_SECS;
                    self.dirty = true;
                }
                // its size and time from this stat: it waits for its turn
                // to be read without another one (`pass`)
                t.size = m.len();
                t.mtime = m.mtime();
                if t.watched
                    && t.mtime >= now - COLD_SECS
                    && let Some(w) = &mut self.watch
                {
                    t.unreported = !w.file(&p);
                }
            }
            self.index.insert(p, self.files.len());
            self.files.push(t);
        }
        // forget logs that were deleted (or moved with a directory above
        // them: no event names each of them), with their own watches
        if self.files.iter().any(|f| f.gone) {
            if let Some(w) = &mut self.watch {
                for f in self.files.iter().filter(|f| f.gone) {
                    w.forget_file(&f.path);
                }
            }
            self.files.retain(|f| !f.gone);
            self.reindex();
        }
        self.discover_synced = true;
    }

    /// Rebuild `index` after logs were dropped from `files`.
    fn reindex(&mut self) {
        self.index = self.files.iter().enumerate().map(|(i, f)| (f.path.clone(), i)).collect();
        self.dirty = true;
        // the journal cannot drop a log: the state file is written again
        self.compact_due = true;
    }

    /// OpenCode databases: `opencode*.db` in its data directory (a channel
    /// other than the release one has its own file) and $OPENCODE_DB.
    fn opencode_dir(&self) -> PathBuf {
        self.o.opencode_dir.clone().unwrap_or_else(|| self.o.home.join(".local/share/opencode"))
    }

    fn discover_opencode(&mut self) {
        let dir = self.opencode_dir();
        let watched = self.dirs.get(&dir).is_some_and(|d| d.watched);
        let mut paths: Vec<PathBuf> = match self.list(&dir).0 {
            Some(e) => e.files.iter().filter(|f| crate::series::glob_match(b"opencode*.db", f.as_bytes())).map(|f| dir.join(f)).collect(),
            None => Vec::new(),
        };
        if let Some(p) = &self.o.opencode_db
            && !paths.contains(p)
            && p.is_file()
        {
            paths.push(p.clone());
        }
        // a database that went away takes its running query with it
        self.oc.retain(|d| paths.contains(&d.path));
        for p in paths {
            if !self.oc.iter().any(|d| d.path == p) {
                self.oc.push(opencode::Db::new(p, self.o.dir.clone()));
            }
        }
        // FSEvents reports a write when the writer closes the file, and
        // OpenCode keeps its database and -wal open: polled on macOS
        let reported = self.watch.as_ref().is_some_and(|w| w.mode() != "fsevents");
        for d in &mut self.oc {
            d.watched = watched && reported && d.path.parent() == Some(dir.as_path());
        }
    }

    /// The OpenCode session entry of `files` (created when new).
    fn oc_session(&mut self, db: &Path, session: &str, parent: &str, cwd: &str, title: &str) -> usize {
        let p = PathBuf::from(format!("{}#{session}", db.display()));
        let i = match self.index.get(&p) {
            Some(&i) => i,
            None => {
                self.index.insert(p.clone(), self.files.len());
                self.files.push(Tail::new(p, Kind::OpenCode));
                self.files.len() - 1
            }
        };
        self.files[i].cold = false;
        let c = &mut self.files[i].ctx;
        // a subagent's session joins its parent's, as a Claude sidechain does
        c.sub = !parent.is_empty();
        c.session = if parent.is_empty() { session.to_string() } else { parent.to_string() };
        if !cwd.is_empty() {
            c.cwd = cwd.to_string();
        }
        if !title.is_empty() {
            c.title = title.to_string();
        }
        i
    }

    /// Collect the OpenCode queries that finished and start new ones.
    fn pass_opencode(&mut self, t: i64) {
        let mut dbs = std::mem::take(&mut self.oc);
        for db in &mut dbs {
            let Some(found) = db.step(t, self.o.retention) else { continue };
            for a in found.active {
                let i = self.oc_session(&db.path, &a.session, &a.parent, &a.cwd, &a.title);
                let f = &mut self.files[i];
                f.mtime = f.mtime.max(a.updated_ms / 1000);
                f.ctx.turn_open = a.open;
            }
            for m in found.msgs {
                let i = self.oc_session(&db.path, &m.session, &m.parent, &m.cwd, &m.title);
                let ts = m.completed_ms / 1000;
                let mut ev = Found::default();
                let f = &mut self.files[i];
                f.mtime = f.mtime.max(ts);
                parse::push(&mut f.ctx, &mut ev, ts, &m.model, m.usage);
                self.account(i, Kind::OpenCode, ev, t);
            }
            self.dirty = true;
        }
        self.oc = dbs;
    }

    /// Wait for the running OpenCode queries and run passes at `t` until
    /// none is pending (tests and `bench-agents`; the daemon never blocks).
    pub fn settle(&mut self, t: i64) {
        for _ in 0..1000 {
            if !self.oc.iter().any(|d| d.pending(t)) {
                break;
            }
            for db in &mut self.oc {
                db.wait();
            }
            self.pass(t);
        }
    }

    // ------------------------------------------------------------ passes

    /// Called every sample: a pass when due, then the series values.
    pub fn tick(&mut self, t: i64, reg: &mut Registry, s: &mut Sample) {
        if self.last_pass_t == 0 || t - self.last_pass_t >= self.o.scan_secs {
            self.pass(t);
        }
        self.set_series(t, reg, s);
    }

    pub fn pass(&mut self, t: i64) {
        let t0 = sys::mono_ns();
        self.git_dirs.clear();
        self.take_events(t);
        if t >= self.next_discover {
            self.discover(t);
            self.next_discover = t + DISCOVER_SECS;
        }
        let mut todo: Vec<usize> = Vec::new();
        for (i, f) in self.files.iter_mut().enumerate() {
            if f.kind == Some(Kind::OpenCode) {
                continue;
            }
            let recent = f.mtime >= t - HOT_SECS;
            let pending = f.off < f.size || f.skipping;
            if pending && !recent {
                // a backlog log (first start, or after a pause): not stat'ed
                // until its turn comes below (reading it stats it)
                todo.push(i);
                continue;
            }
            if f.watched && !f.unreported && !pending {
                // stat'ed when an event names it, and now and then
                if !std::mem::take(&mut f.poke) {
                    if f.next_stat > t {
                        continue;
                    }
                    f.next_stat = t + RESCAN_SECS + (i % 360) as i64 * 5 - 900;
                }
            } else {
                f.poke = false;
                let hot = recent || pending;
                if !hot && f.next_stat > t {
                    continue;
                }
                if !hot {
                    // spread the cold stats over the minute
                    f.next_stat = t + COLD_STAT_SECS + (i % 12) as i64 * 5 - 30;
                }
            }
            self.fs_ops += 1;
            let before = f.mtime;
            let changed = matches!(f.changed(), Ok(true));
            if f.cold && (changed || f.mtime != before) {
                // back to the state file (the cold file's line is older)
                f.cold = false;
                self.dirty = true;
            }
            if changed {
                todo.push(i);
            }
            if f.watched
                && let Some(w) = &mut self.watch
            {
                // its own watch while it may be written (see `watch`);
                // polled while it cannot have one
                if f.mtime >= t - COLD_SECS {
                    f.unreported = !w.file(&f.path);
                } else {
                    w.forget_file(&f.path);
                    f.unreported = false;
                }
            }
        }
        self.read_order(&mut todo);
        let mut budget = self.o.read_per_pass;
        let mut buf = std::mem::take(&mut self.buf);
        for i in todo {
            if budget == 0 {
                break;
            }
            let kind = self.files[i].kind.unwrap_or(Kind::Claude);
            let mut found = Found::default();
            self.fs_ops += 1;
            let seen = &mut self.seen;
            let res = self.files[i].read_new(&mut budget, &mut buf, |line, ctx| parse::parse_line(kind, line, ctx, seen, &mut found));
            if let Ok(nb) = res {
                self.bytes_read += nb;
                if nb > 0 {
                    self.dirty = true;
                    if kind == Kind::Grok {
                        grok_side_files(&mut self.files[i], &mut found);
                    }
                }
            }
            self.account(i, kind, found, t);
        }
        buf.clear();
        if buf.capacity() > 4 * tail::CHUNK {
            buf = Vec::new();
        }
        self.buf = buf;
        self.reconcile(t);
        self.pass_opencode(t);
        self.fs_ops += self.oc.iter_mut().map(|d| std::mem::take(&mut d.fs_ops)).sum::<u64>();
        // rates over the time since the last pass (each tick until the next
        // pass carries them, so the stored minutes add up to the tokens)
        let dt = if self.last_pass_t == 0 { self.o.scan_secs } else { (t - self.last_pass_t).max(1) } as f64;
        for k in 0..NKINDS {
            let a = &self.acc[k];
            self.rates[k] = [
                a.inp as f64 * 60.0 / dt,
                a.out as f64 * 60.0 / dt,
                a.cache_r as f64 * 60.0 / dt,
                a.cache_w as f64 * 60.0 / dt,
                a.reason as f64 * 60.0 / dt,
                a.cost.unwrap_or(0.0) * 3600.0 / dt,
            ];
            self.acc[k] = Usage::default();
        }
        // active sessions: a main log written in the last 5 minutes
        let mut seen: Vec<(Kind, &str)> = Vec::new();
        for f in &self.files {
            if f.ctx.sub || f.mtime < t - ACTIVE_SECS {
                continue;
            }
            let Some(k) = f.kind else { continue };
            let key = if f.ctx.session.is_empty() { f.path.to_str().unwrap_or("") } else { f.ctx.session.as_str() };
            if !seen.iter().any(|(sk, s)| *sk == k && *s == key) {
                seen.push((k, key));
            }
        }
        self.ses = [0; NKINDS];
        for (k, _) in seen {
            self.ses[k as usize] += 1;
        }
        let min_m = t / 60 - 60;
        self.spark.retain(|(m, _)| *m > min_m);
        for f in &mut self.files {
            if !f.spark.is_empty() {
                f.spark.retain(|(m, _)| *m > min_m);
            }
        }
        if self.dirty && t - self.last_save_t >= SAVE_SECS {
            self.save(t);
        }
        self.last_pass_t = t;
        self.passes += 1;
        self.pass_ns = sys::mono_ns() - t0;
    }

    /// Start watching (once), and apply what the system reported since the
    /// last pass: directories to list again (at this pass's discovery),
    /// logs and OpenCode databases to stat. Every RESCAN_SECS every
    /// watched directory is looked at again (logs: see `pass`).
    fn take_events(&mut self, t: i64) {
        if !self.watch_tried {
            self.watch_tried = true;
            if self.o.watch {
                self.watch = watch::Watch::new();
            }
            self.next_rescan = t + RESCAN_SECS;
        }
        let Some(w) = &mut self.watch else { return };
        w.drain(&mut self.evs);
        let mut lost = false;
        for e in std::mem::take(&mut self.evs) {
            match e {
                watch::Ev::All => lost = true,
                watch::Ev::Dir(d) => {
                    if let Some(ent) = self.dirs.get_mut(&d) {
                        ent.invalid = true;
                        self.next_discover = t;
                    }
                }
                watch::Ev::File(p) => {
                    if let Some(&i) = self.index.get(&p) {
                        self.files[i].poke = true;
                    } else if let Some(db) = self.oc.iter_mut().find(|d| p.as_os_str().as_encoded_bytes().starts_with(d.path.as_os_str().as_encoded_bytes())) {
                        // the database, its -wal (or -shm, -journal)
                        db.poke = true;
                    }
                }
            }
        }
        if lost || t >= self.next_rescan {
            self.next_rescan = t + RESCAN_SECS;
            for d in self.dirs.values_mut() {
                d.invalid = true;
            }
            self.next_discover = t;
        }
        if lost {
            for f in &mut self.files {
                f.poke = true;
            }
            for d in &mut self.oc {
                d.poke = true;
            }
        }
    }

    /// Newest first, so a backlog (first start, or after a pause) does not
    /// hold up the sessions that are running: the logs written in the last
    /// day, then older ones backwards. A Claude session's log comes before
    /// the pending logs of its subagents (`<session>/`), as if written with
    /// the newest of them: a forked subagent's log starts with copies of
    /// some of the session's responses (counted once, see `parse::Seen`),
    /// which the session's log then counts, as it did when they were
    /// written. A resumed subagent's log starts with a copy of the whole log
    /// it resumes; whichever of the two is read first counts the copies,
    /// and both logs' active minutes follow them (`Found::copied`), so the
    /// day rows come out the same.
    fn read_order(&self, todo: &mut [usize]) {
        if todo.len() < 2 {
            return;
        }
        let files = &self.files;
        // a subagent's log: its session's log, `<session>.jsonl`
        let session_of = |i: usize| -> Option<PathBuf> {
            let p = files[i].path.as_path();
            let d = p.parent().filter(|d| files[i].kind == Some(Kind::Claude) && d.file_name().is_some_and(|n| n == "subagents"))?;
            let s = d.parent()?;
            Some(s.with_extension("jsonl"))
        };
        let mut newest: HashMap<PathBuf, i64> = HashMap::new();
        for &i in todo.iter() {
            if let Some(s) = session_of(i) {
                let e = newest.entry(s).or_insert(i64::MIN);
                *e = (*e).max(files[i].mtime);
            }
        }
        let mut keyed: Vec<(i64, bool, usize)> = todo
            .iter()
            .map(|&i| match session_of(i) {
                Some(_) => (files[i].mtime, true, i),
                None => (newest.get(&files[i].path).map_or(files[i].mtime, |&n| n.max(files[i].mtime)), false, i),
            })
            .collect();
        keyed.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then_with(|| files[a.2].path.cmp(&files[b.2].path)));
        for (slot, k) in todo.iter_mut().zip(keyed) {
            *slot = k.2;
        }
    }

    fn account(&mut self, i: usize, kind: Kind, found: Found, t: i64) {
        let (cwd, sub, mtime) = {
            let f = &self.files[i];
            (f.ctx.cwd.clone(), f.ctx.sub, f.mtime)
        };
        let repo = if found.events.is_empty() { String::new() } else { self.repo_of(&cwd).0 };
        let cutoff = t - self.o.retention;
        let mut copied = found.copied.into_iter().peekable();
        let n = found.events.len();
        for (j, ev) in found.events.into_iter().map(Some).chain(std::iter::once(None)).enumerate() {
            // a response counted from the log it was copied from: this
            // log's minute moves on, as it does there
            while let Some(&(_, ts)) = copied.peek().filter(|(at, _)| *at <= j || j == n) {
                let ts = if ts > 0 { ts } else { mtime };
                if ts >= cutoff {
                    self.files[i].last_min = ts / 60;
                }
                copied.next();
            }
            let Some(ev) = ev else { break };
            let ts = if ev.ts > 0 { ev.ts } else { mtime };
            if let Some(c) = self.capture.as_mut() {
                c.push(backfill::Captured { kind, ts, u: ev.usage, file: i, sub });
            }
            let tok = ev.usage.tk();
            if ts >= self.start_t - 1 && ts > t - LIVE_LAG_SECS {
                self.acc[kind as usize].add(&ev.usage);
                let f = &mut self.files[i];
                f.recent.push((ts, tok));
                if f.recent.len() > 256 {
                    f.recent.drain(..128);
                }
                match self.spark.last_mut() {
                    Some((m, v)) if *m == t / 60 => parse::tk_add(v, &tok),
                    _ => self.spark.push((t / 60, tok)),
                }
            }
            if tok.iter().any(|&x| x > 0) && ts > t - 3600 {
                let m = ts.div_euclid(60);
                let sp = &mut self.files[i].spark;
                if let Some((_, v)) = sp.iter_mut().find(|(x, _)| *x == m) {
                    parse::tk_add(v, &tok);
                } else {
                    sp.push((m, tok));
                }
            }
            if ts < cutoff {
                continue;
            }
            let day = local_day(ts);
            let f = &mut self.files[i];
            let new_session = !sub && f.last_day != day;
            if new_session {
                f.last_day = day.clone();
            }
            let new_min = ts / 60 != f.last_min;
            f.last_min = ts / 60;
            let row = self.days.entry((day, kind, ev.model, repo.clone())).or_default();
            if ev.usage.cost.is_none() {
                row.unpriced = row.unpriced.saturating_add(ev.usage.tokens());
            }
            row.u.add(&ev.usage);
            row.reqs = row.reqs.saturating_add(1);
            row.sessions = row.sessions.saturating_add(new_session as u64);
            row.active_min = row.active_min.saturating_add(new_min as u64);
        }
        for l in found.limits {
            match self.limits.iter_mut().find(|(k, x)| *k == kind && x.name == l.name) {
                Some((_, x)) if x.ts <= l.ts => *x = l,
                Some(_) => {}
                None => self.limits.push((kind, l)),
            }
        }
    }

    /// Prefer the cost a Claude session logged (`cost-state`, see
    /// `parse::claude`) to the estimate. Once every log of the session (its
    /// file and `<session>/subagents/`) is read, each model's day row gets
    /// what the logged cost has beyond the session's estimate, on the day of
    /// the session's last response. Never below the estimate; a later
    /// `cost-state` replaces the earlier figure.
    fn reconcile(&mut self, t: i64) {
        for i in 0..self.files.len() {
            let f = &self.files[i];
            if f.kind != Some(Kind::Claude) || !f.ctx.pending {
                continue;
            }
            if f.ctx.sub || f.ctx.foreign {
                self.files[i].ctx.pending = false;
                continue;
            }
            // the session's log and the logs below `<session>/`: a range
            // of the sorted index
            let dir = f.path.with_extension("");
            let mut ours = vec![i];
            ours.extend(self.index.range(dir.clone()..).take_while(|(p, _)| p.starts_with(&dir)).map(|(_, &j)| j).filter(|&j| j != i));
            if ours.iter().any(|&j| self.files[j].off < self.files[j].size || self.files[j].skipping) {
                continue;
            }
            let mut est: Vec<(String, f64)> = Vec::new();
            for &j in &ours {
                for (m, c) in &self.files[j].ctx.costs {
                    parse::add_to(&mut est, m, *c);
                }
            }
            let ts = if f.ctx.last_ts > 0 { f.ctx.last_ts } else { f.mtime };
            let (cwd, logged) = (f.ctx.cwd.clone(), f.ctx.logged.clone());
            let repo = self.repo_of(&cwd).0;
            for (model, lg) in logged {
                let f = &mut self.files[i];
                let delta = (lg - parse::get_of(&est, &model)).max(0.0) - parse::get_of(&f.ctx.adj, &model);
                if delta.abs() < 1e-9 {
                    continue;
                }
                parse::add_to(&mut f.ctx.adj, &model, delta);
                f.ctx.sum.cost = Some(f.ctx.sum.cost.unwrap_or(0.0) + delta);
                if ts >= t - self.o.retention {
                    let row = self.days.entry((local_day(ts), Kind::Claude, model, repo.clone())).or_default();
                    row.u.cost = Some(row.u.cost.unwrap_or(0.0) + delta);
                }
            }
            self.files[i].ctx.pending = false;
            self.dirty = true;
        }
    }

    fn set_series(&mut self, now: i64, reg: &mut Registry, s: &mut Sample) {
        let tok_ids = |reg: &mut Registry, pre: &str| -> Ids {
            let mut tok = [0u32; 6];
            for (j, f) in TOK_FIELDS.iter().enumerate() {
                tok[j] = reg.add(&format!("{pre}{f}"), if j == 5 { COST_SCALE } else { 1 });
            }
            Ids { tok, ses: 0 }
        };
        for k in KINDS {
            let ki = k as usize;
            if self.ids[ki].is_none() && (self.ses[ki] > 0 || self.rates[ki].iter().any(|&r| r > 0.0)) {
                let mut ids = tok_ids(reg, &format!("tok.{}.", k.name()));
                ids.ses = reg.add(&format!("ses.{}", k.name()), 1);
                self.ids[ki] = Some(ids);
            }
        }
        if self.tot_ids.is_none() && self.ids.iter().any(Option::is_some) {
            let ids = tok_ids(reg, "tok.");
            let ses = reg.add("ses", 1);
            self.tot_ids = Some((ids, ses));
        }
        let mut tot = [0.0; 6];
        let mut ses = 0;
        let mut any_cost = false;
        for k in KINDS {
            let ki = k as usize;
            let Some(ids) = self.ids[ki] else { continue };
            let cost_known = self.rates[ki][5] != 0.0 || self.cost_known(k);
            for (j, t) in tot.iter_mut().enumerate() {
                // no cost series for a kind whose cost is never known
                if j == 5 && !cost_known {
                    continue;
                }
                s.set_f(ids.tok[j], if j == 5 { COST_SCALE } else { 1 }, self.rates[ki][j]);
                *t += self.rates[ki][j];
                any_cost |= j == 5;
            }
            s.set(ids.ses, self.ses[ki] as i64);
            ses += self.ses[ki];
        }
        if let Some((ids, sid)) = self.tot_ids {
            for (j, t) in tot.iter().enumerate() {
                if j == 5 && !any_cost {
                    continue;
                }
                s.set_f(ids.tok[j], if j == 5 { COST_SCALE } else { 1 }, *t);
            }
            s.set(sid, ses as i64);
        }
        for (k, l) in self.limits.iter().filter(|(_, l)| l.current(now)) {
            let name = format!("lim.{}.{}", k.name(), l.name);
            let id = match self.lim_ids.get(&name) {
                Some(&id) => id,
                None => {
                    let id = reg.add(&name, 10);
                    self.lim_ids.insert(name, id);
                    id
                }
            };
            s.set_f(id, 10, l.used_pct);
        }
    }

    /// Whether this kind's logs give a cost (or the price table knows its
    /// models): Copilot never does.
    fn cost_known(&self, k: Kind) -> bool {
        k != Kind::Copilot && self.files.iter().any(|f| f.kind == Some(k) && f.ctx.sum.cost.is_some())
    }

    // ------------------------------------------------------------ live list

    /// The JSON answer to `g`: live sessions, today's totals per kind, plan
    /// limits, the last hour's tokens per minute and (since > 0) the per-day
    /// table from that time. `details`: session ids, paths, branches and
    /// titles are included (the Unix socket, or `agent_details = "all"`).
    pub fn write_json(&mut self, out: &mut String, now: i64, since: i64, details: bool) {
        self.write_json_with_jobs(out, now, since, details, &[], 0, 0);
    }

    /// Same as `write_json`, linking live `agent-coord` jobs onto the sessions
    /// that own them (process tree descent, worktree/agent name, or repo).
    /// `flags`: the `g` request's (`proto::AGENTS_PERIODS`, `AGENTS_SKIP_*`).
    /// `days`: a period of the last `days` days besides the usual ones (0: none).
    #[allow(clippy::too_many_arguments)]
    pub fn write_json_with_jobs(&mut self, out: &mut String, now: i64, since: i64, details: bool, jobs: &[crate::links::JobLink], flags: u8, days: u16) {
        let periods = flags & crate::proto::AGENTS_PERIODS != 0;
        let skip = flags & crate::proto::AGENTS_SKIP;
        self.refresh_procs();
        let mut live = self.live(now, skip);
        attach_jobs(&mut live, &self.procs, jobs);
        out.push_str("{\"t\":");
        let _ = write!(out, "{now},\"details\":{details},\"kinds\":[");
        for (i, k) in self.kinds_present().iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&q(k.name()));
        }
        out.push_str("],\"live\":[");
        for (i, s) in live.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            s.json(out, details);
        }
        // the live sessions' models without a price (cost unknown)
        out.push_str("],\"unpriced\":");
        write_unpriced(out, live.iter().filter(|s| s.u.cost.is_none() && s.u.tokens() > 0).map(|s| s.model.as_str()));
        out.push_str(",\"today\":");
        let today = local_day(now);
        self.write_kinds(out, &today, &today);
        if periods {
            // calendar days, today included
            out.push_str(",\"periods\":[");
            let yesterday = local_day_back(now, 1);
            let mut list = vec![
                ("today".to_string(), today.clone(), today.clone()),
                ("yesterday".to_string(), yesterday.clone(), yesterday),
                ("7d".to_string(), local_day_back(now, 6), today.clone()),
                ("30d".to_string(), local_day_back(now, 29), today.clone()),
            ];
            if days > 0 && days != 7 && days != 30 {
                list.push((format!("{days}d"), local_day_back(now, days as i64 - 1), today));
            }
            for (i, (name, from, to)) in list.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(out, "{{\"name\":{},\"from\":{},\"kinds\":", q(name), q(from));
                self.write_kinds(out, from, to);
                out.push('}');
            }
            out.push(']');
            // the oldest day kept: a period reaching back further has no more
            if let Some(((d, ..), _)) = self.days.first_key_value() {
                let _ = write!(out, ",\"oldest\":{}", q(d));
            }
        }
        out.push_str(",\"limits\":");
        write_limits(out, &self.limits, now);
        out.push_str(",\"spark\":[");
        let m0 = now / 60 - 59;
        for m in m0..=now / 60 {
            if m > m0 {
                out.push(',');
            }
            let v = self.spark.iter().find(|(x, _)| *x == m).map_or(0, |(_, v)| parse::counted(v, skip));
            let _ = write!(out, "{v}");
        }
        out.push_str("],\"days\":");
        write_days(out, &self.days, since, details);
        // how logs are looked at, and what that has cost
        let _ = write!(
            out,
            ",\"scan\":{{\"mode\":{},\"dirs\":{},\"watched\":{},\"logs\":{},\"fs_ops\":{},\"passes\":{}}}",
            q(self.watch.as_ref().map_or("poll", watch::Watch::mode)),
            self.dirs.len(),
            self.dirs.values().filter(|d| d.watched).count(),
            self.files.iter().filter(|f| f.kind != Some(Kind::OpenCode)).count(),
            self.fs_ops,
            self.passes
        );
        if let Some(why) = &self.unsaved {
            out.push_str(",\"unsaved\":");
            out.push_str(&q(why));
        }
        out.push('}');
    }

    /// Per-kind totals of the local days from..=to (YYYY-MM-DD) as a JSON array.
    /// Today's cost (local day of `now`, USD) per kind, the kinds with any
    /// cost only, for alert rules (`agents.<kind>.cost.today`).
    pub fn cost_today(&self, now: i64) -> Vec<(&'static str, f64)> {
        let today = local_day(now);
        let mut out: Vec<(&'static str, f64)> = Vec::new();
        for ((d, k, _, _), r) in &self.days {
            let Some(c) = r.u.cost.filter(|c| *c > 0.0) else { continue };
            if *d != today {
                continue;
            }
            match out.iter_mut().find(|(n, _)| *n == k.name()) {
                Some((_, v)) => *v += c,
                None => out.push((k.name(), c)),
            }
        }
        out
    }

    fn write_kinds(&self, out: &mut String, from: &str, to: &str) {
        let mut per: BTreeMap<Kind, DayRow> = BTreeMap::new();
        for ((d, k, _, _), r) in &self.days {
            if d.as_str() >= from && d.as_str() <= to {
                per.entry(*k).or_default().add(r);
            }
        }
        out.push('[');
        for (i, (k, r)) in per.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{{\"kind\":{},", q(k.name()));
            usage_json(out, &r.u);
            let _ = write!(out, ",\"reqs\":{},\"sessions\":{},\"active_min\":{}", r.reqs, r.sessions, r.active_min);
            // models of this kind and period whose tokens have no cost
            let mut models = self
                .days
                .iter()
                .filter(|((d, kk, _, _), r)| kk == k && d.as_str() >= from && d.as_str() <= to && r.has_unpriced())
                .map(|((_, _, m, _), _)| m.as_str())
                .filter(|m| !m.is_empty() && !prices::has_price(m))
                .peekable();
            if models.peek().is_some() {
                out.push_str(",\"unpriced\":");
                write_unpriced(out, models);
            }
            out.push('}');
        }
        out.push(']');
    }

    /// Match live `agent-coord` jobs to live agent sessions (for `req::JOBS`).
    pub fn match_jobs(&mut self, now: i64, jobs: &[crate::links::JobLink], details: bool) -> Vec<crate::links::AgentLink> {
        if jobs.is_empty() {
            return Vec::new();
        }
        self.refresh_procs();
        let live = self.live(now, 0);
        let mut out = Vec::new();
        for j in jobs {
            if let Some(si) = best_session_for_job(&live, &self.procs, j) {
                let s = &live[si];
                out.push(crate::links::AgentLink {
                    lease: j.lease.clone(),
                    kind: s.kind.map_or("", Kind::name).to_string(),
                    session: if details { s.session.clone() } else { String::new() },
                });
            }
        }
        out
    }

    /// The sessions waiting for input (`agents.waiting` alert rules): a
    /// running agent whose turn has ended, so its state is idle, not
    /// working. It waits since its log's last write.
    pub fn waiting(&mut self, now: i64) -> Vec<crate::links::AgentWaiting> {
        self.refresh_procs();
        self.waiting_of_procs(now)
    }

    /// `waiting` with the process list as it is.
    fn waiting_of_procs(&mut self, now: i64) -> Vec<crate::links::AgentWaiting> {
        self.live(now, 0)
            .into_iter()
            .filter(|l| l.state == "idle" && l.pid > 0 && l.main)
            .map(|l| {
                let place = match (base(&l.repo), l.worktree.as_str()) {
                    ("", _) => base(&l.cwd).to_string(),
                    (r, "") => r.to_string(),
                    (r, w) => format!("{r}/{w}"),
                };
                crate::links::AgentWaiting { kind: l.kind.map_or("", Kind::name), session: l.session, since: l.last, place, title: l.title }
            })
            .collect()
    }

    fn refresh_procs(&mut self) {
        let now = sys::mono_ns();
        if self.procs_at_ns != 0 && now - self.procs_at_ns < 1_000_000_000 {
            return;
        }
        self.procs = procs::scan();
        let mut next = HashMap::new();
        self.cpu_pct.clear();
        for a in &self.procs {
            let key = (a.pid, a.start);
            if let Some(&(c0, t0)) = self.cpu_prev.get(&key)
                && now > t0
            {
                self.cpu_pct.insert(key, a.cpu_ns.saturating_sub(c0) as f64 / (now - t0) as f64 * 100.0);
            }
            next.insert(key, (a.cpu_ns, now));
        }
        self.cpu_prev = next;
        self.procs_at_ns = now;
    }

    /// Sessions to show: every running agent process (matched to the most
    /// recent session log of its kind and working directory), and every
    /// session whose log was written in the last 15 minutes.
    /// `skip`: the kinds of token the rates leave out (`proto::AGENTS_SKIP_*`).
    fn live(&mut self, now: i64, skip: u8) -> Vec<Live> {
        self.git_dirs.clear();
        // the sessions that can be listed: one written in the last 15
        // minutes, or one a running process could take (below), and not
        // the year of others
        let pc: Vec<(Kind, &str, String)> = self
            .procs
            .iter()
            .filter_map(|a| {
                let cwd = a.cwd.trim_end_matches('/');
                let k = a.kind.filter(|_| !cwd.is_empty())?;
                Some((k, cwd, cwd.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect()))
            })
            .collect();
        let claimable = |f: &Tail, k: Kind| {
            if f.ctx.sub || !pc.iter().any(|(pk, ..)| *pk == k) {
                return false;
            }
            let lc = f.ctx.cwd.trim_end_matches('/');
            // a Claude log's project folder (bytes: no path parsing for
            // each of a year of logs)
            let launch: &[u8] = if k == Kind::Claude {
                let p = f.path.as_os_str().as_encoded_bytes();
                let dir = p.iter().rposition(|&c| c == b'/').map_or(&p[..0], |e| &p[..e]);
                dir.iter().rposition(|&c| c == b'/').map_or(dir, |s| &dir[s + 1..])
            } else {
                b""
            };
            pc.iter().any(|(pk, cwd, enc)| {
                *pk == k
                    && (lc == *cwd
                        || (lc.len() > cwd.len() && lc.starts_with(cwd) && lc.as_bytes()[cwd.len()] == b'/')
                        || (!launch.is_empty() && launch == enc.as_bytes()))
            })
        };
        let mut want: std::collections::HashSet<(Kind, std::borrow::Cow<str>)> = std::collections::HashSet::new();
        for f in &self.files {
            let Some(k) = f.kind else { continue };
            if f.mtime >= now - HOT_SECS || claimable(f, k) {
                want.insert((k, session_of(f)));
            }
        }
        // group logs by session (a Claude subagent log joins its parent)
        let m0 = now / 60 - 59;
        let mut by: HashMap<(Kind, String), Live> = HashMap::new();
        for f in &self.files {
            let Some(k) = f.kind else { continue };
            let key = session_of(f);
            if !want.contains(&(k, std::borrow::Cow::Borrowed(key.as_ref()))) {
                continue;
            }
            let key = key.into_owned();
            let e = by.entry((k, key.clone())).or_insert_with(|| Live { kind: Some(k), session: key, ..Live::default() });
            e.u.add(&f.ctx.sum);
            e.last = e.last.max(f.mtime);
            if f.ctx.first_ts > 0 && (e.start == 0 || f.ctx.first_ts < e.start) {
                e.start = f.ctx.first_ts;
            }
            e.tok_min = f.recent.iter().filter(|(ts, _)| *ts > now - 60).fold(e.tok_min, |a, (_, v)| a.saturating_add(parse::counted(v, skip)));
            for (m, v) in &f.spark {
                if *m >= m0 && *m < m0 + 60 {
                    let x = &mut e.spark[(m - m0) as usize];
                    *x = x.saturating_add(parse::counted(v, skip));
                }
            }
            if !f.ctx.sub && f.mtime >= e.main_mtime {
                e.main_mtime = f.mtime;
                e.cwd = f.ctx.cwd.clone();
                e.branch = f.ctx.branch.clone();
                e.model = f.ctx.model.clone();
                e.title = f.ctx.title.clone();
                e.open = f.ctx.turn_open;
                e.main = true;
                if k == Kind::Claude {
                    e.launch = f.path.parent().and_then(|p| p.file_name()).map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                }
            } else if e.cwd.is_empty() {
                e.cwd = f.ctx.cwd.clone();
                e.model = f.ctx.model.clone();
            }
            if f.ctx.sub {
                e.subs += 1;
                if f.mtime >= now - WORKING_SECS || (f.ctx.turn_open && f.mtime >= now - OPEN_SECS) {
                    e.subs_active += 1;
                }
            }
            // Copilot's subagents log into the session's own log
            if f.ctx.bg > 0 && f.mtime >= now - OPEN_SECS {
                e.subs = e.subs.saturating_add(f.ctx.bg);
                e.subs_active = e.subs_active.saturating_add(f.ctx.bg);
            }
        }
        let mut out: Vec<Live> = Vec::new();
        let mut claimed: Vec<(Kind, String)> = Vec::new();
        let procs = std::mem::take(&mut self.procs);
        // each agent process takes the newest unclaimed main log of its kind
        // whose working directory is the process's, or (an agent that
        // changed directory) whose Claude project folder is the process's
        // directory; then the remaining processes a log below theirs
        let mut pick: Vec<Option<(Kind, String)>> = vec![None; procs.len()];
        for level in [2u8, 1] {
            for (i, a) in procs.iter().enumerate() {
                let Some(k) = a.kind else { continue };
                if pick[i].is_some() {
                    continue;
                }
                let cwd = a.cwd.trim_end_matches('/');
                let enc: String = cwd.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect();
                let score = |l: &Live| -> u8 {
                    let lc = l.cwd.trim_end_matches('/');
                    if !cwd.is_empty() && (lc == cwd || (!l.launch.is_empty() && l.launch == enc)) {
                        2
                    } else if !cwd.is_empty() && lc.len() > cwd.len() && lc.starts_with(cwd) && lc.as_bytes()[cwd.len()] == b'/' {
                        1
                    } else {
                        0
                    }
                };
                let best = by
                    .iter()
                    .filter(|((bk, key), l)| *bk == k && l.main && score(l) == level && !claimed.iter().any(|(ck, c)| ck == bk && c == key))
                    .max_by_key(|(_, l)| l.last)
                    .map(|(key, _)| key.clone());
                if let Some(key) = best {
                    claimed.push(key.clone());
                    pick[i] = Some(key);
                }
            }
        }
        for (a, key) in procs.iter().zip(pick) {
            let Some(k) = a.kind else { continue };
            let mut l = match key.and_then(|key| by.get(&key).cloned()) {
                Some(l) => l,
                None => Live { kind: Some(k), cwd: a.cwd.clone(), ..Live::default() },
            };
            l.pid = a.pid;
            l.rss = Some(a.rss);
            l.cpu = self.cpu_pct.get(&(a.pid, a.start)).copied();
            l.nprocs = a.nprocs;
            out.push(l);
        }
        self.procs = procs;
        for (key, l) in by {
            if l.main && l.last >= now - HOT_SECS && !claimed.contains(&key) {
                out.push(l);
            }
        }
        for l in &mut out {
            let (repo, wt) = self.repo_of(&l.cwd);
            l.repo = repo;
            l.worktree = wt;
            let busy = l.cpu.is_some_and(|c| c > 5.0);
            // a running agent whose turn is open is working while its log is
            // quiet (a long generation or tool run), for up to OPEN_SECS
            // so is one whose subagents work (background ones, after its
            // own turn ended)
            let open = l.pid > 0 && ((l.open && l.last >= now - OPEN_SECS) || l.subs_active > 0);
            l.state = if l.last >= now - WORKING_SECS || (l.pid > 0 && busy) || open {
                "working"
            } else if l.pid > 0 {
                "idle"
            } else {
                "recent"
            };
        }
        out.sort_by(|a, b| (a.state != "working").cmp(&(b.state != "working")).then(b.last.cmp(&a.last)));
        out.truncate(64);
        out
    }

    // ------------------------------------------------------------ state

    /// Write what changed (see `compact`, `append_journal`). False: it
    /// could not be written (it is tried again), or a newer build's files
    /// are left as they are.
    pub fn save(&mut self, now: i64) -> bool {
        let cutoff = local_day(now - self.o.retention);
        let before = self.days.len();
        self.days.retain(|(d, ..), _| *d >= cutoff);
        // rows the journal cannot drop
        self.compact_due |= self.days.len() < before;
        if self.unsaved.is_some() {
            // a newer build's files stay as they are
            if now - self.seen_pruned_t >= 86400 && !self.files.iter().any(|f| f.off < f.size) {
                self.seen_pruned_t = now;
                self.seen.prune(now - parse::SEEN_SECS);
            }
            self.seen.fresh.clear();
            self.dirty = false;
            self.last_save_t = now;
            return false;
        }
        // first: a log moved to the cold file leaves the state file after
        // it is written there
        self.compact_due |= self.save_cold(now);
        let recent = local_day_back(now, RECENT_DAYS - 1);
        self.save_old_days(&recent);
        let today = local_day(now);
        let compact = self.compact_due || self.journal_len == 0 || self.compact_day != today || self.journal_len > self.state_len.max(64 << 10);
        let ok = if compact { self.compact(now, &today, &recent) } else { self.append_journal(&recent) };
        if ok {
            self.dirty = false;
        }
        self.last_save_t = now;
        ok
    }

    /// A log's lines in the state file and journal: its `F` line, and its
    /// `S` line (per-minute tokens of the last hour, start hash) when it
    /// has one, so the graphs and tokens/min survive a restart, a rewrite
    /// after one too.
    fn log_lines(s: &mut String, f: &Tail) {
        write_log(s, 'F', f);
        if f.spark.is_empty() && f.head == 0 {
            return;
        }
        s.push_str("S\t");
        json::write_str(s, &f.path.to_string_lossy());
        let _ = write!(s, "\t{:x}\t", f.head);
        write_minutes(s, &f.spark);
        s.push('\n');
    }

    /// The host's per-minute tokens, plan limits and OpenCode cursors
    /// (`P`, `L`, `O`: small, written whole).
    fn misc_lines(&self, s: &mut String) {
        if !self.spark.is_empty() {
            s.push_str("P\t");
            write_minutes(s, &self.spark);
            s.push('\n');
        }
        for (k, l) in &self.limits {
            let _ = write!(s, "L\t{}\t", k.name());
            json::write_str(s, &l.name);
            let _ = writeln!(s, "\t{}\t{}\t{}", l.used_pct, l.resets_at, l.ts);
        }
        for db in &self.oc {
            s.push_str("O\t");
            json::write_str(s, &db.path.to_string_lossy());
            let _ = write!(s, "\t{}\t[", db.cursor);
            for (i, (t, id)) in db.ids.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(s, "[{t},");
                json::write_str(s, id);
                s.push(']');
            }
            s.push_str("]\n");
        }
    }

    /// Note what the state file and journal now hold (each log's lines,
    /// the recent day rows, the other lines).
    fn mark_saved(&mut self, recent: &str) {
        let mut buf = String::new();
        for f in self.files.iter_mut().filter(|f| !f.cold) {
            buf.clear();
            Self::log_lines(&mut buf, f);
            f.saved = parse::Seen::hash(&buf);
        }
        self.saved_days = self.days.iter().filter(|((d, ..), _)| d.as_str() >= recent).map(|(k, r)| (k.clone(), r.clone())).collect();
        buf.clear();
        self.misc_lines(&mut buf);
        self.saved_misc = parse::Seen::hash(&buf);
    }

    /// Write the whole state file, under a new generation, then start an
    /// empty journal of that generation (a crash between the two leaves a
    /// journal of the old one, which is not read).
    fn compact(&mut self, now: i64, today: &str, recent: &str) -> bool {
        // the journal's response keys go to the seen file first: a crash
        // after it leaves the journal they came from still valid
        if !self.save_seen(now) {
            return false;
        }
        let generation = self.generation + 1;
        let hot = self.files.iter().filter(|f| !f.cold).count();
        let mut s = String::with_capacity(hot * 320 + self.days.len() * 96 + 64);
        s.push_str(&header());
        let _ = writeln!(s, "G\t{generation}\t{today}");
        for f in self.files.iter().filter(|f| !f.cold) {
            Self::log_lines(&mut s, f);
        }
        write_day_rows(&mut s, self.days.iter().filter(|((d, ..), _)| d.as_str() >= recent));
        self.misc_lines(&mut s);
        if !(sys::mkdirp(&self.o.dir).is_ok() && sys::write_atomic(&self.o.dir, STATE_FILE, s.as_bytes()).is_ok()) {
            return false;
        }
        self.state_bytes += s.len() as u64;
        self.generation = generation;
        self.state_len = s.len() as u64;
        let j = format!("{}G\t{generation}\n", header());
        if sys::write_atomic(&self.o.dir, JOURNAL_FILE, j.as_bytes()).is_ok() {
            self.state_bytes += j.len() as u64;
            self.journal_len = j.len() as u64;
        } else {
            // the next save tries again
            self.journal_len = 0;
        }
        self.compact_day = today.to_string();
        self.compact_due = false;
        self.mark_saved(recent);
        true
    }

    /// Append what changed since the last save to the journal: one batch,
    /// ended by `E <lines> <hash>` (a batch without its `E` line, or whose
    /// hash differs, is a torn write: it and anything after it is ignored).
    fn append_journal(&mut self, recent: &str) -> bool {
        let mut b = String::new();
        let mut line = String::new();
        let mut hashes: Vec<(usize, u64)> = Vec::new();
        for (i, f) in self.files.iter().enumerate().filter(|(_, f)| !f.cold) {
            line.clear();
            Self::log_lines(&mut line, f);
            let h = parse::Seen::hash(&line);
            if h != f.saved {
                b.push_str(&line);
                hashes.push((i, h));
            }
        }
        let changed: Vec<(&DayKey, &DayRow)> = self.days.iter().filter(|(k, r)| k.0.as_str() >= recent && self.saved_days.get(*k) != Some(*r)).collect();
        write_day_rows(&mut b, changed.into_iter());
        line.clear();
        self.misc_lines(&mut line);
        let misc = parse::Seen::hash(&line);
        if misc != self.saved_misc {
            // the misc lines that follow are all there are
            b.push_str("M\n");
            b.push_str(&line);
        }
        // the Claude responses counted by these lines: a batch left out
        // (torn, damaged) leaves its keys out with its offsets
        write_seen(&mut b, &self.seen.fresh);
        if b.is_empty() {
            return true;
        }
        let n = b.lines().count();
        let h = parse::Seen::hash(&b);
        let _ = writeln!(b, "E\t{n}\t{h:x}");
        let ok = std::fs::OpenOptions::new()
            .append(true)
            .open(self.o.dir.join(JOURNAL_FILE))
            .and_then(|mut f| {
                std::io::Write::write_all(&mut f, b.as_bytes())?;
                sys::fsync(&f)
            })
            .is_ok();
        if !ok {
            // a write that may have left part of a batch: start over
            self.journal_len = 0;
            return false;
        }
        self.state_bytes += b.len() as u64;
        self.journal_len += b.len() as u64;
        for (i, h) in hashes {
            self.files[i].saved = h;
        }
        for (k, r) in self.days.iter().filter(|((d, ..), _)| d.as_str() >= recent) {
            self.saved_days.insert(k.clone(), r.clone());
        }
        self.saved_misc = misc;
        self.journal_keys.append(&mut self.seen.fresh);
        true
    }

    /// Choose the logs of the cold file (quiet for COLD_SECS, read to their
    /// end, nothing pending, no minutes of the last hour) and write it when
    /// they differ from what it holds: at the first save, then at most
    /// daily, or sooner when COLD_BATCH quiet logs wait in the state file.
    /// A log that changed since went back to the state file (whose line
    /// wins when both have one) and leaves the cold file at its next write;
    /// a deleted one is forgotten then.
    /// Returns whether logs left the state file for it.
    fn save_cold(&mut self, now: i64) -> bool {
        let cutoff = now - COLD_SECS;
        let quiet = |f: &Tail| f.kind.is_some() && f.mtime < cutoff && f.off >= f.size && !f.skipping && !f.ctx.pending && f.spark.is_empty();
        let waiting = self.files.iter().filter(|f| !f.cold && quiet(f)).count();
        if self.cold_t != 0 && now - self.cold_t < COLD_EVERY_SECS && waiting < COLD_BATCH {
            return false;
        }
        let mut list: Vec<&Tail> = self.files.iter().filter(|f| quiet(f)).collect();
        list.sort_by(|a, b| a.path.cmp(&b.path));
        let mut s = String::with_capacity(list.len() * 400 + 32);
        s.push_str(&header());
        for f in list {
            write_log(&mut s, 'C', f);
        }
        let h = parse::Seen::hash(&s);
        if h != self.cold_hash {
            if !(sys::mkdirp(&self.o.dir).is_ok() && sys::write_atomic(&self.o.dir, COLD_FILE, s.as_bytes()).is_ok()) {
                return false;
            }
            self.cold_hash = h;
        }
        let mut left = false;
        for f in &mut self.files {
            let q = quiet(f);
            left |= q && !f.cold;
            f.cold = q;
        }
        self.cold_t = now;
        left
    }

    /// The days file, when its rows differ from what was last written.
    fn save_old_days(&mut self, recent: &str) {
        let mut s = header();
        write_day_rows(&mut s, self.days.iter().filter(|((d, ..), _)| d.as_str() < recent));
        let h = parse::Seen::hash(&s);
        if h == self.days_hash {
            return;
        }
        if sys::mkdirp(&self.o.dir).is_ok() && sys::write_atomic(&self.o.dir, DAYS_FILE, s.as_bytes()).is_ok() {
            self.days_hash = h;
        }
    }

    /// The counted Claude responses (at a compaction): the journal's and
    /// new ones appended to the seen file; the whole file rewritten after
    /// forgetting old ones (at most daily, and not while a backlog is
    /// read: its old responses may still be copied by a later log) or when
    /// it was never written.
    fn save_seen(&mut self, now: i64) -> bool {
        let backlog = self.files.iter().any(|f| f.off < f.size);
        let mut full = !self.seen_written;
        if !backlog && now - self.seen_pruned_t >= 86400 {
            self.seen_pruned_t = now;
            full |= self.seen.prune(now - parse::SEEN_SECS);
        }
        let ok = if full {
            let all: Vec<(u64, i64)> = self.seen.keys.iter().map(|(h, t)| (*h, *t)).collect();
            let mut s = header();
            write_seen(&mut s, &all);
            sys::mkdirp(&self.o.dir).is_ok() && sys::write_atomic(&self.o.dir, SEEN_FILE, s.as_bytes()).is_ok()
        } else if self.seen.fresh.is_empty() && self.journal_keys.is_empty() {
            true
        } else {
            let mut s = String::new();
            write_seen(&mut s, &self.journal_keys);
            write_seen(&mut s, &self.seen.fresh);
            std::fs::OpenOptions::new()
                .append(true)
                .open(self.o.dir.join(SEEN_FILE))
                .and_then(|mut f| {
                    std::io::Write::write_all(&mut f, s.as_bytes())?;
                    sys::fsync(&f)
                })
                .is_ok()
        };
        if ok {
            self.seen_written = true;
            self.seen.fresh.clear();
            self.journal_keys.clear();
        }
        ok
    }

    fn load(&mut self) {
        if self.loaded {
            return;
        }
        self.loaded = true;
        let dir = self.o.dir.clone();
        let read = |name: &str| {
            std::fs::read(dir.join(name)).ok().map(|b| String::from_utf8(b).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()))
        };
        let (days, cold, state, seen, journal) = (read(DAYS_FILE), read(COLD_FILE), read(STATE_FILE), read(SEEN_FILE), read(JOURNAL_FILE));
        // a newer build's files may mean something this one would misread
        // (count tokens twice): none is read or written over, and this
        // run counts from scratch in memory
        for (name, text) in [(STATE_FILE, &state), (COLD_FILE, &cold), (DAYS_FILE, &days), (SEEN_FILE, &seen), (JOURNAL_FILE, &journal)] {
            if let Some(v) = text.as_deref().and_then(format_of).filter(|&v| v > FORMAT) {
                let why = format!(
                    "{} is format {v}, newer than this build's {FORMAT}: not read or written; counting from scratch without saving",
                    dir.join(name).display()
                );
                eprintln!("bedside: agents: {why}");
                self.unsaved = Some(why);
                return;
            }
        }
        // older days from their own file (read even without a state file,
        // which the next save would otherwise write over with nothing); the
        // state file's rows (newer, or an older version's, which kept them
        // all there) win
        if let Some(text) = &days {
            self.days = parse_state(text).days;
        }
        // quiet logs from the cold file; the state file's line of a log in
        // both (it changed since the cold file was written) wins
        if let Some(text) = &cold {
            self.cold_hash = parse::Seen::hash(text);
            for f in parse_state(text).files {
                self.index.insert(f.path.clone(), self.files.len());
                self.files.push(f);
            }
        }
        let Some(text) = state else { return };
        let mut st = parse_state(&text);
        // then what changed since it was written
        if let Some(j) = &journal {
            let (valid, torn) = replay(&mut st, j);
            self.journal_len = valid as u64;
            // a torn tail is cut off by writing the state file again
            self.compact_due = torn;
        }
        self.generation = st.generation;
        self.compact_day = std::mem::take(&mut st.compact_day);
        self.journal_keys = std::mem::take(&mut st.journal_keys);
        self.state_len = text.len() as u64;
        self.days.extend(st.days);
        self.limits = st.limits;
        // an older version kept the keys in the state file; now their own
        self.seen = st.seen;
        if let Some(seen) = &seen {
            self.seen.keys.extend(parse_state(seen).seen.keys);
            // as read: the file holds them all until something is added
            self.seen_written = !text.contains("\nK\t");
        }
        for (path, cursor, ids) in st.opencode {
            let mut db = opencode::Db::new(path, self.o.dir.clone());
            db.cursor = cursor;
            db.ids = ids;
            self.oc.push(db);
        }
        for f in st.files {
            match self.index.get(&f.path) {
                Some(&i) => self.files[i] = f,
                None => {
                    self.index.insert(f.path.clone(), self.files.len());
                    self.files.push(f);
                }
            }
        }
        for (path, head, spark) in st.minutes {
            if let Some(&i) = self.index.get(&path) {
                self.files[i].head = head;
                self.files[i].spark = spark;
            }
        }
        self.spark = st.spark;
        // the journal goes on from here (a compaction on another day than
        // the state file's comes at the first save)
        if self.journal_len > 0 {
            self.mark_saved(&local_day_back(sys::now(), RECENT_DAYS - 1));
        }
    }

    /// A reloaded `[retention] agents`.
    pub fn set_retention(&mut self, secs: i64) {
        self.o.retention = secs;
    }

    /// Fold the journal into the state file now (`agents-backfill`, which
    /// edits the state file's lines, with the daemon stopped).
    /// Fails when it could not be written, or when a newer build's files
    /// are there (they are left as they are).
    pub fn compact_now(&mut self) -> std::io::Result<()> {
        if let Some(why) = &self.unsaved {
            return Err(std::io::Error::other(why.clone()));
        }
        self.compact_due = true;
        if self.save(sys::now()) && !self.compact_due {
            Ok(())
        } else {
            Err(std::io::Error::other(format!("could not write {}", self.o.dir.join(STATE_FILE).display())))
        }
    }

    pub fn shutdown(&mut self) {
        self.save(sys::now());
        // a running query is killed (and reaped) with its Db
        self.oc.clear();
    }

    #[cfg(test)]
    pub fn file_count(&self) -> usize {
        self.files.len()
    }
}

/// The session a log belongs to (its path when it has no session id).
fn session_of(f: &Tail) -> std::borrow::Cow<'_, str> {
    if f.ctx.session.is_empty() { f.path.to_string_lossy() } else { std::borrow::Cow::Borrowed(f.ctx.session.as_str()) }
}

/// A session row of the live list.
#[derive(Clone, Debug)]
struct Live {
    kind: Option<Kind>,
    session: String,
    pid: i32,
    cwd: String,
    repo: String,
    worktree: String,
    branch: String,
    model: String,
    title: String,
    state: &'static str,
    start: i64,
    last: i64,
    main_mtime: i64,
    main: bool,
    /// the main log's turn is in progress
    open: bool,
    /// Claude: the project folder of the main log (the launch directory,
    /// each non-alphanumeric character as '-')
    launch: String,
    subs: u32,
    /// subagents working now: written in the last WORKING_SECS, or in a
    /// turn (a long generation or tool run) that has not ended
    subs_active: u32,
    cpu: Option<f64>,
    rss: Option<u64>,
    nprocs: u32,
    tok_min: u64,
    u: Usage,
    spark: [u64; 60],
    jobs: Vec<String>,
    jobs_cpu_h: f64,
    jobs_mem_peak: u64,
}

impl Default for Live {
    fn default() -> Self {
        Live {
            kind: None,
            session: String::new(),
            pid: 0,
            cwd: String::new(),
            repo: String::new(),
            worktree: String::new(),
            branch: String::new(),
            model: String::new(),
            title: String::new(),
            state: "",
            start: 0,
            last: 0,
            main_mtime: 0,
            main: false,
            open: false,
            launch: String::new(),
            subs: 0,
            subs_active: 0,
            cpu: None,
            rss: None,
            nprocs: 0,
            tok_min: 0,
            u: Usage::default(),
            spark: [0; 60],
            jobs: Vec::new(),
            jobs_cpu_h: 0.0,
            jobs_mem_peak: 0,
        }
    }
}

/// Score how strongly a live agent session owns an `agent-coord` job:
/// 4 = lease PID descends from the agent process tree,
/// 3 = lease agent name matches the session's worktree/cwd folder,
/// 2 = lease label starts with the session's worktree name,
/// 1 = lease repo matches the session's repo.
fn job_match_score(s: &Live, procs: &[procs::Agent], j: &crate::links::JobLink) -> u8 {
    if j.pid > 0 && s.pid > 0 && procs.iter().any(|p| p.pid == s.pid && p.pids.contains(&j.pid)) {
        return 4;
    }
    if !j.agent.is_empty() {
        let cwd_base = base(&s.cwd);
        let repo_base = base(&s.repo);
        if (!s.worktree.is_empty() && j.agent == s.worktree) || (!cwd_base.is_empty() && j.agent == cwd_base) || (!repo_base.is_empty() && j.agent == repo_base)
        {
            return 3;
        }
    }
    if !s.worktree.is_empty() && !j.label.is_empty() && j.label.starts_with(&s.worktree) {
        return 2;
    }
    if !j.repo.is_empty() && !s.repo.is_empty() {
        let jr = base(&j.repo);
        let sr = base(&s.repo);
        if j.repo == s.repo || (!jr.is_empty() && jr == sr) {
            return 1;
        }
    }
    0
}

fn best_session_for_job(live: &[Live], procs: &[procs::Agent], j: &crate::links::JobLink) -> Option<usize> {
    let mut best: Option<(usize, u8, bool, i64)> = None;
    for (i, s) in live.iter().enumerate() {
        let sc = job_match_score(s, procs, j);
        if sc == 0 {
            continue;
        }
        let working = s.state == "working";
        if best.is_none_or(|(_, bsc, bw, bl)| (sc, working, s.last) > (bsc, bw, bl)) {
            best = Some((i, sc, working, s.last));
        }
    }
    best.map(|(i, ..)| i)
}

fn attach_jobs(live: &mut [Live], procs: &[procs::Agent], jobs: &[crate::links::JobLink]) {
    for j in jobs {
        if let Some(si) = best_session_for_job(live, procs, j) {
            let s = &mut live[si];
            if !j.lease.is_empty() && !s.jobs.contains(&j.lease) {
                s.jobs.push(j.lease.clone());
            }
            s.jobs_cpu_h += j.cpu_h;
            s.jobs_mem_peak = s.jobs_mem_peak.max(j.mem_peak);
        }
    }
}

impl Live {
    fn json(&self, o: &mut String, details: bool) {
        let _ = write!(o, "{{\"kind\":{},\"pid\":{},\"state\":{},\"model\":{}", q(self.kind.map_or("", Kind::name)), self.pid, q(self.state), q(&self.model));
        if details {
            let _ = write!(
                o,
                ",\"session\":{},\"cwd\":{},\"repo\":{},\"worktree\":{},\"branch\":{},\"title\":{}",
                q(&self.session),
                q(&self.cwd),
                q(&self.repo),
                q(&self.worktree),
                q(&self.branch),
                q(&self.title)
            );
        }
        let _ = write!(
            o,
            ",\"start\":{},\"last\":{},\"subagents\":{},\"subs_active\":{},\"procs\":{},\"cpu\":",
            self.start, self.last, self.subs, self.subs_active, self.nprocs
        );
        match self.cpu {
            Some(c) => {
                let _ = write!(o, "{:.1}", c);
            }
            None => o.push_str("null"),
        }
        o.push_str(",\"rss\":");
        match self.rss {
            Some(r) => {
                let _ = write!(o, "{r}");
            }
            None => o.push_str("null"),
        }
        let _ = write!(o, ",\"tok_min\":{},", self.tok_min);
        usage_json(o, &self.u);
        if self.spark.iter().any(|&v| v > 0) {
            o.push_str(",\"spark\":[");
            for (i, &v) in self.spark.iter().enumerate() {
                if i > 0 {
                    o.push(',');
                }
                let _ = write!(o, "{v}");
            }
            o.push(']');
        }
        if !self.jobs.is_empty() {
            o.push_str(",\"jobs\":[");
            for (i, l) in self.jobs.iter().enumerate() {
                if i > 0 {
                    o.push(',');
                }
                json::write_str(o, l);
            }
            let _ = write!(o, "],\"jobs_cpu_h\":{:.3},\"jobs_mem_peak\":{}", self.jobs_cpu_h, self.jobs_mem_peak);
        }
        o.push('}');
    }
}

/// The models of `models` the price table does not know, each once, as a
/// JSON array (`"unpriced"`: the TUI says to add them to `prices.toml`).
fn write_unpriced<'a>(out: &mut String, models: impl Iterator<Item = &'a str>) {
    let mut seen: Vec<&str> = models.filter(|m| !m.is_empty() && !prices::has_price(m)).collect();
    seen.sort_unstable();
    seen.dedup();
    out.push('[');
    for (i, m) in seen.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&q(m));
    }
    out.push(']');
}

/// The plan limits that are current at `now` as a JSON array.
fn write_limits(out: &mut String, limits: &[(Kind, Limit)], now: i64) {
    out.push('[');
    for (i, (k, l)) in limits.iter().filter(|(_, l)| l.current(now)).enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ =
            write!(out, "{{\"kind\":{},\"name\":{},\"used_pct\":{:.1},\"resets_at\":{},\"ts\":{}}}", q(k.name()), q(&l.name), l.used_pct, l.resets_at, l.ts);
    }
    out.push(']');
}

/// The per-day table from `since` (0: none) as a JSON array.
pub fn write_days(out: &mut String, days: &BTreeMap<DayKey, DayRow>, since: i64, details: bool) {
    out.push('[');
    if since > 0 {
        let from = local_day(since);
        let mut first = true;
        for ((d, k, m, r), row) in days {
            if *d < from {
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            let _ = write!(out, "{{\"day\":{},\"kind\":{},\"model\":{},", q(d), q(k.name()), q(m));
            if details {
                let _ = write!(out, "\"repo\":{},", q(r));
            }
            usage_json(out, &row.u);
            let _ = write!(out, ",\"reqs\":{},\"sessions\":{},\"active_min\":{}}}", row.reqs, row.sessions, row.active_min);
        }
    }
    out.push(']');
}

#[derive(Default)]
pub struct State {
    pub files: Vec<Tail>,
    pub days: BTreeMap<DayKey, DayRow>,
    pub limits: Vec<(Kind, Limit)>,
    /// OpenCode databases: path, cursor (ms) and the ids counted near it
    pub opencode: Vec<(PathBuf, i64, opencode::Counted)>,
    pub seen: parse::Seen,
    /// `S` lines: a log's per-minute tokens and start hash
    pub minutes: Vec<(PathBuf, u64, Minutes)>,
    /// `P` line: the host's per-minute tokens
    pub spark: Minutes,
    /// `G` line: the state file's generation (its journal's must match),
    /// and the local day it was written
    pub generation: u64,
    pub compact_day: String,
    /// `K` lines of the journal's accepted batches
    pub journal_keys: Vec<(u64, i64)>,
    /// an `M` line: the `P`, `L` and `O` lines that follow are all of them
    pub misc: bool,
}

/// Apply the journal's complete batches to `st`, the state file's lines (a
/// journal of another generation is not read). Returns the length of the
/// journal's valid part, and whether bytes follow it (a torn last batch,
/// or a damaged one: it and anything after it are left out).
pub fn replay(st: &mut State, text: &str) -> (usize, bool) {
    let mut lines = text.split_inclusive('\n');
    let (Some(h), Some(g)) = (lines.next(), lines.next()) else { return (0, !text.is_empty()) };
    let generation = g.strip_prefix("G\t").and_then(|x| x.trim_end().parse::<u64>().ok());
    if !matches!(format_of(h), Some(v) if (1..=FORMAT).contains(&v)) || !g.ends_with('\n') || generation != Some(st.generation) {
        return (0, !text.is_empty());
    }
    let (mut start, mut valid, mut pos) = (h.len() + g.len(), h.len() + g.len(), h.len() + g.len());
    let mut n = 0;
    for l in lines {
        let at = pos;
        pos += l.len();
        if !l.ends_with('\n') {
            break;
        }
        let Some(e) = l.strip_prefix("E\t") else {
            n += 1;
            continue;
        };
        let batch = &text[start..at];
        let ok = e
            .trim_end()
            .split_once('\t')
            .is_some_and(|(c, hh)| c.parse::<usize>().ok() == Some(n) && u64::from_str_radix(hh, 16).ok() == Some(parse::Seen::hash(batch)));
        if !ok {
            break;
        }
        merge_state(st, parse_state(&(header() + batch)));
        start = pos;
        valid = pos;
        n = 0;
    }
    (valid, valid < text.len())
}

/// `b`, a later journal batch, over `st`.
fn merge_state(st: &mut State, b: State) {
    for f in b.files {
        match st.files.iter_mut().find(|x| x.path == f.path) {
            Some(x) => *x = f,
            None => st.files.push(f),
        }
    }
    for m in b.minutes {
        match st.minutes.iter_mut().find(|x| x.0 == m.0) {
            Some(x) => *x = m,
            None => st.minutes.push(m),
        }
    }
    st.days.extend(b.days);
    for (h, t) in b.seen.keys {
        st.seen.keys.insert(h, t);
        st.journal_keys.push((h, t));
    }
    if b.misc {
        st.limits = b.limits;
        st.opencode = b.opencode;
        st.spark = b.spark;
    }
}

/// `D` lines.
pub(super) fn write_day_rows<'a>(s: &mut String, rows: impl Iterator<Item = (&'a DayKey, &'a DayRow)>) {
    for ((d, k, m, r), row) in rows {
        let u = &row.u;
        let _ = write!(s, "D\t{d}\t{}\t", k.name());
        json::write_str(s, m);
        s.push('\t');
        json::write_str(s, r);
        let _ = write!(s, "\t{}\t{}\t{}\t{}\t{}\t", u.inp, u.out, u.cache_r, u.cache_w, u.reason);
        match u.cost {
            Some(c) => {
                let _ = write!(s, "{c}");
            }
            None => s.push('-'),
        }
        let _ = writeln!(s, "\t{}\t{}\t{}", row.reqs, row.sessions, row.active_min);
        // a line kind of its own: older builds skip it and keep the D line
        if row.unpriced > 0 {
            let _ = write!(s, "U\t{d}\t{}\t", k.name());
            json::write_str(s, m);
            s.push('\t');
            json::write_str(s, r);
            let _ = writeln!(s, "\t{}", row.unpriced);
        }
    }
}

/// A log's `F` line (state file), or its `C` line (cold file: the start
/// hash after the mtime, as it has no `S` line).
fn write_log(s: &mut String, tag: char, f: &Tail) {
    let Some(k) = f.kind else { return };
    let _ = write!(s, "{tag}\t{}\t{}\t{}\t{}\t{}\t", k.name(), f.dev, f.ino, f.off, f.mtime);
    if tag == 'C' {
        let _ = write!(s, "{:x}\t", f.head);
    }
    json::write_str(s, &f.last_day);
    let _ = write!(s, "\t{}\t", f.last_min);
    json::write_str(s, &f.path.to_string_lossy());
    s.push('\t');
    parse::write_ctx_json(&f.ctx, s);
    s.push('\n');
}

/// `K` lines: response key hashes by UTC day.
fn write_seen(s: &mut String, keys: &[(u64, i64)]) {
    let mut by_day: BTreeMap<i64, Vec<u64>> = BTreeMap::new();
    for (h, ts) in keys {
        by_day.entry(ts.div_euclid(86400) * 86400).or_default().push(*h);
    }
    for (d, mut hs) in by_day {
        hs.sort_unstable();
        let _ = write!(s, "K\t{d}\t");
        for (i, h) in hs.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            let _ = write!(s, "{h:x}");
        }
        s.push('\n');
    }
}

/// Per-minute token totals: (Unix minute, tokens).
pub type Minutes = Vec<(i64, parse::Tk)>;

/// "minute:input/cached/output,..." (an `S` or `P` line's list).
fn write_minutes(s: &mut String, v: &[(i64, parse::Tk)]) {
    for (i, (m, t)) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = write!(s, "{m}:{}/{}/{}", t[0], t[1], t[2]);
    }
}

/// An older version's "minute:tokens" (not split by kind) is dropped: the
/// graphs of the hour before the upgrade start empty.
fn read_minutes(s: &str) -> Minutes {
    s.split(',')
        .filter_map(|e| e.split_once(':'))
        .filter_map(|(m, t)| {
            let mut p = t.split('/').map(|x| x.parse::<u64>().ok());
            let v = [p.next()??, p.next()??, p.next()??];
            Some((m.parse().ok()?, v))
        })
        .collect()
}

fn unq(s: &str) -> Option<String> {
    json::parse(s).ok()?.as_str().map(str::to_string)
}

/// Read the state file's text (unknown or broken lines are skipped).
pub fn parse_state(text: &str) -> State {
    let mut st = State::default();
    let mut lines = text.lines();
    // another version's lines may mean something else: none are read (1:
    // the same lines, without a journal)
    if lines.next().is_none() || !matches!(format_of(text), Some(v) if (1..=FORMAT).contains(&v)) {
        return st;
    }
    for line in lines {
        let f: Vec<&str> = line.split('\t').collect();
        let num = |i: usize| f.get(i).and_then(|x| x.parse::<i64>().ok());
        let unum = |i: usize| f.get(i).and_then(|x| x.parse::<u64>().ok());
        match f.first().copied() {
            Some("F") if f.len() == 10 => {
                let (Some(k), Some(path), Some(ctx)) = (Kind::from_name(f[1]), unq(f[8]), parse::ctx_from_json(f[9])) else { continue };
                let (Some(dev), Some(ino), Some(off), Some(mtime)) = (unum(2), unum(3), unum(4), num(5)) else { continue };
                st.files.push(Tail {
                    path: PathBuf::from(path),
                    kind: Some(k),
                    dev,
                    ino,
                    off,
                    size: off,
                    mtime,
                    ctx,
                    last_day: unq(f[6]).unwrap_or_default(),
                    last_min: num(7).unwrap_or(0),
                    ..Tail::default()
                });
            }
            Some("C") if f.len() == 11 => {
                let (Some(k), Some(path), Some(ctx)) = (Kind::from_name(f[1]), unq(f[9]), parse::ctx_from_json(f[10])) else { continue };
                let (Some(dev), Some(ino), Some(off), Some(mtime)) = (unum(2), unum(3), unum(4), num(5)) else { continue };
                st.files.push(Tail {
                    path: PathBuf::from(path),
                    kind: Some(k),
                    dev,
                    ino,
                    off,
                    size: off,
                    mtime,
                    head: u64::from_str_radix(f[6], 16).unwrap_or(0),
                    ctx,
                    last_day: unq(f[7]).unwrap_or_default(),
                    last_min: num(8).unwrap_or(0),
                    cold: true,
                    ..Tail::default()
                });
            }
            Some("D") if f.len() == 14 => {
                let (Some(k), Some(m), Some(r)) = (Kind::from_name(f[2]), unq(f[3]), unq(f[4])) else { continue };
                let u = Usage {
                    inp: unum(5).unwrap_or(0),
                    out: unum(6).unwrap_or(0),
                    cache_r: unum(7).unwrap_or(0),
                    cache_w: unum(8).unwrap_or(0),
                    reason: unum(9).unwrap_or(0),
                    cost: f[10].parse::<f64>().ok().filter(|c| c.is_finite() && *c >= 0.0),
                };
                let row = DayRow { u, reqs: unum(11).unwrap_or(0), sessions: unum(12).unwrap_or(0), active_min: unum(13).unwrap_or(0), unpriced: 0 };
                st.days.insert((f[1].to_string(), k, m, r), row);
            }
            // the unpriced tokens of the D row before it
            Some("U") if f.len() == 6 => {
                let (Some(k), Some(m), Some(r), Some(n)) = (Kind::from_name(f[2]), unq(f[3]), unq(f[4]), unum(5)) else { continue };
                if let Some(row) = st.days.get_mut(&(f[1].to_string(), k, m, r)) {
                    row.unpriced = n;
                }
            }
            Some("L") if f.len() == 6 => {
                let (Some(k), Some(name)) = (Kind::from_name(f[1]), unq(f[2])) else { continue };
                let used_pct = f[3].parse::<f64>().ok().filter(|p| p.is_finite()).unwrap_or(0.0);
                st.limits.push((k, Limit { name, used_pct, resets_at: num(4).unwrap_or(0), ts: num(5).unwrap_or(0) }));
            }
            Some("O") if f.len() == 4 => {
                let (Some(path), Some(cursor)) = (unq(f[1]), num(2)) else { continue };
                let mut ids = Vec::new();
                if let Ok(v) = json::parse(f[3]) {
                    for e in v.as_arr().unwrap_or(&[]) {
                        let pair = e.as_arr().unwrap_or(&[]);
                        if let (Some(t), Some(id)) = (pair.first().and_then(json::Value::as_f64), pair.get(1).and_then(json::Value::as_str)) {
                            ids.push((t as i64, id.to_string()));
                        }
                    }
                }
                st.opencode.push((PathBuf::from(path), cursor, ids));
            }
            Some("S") if f.len() == 4 => {
                let Some(path) = unq(f[1]) else { continue };
                let head = u64::from_str_radix(f[2], 16).unwrap_or(0);
                st.minutes.push((PathBuf::from(path), head, read_minutes(f[3])));
            }
            Some("P") if f.len() == 2 => st.spark = read_minutes(f[1]),
            Some("G") if f.len() >= 2 => {
                st.generation = unum(1).unwrap_or(0);
                st.compact_day = f.get(2).map_or(String::new(), |d| d.to_string());
            }
            Some("M") if f.len() == 1 => st.misc = true,
            Some("K") if f.len() == 3 => {
                let Some(day) = num(1) else { continue };
                for h in f[2].split(',').filter_map(|x| u64::from_str_radix(x, 16).ok()) {
                    st.seen.keys.insert(h, day);
                }
            }
            _ => {}
        }
    }
    st
}

/// The `g` answer without a daemon: the per-day table and limits from the
/// state file (no live sessions).
pub fn offline_json(data_dir: &Path, now: i64, since: i64) -> String {
    let dir = data_dir.join("agents");
    let mut st = std::fs::read(dir.join(STATE_FILE)).map(|b| parse_state(&String::from_utf8_lossy(&b))).unwrap_or_default();
    if let Ok(j) = std::fs::read(dir.join(JOURNAL_FILE)) {
        replay(&mut st, &String::from_utf8_lossy(&j));
    }
    let mut o = format!("{{\"t\":{now},\"details\":true,\"offline\":true,\"kinds\":[],\"live\":[],\"today\":[],\"limits\":");
    write_limits(&mut o, &st.limits, now);
    o.push_str(",\"spark\":[],\"days\":");
    write_days(&mut o, &st.days, since, true);
    o.push('}');
    o
}

/// `bedside bench-agents [-n PASSES]` (development): the tracker over this
/// user's real logs with a throwaway state directory: the first-start
/// backfill (unbounded), then the cost of idle passes. Prints counts and
/// times only.
pub fn bench(cfg: &crate::config::Config, args: &crate::Args) -> std::io::Result<()> {
    let n: u64 = args.opt("-n").and_then(|v| v.parse().ok()).unwrap_or(20).max(1);
    let tmp = std::env::temp_dir().join(format!("bedside-bench-agents-{}", std::process::id()));
    let mut o = Opts::from_config(cfg);
    o.dir = tmp.clone();
    o.read_per_pass = usize::MAX / 2;
    let mut tr = Tracker::new(o);
    let mut t = sys::now();
    let (w0, c0) = (sys::mono_ns(), sys::thread_cpu_ns());
    tr.pass(t);
    tr.settle(t);
    let (w1, c1) = (sys::mono_ns(), sys::thread_cpu_ns());
    let mut per: BTreeMap<&str, (usize, u64)> = BTreeMap::new();
    for f in &tr.files {
        let e = per.entry(f.kind.map_or("?", Kind::name)).or_default();
        e.0 += 1;
        e.1 += f.off;
    }
    println!(
        "backfill (retention {} d): {} MB read in {:.2} s wall, {:.2} s CPU; {} day rows",
        tr.o.retention / 86400,
        tr.bytes_read / 1_000_000,
        (w1 - w0) as f64 / 1e9,
        (c1 - c0) as f64 / 1e9,
        tr.days.len()
    );
    for (k, (files, bytes)) in &per {
        println!("  {k}: {files} logs, {} MB of them read or skipped", bytes / 1_000_000);
    }
    let mut cost: BTreeMap<(&str, &str), f64> = BTreeMap::new();
    for ((_, k, m, _), r) in &tr.days {
        if let Some(c) = r.u.cost {
            *cost.entry((k.name(), m.as_str())).or_default() += c;
        }
    }
    for ((k, m), c) in &cost {
        println!("  cost {k} {m}: ${c:.2}");
    }
    for db in &tr.oc {
        // the sqlite3 shell's CPU is its own (a child process), not in the
        // thread CPU figures above
        let err = if db.last_err.is_empty() { String::new() } else { format!(" (last: {})", db.last_err) };
        println!("  opencode: {} queries, {} errors{err}", db.queries, db.errors);
    }
    tr.o.read_per_pass = cfg.agents_read_kib.max(64) * 1024;
    let c2 = sys::thread_cpu_ns();
    let mut max_ns = 0;
    for _ in 0..n {
        t += tr.o.scan_secs;
        let c = sys::thread_cpu_ns();
        tr.pass(t);
        max_ns = max_ns.max(sys::thread_cpu_ns() - c);
    }
    let per_pass = (sys::thread_cpu_ns() - c2) / n;
    println!(
        "idle pass: {} us CPU on average, {} us max ({} passes, one every {} s: {:.4}% of a core)",
        per_pass / 1000,
        max_ns / 1000,
        n,
        tr.o.scan_secs,
        per_pass as f64 / (tr.o.scan_secs as f64 * 1e9) * 100.0
    );
    let c3 = sys::thread_cpu_ns();
    let mut js = String::new();
    tr.write_json(&mut js, sys::now(), sys::now() - 7 * 86400, false);
    println!(
        "live request: {} us CPU, {} sessions listed",
        (sys::thread_cpu_ns() - c3) / 1000,
        json::parse(&js).ok().and_then(|v| v.get("live").and_then(json::Value::as_arr).map(<[json::Value]>::len)).unwrap_or(0)
    );
    let _ = std::fs::remove_dir_all(&tmp);
    Ok(())
}

#[cfg(test)]
mod tests;
