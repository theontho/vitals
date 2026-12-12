//! `bedside agents`: token totals, cost and sessions per kind, repository,
//! model or day (`--by`), and `--live`: the running sessions.
use crate::config::Config;
use crate::json::{self, Value};
use crate::report::{Source, parse_since, write_out};
use crate::sys;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;

// shared with the TUI and reports; re-exported so existing paths still work
pub use crate::textfmt::{age, count, money, repo_label, short_model};

#[derive(Default)]
struct Row {
    tok: [f64; 5],
    cost: Option<f64>,
    sessions: f64,
    active_min: f64,
    reqs: f64,
}

fn add(r: &mut Row, o: &Value) {
    for (i, k) in ["in", "out", "cache_r", "cache_w", "reason"].iter().enumerate() {
        r.tok[i] += o.num_of(k).unwrap_or(0.0);
    }
    if let Some(c) = o.num_of("cost") {
        r.cost = Some(r.cost.unwrap_or(0.0) + c);
    }
    r.sessions += o.num_of("sessions").unwrap_or(0.0);
    r.active_min += o.num_of("active_min").unwrap_or(0.0);
    r.reqs += o.num_of("reqs").unwrap_or(0.0);
}

fn row_line(o: &mut String, key: &str, r: &Row) {
    let total = r.tok[0] + r.tok[1] + r.tok[2] + r.tok[3];
    let _ = writeln!(
        o,
        "{:<28} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>9} {:>8} {:>8} {:>8}",
        crate::sys::ucut(key, 28),
        count(total),
        count(r.tok[0]),
        count(r.tok[1]),
        count(r.tok[2]),
        count(r.tok[3]),
        count(r.tok[4]),
        money(r.cost),
        format!("{:.0}", r.sessions),
        format!("{:.1}", r.active_min / 60.0),
        count(r.reqs)
    );
}

pub fn run(cfg: &Config, host: Option<&str>, since: Option<&str>, by: Option<&str>, live: bool, as_json: bool, privacy: u8) -> io::Result<()> {
    let since_t = parse_since(since, "7d")?;
    let mut src = Source::open(cfg, host)?;
    let flags = if privacy >= 1 { crate::proto::AGENTS_NO_DETAILS } else { 0 };
    let mut text = src.agents_json(if live { 0 } else { since_t }, flags)?;
    if live && text.contains("\"cpu\":null") && text.contains("\"pid\":") {
        // CPU % needs two readings of the process trees: ask again
        std::thread::sleep(std::time::Duration::from_millis(1100));
        text = src.agents_json(0, flags)?;
    }
    if as_json {
        return write_out(&(text + "\n"));
    }
    let v = json::parse(&text).map_err(|_| io::Error::from(crate::codec::Corrupt))?;
    let now = v.num_of("t").unwrap_or(sys::now() as f64) as i64;
    let details = matches!(v.get("details"), Some(Value::Bool(true))) && privacy == 0;
    let arr = |k: &str| v.get(k).and_then(Value::as_arr).unwrap_or(&[]);
    let mut o = String::new();
    if live {
        let _ = writeln!(o, "{}  ·  live agent sessions\n", if privacy >= 1 { "host" } else { src.label.as_str() });
        let rows = arr("live");
        if rows.is_empty() {
            o.push_str("no agent sessions in the last 15 minutes\n");
            return write_out(&o);
        }
        let _ = writeln!(
            o,
            "{:<8} {:<8} {:<28} {:<16} {:>6} {:>6} {:>7} {:>8} {:>8} {:>8} {:>7}",
            "kind", "state", "repo", "model", "age", "cpu%", "rss", "tok/min", "tokens", "cost", "pid"
        );
        for r in rows {
            let repo = if details { repo_label(r.str_of("repo"), r.str_of("worktree")) } else { "-".into() };
            let start = r.num_of("start").unwrap_or(0.0) as i64;
            let pid = r.num_of("pid").unwrap_or(0.0) as i64;
            let _ = writeln!(
                o,
                "{:<8} {:<8} {:<28} {:<16} {:>6} {:>6} {:>7} {:>8} {:>8} {:>8} {:>7}",
                r.str_of("kind"),
                r.str_of("state"),
                sys::ucut(&repo, 28),
                sys::ucut(short_model(r.str_of("model")), 16),
                if start > 0 { age(now - start).to_string() } else { "-".into() },
                r.num_of("cpu").map_or("-".into(), |c| format!("{:.0}", c)),
                r.num_of("rss").map_or("-".into(), |m| crate::textfmt::human(m, "").to_string()),
                count(r.num_of("tok_min").unwrap_or(0.0)),
                count(r.num_of("tok").unwrap_or(0.0)),
                money(r.num_of("cost")),
                if pid > 0 { pid.to_string() } else { "-".into() }
            );
        }
        return write_out(&o);
    }
    let by = by.unwrap_or("kind");
    if !matches!(by, "kind" | "repo" | "model" | "day") {
        crate::elog!("--by takes kind, repo, model or day");
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "BadArgs"));
    }
    let offline = matches!(v.get("offline"), Some(Value::Bool(true)));
    let _ = writeln!(
        o,
        "{}  ·  agents since {}{}\n",
        if privacy >= 1 { "host" } else { src.label.as_str() },
        sys::fmt_local(since_t),
        if offline { " (state file, no daemon)" } else { "" }
    );
    let mut groups: BTreeMap<String, Row> = BTreeMap::new();
    let mut total = Row::default();
    for d in arr("days") {
        let key = match by {
            "repo" => {
                if details {
                    repo_label(d.str_of("repo"), "")
                } else {
                    "(hidden)".into()
                }
            }
            "model" => d.str_of("model").to_string(),
            "day" => d.str_of("day").to_string(),
            _ => d.str_of("kind").to_string(),
        };
        add(groups.entry(key).or_default(), d);
        add(&mut total, d);
    }
    if groups.is_empty() {
        o.push_str("no agent usage recorded in this period\n");
    } else {
        let _ = writeln!(
            o,
            "{:<28} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>9} {:>8} {:>8} {:>8}",
            by, "tokens", "in", "out", "cache_r", "cache_w", "reason", "cost*", "sessions", "active h", "requests"
        );
        let mut list: Vec<(&String, &Row)> = groups.iter().collect();
        if by != "day" {
            list.sort_by(|a, b| {
                let t = |r: &Row| r.tok.iter().take(4).sum::<f64>();
                t(b.1).total_cmp(&t(a.1))
            });
        }
        for (k, r) in list {
            row_line(&mut o, if k.is_empty() { "(unknown)" } else { k }, r);
        }
        if groups.len() > 1 {
            row_line(&mut o, "total", &total);
        }
        o.push_str("\n* cost: as the agent logged it (Pi, Grok Build; Copilot AI credits at copilot_usd_per_credit), else estimated from list prices (bedside prices); models without a price: -\n");
    }
    let lims = arr("limits");
    if !lims.is_empty() {
        o.push_str("\nplan limits: ");
        for (i, l) in lims.iter().enumerate() {
            if i > 0 {
                o.push_str(" · ");
            }
            let _ = write!(o, "{} {} {:.0}%", l.str_of("kind"), l.str_of("name"), l.num_of("used_pct").unwrap_or(0.0));
            let r = l.num_of("resets_at").unwrap_or(0.0) as i64;
            if r > now {
                let _ = write!(o, " (resets {})", sys::fmt_local(r));
            }
        }
        o.push('\n');
    }
    let live_rows = arr("live");
    if !live_rows.is_empty() {
        let working = live_rows.iter().filter(|r| r.str_of("state") == "working").count();
        let _ = writeln!(o, "\nlive: {} sessions, {working} working (bedside agents --live)", live_rows.len());
    }
    write_out(&o)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn number_and_label_formats() {
        assert_eq!(count(999.0), "999");
        assert_eq!(count(1234.0), "1.2k");
        assert_eq!(count(5_600_000.0), "5.6M");
        assert_eq!(count(123_456_789.0), "123M");
        assert_eq!(money(Some(1.234)), "$1.23");
        assert_eq!(money(None), "-");
        assert_eq!(age(125).to_string(), "2m");
        assert_eq!(age(7300).to_string(), "2h01m");
        assert_eq!(repo_label("/a/b/bedside", "wt-1"), "bedside (wt-1)");
        assert_eq!(repo_label("", ""), "-");
        assert_eq!(short_model("claude-opus-5-5"), "opus-5-5");
    }
}
