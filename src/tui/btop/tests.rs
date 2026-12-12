use super::super::{Dir, Mode, fleet, jobsview};
use super::*;
use crate::config::{Config, Host};
use crate::proto::{Conn, Stream};
use crate::sys::LocalStream;

#[test]
fn plan_boxes_tile_the_screen_at_every_size() {
    for (w, h) in [(200, 55), (160, 50), (120, 40), (80, 30), (40, 60), (60, 40), (40, 24)] {
        for (hg, hp) in [(true, true), (false, true), (false, false)] {
            let p = plan(w, h, hg, hp);
            let mut cover = vec![0u8; 200 * 200];
            for r in [p.cpu, p.mem, p.disks, p.net, p.gpu, p.power] {
                if r.h == 0 {
                    continue;
                }
                assert!(r.w >= 4 && r.h >= 3);
                assert!(r.x + r.w <= w && r.y + r.h <= p.page_h);
                for y in r.y..r.y + r.h {
                    for x in r.x..r.x + r.w {
                        cover[y * 200 + x] += 1;
                    }
                }
            }
            for y in 0..p.page_h {
                for x in 0..w {
                    assert_eq!(cover[y * 200 + x], 1, "{w}x{h} at {x},{y}");
                }
            }
            if w >= 100 {
                assert!(p.disks.h > 0 && (p.gpu.h > 0) == hg && (p.power.h > 0) == hp);
            }
        }
        // with the process and sensors boxes, including independent panel toggles
        let opts = [
            Opts { has_power: true, procs: true, sensors: true, ..Opts::default() },
            Opts { procs: true, ..Opts::default() },
            Opts { has_power: true, sensors: true, ..Opts::default() },
            // hide procs only (sensors stays on)
            Opts { has_power: true, procs: true, sensors: true, show: [None, None, None, None, None, Some(false), Some(true), None], ..Opts::default() },
            // hide cpu + disks + net (only mem, power, procs, sensors)
            Opts {
                has_power: true,
                procs: true,
                sensors: true,
                show: [Some(false), Some(true), Some(false), Some(false), Some(true), Some(true), Some(true), None],
                ..Opts::default()
            },
            // single fullscreen procs
            Opts {
                has_power: true,
                procs: true,
                sensors: true,
                show: [Some(false), Some(false), Some(false), Some(false), Some(false), Some(true), Some(false), None],
                ..Opts::default()
            },
            // single fullscreen cpu
            Opts {
                has_power: true,
                procs: true,
                sensors: true,
                show: [Some(true), Some(false), Some(false), Some(false), Some(false), Some(false), Some(false), None],
                ..Opts::default()
            },
        ];
        for o in opts {
            let p = plan_with(w, h, o);
            let mut cover = vec![0u8; 200 * 200];
            for r in [p.cpu, p.mem, p.disks, p.net, p.gpu, p.power, p.procs, p.sensors] {
                if r.h == 0 || r.w == 0 {
                    continue;
                }
                assert!(r.w >= 4 && r.h >= 3, "{w}x{h} {o:?}");
                assert!(r.x + r.w <= w && r.y + r.h <= p.page_h);
                for y in r.y..r.y + r.h {
                    for x in r.x..r.x + r.w {
                        cover[y * 200 + x] += 1;
                    }
                }
            }
            for y in 0..p.page_h {
                for x in 0..w {
                    assert_eq!(cover[y * 200 + x], 1, "{w}x{h} {o:?} at {x},{y}");
                }
            }
        }
        // default visibility does not depend on the size: procs and sensors
        // are on in every layout
        let def_o = Opts { has_power: true, procs: true, sensors: true, ..Opts::default() };
        let dp = plan_with(w, h, def_o);
        assert!(dp.procs.h > 0 && dp.sensors.h > 0, "{w}x{h}");
    }
    // narrow 60x40 has room for the process box after the others
    assert!(plan_with(60, 40, Opts { has_power: true, procs: true, sensors: true, ..Opts::default() }).procs.h >= 6);
    // a strip 200 wide takes both
    let sp = plan_with(200, 14, Opts { has_power: true, procs: true, sensors: true, ..Opts::default() });
    assert!(sp.procs.h > 0 && sp.sensors.h > 0);
    assert_eq!(plan(200, 55, true, true).kind, Kind::Wide);
    assert_eq!(plan(160, 50, true, true).kind, Kind::Wide);
    assert_eq!(plan(120, 40, true, true).kind, Kind::Medium);
    assert_eq!(plan(80, 30, true, true).kind, Kind::Narrow);
    let n = plan(60, 40, true, true);
    assert!(n.gpu.h > 0 && n.power.h > 0 && n.disks.h > 0);
}

#[test]
fn formatting() {
    let (rate_str, nice_rate) = (|v| rate_str(v, false), |v| nice_rate(v, false));
    assert_eq!(&*rate_str(1.21 * 1048576.0), "1.21 MiB/s");
    assert_eq!(&*rate_str(512.0), "512 B/s");
    assert_eq!(&*mbps(1.25e6), "10.0 Mbps");
    assert_eq!(&*uptime_str(7 * 86400 + 15 * 3600 + 28 * 60 + 5), "up 7d 15:28");
    assert_eq!(&*uptime_str(300), "up 00:05");
    assert_eq!(&*rate_str(nice_rate(9.54 * 1048576.0)), "10.0 MiB/s");
    assert_eq!(&*rate_str(nice_rate(0.0)), "1.00 KiB/s");
    assert_eq!(&*rate_str(nice_rate(300.0 * 1024.0)), "500 KiB/s");
    assert_eq!(&*rate_str(nice_rate(650.0 * 1024.0)), "1.00 MiB/s");
}

#[test]
fn zoom_source_resamples_the_whole_window() {
    let z = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
    let src = BSrc::Zoom(&z);
    assert_eq!(src.at(4, 0), Some(2.0));
    assert_eq!(src.at(4, 3), Some(8.0));
    assert_eq!(src.at(16, 0), Some(1.0));
    assert_eq!(src.at(16, 15), Some(8.0));
}

pub(crate) fn fake_state(cfg: &Config, mac: bool) -> State<'_> {
    let mut st = State::new(cfg);
    st.prefill_ns = 100_000_000;
    st.hosts.push(Host { name: "local".into(), addr: "/nonexistent".into(), token: String::new(), ..Default::default() });
    let ncores = if mac { 10 } else { 12 };
    let fixed = [
        "cpu", "load1", "load5", "load15", "cpu.mhz", "t.cpu", "mem.total", "mem.used", "mem.avail", "mem.cache", "mem.free", "mem.app", "mem.wired",
        "mem.comp", "swap.total", "swap.used", "g0.u", "g0.mem", "g0.memt", "g0.t", "g0.pw", "p.pkg", "d.nvme0n1.u", "d.nvme0n1.r", "d.nvme0n1.w", "d.sda.u",
        "d.sda.r", "d.sda.w", "fs.root.used", "fs.root.size", "fs.models.used", "fs.models.size", "n.eno1.rx", "n.eno1.tx", "n.eno1.rxtot", "n.eno1.txtot",
    ];
    let mut names: Vec<String> = fixed.iter().map(|s| s.to_string()).collect();
    names.extend((0..ncores).map(|i| format!("c.{i}")));
    st.dir.set_all(names.iter().map(|n| (n.as_str(), 1)));
    for (i, v) in st.dir.vals.iter_mut().enumerate() {
        *v = (10 + (i * 37) % 90) as i64;
    }
    st.tracks.sync(&st.dir.names);
    st.info.set(if mac {
        b"host=mac\nos=macos\njobs=1\ncpu=Apple M1 Pro\ncores=10\ncores.e=2\nboot=1700000000\ngpu.m0=Apple M1 Pro GPU\nif.eno1=ether\naddr.eno1=192.168.1.5\n"
    } else {
        b"host=gpu-box\nos=linux\njobs=1\ncpu=Ryzen 5 5600X 6-Core\ncores=12\nboot=1700000000\ngpu.g0=RTX 3090\nif.eno1=ether\naddr.eno1=192.168.1.5\nfs.root.dev=nvme0n1\nfs.models.dev=sda\n"
    });
    for i in 0..700usize {
        st.h_cpu.push(Some((i % 100) as f64));
        st.h_rx.push(Some(((i * 7919) % 5_000_000) as f64));
        st.h_tx.push(Some(((i * 104729) % 800_000) as f64));
        let dir = &st.dir;
        st.tracks.push(&|n| dir.get(n));
    }
    st.have_data = true;
    st
}

/// A host that offers processes and sensors, with answers in hand.
pub(crate) fn fake_panels(st: &mut State) {
    let cur = st.info.as_str().to_string();
    st.info.set(format!("{cur}procs=cpu,mem,disk,energy\nsensors=1\n").as_bytes());
    let mut pb = String::from("sort=cpu\nkeys=cpu,mem,disk,energy\nenergy=est\nprocs=412\nunreadable=37\nwindow=2.00\n\n");
    for i in 0..60usize {
        pb.push_str(&format!(
            "{}\tsecretuser\t{}.5\t{}\t{}\t{}\t-\t-\t{}.25\tsshd-session\t/usr/sbin/sshd-session --token=hunter2 -D\n",
            1000 + i,
            99 - i,
            (60 - i) * 1048576,
            i * 4096,
            i * 512,
            i % 7
        ));
    }
    st.pv.on_procs(pb.as_bytes());
    let sens = "t=1\n\ncpu\tk10temp Tctl\tC\t71.50\t95\ncpu\tk10temp Tccd1\tC\t68.00\ngpu\tRTX 3090 temperature\tC\t55\ndrives\tnvme0 Composite\tC\t41.85\t84.85\n\
                board\tgigabyte_wmi temp1\tC\t38\nfans\tnct6798 fan2\trpm\t1203\t2400\nvoltage\tnct6798 in0\tV\t1.218\npower\tCPU package\tW\t45.20\n\
                battery\tCharge\t%\t80\t100\nbattery\tState\t\tcharging\nbattery\tTime to full\tmin\t75\nother\tacpitz temp1\tC\t16.80\n";
    st.pv.on_sensors(sens.as_bytes());
}

/// fake_state plus the metrics of issue #17: memory pressure (macOS) or
/// PSI and ZFS ARC (Linux), Wi-Fi PHY on the shown interface, battery
/// with time left.
fn fake_state_extras(cfg: &Config, mac: bool) -> State<'_> {
    let mut st = fake_state(cfg, mac);
    let mut names: Vec<String> = st.dir.names.clone();
    let extra: &[(&str, i64)] = if mac {
        &[("mem.press.pct", 64), ("mem.press", 2), ("wifi.rssi", -58), ("wifi.noise", -92), ("wifi.rate", 866), ("batt", 80), ("ac", 0), ("batt.min", 188)]
    } else {
        &[("psi.mem", 3), ("arc.size", 8000), ("arc.hit", 97), ("wifi.rssi", -72), ("wifi.noise", -95), ("batt", 60), ("ac", 1), ("batt.min", 70)]
    };
    names.extend(extra.iter().map(|(n, _)| n.to_string()));
    let old: Vec<i64> = st.dir.vals.clone();
    st.dir.set_all(names.iter().map(|n| (n.as_str(), 1)));
    st.dir.vals[..old.len()].copy_from_slice(&old);
    for (k, (_, v)) in extra.iter().enumerate() {
        st.dir.vals[old.len() + k] = *v;
    }
    let info = st.info.as_str().replace("if.eno1=ether", "if.eno1=wifi");
    st.info.set(info.as_bytes());
    st.tracks.sync(&st.dir.names);
    for _ in 0..700 {
        let dir = &st.dir;
        st.tracks.push(&|n| dir.get(n));
    }
    st
}

#[test]
fn issue17_metrics_render_inside_boxes() {
    let cfg = Config::default();
    for mac in [false, true] {
        let mut st = fake_state_extras(&cfg, mac);
        let mut s = Screen::default();
        for (w, h) in [(200, 55), (160, 50), (120, 40), (80, 30), (60, 40), (100, 24), (40, 60), (30, 12), (200, 10)] {
            s.resize(w, h);
            st.vscroll = 0;
            s.clear();
            s.clipped = 0;
            st.draw(&mut s);
            assert_eq!(s.clipped, 0, "clipped writes at {w}x{h} mac={mac}");
        }
        s.resize(160, 50);
        s.clear();
        st.draw(&mut s);
        if mac {
            assert!(screen_has(&s, "BAT▼ 80% 3:08"), "battery time left in the cpu box");
            assert!(screen_has(&s, "-58dBm snr 34 · 866Mb/s"), "Wi-Fi PHY in the net box");
            assert!(screen_has(&s, "pressure"), "memory pressure timeline");
        } else {
            assert!(screen_has(&s, "BAT▲ 60% 1:10"), "battery time to full in the cpu box");
            assert!(screen_has(&s, "-72dBm snr 23"), "Wi-Fi PHY in the net box");
            assert!(screen_has(&s, "mem stall"), "PSI memory stall timeline");
            assert!(screen_has(&s, "97%hit"), "ZFS ARC in the mem legend");
        }
    }
}

#[test]
fn arc_shift_moves_arc_from_app_to_cache() {
    let (app, cache, arc) = ([10.0f32, 3.0], [5.0f32, 5.0], [4.0f32, 8.0]);
    let a = ArcShift { base: BSrc::Zoom(&app), app: BSrc::Zoom(&app), arc: BSrc::Zoom(&arc), add: false };
    let c = ArcShift { base: BSrc::Zoom(&cache), app: BSrc::Zoom(&app), arc: BSrc::Zoom(&arc), add: true };
    assert_eq!((a.at(2, 0), c.at(2, 0)), (Some(6.0), Some(9.0)));
    // never more than app itself moves
    assert_eq!((a.at(2, 1), c.at(2, 1)), (Some(0.0), Some(8.0)));
    let none = ArcShift { base: BSrc::Zoom(&app), app: BSrc::Zoom(&app), arc: BSrc::None, add: false };
    assert_eq!(none.at(2, 0), Some(10.0));
}

#[test]
fn btop_layout_writes_stay_inside_their_boxes_at_every_size() {
    let cfg = Config::default();
    let sizes = [
        (200, 55),
        (160, 50),
        (120, 40),
        (80, 30),
        (40, 60),
        (60, 40),
        (100, 24),
        (150, 24),
        // strip (bottom pane), sidebar, ticker and in-between sizes
        (200, 10),
        (160, 12),
        (120, 16),
        (100, 8),
        (60, 20),
        (48, 6),
        (24, 50),
        (34, 40),
        (16, 30),
        (30, 12),
        (120, 4),
        (80, 3),
        (20, 2),
    ];
    for mac in [false, true] {
        // 0: no panels (the info has not offered them); 1: panels as default; 2: procs hidden, sensors shown;
        // 3: panels and the GPU box on
        for pmode in 0..4 {
            let mut st = fake_state(&cfg, mac);
            if pmode > 0 {
                fake_panels(&mut st);
            }
            if pmode == 2 {
                st.panel_show[BOX_PROCS] = Some(false);
                st.panel_show[BOX_SENSORS] = Some(true);
            }
            if pmode == 3 {
                st.panel_show[BOX_GPU] = Some(true);
            }
            let mut s = Screen::default();
            for (w, h) in sizes {
                s.resize(w, h);
                // a page taller than the window is checked at every position
                st.vscroll = 0;
                let mut seen_procs = false;
                let mut seen_sensors = false;
                loop {
                    s.clear();
                    s.clipped = 0;
                    st.draw(&mut s);
                    assert_eq!(s.clipped, 0, "clipped writes at {w}x{h} mac={mac} panels={pmode} scroll={}", st.vscroll);
                    // the CPU box has its rounded corner and the last row is used
                    // (footer, or a box bottom in short panes); the ticker is unboxed
                    let want = if w < BARE_BELOW && h >= 6 && plan(w, h, false, true).kind == Kind::Narrow { '─' } else { '╭' };
                    if h >= 6 && st.vscroll == 0 {
                        assert_eq!(s.back[0].ch, want, "{w}x{h}");
                    }
                    if h >= 6 && w >= BARE_BELOW {
                        assert_ne!(s.back[(h - 1) * w].ch, ' ', "{w}x{h}");
                    }
                    seen_procs |= screen_has(&s, "sshd-session");
                    seen_sensors |= screen_has(&s, "cpu");
                    if st.vscroll >= st.vmax {
                        break;
                    }
                    st.vscroll = (st.vscroll + 3).min(st.vmax);
                }
                // the boxes show their rows wherever the layout gave them room
                let p = plan_with(w, h, st.box_opts(true));
                if p.procs.h >= 4 && p.procs.w >= 30 {
                    assert!(seen_procs, "no process rows at {w}x{h} mac={mac} panels={pmode}");
                }
                if p.sensors.h >= 3 && p.sensors.w >= 24 {
                    assert!(seen_sensors, "no sensors at {w}x{h} mac={mac} panels={pmode}");
                }
            }
        }
    }
}

#[test]
fn process_box_sort_keys_scrolling_only_offered_keys_shown() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    let mut s = Screen::default();
    s.resize(200, 55);
    s.clear();
    st.draw(&mut s);
    assert!(st.pv.want_procs && st.pv.want_sensors);
    assert!(screen_has(&s, "┐cpu▼┌"), "the active key, its letter lit");
    assert!(screen_has(&s, "┐energy┌"));
    assert!(!screen_has(&s, "┐net┌")); // not offered by this host
    assert!(screen_has(&s, "W est"));
    assert!(screen_has(&s, "37 other users"));
    assert!(screen_has(&s, "↑↓ 1-"));
    // keys: m sorts by memory, n (not offered) does nothing, ↓ scrolls
    assert!(st.pv.on_key(b'm', &st.info));
    assert!(!st.pv.on_key(b'n', &st.info));
    assert_eq!(st.pv.key, crate::procs::Key::Mem);
    st.pv.scroll_by(5);
    assert_eq!(st.pv.scroll, 5);
    st.pv.scroll_by(-100);
    assert_eq!(st.pv.scroll, 0);
    st.pv.scroll_by(10_000); // clamped to the last page
    assert!(st.pv.scroll + st.pv.visible <= 412);
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
}

#[test]
fn the_fleet_view_does_not_ask_for_processes_or_sensors() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, true);
    fake_panels(&mut st);
    st.fleet = Some(Box::new(fleet::Fleet::new(&st.hosts)));
    st.show_fleet = true;
    let mut s = Screen::default();
    s.resize(200, 55);
    st.pv.want_procs = false;
    st.pv.want_sensors = false;
    s.clear();
    st.draw(&mut s);
    assert!(!st.pv.want_procs && !st.pv.want_sensors);
}

/// Switching to a host with nothing cached: frames are held back until
/// its screen is complete (or SETTLE_NS passes), and a placeholder keeps
/// the boxes the screen had instead of the bare four.
#[test]
fn a_first_switch_holds_frames_and_keeps_the_box_layout() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    st.hosts.push(Host { name: "other".into(), addr: "/nonexistent2".into(), token: String::new(), ..Default::default() });
    let mut s = Screen::default();
    s.resize(200, 55);
    st.draw(&mut s);
    let titles = |s: &Screen| -> Vec<&str> {
        let text: String = s.back.iter().map(|c| c.ch).collect();
        ["cpu", "mem", "disks", "net", "gpu", "power", "proc", "sensors"].into_iter().filter(|t| text.contains(&format!("{t}┌"))).collect()
    };
    let shown = titles(&s);
    assert!(shown.len() >= 6, "{shown:?}");
    let before = st.box_opts(st.has_power());
    assert!(before.has_gpu && before.procs && before.sensors);
    st.host_i = 1;
    assert!(st.switch_state().is_none(), "nothing cached");
    // armed for SETTLE_NS from now; pinned open so that a slow run (a busy
    // machine) does not see it run out mid-test (the timeout: see the end)
    assert!(st.settle_until_ns > 0, "held back after a switch");
    st.settle_until_ns = u64::MAX;
    st.connecting = true;
    assert!(st.settling(), "no data yet: held back");
    // the placeholder: same boxes as before the switch
    let o = st.loading_layout();
    assert_eq!((o.has_gpu, o.has_power, o.procs, o.sensors), (before.has_gpu, before.has_power, before.procs, before.sensors));
    s.clear();
    st.draw(&mut s);
    assert_eq!(titles(&s), shown, "the same boxes");
    let text: String = s.back.iter().map(|c| c.ch).collect();
    assert!(text.contains("connecting"));
    // data without the process rows the screen shows: still held
    st.connecting = false;
    st.have_data = true;
    st.pv.want_procs = true;
    st.pv.have_procs = false;
    st.conn = Some(crate::proto::Conn::new(crate::proto::Stream::Local(crate::sys::LocalStream::pair().unwrap().0)));
    assert!(st.settling());
    st.pv.have_procs = true;
    st.pv.want_sensors = false;
    assert!(!st.settling(), "complete: shown at once");
    // the wait ends after SETTLE_NS even when incomplete
    st.settle_until_ns = 1;
    st.pv.have_procs = false;
    assert!(!st.settling());
    st.conn = None;
}

#[test]
fn leaving_the_btop_view_stops_the_process_and_sensor_requests() {
    // regression: want_procs was reset only when the btop view drew,
    // so after `j` (jobs) the TUI kept asking every
    // interval; here a loading screen kept the last frame's flags
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    let mut s = Screen::default();
    s.resize(200, 55);
    st.draw(&mut s);
    assert!(st.pv.want_procs && st.pv.want_sensors);
    st.show_jobs = true;
    st.draw(&mut s);
    assert!(!st.pv.want_procs && !st.pv.want_sensors);
    st.show_jobs = false;
    // `6` hides procs independently while `7` sensors stays on
    assert!(st.on_keys(b"6"));
    st.draw(&mut s);
    assert!(!st.pv.want_procs && st.pv.want_sensors);
    assert!(st.on_keys(b"7"));
    st.draw(&mut s);
    assert!(!st.pv.want_procs && !st.pv.want_sensors);
    assert!(st.on_keys(b"6"));
    st.draw(&mut s);
    assert!(st.pv.want_procs && !st.pv.want_sensors);
    assert!(st.on_keys(b"7"));
    st.draw(&mut s);
    assert!(st.pv.want_procs && st.pv.want_sensors);
    // too small to draw anything
    s.resize(10, 1);
    st.draw(&mut s);
    assert!(!st.pv.want_procs && !st.pv.want_sensors);
}

#[test]
fn number_keys_toggle_btop_panels_and_do_not_switch_hosts() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    st.hosts.push(Host { name: "second".into(), addr: "/nonexistent2".into(), token: String::new(), ..Default::default() });
    fake_panels(&mut st);
    let mut s = Screen::default();
    s.resize(200, 55);
    st.draw(&mut s);
    assert!(screen_has(&s, "¹cpu"));
    assert!(screen_has(&s, "²mem"));
    assert!(screen_has(&s, "³disks"));
    assert!(screen_has(&s, "⁴net"));
    assert!(screen_has(&s, "⁵power"));
    assert!(screen_has(&s, "⁶proc"));
    assert!(screen_has(&s, "⁷sensors"));
    // pressing 2 in host view toggles mem, does NOT switch to host 2
    assert_eq!(st.host_i, 0);
    assert!(st.on_keys(b"2"));
    assert_eq!(st.host_i, 0);
    assert_eq!(st.panel_show[BOX_MEM], Some(false));
    s.clear();
    st.draw(&mut s);
    assert!(!screen_has(&s, "²mem") && screen_has(&s, "¹cpu"));
    // pressing 6 hides procs without hiding sensors
    assert!(st.on_keys(b"6"));
    s.clear();
    st.draw(&mut s);
    assert!(!screen_has(&s, "⁶proc") && screen_has(&s, "⁷sensors"));
    // hiding every remaining box except one keeps the last box visible
    for k in *b"1345" {
        assert!(st.on_keys(&[k]));
    }
    assert!(!st.on_keys(b"7")); // cannot hide the last remaining panel (sensors)
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "⁷sensors"));
    // tab switches hosts; fleet view `f` + `2` opens host 2
    st.on_keys(b"\t");
    assert_eq!(st.host_i, 1);
    st.show_fleet = true;
    assert!(st.on_keys(b"1"));
    assert!(!st.show_fleet);
    assert_eq!(st.host_i, 0);
}

/// gpu-box plus a utilization-only GPU (a Raspberry Pi's V3D).
fn fake_two_gpus(st: &mut State) {
    let mut names = st.dir.names.clone();
    names.extend(["g0.sm", "g0.mclk", "g0.fan", "g0.enc", "g0.dec", "g0.pl", "g0.ps", "v0.u"].map(String::from));
    st.dir.set_all(names.iter().map(|n| (n.as_str(), 1)));
    for (i, v) in st.dir.vals.iter_mut().enumerate() {
        *v = (10 + (i * 37) % 90) as i64;
    }
    if let Some(i) = st.dir.names.iter().position(|n| n == "g0.memt") {
        st.dir.vals[i] = 24576;
    }
    if let Some(i) = st.dir.names.iter().position(|n| n == "g0.pl") {
        st.dir.vals[i] = 350;
    }
    st.tracks.sync(&st.dir.names);
    let cur = st.info.as_str().to_string();
    st.info.set(format!("{cur}gpu.v0=V3D\n").as_bytes());
    for i in 0..200usize {
        for (g, h) in st.h_gpu.iter_mut().enumerate().take(2) {
            h.push(Some(((i * (g + 3)) % 100) as f64));
        }
        let dir = &st.dir;
        st.tracks.push(&|n| dir.get(n));
    }
}

#[test]
fn gpu_box_is_off_by_default_and_key_8_shows_it() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    fake_two_gpus(&mut st);
    let mut s = Screen::default();
    s.resize(200, 55);
    st.draw(&mut s);
    assert!(!screen_has(&s, "⁸gpu"));
    assert!(screen_has(&s, "gpu-totals"), "the CPU box mirrors the GPUs while the GPU box is off");
    assert!(st.on_keys(b"8"));
    assert_eq!(st.panel_show[BOX_GPU], Some(true));
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "⁸gpu"));
    let p = plan_with(200, 55, st.box_opts(true));
    assert!(p.gpu.h > 0 && p.gpu.w > 0);
    // both GPUs have a section: the NVIDIA one with memory and details,
    // the V3D with its name and graph only
    let text: String = (p.gpu.y..p.gpu.y + p.gpu.h).map(|y| (p.gpu.x..p.gpu.x + p.gpu.w).map(|x| s.back[y * 200 + x].ch).collect::<String>() + "\n").collect();
    assert!(text.contains("RTX 3090"), "{text}");
    assert!(text.contains("V3D"), "{text}");
    assert!(text.contains("VRAM"), "{text}");
    assert!(text.contains("core ") && text.contains("fan "), "{text}");
    // details that do not fit the width are dropped from the right
    let rows = gpu_rows(&st);
    let parts: Vec<String> = gpu_info_parts(&st, &Ctx::DEFAULT, &rows[0]).iter().map(|(p, _)| p.to_string()).collect();
    for want in ["enc ", "dec ", "of 350W", "P"] {
        assert!(parts.iter().any(|p| p.starts_with(want) || p.contains(want)), "{want} in {parts:?}");
    }
    assert!(gpu_info_parts(&st, &Ctx::DEFAULT, &rows[1]).is_empty(), "V3D has utilization only");
    // the GPU rows left the CPU box
    assert!(!screen_has(&s, "gpu-totals"));
    // and 8 again hides it
    assert!(st.on_keys(b"8"));
    s.clear();
    st.draw(&mut s);
    assert!(!screen_has(&s, "⁸gpu"));
}

#[test]
fn gpu_box_stays_inside_at_every_size_and_is_not_offered_without_a_gpu() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_two_gpus(&mut st);
    st.panel_show[BOX_GPU] = Some(true);
    let mut s = Screen::default();
    for (w, h) in [(200, 55), (160, 30), (120, 40), (100, 24), (80, 30), (60, 40), (40, 60), (200, 10), (150, 14), (30, 12), (24, 50)] {
        s.resize(w, h);
        st.vscroll = 0;
        loop {
            s.clear();
            s.clipped = 0;
            st.draw(&mut s);
            assert_eq!(s.clipped, 0, "clipped writes at {w}x{h} scroll={}", st.vscroll);
            if st.vscroll >= st.vmax {
                break;
            }
            st.vscroll = (st.vscroll + 3).min(st.vmax);
        }
    }
    // the strip layout gives the GPU its own column
    let p = plan_with(200, 10, st.box_opts(false));
    assert!(p.gpu.h > 0 && p.gpu.w >= 26);
    // a host without GPUs: no box 8, the key does nothing
    let mut st = fake_state(&cfg, false);
    st.info.set(b"host=pi\nos=linux\ncores=4\n");
    s.resize(200, 55);
    assert!(!st.box_opts(true).avail()[BOX_GPU]);
    assert!(!st.on_keys(b"8"));
}

#[test]
fn process_box_below_35_columns_the_header_lines_up_with_the_rows() {
    // regression: without the pid column the header
    // drew its titles from x = 0 and then wrote "Program" over them
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    let mut s = Screen::default();
    for w in [22, 28, 30, 34, 36, 40, 60] {
        s.resize(w, 12);
        s.clear();
        super::super::panels::proc_box(&mut st, &Ctx::DEFAULT, &mut s, Rect { x: 0, y: 0, w, h: 12 });
        let row = |y: usize| -> String { s.back[y * s.w..(y + 1) * s.w].iter().map(|c| if c.ch.is_ascii() { c.ch } else { '?' }).collect() };
        let (head, first) = (row(1), row(2));
        // fake_panels' first row: cpu 99.5, name sshd-session
        assert_eq!(head.find("Cpu%"), first.find("99.5"), "width {w}: {head:?} / {first:?}");
        assert!(head.find("Cpu%").is_some());
        assert_eq!(head.find("Program"), first.find("sshd-session"), "width {w}: {head:?} / {first:?}");
        assert!(head.find("Program").is_some());
    }
}

#[test]
fn btop_boxes_do_not_move_when_values_change() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    let mut s = Screen::default();
    s.resize(160, 50);
    let mut first = vec![false; 160 * 50];
    for fr in 0..12 {
        for (i, v) in st.dir.vals.iter_mut().enumerate() {
            *v = if (i + fr) % 5 == 0 { crate::series::MISSING } else { (5 + (i * 13 + fr * 29) % 95) as i64 };
        }
        s.clear();
        s.clipped = 0;
        st.draw(&mut s);
        assert_eq!(s.clipped, 0);
        for (i, c) in s.back.iter().enumerate() {
            let corner = c.ch == '╭' || c.ch == '╯';
            if fr == 0 {
                first[i] = corner;
            } else {
                assert_eq!(first[i], corner);
            }
        }
    }
}

#[test]
fn stacked_braille_graph_colours_cells_by_the_segment_with_most_dots() {
    let mut s = Screen::default();
    s.resize(4, 2);
    s.clear();
    let a = [10.0f32; 8];
    let b = [40.0f32; 8];
    let c = [50.0f32; 8];
    let inks = [Ink::rgb(1, 0, 0), Ink::rgb(2, 0, 0), Ink::rgb(3, 0, 0)];
    let r = Rect { x: 0, y: 0, w: 4, h: 2 };
    let g = Ctx::DEFAULT.reg(r);
    stacked_graph(&mut s, g, &[&BSrc::Zoom(&a), &BSrc::Zoom(&b), &BSrc::Zoom(&c)], &inks, 100.0);
    assert_eq!(s.clipped, 0);
    assert_eq!(s.back[4].st.fg, inks[1]);
    assert_eq!(s.back[0].st.fg, inks[2]);
    assert_eq!(s.back[0].ch, graph::cell(4, 4, graph::Dir::Up));

    let o = btheme::Opts { graph_symbol: graph::Symbol::Block, ..btheme::Opts::DEFAULT };
    let cx = Ctx { o: &o, ..Ctx::DEFAULT };
    s.clear();
    stacked_graph(&mut s, cx.reg(r), &[&BSrc::Zoom(&a), &BSrc::Zoom(&b), &BSrc::Zoom(&c)], &inks, 100.0);
    assert_eq!(s.back[0].ch, '█');
    assert_eq!(s.back[0].st.fg, inks[2]);
    assert_eq!(s.back[4].st.fg, inks[1]);

    let o = btheme::Opts { graph_symbol: graph::Symbol::Tty, ..btheme::Opts::DEFAULT };
    let cx = Ctx { o: &o, ..Ctx::DEFAULT };
    s.clear();
    stacked_graph(&mut s, cx.reg(r), &[&BSrc::Zoom(&a), &BSrc::Zoom(&b), &BSrc::Zoom(&c)], &inks, 100.0);
    assert_eq!(s.back[0].ch, '#');
    assert!(s.back.iter().all(|c| c.ch.is_ascii()));
}

pub(crate) fn screen_has(s: &Screen, needle: &str) -> bool {
    (0..s.h).any(|y| s.back[y * s.w..(y + 1) * s.w].iter().map(|c| c.ch).collect::<String>().contains(needle))
}

fn dummy_conn() -> Conn {
    let (a, _b) = LocalStream::pair().unwrap();
    Conn::new(Stream::Local(a))
}

#[cfg(all(feature = "agents", feature = "jobs"))]
#[test]
fn before_data_arrives_every_view_says_loading() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    let mut s = Screen::default();
    s.resize(120, 40);
    st.have_data = false;
    for jobs in [false, true] {
        for conning in [true, false] {
            st.show_jobs = jobs;
            st.connecting = conning;
            // waiting for the first frame on an open connection
            st.conn = if conning { None } else { Some(dummy_conn()) };
            st.jobs = jobsview::View::default();
            st.connect_ns = sys::mono_ns();
            s.clear();
            s.clipped = 0;
            st.draw(&mut s);
            assert_eq!(s.clipped, 0);
            assert!(screen_has(&s, if conning { "connecting to local" } else { "loading…" }), "jobs={jobs} conning={conning}");
            assert!(!screen_has(&s, "no agent-coord jobs running"));
            assert!(!screen_has(&s, "n/a"));
            st.conn = None;
        }
    }
    // after 10 s without data it says so
    st.conn = Some(dummy_conn());
    st.connecting = false;
    st.show_jobs = false;
    st.connect_ns = sys::mono_ns().saturating_sub(11_000_000_000);
    s.clear();
    st.draw(&mut s);
    assert!(screen_has(&s, "still waiting for data from local"));
}

/// Back on a cached host, its process list and sensors show at once
/// instead of "loading" until the next answers; another host never
/// shows them.
#[test]
fn host_switch_keeps_each_hosts_processes_and_sensors() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    st.hosts.push(Host { name: "nas".into(), addr: "/nonexistent".into(), token: String::new(), ..Default::default() });
    st.loaded = Some(0);
    st.pv.on_procs(b"sort=mem\nkeys=cpu,mem\nprocs=2\nwindow=2.00\n\n7\troot\t1.5\t4096\t-\t-\t-\t-\t-\tinit\t/sbin/init\n");
    st.pv.on_sensors(b"t=1\n\nfans\tFan 1\trpm\t1200\t5000\n");
    assert!(st.pv.have_procs && st.pv.have_sensors);
    st.host_i = 1;
    assert!(st.switch_state().is_none());
    assert!(!st.pv.have_procs && st.pv.rows.is_empty() && st.pv.ents.is_empty());
    st.loaded = Some(1);
    st.host_i = 0;
    assert!(st.switch_state().is_some());
    assert!(st.pv.have_procs && st.pv.have_sensors);
    assert_eq!(st.pv.rows[0].pid, 7);
    assert_eq!(st.pv.ents.len(), 1);
    // and fresh answers are asked for at once
    assert_eq!((st.pv.p_req_ns, st.pv.s_req_ns), (0, 0));
}

#[cfg(feature = "jobs")]
#[test]
fn host_switch_a_b_a_never_shows_a_under_b() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    st.hosts.push(Host { name: "nas".into(), addr: "/nonexistent".into(), token: String::new(), ..Default::default() });
    let mut s = Screen::default();
    s.resize(160, 50);
    st.loaded = Some(0);
    // A's distinctive state: a job and the host name in info
    st.jobs.on_jobs(br#"{"live":[{"label":"train-on-A","lease":"L1"}],"done":[]}"#);
    st.conn = Some(dummy_conn()); // connected, frames pending
    // the age is in wall-clock seconds: on a busy machine a second may
    // tick between saving A's snapshot and drawing it
    let cached_ago = |s: &Screen, t0: i64| (0..=sys::now() - t0).any(|a| screen_has(s, &format!("cached {a}s ago")));
    for jobs in [false, true] {
        st.show_jobs = jobs;
        let t0 = sys::now();
        // A -> B: B's data is delayed (no frames delivered)
        st.host_i = 1;
        assert!(st.switch_state().is_none());
        s.clear();
        st.draw(&mut s);
        assert!(!screen_has(&s, "gpu-box"));
        assert!(!screen_has(&s, "train-on-A"));
        assert!(!screen_has(&s, "Ryzen"));
        assert!(screen_has(&s, "loading…"));
        assert!(screen_has(&s, "nas"));
        // B -> A within the TTL: A's own snapshot, marked cached with age
        st.host_i = 0;
        assert!(st.switch_state().is_some());
        s.clear();
        st.draw(&mut s);
        assert!(screen_has(&s, "gpu-box"));
        assert!(cached_ago(&s, t0), "jobs={jobs}");
        if jobs {
            assert!(screen_has(&s, "train-on-A"));
        }
        // a fresh live frame (and jobs answer) drops the label
        let mut b = Vec::new();
        b.extend_from_slice(&sys::now().to_le_bytes());
        b.extend_from_slice(&(st.dir.vals.len() as u16).to_le_bytes());
        for &v in &st.dir.vals {
            b.extend_from_slice(&(v as i32).to_le_bytes());
        }
        st.on_live(&b);
        st.jobs.on_jobs(br#"{"live":[{"label":"train-on-A","lease":"L1"}],"done":[]}"#);
        s.clear();
        st.draw(&mut s);
        assert!(!screen_has(&s, "cached"));
    }
}

#[test]
fn privacy_2_shows_the_tailnet_traffic_as_vpn() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    // add a tailnet interface beside eno1
    let mut names: Vec<String> = st.dir.names.clone();
    names.push("n.tailscale0.rx".into());
    names.push("n.tailscale0.tx".into());
    st.dir.set_all(names.iter().map(|n| (n.as_str(), 1)));
    for (i, v) in st.dir.vals.iter_mut().enumerate() {
        *v = (10 + (i * 37) % 90) as i64;
    }
    let cur = st.info.as_str().to_owned();
    st.info.set(format!("{cur}if.tailscale0=tailscale\n").as_bytes());
    let mut s = Screen::default();
    s.resize(200, 55);
    for lvl in 0..3 {
        st.privacy = lvl;
        s.clear();
        st.draw(&mut s);
        assert_eq!(screen_has(&s, "tailscale"), lvl < 2, "{lvl}");
        assert_eq!(screen_has(&s, "vpn ▼"), lvl >= 2, "{lvl}");
    }
}

#[test]
fn privacy_modes_hide_names_then_hardware() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    let mut s = Screen::default();
    for (w, h) in [(200, 55), (120, 40), (60, 40), (160, 12)] {
        s.resize(w, h);
        for lvl in 0..3 {
            st.privacy = lvl;
            s.clear();
            st.draw(&mut s);
            // the names are there to hide in the first place
            if lvl == 0 && w == 200 {
                assert!(screen_has(&s, "gpu-box") && screen_has(&s, "Ryzen"));
            }
            if lvl >= 1 {
                assert!(!screen_has(&s, "gpu-box") && !screen_has(&s, "192.168"), "{w}x{h} {lvl}");
            }
            if lvl >= 2 {
                for bad in ["Ryzen", "RTX", "models", "nvme"] {
                    assert!(!screen_has(&s, bad), "{bad} at {w}x{h}");
                }
            }
        }
    }
}

#[test]
fn dir_and_mode_helpers() {
    let mut d = Dir::default();
    d.set_all([("a", 1), ("b", 10)].into_iter());
    assert!(d.has("a") && !d.has("c"));
    assert_eq!(Mode::H1.name(), "1h");
}

#[test]
fn help_overlay_options_presets_disk_io_net_iface_temp_scale_and_base10() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    let mut s = Screen::default();
    s.resize(160, 48);

    // 1. Open `?` help overlay and verify zero clipping
    assert!(st.on_keys(b"?"));
    assert!(st.show_help);
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "help & options"));
    assert!(screen_has(&s, &format!("v{}", crate::sys::VERSION)), "the banner shows on a tall screen");
    // a phone-width column gets the compact banner, unclipped
    s.resize(40, 50);
    s.clear();
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "bedside") && screen_has(&s, "Graph symbol"), "the compact banner on a phone");
    s.resize(160, 48);
    s.clear();
    st.draw(&mut s);
    assert!(screen_has(&s, "Graph symbol") && screen_has(&s, "Theme") && screen_has(&s, "Sample rate"));

    // 2. Toggle Graph symbol -> block, Temp scale -> fahrenheit, Base-10 -> on
    assert!(st.on_keys(b" ")); // opt 0: graph_symbol -> block
    assert_eq!(st.look.opts().graph_symbol, graph::Symbol::Block);
    assert!(st.on_keys(b"jj ")); // opt 2: temp_scale -> fahrenheit
    assert_eq!(st.look.opts().temp_scale, btheme::TempScale::Fahrenheit);
    assert!(st.on_keys(b"j ")); // opt 3: base_10_sizes -> on
    assert!(st.look.opts().base_10_sizes);
    let o = st.look.opts();
    assert_eq!(&*super::super::fmt_temp(0.0, o.temp_scale), "32°F");
    assert_eq!(&*rate_str(1000.0, o.base_10_sizes), "1.00 kB/s");

    // 3. Presets inside `?`: preset 1 = CPU+Procs, preset 0 = default
    assert!(st.on_keys(b"1"));
    assert_eq!(st.panel_show[BOX_CPU], Some(true));
    assert_eq!(st.panel_show[BOX_MEM], Some(false));
    assert_eq!(st.panel_show[BOX_PROCS], Some(true));
    assert!(st.on_keys(b"0"));
    assert!(st.panel_show.iter().all(Option::is_none));

    // 4. Close overlay with '?'
    assert!(st.on_keys(b"?"));
    assert!(!st.show_help);

    // 5. Disk I/O graph mode (`I`) and net interface cycling (`i`)
    assert!(st.on_keys(b"I"));
    assert!(st.disk_io_mode);
    assert!(st.on_keys(b"i"));
    assert!(st.net_iface.is_some());
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "°F"));

    // 6. disks_filter matching
    assert!(disks_filter_allows("", "root"));
    assert!(disks_filter_allows("/ /home", "root"));
    assert!(!disks_filter_allows("/ /home", "/var"));
    assert!(!disks_filter_allows("exclude=/boot", "/boot"));
    assert!(disks_filter_allows("exclude=/boot", "root"));
}

#[cfg(feature = "net")]
#[test]
fn mobile_bare_layout_and_keyboard_free_tap_targets() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    st.hosts.push(Host { name: "nas".into(), addr: "/nonexistent".into(), token: String::new(), ..Default::default() });
    let mut s = Screen::default();
    for (w, h) in [(45, 49), (49, 45)] {
        s.resize(w, h);
        s.clear();
        s.clipped = 0;
        st.draw(&mut s);
        assert_eq!(s.clipped, 0, "{w}x{h}");
        // Borderless bare mode: top rule starts with '─', no side '│'
        assert_eq!(s.back[0].ch, '─', "{w}x{h}");
        assert_ne!(s.back[w].ch, '│', "{w}x{h}");
        // 3-row bottom dock exposes FLEET, MENU, and NEXT host tap zones
        let menu_hit = st.hits.items.iter().find(|t| t.act == Act::TouchMenu).expect("TouchMenu hit");
        assert!(menu_hit.w >= 15 && menu_hit.h == 3, "{w}x{h} {menu_hit:?}");
        assert!(st.hits.has(Act::Key(b'f')) && st.hits.has(Act::Key(b'\t')));
    }
    // Tap MENU -> full-screen big-button touch deck (zero clipping)
    assert!(st.act(Act::TouchMenu));
    assert!(st.show_menu);
    s.resize(45, 49);
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "FLEET VIEW") && screen_has(&s, "CLOSE"));
    assert!(!screen_has(&s, "ALL OPTIONS"));
    let fleet_hit = st.hits.items.iter().find(|t| t.act == Act::MenuDo(b'f')).expect("fleet tile");
    assert!(fleet_hit.w >= 18 && fleet_hit.h >= 3, "{fleet_hit:?}");
    assert!(st.hits.has(Act::HelpOpt(0)) && st.hits.has(Act::HelpOpt(6)) && st.hits.has(Act::Quit));
    // Tap GRAPH STYLE inside touch menu -> auto-persists to config.toml!
    let dir = crate::store::TmpDir::new("tui-save");
    let cfg_file = dir.0.join("config.toml");
    std::fs::write(&cfg_file, "interval = 2\n").unwrap();
    st.persist_cfg = Some(cfg_file.clone());
    assert!(st.act(Act::HelpOpt(0)));
    assert_eq!(st.look.opts().graph_symbol, graph::Symbol::Block);
    let loaded = crate::config::load(Some(cfg_file.to_str().unwrap())).unwrap();
    assert_eq!(crate::tui::btheme::opts_from_entries(&loaded.btop_entries).0.graph_symbol, graph::Symbol::Block);
    assert_eq!(loaded.interval, 2);
    // Tap THEME -> next built-in palette, applied live and saved by name
    assert!(st.hits.has(Act::HelpOpt(12)));
    assert!(st.act(Act::HelpOpt(12)));
    assert_eq!(st.look.theme_name(), "dark");
    assert_eq!(st.look.theme().main_bg, btheme::DARK_THEME.main_bg);
    let loaded = crate::config::load(Some(cfg_file.to_str().unwrap())).unwrap();
    assert_eq!(btheme::resolve_theme(&loaded.theme_entries), btheme::DARK_THEME);
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    // Tap FLEET VIEW -> closes menu and opens fleet view
    assert!(st.act(Act::MenuDo(b'f')));
    assert!(!st.show_menu && st.show_fleet);
    // Short phone viewport when on-screen keyboard pops up (45x20, 49x22):
    // stays Narrow with dock, and menu scrolls smoothly to reach all tiles!
    st.show_fleet = false;
    st.show_menu = true;
    st.menu_scroll = 0;
    s.resize(45, 20);
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(st.menu_vmax > 0);
    // Scroll down to bottom via swipe/wheel/PageDown nav
    while st.menu_scroll < st.menu_vmax {
        assert!(st.act(Act::Nav(super::super::Nav::PageDown)));
    }
    s.clear();
    s.clipped = 0;
    st.draw(&mut s);
    assert_eq!(s.clipped, 0);
    assert!(screen_has(&s, "PANELS") && st.hits.has(Act::HelpPanel(BOX_PROCS)));
}

/// Sizes the layout tests walk: tiny, phone, short splits, the usual
/// terminals and big ones.
const POLICY_SIZES: [(usize, usize); 21] = [
    (40, 10),
    (60, 15),
    (80, 24),
    (100, 30),
    (120, 40),
    (200, 60),
    (30, 5),
    (80, 4),
    (60, 20),
    (80, 20),
    (100, 12),
    (64, 8),
    (150, 24),
    (100, 24),
    (200, 6),
    (16, 6),
    (15, 30),
    (45, 49),
    (300, 80),
    (8, 2),
    (8, 5),
];

#[test]
fn every_enabled_panel_is_laid_out_and_only_tiny_sizes_get_the_ticker() {
    let all_on = Opts { has_gpu: true, has_power: true, procs: true, sensors: true, show: [None, None, None, None, None, None, None, Some(true)] };
    let few = Opts {
        has_power: true,
        procs: true,
        sensors: true,
        show: [Some(true), Some(false), Some(true), Some(false), None, Some(true), None, None],
        ..Opts::default()
    };
    for (w, h) in POLICY_SIZES {
        let tiny = h <= TICKER_MAX_ROWS || w < BOX_MIN_W;
        assert_eq!(kind_of(w, h) == Kind::Ticker, tiny, "{w}x{h}");
        for o in [all_on, few, Opts::default()] {
            let p = plan_with(w, h, o);
            assert_eq!(p.kind == Kind::Ticker, tiny, "{w}x{h}");
            if tiny {
                continue;
            }
            let vis = o.visible();
            for (i, r) in p.boxes() {
                // on: laid out, at least a border and a row; off: absent
                assert_eq!(r.h > 0 && r.w > 0, vis[i], "{w}x{h} box {} {o:?}", i + 1);
                if vis[i] {
                    assert!(r.h >= 3 && r.w >= 4 && r.y + r.h <= p.page_h, "{w}x{h} box {} {r:?}", i + 1);
                }
            }
            // the process list keeps a header and 3 rows or more
            if vis[BOX_PROCS] {
                assert!(p.procs.h >= 6, "{w}x{h} procs {:?}", p.procs);
            }
            assert!(p.page_h >= p.footer_y && p.footer_y <= h, "{w}x{h}");
            // a page that scrolls always has a footer row for its counts
            if p.page_h > p.footer_y {
                assert!(p.footer_y < h, "{w}x{h}");
            }
        }
    }
    // short and wide: the boxes that do not fit beside each other wrap to
    // more rows (they used to be dropped)
    let p = plan_with(80, 20, all_on);
    assert_eq!(p.kind, Kind::Strip);
    assert!(p.page_h > p.footer_y && p.procs.h > 0 && p.sensors.h > 0 && p.gpu.h > 0);
    // 100x23: two rows share the height without scrolling
    let p = plan_with(100, 23, Opts { has_power: true, procs: true, sensors: true, ..Opts::default() });
    assert_eq!((p.kind, p.page_h), (Kind::Strip, p.footer_y));
    // narrow and short (40x10): a stacked page, not one lone box
    let p = plan_with(40, 10, all_on);
    assert_eq!(p.kind, Kind::Narrow);
    assert!(p.page_h > p.footer_y);
    // medium terminals show the process and sensors boxes by default
    let p = plan_with(120, 40, Opts { has_power: true, procs: true, sensors: true, ..Opts::default() });
    assert!(p.procs.h > 0 && p.sensors.h > 0);
}

/// Every box title met while scrolling the host page from top to bottom.
fn titles_seen(st: &mut State, s: &mut Screen) -> Vec<&'static str> {
    const TITLES: [&str; 8] = ["¹cpu", "²mem", "³disks", "⁴net", "⁵power", "⁶proc", "⁷sensors", "⁸gpu"];
    let mut seen = Vec::new();
    st.vscroll = 0;
    loop {
        s.clear();
        s.clipped = 0;
        st.draw(s);
        assert_eq!(s.clipped, 0, "{}x{} scroll {}", s.w, s.h, st.vscroll);
        for t in TITLES {
            if screen_has(s, t) && !seen.contains(&t) {
                seen.push(t);
            }
        }
        if st.vscroll >= st.vmax {
            break;
        }
        st.vscroll += 1;
    }
    seen
}

#[test]
fn every_enabled_panel_is_drawn_scrolled_or_not() {
    let cfg = Config::default();
    for mac in [false, true] {
        let mut st = fake_state(&cfg, mac);
        fake_panels(&mut st);
        st.panel_show[BOX_GPU] = Some(true);
        let mut s = Screen::default();
        for (w, h) in POLICY_SIZES {
            s.resize(w, h);
            let seen = titles_seen(&mut st, &mut s);
            let tiny = h <= TICKER_MAX_ROWS || w < BOX_MIN_W;
            if tiny {
                // the ticker: unboxed lines with their %, no box titles
                if h >= 3 {
                    let ram = (0..w).map(|x| s.back[2 * w + x].ch).collect::<String>();
                    assert!(ram.starts_with("RAM") && ram.contains('%'), "{w}x{h} {ram:?}");
                }
                assert!(seen.is_empty(), "{w}x{h} {seen:?}");
                assert_eq!(st.vmax, 0);
                continue;
            }
            // power: the fake host has package power; all 8 boxes are on
            assert_eq!(seen.len(), 8, "{w}x{h} mac={mac} saw {seen:?}");
        }
        // a box turned off stays off at every size
        st.panel_show[BOX_SENSORS] = Some(false);
        for (w, h) in [(80, 24), (200, 60), (60, 20)] {
            s.resize(w, h);
            let seen = titles_seen(&mut st, &mut s);
            assert!(!seen.contains(&"⁷sensors") && seen.len() == 7, "{w}x{h} {seen:?}");
        }
    }
}

#[test]
fn a_page_taller_than_the_window_scrolls_by_keys_and_wheel() {
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    let mut s = Screen::default();
    // 80x24: a stacked page; the process box is below the window at first
    s.resize(80, 24);
    st.draw(&mut s);
    assert!(st.vmax > 0 && st.vscroll == 0);
    assert!(!st.procs_on_screen);
    // the footer says how much is below, and draws a thumb on the right border
    let foot = (0..80).map(|x| s.back[23 * 80 + x].ch).collect::<String>();
    assert!(foot.contains(&format!("▼ {} rows", st.vmax)) && foot.contains("panels"), "{foot}");
    assert_eq!(s.back[79].ch, '┃');
    // PgDn: the page moves a window less a row
    assert!(st.on_keys(b"\x1b[6~"));
    assert_eq!(st.vscroll, 22);
    // End / Home: the bottom and the top of the page
    assert!(st.on_keys(b"\x1b[F"));
    assert_eq!(st.vscroll, st.vmax);
    st.draw(&mut s);
    let foot = (0..80).map(|x| s.back[23 * 80 + x].ch).collect::<String>();
    assert!(foot.contains(&format!("▲ {} rows", st.vmax)) && !foot.contains('▼'), "{foot}");
    assert!(st.on_keys(b"\x1b[H"));
    assert_eq!(st.vscroll, 0);
    st.draw(&mut s);
    // ↓ with the process list off screen moves the page; shift-↓ always does
    assert!(st.on_keys(b"\x1b[B"));
    assert_eq!(st.vscroll, 1);
    assert!(st.on_keys(b"\x1b[1;2B"));
    assert_eq!(st.vscroll, 2);
    st.draw(&mut s);
    // the wheel over the CPU box (column 10, row 5) scrolls the page
    let before = st.vscroll;
    assert!(st.on_keys(b"\x1b[<65;10;5M"));
    assert_eq!(st.vscroll, before + crate::tui::input::WHEEL_LINES);
    assert!(st.on_keys(b"\x1b[<64;10;5M"));
    assert_eq!(st.vscroll, before);
    // with the process list on screen, ↓ and the wheel over it move the
    // list, not the page (the existing bindings are kept)
    st.vscroll = st.vmax;
    st.draw(&mut s);
    assert!(st.procs_on_screen);
    let hit = st.hits.items.iter().find(|t| t.act == Act::Procs).copied().expect("process box on screen");
    let (top, pscroll) = (st.vscroll, st.pv.scroll);
    let wheel = format!("\x1b[<65;{};{}M", hit.x + 3, hit.y + 3);
    assert!(st.on_keys(wheel.as_bytes()));
    assert_eq!(st.vscroll, top);
    assert!(st.pv.scroll > pscroll);
    // a strip (80x20) and a short grid (100x12 strip, 150x24 grid) scroll too
    for (w, h) in [(80, 20), (100, 12)] {
        s.resize(w, h);
        st.vscroll = 0;
        st.draw(&mut s);
        assert!(st.vmax > 0, "{w}x{h}");
        assert!(st.on_keys(b"\x1b[6~"), "{w}x{h}");
        assert!(st.vscroll > 0, "{w}x{h}");
    }
    // a window the page fits: nothing to scroll, no thumb
    s.resize(200, 60);
    st.vscroll = 0;
    st.draw(&mut s);
    assert_eq!(st.vmax, 0);
    assert!(!st.on_keys(b"\x1b[1;2B"));
}

#[test]
fn panel_choices_are_saved_as_panels_in_btop_and_read_back() {
    use crate::tui::btheme;
    assert_eq!(btheme::panels_str(&[None; BOX_COUNT]), None);
    let mut show = [None; BOX_COUNT];
    show[BOX_PROCS] = Some(false);
    show[BOX_GPU] = Some(true);
    let v = btheme::panels_str(&show).expect("not the default");
    assert_eq!(v, "cpu mem disks net power sensors gpu");
    let back = btheme::panels_of(&v);
    assert_eq!(back[BOX_PROCS], Some(false));
    assert_eq!(back[BOX_GPU], Some(true));
    assert_eq!(back[BOX_CPU], Some(true));
    assert_eq!(btheme::panels_of("cpu, procs")[BOX_PROCS], Some(true));
    // a key press writes it to the config file the TUI loaded
    let cfg = Config::default();
    let mut st = fake_state(&cfg, false);
    fake_panels(&mut st);
    let mut s = Screen::default();
    s.resize(120, 40);
    st.draw(&mut s);
    let dir = crate::store::TmpDir::new("tui-panels");
    let cfg_file = dir.0.join("config.toml");
    std::fs::write(&cfg_file, "interval = 2\n").unwrap();
    st.persist_cfg = Some(cfg_file.clone());
    assert!(st.on_keys(b"7"));
    assert_eq!(st.look.opts().panels[BOX_SENSORS], Some(false));
    let loaded = crate::config::load(Some(cfg_file.to_str().unwrap())).unwrap();
    let o = btheme::opts_from_entries(&loaded.btop_entries).0;
    assert_eq!(o.panels[BOX_SENSORS], Some(false));
    assert_eq!(o.panels[BOX_PROCS], Some(true));
    // a new TUI with that config starts with sensors off
    let mut st2 = fake_state(&cfg, false);
    st2.look.update_opts(|x| x.panels = o.panels);
    st2.sync_btop_opts();
    assert_eq!(st2.panel_show[BOX_SENSORS], Some(false));
    // `0` in `?` (show defaults) removes the key again
    st.show_help = true;
    assert!(st.on_keys(b"0"));
    let loaded = crate::config::load(Some(cfg_file.to_str().unwrap())).unwrap();
    assert!(!loaded.btop_entries.iter().any(|(k, _)| k == "panels"), "{:?}", loaded.btop_entries);
}
