//! Change notification for the agents' log directories, so a pass stats and
//! reads only the logs and directories that changed instead of polling them
//! all (`Tracker::pass`).
//!
//! - Linux: inotify, one watch per log directory (a directory's watch also
//!   reports writes to the files in it).
//! - macOS: FSEvents, one stream over the log roots (recursive, per-file
//!   events, no descriptor per file), delivered on a dispatch queue and
//!   collected at the next pass. FSEvents reports a write to a file when
//!   the writer closes it, so a log its agent keeps open (Codex) is also
//!   watched with kqueue (`file`: one descriptor each, for the logs written
//!   in the last week, at most `MAX_FILES`).
//! - Elsewhere (Windows), on network and FUSE filesystems (whose changes
//!   on other machines raise no local event) and once inotify's watch limit
//!   is reached: no watch, the tracker polls as before.
//!
//! Events only say where to look: the tracker still stats what an event
//! names, and a slow full rescan catches anything missed. A queue overflow
//! (inotify's `IN_Q_OVERFLOW`, FSEvents' dropped or must-scan events) asks
//! for a full rescan at once.
use std::path::{Path, PathBuf};

/// What changed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", target_os = "macos")), allow(dead_code))]
pub enum Ev {
    /// a directory's entries (a file or directory created, removed or
    /// renamed in it), or the directory itself went away
    Dir(PathBuf),
    /// a file was written, created, removed or renamed
    File(PathBuf),
    /// events were lost: look at everything
    All,
}

/// Events held between passes before they are dropped for a full rescan.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const MAX_QUEUED: usize = 1 << 16;

pub struct Watch {
    imp: imp::Imp,
}

impl Watch {
    /// None where change notification is not available.
    pub fn new() -> Option<Watch> {
        imp::Imp::new().map(|imp| Watch { imp })
    }

    /// The mechanism: "inotify" or "fsevents".
    pub fn mode(&self) -> &'static str {
        imp::MODE
    }

    /// The directories under which logs are looked for (FSEvents watches
    /// these trees; inotify watches each directory on its own).
    pub fn set_roots(&mut self, roots: &[PathBuf], out: &mut Vec<Ev>) {
        self.imp.set_roots(roots, out);
    }

    /// Watch `dir` (its entries and the files in it). False: not watched,
    /// keep polling it.
    pub fn dir(&mut self, dir: &Path) -> bool {
        self.imp.dir(dir)
    }

    /// `dir` is no longer looked at.
    pub fn forget(&mut self, dir: &Path) {
        self.imp.forget(dir);
    }

    /// Report every write to the log `p` even while its writer keeps it
    /// open (kqueue; inotify's directory watch already does). False: only
    /// what the directory's watch reports.
    pub fn file(&mut self, p: &Path) -> bool {
        self.imp.file(p)
    }

    /// `p` is no longer watched on its own.
    pub fn forget_file(&mut self, p: &Path) {
        self.imp.forget_file(p);
    }

    /// The events since the last call (never blocks).
    pub fn drain(&mut self, out: &mut Vec<Ev>) {
        self.imp.drain(out);
    }

    /// At most `n` logs watched on their own (tests: running out).
    #[cfg(all(test, target_os = "macos"))]
    pub fn limit_files(&mut self, n: usize) {
        self.imp.max_files = n;
    }
}

/// Whether events about `p`'s filesystem are complete: false on network
/// and FUSE filesystems (and when it cannot be told).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn local_fs(p: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(c) = std::ffi::CString::new(p.as_os_str().as_bytes()) else { return false };
    // SAFETY: a zeroed statfs is a valid out buffer; c is NUL-terminated.
    let mut s: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(c.as_ptr(), &mut s) } != 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        // NFS, SMB, CIFS, SMB2, FUSE (sshfs, rclone, ...), Ceph, AFS,
        // Coda, 9p, GlusterFS is FUSE, Lustre
        const REMOTE: [i64; 10] = [0x6969, 0x517B, 0xFF53_4D42, 0xFE53_4D42, 0x6573_5546, 0x00C3_6400, 0x5346_414F, 0x7375_7245, 0x0102_1997, 0x0BD0_0BD0];
        #[allow(clippy::unnecessary_cast)]
        let t = s.f_type as i64 & 0xFFFF_FFFF;
        !REMOTE.contains(&t)
    }
    #[cfg(target_os = "macos")]
    {
        s.f_flags & libc::MNT_LOCAL as u32 != 0
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use super::{Ev, MAX_QUEUED, local_fs};
    use std::collections::HashMap;
    use std::ffi::{CString, OsStr};
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};

    pub const MODE: &str = "inotify";
    const MASK: u32 = libc::IN_CREATE
        | libc::IN_DELETE
        | libc::IN_MOVED_FROM
        | libc::IN_MOVED_TO
        | libc::IN_MODIFY
        | libc::IN_ATTRIB
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF
        | libc::IN_ONLYDIR;

    pub struct Imp {
        fd: i32,
        by_wd: HashMap<i32, PathBuf>,
        by_path: HashMap<PathBuf, i32>,
        /// the watch limit was reached: no new watch until one is removed
        full: bool,
        buf: Vec<u8>,
    }

    impl Drop for Imp {
        fn drop(&mut self) {
            // SAFETY: fd is the inotify descriptor this owns.
            unsafe { libc::close(self.fd) };
        }
    }

    impl Imp {
        pub fn new() -> Option<Imp> {
            // SAFETY: plain syscall.
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            (fd >= 0).then(|| Imp { fd, by_wd: HashMap::new(), by_path: HashMap::new(), full: false, buf: vec![0u8; 64 << 10] })
        }

        pub fn set_roots(&mut self, _roots: &[PathBuf], _out: &mut Vec<Ev>) {}

        pub fn file(&mut self, _p: &Path) -> bool {
            true
        }

        pub fn forget_file(&mut self, _p: &Path) {}

        pub fn dir(&mut self, dir: &Path) -> bool {
            let had = self.by_path.get(dir).copied();
            if had.is_none() && (self.full || !local_fs(dir)) {
                return false;
            }
            let Ok(c) = CString::new(dir.as_os_str().as_bytes()) else { return false };
            // Asked again even when the path has a watch: the directory may
            // have been removed and made again, and the old one's
            // IN_DELETE_SELF and IN_IGNORED can come after the new one is
            // listed (the kernel sends them when it lets go of the old
            // inode). The same inode gives back its watch (same mask).
            // SAFETY: fd is an inotify descriptor; c is NUL-terminated.
            let wd = unsafe { libc::inotify_add_watch(self.fd, c.as_ptr(), MASK) };
            if wd < 0 {
                if std::io::Error::last_os_error().raw_os_error() == Some(libc::ENOSPC) {
                    self.full = true;
                }
                return false;
            }
            if had == Some(wd) {
                return true;
            }
            if had.is_some() {
                // the old directory's watch: its late events name no path
                self.forget(dir);
            }
            if self.by_wd.get(&wd).is_some_and(|p| p != dir) {
                // the same directory under another path (a symlink): one
                // path per watch, the other is polled
                return false;
            }
            self.by_wd.insert(wd, dir.to_path_buf());
            self.by_path.insert(dir.to_path_buf(), wd);
            true
        }

        pub fn forget(&mut self, dir: &Path) {
            if let Some(wd) = self.by_path.remove(dir) {
                self.by_wd.remove(&wd);
                // SAFETY: fd is an inotify descriptor; a stale wd only fails.
                unsafe { libc::inotify_rm_watch(self.fd, wd) };
                self.full = false;
            }
        }

        pub fn drain(&mut self, out: &mut Vec<Ev>) {
            let start = out.len();
            loop {
                // SAFETY: buf is valid for its length; fd is non-blocking.
                let n = unsafe { libc::read(self.fd, self.buf.as_mut_ptr().cast(), self.buf.len()) };
                if n <= 0 {
                    break;
                }
                let n = n as usize;
                let head = std::mem::size_of::<libc::inotify_event>();
                let mut i = 0;
                while i + head <= n {
                    // SAFETY: the kernel writes whole events; read unaligned.
                    let e: libc::inotify_event = unsafe { std::ptr::read_unaligned(self.buf[i..].as_ptr().cast()) };
                    let name_end = (i + head + e.len as usize).min(n);
                    let raw = &self.buf[i + head..name_end];
                    let name = &raw[..raw.iter().position(|&b| b == 0).unwrap_or(raw.len())];
                    i = name_end;
                    if e.mask & libc::IN_Q_OVERFLOW != 0 {
                        out.push(Ev::All);
                        continue;
                    }
                    let Some(dir) = self.by_wd.get(&e.wd).cloned() else { continue };
                    if e.mask & (libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_UNMOUNT) != 0 {
                        // gone (or moved away): its parent lists it again
                        if let Some(p) = dir.parent() {
                            out.push(Ev::Dir(p.to_path_buf()));
                        }
                        out.push(Ev::Dir(dir.clone()));
                        if e.mask & libc::IN_IGNORED != 0 {
                            self.by_wd.remove(&e.wd);
                            self.by_path.remove(&dir);
                            self.full = false;
                        } else {
                            self.forget(&dir);
                        }
                        continue;
                    }
                    if name.is_empty() {
                        continue;
                    }
                    if e.mask & (libc::IN_CREATE | libc::IN_DELETE | libc::IN_MOVED_FROM | libc::IN_MOVED_TO) != 0 {
                        out.push(Ev::Dir(dir.clone()));
                    }
                    if e.mask & libc::IN_ISDIR == 0 {
                        out.push(Ev::File(dir.join(OsStr::from_bytes(name))));
                    }
                }
                if out.len() - start > MAX_QUEUED {
                    out.truncate(start);
                    out.push(Ev::All);
                }
            }
        }
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use super::{Ev, MAX_QUEUED, local_fs};
    use std::collections::HashMap;
    use std::ffi::{CStr, CString, OsStr, c_char, c_void};
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    pub const MODE: &str = "fsevents";

    type CfRef = *const c_void;
    type Callback = extern "C" fn(stream: *const c_void, info: *mut c_void, n: usize, paths: *mut c_void, flags: *const u32, ids: *const u64);

    #[repr(C)]
    struct Context {
        version: isize,
        info: *mut c_void,
        retain: *const c_void,
        release: *const c_void,
        copy_description: *const c_void,
    }

    #[link(name = "CoreServices", kind = "framework")]
    unsafe extern "C" {
        fn FSEventStreamCreate(alloc: CfRef, cb: Callback, ctx: *const Context, paths: CfRef, since: u64, latency: f64, flags: u32) -> *mut c_void;
        fn FSEventStreamSetDispatchQueue(s: *mut c_void, q: *mut c_void);
        fn FSEventStreamStart(s: *mut c_void) -> u8;
        fn FSEventStreamStop(s: *mut c_void);
        fn FSEventStreamInvalidate(s: *mut c_void);
        fn FSEventStreamRelease(s: *mut c_void);
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        fn CFStringCreateWithBytes(alloc: CfRef, bytes: *const u8, n: isize, enc: u32, external: u8) -> CfRef;
        fn CFArrayCreate(alloc: CfRef, values: *const CfRef, n: isize, cbs: *const c_void) -> CfRef;
        fn CFRelease(x: CfRef);
        static kCFTypeArrayCallBacks: c_void;
    }

    unsafe extern "C" {
        fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> *mut c_void;
        fn dispatch_sync_f(q: *mut c_void, ctx: *mut c_void, f: extern "C" fn(*mut c_void));
        fn dispatch_release(o: *mut c_void);
    }

    const UTF8: u32 = 0x0800_0100;
    const SINCE_NOW: u64 = u64::MAX;
    const NO_DEFER: u32 = 0x02;
    const FILE_EVENTS: u32 = 0x10;
    // event flags
    const MUST_SCAN: u32 = 0x01;
    const USER_DROPPED: u32 = 0x02;
    const KERNEL_DROPPED: u32 = 0x04;
    const ROOT_CHANGED: u32 = 0x20;
    const MOUNT: u32 = 0x40;
    const UNMOUNT: u32 = 0x80;
    const CREATED: u32 = 0x100;
    const REMOVED: u32 = 0x200;
    const RENAMED: u32 = 0x800;
    const IS_DIR: u32 = 0x20000;
    /// seconds FSEvents gathers events before delivering them
    const LATENCY: f64 = 0.5;

    /// What the callback (on the dispatch queue's thread) hands over.
    #[derive(Default)]
    struct Shared {
        evs: Vec<(Vec<u8>, u32)>,
        lost: bool,
    }

    struct Stream {
        stream: *mut c_void,
        queue: *mut c_void,
        shared: *mut Mutex<Shared>,
        /// (as given, as FSEvents reports it: symlinks resolved)
        roots: Vec<(PathBuf, PathBuf)>,
    }

    extern "C" fn noop(_: *mut c_void) {}

    extern "C" fn callback(_s: *const c_void, info: *mut c_void, n: usize, paths: *mut c_void, flags: *const u32, _ids: *const u64) {
        // SAFETY: info is the Mutex this stream was created with, alive
        // until the stream is invalidated and its queue drained; paths
        // and flags hold n entries (C strings: no kFSEventStreamCreateFlagUseCFTypes).
        let shared = unsafe { &*(info as *const Mutex<Shared>) };
        let paths = paths as *const *const c_char;
        let Ok(mut sh) = shared.lock() else { return };
        for i in 0..n {
            if sh.evs.len() >= MAX_QUEUED {
                sh.lost = true;
                sh.evs.clear();
                break;
            }
            let (p, f) = unsafe { (CStr::from_ptr(*paths.add(i)), *flags.add(i)) };
            sh.evs.push((p.to_bytes().to_vec(), f));
        }
    }

    impl Stream {
        fn start(roots: &[PathBuf]) -> Option<Stream> {
            let roots: Vec<(PathBuf, PathBuf)> = roots.iter().filter_map(|r| Some((r.clone(), std::fs::canonicalize(r).ok()?))).collect();
            if roots.is_empty() {
                return None;
            }
            // SAFETY: CoreFoundation and dispatch calls with valid
            // arguments; every object created is released below or in Drop.
            unsafe {
                let strs: Vec<CfRef> = roots
                    .iter()
                    .map(|(_, c)| {
                        let b = c.as_os_str().as_bytes();
                        CFStringCreateWithBytes(std::ptr::null(), b.as_ptr(), b.len() as isize, UTF8, 0)
                    })
                    .collect();
                if strs.iter().any(|s| s.is_null()) {
                    strs.iter().filter(|s| !s.is_null()).for_each(|s| CFRelease(*s));
                    return None;
                }
                let arr = CFArrayCreate(std::ptr::null(), strs.as_ptr(), strs.len() as isize, &kCFTypeArrayCallBacks);
                for s in &strs {
                    CFRelease(*s);
                }
                if arr.is_null() {
                    return None;
                }
                let shared = Box::into_raw(Box::new(Mutex::new(Shared::default())));
                let ctx = Context { version: 0, info: shared.cast(), retain: std::ptr::null(), release: std::ptr::null(), copy_description: std::ptr::null() };
                let stream = FSEventStreamCreate(std::ptr::null(), callback, &ctx, arr, SINCE_NOW, LATENCY, NO_DEFER | FILE_EVENTS);
                CFRelease(arr);
                if stream.is_null() {
                    drop(Box::from_raw(shared));
                    return None;
                }
                let queue = dispatch_queue_create(c"bedside.agents.fsevents".as_ptr(), std::ptr::null());
                FSEventStreamSetDispatchQueue(stream, queue);
                let s = Stream { stream, queue, shared, roots };
                if FSEventStreamStart(stream) == 0 {
                    return None;
                }
                Some(s)
            }
        }

        /// The path as the tracker knows it (under the root as given).
        fn tracker_path(&self, p: &[u8]) -> PathBuf {
            let p = Path::new(OsStr::from_bytes(p));
            for (given, canon) in &self.roots {
                if let Ok(rest) = p.strip_prefix(canon) {
                    return if rest.as_os_str().is_empty() { given.clone() } else { given.join(rest) };
                }
            }
            p.to_path_buf()
        }
    }

    impl Drop for Stream {
        fn drop(&mut self) {
            // SAFETY: the stream and queue were created in start(); after
            // the stream is invalidated, an empty block run on its queue
            // waits out a callback in progress, then the shared state is
            // freed.
            unsafe {
                FSEventStreamStop(self.stream);
                FSEventStreamInvalidate(self.stream);
                FSEventStreamRelease(self.stream);
                dispatch_sync_f(self.queue, std::ptr::null_mut(), noop);
                dispatch_release(self.queue);
                drop(Box::from_raw(self.shared));
            }
        }
    }

    /// Logs watched with kqueue at most (a descriptor each).
    const MAX_FILES: usize = 2048;

    pub struct Imp {
        stream: Option<Stream>,
        roots: Vec<PathBuf>,
        kq: i32,
        /// path -> (descriptor, id); id -> path
        files: HashMap<PathBuf, (i32, usize)>,
        ids: HashMap<usize, PathBuf>,
        next_id: usize,
        pub(super) max_files: usize,
    }

    impl Drop for Imp {
        fn drop(&mut self) {
            for (fd, _) in self.files.values() {
                // SAFETY: descriptors this owns.
                unsafe { libc::close(*fd) };
            }
            unsafe { libc::close(self.kq) };
        }
    }

    impl Imp {
        pub fn new() -> Option<Imp> {
            // SAFETY: plain syscalls on valid out buffers.
            let kq = unsafe { libc::kqueue() };
            if kq < 0 {
                return None;
            }
            unsafe { libc::fcntl(kq, libc::F_SETFD, libc::FD_CLOEXEC) };
            // a launchd agent starts with 256 descriptors: room for the
            // file watches, within the hard limit
            let mut lim: libc::rlimit = unsafe { std::mem::zeroed() };
            let mut max_files = 0;
            if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
                let want = (MAX_FILES as u64 + 1024).min(lim.rlim_max);
                if lim.rlim_cur < want {
                    let l = libc::rlimit { rlim_cur: want, rlim_max: lim.rlim_max };
                    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &l) } == 0 {
                        lim.rlim_cur = want;
                    }
                }
                // a quarter of the descriptors at most
                max_files = MAX_FILES.min(lim.rlim_cur as usize / 4);
            }
            Some(Imp { stream: None, roots: Vec::new(), kq, files: HashMap::new(), ids: HashMap::new(), next_id: 1, max_files })
        }

        pub fn file(&mut self, p: &Path) -> bool {
            if self.files.contains_key(p) {
                return true;
            }
            if self.files.len() >= self.max_files {
                return false;
            }
            let Ok(c) = CString::new(p.as_os_str().as_bytes()) else { return false };
            // SAFETY: c is NUL-terminated; O_EVTONLY opens for events only
            // (the volume can still be unmounted).
            let fd = unsafe { libc::open(c.as_ptr(), libc::O_EVTONLY | libc::O_CLOEXEC) };
            if fd < 0 {
                return false;
            }
            let id = self.next_id;
            self.next_id += 1;
            let ev = libc::kevent {
                ident: fd as usize,
                filter: libc::EVFILT_VNODE,
                flags: libc::EV_ADD | libc::EV_CLEAR,
                fflags: libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_ATTRIB | libc::NOTE_REVOKE,
                data: 0,
                udata: id as *mut c_void,
            };
            // SAFETY: one change, no events asked back.
            if unsafe { libc::kevent(self.kq, &ev, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
                unsafe { libc::close(fd) };
                return false;
            }
            self.files.insert(p.to_path_buf(), (fd, id));
            self.ids.insert(id, p.to_path_buf());
            true
        }

        pub fn forget_file(&mut self, p: &Path) {
            if let Some((fd, id)) = self.files.remove(p) {
                self.ids.remove(&id);
                // SAFETY: closing the descriptor removes its kevent.
                unsafe { libc::close(fd) };
            }
        }

        pub fn set_roots(&mut self, roots: &[PathBuf], out: &mut Vec<Ev>) {
            let mut r: Vec<PathBuf> = roots.iter().filter(|r| r.is_dir() && local_fs(r)).cloned().collect();
            r.sort();
            r.dedup();
            // a root inside another is covered by it
            let all = r.clone();
            r.retain(|x| !all.iter().any(|y| y != x && x.starts_with(y)));
            if r == self.roots && (self.stream.is_some() || r.is_empty()) {
                return;
            }
            self.stream = None;
            self.stream = Stream::start(&r);
            self.roots = if self.stream.is_some() { r } else { Vec::new() };
            // events between the old stream and the new one are lost
            out.push(Ev::All);
        }

        pub fn dir(&mut self, dir: &Path) -> bool {
            // a network or FUSE mount inside a root raises no event for
            // changes made elsewhere
            self.stream.as_ref().is_some_and(|s| s.roots.iter().any(|(given, _)| dir.starts_with(given))) && local_fs(dir)
        }

        pub fn forget(&mut self, dir: &Path) {
            // the logs under it (moving a directory above them raises no
            // event for each)
            let under: Vec<PathBuf> = self.files.keys().filter(|p| p.starts_with(dir)).cloned().collect();
            for p in under {
                self.forget_file(&p);
            }
        }

        pub fn drain(&mut self, out: &mut Vec<Ev>) {
            // kqueue: writes to the logs watched one by one
            let zero = libc::timespec { tv_sec: 0, tv_nsec: 0 };
            // SAFETY: a zeroed kevent array is a valid out buffer.
            let mut evs: [libc::kevent; 64] = unsafe { std::mem::zeroed() };
            loop {
                let n = unsafe { libc::kevent(self.kq, std::ptr::null(), 0, evs.as_mut_ptr(), evs.len() as i32, &zero) };
                if n <= 0 {
                    break;
                }
                for e in &evs[..n as usize] {
                    let Some(p) = self.ids.get(&(e.udata as usize)).cloned() else { continue };
                    if e.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE) != 0 {
                        // that file is gone from its path: the tracker
                        // watches what is there now when it stats it
                        self.forget_file(&p);
                    }
                    out.push(Ev::File(p));
                }
                if (n as usize) < evs.len() {
                    break;
                }
            }
            let Some(s) = &self.stream else { return };
            // SAFETY: shared lives as long as the stream (see Drop).
            let (evs, lost) = {
                let Ok(mut sh) = (unsafe { &*s.shared }).lock() else { return };
                (std::mem::take(&mut sh.evs), std::mem::take(&mut sh.lost))
            };
            if lost {
                out.push(Ev::All);
            }
            for (p, f) in evs {
                if f & (MUST_SCAN | USER_DROPPED | KERNEL_DROPPED | ROOT_CHANGED | MOUNT | UNMOUNT) != 0 {
                    out.push(Ev::All);
                    continue;
                }
                let p = s.tracker_path(&p);
                if f & (CREATED | REMOVED | RENAMED) != 0
                    && let Some(d) = p.parent()
                {
                    out.push(Ev::Dir(d.to_path_buf()));
                }
                if f & IS_DIR != 0 {
                    out.push(Ev::Dir(p));
                } else {
                    out.push(Ev::File(p));
                }
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use super::Ev;
    use std::path::{Path, PathBuf};

    pub const MODE: &str = "poll";

    pub struct Imp;

    impl Imp {
        pub fn new() -> Option<Imp> {
            None
        }
        pub fn set_roots(&mut self, _roots: &[PathBuf], _out: &mut Vec<Ev>) {}
        pub fn dir(&mut self, _dir: &Path) -> bool {
            false
        }
        pub fn forget(&mut self, _dir: &Path) {}
        pub fn file(&mut self, _p: &Path) -> bool {
            false
        }
        pub fn forget_file(&mut self, _p: &Path) {}
        pub fn drain(&mut self, _out: &mut Vec<Ev>) {}
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    /// Drain until `want` holds or 10 s pass (FSEvents delivers after its
    /// latency).
    fn wait_for(w: &mut Watch, want: impl Fn(&[Ev]) -> bool) -> Vec<Ev> {
        let mut got = Vec::new();
        for _ in 0..200 {
            w.drain(&mut got);
            if want(&got) {
                return got;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("no such event: {got:?}");
    }

    #[test]
    fn writes_creations_and_removals_are_reported() {
        let base = std::env::temp_dir().join(format!("bedside-watch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("proj");
        crate::sys::mkdirp(&dir).unwrap();
        let log = dir.join("s.jsonl");
        std::fs::write(&log, "{}\n").unwrap();
        let mut w = Watch::new().expect("change notification");
        let mut evs = Vec::new();
        w.set_roots(std::slice::from_ref(&base), &mut evs);
        assert!(w.dir(&base) && w.dir(&dir) && w.file(&log));
        // FSEvents may report what happened just before the stream started
        std::thread::sleep(std::time::Duration::from_millis(300));
        w.drain(&mut evs);

        let mut f = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
        std::io::Write::write_all(&mut f, b"{\"a\":1}\n").unwrap();
        wait_for(&mut w, |e| e.contains(&Ev::File(log.clone())));

        let new = dir.join("t.jsonl");
        std::fs::write(&new, "{}\n").unwrap();
        wait_for(&mut w, |e| e.contains(&Ev::Dir(dir.clone())) && e.contains(&Ev::File(new.clone())));

        let sub = dir.join("sess");
        crate::sys::mkdirp(&sub).unwrap();
        wait_for(&mut w, |e| e.contains(&Ev::Dir(dir.clone())));
        std::fs::remove_file(&new).unwrap();
        wait_for(&mut w, |e| e.contains(&Ev::Dir(dir.clone())));
        w.forget(&sub);
        let _ = std::fs::remove_dir_all(&base);
    }

    /// A directory removed and made again is watched anew when it is
    /// asked for again, before the old one's removal events are read
    /// (inotify may send them late, once the kernel lets go of the old
    /// directory): writes in the new one are reported.
    #[test]
    fn a_directory_made_again_is_watched_again() {
        let base = std::env::temp_dir().join(format!("bedside-watch-again-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("proj");
        crate::sys::mkdirp(&dir).unwrap();
        let mut w = Watch::new().expect("change notification");
        let mut evs = Vec::new();
        w.set_roots(std::slice::from_ref(&base), &mut evs);
        assert!(w.dir(&base) && w.dir(&dir));
        std::thread::sleep(std::time::Duration::from_millis(300));
        w.drain(&mut evs);
        std::fs::remove_dir_all(&dir).unwrap();
        crate::sys::mkdirp(&dir).unwrap();
        // asked again with nothing drained: the old watch is still on record
        assert!(w.dir(&dir));
        let log = dir.join("s.jsonl");
        std::fs::write(&log, "{}\n").unwrap();
        wait_for(&mut w, |e| e.contains(&Ev::File(log.clone())));
        w.forget(&dir);
        let _ = std::fs::remove_dir_all(&base);
    }
}
