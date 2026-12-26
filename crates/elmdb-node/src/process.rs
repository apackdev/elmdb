//! One elmdb binary per process. Claims are kernel-owned and disappear at process exit or `SIGKILL`:
//! - Linux: an abstract Unix socket derived from `AT_RANDOM` + PID (zero filesystem dependencies).
//! - macOS / other Unix: a per-open-file-description `flock(LOCK_EX | LOCK_NB)` lock on a
//!   process-identity-scoped claim file derived from kernel process start time (`proc_pidinfo`),
//!   with zero Mach port collisions and zero binary-loader symbol hacks. The file is in the user's temporary directory,
//!   where macOS deletes what is some days old, but not a file with a second hard link, which the claim file has. A
//!   claim whose file is gone all the same is made again when the next database is opened.
//! - Windows: a per-process named event (`CreateEventW`) scoped by PID + kernel process creation time.

use std::io;
use std::sync::Mutex;

use napi::Result;

use crate::Code;

#[cfg(target_os = "linux")]
type Claim = std::os::unix::net::UnixDatagram;
#[cfg(all(unix, not(target_os = "linux")))]
type Claim = UnixFlockClaim;
#[cfg(windows)]
type Claim = std::os::windows::io::OwnedHandle;
#[cfg(not(any(unix, windows)))]
type Claim = ();

#[cfg(target_os = "linux")]
fn claim_address() -> io::Result<std::os::unix::net::SocketAddr> {
    use std::os::linux::net::SocketAddrExt;

    use sha2::{Digest, Sha256};
    // AT_RANDOM is installed by the ELF loader and shared by every binary in this process. Hash its 16 bytes:
    // publishing them directly would expose random material also used by libc's stack protector. Including the PID
    // distinguishes forked children; fresh exec randomness distinguishes equal PIDs in containers sharing a netns.
    // SAFETY: getauxval has no pointer arguments. A nonzero AT_RANDOM points to 16 loader-owned bytes that remain
    // live for the process lifetime. No environment variable or /proc read supplies this address.
    let random = unsafe { libc::getauxval(libc::AT_RANDOM) } as *const u8;
    if random.is_null() {
        return Err(io::Error::other("the ELF loader did not supply process identity randomness"));
    }
    let mut digest = Sha256::new();
    digest.update(b"elmdb-binding-process-claim-v2");
    // SAFETY: the non-null loader-owned AT_RANDOM region contains exactly 16 readable bytes, as specified above.
    digest.update(unsafe { std::slice::from_raw_parts(random, 16) });
    digest.update(std::process::id().to_ne_bytes());
    let mut name = b"elmdb-binding-".to_vec();
    name.extend_from_slice(&digest.finalize());
    std::os::unix::net::SocketAddr::from_abstract_name(name)
}

#[cfg(target_os = "linux")]
fn acquire_claim() -> io::Result<Claim> {
    Claim::bind_addr(&claim_address()?).map_err(|error| {
        if error.kind() == io::ErrorKind::AddrInUse {
            io::Error::new(io::ErrorKind::WouldBlock, "the process is already claimed")
        } else {
            error
        }
    })
}

#[cfg(all(unix, not(target_os = "linux")))]
#[derive(Debug)]
struct UnixFlockClaim {
    file: std::fs::File,
    path: std::path::PathBuf,
}

/// The claim file's second name, which the sweep of dead processes' files finds by the same prefix
#[cfg(all(unix, not(target_os = "linux")))]
fn second_name(path: &std::path::Path) -> std::path::PathBuf {
    path.with_extension("lock2")
}

/// Whether the claim still keeps another binary out. One whose file was deleted does not: the other would lock a new file.
#[cfg(all(unix, not(target_os = "linux")))]
fn stands(claim: &Claim) -> bool {
    same_file_inode(&claim.file, &claim.path)
}

#[cfg(not(all(unix, not(target_os = "linux"))))]
fn stands(_: &Claim) -> bool {
    true
}

#[cfg(all(unix, not(target_os = "linux")))]
fn same_file_inode(file: &std::fs::File, path: &std::path::Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (file.metadata(), std::fs::metadata(path)) {
        (Ok(fm), Ok(pm)) => fm.dev() == pm.dev() && fm.ino() == pm.ino(),
        _ => false,
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
impl Drop for UnixFlockClaim {
    fn drop(&mut self) {
        // Unlink strictly BEFORE releasing `flock` / closing `fd` (and only if the path still points
        // to our inode) so a concurrent claimer never unlinks a fresh claimer's file.
        for name in [&second_name(&self.path), &self.path] {
            if same_file_inode(&self.file, name) {
                let _ = std::fs::remove_file(name);
            }
        }
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn unix_claim_dir() -> std::path::PathBuf {
    #[cfg(target_os = "macos")]
    {
        // `_CS_DARWIN_USER_TEMP_DIR` returns the kernel/App-Sandbox writable user temp directory
        // independent of mutable JS `process.env.TMPDIR`.
        let mut buf = [0u8; 1024];
        // SAFETY: `confstr` writes at most `buf.len()` bytes including NUL into `buf`.
        let len = unsafe { libc::confstr(libc::_CS_DARWIN_USER_TEMP_DIR, buf.as_mut_ptr().cast(), buf.len()) };
        if len > 1 && len <= buf.len() {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let raw = &buf[..len - 1];
            let p = std::path::PathBuf::from(OsStr::from_bytes(raw));
            if p.is_dir() {
                return p;
            }
        }
    }
    std::env::temp_dir()
}

#[cfg(target_os = "macos")]
fn process_identity_bytes() -> io::Result<Vec<u8>> {
    let pid = std::process::id() as libc::c_int;
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: `info` is a valid `proc_bsdinfo` out-buffer of `size` bytes for the current PID.
    let rc = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, info.as_mut_ptr().cast(), size) };
    if rc == size {
        // SAFETY: `proc_pidinfo` returned `size`, populating all fields of `proc_bsdinfo`.
        let info = unsafe { info.assume_init() };
        let mut out = Vec::with_capacity(20);
        out.extend_from_slice(&pid.to_ne_bytes());
        out.extend_from_slice(&info.pbi_start_tvsec.to_ne_bytes());
        out.extend_from_slice(&info.pbi_start_tvusec.to_ne_bytes());
        return Ok(out);
    }
    Ok(pid.to_ne_bytes().to_vec())
}

#[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
fn process_identity_bytes() -> io::Result<Vec<u8>> {
    Ok(std::process::id().to_ne_bytes().to_vec())
}

#[cfg(all(unix, not(target_os = "linux")))]
fn claim_file_path() -> io::Result<std::path::PathBuf> {
    use sha2::{Digest, Sha256};

    let identity = process_identity_bytes()?;
    let mut digest = Sha256::new();
    digest.update(b"elmdb-binding-process-claim-flock-v2");
    digest.update(&identity);
    let hash = digest.finalize();
    let mut hex = String::with_capacity(16);
    for byte in &hash[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    let dir = unix_claim_dir();
    Ok(dir.join(format!("elmdb-claim-{}-{hex}.lock", std::process::id())))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn sweep_dead_pid_claim_files(dir: &std::path::Path, my_pid: u32) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut checked = 0usize;
    for entry in entries.flatten() {
        if checked >= 64 {
            break;
        }
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let Some(rest) = name.strip_prefix("elmdb-claim-") else {
            continue;
        };
        let Some(pid_str) = rest.split('-').next() else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<libc::pid_t>() else {
            continue;
        };
        if pid <= 0 || pid == my_pid as libc::pid_t {
            continue;
        }
        checked += 1;
        // SAFETY: `pid > 0`; `kill(pid, 0)` only checks process existence and sends no signal.
        let rc = unsafe { libc::kill(pid, 0) };
        if rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn acquire_claim() -> io::Result<Claim> {
    use std::os::fd::AsRawFd;

    let path = claim_file_path()?;
    if let Some(dir) = path.parent() {
        sweep_dead_pid_claim_files(dir, std::process::id());
    }
    // Retry briefly if an expiring claimer unlinked `path` between our `open` and `flock`.
    for _ in 0..8 {
        let file = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(&path)?;
        // SAFETY: `file.as_raw_fd()` is a live open file descriptor owned by `file`.
        // mutant-skip: replace \| with \^ in acquire_claim
        // `LOCK_EX` and `LOCK_NB` are distinct single-bit flock flags; `|` and `^` join them identically.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK) || err.raw_os_error() == Some(libc::EAGAIN) {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "the process is already claimed"));
            }
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if !same_file_inode(&file, &path) {
            drop(file);
            continue;
        }
        // The lock is this claim's, so what has the second name is of an earlier one. A file system without hard links
        // leaves the claim with its one name.
        let second = second_name(&path);
        let _ = std::fs::remove_file(&second);
        let _ = std::fs::hard_link(&path, &second);
        return Ok(UnixFlockClaim { file, path });
    }
    Err(io::Error::other("could not stabilize process claim lock file"))
}

#[cfg(not(any(unix, windows)))]
fn acquire_claim() -> io::Result<Claim> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "process claims require Unix or Windows"))
}

#[cfg(windows)]
fn acquire_event(name: &str) -> io::Result<Claim> {
    use std::os::windows::io::FromRawHandle;
    use windows_sys::Win32::Foundation::{ERROR_ALREADY_EXISTS, GetLastError};
    use windows_sys::Win32::System::Threading::CreateEventW;
    let name: Vec<u16> = name.encode_utf16().chain(Some(0)).collect();
    // SAFETY: name is a terminated wide string alive for the call. Null attributes create a non-inheritable
    // handle; the event is never waited on or signalled, so only its atomic named-object creation matters.
    let raw = unsafe { CreateEventW(std::ptr::null(), 1, 0, name.as_ptr()) };
    // SAFETY: GetLastError has no preconditions and must immediately follow CreateEventW.
    let error = unsafe { GetLastError() };
    if raw.is_null() {
        return Err(io::Error::from_raw_os_error(error as i32));
    }
    // SAFETY: CreateEventW returned an owned valid handle, transferred exactly once to OwnedHandle.
    let handle = unsafe { Claim::from_raw_handle(raw) };
    if error == ERROR_ALREADY_EXISTS {
        return Err(io::Error::new(io::ErrorKind::WouldBlock, "the process is already claimed"));
    }
    Ok(handle)
}

#[cfg(windows)]
fn claim_event_name(pid: u32, ok: i32, high: u32, low: u32) -> String {
    if ok != 0 {
        format!("Local\\elmdb-binding-{pid}-{high:08x}-{low:08x}")
    } else {
        format!("Local\\elmdb-binding-{pid}-0")
    }
}

#[cfg(windows)]
fn acquire_claim() -> io::Result<Claim> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};

    let mut creation = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let mut exit = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let mut kernel = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let mut user = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    // SAFETY: `GetCurrentProcess()` returns a valid pseudo-handle and all 4 FILETIME out-pointers are valid.
    let ok = unsafe { GetProcessTimes(GetCurrentProcess(), &mut creation, &mut exit, &mut kernel, &mut user) };
    acquire_event(&claim_event_name(std::process::id(), ok, creation.dwHighDateTime, creation.dwLowDateTime))
}

/// Keep the accepted Windows image and its static claim mapped after its first worker unloads it. A leaked claim
/// handle alone survives DLL unloading, but a reloaded image would lose the static and reject its own old claim.
#[cfg(windows)]
fn pin_module() -> io::Result<()> {
    use windows_sys::Win32::System::LibraryLoader::{
        GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS, GET_MODULE_HANDLE_EX_FLAG_PIN, GetModuleHandleExW,
    };
    let mut module = std::ptr::null_mut();
    // SAFETY: the from-address flag interprets the second argument as an address, not a wide string. This function's
    // address belongs to the currently executing binding image; module points to valid output storage. PIN retains
    // that image until process termination, so no FreeLibrary call is required or appropriate for this handle.
    let success = unsafe {
        GetModuleHandleExW(
            GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_PIN,
            pin_module as *const () as *const u16,
            &mut module,
        )
    };
    if success == 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

/// Claims the process before this binary opens any database. Each independently loaded binary owns its own claim mutex
/// and independently acquired OS handle, so only one wins even when first opens race across worker threads.
pub fn claim() -> Result<(), Code> {
    claim_process().map_err(|(code, message)| napi::Error::new(Code::from(code), message))
}

/// `claim`, answering a refusal as its error code and message
fn claim_process() -> std::result::Result<(), (&'static str, String)> {
    static CLAIMED: Mutex<Option<Claim>> = Mutex::new(None);
    refusal(claim_once(&CLAIMED, stands, || {
        let claim = acquire_claim()?;
        #[cfg(windows)]
        pin_module()?;
        Ok::<_, io::Error>(claim)
    }))
}

/// A claim's outcome as its error code and message: one held elsewhere is `ALREADY_LOADED`, and any other failure the
/// operating system answers is `IO`
fn refusal(claimed: io::Result<()>) -> std::result::Result<(), (&'static str, String)> {
    match claimed {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            let mine = process_path::get_dylib_path()
                .map_or_else(|| "an unknown file".to_owned(), |p| p.display().to_string());
            let message = format!(
                "Another elmdb binary already claimed this process, so {mine} can't open a database. Load one elmdb package"
            );
            Err((elmdb::ErrorCode::AlreadyLoaded.as_str(), message))
        }
        Err(error) => Err((
            elmdb::ErrorCode::Io.as_str(),
            format!("Cannot claim this process: {error}. Ensure the operating system permits the process claim"),
        )),
    }
}

/// Cache only successful claims, for as long as each stands. An acquisition failure must remain retryable without reloading
/// the binding.
fn claim_once<T>(
    slot: &Mutex<Option<T>>,
    stands: impl FnOnce(&T) -> bool,
    acquire: impl FnOnce() -> io::Result<T>,
) -> io::Result<()> {
    let mut held = slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if !held.as_ref().is_some_and(stands) {
        *held = Some(acquire()?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Held while a test holds a kernel claim and while a test starts a child: a child holds a copy of every open
    /// descriptor until it execs, so a claim dropped while one starts stays bound until it has
    static CHILDREN: Mutex<()> = Mutex::new(());

    #[test]
    fn failed_claims_are_retryable_and_success_is_cached() {
        let slot = Mutex::new(None::<()>);
        assert!(claim_once(&slot, |()| true, || Err(io::Error::other("transient failure"))).is_err());
        claim_once(&slot, |()| true, || Ok(())).unwrap();
        claim_once(&slot, |()| true, || panic!("a successful claim must not be reacquired")).unwrap();
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn a_claim_whose_file_was_deleted_is_made_again() {
        use std::os::unix::fs::MetadataExt;
        let _claiming = CHILDREN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let path = claim_file_path().unwrap();
        let slot = Mutex::new(None);
        claim_once(&slot, stands, acquire_claim).unwrap();
        let inode = || std::fs::metadata(&path).unwrap().ino();
        let first = inode();
        // macOS cleans up no file with a second name.
        assert_eq!(std::fs::metadata(&path).unwrap().nlink(), 2);
        claim_once(&slot, stands, || panic!("the claim stands")).unwrap();

        std::fs::remove_file(&path).unwrap();
        claim_once(&slot, stands, acquire_claim).unwrap();
        assert_ne!(inode(), first);
        assert_eq!(std::fs::metadata(&path).unwrap().nlink(), 2);
        assert_eq!(acquire_claim().unwrap_err().kind(), io::ErrorKind::WouldBlock);

        // Another binary that came first keeps the process.
        std::fs::remove_file(&path).unwrap();
        let other = acquire_claim().unwrap();
        assert_eq!(claim_once(&slot, stands, acquire_claim).unwrap_err().kind(), io::ErrorKind::WouldBlock);
        *slot.lock().unwrap() = None;
        assert!(stands(&other), "a claim deletes no other's file");
        drop(other);
        assert!(!path.exists() && !second_name(&path).exists());
    }

    #[test]
    fn a_claim_refused_for_any_other_reason_is_an_io_error_not_another_binary() {
        assert_eq!(refusal(Ok(())), Ok(()));
        let (code, message) = refusal(Err(io::Error::new(io::ErrorKind::WouldBlock, "taken"))).unwrap_err();
        assert_eq!(code, "ALREADY_LOADED", "{message}");
        let (code, message) = refusal(Err(io::Error::from(io::ErrorKind::PermissionDenied))).unwrap_err();
        assert_eq!(code, "IO", "{message}");
        assert!(message.contains("Cannot claim this process"), "{message}");
    }

    /// The claimer half of the next test, run as a child of this test binary: a claim is the process's once made
    #[test]
    #[ignore = "run only by the next test, as its child process"]
    fn child_claimer() {
        if std::env::var("ELMDB_CHILD_CLAIM").is_err() {
            return;
        }
        let held = acquire_claim().unwrap();
        let (code, message) = claim_process().unwrap_err();
        assert_eq!(code, "ALREADY_LOADED", "{message}");
        drop(held);
        claim_process().unwrap();
        claim_process().unwrap();
        println!("claimed");
    }

    #[test]
    fn a_claim_held_elsewhere_in_the_process_is_refused_as_already_loaded_and_made_once_free() {
        let _starting = CHILDREN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "process::tests::child_claimer", "--nocapture", "--test-threads=1"])
            .env("ELMDB_CHILD_CLAIM", "1")
            .output()
            .unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("claimed"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[cfg(unix)]
    #[test]
    fn independent_kernel_claims_conflict_and_are_reclaimed_on_close() {
        let _claiming = CHILDREN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let first = acquire_claim().unwrap();
        assert_eq!(acquire_claim().unwrap_err().kind(), io::ErrorKind::WouldBlock);
        drop(first);
        acquire_claim().unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_claim_does_not_collide_with_legacy_mach_port_name() {
        unsafe extern "C" {
            static mach_task_self_: u32;
            fn mach_port_allocate_name(task: u32, right: u32, name: u32) -> i32;
            fn mach_port_mod_refs(task: u32, name: u32, right: u32, delta: i32) -> i32;
        }
        const LEGACY_MACH_NAME: u32 = 0x000e_1d03;
        const RECEIVE: u32 = 1;
        let _claiming = CHILDREN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // Occupy the exact Mach port name that used to collide in Electron/Chrome processes.
        // SAFETY: `mach_task_self_` is our live task; we release the right below if allocated.
        let rc = unsafe { mach_port_allocate_name(mach_task_self_, RECEIVE, LEGACY_MACH_NAME) };
        let claim = acquire_claim().expect("per-OFD flock claim must never collide with Mach ports");
        drop(claim);
        if rc == 0 {
            // SAFETY: We allocated `LEGACY_MACH_NAME` above and release it exactly once.
            unsafe {
                mach_port_mod_refs(mach_task_self_, LEGACY_MACH_NAME, RECEIVE, -1);
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_claim_event_name_includes_creation_time_when_available() {
        assert_eq!(claim_event_name(42, 1, 0x01d9_abcd, 0x1234_5678), "Local\\elmdb-binding-42-01d9abcd-12345678");
        assert_eq!(claim_event_name(42, 0, 0x01d9_abcd, 0x1234_5678), "Local\\elmdb-binding-42-0");
    }
}
