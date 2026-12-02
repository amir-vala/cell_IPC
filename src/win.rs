//! Thin wrappers over the Win32 APIs used by the benchmark.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, FILETIME, HANDLE, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, ReadFile, WriteFile, OPEN_EXISTING,
};
use windows_sys::Win32::System::Memory::{
    CreateFileMappingW, MapViewOfFile, OpenFileMappingW, UnmapViewOfFile, FILE_MAP_ALL_ACCESS,
    FILE_MAP_READ, MEMORY_MAPPED_VIEW_ADDRESS, PAGE_READWRITE,
};
use windows_sys::Win32::System::Performance::{QueryPerformanceCounter, QueryPerformanceFrequency};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
};
use windows_sys::Win32::System::SystemInformation::{GetSystemInfo, SYSTEM_INFO};
use windows_sys::Win32::System::Threading::{
    CreateProcessW, GetCurrentProcess, GetCurrentThread, GetExitCodeProcess, GetProcessTimes,
    SetThreadAffinityMask, WaitForSingleObject, PROCESS_INFORMATION, STARTUPINFOW,
};

// Stable Win32 ABI values, defined locally to avoid module-placement drift
// between windows-sys versions.
const GENERIC_READ: u32 = 0x8000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;

pub const ERROR_FILE_NOT_FOUND: u32 = 2;
pub const ERROR_PIPE_BUSY: u32 = 231;
pub const ERROR_PIPE_CONNECTED: u32 = 535;
pub const STOP_LEN: u32 = u32::MAX;
/// Windows section-view offsets must be multiples of the allocation granularity.
pub const ALLOC_GRAN: usize = 64 * 1024;

pub fn w(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

pub fn last_err(ctx: &str) -> io::Error {
    let code = unsafe { GetLastError() };
    io::Error::new(io::ErrorKind::Other, format!("{ctx}: win32 error {code}"))
}

// ---- high resolution clock (system-wide QPC, comparable across processes) ----
static FREQ: OnceLock<i64> = OnceLock::new();

pub fn qpc() -> i64 {
    let mut t = 0i64;
    let ok = unsafe { QueryPerformanceCounter(&mut t) };
    debug_assert_ne!(ok, 0);
    t
}
pub fn qpc_freq() -> i64 {
    *FREQ.get_or_init(|| {
        let mut f = 0i64;
        unsafe { QueryPerformanceFrequency(&mut f) };
        f
    })
}
pub fn ticks_to_ns(t: i64) -> f64 {
    t as f64 * 1e9 / qpc_freq() as f64
}

// ---- named pipe (the classic kernel copy path) ----
pub struct Pipe(pub HANDLE);
impl Pipe {
    pub fn create_server(name: &str) -> io::Result<Pipe> {
        let h = unsafe {
            CreateNamedPipeW(
                w(name).as_ptr(),
                PIPE_ACCESS_DUPLEX,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                64 * 1024,
                64 * 1024,
                0,
                std::ptr::null(),
            )
        };
        if h == INVALID_HANDLE_VALUE {
            return Err(last_err("CreateNamedPipeW"));
        }
        let ok = unsafe { ConnectNamedPipe(h, std::ptr::null_mut()) };
        if ok == 0 && unsafe { GetLastError() } != ERROR_PIPE_CONNECTED {
            unsafe { CloseHandle(h) };
            return Err(last_err("ConnectNamedPipe"));
        }
        Ok(Pipe(h))
    }
    pub fn connect_client(name: &str) -> io::Result<Pipe> {
        let wn = w(name);
        for _ in 0..30_000 {
            let h = unsafe {
                CreateFileW(
                    wn.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    std::ptr::null(),
                    OPEN_EXISTING,
                    0,
                    std::ptr::null_mut(),
                )
            };
            if h != INVALID_HANDLE_VALUE {
                return Ok(Pipe(h));
            }
            let e = unsafe { GetLastError() };
            if e != ERROR_FILE_NOT_FOUND && e != ERROR_PIPE_BUSY {
                return Err(last_err("CreateFileW(pipe)"));
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Err(io::Error::new(io::ErrorKind::TimedOut, "pipe connect timeout"))
    }
    pub fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = buf.len().min(u32::MAX as usize) as u32;
            let mut written = 0u32;
            let ok = unsafe {
                WriteFile(self.0, buf.as_ptr() as *const _, n, &mut written, std::ptr::null_mut())
            };
            if ok == 0 || written == 0 {
                return Err(last_err("WriteFile"));
            }
            buf = &buf[written as usize..];
        }
        Ok(())
    }
    pub fn read_exact(&self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = buf.len().min(u32::MAX as usize) as u32;
            let mut got = 0u32;
            let ok = unsafe {
                ReadFile(self.0, buf.as_mut_ptr() as *mut _, n, &mut got, std::ptr::null_mut())
            };
            if ok == 0 || got == 0 {
                return Err(last_err("ReadFile"));
            }
            buf = &mut buf[got as usize..];
        }
        Ok(())
    }
}
impl Drop for Pipe {
    fn drop(&mut self) {
        // Do NOT call DisconnectNamedPipe here: it discards buffered data and can
        // race the receiver's STOP read (win32 error 233). Closing the handle lets
        // the client drain any buffered bytes; the STOP handshake guarantees the
        // receiver is already done before we get here.
        unsafe { CloseHandle(self.0) };
    }
}

// ---- section object (shared physical pages) ----
/// Global live-view counter, used by unit tests to prove mappings are released.
pub static LIVE_VIEWS: AtomicUsize = AtomicUsize::new(0);

pub struct Section(pub HANDLE);
impl Section {
    pub fn create(name: &str, size: usize) -> io::Result<Section> {
        let h = unsafe {
            CreateFileMappingW(
                INVALID_HANDLE_VALUE,
                std::ptr::null(),
                PAGE_READWRITE,
                (size >> 32) as u32,
                (size & 0xFFFF_FFFF) as u32,
                w(name).as_ptr(),
            )
        };
        if h.is_null() {
            return Err(last_err("CreateFileMappingW"));
        }
        Ok(Section(h))
    }
    pub fn open(name: &str) -> io::Result<Section> {
        let wn = w(name);
        for _ in 0..30_000 {
            let h = unsafe { OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, wn.as_ptr()) };
            if !h.is_null() {
                return Ok(Section(h));
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Err(io::Error::new(io::ErrorKind::TimedOut, "section open timeout"))
    }
    /// `offset` MUST be a multiple of ALLOC_GRAN.
    pub fn map(&self, offset: u64, len: usize, write: bool) -> io::Result<View> {
        let access = if write { FILE_MAP_ALL_ACCESS } else { FILE_MAP_READ };
        let p = unsafe {
            MapViewOfFile(
                self.0,
                access,
                (offset >> 32) as u32,
                (offset & 0xFFFF_FFFF) as u32,
                len,
            )
        };
        if p.Value.is_null() {
            return Err(last_err("MapViewOfFile"));
        }
        LIVE_VIEWS.fetch_add(1, Ordering::Relaxed);
        Ok(View { ptr: p.Value as *mut u8, len })
    }
}
impl Drop for Section {
    fn drop(&mut self) {
        unsafe { CloseHandle(self.0) };
    }
}

pub struct View {
    pub ptr: *mut u8,
    pub len: usize,
}
impl View {
    pub fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}
impl Drop for View {
    fn drop(&mut self) {
        unsafe { UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS { Value: self.ptr as *mut _ }) };
        LIVE_VIEWS.fetch_sub(1, Ordering::Relaxed);
    }
}
// The mapped bytes are immutable through &self and the pointer is stable for the
// view's lifetime, so sharing a View across threads is sound.
unsafe impl Send for View {}
unsafe impl Sync for View {}

// ---- child process ----
pub struct Child {
    pub pi: PROCESS_INFORMATION,
}
pub fn spawn_child(args: &[String]) -> io::Result<Child> {
    let exe = std::env::current_exe()?;
    // Build the FULL command line first, then encode once. Never concatenate
    // after w(): its trailing NUL would truncate the command line.
    let mut line = format!("\"{}\"", exe.display());
    for a in args {
        line.push(' ');
        if a.contains(' ') {
            line.push('"');
            line.push_str(a);
            line.push('"');
        } else {
            line.push_str(a);
        }
    }
    let mut cmd: Vec<u16> = line.encode_utf16().chain(std::iter::once(0)).collect();
    let mut si: STARTUPINFOW = unsafe { std::mem::zeroed() };
    si.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
    let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        CreateProcessW(
            std::ptr::null(),
            cmd.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            0,
            std::ptr::null(),
            std::ptr::null(),
            &si,
            &mut pi,
        )
    };
    if ok == 0 {
        return Err(last_err("CreateProcessW"));
    }
    Ok(Child { pi })
}
pub fn wait_child(c: &Child) -> u32 {
    unsafe {
        WaitForSingleObject(c.pi.hProcess, 0xFFFF_FFFF);
        let mut code = 0u32;
        GetExitCodeProcess(c.pi.hProcess, &mut code);
        CloseHandle(c.pi.hThread);
        code
    }
}
fn ft_ns(f: FILETIME) -> u64 {
    (((f.dwHighDateTime as u64) << 32) | f.dwLowDateTime as u64) * 100
}
pub fn process_cpu_ns(h: HANDLE) -> u64 {
    unsafe {
        let mut a: FILETIME = std::mem::zeroed();
        let mut b: FILETIME = std::mem::zeroed();
        let mut k: FILETIME = std::mem::zeroed();
        let mut u: FILETIME = std::mem::zeroed();
        GetProcessTimes(h, &mut a, &mut b, &mut k, &mut u);
        ft_ns(k) + ft_ns(u)
    }
}
pub fn child_cpu_ns(c: &Child) -> u64 {
    process_cpu_ns(c.pi.hProcess)
}
pub fn self_cpu_ns() -> u64 {
    process_cpu_ns(unsafe { GetCurrentProcess() })
}
pub fn close_child_handle(c: &Child) {
    unsafe { CloseHandle(c.pi.hProcess) };
}

pub fn pin_core(core: usize) {
    unsafe { SetThreadAffinityMask(GetCurrentThread(), 1usize << core) };
}
pub fn cpu_count() -> u32 {
    let mut si: SYSTEM_INFO = unsafe { std::mem::zeroed() };
    unsafe { GetSystemInfo(&mut si) };
    si.dwNumberOfProcessors
}