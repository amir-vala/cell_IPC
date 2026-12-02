//! The five transfer mechanisms behind one sender/receiver interface.
//!
//! | mechanism      | data path                                   | payload copies |
//! |----------------|---------------------------------------------|----------------|
//! | named_pipe     | WriteFile -> kernel buffer -> ReadFile      | 2 (kernel)     |
//! | shm_copy       | memcpy into shared ring, memcpy out         | 2 (user mode)  |
//! | zero_copy      | section + map-on-read + unmap (CellOS)      | 0              |
//! | zc_staged      | zero_copy + sender memcpy into the section  | 1 (user mode)  |
//! | thread_channel | crossbeam bounded channel (threads, not IPC)| 1 (clone)      |

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::disposable::{Descriptor, DisposablePtr, GenTable, DESC_BYTES};
use crate::win::{Pipe, Section, View, ALLOC_GRAN, STOP_LEN};

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Mech {
    Pipe,
    Shm,
    Zc,
    ZcStaged,
    Chan,
}
impl Mech {
    pub fn name(self) -> &'static str {
        match self {
            Mech::Pipe => "named_pipe",
            Mech::Shm => "shm_copy",
            Mech::Zc => "zero_copy",
            Mech::ZcStaged => "zc_staged",
            Mech::Chan => "thread_channel",
        }
    }
    pub fn parse(s: &str) -> Option<Mech> {
        match s {
            "named_pipe" | "pipe" => Some(Mech::Pipe),
            "shm_copy" | "shm" => Some(Mech::Shm),
            "zero_copy" | "zc" => Some(Mech::Zc),
            "zc_staged" => Some(Mech::ZcStaged),
            "thread_channel" | "chan" => Some(Mech::Chan),
            _ => None,
        }
    }
    pub fn all() -> [Mech; 5] {
        [Mech::Pipe, Mech::Shm, Mech::Zc, Mech::ZcStaged, Mech::Chan]
    }
    pub fn copies(self) -> u32 {
        match self {
            Mech::Pipe => 2,
            Mech::Shm => 2,
            Mech::Zc => 0,
            Mech::ZcStaged => 1,
            Mech::Chan => 1,
        }
    }
    pub fn is_channel(self) -> bool {
        self == Mech::Chan
    }
}

pub fn align64k(n: usize) -> usize {
    (n + ALLOC_GRAN - 1) & !(ALLOC_GRAN - 1)
}
pub fn window_for(size: usize) -> usize {
    (64 * 1024 * 1024 / size.max(1)).clamp(1, 32)
}

pub trait SenderSide {
    fn send(&mut self, d: &Descriptor, payload: &[u8]);
    fn wait_ack(&mut self, seq: u64);
    fn stop(&mut self, d: &Descriptor);
}
pub trait ReceiverSide {
    fn recv(&mut self) -> Descriptor;
    fn bytes(&self) -> &[u8];
    fn ack(&mut self, seq: u64);
}

// ---------------- named pipe: the classic Windows kernel path ----------------
pub struct PipeSender { p: Pipe }
impl PipeSender {
    pub fn new(name: &str) -> io::Result<Self> {
        Ok(PipeSender { p: Pipe::create_server(name)? })
    }
}
impl SenderSide for PipeSender {
    fn send(&mut self, d: &Descriptor, payload: &[u8]) {
        self.p.write_all(&d.to_bytes()).unwrap();
        self.p.write_all(&payload[..d.len as usize]).unwrap();
    }
    fn wait_ack(&mut self, seq: u64) {
        let mut b = [0u8; 8];
        self.p.read_exact(&mut b).unwrap();
        assert_eq!(u64::from_le_bytes(b), seq, "pipe ack ordering");
    }
    fn stop(&mut self, d: &Descriptor) {
        self.p.write_all(&d.to_bytes()).unwrap();
    }
}

pub struct PipeReceiver { p: Pipe, buf: Vec<u8>, d: Descriptor }
impl PipeReceiver {
    pub fn new(name: &str) -> io::Result<Self> {
        Ok(PipeReceiver { p: Pipe::connect_client(name)?, buf: Vec::new(), d: Descriptor::default() })
    }
}
impl ReceiverSide for PipeReceiver {
    fn recv(&mut self) -> Descriptor {
        let mut b = [0u8; DESC_BYTES];
        self.p.read_exact(&mut b).unwrap();
        self.d = Descriptor::from_bytes(&b);
        if !self.d.is_stop() {
            self.buf.resize(self.d.len as usize, 0);
            self.p.read_exact(&mut self.buf).unwrap();
        }
        self.d
    }
    fn bytes(&self) -> &[u8] { &self.buf }
    fn ack(&mut self, seq: u64) {
        self.p.write_all(&seq.to_le_bytes()).unwrap();
    }
}

// ---------------- classic shared-memory ring (copy in / copy out) ----------------
const DATA_OFF: usize = ALLOC_GRAN;

struct SlotHdr { base: *mut u8 }
impl SlotHdr {
    fn at(&self, off: usize) -> &AtomicU64 {
        // Safety: page-aligned shared memory, 8-byte aligned offsets; atomic
        // operations on shared sections are valid across processes on x86-64.
        unsafe { &*(self.base.add(off) as *const AtomicU64) }
    }
    fn seq(&self) -> &AtomicU64 { self.at(0) }
    fn ack(&self) -> &AtomicU64 { self.at(8) }
    fn len(&self) -> &AtomicU64 { self.at(16) }
    fn t(&self) -> &AtomicU64 { self.at(24) }
}

pub struct ShmSender { _sec: Section, view: View, stride: usize, window: usize }
impl ShmSender {
    pub fn new(name: &str, size: usize, window: usize) -> io::Result<Self> {
        let stride = align64k(size);
        let total = DATA_OFF + stride * window;
        let sec = Section::create(name, total)?;
        let view = sec.map(0, total, true)?;
        Ok(ShmSender { _sec: sec, view, stride, window })
    }
    fn hdr(&self, slot: u32) -> SlotHdr {
        SlotHdr { base: unsafe { self.view.ptr.add(slot as usize * 64) } }
    }
    fn data(&self, slot: u32) -> *mut u8 {
        unsafe { self.view.ptr.add(DATA_OFF + slot as usize * self.stride) }
    }
}
impl SenderSide for ShmSender {
    fn send(&mut self, d: &Descriptor, payload: &[u8]) {
        let h = self.hdr(d.slot);
        while h.ack().load(Ordering::Acquire) + (self.window as u64) < d.seq {
            std::hint::spin_loop();
        }
        h.len().store(d.len as u64, Ordering::Relaxed);
        h.t().store(d.t_send as u64, Ordering::Relaxed);
        unsafe { std::ptr::copy_nonoverlapping(payload.as_ptr(), self.data(d.slot), d.len as usize) };
        h.seq().store(d.seq, Ordering::Release);
    }
    fn wait_ack(&mut self, seq: u64) {
        let h = self.hdr(((seq - 1) % self.window as u64) as u32);
        while h.ack().load(Ordering::Acquire) < seq {
            std::hint::spin_loop();
        }
    }
    fn stop(&mut self, d: &Descriptor) {
        let h = self.hdr(d.slot);
        h.len().store(STOP_LEN as u64, Ordering::Relaxed);
        h.seq().store(d.seq, Ordering::Release);
    }
}

pub struct ShmReceiver {
    _sec: Section, view: View, stride: usize, window: usize,
    buf: Vec<u8>, next: u64, d: Descriptor,
}
impl ShmReceiver {
    pub fn new(name: &str, size: usize, window: usize) -> io::Result<Self> {
        let stride = align64k(size);
        let total = DATA_OFF + stride * window;
        let sec = Section::open(name)?;
        let view = sec.map(0, total, true)?;
        Ok(ShmReceiver { _sec: sec, view, stride, window, buf: Vec::new(), next: 1, d: Descriptor::default() })
    }
    fn hdr(&self, slot: u32) -> SlotHdr {
        SlotHdr { base: unsafe { self.view.ptr.add(slot as usize * 64) } }
    }
    fn data(&self, slot: u32) -> *mut u8 {
        unsafe { self.view.ptr.add(DATA_OFF + slot as usize * self.stride) }
    }
}
impl ReceiverSide for ShmReceiver {
    fn recv(&mut self) -> Descriptor {
        let slot = ((self.next - 1) % self.window as u64) as u32;
        let h = self.hdr(slot);
        while h.seq().load(Ordering::Acquire) < self.next {
            std::hint::spin_loop();
        }
        let len = h.len().load(Ordering::Relaxed) as u32;
        let t = h.t().load(Ordering::Relaxed) as i64;
        self.d = Descriptor { seq: self.next, generation: self.next, t_send: t, slot, len };
        if len != STOP_LEN {
            self.buf.resize(len as usize, 0);
            unsafe { std::ptr::copy_nonoverlapping(self.data(slot), self.buf.as_mut_ptr(), len as usize) };
        }
        self.next += 1;
        self.d
    }
    fn bytes(&self) -> &[u8] { &self.buf }
    fn ack(&mut self, seq: u64) {
        self.hdr(((seq - 1) % self.window as u64) as u32).ack().store(seq, Ordering::Release);
    }
}

// ---------------- CellOS zero-copy: disposable pointers over a section ----------------
pub struct ZcSender { ctl: Pipe, _sec: Section, view: View, stride: usize, staged: bool }
impl ZcSender {
    pub fn new(
        pipe_name: &str, sec_name: &str, size: usize, window: usize,
        staged: bool, pattern: &[u8],
    ) -> io::Result<Self> {
        let stride = align64k(size);
        let total = stride * window;
        let sec = Section::create(sec_name, total)?;
        let view = sec.map(0, total, true)?;
        // Producer owns transferable memory: payload written DIRECTLY into the
        // section (setup-time, untimed). This is the CellOS cell-arena assumption.
        let n = size.min(pattern.len());
        for s in 0..window {
            unsafe { std::ptr::copy_nonoverlapping(pattern.as_ptr(), view.ptr.add(s * stride), n) };
        }
        let ctl = Pipe::create_server(pipe_name)?;
        Ok(ZcSender { ctl, _sec: sec, view, stride, staged })
    }
}
impl SenderSide for ZcSender {
    fn send(&mut self, d: &Descriptor, payload: &[u8]) {
        if self.staged {
            unsafe {
                std::ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    self.view.ptr.add(d.slot as usize * self.stride),
                    d.len as usize,
                )
            };
        }
        self.ctl.write_all(&d.to_bytes()).unwrap();
    }
    fn wait_ack(&mut self, seq: u64) {
        let mut b = [0u8; 8];
        self.ctl.read_exact(&mut b).unwrap();
        assert_eq!(u64::from_le_bytes(b), seq, "zc ack ordering");
    }
    fn stop(&mut self, d: &Descriptor) {
        self.ctl.write_all(&d.to_bytes()).unwrap();
    }
}

pub struct ZcReceiver {
    ctl: Pipe, sec: Section, stride: usize,
    table: Arc<Mutex<GenTable>>, ptr: Option<DisposablePtr>, d: Descriptor,
}
impl ZcReceiver {
    pub fn new(pipe_name: &str, sec_name: &str, size: usize, window: usize) -> io::Result<Self> {
        let stride = align64k(size);
        let sec = Section::open(sec_name)?;
        let ctl = Pipe::connect_client(pipe_name)?;
        Ok(ZcReceiver {
            ctl, sec, stride,
            table: Arc::new(Mutex::new(GenTable::new(window))),
            ptr: None, d: Descriptor::default(),
        })
    }
}
impl ReceiverSide for ZcReceiver {
    fn recv(&mut self) -> Descriptor {
        let mut b = [0u8; DESC_BYTES];
        self.ctl.read_exact(&mut b).unwrap();
        self.d = Descriptor::from_bytes(&b);
        if !self.d.is_stop() {
            // map a READ-ONLY window into the sender's pages, on demand
            let view = self.sec
                .map(self.d.slot as u64 * self.stride as u64, self.d.len as usize, false)
                .unwrap();
            self.ptr = Some(DisposablePtr::new(view, self.d, self.table.clone()));
        }
        self.d
    }
    fn bytes(&self) -> &[u8] {
        self.ptr.as_ref().unwrap().read_once().expect("disposable pointer read failed")
    }
    fn ack(&mut self, seq: u64) {
        self.ptr = None; // Drop -> UnmapViewOfFile: the mapping dies after the read
        self.ctl.write_all(&seq.to_le_bytes()).unwrap();
    }
}

// ---------------- in-process crossbeam reference (NOT real IPC) ----------------
pub struct ChanSender {
    tx: crossbeam_channel::Sender<(Descriptor, Vec<u8>)>,
    ack_rx: crossbeam_channel::Receiver<u64>,
}
impl SenderSide for ChanSender {
    fn send(&mut self, d: &Descriptor, payload: &[u8]) {
        self.tx.send((*d, payload.to_vec())).unwrap();
    }
    fn wait_ack(&mut self, seq: u64) {
        assert_eq!(self.ack_rx.recv().unwrap(), seq);
    }
    fn stop(&mut self, d: &Descriptor) {
        self.tx.send((*d, Vec::new())).unwrap();
    }
}
pub struct ChanReceiver {
    rx: crossbeam_channel::Receiver<(Descriptor, Vec<u8>)>,
    ack_tx: crossbeam_channel::Sender<u64>,
    last: (Descriptor, Vec<u8>),
}
impl ReceiverSide for ChanReceiver {
    fn recv(&mut self) -> Descriptor {
        self.last = self.rx.recv().unwrap();
        self.last.0
    }
    fn bytes(&self) -> &[u8] { &self.last.1 }
    fn ack(&mut self, seq: u64) {
        self.ack_tx.send(seq).unwrap();
    }
}
pub fn chan_pair(window: usize) -> (ChanSender, ChanReceiver) {
    let (tx, rx) = crossbeam_channel::bounded(window);
    let (ack_tx, ack_rx) = crossbeam_channel::bounded(window);
    (
        ChanSender { tx, ack_rx },
        ChanReceiver { rx, ack_tx, last: (Descriptor::default(), Vec::new()) },
    )
}