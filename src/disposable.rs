//! CellOS "disposable pointer": a read-only window into the sender's pages that
//! can be read exactly once, validated by a monotonic per-slot generation, and
//! whose mapping is released automatically on Drop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::win::View;

pub const DESC_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Descriptor {
    pub seq: u64,
    pub generation: u64,
    pub t_send: i64,
    pub slot: u32,
    pub len: u32,
}
impl Descriptor {
    pub fn to_bytes(self) -> [u8; DESC_BYTES] {
        let mut b = [0u8; DESC_BYTES];
        b[0..8].copy_from_slice(&self.seq.to_le_bytes());
        b[8..16].copy_from_slice(&self.generation.to_le_bytes());
        b[16..24].copy_from_slice(&self.t_send.to_le_bytes());
        b[24..28].copy_from_slice(&self.slot.to_le_bytes());
        b[28..32].copy_from_slice(&self.len.to_le_bytes());
        b
    }
    pub fn from_bytes(b: &[u8]) -> Descriptor {
        Descriptor {
            seq: u64::from_le_bytes(b[0..8].try_into().unwrap()),
            generation: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            t_send: i64::from_le_bytes(b[16..24].try_into().unwrap()),
            slot: u32::from_le_bytes(b[24..28].try_into().unwrap()),
            len: u32::from_le_bytes(b[28..32].try_into().unwrap()),
        }
    }
    pub fn is_stop(self) -> bool {
        self.len == crate::win::STOP_LEN
    }
}

#[derive(Debug, PartialEq)]
pub enum PtrError {
    AlreadyConsumed,
    StaleGeneration,
}

/// Per-slot monotonic generation ledger — the "indirection slot" table.
pub struct GenTable {
    last: Vec<u64>,
}
impl GenTable {
    pub fn new(slots: usize) -> GenTable {
        GenTable { last: vec![0; slots] }
    }
    fn validate(&self, d: &Descriptor) -> bool {
        (d.slot as usize) < self.last.len() && d.generation > self.last[d.slot as usize]
    }
    fn consume(&mut self, d: &Descriptor) {
        self.last[d.slot as usize] = d.generation;
    }
    /// Simulates a cell sleep / rolling-shuffle wipe: outstanding pointers die.
    pub fn invalidate(&mut self, slot: usize) {
        self.last[slot] = u64::MAX;
    }
}

pub struct DisposablePtr {
    view: View,
    desc: Descriptor,
    consumed: AtomicBool,
    table: Arc<Mutex<GenTable>>,
}
impl DisposablePtr {
    pub fn new(view: View, desc: Descriptor, table: Arc<Mutex<GenTable>>) -> Self {
        DisposablePtr { view, desc, consumed: AtomicBool::new(false), table }
    }
    /// Read the payload exactly once. The returned slice borrows `&self`; the
    /// mapping is released when `self` is dropped (View::drop -> UnmapViewOfFile).
    pub fn read_once(&self) -> Result<&[u8], PtrError> {
        if self.consumed.swap(true, Ordering::SeqCst) {
            return Err(PtrError::AlreadyConsumed);
        }
        let mut t = self.table.lock().unwrap();
        if !t.validate(&self.desc) {
            return Err(PtrError::StaleGeneration);
        }
        t.consume(&self.desc);
        Ok(self.view.bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::win::{Section, LIVE_VIEWS};
    use std::sync::atomic::AtomicU64;
    use std::sync::Barrier;

    static NAME_SEQ: AtomicU64 = AtomicU64::new(0);

    fn setup() -> (Section, Arc<Mutex<GenTable>>) {
        let n = NAME_SEQ.fetch_add(1, Ordering::Relaxed);
        let name = format!("Local\\zcib-test-{}-{}", std::process::id(), n);
        let sec = Section::create(&name, 64 * 1024).unwrap();
        (sec, Arc::new(Mutex::new(GenTable::new(1))))
    }
    fn mkptr(sec: &Section, table: &Arc<Mutex<GenTable>>, gen: u64) -> DisposablePtr {
        let view = sec.map(0, 64, true).unwrap();
        unsafe { std::ptr::write_bytes(view.ptr, 0xAB, 64) };
        let d = Descriptor { seq: gen, generation: gen, t_send: 0, slot: 0, len: 64 };
        DisposablePtr::new(view, d, table.clone())
    }

    #[test]
    fn disposable_pointer_single_use() {
        let (s, t) = setup();
        let p = mkptr(&s, &t, 1);
        assert_eq!(p.read_once().unwrap().len(), 64);
    }
    #[test]
    fn disposable_pointer_reuse_fails() {
        let (s, t) = setup();
        let p = mkptr(&s, &t, 1);
        let _ = p.read_once().unwrap();
        assert_eq!(p.read_once(), Err(PtrError::AlreadyConsumed));
    }
    #[test]
    fn expired_generation_fails() {
        let (s, t) = setup();
        let p1 = mkptr(&s, &t, 1);
        let _ = p1.read_once().unwrap();
        drop(p1);
        let p2 = mkptr(&s, &t, 1); // forged replay, stale generation
        assert_eq!(p2.read_once(), Err(PtrError::StaleGeneration));
    }
    #[test]
    fn sleeping_cell_pointer_invalid() {
        let (s, t) = setup();
        t.lock().unwrap().invalidate(0);
        let p = mkptr(&s, &t, 5);
        assert_eq!(p.read_once(), Err(PtrError::StaleGeneration));
    }
    #[test]
    fn mapping_removed_after_read() {
        let base = LIVE_VIEWS.load(Ordering::Relaxed);
        let (s, t) = setup();
        {
            let p = mkptr(&s, &t, 1);
            let _ = p.read_once().unwrap();
            assert_eq!(LIVE_VIEWS.load(Ordering::Relaxed), base + 1);
        }
        assert_eq!(LIVE_VIEWS.load(Ordering::Relaxed), base);
    }
    #[test]
    fn concurrent_access_safety() {
        let (s, t) = setup();
        let p = Arc::new(mkptr(&s, &t, 1));
        let b = Arc::new(Barrier::new(8));
        let mut hs = Vec::new();
        for _ in 0..8 {
            let p = p.clone();
            let b = b.clone();
            hs.push(std::thread::spawn(move || {
                b.wait();
                p.read_once().is_ok()
            }));
        }
        let wins: usize = hs.into_iter().map(|h| h.join().unwrap() as usize).sum();
        assert_eq!(wins, 1, "exactly one thread may read a disposable pointer");
    }
}