//! Deterministic payload + a fast checksum the receiver must compute on EVERY
//! mechanism. This is the core fairness rule: zero-copy may not "win" by
//! skipping the read — the receiver always touches every byte exactly once.

pub fn gen(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    let mut s: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        s
    };
    for chunk in v.chunks_exact_mut(8) {
        chunk.copy_from_slice(&next().to_le_bytes());
    }
    let rem = n % 8;
    if rem > 0 {
        let b = next().to_le_bytes();
        v[n - rem..].copy_from_slice(&b[..rem]);
    }
    v
}

pub fn checksum(b: &[u8]) -> u64 {
    let mut s = 0u64;
    let mut it = b.chunks_exact(8);
    for ch in &mut it {
        s = s.wrapping_add(u64::from_le_bytes(ch.try_into().unwrap()));
    }
    for &x in it.remainder() {
        s = s.wrapping_add(x as u64);
    }
    std::hint::black_box(s)
}