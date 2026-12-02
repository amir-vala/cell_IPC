//! Scenario orchestration: parent = sender process, child = receiver process.
//! One-way latency uses QPC timestamps embedded in each message (QPC is
//! system-wide, so ticks are comparable across processes on the same machine).

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::disposable::Descriptor;
use crate::mech::*;
use crate::pattern;
use crate::win;

pub const MIXED_MAX: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct Scenario {
    pub name: String,
    pub size: usize,
    pub count: u64,
    pub secs: f64,
    pub pairs: usize,
    pub time_mode: bool,
    pub mixed: bool,
    pub latency: bool,
}

fn human(n: usize) -> String {
    if n >= 1 << 20 { format!("{}MiB", n >> 20) }
    else if n >= 1 << 10 { format!("{}KiB", n >> 10) }
    else { format!("{n}B") }
}

pub fn scenarios(profile: &str) -> Vec<Scenario> {
    let full = profile == "full";
    let mut v = Vec::new();
    let sweep: &[(usize, u64)] = if full {
        &[(64, 100_000), (256, 100_000), (1024, 100_000), (4096, 50_000),
          (65536, 10_000), (1 << 20, 1000), (10 << 20, 200), (100 << 20, 100)]
    } else {
        &[(64, 20_000), (1024, 20_000), (65536, 4000), (1 << 20, 400), (16 << 20, 60)]
    };
    for &(size, count) in sweep {
        v.push(Scenario {
            name: format!("sweep_{}_tp", human(size)),
            size, count, secs: 0.0, pairs: 1, time_mode: false, mixed: false, latency: false,
        });
        v.push(Scenario {
            name: format!("sweep_{}_lat", human(size)),
            size, count: (count / 8).max(50), secs: 0.0, pairs: 1,
            time_mode: false, mixed: false, latency: true,
        });
    }
    let conc_pairs: &[usize] = if full { &[2, 4, 8, 16] } else { &[4] };
    let conc_secs = if full { 10.0 } else { 3.0 };
    for &p in conc_pairs {
        v.push(Scenario {
            name: format!("concurrent_{p}p"),
            size: 4096, count: 0, secs: conc_secs, pairs: p,
            time_mode: true, mixed: false, latency: false,
        });
    }
    v.push(Scenario {
        name: "mixed_workload".into(),
        size: MIXED_MAX, count: 0, secs: if full { 30.0 } else { 5.0 }, pairs: 1,
        time_mode: true, mixed: true, latency: false,
    });
    v
}

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct PairStats {
    pub ops: u64,
    pub bytes: u64,
    pub errors: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
    pub mean_ns: f64,
}
#[derive(Serialize, Deserialize, Default)]
pub struct ChildStats {
    pub pairs: Vec<PairStats>,
    pub verify_fail: bool,
}

#[derive(Serialize)]
pub struct RunResult {
    pub mech: String,
    pub scenario: String,
    pub size: usize,
    pub pairs: usize,
    pub window: usize,
    pub ops: u64,
    pub bytes: u64,
    pub wall_ms: f64,
    pub ops_sec: f64,
    pub mb_sec: f64,
    pub lat_p50_us: f64,
    pub lat_p95_us: f64,
    pub lat_p99_us: f64,
    pub lat_max_us: f64,
    pub lat_mean_us: f64,
    pub copies_per_msg: u32,
    pub bytes_copied_model: u64,
    pub cpu_core_secs: f64,
    pub errors: u64,
    pub ok: bool,
}

fn mixed_len(rng: &mut u64) -> usize {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    let r = (*rng % 100) as usize;
    if r < 80 { 256 } else if r < 95 { 65536 } else { MIXED_MAX }
}

fn sender_loop(s: &mut dyn SenderSide, sc: &Scenario, pattern: &[u8], window: usize) -> (u64, u64) {
    let mut seq = 0u64;
    let mut inflight = 0u64;
    let mut next_ack = 1u64;
    let mut ops = 0u64;
    let mut bytes = 0u64;
    let mut rng = 0xC0FFEEu64;
    let start = Instant::now();
    let dur = Duration::from_secs_f64(sc.secs);
    loop {
        if !sc.time_mode && seq >= sc.count { break; }
        if sc.time_mode && (seq & 63 == 0) && start.elapsed() >= dur { break; }
        while inflight >= window as u64 {
            s.wait_ack(next_ack);
            next_ack += 1;
            inflight -= 1;
        }
        seq += 1;
        let len = if sc.mixed { mixed_len(&mut rng) } else { sc.size };
        let d = Descriptor {
            seq, generation: seq, t_send: win::qpc(),
            slot: ((seq - 1) % window as u64) as u32, len: len as u32,
        };
        s.send(&d, &pattern[..len]);
        inflight += 1;
        ops += 1;
        bytes += len as u64;
    }
    while inflight > 0 {
        s.wait_ack(next_ack);
        next_ack += 1;
        inflight -= 1;
    }
    let stop = Descriptor {
        seq: seq + 1, generation: seq + 1, t_send: 0,
        slot: (seq % window as u64) as u32, len: win::STOP_LEN,
    };
    s.stop(&stop);
    // Handshake: wait for the receiver to acknowledge STOP before we return and
    // drop the pipe. Otherwise the receiver can hit ERROR_PIPE_NOT_CONNECTED (233).
    s.wait_ack(stop.seq);
    (ops, bytes)
}

fn receiver_loop(r: &mut dyn ReceiverSide, pattern: &[u8]) -> PairStats {
    let mut expected: HashMap<usize, u64> = HashMap::new();
    let mut st = PairStats::default();
    let mut lats: Vec<u64> = Vec::new();
    loop {
        let d = r.recv();
        if d.is_stop() {
            // Acknowledge STOP so the sender knows we're done before it closes.
            r.ack(d.seq);
            break;
        }
        let len = d.len as usize;
        let sum = {
            let b = r.bytes();
            assert_eq!(b.len(), len, "payload length mismatch");
            pattern::checksum(b)
        };
        let exp = *expected.entry(len).or_insert_with(|| pattern::checksum(&pattern[..len]));
        if sum != exp { st.errors += 1; }
        let t_done = win::qpc();
        lats.push(win::ticks_to_ns(t_done - d.t_send).max(0.0) as u64);
        r.ack(d.seq);
        st.ops += 1;
        st.bytes += len as u64;
    }
    lats.sort_unstable();
    if !lats.is_empty() {
        let p = |q: f64| lats[((lats.len() as f64 - 1.0) * q) as usize];
        st.p50_ns = p(0.50);
        st.p95_ns = p(0.95);
        st.p99_ns = p(0.99);
        st.max_ns = *lats.last().unwrap();
        st.mean_ns = lats.iter().sum::<u64>() as f64 / lats.len() as f64;
    }
    st
}

// Named pipes live in their own namespace (\\.\pipe\), NOT the Local\ object
// namespace used by sections/events/mutexes.
fn pipe_name(token: &str, pair: usize) -> String { format!("\\\\.\\pipe\\zcib-{token}-p{pair}-ctl") }
fn sec_name(token: &str, pair: usize) -> String { format!("Local\\zcib-{token}-p{pair}-sec") }

fn build_receiver(m: Mech, token: &str, pair: usize, size: usize, window: usize) -> io::Result<Box<dyn ReceiverSide>> {
    let pn = pipe_name(token, pair);
    let sn = sec_name(token, pair);
    Ok(match m {
        Mech::Pipe => Box::new(PipeReceiver::new(&pn)?),
        Mech::Shm => Box::new(ShmReceiver::new(&sn, size, window)?),
        Mech::Zc | Mech::ZcStaged => Box::new(ZcReceiver::new(&pn, &sn, size, window)?),
        Mech::Chan => unreachable!("channel runs in-process"),
    })
}

fn build_sender(m: Mech, token: &str, pair: usize, size: usize, window: usize, pattern: &[u8]) -> io::Result<Box<dyn SenderSide>> {
    let pn = pipe_name(token, pair);
    let sn = sec_name(token, pair);
    Ok(match m {
        Mech::Pipe => Box::new(PipeSender::new(&pn)?),
        Mech::Shm => Box::new(ShmSender::new(&sn, size, window)?),
        Mech::Zc => Box::new(ZcSender::new(&pn, &sn, size, window, false, pattern)?),
        Mech::ZcStaged => Box::new(ZcSender::new(&pn, &sn, size, window, true, pattern)?),
        Mech::Chan => unreachable!("channel runs in-process"),
    })
}

/// Receiver-process entry point.
/// args: token mech max_size window pairs json_path pin
pub fn child_main(args: &[String]) -> i32 {
    let token = &args[0];
    let mech = Mech::parse(&args[1]).expect("bad mech");
    let size: usize = args[2].parse().unwrap();
    let window: usize = args[3].parse().unwrap();
    let pairs: usize = args[4].parse().unwrap();
    let json_path = &args[5];
    let pin = args[6] == "1";
    if pin && pairs == 1 && win::cpu_count() >= 2 { win::pin_core(1); }

    let pattern = Arc::new(pattern::gen(size));
    let mut handles = Vec::new();
    for pair in 0..pairs {
        let pat = pattern.clone();
        let tok = token.clone();
        handles.push(std::thread::spawn(move || {
            let mut r = match build_receiver(mech, &tok, pair, size, window) {
                Ok(r) => r,
                Err(e) => { eprintln!("receiver setup failed: {e}"); std::process::exit(5); }
            };
            receiver_loop(r.as_mut(), &pat)
        }));
    }
    let stats: Vec<PairStats> = handles.into_iter().map(|h| h.join().expect("receiver thread")).collect();
    let verify_fail = stats.iter().any(|s| s.errors > 0);
    let cs = ChildStats { pairs: stats, verify_fail };
    std::fs::write(json_path, serde_json::to_vec(&cs).unwrap()).unwrap();
    if verify_fail { 3 } else { 0 }
}

fn agg_percentiles(ps: &[PairStats]) -> (u64, u64, u64, u64, f64) {
    if ps.is_empty() { return (0, 0, 0, 0, 0.0); }
    if ps.len() == 1 {
        let p = &ps[0];
        return (p.p50_ns, p.p95_ns, p.p99_ns, p.max_ns, p.mean_ns);
    }
    // multi-pair: ops-weighted blend of per-pair percentiles (approximation,
    // documented in README); max is the true worst case.
    let tot: u64 = ps.iter().map(|p| p.ops).sum::<u64>().max(1);
    let w = |f: fn(&PairStats) -> u64| {
        ps.iter().map(|p| f(p) as f64 * p.ops as f64).sum::<f64>() / tot as f64
    };
    let max = ps.iter().map(|p| p.max_ns).max().unwrap();
    let mean = ps.iter().map(|p| p.mean_ns * p.ops as f64).sum::<f64>() / tot as f64;
    (w(|p| p.p50_ns) as u64, w(|p| p.p95_ns) as u64, w(|p| p.p99_ns) as u64, max, mean)
}

pub fn run_scenario(mech: Mech, sc: &Scenario, out_dir: &str, pin: bool, idx: usize) -> RunResult {
    let window = if sc.latency { 1 } else { window_for(sc.size) };
    let token = format!("{}-{}", std::process::id(), idx);
    let pattern = Arc::new(pattern::gen(sc.size));
    let cpu0 = win::self_cpu_ns();
    let mut ops = 0u64;
    let mut bytes = 0u64;
    let mut child_stats = ChildStats::default();
    let mut child_exit = 0u32;
    let mut cpu_child = 0u64;
    let t0;

    if mech.is_channel() {
        let barrier = Arc::new(Barrier::new(sc.pairs + 1));
        let mut send_hs = Vec::new();
        let mut recv_hs = Vec::new();
        for _ in 0..sc.pairs {
            let (mut s, mut r) = chan_pair(window);
            let pat = pattern.clone();
            recv_hs.push(std::thread::spawn(move || receiver_loop(&mut r, &pat)));
            let b = barrier.clone();
            let sc2 = sc.clone();
            let pat2 = pattern.clone();
            send_hs.push(std::thread::spawn(move || {
                b.wait();
                sender_loop(&mut s, &sc2, &pat2, window)
            }));
        }
        barrier.wait();
        t0 = Instant::now();
        for h in send_hs { let (o, b) = h.join().unwrap(); ops += o; bytes += b; }
        for h in recv_hs { child_stats.pairs.push(h.join().unwrap()); }
        child_stats.verify_fail = child_stats.pairs.iter().any(|p| p.errors > 0);
    } else {
        let tmp_dir = format!("{out_dir}/tmp");
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let json_path = format!("{tmp_dir}/child-{token}.json");
        let args = vec![
            "--child".to_string(), token.clone(), mech.name().to_string(),
            sc.size.to_string(), window.to_string(), sc.pairs.to_string(),
            json_path.clone(), if pin { "1".to_string() } else { "0".to_string() },
        ];
        // Mark children so a malformed command line can never fork-bomb.
        std::env::set_var("ZCIB_SPAWNED", "1");
        let child = win::spawn_child(&args).expect("spawn receiver process");
        let barrier = Arc::new(Barrier::new(sc.pairs + 1));
        let mut send_hs = Vec::new();
        for pair in 0..sc.pairs {
            let tok = token.clone();
            let sc2 = sc.clone();
            let pat = pattern.clone();
            let b = barrier.clone();
            send_hs.push(std::thread::spawn(move || {
                if pin && sc2.pairs == 1 && win::cpu_count() >= 2 { win::pin_core(0); }
                let mut s = match build_sender(mech, &tok, pair, sc2.size, window, &pat) {
                    Ok(s) => s,
                    Err(e) => { eprintln!("sender setup failed: {e}"); std::process::exit(5); }
                };
                b.wait();
                sender_loop(s.as_mut(), &sc2, &pat, window)
            }));
        }
        barrier.wait();
        t0 = Instant::now();
        for h in send_hs { let (o, b) = h.join().unwrap(); ops += o; bytes += b; }
        child_exit = win::wait_child(&child);
        cpu_child = win::child_cpu_ns(&child);
        win::close_child_handle(&child);
        if let Ok(data) = std::fs::read(&json_path) {
            child_stats = serde_json::from_slice(&data).unwrap_or_default();
            let _ = std::fs::remove_file(&json_path);
        }
    }

    let wall = t0.elapsed();
    let secs = wall.as_secs_f64().max(1e-9);
    let (p50, p95, p99, max, mean) = agg_percentiles(&child_stats.pairs);
    let errors: u64 = child_stats.pairs.iter().map(|p| p.errors).sum();
    let cpu_parent = win::self_cpu_ns().saturating_sub(cpu0);
    let ok = child_exit == 0 && !child_stats.verify_fail && errors == 0 && ops > 0;

    RunResult {
        mech: mech.name().to_string(),
        scenario: sc.name.clone(),
        size: sc.size,
        pairs: sc.pairs,
        window,
        ops,
        bytes,
        wall_ms: secs * 1000.0,
        ops_sec: ops as f64 / secs,
        mb_sec: bytes as f64 / (1024.0 * 1024.0) / secs,
        lat_p50_us: p50 as f64 / 1000.0,
        lat_p95_us: p95 as f64 / 1000.0,
        lat_p99_us: p99 as f64 / 1000.0,
        lat_max_us: max as f64 / 1000.0,
        lat_mean_us: mean / 1000.0,
        copies_per_msg: mech.copies(),
        bytes_copied_model: bytes * mech.copies() as u64,
        cpu_core_secs: (cpu_parent + cpu_child) as f64 / 1e9,
        errors,
        ok,
    }
}