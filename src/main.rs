//! CellOS zero-copy IPC benchmark — Windows only.

#[cfg(not(windows))]
compile_error!("This project is Windows-only. Build on Windows or with --target x86_64-pc-windows-msvc.");

mod win;
mod pattern;
mod disposable;
mod mech;
mod runner;
mod report;

use mech::Mech;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    // Internal receiver-process mode (spawned by the parent).
    if args.first().map(|s| s == "--child").unwrap_or(false) {
        std::process::exit(runner::child_main(&args[1..]));
    }

    // Circuit breaker: a spawned child must always carry --child. If this env
    // marker is present but the flag is missing, the command line was malformed
    // — abort instead of recursively spawning more processes.
    if std::env::var_os("ZCIB_SPAWNED").is_some() {
        eprintln!("spawned child missing --child flag (malformed command line) — aborting");
        std::process::exit(4);
    }

    let mut profile = "quick".to_string();
    let mut out = "results".to_string();
    let mut pin = true;
    let mut mechs: Vec<Mech> = Mech::all().to_vec();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--profile" => { profile = args[i + 1].clone(); i += 2; }
            "--out" => { out = args[i + 1].clone(); i += 2; }
            "--no-pin" => { pin = false; i += 1; }
            "--mechs" => { mechs = args[i + 1].split(',').filter_map(Mech::parse).collect(); i += 2; }
            other => { eprintln!("unknown arg: {other}"); i += 1; }
        }
    }

    // Watchdog: never let a protocol bug hang CI for 45 minutes.
    let budget = if profile == "full" { 2400 } else { 600 };
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(budget));
        eprintln!("watchdog timeout ({budget}s) — aborting");
        std::process::exit(2);
    });

    std::fs::create_dir_all(&out).unwrap();
    println!(
        "CellOS zero-copy IPC bench | profile={profile} | cpus={} | QPC={} MHz | pin={pin}",
        win::cpu_count(),
        win::qpc_freq() / 1_000_000
    );

    let scenarios = runner::scenarios(&profile);
    let mut results = Vec::new();
    let mut idx = 0usize;
    for sc in &scenarios {
        for &m in &mechs {
            idx += 1;
            let r = runner::run_scenario(m, sc, &out, pin, idx);
            println!(
                "  [{idx:>3}] {:<22} {:<14} {:>10.0} ops/s {:>9.1} MB/s  p99 {:>8.1} us  ok={}",
                sc.name, m.name(), r.ops_sec, r.mb_sec, r.lat_p99_us, r.ok
            );
            results.push(r);
        }
    }

    report::write_all(&out, &results, &profile);
    println!("\nReport: {out}/report.md  (also results.json / results.csv)");

    let failures = results.iter().filter(|r| !r.ok).count();
    if failures > 0 {
        eprintln!("{failures} run(s) FAILED correctness (checksum / process exit). See report.");
        std::process::exit(1);
    }
}