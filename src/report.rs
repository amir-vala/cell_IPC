//! Human-readable Markdown report + machine-readable JSON/CSV.

use crate::runner::RunResult;
use crate::win;

pub fn write_all(out: &str, results: &[RunResult], profile: &str) {
    std::fs::write(format!("{out}/results.json"), serde_json::to_vec_pretty(results).unwrap()).unwrap();

    let mut csv = String::from(
        "mech,scenario,size,pairs,window,ops,bytes,wall_ms,ops_sec,mb_sec,p50_us,p95_us,p99_us,max_us,mean_us,copies_per_msg,bytes_copied_model,cpu_core_secs,errors,ok\n",
    );
    for r in results {
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{:.3},{:.1},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2},{},{},{:.3},{},{}\n",
            r.mech, r.scenario, r.size, r.pairs, r.window, r.ops, r.bytes, r.wall_ms,
            r.ops_sec, r.mb_sec, r.lat_p50_us, r.lat_p95_us, r.lat_p99_us, r.lat_max_us,
            r.lat_mean_us, r.copies_per_msg, r.bytes_copied_model, r.cpu_core_secs, r.errors, r.ok
        ));
    }
    std::fs::write(format!("{out}/results.csv"), csv).unwrap();

    let mut md = String::new();
    md.push_str("# Zero-Copy IPC Benchmark — Windows\n\n");
    md.push_str(&format!(
        "profile: `{profile}` · host CPUs: {} · QPC: {} MHz\n\n",
        win::cpu_count(),
        win::qpc_freq() / 1_000_000
    ));
    md.push_str(
        "> **Fairness model.** Every receiver fully reads and checksums the payload on EVERY\n\
         > mechanism — zero-copy may not \"win\" by skipping the read. `named_pipe` kernel copies\n\
         > (2×len) are *modeled*, not directly measurable from user mode; user-mode memcpy counts\n\
         > are real. `zero_copy` assumes the producer writes directly into transferable memory\n\
         > (CellOS cell arena); `zc_staged` adds the honest staging copy for apps that cannot.\n\
         > `thread_channel` is an in-process reference, **not** real IPC. GitHub-hosted runners\n\
         > are virtualized and noisy: compare ratios, not absolute numbers.\n\n",
    );

    let mut order: Vec<&str> = Vec::new();
    for r in results {
        if !order.contains(&r.scenario.as_str()) { order.push(&r.scenario); }
    }
    for sc in order {
        let rows: Vec<&RunResult> = results.iter().filter(|r| r.scenario == sc).collect();
        md.push_str(&format!("## {sc}\n\n"));
        md.push_str("| Mechanism | ops | ops/s | MB/s | p50 µs | p95 µs | p99 µs | copies/msg | CPU core·s | ok |\n");
        md.push_str("|---|---:|---:|---:|---:|---:|---:|---:|---:|:--:|\n");
        for r in &rows {
            md.push_str(&format!(
                "| {} | {} | {:.0} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {:.2} | {} |\n",
                r.mech, r.ops, r.ops_sec, r.mb_sec, r.lat_p50_us, r.lat_p95_us, r.lat_p99_us,
                r.copies_per_msg, r.cpu_core_secs, if r.ok { "✅" } else { "❌" }
            ));
        }
        let get = |m: &str| rows.iter().find(|r| r.mech == m);
        if let (Some(zc), Some(pipe)) = (get("zero_copy"), get("named_pipe")) {
            if pipe.mb_sec > 0.0 {
                md.push_str(&format!("\n- **zero_copy vs named_pipe: {:.2}× throughput**\n", zc.mb_sec / pipe.mb_sec));
            }
        }
        if let (Some(zc), Some(shm)) = (get("zero_copy"), get("shm_copy")) {
            if shm.mb_sec > 0.0 {
                md.push_str(&format!("- **zero_copy vs shm_copy: {:.2}× throughput**\n", zc.mb_sec / shm.mb_sec));
            }
        }
        md.push('\n');
    }

    md.push_str("## Verdict\n\n");
    let all_ok = results.iter().all(|r| r.ok);
    md.push_str(&format!("- Correctness (checksums + single-use + clean exit): **{}**\n", if all_ok { "PASS" } else { "FAIL" }));

    let large: Vec<&RunResult> = results.iter()
        .filter(|r| r.scenario.starts_with("sweep_") && r.scenario.ends_with("_tp") && r.size >= (1 << 20))
        .collect();
    for size in [1usize << 20, 10 << 20, 16 << 20, 100 << 20] {
        let zc = large.iter().find(|r| r.size == size && r.mech == "zero_copy");
        let pipe = large.iter().find(|r| r.size == size && r.mech == "named_pipe");
        if let (Some(z), Some(p)) = (zc, pipe) {
            let ratio = z.mb_sec / p.mb_sec.max(1e-9);
            md.push_str(&format!(
                "- Large {} MiB: zero_copy {:.2}× named_pipe → {}\n",
                size >> 20, ratio, if ratio > 1.0 { "PASS (zc faster)" } else { "WARN" }
            ));
        }
    }
    let small_lat: Vec<&RunResult> = results.iter()
        .filter(|r| r.scenario.ends_with("_lat") && r.size <= 1024).collect();
    for size in [64usize, 256, 1024] {
        let zc = small_lat.iter().find(|r| r.size == size && r.mech == "zero_copy");
        let pipe = small_lat.iter().find(|r| r.size == size && r.mech == "named_pipe");
        if let (Some(z), Some(p)) = (zc, pipe) {
            let ratio = z.lat_p99_us / p.lat_p99_us.max(1e-9);
            md.push_str(&format!(
                "- Small {} B latency: zero_copy p99 {:.2}× named_pipe → {}\n",
                size, ratio, if ratio <= 2.0 { "PASS (≤2×)" } else { "WARN (map/unmap overhead)" }
            ));
        }
    }
    md.push_str(
        "\n> Note: the original \"≥10×\" target is only reachable if the receiver never touches the\n\
         > data. With a mandatory full read, the theoretical ceiling vs a 2-copy path is roughly\n\
         > 3–4× (two copies + two reads vs one read). This report measures the honest number.\n",
    );

    std::fs::write(format!("{out}/report.md"), md).unwrap();
}