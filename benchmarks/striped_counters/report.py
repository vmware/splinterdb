#!/usr/bin/env python3
"""Summarize verified paired runs; confidence intervals use paired log ratios."""
import argparse
import hashlib
import time
import json
import math
from pathlib import Path
import statistics
from run import rows, simultaneous_stalls

T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447,
       7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228, 11: 2.201, 12: 2.179,
       13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110, 18: 2.101,
       19: 2.093, 20: 2.086, 21: 2.080, 22: 2.074, 23: 2.069, 24: 2.064,
       25: 2.060, 26: 2.056, 27: 2.052, 28: 2.048, 29: 2.045, 30: 2.042}


def paired(pairs, field):
    baseline = [pair["baseline"][field] for pair in pairs]
    candidate = [pair["candidate"][field] for pair in pairs]
    ratios = [b / a for a, b in zip(baseline, candidate)]
    logs = [math.log(r) for r in ratios]
    mean = statistics.mean(logs)
    interval = None
    if len(logs) > 1:
        # Campaigns are deliberately small; conservative t critical for n>31.
        half = T95[min(len(logs) - 1, 30)] * statistics.stdev(logs) / math.sqrt(len(logs))
        interval = [100 * math.expm1(mean - half), 100 * math.expm1(mean + half)]
    return {"baseline_median": statistics.median(baseline), "candidate_median": statistics.median(candidate),
            "paired_median_change_pct": 100 * (statistics.median(ratios) - 1),
            "paired_geomean_change_pct": 100 * math.expm1(mean), "paired_95pct_interval": interval,
            "pair_changes_pct": [100 * (r - 1) for r in ratios]}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    by_case = {}
    per_run = []
    analysis_sources = {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest() for name in ("report.py", "run.py")}
    for path in sorted((args.out / "runs").glob("*/rep*/*/result.json")):
        row = json.loads(path.read_text())
        assert row["verification"].get("ok", True)
        row["original_result_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        raw = path.with_name("throughput.csv")
        if raw.exists():
            row["original_stalls"] = row.get("stalls")
            row["stalls"] = simultaneous_stalls(rows(raw), row["threads"])
            row["throughput_csv_sha256"] = hashlib.sha256(raw.read_bytes()).hexdigest()
        per_run.append(row)
        by_case.setdefault(row["case"], {}).setdefault(row["rep"], {})[row["version"]] = row
    machines = {row["machine"] for row in per_run}
    if len(machines) != 1:
        raise RuntimeError(f"Expected runs from one machine, got {machines}")
    machine = machines.pop()
    summary = {}
    lines = [f"# Striped reader-counter comparison on {machine}", "",
             "Positive throughput changes favor the candidate. Positive latency changes mean slower operations.",
             "Cases marked control use the same baseline executable in both slots.",
             "Intervals are 95% Student-t intervals on paired log ratios, transformed back to percentages.",
             "These are per-case intervals without adjustment for multiple comparisons; three pairs are a screening result.", "",
             "| Workload | Pairs | Baseline ops/s | Candidate ops/s | Paired geomean change | 95% interval | Baseline p99 µs | Candidate p99 µs |",
             "|---|---:|---:|---:|---:|---|---:|---:|"]
    incomplete = []
    for case, repetitions in sorted(by_case.items()):
        pairs = []
        for rep, versions in sorted(repetitions.items()):
            if set(versions) != {"baseline", "candidate"}:
                incomplete.append({"case": case, "rep": rep, "versions": sorted(versions)})
            else:
                pairs.append(versions)
        if not pairs:
            continue
        hashes = {p[v]["build_sha256"] for p in pairs for v in ("baseline", "candidate")}
        settings = {json.dumps(row["workload"], sort_keys=True) for pair in pairs for row in pair.values()}
        if len(settings) != 1:
            raise RuntimeError(f"Mixed settings in {case}")
        if len(hashes) != 1:
            raise RuntimeError(f"Mixed builds in {case}: {hashes}")
        result = {"pairs": len(pairs), "throughput": paired(pairs, "ops_s"), "p99_us": paired(pairs, "p99_us"),
                  "p999_us": paired(pairs, "p999_us"), "max_us": paired(pairs, "max_us"),
                  "validation": [p[v]["verification"] for p in pairs for v in ("baseline", "candidate")]}
        if "ops_per_cpu_s" in pairs[0]["baseline"]:
            result["ops_per_cpu_s"] = paired(pairs, "ops_per_cpu_s")
        if "stalls" in pairs[0]["baseline"]:
            result["stalls"] = {}
            for v in ("baseline", "candidate"):
                samples = [p[v]["stalls"] for p in pairs if p[v]["stalls"]["usable_seconds"] > 0]
                if not samples:
                    result["stalls"][v] = None
                    continue
                result["stalls"][v] = {
                    threshold: {key: statistics.median(s[threshold][key] for s in samples)
                                for key in ("seconds", "longest_seconds", "samples")}
                    for threshold in ("0.5", "0.1", "all_zero")}
        summary[case] = result
        throughput = result["throughput"]
        ci = throughput["paired_95pct_interval"]
        ci_text = "unavailable" if ci is None else f"[{ci[0]:+.2f}%, {ci[1]:+.2f}%]"
        lines.append(f"| {case} | {len(pairs)} | {throughput['baseline_median']:,.0f} | {throughput['candidate_median']:,.0f} | {throughput['paired_geomean_change_pct']:+.2f}% | {ci_text} | {result['p99_us']['baseline_median']:.2f} | {result['p99_us']['candidate_median']:.2f} |")
    lines += ["", "## Synchronized insertion slowdowns", "",
              "A sampled slowdown requires every inserter to run below half its median positive post-warmup rate; severe slowdowns use one tenth. A worker with no positive sample counts as stalled whenever its rate is zero.",
              "Samples are 100ms apart. The first five seconds and samples after any inserter finishes are excluded. This is a descriptive measure, not causal attribution.", "",
              "| Workload | Baseline median slowdown seconds | Candidate | Baseline median longest slowdown seconds | Candidate |",
              "|---|---:|---:|---:|---:|"]
    for case, result in summary.items():
        if "stalls" in result and all(result["stalls"].values()):
            a, b = result["stalls"]["baseline"]["0.5"], result["stalls"]["candidate"]["0.5"]
            lines.append(f"| {case} | {a['seconds']:.3f} | {b['seconds']:.3f} | {a['longest_seconds']:.3f} | {b['longest_seconds']:.3f} |")
    lines += ["", "| Workload | Baseline median all-zero seconds | Candidate | Baseline median longest all-zero seconds | Candidate |",
              "|---|---:|---:|---:|---:|"]
    for case, result in summary.items():
        if "stalls" in result and all(result["stalls"].values()):
            a, b = result["stalls"]["baseline"]["all_zero"], result["stalls"]["candidate"]["all_zero"]
            lines.append(f"| {case} | {a['seconds']:.3f} | {b['seconds']:.3f} | {a['longest_seconds']:.3f} | {b['longest_seconds']:.3f} |")
    lines += ["", "## Latency tails", "", "All entries are medians across repetitions, in microseconds. Paired intervals and individual-run metrics are in summary.json.", "",
              "| Workload | Baseline p99 | Candidate p99 | Baseline p99.9 | Candidate p99.9 | Baseline max | Candidate max |",
              "|---|---:|---:|---:|---:|---:|---:|"]
    for case, result in summary.items():
        values = [result[field][version + "_median"] for field in ("p99_us", "p999_us", "max_us") for version in ("baseline", "candidate")]
        lines.append("| " + case + " | " + " | ".join(f"{value:.3f}" for value in values) + " |")
    lines += ["", "## Scope and evidence", "",
              "Stall analysis version 2 recomputes fields from original throughput.csv at report time. Original result.json files, frozen harnesses and build identities are unchanged; analysis-source hashes are recorded separately in analysis.json.",
              "The old median-including-zero reference could report no relative stalls when a worker's median was zero. Positive-sample medians avoid that degeneracy. Explicit all-zero durations and longest spans measure no-progress periods independently of the reference.",
              "Point queries use the same clean fixture, a full validating warm scan, and a three-second warmup. Measured read-byte counts are retained per run to check residency.",
              "Insert runs begin with fresh databases, use buffered I/O, and include warmup in throughput/latency summaries. Final close and subsequent reopen verification are outside the measured load.",
              "Reopen checks validate exact per-worker completed prefixes using deterministic sampled values and first-absent boundaries. Full scans are recorded when requested.",
              "Raw commands, logs, phase/throughput/latency CSVs and verification records are under runs/. Build hashes and frozen harness sources are in build.json and harness/.",
              "The changes remove these counter dependencies only; platform registration and other MAX_THREADS arrays remain.",
              "No equivalence or universal performance claim follows from a short campaign on one laptop.", ""]
    if incomplete:
        lines += ["Incomplete pairs excluded: " + json.dumps(incomplete), ""]
    (args.out / "summary.json").write_text(json.dumps({"machine": machine, "analysis_version": 2, "analysis_source_sha256": analysis_sources, "cases": summary, "per_run": per_run, "incomplete_pairs": incomplete}, indent=2) + "\n")
    (args.out / "REPORT.md").write_text("\n".join(lines))
    (args.out / "analysis.json").write_text(json.dumps({"machine": machine, "analysis_version": 2, "generated_epoch": time.time(), "source_sha256": analysis_sources, "raw_run_count": len(per_run), "raw_inputs_preserved": True}, indent=2) + "\n")
    print(args.out / "REPORT.md")


if __name__ == "__main__":
    main()
