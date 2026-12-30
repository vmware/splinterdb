#!/usr/bin/env python3
"""Paired measurements; invoke only while the coordinator holds both exclusive locks."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import statistics
import subprocess
import time


def rows(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def execute(command, directory, label, timeout=300):
    entry = {"machine": socket.gethostname(), "command": command, "start_epoch": time.time()}
    command_path = directory / (label + "-command.json")
    command_path.write_text(json.dumps(entry, indent=2) + "\n")
    try:
        with (directory / (label + ".log")).open("w") as stream:
            result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    except subprocess.TimeoutExpired:
        entry.update(timeout_seconds=timeout, end_epoch=time.time())
        command_path.write_text(json.dumps(entry, indent=2) + "\n")
        raise
    entry.update(returncode=result.returncode, end_epoch=time.time())
    command_path.write_text(json.dumps(entry, indent=2) + "\n")
    if result.returncode:
        raise RuntimeError(f"{label} failed: {directory}")
    return (directory / (label + ".log")).read_text()


def simultaneous_stalls(samples, threads):
    """Compare every worker with its positive-rate median; also report zero progress."""
    cols = [f"i{i}_ops_s" for i in range(threads)]
    usable = [r for r in samples if float(r["elapsed_s"]) - float(r["interval_s"]) >= 5
              and int(r["inserters_running"]) == threads]
    if not usable:
        return {"analysis_version": 2, "usable_seconds": 0}
    positive = {col: [float(r[col]) for r in usable if float(r[col]) > 0] for col in cols}
    references = {col: statistics.median(values) if values else None
                  for col, values in positive.items()}
    duration = sum(float(r["interval_s"]) for r in usable)
    result = {"analysis_version": 2, "usable_seconds": duration,
              "thread_positive_median_ops_s": references,
              "threads_without_positive_samples": [col for col in cols if references[col] is None],
              "steady_ops_s": sum(float(r["insert_ops_s"]) * float(r["interval_s"]) for r in usable) / duration}

    def events(predicate):
        samples_low, total, longest, span = 0, 0.0, 0.0, 0.0
        for row in usable:
            if predicate(row):
                samples_low += 1
                span += float(row["interval_s"])
                total += float(row["interval_s"])
                longest = max(longest, span)
            else:
                span = 0.0
        return {"samples": samples_low, "seconds": total, "longest_seconds": longest}

    for threshold in (0.5, 0.1):
        # A worker with no positive sample has zero progress throughout the
        # window and counts as stalled, without inventing a numeric reference.
        result[str(threshold)] = events(lambda row: all(
            float(row[col]) == 0 if references[col] is None
            else float(row[col]) < references[col] * threshold for col in cols))
    result["all_zero"] = events(lambda row: all(float(row[col]) == 0 for col in cols))
    result["all_zero_samples"] = result["all_zero"]["samples"]
    return result


def health():
    # Sample outside the workload, including any throttling since boot.
    values = {"epoch": time.time(), "load": os.getloadavg()}
    for pattern in ("class/thermal/thermal_zone*/temp", "class/power_supply/*/online",
                    "devices/system/cpu/cpu*/thermal_throttle/*_throttle_count",
                    "devices/system/cpu/cpu*/cpufreq/scaling_cur_freq"):
        for path in Path("/sys").glob(pattern):
            try:
                values[str(path)] = int(path.read_text())
            except (OSError, ValueError):
                continue
    return values


def run_one(args, case, rep, version):
    kind, threads = case.rsplit("-t", 1)
    threads = int(threads)
    binary = "baseline" if args.control else version
    label = "control-" + case if args.control else case
    if kind != "point" and args.insert_records:
        label += f"-n{args.insert_records}"
    directory = args.out / "runs" / label / f"rep{rep:02d}" / version
    directory.mkdir(parents=True, exist_ok=True)
    result_path = directory / "result.json"
    workload = {"point_records": args.point_records, "point_seconds": args.point_seconds,
                "insert_seconds": args.insert_seconds, "insert_records": args.insert_records,
                "cache_mib": args.cache_mib,
                "disk_gib": args.disk_gib, "cpus": args.cpus, "full_verify": args.full_verify}
    if result_path.exists():
        # Never resume across two machines or a different workload.
        previous = json.loads(result_path.read_text())
        assert previous["build_sha256"] == sha(args.out / "build.json")
        assert previous["workload"] == workload
        assert previous["machine"] == socket.gethostname()
        return previous
    db = directory / "image.db"
    if db.exists():
        raise RuntimeError(f"Unfinished run image exists, retain/resolve it before retrying: {db}")
    prefix = ["taskset", "-c", args.cpus] if args.cpus else []
    record = {"machine": socket.gethostname(), "before": health(),
              "case": label, "threads": threads, "rep": rep, "version": version, "binary": binary,
              "build_sha256": sha(args.out / "build.json"), "reservation": args.reservation,
              "start_epoch": time.time(), "verification": {}, "workload": workload}
    if kind == "point":
        fixture = args.out / "point-fixture.db"
        command = prefix + [str(args.out / "bin" / ("kvbench-" + binary)), "--db", str(fixture),
                  "--open", "--n", str(args.point_records), "--cache-mib", str(args.cache_mib),
                  "--disk-gib", str(args.disk_gib), "--log", "0", "--threads", str(threads),
                  "--mt-bg", "1", "--normal-bg", "4", "--secs", str(args.point_seconds),
                  "--warmup", "3", "--csv", str(directory / "phases.csv"),
                  "--seed", "1", "--vtag", version, "--rep", str(rep), "warm", "point:uniform"]
        log = execute(command, directory, "run")
        phases = rows(directory / "phases.csv")
        if any(int(r["violations"]) or int(r["errors"]) for r in phases):
            raise RuntimeError(f"Point validation failed: {directory}")
        if "FINDING:" in log or "FATAL:" in log:
            raise RuntimeError(f"Point close/open failed: {directory}")
        point = next(r for r in phases if r["phase"] == "point:uniform")
        warm = next(r for r in phases if r["phase"] == "warm")
        if (int(warm["ops"]) != args.point_records or int(point["ops"]) == 0
                or int(point["rd_bytes"]) or int(point["swapin"]) or int(point["swapout"])):
            raise RuntimeError(f"Invalid warm scan or nonresident point phase: {directory}")
        record.update(ops_per_cpu_s=float(point["ops_per_cpu_s"]), ops_s=float(point["ops_s"]), p99_us=float(point["p99_us"]),
                      p999_us=float(point["p999_us"]), max_us=float(point["max_us"]),
                      measured_read_bytes=int(point["rd_bytes"]), measured_write_bytes=int(point["wr_bytes"]))
        record["verification"] = {"full_warm_scan": args.point_records, "violations": 0, "errors": 0,
                                   "resident_measured_read_bytes_zero": int(point["rd_bytes"]) == 0}
    else:
        logging = int(kind == "insert-log1")
        if kind not in ("insert-log0", "insert-log1"):
            raise ValueError(case)
        command = prefix + [str(args.out / "bin" / ("insert_benchmark-" + binary)),
                  "--db", str(db), "--csv", str(directory / "throughput.csv"),
                  "--summary", str(directory / "summary.csv"), "--records", str(args.insert_records or 1000000000),
                  "--seconds", str(args.insert_seconds), "--cache-mib", str(args.cache_mib),
                  "--disk-gib", str(args.disk_gib), "--inserters", str(threads), "--readers", "0",
                  "--memtable-bg", "1", "--normal-bg", "4", "--memtable-mib", "24",
                  "--key-size", "16", "--value-size", "16", "--report-ms", "100", "--seed", "1"]
        if not logging:
            command.append("--no-log")
        log = execute(command, directory, "run", timeout=args.timeout)
        summary = rows(directory / "summary.csv")[0]
        counts = {int(i): int(n) for i, n in re.findall(r"worker_end=(\d+) completed=(\d+)", log)}
        completed = int(summary["inserted"])
        end = re.search(r"load_end reason=(\w+) inserted=(\d+) elapsed_s=[0-9.]+ error=(\d+)", log)
        reason = "complete" if args.insert_records else "time_limit"
        if (not end or end.groups() != (reason, str(completed), "0")
                or (args.insert_records and completed != args.insert_records)
                or not re.search(r"close_rc=0\b", log)
                or set(counts) != set(range(threads)) or min(counts.values()) <= 0
                or sum(counts.values()) != completed):
            raise RuntimeError(f"Incomplete or interrupted insertion: {directory}")
        samples = rows(directory / "throughput.csv")
        record["join_seconds"] = float(summary["elapsed_s"]) - float(samples[-1]["elapsed_s"])
        record["last_sample_inserted"] = int(samples[-1]["inserted"])
        record.update(ops_s=float(summary["achieved_insert_ops_s"]),
                      p99_us=1000 * float(summary["insert_service_p99_ms"]),
                      p999_us=1000 * float(summary["insert_service_p999_ms"]),
                      max_us=1000 * float(summary["insert_service_max_ms"]), completed=counts,
                      stalls=simultaneous_stalls(samples, threads))
        check = prefix + [str(args.out / "bin" / ("verify_insert-" + binary)), str(db),
                str(args.cache_mib), str(args.disk_gib), "1", str(threads), str(logging),
                str(int(args.full_verify)), *[str(counts[i]) for i in range(threads)]]
        check_log = execute(check, directory, "verify", timeout=args.timeout)
        verification = json.loads(next(line for line in check_log.splitlines() if line.startswith('{"ok":')))
        assert verification["ok"] and verification["expected_records"] == completed
        assert verification["sample_checks"] == 1027 * threads
        assert not args.full_verify or verification["full_scan_records"] == completed
        record["verification"] = verification
    record["after"] = health()
    record["end_epoch"] = time.time()
    result_path.write_text(json.dumps(record, indent=2) + "\n")
    if db.exists() and not args.keep_images:
        db.unlink()
    print(json.dumps({key: record[key] for key in ("case", "rep", "version", "ops_s", "p99_us")}), flush=True)
    return record


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--reservation", required=True, help="Matching coordinator request ID; parent must hold both exclusive locks")
    ap.add_argument("--locks-held", action="store_true", required=True)
    ap.add_argument("--cases", default="point-t1,point-t8,point-t16,insert-log0-t1,insert-log1-t1,insert-log0-t8,insert-log1-t8,insert-log0-t16,insert-log1-t16")
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--rep-start", type=int, default=0)
    ap.add_argument("--point-records", type=int, default=1000000)
    ap.add_argument("--point-seconds", type=int, default=10)
    limits = ap.add_mutually_exclusive_group()
    limits.add_argument("--insert-seconds", type=int, default=20)
    limits.add_argument("--insert-records", type=int, help="Complete exactly this many inserts per database")
    ap.add_argument("--control", action="store_true", help="Use baseline binaries in both slots and label the cases separately")
    ap.add_argument("--cache-mib", type=int, default=512)
    ap.add_argument("--disk-gib", type=int, default=16)
    ap.add_argument("--cpus", default=",".join(map(str, sorted(os.sched_getaffinity(0)))))
    ap.add_argument("--full-verify", action="store_true")
    ap.add_argument("--keep-images", action="store_true")
    ap.add_argument("--timeout", type=int, default=300)
    args = ap.parse_args()
    if args.insert_records is not None:
        if args.insert_records < 1:
            ap.error("The record count must be positive")
        args.insert_seconds = 0
    elif args.insert_seconds < 1:
        ap.error("The insertion duration must be positive")
    args.out = args.out.resolve()
    build = json.loads((args.out / "build.json").read_text())
    if build["machine"] != socket.gethostname():
        ap.error("Build and workload must run on the same machine")
    if os.getenv("SPLINTERDB_WINDOW", args.reservation) != args.reservation:
        ap.error("Mismatched reservation")
    for version, details in build["versions"].items():
        for name, digest in details["binary_sha256"].items():
            if sha(args.out / "bin" / f"{name}-{version}") != digest:
                ap.error(f"Changed executable: {name}-{version}")
    run_metadata = vars(args).copy()
    run_metadata["out"] = str(args.out)
    run_metadata.update(machine=socket.gethostname(), boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                        start_epoch=time.time(), build_sha256=sha(args.out / "build.json"),
                        lscpu=subprocess.check_output(["lscpu"], text=True),
                        meminfo=Path("/proc/meminfo").read_text(),
                        uname=subprocess.check_output(["uname", "-a"], text=True),
                        io_policy={"point": "O_DIRECT preload, full warm scan, 3s warmup; validate phase read bytes",
                                   "insert": "buffered I/O; filesystem cache additional to 512MiB Splinter cache"})
    (args.out / f"invocation-{int(time.time())}.json").write_text(json.dumps(run_metadata, indent=2) + "\n")
    if any(case.startswith("point-") for case in args.cases.split(",")) and not (args.out / "fixture-ready.json").exists():
        fixture = args.out / "point-fixture.db"
        if fixture.exists():
            raise RuntimeError("Unfinished point fixture exists")
        command = [str(args.out / "bin/kvbench-baseline"), "--db", str(fixture), "--create",
                   "--n", str(args.point_records), "--cache-mib", str(args.cache_mib), "--disk-gib", str(args.disk_gib),
                   "--log", "0", "--threads", "8", "--seed", "1", "--csv", str(args.out / "fixture.csv"), "load:random"]
        fixture_log = execute(command, args.out, "fixture", timeout=args.timeout)
        fixture_rows = rows(args.out / "fixture.csv")
        if len(fixture_rows) != 1 or int(fixture_rows[0]["ops"]) != args.point_records:
            raise RuntimeError("Wrong fixture size")
        if "FINDING:" in fixture_log or "FATAL:" in fixture_log or any(int(r["errors"]) or int(r["violations"]) for r in fixture_rows):
            raise RuntimeError("Point fixture failed validation")
        (args.out / "fixture-ready.json").write_text(json.dumps({"records": args.point_records, "machine": socket.gethostname(), "load_csv_sha256": sha(args.out / "fixture.csv"), "build_sha256": sha(args.out / "build.json")}) + "\n")
    if any(case.startswith("point-") for case in args.cases.split(",")):
        fixture_info = json.loads((args.out / "fixture-ready.json").read_text())
        assert fixture_info["records"] == args.point_records
        assert fixture_info["machine"] == socket.gethostname()
        assert fixture_info["load_csv_sha256"] == sha(args.out / "fixture.csv")
        assert fixture_info["build_sha256"] == sha(args.out / "build.json")
    for rep in range(args.rep_start, args.rep_start + args.pairs):
        for index, case in enumerate(args.cases.split(",")):
            versions = ("baseline", "candidate") if (rep + index) % 2 == 0 else ("candidate", "baseline")
            for version in versions:
                run_one(args, case, rep, version)


if __name__ == "__main__":
    main()
