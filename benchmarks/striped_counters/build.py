#!/usr/bin/env python3
"""Build identical benchmark sources against two already-built libraries."""
import argparse
import hashlib
import json
import pathlib
import socket
import subprocess


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--baseline", type=pathlib.Path, required=True)
    ap.add_argument("--candidate", type=pathlib.Path, required=True)
    ap.add_argument("--out", type=pathlib.Path, required=True)
    ap.add_argument("--cc", default="cc")
    args = ap.parse_args()
    source = pathlib.Path(__file__).resolve().parents[1]
    out = args.out.resolve()
    (out / "bin").mkdir(parents=True, exist_ok=True)
    (out / "harness").mkdir(exist_ok=True)
    original = (source / "insert_benchmark.c").read_text()
    marker = "   int summary_rc = write_summary(&b, inserted, elapsed_s);"
    assert original.count(marker) == 1
    reporting = r'''   /* Untimed per-worker completion counts for independent reopen checks. */
   for (uint64_t i = 0; i < o->inserts; i++) {
      fprintf(stderr, "worker_end=%lu completed=%lu\n",
              i, atomic_load(&b.workers[i].completed));
   }
'''
    (out / "harness" / "insert_benchmark.c").write_text(original.replace(marker, reporting + marker))
    for filename in ("kvbench.c", "striped_counters/verify_insert.c",
                     "striped_counters/build.py", "striped_counters/run.py", "striped_counters/report.py"):
        (out / "harness" / pathlib.Path(filename).name).write_bytes((source / filename).read_bytes())
    cf = ["-D_GNU_SOURCE", "-ggdb", "-Wall", "-pthread", "-Wfatal-errors", "-Werror", "-Wvla",
          "-DXXH_STATIC_LINKING_ONLY", "-fPIC", "-DSPLINTERDB_PLATFORM_DIR=platform_linux",
          "-DPLATFORM_MEMORY_FAULT_INJECTION=0", "-DSPLINTERDB_UNMARKED_WAITS_ALLOWED",
          "-O3", "-ffast-math", "-flto", "-march=native"]
    versions = {}
    for version in ("baseline", "candidate"):
        repo = getattr(args, version).resolve()
        library = repo / "build/release/lib/libsplinterdb.a"
        commands = []
        for name in ("kvbench", "insert_benchmark", "verify_insert"):
            command = [args.cc, *cf, "-DKVBENCH_CLOSE_HAS_FORCE", "-I", str(repo / "include"),
                       "-I", str(repo / "src"), "-I", str(repo / "src/platform_linux"),
                       str(out / "harness" / (name + ".c")), str(library),
                       "-laio", "-lxxhash", "-lm", "-lpthread", "-o", str(out / "bin" / (name + "-" + version))]
            subprocess.run(command, check=True)
            commands.append(command)
        diff = subprocess.check_output(["git", "-C", str(repo), "diff", "HEAD", "--", "src", "include"])
        (out / (version + ".patch")).write_bytes(diff)
        versions[version] = {
            "source": str(repo), "commit": subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip(),
            "source_diff_sha256": hashlib.sha256(diff).hexdigest(),
            "library_sha256": digest(library), "commands": commands,
            "binary_sha256": {name: digest(out / "bin" / (name + "-" + version)) for name in ("kvbench", "insert_benchmark", "verify_insert")},
        }
    metadata = {"machine": socket.gethostname(),
                "compiler": subprocess.check_output([args.cc, "--version"], text=True), "versions": versions,
                "harness_sha256": {p.name: digest(p) for p in (out / "harness").iterdir()},
                "reporting_change": "Exact per-worker counts printed after elapsed time captured; timed workload unchanged."}
    (out / "build.json").write_text(json.dumps(metadata, indent=2) + "\n")


if __name__ == "__main__":
    main()
