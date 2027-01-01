#!/usr/bin/env python3
"""Compare databases which share a cache with databases which have one each, with shared_cache_bench.

usage: run_shared.py --out DIR --dir DIR --bench PATH --setup "DATABASES KEYS CACHE_MIB MEMTABLE_MIB THREADS"...
                     --phases "..." --rounds N
       run_shared.py --out DIR --rounds 0            summarize earlier results again

The caches have the same size together. The databases are created in the directory --dir, which should be on a real
disk, and then opened in all runs. Phases are explained in shared_cache_bench.c.
"""
import argparse, collections, csv, os, statistics, subprocess, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'cache_map'))
from run_db import interval


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--out', required=True)
    p.add_argument('--dir')
    p.add_argument('--bench')
    p.add_argument('--setup', action='append', default=[])
    p.add_argument('--phases', default='read:uniform:even')
    p.add_argument('--modes', default='separate shared')
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--first-round', type=int, default=0)
    p.add_argument('--cpus', default='0-11')
    p.add_argument('--secs', type=float, default=2)
    p.add_argument('--warmup', type=float, default=2)
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    results = os.path.join(a.out, 'shared_cache.csv')
    setups = [tuple(map(int, s.split())) for s in a.setup]
    start = time.time()

    def run(setup, mode, rep, *args):
        databases, keys, cache, memtable, threads = setup
        cmd = ['taskset', '-c', a.cpus, a.bench, '--dir', f'{a.dir}/{keys}', '--csv', results,
               '--databases', str(databases), '--keys', str(keys), '--cache-mib', str(cache),
               '--memtable-mib', str(memtable), '--threads', str(threads), '--rep', str(rep),
               '--secs', str(a.secs), '--warmup', str(a.warmup), *(['--separate'] if mode == 'separate' else []), *args]
        log = open(os.path.join(a.out, f'{mode}.log'), 'a')
        if subprocess.call(cmd, stdout=log, stderr=log):
            sys.exit(f'failed, see {log.name}: {" ".join(cmd)}')

    for keys in sorted({s[1] for s in setups}) if a.rounds else []:
        # The setup with the most databases creates those for all with this number of keys.
        most = max(s for s in setups if s[1] == keys)
        if not os.path.exists(f'{a.dir}/{keys}/shared_cache_bench_{most[0] - 1}.db'):
            os.makedirs(f'{a.dir}/{keys}', exist_ok=True)
            run(most, 'shared', -1, '--create')
            print(f'created {most[0]} databases with {keys} keys, {time.time() - start:.0f} s', flush=True)
    for rnd in range(a.first_round, a.first_round + a.rounds):
        modes = a.modes.split()[::1 if rnd % 2 == 0 else -1]
        for setup in setups:
            for mode in modes:
                run(setup, mode, rnd, *a.phases.split())
        print(f'round {rnd} done, {time.time() - start:.0f} s', flush=True)
    summarize(results)


def summarize(results):
    groups = collections.defaultdict(lambda: collections.defaultdict(dict))
    for r in csv.DictReader(open(results)):
        if r['rep'] != '-1':
            key = tuple(int(r[x]) for x in ('databases', 'keys', 'cache_mib', 'threads')) + (r['phase'],)
            groups[key][r['mode']][r['rep']] = r
    print(f'{"databases x keys, cache, threads":38} {"phase":18} {"separate":>12} {"shared":>12}  change (95% interval)'
          '      reads per operation')
    for key, g in groups.items():
        # The times of closing and opening, or the speed
        metric = 'ms' if key[4] in ('close', 'open') else 'ops_s'
        median = {m: statistics.median(float(r[metric]) for r in g[m].values()) for m in g}
        line = f'{"%d x %d, %d MiB, %d" % key[:4]:38} {key[4]:18}'
        line += ''.join(f' {median[m]:12.{1 if metric == "ms" else 0}f}' if m in median else ' ' * 13
                        for m in ('separate', 'shared'))
        separate = g.get('separate', {})
        changes = [100 * (float(r[metric]) / float(separate[rep][metric]) - 1)
                   for rep, r in g.get('shared', {}).items() if rep in separate]
        line += '  {:+6.1f}% [{:+.1f}, {:+.1f}]'.format(*interval(changes)).ljust(31) if changes else ' ' * 31
        if metric != 'ms':
            line += ' '.join(f'{statistics.median(float(r["reads_op"]) for r in g[m].values()):7.3f}' if m in g else ' ' * 7
                             for m in ('separate', 'shared'))
        print(line)


if __name__ == '__main__':
    main()
