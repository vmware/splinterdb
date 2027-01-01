#!/usr/bin/env python3
"""Compare builds of kvbench.

usage: run_db.py --out DIR --db FILE --bin NAME=PATH... --setup "N CACHE_MIB DISK_GIB" --phases "..." --rounds N
       run_db.py --out DIR --rounds 0            summarize earlier results again

All builds open the same database in turn, so --phases should only read. The first build creates it if the file does
not exist. With --create, each run creates the database, so --phases should start with load:random or load:seq.
The phase warm only fills the cache. To measure the full scan which it does, write warm@THREADS.
"""
import argparse, collections, csv, math, os, statistics, subprocess, sys, time


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--out', required=True)
    p.add_argument('--db')
    p.add_argument('--bin', action='append', default=[])
    p.add_argument('--setup')
    p.add_argument('--phases', default='warm point:uniform point:zipf range:uniform:100')
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--first-round', type=int, default=0)
    p.add_argument('--threads', type=int, default=6)
    p.add_argument('--cpus', default='0-11')
    p.add_argument('--secs', type=int, default=2)
    p.add_argument('--warmup', type=int, default=1)
    p.add_argument('--baseline', default='main')
    p.add_argument('--create', action='store_true')
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    results = os.path.join(a.out, 'kvbench.csv')
    if a.rounds == 0:
        return summarize(results, a.baseline)
    n, cache, disk = a.setup.split()
    # Several binaries with the same name differ only in where the linker put the code.
    layouts = collections.defaultdict(list)
    for b in a.bin:
        layouts[b.split('=', 1)[0]].append(b.split('=', 1)[1])
    names = list(layouts)

    def run(name, path, mode, phases, rep):
        cmd = ['taskset', '-c', a.cpus, path, '--db', a.db, mode, '--n', n, '--cache-mib', cache,
               '--disk-gib', disk, '--log', '0', '--threads', str(a.threads), '--mt-bg', '1',
               '--normal-bg', '4', '--secs', str(a.secs), '--warmup', str(a.warmup), '--vtag', name,
               '--stag', f'{n}/{cache}', '--otag', str(a.threads), '--rep', str(rep),
               '--csv', results, *phases]
        log = open(os.path.join(a.out, f'{name}.log'), 'a')
        if subprocess.call(cmd, stdout=log, stderr=log):
            sys.exit(f'{name} failed, see {log.name}')

    start = time.time()
    if not a.create and not os.path.exists(a.db):
        run(names[0], layouts[names[0]][0], '--create', ['load:random'], -1)
        print(f'created the database, {time.time() - start:.0f} s', flush=True)
    for rnd in range(a.first_round, a.first_round + a.rounds):
        for i in range(len(layouts[names[0]])):
            step = rnd * 100 + i
            order = names[(rnd + i) % len(names):] + names[:(rnd + i) % len(names)]
            for name in order if (rnd + i) % 2 == 0 else order[::-1]:
                run(name, layouts[name][i], '--create' if a.create else '--open', a.phases.split(), step)
        print(f'round {rnd} done, {time.time() - start:.0f} s', flush=True)
    summarize(results, a.baseline)


def interval(x):
    """The median, and the 95% confidence interval for it from the sign test, which tolerates outliers.

    With fewer than 6 values this is the whole range, and the confidence is lower.
    """
    x, n = sorted(x), len(x)
    k = max((k for k in range(1, n // 2 + 1) if sum(math.comb(n, i) for i in range(k)) <= 0.025 * 2 ** n), default=1)
    return statistics.median(x), x[k - 1], x[n - k]


def summarize(results, baseline, metrics=('ops_s', 'cycles_op')):
    # Compare the runs of one step, which are close in time and have the same code layout.
    groups = collections.defaultdict(lambda: collections.defaultdict(dict))
    names = []
    for r in csv.DictReader(open(results)):
        if r['phase'] == 'warm' or r['rep'] == '-1':
            continue
        for m in metrics:
            groups[r['size'], r['order'], r['phase'], m][r['version']][r['rep']] = float(r[m])
        if r['version'] not in names:
            names.append(r['version'])
    for key, g in groups.items():
        if not any(v for x in g.values() for v in x.values()):
            continue
        print(f'\nkeys/cache MiB {key[0]}, {key[1]} threads, {key[2]}: {key[3]}, change from {baseline} (medians)')
        for name in names:
            changes = [100 * (v / g[baseline][rep] - 1) for rep, v in g[name].items() if rep in g[baseline]]
            if not changes:
                continue
            print(f'{name:14s}{statistics.median(g[name].values()):12.0f}'
                  + '{:+8.2f}%  95% interval [{:+.2f}, {:+.2f}]'.format(*interval(changes)) + f'  {len(changes)} pairs')


if __name__ == '__main__':
    main()
