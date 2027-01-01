#!/usr/bin/env python3
"""Run several builds of cache_get_bench in turn, and summarize.

usage: run_micro.py --out DIR --bin NAME=PATH ... --config "ARGS" ... --rounds N
       run_micro.py --out DIR --rounds 0            summarize earlier results again
"""
import argparse, collections, os, statistics, subprocess, sys, time

COLUMNS = ('label cache_mib disk_ratio layout hot mode threads rep ns cycles '
           'instructions branch_misses l1_misses l2_misses l3_misses').split()
MODES = ('chain', 'handover', 'random', 'scan', 'mutate')


def summarize(rows, baseline, metrics):
    """One table for each metric and setup, with a row for each build and a column for each mode."""
    groups = collections.defaultdict(lambda: collections.defaultdict(list))
    labels = []
    for r in rows:
        key = (int(r['cache_mib']), int(r['disk_ratio']), r['layout'], int(r['hot']), int(r['threads']))
        for m in metrics:
            groups[m, *key, r['mode']][r['label']].append(float(r[m]))
        if r['label'] not in labels:
            labels.append(r['label'])
    lines = []
    for key in sorted({k[:-1] for k in groups}, key=lambda k: (k[1:], metrics.index(k[0]))):
        modes = [m for m in MODES if (*key, m) in groups]
        change = key[0] in ('ns', 'cycles')
        lines += ['', '%s: cache %d MiB, disk x%d, %s, hot %d%%, %d threads' % key,
                  '%-14s' % 'build' + ''.join('%17s' % m for m in modes)]
        for label in labels:
            line = '%-14s' % label
            for m in modes:
                g = groups[(*key, m)]
                if label not in g:
                    line += ' ' * 17
                    continue
                x = statistics.median(g[label])
                line += '%9.1f' % x if change or key[0] == 'instructions' else '%9.3f' % x
                line += '%+7.1f%%' % (100 * (x / statistics.median(g[baseline]) - 1)) \
                    if change and baseline in g else ' ' * 8
            lines.append(line)
    return '\n'.join(lines)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--out', required=True)
    p.add_argument('--bin', action='append', default=[])
    p.add_argument('--config', action='append', default=[])
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--baseline', default='main')
    p.add_argument('--file', default='/dev/shm/cache_get_bench.%s' % os.getuid())
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    # Several binaries with the same name differ only in where the linker put the code.
    layouts = collections.defaultdict(list)
    for b in a.bin:
        layouts[b.split('=', 1)[0]].append(b.split('=', 1)[1])
    bins = [(name, paths[i]) for i in range(max(map(len, layouts.values()), default=0))
            for name, paths in layouts.items()]
    csv = open(os.path.join(a.out, 'raw.csv'), 'a')
    log = open(os.path.join(a.out, 'stderr.log'), 'a')
    start = time.time()
    for rnd in range(a.rounds):
        for config in a.config:
            sequence = bins if rnd % 2 == 0 else bins[::-1]
            for name, path in sequence:
                r = subprocess.run([path, '--file', a.file, '--label', name] + config.split(),
                                   stdout=subprocess.PIPE, stderr=log, text=True)
                if r.returncode:
                    sys.exit('%s failed: %d' % (name, r.returncode))
                csv.writelines(l + '\n' for l in r.stdout.splitlines()
                               if l.count(',') == len(COLUMNS) - 1)
                csv.flush()
        print('round %d done, %.0f s' % (rnd, time.time() - start), flush=True)
    rows = [dict(zip(COLUMNS, l.strip().split(','))) for l in open(csv.name)]
    counters = any(float(r['cycles']) for r in rows)
    text = summarize(rows, a.baseline, COLUMNS[8:] if counters else ['ns'])
    open(os.path.join(a.out, 'summary.txt'), 'w').write(text + '\n')
    print(summarize(rows, a.baseline, ['cycles' if counters else 'ns']))


if __name__ == '__main__':
    main()
