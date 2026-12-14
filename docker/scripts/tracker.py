#!/usr/bin/env python3
"""Report the progress of the PIC simulations, then classify electron trajectories (once).

usage: tracker.py sim_name [sim_name [...]]

Run periodically by the `track-and-classify` sensor of the DAG. Progress is read from the field
files sputniPIC writes in out/<sim_name>/ (E_<cycle>.vtk). Simulations with particle tracking
(tracked_particles_*.csv) are classified (/pic/ml): the output goes to stdout, i.e. the task log,
and the figures to /data/ml/<timestamp>/<sim_name>/.
"""
import glob
import os
import re
import subprocess
import sys
import time

OUT_DIR = 'out/'
ML_DIR = '/data/ml'
CLASSIFIER = '/pic/ml/trajectory_clustering.py'


def read_param(path, key, default):
    try:
        with open(path) as f:
            for line in f:
                m = re.match(rf'\s*{key}\s*=\s*(\d+)', line)
                if m:
                    return int(m.group(1))
    except OSError:
        pass
    return default


def last_cycle(sim_dir):
    cycles = [int(m.group(1)) for f in glob.glob(os.path.join(sim_dir, 'E_*.vtk'))
              if (m := re.search(r'E_(\d+)\.vtk$', f))]
    return max(cycles, default=0)


def main():
    if len(sys.argv) < 2:
        print(f'usage: {sys.argv[0]} sim_name [sim_name [...]]', file=sys.stderr)
        sys.exit(1)

    # 1 - progress of the simulations
    for name in sys.argv[1:]:
        sim_dir = os.path.join(OUT_DIR, name)
        inp = os.path.join(sim_dir, 'sim.inp')
        ncycles = read_param(inp, 'ncycles', 0)
        every = read_param(inp, 'FieldOutputCycle', 10)
        print(f'progress {name}: cycle {last_cycle(sim_dir)}/{ncycles // every * every}', flush=True)

    # 2 - trajectory classification of the simulations with tracked particles
    stamp = time.strftime('%Y%m%d-%H%M%S')
    failed = 0
    for name in sys.argv[1:]:
        sim_dir = os.path.join(OUT_DIR, name)
        if not glob.glob(os.path.join(sim_dir, 'tracked_particles_species0proc*.csv')):
            continue
        save = os.path.join(ML_DIR, stamp, name)
        print(f'classification of {name}: figures in {save}', flush=True)
        t = time.time()
        res = subprocess.run([sys.executable, CLASSIFIER, sim_dir, '--save', save],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in res.stdout.splitlines():
            if 'findfont' not in line:  # missing Times New Roman font, harmless
                print(f'[ml] {line}', flush=True)
        print(f'classification of {name} done in {time.time() - t:.0f}s (exit code {res.returncode})', flush=True)
        failed += res.returncode != 0
    sys.exit(1 if failed else 0)


if __name__ == '__main__':
    main()
