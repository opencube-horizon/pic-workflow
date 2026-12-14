#!/usr/bin/env python3
"""Automatic classification of electron trajectories.

x/y trajectories -> FFT magnitude of the displacement -> PCA -> k-means (cosine distance,
12 clusters) -> silhouette -> plots of the most typical trajectories of each cluster.

Input: the output directory of a PIC run with particle tracking, either sputniPIC (tracked
particle CSV files) or iPIC3D (test particles in HDF5); the format is detected. Figures are
shown on screen, or written as PNG with --save DIR.

Adapted from trajectory_clustering.m in https://github.com/smarkidis/trajectory_classification_plasma
"""
import argparse
import glob
import os
import re
import sys

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

NUM_CYCLES = 300      # first electrons exit the box after ~280 cycles
MIN_CYCLES = 10
NUM_PCA = 20          # PCA components kept as features
NUM_CLUSTERS = 12
PLOTTED_PARTICLES = 25

plt.rcParams.update({'font.family': 'serif', 'font.serif': ['Times New Roman', 'Times', 'DejaVu Serif']})


def subsample(n, max_particles):
    """Indices of at most max_particles particles, evenly spread over n."""
    return np.unique(np.linspace(0, n - 1, min(max_particles, n)).astype(int))


def read_sputnipic(data_dir, species=0, max_particles=40000):
    """Tracked particles of a sputniPIC run: one CSV file per MPI rank
    (tracked_particles_species<s>proc<rank>.csv), one row per cycle with x, y, z, u, v, w of each
    particle. The box size comes from sputniPICparameters.txt. Files can be read while the
    simulation is running: an incomplete last row is dropped."""
    with open(os.path.join(data_dir, 'sputniPICparameters.txt')) as f:
        text = f.read()
    Lx, Ly = (float(re.search(rf'{k}-Length\s*=\s*([\d.eE+-]+)', text).group(1)) for k in 'xy')

    files = sorted(glob.glob(os.path.join(data_dir, f'tracked_particles_species{species}proc*.csv')),
                   key=lambda f: int(re.search(r'proc(\d+)\.csv$', f).group(1)))
    if not files:
        sys.exit(f'{data_dir}: no tracked particles for species {species}')
    arrays = []
    for fn in files:
        a = pd.read_csv(fn, header=None, skiprows=1, dtype=np.float64).to_numpy()
        arrays.append(a[~np.isnan(a).any(axis=1)])
    rows = min(len(a) for a in arrays)
    a = np.hstack([a[:rows] for a in arrays])
    x, y = a[:, 0::6], a[:, 1::6]
    keep = subsample(x.shape[1], max_particles)
    print(f'{data_dir}: sputniPIC, {rows} cycles, {len(keep)} of {x.shape[1]} tracked particles')
    return x[:, keep], y[:, keep], Lx, Ly


def read_ipic3d(data_dir, max_particles=40000):
    """Test particles of an iPIC3D run: settings.hdf and one proc<rank>.hdf per MPI rank.

    Particles are matched by ID across MPI ranks; at most max_particles are kept, evenly spread
    over the IDs. Particles missing at some cycle are dropped, and jumps across periodic
    boundaries are unwrapped."""
    import h5py
    with h5py.File(os.path.join(data_dir, 'settings.hdf'), 'r') as f:
        Lx, Ly = float(f['/collective/Lx'][()]), float(f['/collective/Ly'][()])
        group = f'/testparticles/species_{int(f["/collective/Ns"][()])}'
    files = sorted(glob.glob(os.path.join(data_dir, 'proc*.hdf')))
    with h5py.File(files[0], 'r') as f:
        cycles = sorted(f[group + '/ID'], key=lambda c: int(c.split('_')[1]))

    ids = []
    for fn in files:
        with h5py.File(fn, 'r') as f:
            ids.append(f[f'{group}/ID/{cycles[0]}'][:])
    ids = np.sort(np.concatenate(ids))
    ids = ids[subsample(len(ids), max_particles)]
    n = len(ids)

    x, y = (np.full((len(cycles), n), np.nan) for _ in range(2))
    for fn in files:
        with h5py.File(fn, 'r') as f:
            for t, c in enumerate(cycles):
                pid = f[f'{group}/ID/{c}'][:]
                j = np.minimum(np.searchsorted(ids, pid), n - 1)
                keep = ids[j] == pid
                x[t, j[keep]] = f[f'{group}/x/{c}'][:][keep]
                y[t, j[keep]] = f[f'{group}/y/{c}'][:][keep]

    complete = ~np.isnan(x).any(axis=0)
    x, y = x[:, complete], y[:, complete]
    for a, L in ((x, Lx), (y, Ly)):
        a[1:] -= L * np.cumsum(np.round(np.diff(a, axis=0) / L), axis=0)
    print(f'{data_dir}: iPIC3D, {len(cycles)} cycles, {x.shape[1]} of {n} particles present at every cycle')
    return x, y, Lx, Ly


def read_trajectories(data_dir, species, max_particles):
    if os.path.exists(os.path.join(data_dir, 'settings.hdf')):
        return read_ipic3d(data_dir, max_particles)
    if os.path.exists(os.path.join(data_dir, 'sputniPICparameters.txt')):
        return read_sputnipic(data_dir, species, max_particles)
    sys.exit(f'{data_dir}: neither a sputniPIC nor an iPIC3D output directory')


def pca(X):
    """Scores and explained variance (%) of each principal component."""
    Xc = X - X.mean(axis=0)
    _, S, Vt = np.linalg.svd(Xc, full_matrices=False)
    coefs = Vt.T
    coefs *= np.sign(coefs[np.abs(coefs).argmax(axis=0), range(coefs.shape[1])])
    var = S ** 2
    return Xc @ coefs, 100 * var / var.sum()


def unit_rows(X):
    return X / np.linalg.norm(X, axis=1, keepdims=True)


def kmeans_cosine(X, k, replicates, max_iter):
    """k-means with the cosine distance and k-means++ seeding; keeps the best of `replicates`
    runs. Returns 1-based labels."""
    Xn = unit_rows(X)
    n = len(Xn)
    best = None
    for rep in range(replicates):
        # k-means++ seeding
        C = [Xn[int(np.ceil(np.random.rand() * n)) - 1]]
        d = np.maximum(1 - Xn @ C[0], 0)
        for _ in range(1, k):
            edges = np.minimum(np.cumsum(d / d.sum()), 1)
            edges[-1] = 1
            C.append(Xn[np.searchsorted(edges, np.random.rand(), side='right')])
            d = np.minimum(d, np.maximum(1 - Xn @ C[-1], 0))
        C = np.array(C)

        labels = None
        for it in range(1, max_iter + 1):
            sim = Xn @ C.T
            new = sim.argmax(axis=1)
            if labels is not None and np.array_equal(new, labels):
                break
            labels = new
            dist = 1 - sim[np.arange(n), labels]
            for j in range(k):
                members = labels == j
                if not members.any():  # empty cluster: restart from the farthest point
                    far = dist.argmax()
                    labels[far], dist[far] = j, 0
                    members = labels == j
                C[j] = Xn[members].mean(axis=0)
            C = unit_rows(C)

        total = (1 - (Xn @ C.T)[np.arange(n), labels]).sum()
        if best is None or total < best[0]:
            best = (total, labels.copy(), rep + 1, it)

    total, labels, rep, it = best
    print(f'k-means: total distance {total:g} (replicate {rep}, {it} iterations)')
    return labels + 1


def silhouette_cosine(X, idx):
    """Silhouette with the cosine distance, in O(N k) using the per-cluster vector sums."""
    Xn = unit_rows(X)
    ids = np.unique(idx)
    sums = np.array([Xn[idx == c].sum(axis=0) for c in ids])
    counts = np.array([(idx == c).sum() for c in ids])
    dots = Xn @ sums.T
    own = np.searchsorted(ids, idx)
    rows = np.arange(len(Xn))
    n_own = counts[own]
    with np.errstate(invalid='ignore', divide='ignore'):
        a = (n_own - dots[rows, own]) / (n_own - 1)
        b_all = 1 - dots / counts
    b_all[rows, own] = np.inf
    b = b_all.min(axis=1)
    s = (b - a) / np.maximum(a, b)
    s[n_own == 1] = 0
    return s


def plot_silhouette(s, idx):
    fig, ax = plt.subplots()
    y = 0
    ticks = []
    for c in np.unique(idx):
        v = np.sort(s[idx == c])
        ax.barh(np.arange(y, y + len(v)), v, height=1, color='C0', lw=0)
        ticks.append((y + len(v) / 2, str(c)))
        y += len(v) + 50
    ax.set_yticks(*zip(*ticks))
    ax.invert_yaxis()
    ax.set_xlabel('Silhouette Value')
    ax.set_ylabel('Cluster')
    return fig


def style(ax, fontsize):
    ax.grid(True)
    for item in [ax.title, ax.xaxis.label, ax.yaxis.label] + ax.get_xticklabels() + ax.get_yticklabels():
        item.set_fontsize(fontsize)


def spectrum(a):
    """Normalised FFT magnitude of the normalised displacement, per column."""
    a = a - a[0]
    a = a / np.abs(a).max(axis=0)
    a = np.abs(np.fft.fft(a, axis=0) / len(a))
    return a / a.max(axis=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('data_dir', help='output directory of the PIC run')
    parser.add_argument('--species', type=int, default=0,
                        help='sputniPIC: species of the tracked particles (default 0, electrons)')
    parser.add_argument('--particles', type=int, default=40000,
                        help='maximum number of particles to classify (default 40000)')
    parser.add_argument('--save', metavar='DIR', help='write the figures to DIR as PNG')
    args = parser.parse_args()

    x, y, Lx, Ly = read_trajectories(args.data_dir, args.species, args.particles)
    num_particles = x.shape[1]
    if len(x) < MIN_CYCLES:
        sys.exit(f'only {len(x)} cycles available, at least {MIN_CYCLES} are needed')
    cycles = min(NUM_CYCLES, len(x))
    x, y = x[:cycles], y[:cycles]
    print(f'{num_particles} particles, {cycles} cycles')

    # features: first half of the x and y spectra, reduced with PCA
    modes = cycles // 2
    spectra = np.vstack([spectrum(x)[:modes], spectrum(y)[:modes]])
    score, explained = pca(spectra.T)
    features = score[:, :NUM_PCA]
    print(f'PCA: {NUM_PCA} components explain {explained[:NUM_PCA].sum():.2f}% of the variance')

    np.random.seed(12)
    idx = kmeans_cosine(features, NUM_CLUSTERS, replicates=50, max_iter=1000)

    figs = {}
    counts = np.bincount(idx, minlength=NUM_CLUSTERS + 1)[1:]
    order = np.argsort(-counts, kind='stable') + 1  # cluster IDs by decreasing size
    print('cluster sizes:', counts)

    fig, ax = plt.subplots()
    ax.bar(np.arange(1, NUM_CLUSTERS + 1), counts, width=1, edgecolor='k')
    ax.set_xlabel('Cluster ID')
    ax.set_ylabel('# Samples')
    style(ax, 16)
    figs['cluster_sizes'] = fig

    silh = silhouette_cosine(features, idx)
    print(f'silhouette: mean {silh.mean():.3f}, {(silh < 0).sum()} badly classified particles')
    figs['silhouette'] = plot_silhouette(silh, idx)

    # most typical trajectories of each class, by decreasing class size: lower the silhouette
    # threshold until enough particles are selected
    thresholds = [0.99, 0.98, 0.97, 0.96, 0.95, 0.94, 0.93, 0.92, 0.91, 0.90,
                  0.85, 0.80, 0.75, 0.70, 0.65, 0.60, 0.55]
    fig, axes = plt.subplots(4, 3, figsize=(12, 7), squeeze=False)
    for i, (c, ax) in enumerate(zip(order, axes.flat), start=1):
        members = idx == c
        smax = silh[members].max()
        for t in thresholds:
            sel = members & (silh > t * smax)
            if sel.sum() >= PLOTTED_PARTICLES:
                break
        ax.plot(x[:, sel][:, :PLOTTED_PARTICLES], y[:, sel][:, :PLOTTED_PARTICLES], '.', ms=3)
        ax.set_title(f'{i} - {counts[c - 1] / num_particles * 100:3.1f}%')
        ax.set_xlabel('x (d$_i$)')
        ax.set_ylabel('y (d$_i$)')
        ax.axis([0.3 * Lx, 0.7 * Lx, 0.4 * Ly, 0.6 * Ly])
        style(ax, 16)
    fig.tight_layout()
    figs['classes'] = fig

    # two clusters in larger figures
    for c, count in ((4, 20), (3, PLOTTED_PARTICLES)):
        fig, ax = plt.subplots()
        sel = (idx == c) & (silh > 0.13)
        ax.plot(x[:, sel][:, :count], y[:, sel][:, :count], '.', ms=3)
        ax.set_xlabel('x')
        ax.set_ylabel('y')
        ax.axis([0.3 * Lx, 0.7 * Lx, 0.45 * Ly, 0.55 * Ly])
        style(ax, 18)
        figs[f'cluster{c}'] = fig

    if args.save:
        os.makedirs(args.save, exist_ok=True)
        for name, fig in figs.items():
            fig.savefig(os.path.join(args.save, f'{name}.png'), dpi=150, bbox_inches='tight')
        print('figures written to', args.save)
    if plt.get_backend().lower() != 'agg':
        plt.show()


if __name__ == '__main__':
    main()
