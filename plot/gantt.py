#!/usr/bin/env python3
"""Gantt chart of a DAG run, from the Airflow 3 REST API.

One row per task (one per map index for mapped tasks). Sensors in reschedule mode run once per
poke: each poke is drawn as a separate bar, from the task's event log (running ->
up_for_reschedule / final state). Tasks still running are drawn up to now.

usage: plot/gantt.py [--run RUN_ID] [--dag pic] [--url http://127.0.0.1:8080] [-o FILE.pdf]
The credentials are taken from AIRFLOW_USER / AIRFLOW_PASSWORD (default: admin / admin).
"""
import argparse
import datetime as dt
import json
import os
from collections import defaultdict
from urllib.parse import quote

import matplotlib.pyplot as plt
import requests

END_EVENTS = {'up_for_reschedule', 'success', 'failed', 'skipped', 'upstream_failed',
              'up_for_retry', 'removed'}


def parse_time(s):
    return dt.datetime.fromisoformat(s.replace('Z', '+00:00')) if s else None


class Airflow:
    def __init__(self, url, user, password):
        self.url = url.rstrip('/')
        r = requests.post(f'{self.url}/auth/token', json={'username': user, 'password': password})
        r.raise_for_status()
        self.session = requests.Session()
        self.session.headers['Authorization'] = f'Bearer {r.json()["access_token"]}'

    def get(self, path, **params):
        r = self.session.get(f'{self.url}/api/v2{path}', params=params)
        r.raise_for_status()
        return r.json()

    def get_all(self, path, key, **params):
        items, offset = [], 0
        while True:
            page = self.get(path, limit=100, offset=offset, **params)
            items += page[key]
            offset += len(page[key])
            if not page[key] or offset >= page['total_entries']:
                return items


def fetch(af, dag_id, run_id):
    if run_id is None:
        run = af.get(f'/dags/{dag_id}/dagRuns', order_by='-start_date', limit=1)['dag_runs'][0]
        run_id = run['dag_run_id']
    else:
        run = af.get(f'/dags/{dag_id}/dagRuns/{quote(run_id, safe="")}')
    tis = af.get_all(f'/dags/{dag_id}/dagRuns/{quote(run_id, safe="")}/taskInstances', 'task_instances')
    events = af.get_all('/eventLogs', 'event_logs', dag_id=dag_id, run_id=run_id,
                        included_events=sorted(END_EVENTS | {'running'}), order_by='when')
    return {'run': run, 'task_instances': tis, 'event_logs': events}


def intervals(data):
    """{row label: [(start, end, still running)]}"""
    now = dt.datetime.now(dt.timezone.utc)
    rows = {}

    # pokes of reschedule-mode tasks, from the event log
    events = defaultdict(list)
    for e in data['event_logs']:
        events[(e['task_id'], e.get('map_index', -1))].append(e)
    pokes = {}
    for key, evs in events.items():
        if not any(e['event'] == 'up_for_reschedule' for e in evs):
            continue
        bars, start = [], None
        for e in sorted(evs, key=lambda e: e['when']):
            if e['event'] == 'running':
                start = parse_time(e['when'])
            elif start is not None:
                bars.append((start, parse_time(e['when']), False))
                start = None
        if start is not None:
            bars.append((start, now, True))
        pokes[key] = bars

    for ti in sorted(data['task_instances'], key=lambda t: (t['start_date'] or '~', t['task_id'], t['map_index'])):
        key = (ti['task_id'], ti['map_index'])
        label = ti['task_id'] if ti['map_index'] == -1 else f'{ti["task_id"]}[{ti["map_index"]}]'
        if key in pokes:
            rows[label] = pokes[key]
        elif ti['start_date']:
            end = parse_time(ti['end_date'])
            rows[label] = [(parse_time(ti['start_date']), end or now, end is None)]
        else:
            rows[label] = []  # not started yet
    return rows


def plot(data, rows, out):
    run = data['run']
    t0 = parse_time(run['start_date'])
    labels = list(rows)
    tasks = sorted({l.split('[')[0] for l in labels})
    colour = {t: f'C{i}' for i, t in enumerate(tasks)}

    fig, ax = plt.subplots(figsize=(7.5, 0.28125 * len(labels) + 0.9375))
    for y, label in enumerate(labels):
        c = colour[label.split('[')[0]]
        for start, end, running in rows[label]:
            s, w = (start - t0).total_seconds(), (end - start).total_seconds()
            ax.broken_barh([(s, max(w, 0.5))], (y - 0.35, 0.7), facecolor=c,
                           edgecolor='k', linewidth=0.5, hatch='//' if running else None)
    ax.set_yticks(range(len(labels)), labels)
    ax.invert_yaxis()
    ax.set_xlabel(f'time since the start of the run (s)')
    ax.grid(axis='x', alpha=0.4)
    fig.tight_layout()
    fig.savefig(out)
    print('wrote', out)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--url', default='http://127.0.0.1:8080')
    parser.add_argument('--dag', default='pic')
    parser.add_argument('--run', help='DAG run id (default: the latest run)')
    parser.add_argument('-o', '--out', help='output image (default: figures/gantt_<run>.pdf)')
    parser.add_argument('--json', help='also save the raw API data to this file')
    parser.add_argument('--from-json', help='plot from a file saved with --json, without the API')
    args = parser.parse_args()

    if args.from_json:
        with open(args.from_json) as f:
            data = json.load(f)
    else:
        af = Airflow(args.url, os.environ.get('AIRFLOW_USER', 'admin'),
                     os.environ.get('AIRFLOW_PASSWORD', 'admin'))
        data = fetch(af, args.dag, args.run)
    if args.json:
        with open(args.json, 'w') as f:
            json.dump(data, f, indent=1)

    out = args.out or os.path.join('figures', 'gantt_' + data['run']['dag_run_id'].replace(':', '-') + '.pdf')
    os.makedirs(os.path.dirname(out) or '.', exist_ok=True)
    plot(data, intervals(data), out)


if __name__ == '__main__':
    main()
