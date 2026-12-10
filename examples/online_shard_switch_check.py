#!/usr/bin/env python3
"""Acceptance check for two independent online-shard service instances.

This script starts two copies of ``examples/online_shard_service.py`` against
one directory, runs concurrent JSON read/write workers against both, and asks
one service to switch 2 -> 4 shards and the other to switch 4 -> 2 while the
traffic is running.  It then verifies:

* every seeded key and every worker-confirmed write is still readable;
* both independent instances return the same value after the final switch;
* no HTTP request or worker operation was recorded as an unexpected error;
* the published layout generations are 2 (four shards) and then 3 (two shards).

Example:

    python examples/online_shard_switch_check.py --duration 12 --seed-count 240
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

EXAMPLE_DIR = os.path.dirname(os.path.abspath(__file__))
SERVICE_SCRIPT = os.path.join(EXAMPLE_DIR, 'online_shard_service.py')
REPOSITORY_ROOT = os.path.dirname(EXAMPLE_DIR)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return int(sock.getsockname()[1])


def http_request(
    method: str,
    url: str,
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 120.0,
) -> Tuple[int, Dict[str, Any]]:
    data = None
    headers = {'Accept': 'application/json'}
    if payload is not None:
        data = json.dumps(payload, default=str).encode('utf-8')
        headers['Content-Type'] = 'application/json'
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode('utf-8')
            status = response.status
    except urllib.error.HTTPError as error:
        raw = error.read().decode('utf-8', errors='replace')
        status = error.code
    try:
        body = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        body = {'raw': raw}
    return status, body


def wait_for_health(base_url: str, process: subprocess.Popen, log_path: str) -> Dict[str, Any]:
    deadline = time.monotonic() + 25.0
    last_error = ''
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                'service exited early with code %s; log: %s' % (process.returncode, log_path)
            )
        try:
            status, body = http_request('GET', base_url + '/health', timeout=2.0)
            if status == 200 and body.get('ok'):
                return body
            last_error = 'status=%s body=%s' % (status, body)
        except Exception as error:  # noqa: BLE001
            last_error = '%s: %s' % (type(error).__name__, error)
        time.sleep(0.25)
    raise RuntimeError('service did not become healthy: %s' % last_error)


class Loader(threading.Thread):
    def __init__(
        self,
        worker_name: str,
        base_url: str,
        stop_event: threading.Event,
        seed_keys: List[str],
        seed_values: Dict[str, Any],
    ):
        super().__init__(name='loader-%s' % worker_name, daemon=True)
        self.worker_name = worker_name
        self.base_url = base_url
        self.stop_event = stop_event
        self.seed_keys = seed_keys
        self.seed_values = seed_values
        self.confirmed: Dict[str, Any] = {}
        self.errors: List[str] = []
        self.mismatches: List[str] = []
        self.puts = 0
        self.gets = 0
        self.seed_reads = 0
        self.layout_samples: List[Dict[str, Any]] = []

    def _get(self, key: str) -> Dict[str, Any]:
        status, body = http_request(
            'GET', '%s/cache?key=%s' % (self.base_url, urllib.parse.quote(key, safe='')),
            timeout=120.0,
        )
        self.gets += 1
        if status != 200 or not body.get('found'):
            raise RuntimeError('GET %s failed status=%s body=%r' % (key, status, body))
        return body['value']

    def _put(self, key: str, value: Any) -> None:
        status, body = http_request(
            'PUT', self.base_url + '/cache', {'key': key, 'value': value}, timeout=120.0
        )
        self.puts += 1
        if status != 200 or not body.get('stored'):
            raise RuntimeError('PUT %s failed status=%s body=%r' % (key, status, body))

    def run(self) -> None:
        sequence = 0
        try:
            while not self.stop_event.is_set():
                key = 'worker-%s-key-%05d' % (self.worker_name, sequence)
                # Most values are inline/small; every tenth is >32 KiB so the
                # migration also exercises Disk value files.
                pad_size = 52000 if sequence % 10 == 0 else 120 + (sequence % 700)
                value = {
                    'worker': self.worker_name,
                    'seq': sequence,
                    'marker': 'online-shard-check',
                    'pad': ('W%05d-' % sequence) + ('w' * pad_size),
                }
                self._put(key, value)
                self.confirmed[key] = value

                observed = self._get(key)
                if observed != value:
                    self.mismatches.append(
                        'owned key %s mismatch: expected=%r observed=%r'
                        % (key, value, observed)
                    )

                seed_key = self.seed_keys[sequence % len(self.seed_keys)]
                seed_observed = self._get(seed_key)
                self.seed_reads += 1
                if seed_observed != self.seed_values[seed_key]:
                    self.mismatches.append(
                        'seed key %s mismatch from worker %s' % (seed_key, self.worker_name)
                    )

                if sequence % 25 == 0:
                    _, health = http_request('GET', self.base_url + '/health', timeout=10.0)
                    self.layout_samples.append(
                        {
                            'seq': sequence,
                            'shards': health.get('shards'),
                            'generation': health.get('generation'),
                        }
                    )
                sequence += 1
        except Exception as error:  # noqa: BLE001 - report to main
            self.errors.append('%s: %s' % (type(error).__name__, error))


def terminate_process(process: subprocess.Popen, log_handle: Any) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
    try:
        log_handle.close()
    except OSError:
        pass


def tail_log(path: str, lines: int = 80) -> str:
    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as reader:
            data = reader.readlines()
        return ''.join(data[-lines:])
    except OSError as error:
        return 'cannot read log %s: %s' % (path, error)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--duration', type=float, default=14.0)
    parser.add_argument('--switch-at', type=float, default=2.5)
    parser.add_argument('--switch-back-at', type=float, default=8.0)
    parser.add_argument('--seed-count', type=int, default=240)
    parser.add_argument('--clients', type=int, default=2,
                        help='concurrent loader threads per service instance')
    parser.add_argument('--keep', action='store_true', help='keep temporary run directory')
    args = parser.parse_args()

    run_dir = tempfile.mkdtemp(prefix='online-shard-http-')
    cache_dir = os.path.join(run_dir, 'shared-cache')
    os.makedirs(cache_dir, exist_ok=True)
    port_a = free_port()
    port_b = free_port()
    base_a = 'http://127.0.0.1:%d' % port_a
    base_b = 'http://127.0.0.1:%d' % port_b
    log_a = os.path.join(run_dir, 'service-a.log')
    log_b = os.path.join(run_dir, 'service-b.log')

    print('run directory:', run_dir)
    print('starting service A:', base_a)
    print('starting service B:', base_b)

    log_handle_a = open(log_a, 'w', encoding='utf-8')
    log_handle_b = open(log_b, 'w', encoding='utf-8')
    command = [
        sys.executable,
        SERVICE_SCRIPT,
        '--directory', cache_dir,
        '--host', '127.0.0.1',
        '--timeout', '30',
        '--shards', '2',
    ]
    process_a = subprocess.Popen(command + ['--port', str(port_a)], stdout=log_handle_a,
                                 stderr=subprocess.STDOUT, cwd=REPOSITORY_ROOT)
    process_b = subprocess.Popen(command + ['--port', str(port_b)], stdout=log_handle_b,
                                 stderr=subprocess.STDOUT, cwd=REPOSITORY_ROOT)

    failures: List[str] = []
    loaders: List[Loader] = []
    stop_event = threading.Event()
    switch_result_a: Optional[Dict[str, Any]] = None
    switch_result_b: Optional[Dict[str, Any]] = None

    try:
        health_a = wait_for_health(base_a, process_a, log_a)
        health_b = wait_for_health(base_b, process_b, log_b)
        print('health A:', health_a)
        print('health B:', health_b)
        if health_a.get('shards') != 2 or health_b.get('shards') != 2:
            failures.append('initial services are not both on 2 shards')

        print('seeding %d keys through service A...' % args.seed_count)
        seed_keys: List[str] = []
        seed_values: Dict[str, Any] = {}
        for i in range(args.seed_count):
            key = 'seed-%04d' % i
            value = {
                'kind': 'pre-switch-confirmed',
                'i': i,
                'text': 'S' * (42000 if i % 13 == 0 else 80 + (i % 400)),
                'numbers': list(range(i % 25)),
                'same_local_rowid_probe': i % 7,
            }
            status, body = http_request('PUT', base_a + '/cache', {'key': key, 'value': value})
            if status != 200 or not body.get('stored'):
                failures.append('seed PUT %s failed: %s %r' % (key, status, body))
                break
            seed_keys.append(key)
            seed_values[key] = value

        loaders = []
        for service_index, base in enumerate((base_a, base_b)):
            for client_index in range(args.clients):
                worker_name = 's%d-c%d' % (service_index, client_index)
                loaders.append(
                    Loader(worker_name, base, stop_event, seed_keys, seed_values)
                )
        for loader in loaders:
            loader.start()
        load_started = time.monotonic()

        time.sleep(max(0.0, args.switch_at - (time.monotonic() - load_started)))
        print('switching 2 -> 4 through service A...')
        started = time.monotonic()
        status, switch_result_a = http_request(
            'POST', base_a + '/admin/switch', {'shards': 4}, timeout=180.0
        )
        print('2->4 response status=%s elapsed=%.3fs body=%s'
              % (status, time.monotonic() - started, json.dumps(switch_result_a, sort_keys=True)))
        if status != 200 or not switch_result_a.get('ok'):
            failures.append('2->4 switch failed: status=%s body=%r' % (status, switch_result_a))
        elif switch_result_a['migration']['shards'] != 4:
            failures.append('2->4 metadata shards=%r' % switch_result_a['migration'].get('shards'))

        elapsed = time.monotonic() - load_started
        wait = max(0.0, args.switch_back_at - elapsed)
        time.sleep(wait)
        print('switching 4 -> 2 through service B...')
        started = time.monotonic()
        status, switch_result_b = http_request(
            'POST', base_b + '/admin/switch', {'shards': 2}, timeout=180.0
        )
        print('4->2 response status=%s elapsed=%.3fs body=%s'
              % (status, time.monotonic() - started, json.dumps(switch_result_b, sort_keys=True)))
        if status != 200 or not switch_result_b.get('ok'):
            failures.append('4->2 switch failed: status=%s body=%r' % (status, switch_result_b))
        elif switch_result_b['migration']['shards'] != 2:
            failures.append('4->2 metadata shards=%r' % switch_result_b['migration'].get('shards'))

        remaining = args.duration - (time.monotonic() - load_started)
        if remaining > 0:
            time.sleep(remaining)
        stop_event.set()
        for loader in loaders:
            loader.join(timeout=90.0)
            if loader.is_alive():
                failures.append('loader %s did not stop' % loader.worker_name)

        print('\n--- loader reports ---')
        for loader in loaders:
            print(
                'worker=%s puts=%d gets=%d seed_reads=%d confirmed=%d errors=%d mismatches=%d'
                % (loader.worker_name, loader.puts, loader.gets, loader.seed_reads,
                   len(loader.confirmed), len(loader.errors), len(loader.mismatches))
            )
            if loader.layout_samples:
                print('  layout samples first=%s last=%s'
                      % (loader.layout_samples[:2], loader.layout_samples[-2:]))
            for error in loader.errors[:10]:
                failures.append('worker %s error: %s' % (loader.worker_name, error))
            for mismatch in loader.mismatches[:10]:
                failures.append('worker %s mismatch: %s' % (loader.worker_name, mismatch))

        print('\n--- final cross-instance verification ---')
        health_a = wait_for_health(base_a, process_a, log_a)
        health_b = wait_for_health(base_b, process_b, log_b)
        print('final health A:', health_a)
        print('final health B:', health_b)
        if health_a.get('shards') != 2 or health_b.get('shards') != 2:
            failures.append('final shard counts are A=%r B=%r' % (health_a.get('shards'), health_b.get('shards')))
        if health_a.get('generation') != 3 or health_b.get('generation') != 3:
            failures.append('final generations are A=%r B=%r (expected 3)'
                            % (health_a.get('generation'), health_b.get('generation')))

        print('verifying %d seed keys on both instances...' % len(seed_keys))
        for key in seed_keys:
            expected = seed_values[key]
            for label, base in (('A', base_a), ('B', base_b)):
                status, body = http_request(
                    'GET', '%s/cache?key=%s' % (base, urllib.parse.quote(key, safe='')),
                    timeout=30.0,
                )
                if status != 200 or not body.get('found') or body.get('value') != expected:
                    failures.append('final seed %s on %s failed status=%s body=%r'
                                     % (key, label, status, body))

        total_confirmed = sum(len(loader.confirmed) for loader in loaders)
        print('verifying %d worker-confirmed keys on both instances...' % total_confirmed)
        checked = 0
        for loader in loaders:
            for key, expected in loader.confirmed.items():
                for label, base in (('A', base_a), ('B', base_b)):
                    status, body = http_request(
                        'GET', '%s/cache?key=%s' % (base, urllib.parse.quote(key, safe='')),
                        timeout=30.0,
                    )
                    checked += 1
                    if status != 200 or not body.get('found') or body.get('value') != expected:
                        failures.append(
                            'final worker key %s (owner %s) on %s failed status=%s body=%r'
                            % (key, loader.worker_name, label, status, body)
                        )

        if failures:
            print('\nFAILURES (%d):' % len(failures))
            for failure in failures[:50]:
                print(' -', failure)
            print('\n--- service A log tail ---')
            print(tail_log(log_a))
            print('\n--- service B log tail ---')
            print(tail_log(log_b))
            return 1

        print('\nACCEPTANCE PASSED')
        print('seed keys:', len(seed_keys))
        print('worker-confirmed keys:', total_confirmed, 'cross-instance reads:', checked)
        print('run directory retained:', run_dir if args.keep else run_dir)
        return 0
    finally:
        stop_event.set()
        for loader in loaders:
            loader.join(timeout=5.0)
        terminate_process(process_a, log_handle_a)
        terminate_process(process_b, log_handle_b)
        if args.keep:
            print('logs and cache retained in:', run_dir)


if __name__ == '__main__':
    raise SystemExit(main())
