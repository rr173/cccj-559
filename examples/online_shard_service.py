#!/usr/bin/env python3
"""Example HTTP key/value service using :class:`diskcache.OnlineFanoutCache`.

Run two independent instances against the same directory, for example::

    python examples/online_shard_service.py \\
        --directory /tmp/shared-grid-cache --port 18081 --shards 2

    python examples/online_shard_service.py \\
        --directory /tmp/shared-grid-cache --port 18082 --shards 2

Then switch the shared layout from another process or either service::

    curl -X POST http://127.0.0.1:18081/admin/switch \\
        -H 'Content-Type: application/json' -d '{"shards": 4}'

    curl -X POST http://127.0.0.1:18082/admin/switch \\
        -H 'Content-Type: application/json' -d '{"shards": 2}'

All ordinary ``/cache`` requests are coordinated by the online layout layer.
Requests made while a switch is in progress wait for the barrier instead of
reading a partially migrated layout.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

REPOSITORY_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPOSITORY_ROOT not in sys.path:
    sys.path.insert(0, REPOSITORY_ROOT)

from diskcache import OnlineFanoutCache  # noqa: E402


class OnlineCacheService:
    """Small JSON service around :class:`OnlineFanoutCache`."""

    def __init__(self, directory: str, shards: int, timeout: float):
        self.cache = OnlineFanoutCache(
            directory,
            shards=shards,
            timeout=timeout,
            retry_seconds=60.0,
        )
        self.started_at = time.time()
        self.request_count = 0
        self._count_lock = threading.Lock()

    def count_request(self) -> int:
        with self._count_lock:
            self.request_count += 1
            return self.request_count

    def health(self) -> dict:
        return {
            'ok': True,
            'pid': os.getpid(),
            'directory': self.cache.directory,
            'shards': self.cache.shards,
            'generation': self.cache.generation,
            'uptime_seconds': time.time() - self.started_at,
            'requests': self.request_count,
        }

    def layout(self) -> dict:
        return self.cache.layout_info()

    def get(self, key: str) -> dict:
        value = self.cache.get(key, default=__MISSING__, retry=True)
        if value is __MISSING__:
            return {'found': False, 'key': key}
        return {'found': True, 'key': key, 'value': value}

    def put(self, payload: dict) -> dict:
        key = payload['key']
        value = payload.get('value')
        expire = payload.get('expire')
        tag = payload.get('tag')
        if expire is not None:
            expire = float(expire)
        stored = self.cache.set(
            key,
            value,
            expire=expire,
            tag=tag,
            retry=True,
        )
        return {
            'ok': bool(stored),
            'key': key,
            'stored': bool(stored),
            'shards': self.cache.shards,
            'generation': self.cache.generation,
        }

    def delete(self, key: str) -> dict:
        deleted = self.cache.delete(key, retry=True)
        return {'ok': True, 'key': key, 'deleted': bool(deleted)}

    def switch(self, shards: int) -> dict:
        started = time.monotonic()

        def progress(phase: str, current: int, total: int, message: str) -> None:
            print(
                '[pid=%s] switch %s shards=%s %s current=%s total=%s elapsed=%.3f'
                % (os.getpid(), phase, shards, message, current, total,
                   time.monotonic() - started),
                flush=True,
            )

        meta = self.cache.switch_shards(int(shards), progress=progress)
        return {'ok': True, 'migration': meta, 'elapsed_seconds': time.monotonic() - started}

    def reload(self) -> dict:
        self.cache.reload()
        return self.health()


class _Missing:
    def __repr__(self) -> str:
        return '<missing>'


__MISSING__ = _Missing()


def make_handler(service: OnlineCacheService) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = 'OnlineShardCacheExample/1.0'

        def log_message(self, fmt: str, *args: object) -> None:
            # Keep stdout focused on migration events; errors are still printed
            # by the default handler when send_error is used.
            if self.command != 'GET':
                sys.stderr.write(
                    '[%s] %s\n' % (self.log_date_time_string(), fmt % args)
                )

        def _send_json(self, status: int, payload: object) -> None:
            body = json.dumps(payload, default=str, ensure_ascii=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict:
            length = int(self.headers.get('Content-Length', '0') or '0')
            raw = self.rfile.read(length) if length else b'{}'
            try:
                payload = json.loads(raw.decode('utf-8') or '{}')
            except json.JSONDecodeError as error:
                raise ValueError('invalid JSON body: %s' % error) from error
            if not isinstance(payload, dict):
                raise ValueError('JSON request body must be an object')
            return payload

        def do_GET(self) -> None:  # noqa: N802 - stdlib API
            service.count_request()
            parsed = urlparse(self.path)
            try:
                if parsed.path == '/health':
                    self._send_json(200, service.health())
                    return
                if parsed.path == '/layout':
                    self._send_json(200, service.layout())
                    return
                if parsed.path == '/cache':
                    query = parse_qs(parsed.query)
                    key = query.get('key', [''])[0]
                    if not key:
                        self._send_json(400, {'ok': False, 'error': 'missing key'})
                        return
                    self._send_json(200, service.get(key))
                    return
                self._send_json(404, {'ok': False, 'error': 'not found'})
            except Exception as error:  # noqa: BLE001 - example boundary
                self._send_json(500, {'ok': False, 'error': '%s: %s' % (type(error).__name__, error)})

        def do_PUT(self) -> None:  # noqa: N802
            service.count_request()
            try:
                payload = self._read_json()
                self._send_json(200, service.put(payload))
            except Exception as error:  # noqa: BLE001
                self._send_json(400 if isinstance(error, ValueError) else 500,
                                {'ok': False, 'error': '%s: %s' % (type(error).__name__, error)})

        def do_POST(self) -> None:  # noqa: N802
            service.count_request()
            parsed = urlparse(self.path)
            try:
                if parsed.path == '/cache':
                    payload = self._read_json()
                    self._send_json(200, service.put(payload))
                    return
                if parsed.path == '/admin/switch':
                    payload = self._read_json()
                    shards = int(payload.get('shards', 0))
                    if shards < 1:
                        self._send_json(400, {'ok': False, 'error': 'shards must be >= 1'})
                        return
                    self._send_json(200, service.switch(shards))
                    return
                if parsed.path == '/admin/reload':
                    self._send_json(200, service.reload())
                    return
                self._send_json(404, {'ok': False, 'error': 'not found'})
            except Exception as error:  # noqa: BLE001
                self._send_json(500, {'ok': False, 'error': '%s: %s' % (type(error).__name__, error)})

        def do_DELETE(self) -> None:  # noqa: N802
            service.count_request()
            parsed = urlparse(self.path)
            try:
                if parsed.path != '/cache':
                    self._send_json(404, {'ok': False, 'error': 'not found'})
                    return
                key = parse_qs(parsed.query).get('key', [''])[0]
                if not key:
                    self._send_json(400, {'ok': False, 'error': 'missing key'})
                    return
                self._send_json(200, service.delete(key))
            except Exception as error:  # noqa: BLE001
                self._send_json(500, {'ok': False, 'error': '%s: %s' % (type(error).__name__, error)})

    return Handler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Online DiskCache shard service example')
    parser.add_argument('--directory', required=True, help='shared cache directory')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--shards', type=int, default=2)
    parser.add_argument('--timeout', type=float, default=30.0)
    args = parser.parse_args(argv)

    service = OnlineCacheService(args.directory, args.shards, args.timeout)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(service))
    print(
        'online cache service pid=%s listening on http://%s:%s directory=%s shards=%s generation=%s'
        % (os.getpid(), args.host, args.port, args.directory,
           service.cache.shards, service.cache.generation),
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
        service.cache.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
