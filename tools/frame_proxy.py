#!/usr/bin/env python3
"""Owned TCP frame proxies for physical peer-link faults (no root/firewall changes).

Each route is one fixed peer destination. The source node uses localhost route
ports for peers; client/admin traffic still goes directly to the real node.
Faults affect complete big-endian length-prefixed frames, never corrupt bytes.
The Unix control socket lives inside the dedicated campaign directory.
"""
import argparse
import asyncio
import json
from pathlib import Path
import random
import struct
import time

MAX_FRAME = 512 << 20


class Proxy:
    def __init__(self, seed):
        self.rng = random.Random(seed)
        self.rules = {}
        self.stats = {}
        self.changed = []

    def command(self, command):
        if 'rules' in command:
            for target, rule in command['rules'].items():
                if target not in self.stats:
                    raise ValueError('unknown fixed route')
                if set(rule) - {'blocked', 'delay_ms', 'drop_permille', 'dup_permille'}:
                    raise ValueError('unknown fault')
                for name in ['delay_ms', 'drop_permille', 'dup_permille']:
                    if not 0 <= rule.get(name, 0) <= (5000 if name == 'delay_ms' else 1000):
                        raise ValueError('invalid fault range')
            self.rules = command['rules']
            self.changed.append(dict(at=time.time(), rules=self.rules))
        return dict(rules=self.rules, stats=self.stats, changed=self.changed)

    async def relay(self, reader, writer, target):
        stat = self.stats[target]
        try:
            upstream, sink = await asyncio.open_connection(*stat['destination'])
        except OSError:
            stat['connect_errors'] += 1
            writer.close()
            await writer.wait_closed()
            return
        stat['connections'] += 1
        try:
            while True:
                header = await reader.readexactly(4)
                length = struct.unpack('!I', header)[0]
                if length > MAX_FRAME:
                    raise ValueError('oversized frame')
                payload = await reader.readexactly(length)
                stat['received'] += 1
                rule = self.rules.get(target, {})
                if rule.get('delay_ms', 0):
                    await asyncio.sleep(rule['delay_ms'] / 1000)
                    stat['delayed'] += 1
                    rule = self.rules.get(target, {})
                if rule.get('blocked') or self.rng.randrange(1000) < rule.get('drop_permille', 0):
                    stat['dropped'] += 1
                    continue
                sink.write(header + payload)
                stat['forwarded'] += 1
                stat['bytes'] += length + 4
                if self.rng.randrange(1000) < rule.get('dup_permille', 0):
                    sink.write(header + payload)
                    stat['duplicated'] += 1
                await sink.drain()
        except (asyncio.IncompleteReadError, ConnectionError, OSError, ValueError):
            stat['disconnects'] += 1
        finally:
            sink.close()
            writer.close()
            await asyncio.gather(sink.wait_closed(), writer.wait_closed(), return_exceptions=True)

    async def control(self, reader, writer):
        try:
            command = json.loads(await reader.readline())
            result = self.command(command)
        except Exception as error:
            result = dict(error=str(error))
        writer.write(json.dumps(result).encode() + b'\n')
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async def serve(self, routes, socket):
        if len(str(socket).encode()) > 103:
            raise ValueError('Unix control socket path exceeds the portable 103-byte limit')
        if socket.exists():
            raise RuntimeError('control socket already exists; use a new owned directory')
        socket.parent.mkdir(parents=True, exist_ok=True)
        servers = []
        for route in routes:
            target, port, host, dest = route.split(':')
            self.stats[target] = dict(destination=[host, int(dest)], received=0, forwarded=0, dropped=0, delayed=0, duplicated=0, bytes=0, connections=0, connect_errors=0, disconnects=0)
            servers.append(await asyncio.start_server(lambda r, w, t=target: self.relay(r, w, t), '127.0.0.1', int(port)))
        servers.append(await asyncio.start_unix_server(self.control, path=socket))
        try:
            await asyncio.gather(*(s.serve_forever() for s in servers))
        finally:
            for server in servers:
                server.close()
            socket.unlink(missing_ok=True)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--socket', required=True, type=Path)
    parser.add_argument('--route', action='append', default=[])
    parser.add_argument('--seed', type=int, default=4411)
    parser.add_argument('--command', help='Send one JSON control command instead of serving')
    args = parser.parse_args()
    if args.command is not None:
        reader, writer = await asyncio.open_unix_connection(args.socket)
        writer.write(args.command.encode() + b'\n')
        await writer.drain()
        result = json.loads(await reader.readline())
        writer.close()
        await writer.wait_closed()
        print(json.dumps(result))
        if 'error' in result:
            raise SystemExit(1)
    else:
        await Proxy(args.seed).serve(args.route, args.socket)


if __name__ == '__main__':
    asyncio.run(main())
