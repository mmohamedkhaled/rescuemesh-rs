import asyncio
import json
from pathlib import Path
import struct
import tempfile
import unittest

from frame_proxy import Proxy


class FrameProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_fragmentation_drop_duplicate_and_healing_preserve_frames(self):
        received = []
        async def destination(reader, writer):
            try:
                while True:
                    n, = struct.unpack('!I', await reader.readexactly(4))
                    received.append(await reader.readexactly(n))
            except asyncio.IncompleteReadError:
                writer.close()
                await writer.wait_closed()
        server = await asyncio.start_server(destination, '127.0.0.1', 0)
        host, port = server.sockets[0].getsockname()
        proxy = Proxy(17)
        proxy.stats['2'] = dict(destination=[host, port], received=0, forwarded=0, dropped=0, delayed=0, duplicated=0, bytes=0, connections=0, connect_errors=0, disconnects=0)
        ingress = await asyncio.start_server(lambda r, w: proxy.relay(r, w, '2'), '127.0.0.1', 0)
        reader, writer = await asyncio.open_connection(*ingress.sockets[0].getsockname())
        async def send(body):
            frame = struct.pack('!I', len(body))+body
            # Header and body fragmented arbitrarily across TCP writes.
            for byte in frame:
                writer.write(bytes([byte]))
                await writer.drain()
            await asyncio.sleep(.02)
        try:
            await send(b'first')
            proxy.command(dict(rules={'2':dict(blocked=True)}))
            await send(b'partitioned')
            self.assertEqual(received, [b'first'])
            proxy.command(dict(rules={'2':dict(dup_permille=1000)}))
            await send(b'twice')
            proxy.command(dict(rules={}))
            await send(b'healed')
            self.assertEqual(received, [b'first', b'twice', b'twice', b'healed'])
            self.assertEqual(proxy.stats['2']['dropped'], 1)
            self.assertEqual(proxy.stats['2']['duplicated'], 1)
        finally:
            writer.close()
            await writer.wait_closed()
            ingress.close()
            server.close()
            await ingress.wait_closed()
            await server.wait_closed()

    async def test_overlong_socket_is_rejected_before_binding_routes(self):
        with self.assertRaisesRegex(ValueError, '103-byte'):
            await Proxy(1).serve([], Path('/tmp/' + 'x'*104))

    async def test_rules_cannot_retarget_routes_or_accept_invalid_rates(self):
        proxy = Proxy(1)
        proxy.stats['2'] = {}
        for rule in [dict(rules={'9':{}}), dict(rules={'2':{'destination':'elsewhere'}}), dict(rules={'2':{'drop_permille':1001}})]:
            with self.assertRaises(ValueError):
                proxy.command(rule)
        self.assertEqual(proxy.rules, {})


if __name__ == '__main__':
    unittest.main()
