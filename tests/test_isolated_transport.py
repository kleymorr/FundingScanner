import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from aiohttp import web

spec=importlib.util.spec_from_file_location('isolated_transport',Path(__file__).resolve().parent.parent/'scripts/check_ws_quotes.py')
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)


class IsolatedTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self,handler,seconds=.08):
        app=web.Application();app.router.add_get('/ws',handler)
        runner=web.AppRunner(app,shutdown_timeout=.1);await runner.setup()
        site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
        try:
            with tempfile.TemporaryDirectory() as temporary:
                directory=Path(temporary)/'check'
                result=await module.run(seconds,directory,url=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws')
                rows=[json.loads(line) for line in (directory/'events.jsonl').read_text().splitlines()]
                return result,rows
        finally:await runner.cleanup()

    async def test_disconnect_keeps_events_and_window_counts_without_market_payload(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            await ws.send_str('SYNTHETIC_PRIVATE_FRAME');await ws.send_str('second')
            await ws.close(code=1012,message=b'maintenance');return ws
        result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'disconnected')
        self.assertEqual(result['text_messages'],2)
        self.assertEqual(sum(r['payload']['count'] for r in rows if r['source']=='receive_window'),2)
        self.assertNotIn('SYNTHETIC_PRIVATE_FRAME',json.dumps(rows))
        self.assertEqual(result['database_connections'],0)
        self.assertEqual(result['automatic_reconnects'],0)
        close=next(r['payload'] for r in rows if r['source']=='ws_close_event')
        self.assertEqual(close['peer_close_code'],1012)

    async def test_hard_deadline_closes_quiet_connection(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'deadline_reached')
        self.assertLess(result['elapsed_seconds'],1)
        self.assertEqual(result['text_messages'],0)
        self.assertTrue(any(r['source']=='ws_handshake_trace' for r in rows))


if __name__=='__main__':unittest.main()
