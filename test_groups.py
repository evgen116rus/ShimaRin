import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramRetryAfter

# В репозитории TOKEN пуст. Сетевой транспорт в каждом тесте заменён.
with patch("aiogram.client.bot.validate_token", return_value=True):
    import bot as app


class GroupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.send = AsyncMock()
        self.m = SimpleNamespace(chat=SimpleNamespace(id=1), from_user=SimpleNamespace(id=2),
                                 answer=AsyncMock())
        for mock in (
            patch.multiple(app, SETTINGS_FILE=str(Path(tmp.name) / "settings.json"),
                           ADMINS={2}, ALBUM_WAIT=0.02, POST_GAP=0, _send_lock=asyncio.Lock()),
            patch.object(app.bot.session, "make_request", self.send),
        ):
            mock.start()
            self.addCleanup(mock.stop)

    async def burst(self, n, kind="photo"):
        await asyncio.gather(*(app.enqueue_image(self.m, kind, str(i)) for i in range(n)))

    def methods(self):
        return [call.args[1] for call in self.send.await_args_list]

    async def test_default_and_order(self):
        await self.burst(23)
        groups = self.methods()
        self.assertEqual([len(g.media) for g in groups], [10, 10, 3])
        self.assertEqual([x.media for g in groups for x in g.media], list(map(str, range(23))))
        self.assertEqual(app.load_settings()["counter"], 3)
        self.assertEqual(self.m.answer.await_count, 3)
        self.assertEqual(app.get_queue_status(), (0, False, 0))

    async def test_command(self):
        for value in ("1", "0", "11", "1.5", None):
            await app.set_group(self.m, SimpleNamespace(args=value))
            self.assertEqual(app.get_group_size(), 1)
        await self.burst(3)
        self.assertEqual([x.photo for x in self.methods()], ["0", "1", "2"])

    async def test_document_and_caption(self):
        app.save_settings(dict(group_size=2, every=2, caption="test"))
        await self.burst(5, "document")
        a, b, c = self.methods()
        self.assertIsInstance(a.media[0], app.InputMediaDocument)
        self.assertEqual([x.caption for x in a.media], [None, None])
        self.assertEqual([x.caption for x in b.media], ["test", None])
        self.assertEqual(c.document, "4")

    async def test_queued_images(self):
        async with app._send_lock:
            first = asyncio.create_task(app.enqueue_image(self.m, "photo", "a"))
            await asyncio.sleep(0.04)
            await app.enqueue_image(self.m, "photo", "b")
        await first
        self.assertEqual([x.media for x in self.methods()[0].media], ["a", "b"])

    async def test_retry(self):
        self.send.side_effect = [TelegramRetryAfter(
            method=app.SendPhoto(chat_id=1, photo="a"), message="retry", retry_after=0
        ), []]
        await self.burst(2)
        a, b = self.methods()
        self.assertIs(a, b)
        self.assertEqual(app.load_settings()["counter"], 1)

    async def test_existing_album(self):
        app.save_settings(dict(group_size=3))
        await app.publish_items([("photo", str(i)) for i in range(4)])
        a, b = self.methods()
        self.assertEqual(len(a.media), 3)
        self.assertEqual(b.photo, "3")

    async def test_separate_senders_and_types(self):
        other = SimpleNamespace(chat=self.m.chat, from_user=SimpleNamespace(id=3),
                                answer=AsyncMock())
        await asyncio.gather(app.enqueue_image(self.m, "photo", "a"),
                             app.enqueue_image(other, "photo", "b"),
                             app.enqueue_image(other, "document", "c"))
        a, b, c = self.methods()
        self.assertEqual([a.photo, b.photo, c.document], ["a", "b", "c"])

    async def test_failure_releases_queue(self):
        self.send.side_effect = [RuntimeError("failed"), []]
        with self.assertLogs(level="ERROR"):
            await self.burst(2)
        self.assertIn("failed", self.m.answer.await_args.args[0])
        await self.burst(1)
        self.assertEqual(self.methods()[-1].photo, "0")
        self.assertEqual(app.get_queue_status(), (0, False, 0))
