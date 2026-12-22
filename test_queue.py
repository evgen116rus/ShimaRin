import asyncio
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.types import Update

with patch("aiogram.client.bot.validate_token", return_value=True):
    import bot as app


class QueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.bot = Bot("12345:local")
        self.send = AsyncMock()
        for mock in (
            patch.multiple(app, bot=self.bot, ADMINS={2}, ALBUM_WAIT=0.01, POST_GAP=0,
                           queue=None, changed=asyncio.Event(), previews={},
                           SETTINGS_FILE=str(self.path / "settings.json")),
            patch.object(self.bot.session, "make_request", self.send),
        ):
            mock.start()
            self.addCleanup(mock.stop)
        self.open()

    def open(self, name="test.db"):
        if app.queue:
            app.queue.db.close()
        app.queue = app.Queue(self.path / name, self.bot.id, app.CHANNEL_ID)
        self.addCleanup(app.queue.db.close)

    def msg(self, n=1, uid=2):
        return {"message_id": n, "date": 1, "chat": {"type": "private", "id": uid},
                "from": {"id": uid, "is_bot": False, "first_name": "Test"}}

    async def feed(self, **data):
        self.send.reset_mock()
        await app.dp.feed_update(self.bot, Update.model_validate(dict(update_id=1, **data)))
        return [c.args[1] for c in self.send.await_args_list]

    async def click(self, action, uid=2):
        return await self.feed(callback_query={
            "id": "1", "from": self.msg(uid=uid)["from"], "chat_instance": "1",
            "data": "q:" + action, "message": self.msg(uid=uid)
        })

    async def upload(self, data):
        doc = dict(file_id="abc", file_unique_id="abc", file_name="shima-queue.json", file_size=len(data))
        with patch.object(self.bot, "download", AsyncMock(return_value=io.BytesIO(data))):
            result, = await self.feed(message=dict(self.msg(), document=doc))
        return result

    async def test_restart(self):
        await self.click("pause")
        for i in range(1, 4):
            photo = dict(file_id=f"p{i}", file_unique_id=str(i), width=10, height=10)
            await self.feed(message=dict(self.msg(i), photo=[photo], media_group_id="album"))
        self.open()
        self.assertTrue(app.queue.paused)
        await self.click("resume")
        self.send.reset_mock()
        await app.drain()
        request = self.send.await_args_list[0].args[1]
        self.assertEqual([m.media for m in request.media], ["p1", "p2", "p3"])
        self.open()
        self.assertEqual(app.queue.counts(), {})
        self.assertFalse(json.loads(app.queue.export())["groups"])

    async def test_uncertain(self):
        app.queue.add(2, 2, 3, [("video", "vid")], 1, 0)
        gid = app.queue.head()[0]
        app.queue.claim(gid)
        self.open()
        await app.drain()
        self.send.assert_not_awaited()
        self.assertEqual(app.queue.counts(), {"review": 1})
        await self.click("retry:" + gid)
        self.assertEqual(app.queue.counts(), {"pending": 1})

    async def test_transfer(self):
        app.queue.add(2, 2, 10, [("photo", b"abc"), ("photo", "id")], 4, 0)
        app.queue.add(2, 2, 11, [("copy", "@channel:1")], 1, 0)
        _, doc = await self.click("export")
        data = doc.document.data
        self.open("fresh.db")
        app.queue.add(2, 2, 9, [("document", "first")], 1, 0)
        for _ in range(2):
            preview = await self.upload(data)
            action = preview.reply_markup.inline_keyboard[0][0].callback_data[2:]
            before = app.queue.counts()
            await self.click(action, 99)
            self.assertEqual(app.queue.counts(), before)
            await self.click(action)
        self.assertEqual(app.queue.counts(), {"pending": 3})
        self.send.reset_mock()
        await app.drain()
        first, group, copy = [c.args[1] for c in self.send.await_args_list[::2]]
        self.assertEqual(first.document, "first")
        self.assertEqual(group.media[0].media.data, b"abc")
        self.assertEqual(group.media[1].media, "id")
        self.assertEqual(copy.from_chat_id, "@channel")
        self.assertEqual(app.queue.restore(app.queue.parse(data)), 0)

    async def test_reject(self):
        app.queue.add(2, 2, 10, [("photo", "a")], 1, 0)
        original = app.queue.export()
        for data in (b"broken", original.replace(b"12345", b"11111"),
                     original.replace(b'"photo"', b'"unknown"')):
            self.assertIn("не изменена", (await self.upload(data)).text)
            self.assertEqual(original, app.queue.export())
        self.assertEqual(len(await self.click("export", 99)), 1)
        preview = await self.upload(original)
        await self.click(preview.reply_markup.inline_keyboard[0][1].callback_data[2:])
        self.assertFalse(app.previews)

    async def test_abrupt_exit(self):
        import subprocess
        import sys
        code = """
import os, sys
from queue_store import Queue
q = Queue(sys.argv[1], 12345, sys.argv[2])
q.add(2, 2, 1, [('photo', 'uncertain')], 1, 0)
q.add(2, 2, 2, [('photo', 'pending')], 1, 0)
q.claim(q.head()[0])
os._exit(23)
"""
        proc = await asyncio.to_thread(
            subprocess.run, [sys.executable, "-B", "-c", code,
                             str(self.path / "crash.db"), str(app.CHANNEL_ID)],
            cwd=Path(app.__file__).parent, timeout=15)
        self.assertEqual(proc.returncode, 23)
        self.open("crash.db")
        self.assertEqual(app.queue.counts(), {"pending": 1, "review": 1})
        await app.drain()
        self.assertEqual(self.send.await_args_list[0].args[1].photo, "pending")
        self.assertEqual(app.queue.counts(), {"review": 1})

    async def test_worker_and_album_split(self):
        app.save_settings({"group_size": 2})
        await self.click("pause")
        task = asyncio.create_task(app.worker())
        try:
            for i in range(1, 6):
                photo = dict(file_id=f"p{i}", file_unique_id=str(i), width=10, height=10)
                await self.feed(message=dict(self.msg(i), photo=[photo], media_group_id="multi"))
            app.queue.pause(False)
            app.changed.set()
            self.send.reset_mock()
            async def empty():
                while app.queue.counts():
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(empty(), 3)
            a, b, c = [x.args[1] for x in self.send.await_args_list[::2]]
            self.assertEqual([len(a.media), len(b.media), c.photo], [2, 2, "p5"])
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
