import asyncio
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.types import Update

import bot as app


class QueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.bot = Bot("12345:local")
        self.send = AsyncMock()
        for mock in (
            patch.multiple(
                app,
                bot=self.bot,
                ADMINS={2},
                ALBUM_WAIT=0.01,
                POST_GAP=0,
                queue=None,
                changed=asyncio.Event(),
                previews={},
                SETTINGS_FILE=str(self.path / "settings.json"),
            ),
            patch.object(self.bot.session, "make_request", self.send),
        ):
            mock.start()
            self.addCleanup(mock.stop)
        self.open()

    def open(self, name="test.db"):
        if app.queue:
            app.queue.db.close()
        app.queue = app.Queue(self.path / name, self.bot.id, app.CHANNEL_ID, app.unknown_mode())
        self.addCleanup(app.queue.db.close)

    def msg(self, n=1, uid=2):
        return {
            "message_id": n,
            "date": 1,
            "chat": {"type": "private", "id": uid},
            "from": {"id": uid, "is_bot": False, "first_name": "Test"},
        }

    async def feed(self, **data):
        self.send.reset_mock()
        await app.dp.feed_update(self.bot, Update.model_validate(dict(update_id=1, **data)))
        return [c.args[1] for c in self.send.await_args_list]

    async def click(self, action, uid=2):
        return await self.feed(
            callback_query={
                "id": "1",
                "from": self.msg(uid=uid)["from"],
                "chat_instance": "1",
                "data": "q:" + action,
                "message": self.msg(uid=uid),
            }
        )

    async def upload(self, data):
        doc = {
            "file_id": "abc",
            "file_unique_id": "abc",
            "file_name": "shima-queue.json",
            "file_size": len(data),
        }
        with patch.object(self.bot, "download", AsyncMock(return_value=io.BytesIO(data))):
            (result,) = await self.feed(message=dict(self.msg(), document=doc))
        return result

    async def test_restart(self):
        await self.click("pause")
        for i in range(1, 4):
            photo = {"file_id": f"p{i}", "file_unique_id": str(i), "width": 10, "height": 10}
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
        app.save_option("unknown_policy", "review")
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
        for data in (
            b"broken",
            original.replace(b"12345", b"11111"),
            original.replace(b'"photo"', b'"unknown"'),
        ):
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
from bot import Queue
q = Queue(sys.argv[1], 12345, sys.argv[2])
q.add(2, 2, 1, [('photo', 'uncertain')], 1, 0)
q.add(2, 2, 2, [('photo', 'pending')], 1, 0)
q.claim(q.head()[0])
os._exit(23)
"""
        proc = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-B", "-c", code, str(self.path / "crash.db"), str(app.CHANNEL_ID)],
            cwd=Path(app.__file__).parent,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 23)
        self.open("crash.db")
        self.assertEqual(app.queue.counts(), {"pending": 2})
        await app.drain()
        self.assertEqual(
            [c.args[1].photo for c in self.send.await_args_list[::2]], ["pending", "uncertain"]
        )
        self.assertEqual(app.queue.counts(), {})

    async def test_worker_and_album_split(self):
        app.save_settings({"group_size": 2})
        await self.click("pause")
        task = asyncio.create_task(app.worker())
        try:
            for i in range(1, 6):
                photo = {"file_id": f"p{i}", "file_unique_id": str(i), "width": 10, "height": 10}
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

    async def test_policy_buttons(self):
        async def select(action):
            return await self.feed(
                callback_query={
                    "id": "1",
                    "from": self.msg()["from"],
                    "chat_instance": "1",
                    "data": "cfg:unknown" + action,
                    "message": self.msg(),
                }
            )

        _, menu = await select("")
        self.assertIn("Возможен дубль", menu.text)
        self.assertIn("✓ В конец очереди", menu.reply_markup.inline_keyboard[0][0].text)
        await select(":review")
        self.assertEqual(app.unknown_mode(), "review")
        app.queue.add(2, 2, 1, [("photo", b"img")], 1, 0)
        app.queue.claim(app.queue.head()[0])
        self.open()
        self.assertEqual(app.queue.counts(), {"review": 1})
        await select(":discard")
        self.assertEqual(app.unknown_mode(), "discard")
        self.assertEqual(app.queue.counts(), {})
        self.assertIsNone(app.queue.one("SELECT content FROM queue")[0])
        self.assertEqual(json.loads(app.queue.export())["groups"], [])
        await select(":invalid")
        self.assertEqual(app.unknown_mode(), "discard")

    async def test_import_policy(self):
        app.queue.add(2, 2, 1, [("photo", "a"), ("photo", "b")], 2, 0)
        app.queue.claim(app.queue.head()[0])
        app.queue.add(2, 2, 2, [("photo", "c")], 1, 0)
        snapshot = app.queue.export()
        for mode in ("tail", "review", "discard"):
            self.open(mode + ".db")
            app.save_option("unknown_policy", mode)
            preview = await self.upload(snapshot)
            await self.click(preview.reply_markup.inline_keyboard[0][0].callback_data[2:])
            self.assertEqual(
                app.queue.counts(),
                {
                    "tail": {"pending": 2},
                    "review": {"pending": 1, "review": 1},
                    "discard": {"pending": 1},
                }[mode],
            )
            self.assertEqual(app.queue.claim(app.queue.head()[0])[0]["file_id"], "c")
            if mode == "tail":
                rows = app.queue.claim(app.queue.head()[0])
                self.assertEqual([r["file_id"] for r in rows], ["a", "b"])
            self.assertEqual(app.queue.restore(app.queue.parse(snapshot), mode), 0)

    async def publish(self, arg, uid=2):
        return await self.feed(message=dict(self.msg(uid=uid), text=f"/publish {arg}"))

    async def test_publish_count(self):
        app.queue.pause(True)
        app.save_settings({"group_size": 3, "send_delay": 3600})
        for i in range(1, 9):
            app.queue.add(2, 2, i, [("photo", str(i))], 1, 0)
        await self.publish("6")
        self.send.reset_mock()
        await asyncio.wait_for(app.drain(), 2)
        posts = [c.args[1] for c in self.send.await_args_list[::2]]
        self.assertEqual(
            [[m.media for m in p.media] for p in posts], [["1", "2", "3"], ["4", "5", "6"]]
        )
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 2})
        self.assertIsNone(app.queue.run())

    async def test_publish_smaller_groups_and_restart(self):
        app.save_settings({"group_size": 2})
        app.queue.add(2, 2, 1, [("photo", str(i)) for i in range(5)], 10, 0)
        await self.publish("4")
        await app.deliver(app.queue.claim(app.queue.head()[0]))
        self.open()
        self.assertEqual(app.queue.run()["remaining"], 2)
        self.send.reset_mock()
        await app.drain()
        self.assertEqual([m.media for m in self.send.await_args_list[0].args[1].media], ["2", "3"])
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 1})

    async def test_publish_validation_and_short_queue(self):
        await self.publish("2")
        self.assertIsNone(app.queue.run())
        app.queue.pause(True)
        app.queue.add(2, 2, 1, [("photo", "a")], 10, 0, auto=True)
        for arg in ("0", "-1", "abc", "1.5", ""):
            await self.publish(arg)
        await self.publish("1", uid=99)
        self.assertTrue(app.queue.paused)
        await self.publish("5")
        await self.publish("9")
        self.assertEqual(app.queue.run()["remaining"], 5)
        app.queue.add(2, 2, 2, [("photo", "b")], 10, 0, auto=True)
        self.send.reset_mock()
        await app.drain()
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 1})
        self.assertEqual(self.send.await_args_list[0].args[1].photo, "a")

    async def test_publish_mixed_and_pause(self):
        app.queue.add(2, 2, 1, [("photo", "a")], 10, 0)
        app.queue.add(2, 2, 2, [("photo", "b"), ("video", "c")], 10, 0)
        await self.publish("2")
        await self.click("pause")
        self.assertIsNone(app.queue.run())
        await self.publish("1")
        self.send.reset_mock()
        await app.drain()
        self.assertEqual(self.send.await_args_list[0].args[1].photo, "a")
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 1})

    async def test_publish_interrupts_delay(self):
        app.save_settings({"send_delay": 3600, "group_size": 1})
        app.queue.add(2, 2, 1, [("photo", "a")], 1, 0)
        app.queue.add(2, 2, 2, [("photo", "b")], 1, 0)
        task = asyncio.create_task(app.drain())
        await asyncio.sleep(0.01)
        self.send.assert_not_awaited()
        await self.publish("1")
        await asyncio.wait_for(task, 2)
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 1})

    async def test_publish_counts_only_success(self):
        app.save_option("group_size", 1)
        for i in range(1, 4):
            app.queue.add(2, 2, i, [("photo", str(i))], 1, 0)
        await self.publish("1")
        self.send.reset_mock()
        self.send.side_effect = [TimeoutError(), None, [], None]
        with self.assertLogs(level="ERROR"):
            await app.drain()
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 2})
        self.assertEqual([c.args[1].photo for c in self.send.await_args_list[::2]], ["1", "2"])

    async def test_publish_33_of_40(self):
        app.queue.pause(True)
        for i in range(1, 41):
            app.queue.add(2, 2, i, [("photo", str(i))], 10, 0, auto=True)
        await self.publish("33")
        self.send.reset_mock()
        await app.drain()
        posts = [c.args[1] for c in self.send.await_args_list[::2]]
        self.assertEqual([len(p.media) for p in posts], [10, 10, 10, 3])
        self.assertEqual([m.media for p in posts for m in p.media], list(map(str, range(1, 34))))
        self.assertTrue(app.queue.paused)
        self.open()
        self.assertTrue(app.queue.paused)
        remaining = json.loads(app.queue.export())["groups"]
        self.assertEqual(
            [i["file_id"] for g in remaining for i in g["items"]], list(map(str, range(34, 41)))
        )
        self.assertEqual(app.load_settings()["counter"], 4)

    async def test_publish_images_only(self):
        app.queue.add(2, 2, 1, [("video", "v"), ("photo", "p")], 10, 0)
        app.queue.add(2, 2, 2, [("video_document", "movie")], 1, 0)
        app.queue.add(2, 2, 3, [("document", "d1"), ("document", "d2")], 10, 0)
        await self.publish("2")
        self.send.reset_mock()
        await app.drain()
        a, b = [c.args[1] for c in self.send.await_args_list[::2]]
        self.assertEqual((a.photo, b.document), ("p", "d1"))
        remaining = app.queue.parse(app.queue.export())
        self.assertEqual(
            [i["file_id"] for g in remaining for i in g["items"]], ["v", "movie", "d2"]
        )

    async def test_publish_via_menu(self):
        app.queue.pause(True)
        app.queue.add(2, 2, 1, [("photo", "p1"), ("photo", "p2")], 10, 0)
        _, view = await self.click("show")
        self.assertEqual(view.__api_method__, "editMessageText")
        self.assertIn("Картинок в ожидании: <b>2", view.text)
        _, prompt = await self.click("publish")
        reply = dict(self.msg(uid=self.bot.id), text=prompt.text)
        await self.feed(message=dict(self.msg(), text="1", reply_to_message=reply))
        self.assertEqual(app.queue.run()["remaining"], 1)
        await app.drain()
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.pending_images(), 1)
        self.assertIn("Осталось картинок: 1", self.send.await_args_list[-1].args[1].text)

    async def test_only_image_already_sending(self):
        app.queue.add(2, 2, 1, [("photo", "x")], 1, 0)
        app.queue.add(2, 2, 2, [("video", "v")], 1, 0)
        rows = app.queue.claim(app.queue.head()[0])
        await self.publish("1")
        await app.deliver(rows)
        self.assertTrue(app.queue.paused)
        self.assertEqual(app.queue.counts(), {"pending": 1})

    async def test_startup_offline(self):
        fake = Bot("12345:local")
        db = app.queue
        with (
            patch.multiple(app, TOKEN="12345:local", bot=None, queue=None, changed=None),
            patch.object(app, "Bot", return_value=fake),
            patch.object(app, "Queue", return_value=db),
            patch.object(fake.session, "make_request", self.send),
            patch.object(app.dp, "start_polling", AsyncMock()) as poll,
        ):
            await app.main()
            poll.assert_awaited_once()
            commands = [cmd.command for cmd in self.send.await_args_list[0].args[1].commands]
            self.assertTrue({"settings", "publish", "group", "queue"} <= set(commands))
            self.assertEqual(len(commands), len(set(commands)))

    async def test_queue_checks_current_admins(self):
        app.save_option("admins", [99])
        await self.click("pause", uid=99)
        self.assertTrue(app.queue.paused)
        app.save_option("admins", [])
        (denied,) = await self.click("resume", uid=99)
        self.assertTrue(denied.show_alert)
        self.assertTrue(app.queue.paused)
        with patch.object(app, "ADMINS", set()):
            (denied,) = await self.click("export")
            self.assertTrue(denied.show_alert)

    async def test_publish_excludes_gif_documents(self):
        app.queue.add(2, 2, 1, [("gif_document", "gif")], 1, 0)
        app.queue.add(2, 2, 2, [("photo", "photo")], 1, 0)
        await self.publish("1")
        self.send.reset_mock()
        with patch.object(Bot, "download", side_effect=AssertionError("GIF must remain queued")):
            await app.drain()
        requests = [
            c.args[1]
            for c in self.send.await_args_list
            if c.args[1].__api_method__ != "sendMessage"
        ]
        self.assertEqual([r.photo for r in requests], ["photo"])
        self.assertEqual(app.queue.counts(), {"pending": 1})
        self.assertTrue(app.queue.paused)

    async def clear_preview(self, uid=2):
        replies = await self.click("clear", uid=uid)
        for reply in replies:
            markup = getattr(reply, "reply_markup", None)
            if markup:
                actions = [button.callback_data for row in markup.inline_keyboard for button in row]
                yes = next((a for a in actions if a and a.startswith("q:clear_yes:")), None)
                no = next((a for a in actions if a and a.startswith("q:clear_no:")), None)
                if yes and no:
                    return yes[2:], no[2:]
        self.fail("Clear confirmation buttons missing")

    async def test_clear_snapshot_preserves_sent_sending_and_new_items(self):
        app.save_option("admins", [99])
        for n in range(1, 7):
            app.queue.add(2, 2, n, [("photo", f"p{n}")], 1, 0)
        with app.queue.db:
            for n, status in (
                (1, "sent"),
                (2, "discarded"),
                (3, "sending"),
                (4, "failed"),
                (5, "review"),
            ):
                app.queue.db.execute("UPDATE queue SET status=? WHERE message_id=?", (status, n))
        backup = app.queue.export()
        app.queue.publish(2, 1)
        yes, no = await self.clear_preview(uid=99)
        app.queue.add(2, 2, 7, [("photo", "p7")], 1, 0)
        await self.click(yes, uid=2)
        self.assertEqual(app.queue.one("SELECT count(*) FROM queue")[0], 7)
        await self.click(yes, uid=99)
        remaining = list(app.queue.db.execute("SELECT message_id,status FROM queue ORDER BY id"))
        self.assertEqual(
            [tuple(row) for row in remaining],
            [(1, "sent"), (2, "discarded"), (3, "sending"), (7, "pending")],
        )
        self.assertTrue(app.queue.paused)
        self.assertIsNone(app.queue.run())
        await self.click(yes, uid=99)
        self.assertEqual(app.queue.one("SELECT count(*) FROM queue")[0], 4)
        self.assertEqual(app.queue.restore(app.queue.parse(backup)), 3)

    async def test_clear_cancel_and_access(self):
        app.queue.add(2, 2, 1, [("photo", "a")], 1, 0)
        before = app.queue.export()
        (denied,) = await self.click("clear", uid=123)
        self.assertTrue(denied.show_alert)
        yes, no = await self.clear_preview()
        await self.click(no)
        await self.click(yes)
        self.assertEqual(app.queue.export(), before)
        self.assertFalse(app.queue.paused)

    async def test_clear_expired_and_revoked(self):
        app.queue.add(2, 2, 1, [("photo", "a")], 1, 0)
        app.save_option("admins", [99])
        yes, _ = await self.clear_preview(uid=99)
        token, _, candidates = app.clear_previews[99]
        app.clear_previews[99] = (token, -1, candidates)
        await self.click(yes, uid=99)
        self.assertEqual(app.queue.pending_images(), 1)
        yes, _ = await self.clear_preview(uid=99)
        app.save_option("admins", [])
        (denied,) = await self.click(yes, uid=99)
        self.assertTrue(denied.show_alert)
        self.assertEqual(app.queue.pending_images(), 1)

    async def test_gif_document_backup_roundtrip(self):
        app.queue.add(2, 2, 10, [("gif_document", "gif_file_id")], 1, 0)
        backup = app.queue.export()
        self.open("fresh.db")
        self.assertEqual(app.queue.restore(app.queue.parse(backup)), 1)
        row = app.queue.claim(app.queue.head()[0])[0]
        self.assertEqual(row["media_type"], "gif_document")
        self.assertEqual(row["file_id"], "gif_file_id")
        self.assertEqual(app.queue.pending_images(), 0)
