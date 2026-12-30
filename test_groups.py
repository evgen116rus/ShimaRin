import asyncio
import io
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.exceptions import TelegramRetryAfter

import bot as app


class GroupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.send = AsyncMock()
        self.bot = Bot("12345:local")
        self.m = SimpleNamespace(
            chat=SimpleNamespace(id=1), from_user=SimpleNamespace(id=2), answer=AsyncMock()
        )
        self.seq = 0
        queue = app.Queue(Path(tmp.name) / "test.db", 1, "test")
        self.addCleanup(queue.db.close)
        for mock in (
            patch.multiple(
                app,
                bot=self.bot,
                SETTINGS_FILE=str(Path(tmp.name) / "settings.json"),
                ADMINS={2},
                ALBUM_WAIT=0.02,
                POST_GAP=0,
                queue=queue,
                changed=asyncio.Event(),
                _last_send=0,
            ),
            patch.object(self.bot.session, "make_request", self.send),
            patch.object(
                Bot,
                "download",
                side_effect=lambda fid, *a, **k: io.BytesIO(("data:" + str(fid)).encode()),
            ),
        ):
            mock.start()
            self.addCleanup(mock.stop)

    async def burst(self, n, kind="photo"):
        for i in range(n):
            self.image(str(i), kind)
        await app.drain()

    def image(self, fid, kind="photo", user=2):
        self.seq += 1
        self.m.message_id = self.seq
        self.m.from_user.id = user
        app.enqueue(self.m, [(kind, fid)], limit=app.get_group_size(), auto=True)

    def methods(self):
        return [call.args[1] for call in self.send.await_args_list]

    async def test_default_and_order(self):
        await self.burst(23)
        groups = self.methods()
        self.assertEqual([len(g.media) for g in groups], [10, 10, 3])
        self.assertEqual([x.media for g in groups for x in g.media], list(map(str, range(23))))
        self.assertEqual(app.load_settings()["counter"], 3)
        self.assertEqual(self.send.await_count, 3)
        self.assertEqual(app.queue.counts(), {})

    async def test_command(self):
        for value in ("1", "0", "11", "1.5", None):
            await app.set_group(self.m, SimpleNamespace(args=value))
            self.assertEqual(app.get_group_size(), 1)
        await self.burst(3)
        self.assertEqual([x.photo for x in self.methods()], ["0", "1", "2"])

    async def test_document_and_caption(self):
        app.save_settings({"group_size": 2, "every": 2, "caption": "test"})
        await self.burst(5, "document")
        a, b, c = self.methods()
        self.assertIsInstance(a.media[0], app.InputMediaDocument)
        self.assertEqual([x.caption for x in a.media], [None, None])
        self.assertEqual([x.caption for x in b.media], ["test", None])
        self.assertEqual(c.document, "4")

    async def test_queued_images(self):
        app.queue.pause(True)
        self.image("a")
        await asyncio.sleep(0.04)
        self.image("b")
        app.queue.pause(False)
        await app.drain()
        self.assertEqual([x.media for x in self.methods()[0].media], ["a", "b"])

    async def test_retry(self):
        self.send.side_effect = [
            TelegramRetryAfter(
                method=app.SendPhoto(chat_id=1, photo="a"), message="retry", retry_after=0
            ),
            [],
        ]
        await self.burst(2)
        a, b = self.methods()
        self.assertIs(a, b)
        self.assertEqual(app.load_settings()["counter"], 1)

    async def test_existing_album(self):
        app.save_settings({"group_size": 3})
        self.m.message_id = 1
        await app.publish_items(self.m, [("photo", str(i)) for i in range(4)])
        await app.drain()
        a, b = self.methods()
        self.assertEqual(len(a.media), 3)
        self.assertEqual(b.photo, "3")

    async def test_separate_senders_and_types(self):
        self.image("a")
        self.image("b", user=3)
        self.image("c", "document", user=3)
        await app.drain()
        a, b, c = self.methods()
        self.assertEqual([a.photo, b.photo, c.document], ["a", "b", "c"])

    async def test_failure_releases_queue(self):
        app.save_option("unknown_policy", "review")
        self.send.side_effect = [RuntimeError("failed"), []]
        with self.assertLogs(level="ERROR"):
            await self.burst(2)
        self.assertEqual(app.queue.counts(), {"review": 1})
        await self.burst(1)
        self.assertEqual(self.methods()[-1].photo, "0")
        self.assertEqual(app.queue.counts(), {"review": 1})

    async def test_auto_retry_order(self):
        app.save_option("group_size", 1)
        self.image("a")
        self.image("b")
        self.send.side_effect = [TimeoutError(), [], []]
        with self.assertLogs(level="ERROR"):
            await asyncio.wait_for(app.drain(), 2)
        self.assertEqual([x.photo for x in self.methods()], ["a", "b", "a"])
        self.assertEqual(app.queue.counts(), {})

    async def test_discard_and_known_error(self):
        app.save_option("unknown_policy", "discard")
        app.save_option("group_size", 1)
        self.image("a")
        self.image("b")
        self.send.side_effect = [
            TimeoutError(),
            app.TelegramBadRequest(method=app.SendPhoto(chat_id=1, photo="b"), message="bad file"),
        ]
        with self.assertLogs(level="ERROR"):
            await app.drain()
        self.assertEqual(app.queue.counts(), {"failed": 1})
        self.assertEqual([x.photo for x in self.methods()], ["a", "b"])

    async def feed_media(self, n, **media):
        from aiogram.types import Update

        message = {
            "message_id": n,
            "date": 1,
            "chat": {"id": 2, "type": "private"},
            "from": {"id": 2, "is_bot": False, "first_name": "Admin"},
            "forward_origin": {"type": "hidden_user", "date": 1, "sender_user_name": "Source"},
            **media,
        }
        await app.dp.feed_update(
            self.bot, Update.model_validate({"update_id": n, "message": message})
        )

    async def test_forwarded_animation_with_document(self):
        animation = {
            "file_id": "gif",
            "file_unique_id": "u",
            "width": 10,
            "height": 10,
            "duration": 1,
            "file_name": "clip.gif",
            "mime_type": "image/gif",
        }
        doc = {
            "file_id": "doc",
            "file_unique_id": "d",
            "file_name": "clip.gif",
            "mime_type": "image/gif",
        }
        await self.feed_media(1, animation=animation, document=doc)
        await app.drain()
        requests = [r for r in self.methods() if r.__api_method__ != "sendMessage"]
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].__api_method__, "sendAnimation")
        self.assertEqual(requests[0].animation, "gif")

    async def test_gif_documents_are_sent_individually(self):
        import io

        for n, mime in enumerate(("image/gif", "application/octet-stream"), 1):
            doc = {
                "file_id": f"gif{n}",
                "file_unique_id": f"u{n}",
                "file_name": f"clip{n}.GIF",
                "mime_type": mime,
            }
            await self.feed_media(n, document=doc)
        with patch.object(
            Bot, "download", side_effect=lambda *a, **k: io.BytesIO(b"GIF89a123")
        ) as download:
            await app.drain()
        requests = [r for r in self.methods() if r.__api_method__ != "sendMessage"]
        self.assertEqual([r.__api_method__ for r in requests], ["sendAnimation", "sendAnimation"])
        self.assertEqual([r.animation.data for r in requests], [b"GIF89a123"] * 2)
        self.assertEqual(download.await_count, 2)

    async def test_static_documents_remain_grouped(self):
        for n in (1, 2):
            doc = {
                "file_id": f"png{n}",
                "file_unique_id": f"u{n}",
                "file_name": f"image{n}.png",
                "mime_type": "image/png",
            }
            await self.feed_media(n, document=doc)
        await app.drain()
        requests = [r for r in self.methods() if r.__api_method__ != "sendMessage"]
        self.assertEqual(len(requests), 1)
        self.assertEqual([m.media for m in requests[0].media], ["png1", "png2"])
        self.assertTrue(all(isinstance(m, app.InputMediaDocument) for m in requests[0].media))

    async def test_gif_document_download_failure_never_sends_document(self):
        doc = {
            "file_id": "gif",
            "file_unique_id": "u",
            "file_name": "clip.gif",
            "mime_type": "image/gif",
        }
        await self.feed_media(1, document=doc)
        app.save_option("unknown_policy", "review")
        with (
            patch.object(Bot, "download", side_effect=RuntimeError("download failed")),
            self.assertLogs(level="ERROR"),
        ):
            await app.drain()
        self.assertFalse([r for r in self.methods() if r.__api_method__ != "sendMessage"])
        self.assertEqual(app.queue.counts(), {"failed": 1})

    async def test_exact_duplicates_by_unique_file_id_and_hash(self):
        import io

        def downloaded(fid, *args, **kwargs):
            return io.BytesIO({"a": b"first", "b": b"second", "c": b"first"}[fid])

        self.m.message_id = 1
        with patch.object(Bot, "download", side_effect=downloaded):
            self.assertEqual(
                await app.checked_enqueue(self.m, [("photo", "a")], unique_ids=["u1"]), 1
            )
            self.m.message_id = 2
            self.assertEqual(
                await app.checked_enqueue(self.m, [("photo", "b")], unique_ids=["u1"]), 0
            )
            self.m.message_id = 3
            self.assertEqual(
                await app.checked_enqueue(self.m, [("photo", "a")], unique_ids=["u2"]), 0
            )
            self.m.message_id = 4
            self.assertEqual(
                await app.checked_enqueue(self.m, [("photo", "c")], unique_ids=["u3"]), 0
            )
        self.assertEqual(app.queue.pending_images(), 1)

    async def test_forwarded_photo_dedup_in_dispatcher(self):
        import io

        photo = {"file_id": "p1", "file_unique_id": "unique", "width": 10, "height": 10}
        with patch.object(Bot, "download", side_effect=lambda *a, **k: io.BytesIO(b"same")):
            await self.feed_media(1, photo=[photo])
            await self.feed_media(2, photo=[dict(photo, file_id="p2")])
        self.assertEqual(app.queue.pending_images(), 1)
