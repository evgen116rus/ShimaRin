import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.types import Update

import bot as app


class SettingsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.bot = Bot("12345:local")
        self.send = AsyncMock()
        for mock in (
            patch.multiple(
                app, bot=self.bot, ADMINS={2}, SETTINGS_FILE=str(Path(tmp.name) / "settings.json")
            ),
            patch.object(self.bot.session, "make_request", self.send),
        ):
            mock.start()
            self.addCleanup(mock.stop)

    def message(self, uid, text):
        return {
            "message_id": 5,
            "date": 1,
            "chat": {"type": "private", "id": 2},
            "from": {"id": uid, "is_bot": uid == self.bot.id, "first_name": "Test"},
            "text": text,
        }

    async def feed(self, **data):
        self.send.reset_mock()
        update = Update.model_validate(dict(update_id=1, **data))
        await app.dp.feed_update(self.bot, update)
        return [c.args[1] for c in self.send.await_args_list]

    async def click(self, action, uid=2):
        return await self.feed(
            callback_query={
                "id": "1",
                "from": self.message(uid, "")["from"],
                "chat_instance": "1",
                "data": "cfg:" + action,
                "message": self.message(self.bot.id, "menu"),
            }
        )

    async def test_buttons(self):
        (menu,) = await self.feed(message=self.message(2, "/settings"))
        self.assertEqual(menu.reply_markup.inline_keyboard[0][0].callback_data, "cfg:group")
        _, view = await self.click("group")
        choices = [b.callback_data for row in view.reply_markup.inline_keyboard for b in row]
        self.assertEqual(choices[:-1], [f"cfg:group:{n}" for n in range(1, 11)])
        app.save_settings({"counter": 7})
        await self.click("group:4")
        await self.click("delay:30")
        self.assertEqual(app.get_group_size(), 4)
        self.assertEqual(app.get_send_delay(), 30)
        self.assertEqual(app.load_settings()["counter"], 7)
        await self.click("every:5")
        self.assertEqual(app.get_every(), 5)
        self.assertEqual(app.load_settings()["counter"], 0)

    async def test_access_and_validation(self):
        await self.click("group:3", uid=99)
        await self.click("group:11")
        self.assertEqual(app.load_settings(), {})

    async def test_input(self):
        for key, value in [
            ("delay", "1,5"),
            ("every", "17"),
            ("caption", "Мой https://t.me/example/1"),
        ]:
            _, prompt = await self.click("input:" + key)
            msg = self.message(2, value)
            msg["reply_to_message"] = self.message(self.bot.id, prompt.text)
            if key == "caption":
                msg["entities"] = [{"type": "bold", "offset": 0, "length": 3}]
            sent = await self.feed(message=msg)
            self.assertTrue(all(method.chat_id == 2 for method in sent))
        self.assertEqual(app.get_send_delay(), 1.5)
        self.assertEqual(app.get_every(), 17)
        self.assertEqual(app.get_caption(), "<b>Мой</b> https://t.me/example/1")
        await self.click("confirm")
        self.assertTrue(app.get_caption())
        await self.click("delete")
        self.assertEqual(app.get_caption(), "")

    async def test_interrupted_settings_write(self):
        app.save_option("group_size", 6)
        with (
            patch.object(Path, "replace", side_effect=OSError("write interrupted")),
            self.assertRaises(OSError),
        ):
            app.save_option("group_size", 3)
        self.assertEqual(app.get_group_size(), 6)
        self.assertFalse(Path(app.SETTINGS_FILE + ".tmp").exists())

    async def test_manage_admins(self):
        _, view = await self.click("admins")
        self.assertIn("<code>2</code>", view.text)
        _, prompt = await self.click("admins:add")
        reply = self.message(2, "3456789012")
        reply["reply_to_message"] = self.message(self.bot.id, prompt.text)
        (confirm,) = await self.feed(message=reply)
        self.assertEqual(app.admin_ids(), {2})
        grant = confirm.reply_markup.inline_keyboard[0][0].callback_data
        _, updated = await self.click(grant.removeprefix("cfg:"))
        self.assertEqual(app.admin_ids(), {2, 3456789012})
        self.assertEqual(app.load_settings()["admins"], [3456789012])
        self.assertIn("3456789012", updated.reply_markup.inline_keyboard[1][0].text)
        await self.click("group:4", uid=3456789012)
        self.assertEqual(app.get_group_size(), 4)
        _, removal = await self.click("admins:remove:3456789012")
        self.assertIn(3456789012, app.admin_ids())
        app.previews[3456789012] = ("preview",)
        await self.click(removal.reply_markup.inline_keyboard[0][0].callback_data[4:])
        self.assertEqual(app.admin_ids(), {2})
        self.assertNotIn(3456789012, app.previews)
        await self.click("group:9", uid=3456789012)
        await self.click("admins:grant:77", uid=3456789012)
        self.assertEqual(app.get_group_size(), 4)
        self.assertEqual(app.admin_ids(), {2})

    async def test_admin_protection(self):
        app.save_option("admins", [2, 3])
        for action in (
            "remove:2",
            "revoke:2",
            "grant:0",
            "grant:12345",
            "grant:abc",
            "grant:4503599627370496",
        ):
            (alert,) = await self.click("admins:" + action, uid=2)
            self.assertTrue(alert.show_alert)
        self.assertEqual(app.admin_ids(), {2, 3})
        menu = self.message(self.bot.id, "menu")
        menu["chat"] = {"id": -123, "type": "group"}
        (response,) = await self.feed(
            callback_query={
                "id": "1",
                "from": self.message(2, "")["from"],
                "data": "cfg:admins:grant:4",
                "chat_instance": "1",
                "message": menu,
            }
        )
        self.assertTrue(response.show_alert)
        self.assertNotIn(4, app.admin_ids())

    async def test_empty_admins_deny_everyone(self):
        with patch.object(app, "ADMINS", set()):
            self.assertFalse(app.admin_ids())
            for cmd in ("/settings", "/start", "/every 2", "/publish 2", "/queue", "/group 3"):
                self.assertFalse(await self.feed(message=self.message(2, cmd)))
            for action in ("group:3", "admins:grant:2"):
                (denied,) = await self.click(action)
                self.assertTrue(denied.show_alert)
            photo = self.message(2, "")
            del photo["text"]
            photo["photo"] = [{"file_id": "a", "file_unique_id": "b", "width": 1, "height": 1}]
            with patch.object(app, "enqueue") as enqueue:
                await self.feed(message=photo)
                enqueue.assert_not_called()
            self.assertEqual(app.load_settings(), {})
            self.assertFalse(Path(app.SETTINGS_FILE).exists())

    async def test_dynamic_only_and_corrupt_admins(self):
        with patch.object(app, "ADMINS", set()):
            app.save_option("admins", [2])
            (alert,) = await self.click("admins:grant:3")
            self.assertTrue(alert.show_alert)
            self.assertEqual(app.admin_ids(), {2})
            app.save_option("admins", [True])
        with self.assertLogs(level="ERROR"):
            self.assertFalse(app.admin_ids())
            (alert,) = await self.click("admins:grant:3")
        self.assertTrue(alert.show_alert)
        self.assertEqual(app.load_settings()["admins"], [True])

    async def test_only_settings_grant_access(self):
        old_file = Path(app.SETTINGS_FILE).with_name("admins.json")
        app.write_json(old_file, [3, 4])
        app.save_settings({"caption": "custom", "counter": 23})
        app.initialize_admins()
        self.assertEqual(app.load_settings()["permanent_admins"], [2])
        self.assertEqual(app.load_settings()["admins"], [])
        self.assertEqual(app.admin_ids(), {2})
        await self.click("admins:grant:3")
        old_file.write_text("{invalid", encoding="utf8")
        app.initialize_admins()
        self.assertEqual(app.admin_ids(), {2, 3})
        self.assertEqual(app.load_settings()["counter"], 23)
        self.assertEqual(app.get_caption(), "custom")
        self.assertEqual(old_file.read_text(encoding="utf8"), "{invalid")
        with patch.object(app, "ADMINS", {99}):
            self.assertEqual(app.admin_ids(permanent_only=True), {2})
        app.save_settings({"admins": [], "permanent_admins": []})
        app.initialize_admins()
        self.assertFalse(app.admin_ids())

    async def test_existing_admin_settings_are_not_rewritten(self):
        app.save_settings({"permanent_admins": [8], "admins": [9], "group_size": 6})
        with patch.object(app, "save_settings") as save:
            app.initialize_admins()
            save.assert_not_called()
        self.assertEqual(app.admin_ids(permanent_only=True), {8})
        self.assertEqual(app.admin_ids(), {8, 9})
        self.assertEqual(app.get_group_size(), 6)

    async def test_partial_settings_preserve_explicit_empty_list(self):
        app.save_settings({"permanent_admins": [], "counter": 7})
        app.initialize_admins()
        self.assertFalse(app.admin_ids())
        self.assertEqual(app.load_settings()["counter"], 7)
        app.save_settings({"admins": [3]})
        app.initialize_admins()
        self.assertEqual(app.admin_ids(), {2, 3})

    async def test_fresh_settings_and_token(self):
        app.initialize_admins()
        self.assertEqual(app.load_settings()["permanent_admins"], [2])
        self.assertEqual(app.load_settings()["admins"], [])
        with patch.dict(app.os.environ, {"SHIMARIN_TOKEN": " from-env "}):
            with patch.object(app, "TOKEN", " local "):
                self.assertEqual(app.get_token(), "local")
            with patch.object(app, "TOKEN", " "):
                self.assertEqual(app.get_token(), "from-env")

    async def test_invalid_settings_preserved(self):
        path = Path(app.SETTINGS_FILE)
        path.write_text("{broken", encoding="utf8")
        with self.assertRaises(ValueError):
            app.initialize_admins()
        self.assertEqual(path.read_text(encoding="utf8"), "{broken")
        with self.assertLogs(level="ERROR"):
            self.assertFalse(app.admin_ids())

    async def test_only_permanent_admins_manage_access(self):
        app.save_option("admins", [3, 4])
        for uid in (2, 3):
            (menu,) = await self.feed(message=self.message(uid, "/settings"))
            _, home = await self.click("home", uid=uid)
            for view in (menu, home):
                actions = [
                    b.callback_data for row in view.reply_markup.inline_keyboard for b in row
                ]
                self.assertEqual("cfg:admins" in actions, uid == 2)
                self.assertIn("q:open", actions)
        for action in (
            "admins",
            "admins:add",
            "admins:page:1",
            "admins:grant:5",
            "admins:remove:4",
            "admins:revoke:4",
            "admins:revoke:3",
        ):
            (denied,) = await self.click(action, uid=3)
            self.assertTrue(denied.show_alert)
        reply = self.message(3, "5")
        reply["reply_to_message"] = self.message(self.bot.id, app.ADMIN_HINT)
        self.assertFalse(await self.feed(message=reply))
        self.assertEqual(app.admin_ids(), {2, 3, 4})
        await self.click("group:5", uid=3)
        self.assertEqual(app.get_group_size(), 5)

    async def test_boost_schedule(self):
        app.save_settings({"caption": "abc", "every": 2})
        self.assertEqual(app.get_boost_every(), 0)
        await self.feed(message=self.message(2, "/settings boost 3"))
        self.assertEqual(
            [app.next_caption() for _ in range(6)],
            [None, "abc", app.BOOST_TEXT, "abc", None, "abc\n\n" + app.BOOST_TEXT],
        )
        await self.click("boost:0")
        self.assertEqual(app.get_boost_every(), 0)
        self.assertEqual(app.next_caption(), None)
        self.assertEqual(app.next_caption(), "abc")
        await self.click("boost:1", uid=99)
        self.assertEqual(app.get_boost_every(), 0)

    async def test_legacy_boost_and_menu(self):
        for caption in app.LEGACY_BOOSTS:
            app.save_settings({"caption": caption, "every": 4, "counter": 3})
            self.assertEqual(app.next_caption(), app.BOOST_TEXT)
            self.assertEqual(app.get_caption(), "")
        _, prompt = await self.click("input:boost")
        msg = self.message(2, "2")
        msg["reply_to_message"] = self.message(self.bot.id, prompt.text)
        await self.feed(message=msg)
        self.assertIsNone(app.next_caption())
        await self.feed(message=self.message(2, "/every 7"))
        self.assertEqual(app.next_caption(), app.BOOST_TEXT)
        await self.feed(message=self.message(2, "/settings boost -1"))
        self.assertEqual(app.get_boost_every(), 2)

    async def test_help_and_limit(self):
        (help_message,) = await self.feed(message=self.message(2, "/help"))
        for command in (
            "start",
            "help",
            "settings boost",
            "queue",
            "publish",
            "status",
            "test",
            "every",
            "group",
            "caption",
            "nocaption",
            "settings",
            "delay",
        ):
            self.assertIn("/" + command, help_message.text)
        self.assertLess(len(help_message.text), 4096)
        self.assertFalse(await self.feed(message=self.message(99, "/help")))
        app.save_settings({"caption": "x" * 1024, "every": 1, "boost_every": 1})
        self.assertEqual(app.next_caption(), "x" * 1024)

    async def test_boost_settings_screen(self):
        (direct,) = await self.feed(message=self.message(2, "/settings boost"))
        _, from_menu = await self.click("boost")
        self.assertEqual(direct.text, from_menu.text)
        self.assertEqual(direct.reply_markup, from_menu.reply_markup)
        await self.feed(message=self.message(2, "/settings boost 0"))
        self.assertEqual(app.get_boost_every(), 0)
        self.assertIsNone(app.next_caption())
