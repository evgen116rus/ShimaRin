import asyncio
import html
import json
import logging
import os
import re
import time
from pathlib import Path
from urllib.parse import urljoin
from uuid import uuid4

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramEntityTooLarge,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.filters import Command, CommandObject
from aiogram.methods import (
    CopyMessage,
    SendAnimation,
    SendDocument,
    SendMediaGroup,
    SendPhoto,
    SendVideo,
)
from aiogram.types import (
    BotCommand,
    BufferedInputFile,
    CallbackQuery,
    ForceReply,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    LinkPreviewOptions,
    Message,
)

from queue_store import MAX_BACKUP, Queue

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================================
# НАСТРОЙКИ
# ============================================================

TOKEN = ""  # Личный токен для хостинга. Если пусто, используется SHIMARIN_TOKEN.

CHANNEL_ID = -1002188730333

# Начальные ID для первого запуска. Списки прав хранятся в settings.json.
ADMINS = {
    105011935,
    1951524388,
    5594255687,
    6978093886,
    418379762,
}

BOOST_URL = "https://t.me/boost/kavaikiti"
BOOST_TEXT = f'<a href="{BOOST_URL}">поддержи канал бустом</a>'
DEFAULT_CAPTION = BOOST_TEXT
LEGACY_BOOSTS = (BOOST_TEXT, f"{BOOST_TEXT} {BOOST_URL}")

DEFAULT_EVERY = 10

SETTINGS_FILE = "settings.json"

ALBUM_WAIT = 1.5

MAX_UPLOAD = 50 * 1024 * 1024

CAPTION_LIMIT = 1024

# Минимальный интервал между публикациями
POST_GAP = 3.5

# ============================================================
# ИНИЦИАЛИЗАЦИЯ
# ============================================================

bot: Bot | None = None
dp = Dispatcher()

# ============================================================
# ОЧЕРЕДЬ И ЗАЩИТА ОТ FLOOD CONTROL
# ============================================================

queue = None
changed = None
_last_send = 0.0


def close_batch():
    if queue is not None:
        queue.seal()
        changed.set()


def enqueue(m, items, *, limit=1, album=None, prefix="", auto=False):
    queue.add(
        m.chat.id,
        m.from_user.id if m.from_user else 0,
        m.message_id,
        items,
        limit,
        ALBUM_WAIT,
        album,
        prefix,
        auto,
    )
    changed.set()


def gif_bytes(data):
    return data.startswith((b"GIF87a", b"GIF89a"))


def build_request(rows, caption):
    media = []
    for i, row in enumerate(rows):
        kind = "document" if row["media_type"] == "video_document" else row["media_type"]
        fid = row["file_id"]
        if kind == "copy":
            chat, message = fid.split(":")
            return CopyMessage(
                chat_id=CHANNEL_ID,
                from_chat_id=chat if chat.startswith("@") else int(chat),
                message_id=int(message),
                caption=caption or "",
            )
        if row["content"] is not None:
            ext = "gif" if gif_bytes(row["content"]) else ("jpg" if kind == "photo" else "mp4")
            fid = BufferedInputFile(row["content"], f"{i}.{ext}")
        if len(rows) == 1:
            cls = {
                "photo": SendPhoto,
                "video": SendVideo,
                "animation": SendAnimation,
                "document": SendDocument,
            }[kind]
            return cls(chat_id=CHANNEL_ID, caption=caption, **{kind: fid})
        cls = {"photo": InputMediaPhoto, "video": InputMediaVideo, "document": InputMediaDocument}[
            kind
        ]
        media.append(cls(media=fid, caption=caption if i == 0 else None))
    return SendMediaGroup(chat_id=CHANNEL_ID, media=media)


async def deliver(rows):
    global _last_send
    gid = rows[0]["group_id"]
    limited = queue.run() is not None
    request = None
    try:
        if rows[0]["media_type"] == "gif_document":
            # A document file_id cannot be reused as an animation. Keep the
            # original ID in SQLite and re-upload only when delivery is due.
            stream = await bot.download(rows[0]["file_id"])
            if stream is None:
                raise ValueError("Не удалось загрузить GIF")
            try:
                data = stream.read()
            finally:
                stream.close()
            if not gif_bytes(data) and data[4:8] != b"ftyp":
                raise ValueError("Содержимое файла не соответствует GIF или MP4")
            rows = [dict(rows[0], media_type="animation", content=data)]
        request = build_request(rows, next_caption())
        for attempt in range(6):
            try:
                await bot(request)
                break
            except TelegramRetryAfter as exc:
                if attempt == 5:
                    raise
                await asyncio.sleep(exc.retry_after + 1)
    except Exception as exc:
        logger.exception("Publication failed %s", gid)
        rejected = isinstance(exc, TelegramEntityTooLarge) or (
            isinstance(exc, TelegramAPIError)
            and not isinstance(exc, (TelegramNetworkError, TelegramServerError))
        )
        status = "failed" if request is None or rejected else "review"
        mode = unknown_mode()
        queue.finish(gid, status, type(exc).__name__, mode)
        if status == "review" and mode == "tail":
            note = "⚠️ Результат неизвестен. Группа перенесена в конец очереди."
        elif status == "review" and mode == "discard":
            note = "⚠️ Результат неизвестен. Группа отброшена без повтора."
        else:
            note = f"⚠️ Отправка №{rows[0]['id']} требует проверки. Открой /queue."
    else:
        queue.finish(gid, "sent")
        note = f"✅ Опубликовано файлов: {len(rows)}"
    if limited and queue.paused:
        note += f"\n⏸ Очередь на паузе. Осталось картинок: {queue.pending_images()}."
    _last_send = time.monotonic()
    first = rows[0]
    if first["chat_id"] == first["user_id"] and first["user_id"] in admin_ids():
        try:
            await bot.send_message(first["chat_id"], note)
        except Exception:
            logger.exception("Queue notification failed")


async def drain():
    while not queue.paused and (head := queue.head()):
        gid = head["group_id"]
        started = time.monotonic()
        while not queue.paused:
            head = queue.head()
            if not head or head["group_id"] != gid:
                break
            due = max(_last_send + POST_GAP, 0 if queue.run() else started + get_send_delay())
            remaining = max(due - time.monotonic(), head["ready"] - time.time())
            if remaining <= 0:
                rows = queue.claim(gid)
                if rows:
                    await deliver(rows)
                break
            changed.clear()
            try:
                await asyncio.wait_for(changed.wait(), remaining)
            except asyncio.TimeoutError:  # noqa: UP041 - distinct exception on Python 3.10
                pass


async def worker():
    while True:
        changed.clear()
        try:
            await drain()
        except Exception:
            logger.exception("Queue worker error")
            await asyncio.sleep(5)
            continue
        await changed.wait()


def load_settings() -> dict:

    try:
        with open(
            SETTINGS_FILE,
            "r",
            encoding="utf-8",
        ) as f:
            data = json.load(f)

            if not isinstance(data, dict):
                raise ValueError("Некорректный settings.json")  # noqa: TRY004
    except FileNotFoundError:
        data = {}

    # Old releases stored the default boost as the entire caption.
    if data and "boost_every" not in data:
        legacy = data.get("caption", DEFAULT_CAPTION) in LEGACY_BOOSTS
        if legacy:
            data["caption"] = ""
        data["boost_every"] = data.get("every", DEFAULT_EVERY) if legacy else 0
        data["boost_counter"] = data.get("counter", 0) if legacy else 0
    return data


def save_settings(data: dict) -> None:
    write_json(Path(SETTINGS_FILE), data)


def write_json(target: Path, data) -> None:
    # A stopped write must not destroy the last working settings.
    temp = target.with_name(target.name + ".tmp")
    try:
        temp.write_text(json.dumps(data, ensure_ascii=False, indent=4), encoding="utf-8")
        temp.replace(target)
    finally:
        temp.unlink(missing_ok=True)


def get_caption() -> str:
    return load_settings().get("caption", "")


def get_boost_every() -> int:
    value = load_settings().get("boost_every", DEFAULT_EVERY)
    return value if type(value) is int and value >= 0 else 0


def boost_label():
    n = get_boost_every()
    return f"1 из {n}" if n else "выключен"


def get_every() -> int:

    try:
        return max(
            1,
            int(
                load_settings().get(
                    "every",
                    DEFAULT_EVERY,
                )
            ),
        )

    except (TypeError, ValueError):
        return DEFAULT_EVERY


def get_group_size() -> int:
    size = load_settings().get("group_size", 10)
    return size if type(size) is int and 1 <= size <= 10 else 10


def get_send_delay() -> float:
    """
    Дополнительная задержка перед каждой отправкой в канал.
    Значение задаётся командой /delay.
    """

    try:
        return max(
            0.0,
            float(
                load_settings().get(
                    "send_delay",
                    0,
                )
            ),
        )

    except (TypeError, ValueError):
        return 0.0


def next_caption():
    """
    Вызывается один раз на каждый пост.
    Каждый N-й пост получает подпись.
    """

    settings = load_settings()
    every = get_every()
    boost_every = get_boost_every()
    settings["boost_every"] = boost_every
    for key in ("counter", "boost_counter"):
        value = settings.get(key, 0)
        settings[key] = value + 1 if type(value) is int and value >= 0 else 1
    save_settings(settings)
    caption = settings.get("caption", "") if settings["counter"] % every == 0 else ""
    if boost_every and settings["boost_counter"] % boost_every == 0:
        if not caption:
            return BOOST_TEXT
        plain = html.unescape(re.sub(r"<[^>]+>", "", caption))
        if (
            BOOST_URL not in caption
            and len(plain) + 2 + len("поддержи канал бустом") <= CAPTION_LIMIT
        ):
            return caption + "\n\n" + BOOST_TEXT
    return caption or None


def validated_ids(ids) -> set[int]:
    if not isinstance(ids, list) or any(type(uid) is not int or not 0 < uid < 2**52 for uid in ids):
        raise ValueError("Ожидается список числовых Telegram ID")
    return set(ids)


def admin_lists(settings: dict) -> tuple[set[int], set[int]]:
    fixed = validated_ids(settings.get("permanent_admins", sorted(ADMINS)))
    return fixed, validated_ids(settings.get("admins", [])) - fixed


def initialize_admins() -> None:
    settings = load_settings()
    fixed, extra = admin_lists(settings)
    if "permanent_admins" not in settings or "admins" not in settings:
        settings.update(permanent_admins=sorted(fixed), admins=sorted(extra))
        save_settings(settings)


def admin_ids(*, permanent_only=False) -> set[int]:
    try:
        fixed, extra = admin_lists(load_settings())
        return fixed if permanent_only else fixed | extra
    except (OSError, ValueError):
        logger.error("Ошибка чтения прав в settings.json. Доступ закрыт.")
        return set()


def is_admin(m: Message) -> bool:
    return m.from_user is not None and m.from_user.id in admin_ids()


# ============================================================
# КОМАНДЫ
# ============================================================


def button(text, action):
    return InlineKeyboardButton(text=text, callback_data=f"cfg:{action}")


def keyboard(*rows):
    return InlineKeyboardMarkup(inline_keyboard=list(rows))


OPTIONS = {
    "boost": (
        "Как часто просить поддержать канал бустом?",
        (0, 1, 3, 5, 10, 15, 20, 30),
        4,
        get_boost_every,
    ),
    "group": ("Картинок в группе", tuple(range(1, 11)), 5, get_group_size),
    "every": ("Подпись каждые N постов", (1, 2, 3, 5, 10, 15, 20, 30), 4, get_every),
    "delay": ("Задержка в секундах", (0, 5, 10, 30, 60, 300, 600, 3600), 4, get_send_delay),
}
PROMPTS = {
    "boost": "Ответь числом N. Призыв появится в каждом N-м посте. 0 отключает его.",
    "caption": "Ответь на это сообщение новым текстом подписи.",
    "every": "Ответь на это сообщение целым числом постов от 1.",
    "delay": "Ответь на это сообщение числом секунд от 0 до 86400.",
}


UNKNOWN_MODES = {
    "tail": "В конец очереди",
    "review": "Ручная проверка",
    "discard": "Отбрасывать",
}


def unknown_mode():
    value = load_settings().get("unknown_policy")
    return value if isinstance(value, str) and value in UNKNOWN_MODES else "tail"


def can_manage_admins(user, chat):
    return chat.type == "private" and user is not None and user.id in admin_ids(permanent_only=True)


def settings_view(page="home", *, show_admins=False):
    back = [button("‹ Назад", "home")]
    if page == "unknown":
        current = unknown_mode()
        rows = [
            [button(("✓ " if key == current else "") + label, "unknown:" + key)]
            for key, label in UNKNOWN_MODES.items()
        ]
        text = (
            "<b>Неизвестный результат отправки</b>\n"
            "После обрыва связи или перезапуска бот может не знать, появился ли пост в канале.\n\n"
            "<b>В конец очереди</b> (по умолчанию) — повторить после остальных групп. Возможен дубль.\n\n"
            "<b>Ручная проверка</b> — оставить группу в /queue до решения администратора.\n\n"
            "<b>Отбрасывать</b> — убрать группу без повтора. Если пост не дошёл, он будет потерян.\n\n"
            "Выбор сразу применяется и к группам на проверке, включая импортированные. "
            "Явные отказы Telegram останутся в ошибках."
        )
        return text, keyboard(*rows, back)
    if page in OPTIONS:
        title, values, width, read = OPTIONS[page]
        current = read()
        buttons = [button(("✓ " if n == current else "") + str(n), f"{page}:{n}") for n in values]
        rows = [buttons[i : i + width] for i in range(0, len(buttons), width)]
        if page in PROMPTS:
            rows.append([button("Своё значение", f"input:{page}")])
        text = f"<b>{title}</b>\nСейчас выбрано {current}."
        if page == "boost":
            text += f"\n{BOOST_TEXT}\nВыбери 5 для каждого пятого поста или 0 для отключения. Альбом считается одним постом. При изменении отсчёт начнётся заново. Частота своей подписи не изменится."
        if page == "every":
            text += "\nПри изменении частоты счётчик сбросится."
        if page == "group":
            text += "\nВыбери 1 для отправки по одной картинке."
        return text, keyboard(*rows, back)

    if page == "caption":
        caption = get_caption()
        rows = [[button("✏️ Задать подпись", "input:caption")]]
        if caption:
            rows.append([button("Отключить и удалить", "confirm")])
        return "<b>Подпись</b>\n\n" + (caption or "Отключена"), keyboard(*rows, back)
    if page == "confirm":
        return "Удалить текущую подпись?", keyboard(
            [button("Да, удалить", "delete"), button("Отмена", "caption")]
        )

    state = "включена" if get_caption() else "отключена"
    return "<b>⚙️ Настройки канала</b>\nИзменения общие для всех администраторов.", keyboard(
        [button(f"🖼 Картинок в группе · {get_group_size()}", "group")],
        [button(f"⏱ Задержка · {get_send_delay():g} с", "delay")],
        [button(f"🚀 Поддержи канал бустом · {boost_label()}", "boost")],
        [button(f"🔁 Частота подписи · 1 из {get_every()}", "every")],
        [button(f"✍️ Подпись · {state}", "caption")],
        [button(f"❓ Неизвестный результат · {UNKNOWN_MODES[unknown_mode()]}", "unknown")],
        *([[button("👥 Администраторы", "admins")]] if show_admins else []),
        [queue_button("📬 Очередь", "open")],
        [button("Закрыть", "close")],
    )


def save_option(key, value):
    settings = load_settings()
    if not settings:
        settings["boost_every"] = DEFAULT_EVERY
    settings[key] = value
    if key == "boost_every":
        settings["boost_counter"] = 0
    if key == "every":
        settings["counter"] = 0
    save_settings(settings)
    if key == "group_size":
        close_batch()
    if key == "send_delay" and changed is not None:
        changed.set()


ADMIN_HINT = "Ответь на это сообщение числовым Telegram ID нового администратора."
ADMIN_PAGE = 8


def admins_view(fixed, extra, page=0):
    ids = sorted(extra)
    last = max(0, (len(ids) - 1) // ADMIN_PAGE)
    page = min(page, last)
    start = page * ADMIN_PAGE
    permanent = ", ".join(f"<code>{uid}</code>" for uid in sorted(fixed)) or "нет"
    text = (
        f"<b>👥 Администраторы · {len(fixed) + len(ids)}</b>\n\n"
        f"🔒 Постоянные (снять нельзя)\n{permanent}\n\n"
        f"Добавлены через меню: {len(ids)}. "
        "Только постоянные администраторы могут менять этот список."
    )
    rows = [[button("➕ Добавить по ID", "admins:add")]]
    for uid in ids[start : start + ADMIN_PAGE]:
        rows.append([button(f"Снять · {uid}", f"admins:remove:{uid}")])
    nav = []
    if page:
        nav.append(button("‹ Назад", f"admins:page:{page - 1}"))
    if page < last:
        nav.append(button("Далее ›", f"admins:page:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([button("‹ Настройки", "home")])
    return text, keyboard(*rows)


def admin_confirm(uid, grant):
    label, action = ("Назначить", "grant") if grant else ("Снять", "revoke")
    text = (
        f"Дать <code>{uid}</code> доступ к публикациям, очереди и настройкам без права управлять администраторами?"
        if grant
        else f"Снять права администратора у <code>{uid}</code>?"
    )
    return text, keyboard([button(label, f"admins:{action}:{uid}"), button("Отмена", "admins")])


def parse_admin_id(raw):
    if re.fullmatch(r"[1-9][0-9]{0,15}", raw) and int(raw) < 2**52:
        return int(raw)
    return None


@dp.message(F.reply_to_message.text == ADMIN_HINT, F.text)
async def admin_reply(m: Message):
    source = m.reply_to_message.from_user
    if not can_manage_admins(m.from_user, m.chat) or not source or source.id != bot.id:
        return
    uid = parse_admin_id(m.text.strip())
    if not uid or uid == bot.id:
        await m.answer(ADMIN_HINT, reply_markup=ForceReply(force_reply=True))
        return
    if uid in admin_ids():
        await m.answer("Этот ID уже есть в списке администраторов.")
        return
    text, markup = admin_confirm(uid, True)
    await m.answer(text, reply_markup=markup)


async def manage_admins(q: CallbackQuery, arg: str):
    if not can_manage_admins(q.from_user, q.message.chat):
        await q.answer("Только для постоянных администраторов в личном чате.", show_alert=True)
        return
    action, _, raw = arg.partition(":")
    if action == "add":
        await q.answer()
        await q.message.answer(ADMIN_HINT, reply_markup=ForceReply(force_reply=True))
        return
    notice = None
    try:
        settings = load_settings()
        fixed, extra = admin_lists(settings)
        if action in ("remove", "grant", "revoke"):
            uid = parse_admin_id(raw)
            if uid in fixed:
                await q.answer("Постоянные администраторы защищены.", show_alert=True)
                return
            if not uid or uid == bot.id:
                await q.answer("Некорректный ID.", show_alert=True)
                return
            if action == "remove" and uid in extra:
                text, markup = admin_confirm(uid, False)
                await q.answer()
                await q.message.edit_text(text, reply_markup=markup)
                return
            if action == "grant" and uid not in extra:
                extra.add(uid)
                notice = f"Назначен администратор {uid}"
            elif action == "revoke" and uid in extra:
                extra.remove(uid)
                notice = f"Права {uid} отозваны"
            if not notice:
                await q.answer("Список уже изменился. Открой настройки заново.", show_alert=True)
                return
            settings["admins"] = sorted(extra)
            save_settings(settings)
            if action == "revoke":
                previews.pop(uid, None)
                clear_previews.pop(uid, None)
    except (OSError, ValueError):
        await q.answer("Проверь содержимое и права доступа к settings.json.", show_alert=True)
        return
    await q.answer(notice)
    page = int(raw) if action == "page" and raw.isdecimal() else 0
    text, markup = admins_view(fixed, extra, page)
    await q.message.edit_text(text, reply_markup=markup)


@dp.message(Command("settings"))
async def open_settings(m: Message, command: CommandObject | None = None):
    if not is_admin(m):
        return
    args = (command.args or "").split(maxsplit=1) if command else []
    if args and args[0].lower() != "boost":
        await m.answer("Открой /settings или /settings boost для настройки призыва к бусту.")
        return
    if len(args) == 2:
        await set_boost(m, args[1])
        return
    text, markup = settings_view(
        "boost" if args else "home", show_admins=can_manage_admins(m.from_user, m.chat)
    )
    await m.answer(
        text, reply_markup=markup, link_preview_options=LinkPreviewOptions(is_disabled=True)
    )


@dp.callback_query(F.data.startswith("cfg:"))
async def settings_click(q: CallbackQuery):
    if q.from_user.id not in admin_ids() or not isinstance(q.message, Message):
        await q.answer("Нет доступа", show_alert=True)
        return
    page, _, arg = q.data[4:].partition(":")
    if page == "admins":
        await manage_admins(q, arg)
        return
    if page == "close":
        await q.answer()
        await q.message.edit_reply_markup(reply_markup=None)
        return
    if page == "input" and arg in PROMPTS:
        await q.answer()
        await q.message.answer(PROMPTS[arg], reply_markup=ForceReply(force_reply=True))
        return
    notice = None
    if page == "unknown" and arg:
        if arg not in UNKNOWN_MODES:
            await q.answer("Недопустимое значение")
            return
        save_option("unknown_policy", arg)
        if queue is not None:
            queue.resolve_unknown(arg)
            changed.set()
        notice = UNKNOWN_MODES[arg]
        page = "home"
    elif page == "delete":
        save_option("caption", "")
        page = "home"
        notice = "Подпись удалена"
    elif page in OPTIONS and arg:
        _, values, _, read = OPTIONS[page]
        if arg not in map(str, values):
            await q.answer("Недопустимое значение")
            return
        if int(arg) != read():
            key = {
                "group": "group_size",
                "delay": "send_delay",
                "every": "every",
                "boost": "boost_every",
            }[page]
            save_option(key, int(arg))
            notice = "Сохранено"
        else:
            notice = "Уже выбрано"
        page = "home"
    await q.answer(notice)
    text, markup = settings_view(page, show_admins=can_manage_admins(q.from_user, q.message.chat))
    await q.message.edit_text(
        text, reply_markup=markup, link_preview_options=LinkPreviewOptions(is_disabled=True)
    )


# Только явный ответ на запрос бота. Ссылки в подписи не должны попасть в канал.
def is_settings_reply(m: Message):
    reply = m.reply_to_message
    return bool(
        m.text
        and reply
        and reply.from_user
        and reply.from_user.id == bot.id
        and reply.text in PROMPTS.values()
    )


@dp.message(is_settings_reply)
async def settings_reply(m: Message):
    if not is_admin(m):
        return
    key = next(k for k, prompt in PROMPTS.items() if prompt == m.reply_to_message.text)
    command = CommandObject(command=key, args=m.text)
    if key == "caption":
        await set_caption(m, command, from_menu=True)
    elif key == "boost":
        await set_boost(m, m.text)
    elif key == "delay":
        await set_send_delay(m, command)
    else:
        await set_every(m, command)
    await open_settings(m)


@dp.message(Command("help"))
async def help_command(m: Message):
    if not is_admin(m):
        return
    access = (
        "В /settings → Администраторы можно назначить или снять дополнительного администратора по ID."
        if can_manage_admins(m.from_user, m.chat)
        else "Список администраторов меняют только постоянные администраторы в личном чате."
    )
    await m.answer(
        "<b>ShimaRin · справка</b>\n"
        "Пришли или перешли фото, видео, GIF, альбом, изображение или видео как файл, пост или ссылку. "
        "Бот убирает источник и исходный текст. По умолчанию отправка автоматическая.\n\n"
        "<b>Начало работы</b>\n"
        "/help — эта справка\n/start — краткая памятка\n/test — проверить канал и права бота\n"
        "/settings — настройки канала\n/status — текущие значения и счётчики\n\n"
        "<b>Очередь в личном чате</b>\n"
        "/queue — пауза, продолжение, экспорт и импорт JSON, разбор ошибок. "
        "Перезапуск сохраняет очередь. «Очистить очередь» удаляет ожидающие и проблемные "
        "файлы всех администраторов после подтверждения. "
        "Для переноса поставь очередь на паузу и дождись завершения отправки. "
        "Импорт добавляет новые записи после подтверждения.\n"
        "/group 10 — от 1 до 10 картинок в группе. 1 отключает объединение.\n"
        "/delay 30 — доп. задержка в секундах от 0 до 86400.\n"
        "/publish 33 — отправить до 33 картинок без доп. задержки и остановиться. "
        "При группе 10 получится 10 + 10 + 10 + 3. Видео остаются в очереди.\n"
        "Если результат неизвестен, по умолчанию пост вернётся в конец очереди. "
        "Возможны дубли. В настройках можно выбрать проверку или отбрасывание.\n\n"
        "<b>Буст и подпись</b>\n"
        "/settings boost 5 — призыв «поддержи канал бустом» в каждом пятом посте. /settings boost 0 выключает его.\n"
        "/caption текст — своя подпись с форматированием или ссылкой [текст](URL).\n"
        "/every 3 — своя подпись в каждом третьем посте. /nocaption удаляет её.\n"
        "Расписания независимы. Альбом считается одним постом. При совпадении буст идёт после подписи, если помещается.\n\n"
        + access,
        reply_markup=keyboard([button("⚙️ Настройки", "home"), queue_button("📬 Очередь", "open")]),
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )


@dp.message(Command("start"))
async def start(m: Message):

    if not is_admin(m):
        return

    await m.answer(
        "Пришли или перешли мне картинки, видео, GIF, "
        "пост из расширенного редактора или ссылку на пост.\n\n"
        "/help — все команды и примеры\n"
        "/settings boost N — призыв к бусту каждые N постов, 0 отключает\n"
        "/settings — настройки с кнопками\n"
        "/caption текст — задать подпись\n"
        "/every N — добавлять подпись к каждому N-му посту\n"
        "/group N — картинок в группе (1–10)\n"
        "/delay N — задержка перед отправкой в секундах\n"
        "/nocaption — отключить подпись\n"
        "/status — текущие настройки\n"
        "/publish N — опубликовать до N картинок и поставить на паузу\n"
        "/queue — состояние очереди отправки\n"
        "/test — проверка доступа к каналу",
        reply_markup=keyboard([button("⚙️ Настройки", "home")]),
    )


# ============================================================
# ОБРАБОТКА ПОДПИСЕЙ
# ============================================================

MD_LINK_RE = re.compile(
    r'\[([^\]]+)\]\((?:<a href="[^"]*">)?'
    r"(https?://[^)\s<]+)(?:</a>)?\)"
)

AUTO_ENTITIES = {
    "bot_command",
    "url",
    "mention",
    "hashtag",
    "cashtag",
    "email",
    "phone_number",
}

HTML_TAG_RE = re.compile(
    r"</?(a|b|i|u|s|em|strong|code|pre|tg-spoiler|blockquote)\b",
    re.IGNORECASE,
)


def build_caption(
    m: Message,
    command: CommandObject,
    from_menu: bool = False,
) -> str:

    has_formatting = any(e.type not in AUTO_ENTITIES for e in (m.entities or []))

    if has_formatting:
        parts = ["", m.html_text] if from_menu else m.html_text.split(None, 1)

        caption = parts[1] if len(parts) > 1 else ""

    else:
        raw = command.args or ""

        caption = raw if HTML_TAG_RE.search(raw) else html.escape(raw, quote=False)

    return MD_LINK_RE.sub(
        r'<a href="\2">\1</a>',
        caption,
    ).strip()


@dp.message(Command("caption"))
async def set_caption(
    m: Message,
    command: CommandObject,
    from_menu: bool = False,
):

    if not is_admin(m):
        return

    if not command.args:
        await m.answer("Использование: /caption текст подписи")

        return

    caption = build_caption(m, command, from_menu)

    if not caption:
        await m.answer("Подпись получилась пустой.")

        return

    try:
        await m.answer(
            caption,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )

    except TelegramAPIError as e:
        await m.answer(f"❌ Не удалось разобрать подпись: {html.escape(str(e))}")

        return

    save_option("caption", caption)

    note = ""

    plain_caption = re.sub(
        r"<[^>]+>",
        "",
        caption,
    )

    if len(plain_caption) > CAPTION_LIMIT:
        note = (
            f"\n⚠️ Подпись длиннее {CAPTION_LIMIT} символов. Telegram может не принять её к медиа."
        )

    await m.answer(f"Подпись сохранена ✅\nДобавляется к каждому {get_every()}-му посту." + note)


async def set_boost(m: Message, value: str):
    raw = value.strip()
    if not re.fullmatch(r"[0-9]{1,18}", raw):
        await m.answer(
            f"Буст: {boost_label()}. /settings boost 5 — каждый пятый пост, /settings boost 0 — отключить."
        )
        return
    n = int(raw)
    if n != get_boost_every():
        save_option("boost_every", n)
    await m.answer(f"🚀 Буст: {boost_label()}. Частота обычной подписи не изменилась.")


@dp.message(Command("every"))
async def set_every(
    m: Message,
    command: CommandObject,
):

    if not is_admin(m):
        return

    try:
        n = int((command.args or "").strip())

    except ValueError:
        n = 0

    if n < 1:
        await m.answer("Использование: /every 10\n1 = подпись к каждому посту.")

        return

    save_option("every", n)

    await m.answer(f"Готово ✅ Подпись будет у каждого {n}-го поста. Счётчик сброшен.")


@dp.message(Command("delay"))
async def set_send_delay(
    m: Message,
    command: CommandObject,
):

    if not is_admin(m):
        return

    raw_value = (command.args or "").strip().replace(",", ".")

    try:
        delay = float(raw_value)

        if not 0 <= delay <= 86400:
            raise ValueError

    except ValueError:
        await m.answer(
            "Использование: /delay 10\n"
            "Укажи число секунд от 0 до 86400.\n\n"
            "Примеры:\n"
            "/delay 30 — 30 секунд\n"
            "/delay 600 — 10 минут\n"
            "/delay 1800 — 30 минут\n"
            "/delay 3600 — 1 час\n"
            "/delay 0 — отключить"
        )

        return

    save_option("send_delay", delay)

    if delay == 0:
        await m.answer("Дополнительная задержка отключена ✅")

    else:
        await m.answer(f"Задержка перед отправкой установлена: {delay:g} сек. ✅")


@dp.message(Command("nocaption"))
async def no_caption(m: Message):

    if not is_admin(m):
        return

    save_option("caption", "")

    await m.answer("Подпись отключена ✅\nЧтобы включить снова, используй /caption.")


@dp.message(Command("status"))
async def status(m: Message):

    if not is_admin(m):
        return

    settings = load_settings()

    every = get_every()

    try:
        counter = int(settings.get("counter", 0))
    except (TypeError, ValueError):
        counter = 0

    until = every - (counter % every)
    boost = get_boost_every()
    position = settings.get("boost_counter", 0)
    if type(position) is not int:
        position = 0
    boost_status = (
        f"1 из {boost}, до следующего: {boost - position % boost}" if boost else "выключен"
    )
    caption_status = f"1 из {every}, до следующей: {until}" if get_caption() else "выключена"

    await m.answer(
        f"Картинок в группе: {get_group_size()}\n"
        f"Канал: {CHANNEL_ID}\n"
        f"Неизвестный результат: {UNKNOWN_MODES[unknown_mode()]}\n"
        f"Задержка перед отправкой: {get_send_delay():g} сек.\n"
        f"Буст: {boost_status}\n"
        f"Подпись: {caption_status}\n"
        f"Попыток публикации: {counter}\n"
        "\n"
        f"Подпись:\n{get_caption() or '- нет -'}",
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )


@dp.message(Command("group"))
async def set_group(m: Message, command: CommandObject):
    if not is_admin(m):
        return
    arg = (command.args or "").strip()
    if arg not in {str(i) for i in range(1, 11)}:
        await m.answer(f"Сейчас картинок в группе: {get_group_size()}. Задай /group от 1 до 10.")
        return
    save_option("group_size", int(arg))

    await m.answer(f"Картинок в группе: {arg}")


def queue_button(text, action):
    return InlineKeyboardButton(text=text, callback_data="q:" + action)


def queue_view():
    counts = queue.counts()
    state = "на паузе" if queue.paused else "работает"
    text = (
        f"📬 <b>Очередь {state}</b>\n"
        f"Картинок в ожидании: <b>{queue.pending_images()}</b> · Группа до {get_group_size()}\n"
        f"Всего групп в ожидании: {counts.get('pending', 0)}\n"
        f"Отправляется: {counts.get('sending', 0)}\n"
        f"Ошибок: {counts.get('failed', 0)} · Проверить: {counts.get('review', 0)}"
    )
    rows = [
        [
            queue_button("▶️ Продолжить", "resume")
            if queue.paused
            else queue_button("⏸ Пауза", "pause"),
            queue_button("Обновить", "show"),
        ],
        [queue_button("📤 Экспорт", "export"), queue_button("📥 Импорт", "import")],
        [queue_button("🗑 Очистить очередь", "clear")],
    ]
    run = queue.run()
    if run:
        text += f"\nОсталось выгрузить до {run['remaining']} картинок. Пауза отменит выгрузку."
    else:
        rows.insert(0, [queue_button("🖼 Выгрузить картинки", "publish")])
        text += "\n/publish N — выгрузить до N картинок и остановиться."
    issue = queue.issue()
    if issue:
        gid = issue["group_id"]
        text += (
            f"\n\nПроверь в канале группу №{issue['id']} "
            f"(отправитель {issue['user_id']}, сообщение {issue['message_id']}).\n"
            f"Причина: {issue['error'] or 'результат не подтверждён'}.\n"
            "Если пост уже есть, отметь его опубликованным. Повтор может создать дубль."
        )
        rows += [
            [
                queue_button("Повторить", "retry:" + gid),
                queue_button("Уже опубликовано", "sent:" + gid),
            ]
        ]
    return text, keyboard(*rows)


def private_admin(user, chat):
    return chat.type == "private" and user is not None and user.id in admin_ids()


@dp.message(Command("publish"))
async def cmd_publish(m: Message, command: CommandObject):
    if not private_admin(m.from_user, m.chat):
        return
    await start_publication(m, command.args or "")


PUBLISH_HINT = (
    "Сколько картинок отправить в канал? Ответь числом. После выгрузки очередь встанет на паузу."
)


@dp.message(F.reply_to_message.text == PUBLISH_HINT, F.text)
async def publish_reply(m: Message):
    source = m.reply_to_message.from_user
    if private_admin(m.from_user, m.chat) and source and source.id == bot.id:
        await start_publication(m, m.text)


async def start_publication(m: Message, raw: str):
    raw = raw.strip()
    if not re.fullmatch(r"[0-9]{1,18}", raw) or int(raw) < 1:
        await m.answer(
            "Укажи число картинок. Например, /publish 33 при /group 10 даст 10 + 10 + 10 + 3."
        )
        return
    count = int(raw)
    size = get_group_size()
    error = queue.publish(count, size)
    if error:
        await m.answer(error)
        return
    changed.set()
    await m.answer(
        f"Выгружаю до {count} картинок без /delay. Размер группы фото — {size}. "
        "Картинки из текущей отправки входят в лимит. Затем очередь встанет на паузу."
    )


@dp.message(Command("queue"))
async def cmd_queue(m: Message):
    if not is_admin(m):
        return
    if not private_admin(m.from_user, m.chat):
        await m.answer("Управление очередью доступно в личном чате администратора.")
        return
    text, markup = queue_view()
    await m.answer(text, reply_markup=markup)


IMPORT_HINT = "Ответь на это сообщение файлом shima-queue.json до 19 МиБ от этого бота. Используй только доверенную копию."
previews = {}
clear_previews = {}


def expire_clear(uid, token):
    if clear_previews.get(uid, (None,))[0] == token:
        clear_previews.pop(uid)


async def clear_queue_prompt(m, uid, action, token):
    if action == "clear":
        candidates = queue.clear_candidates()
        if not candidates:
            await m.answer("Нет файлов для очистки. Текущую отправку отменить нельзя.")
            return
        token = uuid4().hex
        clear_previews[uid] = token, time.monotonic() + 120, candidates
        asyncio.get_running_loop().call_later(120, expire_clear, uid, token)
        await m.edit_text(
            f"🗑 <b>Очистить общую очередь?</b>\n\n"
            f"Файлов к удалению: <b>{len(candidates)}</b> от всех администраторов, "
            "включая ошибки и отправки на проверке.\n\n"
            "До подтверждения очередь работает как обычно. Текущая отправка, посты в канале "
            "и новые поступления сохранятся. После удаления очередь встанет на паузу.\n\n"
            "Если нужна копия, нажми «Отмена» и выбери «Экспорт». Подтверждение действует 2 минуты.",
            reply_markup=keyboard(
                [
                    queue_button("Удалить из очереди", "clear_yes:" + token),
                    queue_button("Отмена", "clear_no:" + token),
                ]
            ),
        )
        return
    preview = clear_previews.get(uid)
    if not preview or token != preview[0] or time.monotonic() >= preview[1]:
        await m.answer("Подтверждение недействительно. Открой /queue заново.")
        return
    del clear_previews[uid]
    note = "Очистка отменена."
    if action == "clear_yes":
        removed = queue.clear_confirmed(preview[2])
        if removed:
            changed.set()
            note = f"Удалено файлов из общей очереди: {removed}."
        else:
            note = "Выбранных файлов уже нет в очереди."
    text, markup = queue_view()
    await m.edit_text(f"{note}\n\n{text}", reply_markup=markup)


@dp.callback_query(F.data.startswith("q:"))
async def queue_click(q: CallbackQuery):
    m = q.message
    if not isinstance(m, Message) or not private_admin(q.from_user, m.chat):
        await q.answer("Только в личном чате администратора", show_alert=True)
        return
    action, _, arg = q.data[2:].partition(":")
    await q.answer()
    if action in ("clear", "clear_yes", "clear_no"):
        if private_admin(q.from_user, m.chat):
            await clear_queue_prompt(m, q.from_user.id, action, arg)
        return
    if action == "publish":
        await m.answer(PUBLISH_HINT, reply_markup=ForceReply(force_reply=True))
        return
    if action == "export":
        try:
            data = queue.export()
        except ValueError as exc:
            await m.answer(f"{exc}. Для переноса останови бота и скопируй queue.sqlite3.")
            return
        await m.answer_document(
            BufferedInputFile(data, "shima-queue.json"),
            caption="Неотправленные публикации. Файл содержит ID и медиа. Храни его в секрете.",
        )
        return
    if action == "import":
        await m.answer(IMPORT_HINT, reply_markup=ForceReply(force_reply=True))
        return
    if action in ("apply", "cancel"):
        preview = previews.get(q.from_user.id)
        if not preview or arg != preview[0] or time.monotonic() > preview[1]:
            await m.edit_text("Предпросмотр устарел. Загрузи файл заново через /queue.")
            return
        del previews[q.from_user.id]
        if action == "cancel":
            await m.edit_text("Импорт отменён.")
            return
        groups = preview[2]
        if preview[3] != unknown_mode() and any(g["status"] == "review" for g in groups):
            await m.edit_text("Настройка неизвестных отправок изменилась. Загрузи снимок заново.")
            return
        total = sum(len(g["items"]) for g in groups)
        added = queue.restore(groups, preview[3])
        changed.set()
        await m.edit_text(f"Добавлено файлов: {added}. Пропущено повторов: {total - added}.")
    elif action in ("pause", "resume"):
        queue.pause(action == "pause")
        changed.set()
    elif action in ("retry", "sent"):
        issue = queue.issue()
        if issue and issue["group_id"] == arg:
            queue.finish(arg, "pending" if action == "retry" else "sent")
            changed.set()
    text, markup = queue_view()
    if action in ("open", "apply"):
        await m.answer(text, reply_markup=markup)
    else:
        try:
            await m.edit_text(text, reply_markup=markup)
        except TelegramBadRequest as exc:
            if "message is not modified" not in exc.message:
                raise


def expire_preview(uid, token):
    if previews.get(uid, (None,))[0] == token:
        previews.pop(uid)


@dp.message(F.document.file_name.endswith(".json"))
async def queue_file(m: Message):
    if not private_admin(m.from_user, m.chat):
        return
    if not m.document.file_size or m.document.file_size > MAX_BACKUP:
        await m.answer("Нужен файл до 19 МиБ.")
        return
    try:
        stream = await bot.download(m.document)
        groups = queue.parse(stream.read(MAX_BACKUP + 1))
    except (ValueError, KeyError, TypeError, RecursionError, AttributeError):
        await m.answer("Некорректный снимок или другой бот/канал. Очередь не изменена.")
        return
    except Exception:
        logger.exception("Queue download failed")
        await m.answer("Не удалось скачать файл. Очередь не изменена.")
        return
    token = uuid4().hex
    uid = m.from_user.id
    mode = unknown_mode()
    previews[uid] = token, time.monotonic() + 300, groups, mode
    asyncio.get_running_loop().call_later(300, expire_preview, uid, token)
    total = sum(len(g["items"]) for g in groups)
    held = sum(g["status"] == "failed" for g in groups)
    uncertain = sum(g["status"] == "review" for g in groups)
    await m.answer(
        f"Групп: {len(groups)}, файлов: {total}. Ошибок: {held}.\n"
        f"Неизвестный результат: {uncertain}. Режим «{UNKNOWN_MODES[mode]}».\n"
        "Добавить в конец без повторов? Если очередь работает, отправка начнётся автоматически.",
        reply_markup=keyboard(
            [queue_button("Добавить", "apply:" + token), queue_button("Отмена", "cancel:" + token)]
        ),
    )


@dp.message(Command("test"))
async def test(m: Message):

    if not is_admin(m):
        return

    try:
        chat = await bot.get_chat(CHANNEL_ID)

        me = await bot.get_chat_member(
            CHANNEL_ID,
            bot.id,
        )

        await m.answer(
            f"Канал: {html.escape(chat.title or str(CHANNEL_ID))}\nСтатус бота: {me.status.value}"
        )

    except TelegramAPIError as e:
        await m.answer(f"❌ {html.escape(str(e))}")


# ============================================================
# АЛЬБОМЫ
# ============================================================


@dp.message(F.photo)
@dp.message(F.video)
@dp.message(F.animation)
@dp.message(F.document.file_name.lower().endswith(".gif"))
@dp.message(F.document.mime_type.startswith("image/"))
@dp.message(F.document.mime_type.startswith("video/"))
async def on_media(m: Message):
    if not is_admin(m):
        return
    if m.animation:
        kind, file = "animation", m.animation
    elif m.photo:
        kind, file = "photo", m.photo[-1]
    elif m.video:
        kind, file = "video", m.video
    else:
        file = m.document
        mime = (file.mime_type or "").partition(";")[0].strip().lower()
        if mime == "image/gif" or (file.file_name or "").lower().endswith(".gif"):
            kind = "gif_document"
        else:
            kind = "document" if mime.startswith("image/") else "video_document"
    auto = kind in ("photo", "document")
    album = m.media_group_id if kind in ("photo", "video") else None
    try:
        enqueue(
            m,
            [(kind, file.file_id)],
            limit=get_group_size() if auto or album else 1,
            album=album,
            auto=auto,
        )
    except Exception:
        logger.exception("Could not save incoming media")
        await m.answer(
            "Не удалось записать файл в очередь. Проверь доступ к базе и свободное место."
        )


def get_rich(m: Message):

    rm = getattr(m, "rich_message", None) or (m.model_extra or {}).get("rich_message")

    if rm is None:
        return None

    if hasattr(rm, "model_dump"):
        return rm.model_dump(
            mode="json",
            exclude_none=True,
        )

    return rm


def collect_media(
    node,
    out: list,
):

    if isinstance(node, dict):
        t = node.get("type")

        if t == "photo" and isinstance(node.get("photo"), list) and node["photo"]:
            photo = node["photo"][-1]

            if isinstance(photo, dict) and photo.get("file_id"):
                out.append(("photo", photo["file_id"]))

            return

        if t in ("video", "animation"):
            obj = node.get(t)

            if isinstance(obj, dict) and obj.get("file_id"):
                out.append((t, obj["file_id"]))

                return

        for value in node.values():
            collect_media(
                value,
                out,
            )

    elif isinstance(node, list):
        for value in node:
            collect_media(
                value,
                out,
            )


def collect_types(
    node,
    found: set,
):

    if isinstance(node, dict):
        if isinstance(node.get("type"), str):
            found.add(node["type"])

        for value in node.values():
            collect_types(
                value,
                found,
            )

    elif isinstance(node, list):
        for value in node:
            collect_types(
                value,
                found,
            )


def publish_items(m, items, prefix=""):
    limit = get_group_size() if all(k == "photo" for k, _ in items) else 10
    if any(k == "animation" for k, _ in items):
        limit = 1
    enqueue(m, items, limit=limit, prefix=prefix)


@dp.message(lambda m: get_rich(m) is not None)
async def on_rich(m: Message):

    if not is_admin(m):
        return

    rich = get_rich(m)

    items = []

    collect_media(
        rich,
        items,
    )

    if not items:
        types = set()

        collect_types(
            rich,
            types,
        )

        logger.info(
            "rich message without media: %s",
            rich,
        )

        await m.answer(
            "❌ В этом посте не нашёл картинок. Типы блоков: " + (", ".join(sorted(types)) or "нет")
        )

        return

    try:
        publish_items(m, items)

        await m.answer(f"В очереди файлов: {len(items)}")

    except Exception as e:
        logger.exception("rich repost failed")

        await m.answer(f"❌ Ошибка: {html.escape(str(e))}")


# ============================================================
# ССЫЛКИ T.ME
# ============================================================

LINK_RE = re.compile(r"https?://(?:www\.)?t\.me/(?:c/(\d+)|([A-Za-z0-9_]{4,}))/(\d+)")

MEDIA_RE = re.compile(
    r"tgme_widget_message_photo_wrap[^>]*?background-image:url\('([^']+)'\)"
    r"|(<video[^>]*>)"
)

SRC_RE = re.compile(r'\ssrc="([^"]+)"')


async def fetch_media(
    username: str,
    msg_id: str,
):
    """
    Возвращает список:
    [(kind, bytes)]
    kind: photo / video / animation
    """

    url = f"https://t.me/{username}/{msg_id}?embed=1&mode=tme"

    timeout = aiohttp.ClientTimeout(total=120)

    headers = {"User-Agent": "Mozilla/5.0"}

    result = []

    seen = set()

    async with aiohttp.ClientSession(
        headers=headers,
        timeout=timeout,
    ) as session:
        async with session.get(url) as response:
            if response.status != 200:
                return []

            page = await response.text()

        for mt in MEDIA_RE.finditer(page):
            photo, tag = mt.groups()

            if photo:
                kind = "photo"

                src = photo

            else:
                sm = SRC_RE.search(tag)

                if not sm:
                    continue

                src = sm.group(1)

                kind = "animation" if " loop" in tag else "video"

            src = html.unescape(src)

            if src in seen:
                continue

            seen.add(src)

            async with session.get(src) as response:
                if response.status != 200:
                    continue

                data = await response.read()

            if len(data) > MAX_UPLOAD:
                raise ValueError("Файл больше 50 МБ")

            result.append(("animation" if gif_bytes(data) else kind, data))

    return result


async def repost_link(
    m,
    prefix,
    priv_id,
    username,
    msg_id,
):

    # Публичный канал: скачиваем файлы и отправляем заново.
    if username:
        try:
            items = await fetch_media(
                username,
                msg_id,
            )

        except Exception:
            logger.exception("fetch_media failed, пробую copy_message")

            items = []

        if items:
            publish_items(m, items, prefix)
            return

    # Запасной вариант: copy_message.
    from_chat = f"@{username}" if username else int(f"-100{priv_id}")

    enqueue(m, [("copy", f"{from_chat}:{msg_id}")], prefix=prefix)


@dp.message(F.text.func(lambda t: bool(LINK_RE.search(t))))
async def on_link(m: Message):

    if not is_admin(m):
        return

    done = 0

    for index, (priv_id, username, msg_id) in enumerate(LINK_RE.findall(m.text)):
        try:
            await repost_link(
                m,
                f"{index}:",
                priv_id,
                username,
                msg_id,
            )

            done += 1

        except Exception as e:
            logger.exception("link repost failed")

            await m.answer(f"❌ {username or priv_id}/{msg_id}: {e}")

    if done:
        await m.answer(f"В очереди постов: {done}")


# ============================================================
# ССЫЛКИ-ПРЕВЬЮ
# ============================================================

META_RE = re.compile(
    r"<meta\s[^>]*>",
    re.IGNORECASE,
)


def get_preview_url(m: Message):

    lpo = m.link_preview_options

    if lpo and lpo.url:
        return lpo.url

    for ent in m.entities or []:
        if ent.type == "text_link" and ent.url:
            return ent.url

        if ent.type == "url":
            return ent.extract_from(m.text)

    return None


async def download(
    session,
    link,
):

    async with session.get(link) as response:
        if response.status != 200:
            return None, None

        ctype = response.headers.get(
            "Content-Type",
            "",
        ).lower()

        data = await response.read()

    if len(data) > MAX_UPLOAD:
        raise ValueError("Файл больше 50 МБ")

    if ctype.startswith("image/gif") or gif_bytes(data):
        return "animation", data

    if ctype.startswith("image/"):
        return "photo", data

    if ctype.startswith("video/"):
        return "video", data

    return None, None


async def fetch_remote(url: str):
    """
    Ссылка на файл или страницу с og:image / og:video.
    """

    timeout = aiohttp.ClientTimeout(total=60)

    headers = {"User-Agent": "Mozilla/5.0"}

    async with aiohttp.ClientSession(
        headers=headers,
        timeout=timeout,
    ) as session:
        # Ссылка сразу на файл.
        async with session.get(url) as response:
            if response.status != 200:
                return None, None

            ctype = response.headers.get(
                "Content-Type",
                "",
            ).lower()

            page = await response.text(errors="ignore") if "html" in ctype else None

        if page is None:
            return await download(
                session,
                url,
            )

        # Страница: ищем og-теги.
        img = None
        vid = None

        for tag in META_RE.findall(page):
            prop = re.search(
                r'(?:property|name)="og:(image|video)"',
                tag,
                re.IGNORECASE,
            )

            cont = re.search(
                r'content="([^"]+)"',
                tag,
                re.IGNORECASE,
            )

            if not prop or not cont:
                continue

            link = urljoin(
                url,
                html.unescape(cont.group(1)),
            )

            if prop.group(1).lower() == "video" and not vid:
                vid = link

            elif prop.group(1).lower() == "image" and not img:
                img = link

        link = vid or img

        if not link:
            return None, None

        return await download(
            session,
            link,
        )


@dp.message(
    F.text,
    lambda m: bool(get_preview_url(m)),
)
async def on_text_with_preview(m: Message):

    if not is_admin(m):
        return

    url = get_preview_url(m)

    try:
        kind, data = await fetch_remote(url)

        if not data:
            await m.answer(f"❌ Не нашёл картинку или видео по ссылке: {url}")

            return

        enqueue(m, [(kind, data)])
        await m.answer("Добавлено в очередь")

    except Exception as e:
        logger.exception("preview repost failed")

        await m.answer(f"❌ Ошибка: {html.escape(str(e))}")


# ============================================================
# ВСЁ ОСТАЛЬНОЕ
# Этот обработчик должен находиться последним.
# ============================================================


@dp.message()
async def fallback(m: Message):

    uid = m.from_user.id if m.from_user else None

    if not is_admin(m):
        await m.answer(f"⛔ Нет доступа. Твой ID: {uid}")

        return

    await m.answer(
        f"Не знаю, как опубликовать это сообщение "
        f"(тип: {m.content_type}).\n"
        "Поддерживаются фото, видео, GIF, файлы, "
        "посты из расширенного редактора и ссылки."
    )


# ============================================================
# ЗАПУСК
# ============================================================


def get_token():
    return TOKEN.strip() or os.getenv("SHIMARIN_TOKEN", "").strip()


async def main():
    global bot
    token = get_token()
    if not token:
        raise SystemExit("Задай SHIMARIN_TOKEN или укажи TOKEN в bot.py.")
    try:
        initialize_admins()
    except (OSError, ValueError) as exc:
        raise SystemExit(
            "Проверь формат settings.json, списки ID и права на запись. Настройки не перезаписаны."
        ) from exc
    bot = Bot(token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))

    await bot.set_my_commands(
        [
            BotCommand(
                command="start",
                description="Справка",
            ),
            BotCommand(
                command="help",
                description="Все команды и примеры",
            ),
            BotCommand(
                command="settings",
                description="⚙️ Настройки канала",
            ),
            BotCommand(
                command="caption",
                description="Задать подпись",
            ),
            BotCommand(
                command="every",
                description="Подпись каждому N-му посту",
            ),
            BotCommand(
                command="group",
                description="Картинок в группе (1–10)",
            ),
            BotCommand(
                command="delay",
                description="Задержка отправки в канал",
            ),
            BotCommand(
                command="nocaption",
                description="Отключить подпись",
            ),
            BotCommand(
                command="status",
                description="Текущие настройки",
            ),
            BotCommand(
                command="publish",
                description="Опубликовать N картинок и остановиться",
            ),
            BotCommand(
                command="queue",
                description="Состояние очереди",
            ),
            BotCommand(
                command="test",
                description="Проверить доступ к каналу",
            ),
        ]
    )

    logger.info("Команды зарегистрированы")

    global queue, changed
    queue = Queue("queue.sqlite3", bot.id, CHANNEL_ID, unknown_mode())
    changed = asyncio.Event()
    task = asyncio.create_task(worker())
    try:
        await dp.start_polling(bot, close_bot_session=False)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        queue.db.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
