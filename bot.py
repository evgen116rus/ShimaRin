import asyncio
import html
import json
import logging
import re
import time

from urllib.parse import urljoin

import aiohttp

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    BotCommand,
    BufferedInputFile,
    InputMediaPhoto,
    InputMediaVideo,
    LinkPreviewOptions,
    Message,
)

logging.basicConfig(level=logging.INFO)

# ============================================================
# НАСТРОЙКИ
# ============================================================

TOKEN = ""

CHANNEL_ID = -1002188730333

ADMINS = {
    105011935,
    1951524388,
    5594255687,
    6978093886,
    418379762,
}

DEFAULT_CAPTION = (
    '<a href="https://t.me/boost/kavaikiti">поддержи канал бустом</a> '
    "https://t.me/boost/kavaikiti"
)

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

bot = Bot(
    TOKEN,
    default=DefaultBotProperties(
        parse_mode=ParseMode.HTML
    )
)

dp = Dispatcher()

# ============================================================
# ОЧЕРЕДЬ И ЗАЩИТА ОТ FLOOD CONTROL
# ============================================================

SEND_METHODS = {
    "sendPhoto",
    "sendVideo",
    "sendAnimation",
    "sendDocument",
    "sendMediaGroup",
    "copyMessage",
}

_send_lock = asyncio.Lock()

_last_send = 0.0

_pending_sends = 0

_active_send = False


def get_queue_status():
    waiting = _pending_sends
    active = _active_send
    total = waiting + int(active)

    return waiting, active, total


async def flood_guard(make_request, bot, method):
    """
    Последовательная отправка публикаций в канал.
    Учитывает дополнительную задержку и ограничения Telegram.
    """

    global _last_send
    global _pending_sends
    global _active_send

    api = getattr(method, "__api_method__", "")

    target_chat = str(
        getattr(method, "chat_id", "")
    )

    # Не затрагиваем сообщения, отправляемые не в канал.
    if (
        api not in SEND_METHODS
        or target_chat != str(CHANNEL_ID)
    ):
        return await make_request(bot, method)

    _pending_sends += 1

    queued = True

    try:
        async with _send_lock:

            _pending_sends -= 1
            queued = False

            _active_send = True

            try:
                # Дополнительная задержка из /delay
                send_delay = get_send_delay()

                if send_delay > 0:
                    logging.info(
                        "Дополнительная задержка отправки: %s сек.",
                        send_delay,
                    )

                    await asyncio.sleep(send_delay)

                # Повторные попытки при ограничениях Telegram
                for attempt in range(6):

                    wait = POST_GAP - (
                        time.monotonic() - _last_send
                    )

                    if wait > 0:
                        await asyncio.sleep(wait)

                    try:
                        result = await make_request(bot, method)

                        _last_send = time.monotonic()

                        return result

                    except TelegramRetryAfter as e:

                        logging.warning(
                            "Flood control. Ожидание %s сек.",
                            e.retry_after,
                        )

                        if attempt == 5:
                            raise

                        await asyncio.sleep(
                            e.retry_after + 1
                        )

                        _last_send = time.monotonic()

            finally:
                _active_send = False

    finally:
        if queued:
            _pending_sends -= 1


bot.session.middleware(flood_guard)

# ============================================================
# АЛЬБОМЫ
# ============================================================

albums = {}


# ============================================================
# НАСТРОЙКИ И ПОДПИСЬ
# ============================================================

def load_settings() -> dict:

    try:
        with open(
            SETTINGS_FILE,
            "r",
            encoding="utf-8",
        ) as f:
            data = json.load(f)

            return data if isinstance(data, dict) else {}

    except (
        FileNotFoundError,
        json.JSONDecodeError,
        OSError,
    ):
        return {}


def save_settings(data: dict) -> None:

    with open(
        SETTINGS_FILE,
        "w",
        encoding="utf-8",
    ) as f:

        json.dump(
            data,
            f,
            ensure_ascii=False,
            indent=4,
        )


def get_caption() -> str:

    return load_settings().get(
        "caption",
        DEFAULT_CAPTION,
    )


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

    try:
        counter = int(settings.get("counter", 0))
    except (TypeError, ValueError):
        counter = 0

    counter += 1

    settings["counter"] = counter

    save_settings(settings)

    caption = settings.get(
        "caption",
        DEFAULT_CAPTION,
    )

    if caption and counter % get_every() == 0:
        return caption

    return None


def is_admin(m: Message) -> bool:

    return (
        not ADMINS
        or (
            m.from_user is not None
            and m.from_user.id in ADMINS
        )
    )


# ============================================================
# КОМАНДЫ
# ============================================================

@dp.message(Command("start"))
async def start(m: Message):

    if not is_admin(m):
        return

    await m.answer(
        "Пришли или перешли мне картинки, видео, GIF, "
        "пост из расширенного редактора или ссылку на пост.\n\n"

        "/caption текст — задать подпись\n"
        "/every N — добавлять подпись к каждому N-му посту\n"
        "/delay N — задержка перед отправкой в секундах\n"
        "/nocaption — отключить подпись\n"
        "/status — текущие настройки\n"
        "/queue — состояние очереди отправки\n"
        "/test — проверка доступа к каналу"
    )


# ============================================================
# ОБРАБОТКА ПОДПИСЕЙ
# ============================================================

MD_LINK_RE = re.compile(
    r'\[([^\]]+)\]\((?:<a href="[^"]*">)?'
    r'(https?://[^)\s<]+)(?:</a>)?\)'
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
    re.I,
)


def build_caption(
    m: Message,
    command: CommandObject,
) -> str:

    has_formatting = any(
        e.type not in AUTO_ENTITIES
        for e in (m.entities or [])
    )

    if has_formatting:

        parts = m.html_text.split(None, 1)

        caption = (
            parts[1]
            if len(parts) > 1
            else ""
        )

    else:

        raw = command.args or ""

        caption = (
            raw
            if HTML_TAG_RE.search(raw)
            else html.escape(raw, quote=False)
        )

    return MD_LINK_RE.sub(
        r'<a href="\2">\1</a>',
        caption,
    ).strip()


@dp.message(Command("caption"))
async def set_caption(
    m: Message,
    command: CommandObject,
):

    if not is_admin(m):
        return

    if not command.args:

        await m.answer(
            "Использование: /caption текст подписи"
        )

        return

    caption = build_caption(m, command)

    if not caption:

        await m.answer(
            "Подпись получилась пустой."
        )

        return

    try:

        await m.answer(
            caption,
            link_preview_options=LinkPreviewOptions(
                is_disabled=True
            ),
        )

    except Exception as e:

        await m.answer(
            f"❌ Не удалось разобрать подпись: {e}"
        )

        return

    settings = load_settings()

    settings["caption"] = caption

    save_settings(settings)

    note = ""

    plain_caption = re.sub(
        r"<[^>]+>",
        "",
        caption,
    )

    if len(plain_caption) > CAPTION_LIMIT:

        note = (
            f"\n⚠️ Подпись длиннее {CAPTION_LIMIT} символов. "
            "Telegram может не принять её к медиа."
        )

    await m.answer(
        "Подпись сохранена ✅\n"
        f"Добавляется к каждому {get_every()}-му посту."
        + note
    )


@dp.message(Command("every"))
async def set_every(
    m: Message,
    command: CommandObject,
):

    if not is_admin(m):
        return

    try:

        n = int(
            (command.args or "").strip()
        )

    except ValueError:

        n = 0

    if n < 1:

        await m.answer(
            "Использование: /every 10\n"
            "1 = подпись к каждому посту."
        )

        return

    settings = load_settings()

    settings["every"] = n

    settings["counter"] = 0

    save_settings(settings)

    await m.answer(
        f"Готово ✅ Подпись будет у каждого {n}-го поста. "
        "Счётчик сброшен."
    )


@dp.message(Command("delay"))
async def set_send_delay(
    m: Message,
    command: CommandObject,
):

    if not is_admin(m):
        return

    raw_value = (
        (command.args or "")
        .strip()
        .replace(",", ".")
    )

    try:

        delay = float(raw_value)

        if delay < 0 or delay > 86400:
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

    settings = load_settings()

    settings["send_delay"] = delay

    save_settings(settings)

    if delay == 0:

        await m.answer(
            "Дополнительная задержка отключена ✅"
        )

    else:

        await m.answer(
            f"Задержка перед отправкой установлена: {delay:g} сек. ✅"
        )


@dp.message(Command("nocaption"))
async def no_caption(m: Message):

    if not is_admin(m):
        return

    settings = load_settings()

    settings["caption"] = ""

    save_settings(settings)

    await m.answer(
        "Подпись отключена ✅\n"
        "Чтобы включить снова, используй /caption."
    )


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

    await m.answer(
        f"Канал: {CHANNEL_ID}\n"
        f"Задержка перед отправкой: {get_send_delay():g} сек.\n"
        f"Подпись добавляется к каждому {every}-му посту.\n"
        f"Опубликовано постов (счётчик): {counter}\n"
        f"Подпись будет у поста через: {until}\n\n"
        f"Подпись:\n{get_caption() or '- нет -'}",
        link_preview_options=LinkPreviewOptions(
            is_disabled=True
        ),
    )


@dp.message(Command("queue"))
async def cmd_queue(m: Message):

    if not is_admin(m):
        return

    waiting, active, total = get_queue_status()

    await m.answer(
        "📬 <b>Очередь отправки</b>\n\n"
        f"⏳ Ожидают отправки: <b>{waiting}</b>\n"
        f"📤 Сейчас отправляется: "
        f"<b>{'Да' if active else 'Нет'}</b>\n"
        f"📊 Всего запросов: <b>{total}</b>"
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
            f"Канал: {chat.title}\n"
            f"Статус бота: {me.status}"
        )

    except Exception as e:

        await m.answer(
            f"❌ {e}"
        )


# ============================================================
# АЛЬБОМЫ
# ============================================================

def make_media(
    kind: str,
    media,
    caption,
):

    if kind == "video":

        return InputMediaVideo(
            media=media,
            caption=caption,
        )

    return InputMediaPhoto(
        media=media,
        caption=caption,
    )


def queue_album(
    m: Message,
    kind: str,
    file_id: str,
):

    gid = m.media_group_id

    if gid not in albums:

        albums[gid] = []

        asyncio.create_task(
            send_album(gid, m)
        )

    albums[gid].append(
        (kind, file_id)
    )


async def send_album(
    group_id: str,
    reply_to: Message,
):

    await asyncio.sleep(ALBUM_WAIT)

    items = albums.pop(
        group_id,
        [],
    )

    if not items:
        return

    caption = next_caption()

    try:

        for i in range(0, len(items), 10):

            chunk = items[i:i + 10]

            media = [
                make_media(
                    kind,
                    fid,
                    caption if (i == 0 and j == 0) else None,
                )
                for j, (kind, fid) in enumerate(chunk)
            ]

            await bot.send_media_group(
                CHANNEL_ID,
                media,
            )

        await reply_to.answer(
            f"✅ Опубликовано файлов: {len(items)}"
        )

    except Exception as e:

        logging.exception(
            "album send failed"
        )

        await reply_to.answer(
            f"❌ Ошибка: {e}"
        )


# ============================================================
# ФОТО / ВИДЕО / GIF / ФАЙЛЫ
# ============================================================

@dp.message(F.photo)
async def on_photo(m: Message):

    if not is_admin(m):
        return

    file_id = m.photo[-1].file_id

    if m.media_group_id:

        queue_album(
            m,
            "photo",
            file_id,
        )

        return

    try:

        await bot.send_photo(
            CHANNEL_ID,
            file_id,
            caption=next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "send photo failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


@dp.message(F.video)
async def on_video(m: Message):

    if not is_admin(m):
        return

    file_id = m.video.file_id

    if m.media_group_id:

        queue_album(
            m,
            "video",
            file_id,
        )

        return

    try:

        await bot.send_video(
            CHANNEL_ID,
            file_id,
            caption=next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "send video failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


@dp.message(F.animation)
async def on_animation(m: Message):

    if not is_admin(m):
        return

    try:

        await bot.send_animation(
            CHANNEL_ID,
            m.animation.file_id,
            caption=next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "send animation failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


@dp.message(
    F.document
    & F.document.mime_type.startswith("image/")
)
async def on_image_document(m: Message):

    if not is_admin(m):
        return

    try:

        await bot.send_document(
            CHANNEL_ID,
            m.document.file_id,
            caption=next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "send image document failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


@dp.message(
    F.document
    & F.document.mime_type.startswith("video/")
)
async def on_video_document(m: Message):

    if not is_admin(m):
        return

    try:

        await bot.send_document(
            CHANNEL_ID,
            m.document.file_id,
            caption=next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "send video document failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


# ============================================================
# ПОСТЫ ИЗ РАСШИРЕННОГО РЕДАКТОРА
# ============================================================

def get_rich(m: Message):

    rm = (
        getattr(m, "rich_message", None)
        or (m.model_extra or {}).get("rich_message")
    )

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

        if (
            t == "photo"
            and isinstance(node.get("photo"), list)
            and node["photo"]
        ):

            photo = node["photo"][-1]

            if isinstance(photo, dict) and photo.get("file_id"):

                out.append(
                    ("photo", photo["file_id"])
                )

            return

        if t in ("video", "animation"):

            obj = node.get(t)

            if isinstance(obj, dict) and obj.get("file_id"):

                out.append(
                    (t, obj["file_id"])
                )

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

            found.add(
                node["type"]
            )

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


async def publish_items(
    items: list,
    caption,
):

    media_items = [
        (k, f)
        for k, f in items
        if k in ("photo", "video")
    ]

    animations = [
        f
        for k, f in items
        if k == "animation"
    ]

    first = True

    for i in range(0, len(media_items), 10):

        chunk = media_items[i:i + 10]

        if len(chunk) == 1:

            kind, fid = chunk[0]

            cap = caption if first else None

            if kind == "photo":

                await bot.send_photo(
                    CHANNEL_ID,
                    fid,
                    caption=cap,
                )

            else:

                await bot.send_video(
                    CHANNEL_ID,
                    fid,
                    caption=cap,
                )

        else:

            media = [
                make_media(
                    kind,
                    fid,
                    caption if (first and j == 0) else None,
                )
                for j, (kind, fid) in enumerate(chunk)
            ]

            await bot.send_media_group(
                CHANNEL_ID,
                media,
            )

        first = False

    for fid in animations:

        await bot.send_animation(
            CHANNEL_ID,
            fid,
            caption=caption if first else None,
        )

        first = False


@dp.message(
    lambda m: get_rich(m) is not None
)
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

        logging.info(
            "rich message without media: %s",
            rich,
        )

        await m.answer(
            "❌ В этом посте не нашёл картинок. Типы блоков: "
            + (", ".join(sorted(types)) or "нет")
        )

        return

    try:

        await publish_items(
            items,
            next_caption(),
        )

        await m.answer(
            f"✅ Опубликовано файлов: {len(items)}"
        )

    except Exception as e:

        logging.exception(
            "rich repost failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


# ============================================================
# ОТПРАВКА СКАЧАННЫХ ФАЙЛОВ
# ============================================================

async def send_single(
    kind: str,
    data: bytes,
    caption,
):

    if kind == "photo":

        await bot.send_photo(
            CHANNEL_ID,
            BufferedInputFile(
                data,
                "image.jpg",
            ),
            caption=caption,
        )

    elif kind == "animation":

        await bot.send_animation(
            CHANNEL_ID,
            BufferedInputFile(
                data,
                "anim.mp4",
            ),
            caption=caption,
        )

    else:

        await bot.send_video(
            CHANNEL_ID,
            BufferedInputFile(
                data,
                "video.mp4",
            ),
            caption=caption,
            supports_streaming=True,
        )


# ============================================================
# ССЫЛКИ T.ME
# ============================================================

LINK_RE = re.compile(
    r"https?://(?:www\.)?t\.me/(?:c/(\d+)|([A-Za-z0-9_]{4,}))/(\d+)"
)

MEDIA_RE = re.compile(
    r"tgme_widget_message_photo_wrap[^>]*?background-image:url\('([^']+)'\)"
    r"|(<video[^>]*>)"
)

SRC_RE = re.compile(
    r'\ssrc="([^"]+)"'
)


async def fetch_media(
    username: str,
    msg_id: str,
):

    """
    Возвращает список:
    [(kind, bytes)]
    kind: photo / video / animation
    """

    url = (
        f"https://t.me/{username}/{msg_id}"
        "?embed=1&mode=tme"
    )

    timeout = aiohttp.ClientTimeout(
        total=120
    )

    headers = {
        "User-Agent": "Mozilla/5.0"
    }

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

                kind = (
                    "animation"
                    if " loop" in tag
                    else "video"
                )

            src = html.unescape(src)

            if src in seen:
                continue

            seen.add(src)

            async with session.get(src) as response:

                if response.status != 200:
                    continue

                data = await response.read()

            if len(data) > MAX_UPLOAD:

                raise ValueError(
                    "Файл больше 50 МБ"
                )

            result.append(
                (kind, data)
            )

    return result


async def repost_link(
    priv_id,
    username,
    msg_id,
    caption,
):

    # Публичный канал: скачиваем файлы и отправляем заново.
    if username:

        try:

            items = await fetch_media(
                username,
                msg_id,
            )

        except Exception:

            logging.exception(
                "fetch_media failed, пробую copy_message"
            )

            items = []

        if len(items) == 1:

            await send_single(
                items[0][0],
                items[0][1],
                caption,
            )

            return

        if len(items) > 1:

            if all(
                k in ("photo", "video")
                for k, _ in items
            ):

                media = [
                    make_media(
                        kind,
                        BufferedInputFile(
                            data,
                            f"{i}.{'jpg' if kind == 'photo' else 'mp4'}",
                        ),
                        caption if i == 0 else None,
                    )
                    for i, (kind, data) in enumerate(items[:10])
                ]

                await bot.send_media_group(
                    CHANNEL_ID,
                    media,
                )

            else:

                for i, (kind, data) in enumerate(items):

                    await send_single(
                        kind,
                        data,
                        caption if i == 0 else None,
                    )

            return

    # Запасной вариант: copy_message.
    from_chat = (
        f"@{username}"
        if username
        else int(f"-100{priv_id}")
    )

    await bot.copy_message(
        CHANNEL_ID,
        from_chat,
        int(msg_id),
        caption=caption or "",
    )


@dp.message(
    F.text.func(
        lambda t: bool(LINK_RE.search(t))
    )
)
async def on_link(m: Message):

    if not is_admin(m):
        return

    done = 0

    for priv_id, username, msg_id in LINK_RE.findall(m.text):

        try:

            await repost_link(
                priv_id,
                username,
                msg_id,
                next_caption(),
            )

            done += 1

        except Exception as e:

            logging.exception(
                "link repost failed"
            )

            await m.answer(
                f"❌ {username or priv_id}/{msg_id}: {e}"
            )

    if done:

        await m.answer(
            f"✅ Опубликовано постов: {done}"
        )


# ============================================================
# ССЫЛКИ-ПРЕВЬЮ
# ============================================================

META_RE = re.compile(
    r"<meta\s[^>]*>",
    re.I,
)


def get_preview_url(m: Message):

    lpo = m.link_preview_options

    if lpo and lpo.url:
        return lpo.url

    for ent in (m.entities or []):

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

        raise ValueError(
            "Файл больше 50 МБ"
        )

    if ctype.startswith("image/gif"):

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

    timeout = aiohttp.ClientTimeout(
        total=60
    )

    headers = {
        "User-Agent": "Mozilla/5.0"
    }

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

            page = (
                await response.text(errors="ignore")
                if "html" in ctype
                else None
            )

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
                re.I,
            )

            cont = re.search(
                r'content="([^"]+)"',
                tag,
                re.I,
            )

            if not prop or not cont:
                continue

            link = urljoin(
                url,
                html.unescape(cont.group(1)),
            )

            if (
                prop.group(1).lower() == "video"
                and not vid
            ):

                vid = link

            elif (
                prop.group(1).lower() == "image"
                and not img
            ):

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

            await m.answer(
                f"❌ Не нашёл картинку или видео по ссылке: {url}"
            )

            return

        await send_single(
            kind,
            data,
            next_caption(),
        )

        await m.answer(
            "✅ Опубликовано"
        )

    except Exception as e:

        logging.exception(
            "preview repost failed"
        )

        await m.answer(
            f"❌ Ошибка: {e}"
        )


# ============================================================
# ВСЁ ОСТАЛЬНОЕ
# Этот обработчик должен находиться последним.
# ============================================================

@dp.message()
async def fallback(m: Message):

    uid = (
        m.from_user.id
        if m.from_user
        else None
    )

    if not is_admin(m):

        await m.answer(
            f"⛔ Нет доступа. Твой ID: {uid}"
        )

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

async def main():

    await bot.set_my_commands([
        BotCommand(
            command="start",
            description="Справка",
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
            command="queue",
            description="Состояние очереди",
        ),
        BotCommand(
            command="test",
            description="Проверить доступ к каналу",
        ),
    ])

    logging.info(
        "Бот запущен"
    )

    await dp.start_polling(bot)


if __name__ == "__main__":

    asyncio.run(main())
