"""
Telegram-бот реферальной программы (звёзды за подписки).
Один файл. База — SQLite.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import os
from contextlib import suppress
from typing import Any

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    TelegramObject,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

import aiosqlite

# ---------------------------------------------------------------------------
# Настройки
# ---------------------------------------------------------------------------

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ENV_ADMINS = {int(x) for x in os.getenv("ADMINS", "956327348").split(",") if x.strip().isdigit()}
ADMIN_STARS = 9_999_999

CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "DarknessZvesd").replace("@", "")
CHANNEL_INVITE = os.getenv("CHANNEL_INVITE", f"https://t.me/{CHANNEL_USERNAME}")
CHANNEL_ID_ENV = os.getenv("CHANNEL_ID", "").strip()
CHANNEL_ID = int(CHANNEL_ID_ENV) if CHANNEL_ID_ENV.lstrip("-").isdigit() else None

REQ_CHANNEL_ENV = os.getenv("REQUESTS_CHANNEL_ID", "").strip()
REQUESTS_CHANNEL_ID = int(REQ_CHANNEL_ENV) if REQ_CHANNEL_ENV.lstrip("-").isdigit() else None

STARS_PER_REFERRAL = 1
DB_PATH = os.getenv("DB_PATH", "star_bot.db")
USERS_PER_PAGE = 8

GIFT_TITLES = {
    "💝": "Сердечко", "❤️": "Сердечко", "🧸": "Плюшевый мишка",
    "🎁": "Подарок", "🌹": "Роза", "🎂": "Торт", "💐": "Букет",
    "🚀": "Ракета", "🍾": "Шампанское", "🏆": "Кубок", "👑": "Корона",
    "💍": "Кольцо", "💎": "Кристалл", "🎈": "Шарики", "⭐": "Звезда",
}

FALLBACK_GIFTS = [
    {"id": "5170145012310081615", "sticker": "💝", "title": "Сердечко", "stars": 15, "limited": False},
    {"id": "5170233102089322756", "sticker": "🧸", "title": "Плюшевый мишка", "stars": 15, "limited": False},
    {"id": "5170250947678437525", "sticker": "🎁", "title": "Подарок", "stars": 25, "limited": False},
    {"id": "5168103777563050263", "sticker": "🌹", "title": "Роза", "stars": 25, "limited": False},
    {"id": "5170144170496491616", "sticker": "🎂", "title": "Торт", "stars": 50, "limited": False},
    {"id": "5170314324215857265", "sticker": "💐", "title": "Букет", "stars": 50, "limited": False},
    {"id": "5170564780938756245", "sticker": "🚀", "title": "Ракета", "stars": 50, "limited": False},
    {"id": "6028601630662853006", "sticker": "🍾", "title": "Шампанское", "stars": 50, "limited": False},
    {"id": "5168043875654172773", "sticker": "🏆", "title": "Кубок", "stars": 100, "limited": False},
    {"id": "5170690322832818290", "sticker": "💍", "title": "Кольцо", "stars": 100, "limited": False},
    {"id": "5170521118301225164", "sticker": "💎", "title": "Кристалл", "stars": 100, "limited": False},
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("star-bot")

# ---------------------------------------------------------------------------
# База данных
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    username TEXT,
    full_name TEXT,
    referrer_id INTEGER,
    stars INTEGER NOT NULL DEFAULT 0,
    withdrawn_stars INTEGER NOT NULL DEFAULT 0,
    referrals_count INTEGER NOT NULL DEFAULT 0,
    is_admin INTEGER NOT NULL DEFAULT 0,
    banned INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pending_referrals (
    user_id INTEGER PRIMARY KEY,
    referrer_id INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS withdrawals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    gift_id TEXT NOT NULL,
    gift_title TEXT NOT NULL,
    gift_sticker TEXT NOT NULL,
    stars INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    admin_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS support_threads (
    user_id INTEGER PRIMARY KEY,
    open INTEGER NOT NULL DEFAULT 1,
    admin_id INTEGER,
    unread_user INTEGER NOT NULL DEFAULT 0,
    unread_admin INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS support_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    sender TEXT NOT NULL,
    text TEXT,
    has_media INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
"""


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA)
        for sql in (
            "ALTER TABLE users ADD COLUMN is_admin INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE users ADD COLUMN banned INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE support_threads ADD COLUMN admin_id INTEGER",
            "ALTER TABLE support_threads ADD COLUMN unread_user INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE support_threads ADD COLUMN unread_admin INTEGER NOT NULL DEFAULT 0",
        ):
            with suppress(Exception):
                await db.execute(sql)
        await db.commit()


def now_iso():
    return dt.datetime.utcnow().isoformat()


async def db_fetchone(query, params=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        row = await cur.fetchone()
        return tuple(row) if row else None


async def db_fetchall(query, params=()):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        return [tuple(r) for r in await cur.fetchall()]


async def db_execute(query, params=()):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(query, params)
        await db.commit()


USER_COLS = ("id, username, full_name, referrer_id, stars, withdrawn_stars, "
             "referrals_count, is_admin, banned, created_at")


async def get_user(user_id: int):
    return await db_fetchone(f"SELECT {USER_COLS} FROM users WHERE id=?", (user_id,))


async def get_user_by_username(username: str):
    username = username.lstrip("@").lower()
    return await db_fetchone(
        f"SELECT {USER_COLS} FROM users WHERE lower(username)=?", (username,)
    )


async def count_users(banned: bool | None = None):
    if banned is None:
        row = await db_fetchone("SELECT COUNT(*) FROM users")
    else:
        row = await db_fetchone("SELECT COUNT(*) FROM users WHERE banned=?", (1 if banned else 0,))
    return row[0] if row else 0


async def list_users(page: int = 0):
    offset = page * USERS_PER_PAGE
    return await db_fetchall(
        f"SELECT {USER_COLS} FROM users ORDER BY id LIMIT ? OFFSET ?",
        (USERS_PER_PAGE, offset),
    )


async def search_users(query: str, limit: int = 10):
    q = f"%{query.lower()}%"
    return await db_fetchall(
        f"SELECT {USER_COLS} FROM users WHERE lower(username) LIKE ? OR lower(full_name) LIKE ? "
        f"OR CAST(id AS TEXT) LIKE ? ORDER BY id LIMIT ?",
        (q, q, q, limit),
    )


async def top_referrers(limit: int = 10):
    return await db_fetchall(
        f"SELECT {USER_COLS} FROM users WHERE referrals_count>0 "
        f"ORDER BY referrals_count DESC, stars DESC LIMIT ?",
        (limit,),
    )


async def user_withdrawals(user_id: int, limit: int = 10):
    return await db_fetchall(
        "SELECT id, gift_title, gift_sticker, stars, status, created_at "
        "FROM withdrawals WHERE user_id=? ORDER BY id DESC LIMIT ?",
        (user_id, limit),
    )


async def upsert_user(user_id, username, full_name):
    existing = await get_user(user_id)
    ts = now_iso()
    if existing is None:
        await db_execute(
            "INSERT INTO users(id, username, full_name, stars, withdrawn_stars, referrals_count, "
            "is_admin, banned, created_at, updated_at) VALUES (?,?,?,0,0,0,0,0,?,?)",
            (user_id, username, full_name, ts, ts),
        )
    else:
        await db_execute(
            "UPDATE users SET username=?, full_name=?, updated_at=? WHERE id=?",
            (username, full_name, ts, user_id),
        )
    user = await get_user(user_id)
    assert user is not None
    return user


async def is_banned(user_id):
    u = await get_user(user_id)
    return bool(u and u[8])


async def is_admin(user_id):
    if user_id in ENV_ADMINS:
        return True
    u = await get_user(user_id)
    return bool(u and u[7])


async def ensure_admin(user_id):
    existing = await get_user(user_id)
    ts = now_iso()
    if existing is None:
        await db_execute(
            "INSERT INTO users(id, username, full_name, stars, withdrawn_stars, referrals_count, "
            "is_admin, banned, created_at, updated_at) VALUES (?,?,?,?,0,0,1,0,?,?)",
            (user_id, "admin", "Админ", ADMIN_STARS, ts, ts),
        )
    else:
        await db_execute(
            "UPDATE users SET is_admin=1, stars=MAX(stars,?), updated_at=? WHERE id=?",
            (ADMIN_STARS, ts, user_id),
        )


async def set_admin(user_id, value):
    await db_execute("UPDATE users SET is_admin=?, updated_at=? WHERE id=?",
                     (1 if value else 0, now_iso(), user_id))


async def set_banned(user_id, value):
    await db_execute("UPDATE users SET banned=?, updated_at=? WHERE id=?",
                     (1 if value else 0, now_iso(), user_id))


async def all_user_ids():
    return [r[0] for r in await db_fetchall("SELECT id FROM users WHERE banned=0")]


async def set_pending_referral(user_id, referrer_id):
    if user_id == referrer_id:
        return
    if await db_fetchone("SELECT user_id FROM pending_referrals WHERE user_id=?", (user_id,)):
        await db_execute(
            "UPDATE pending_referrals SET referrer_id=?, created_at=? WHERE user_id=?",
            (referrer_id, now_iso(), user_id),
        )
    else:
        await db_execute(
            "INSERT INTO pending_referrals(user_id, referrer_id, created_at) VALUES (?,?,?)",
            (user_id, referrer_id, now_iso()),
        )


async def confirm_pending_referral(user_id):
    pending = await db_fetchone("SELECT referrer_id FROM pending_referrals WHERE user_id=?", (user_id,))
    if not pending:
        return None
    referrer_id = pending[0]
    referrer = await get_user(referrer_id)
    if not referrer:
        await db_execute("DELETE FROM pending_referrals WHERE user_id=?", (user_id,))
        return None
    user = await get_user(user_id)
    if user and user[3] is None:
        await db_execute("UPDATE users SET referrer_id=? WHERE id=?", (referrer_id, user_id))
    await db_execute(
        "UPDATE users SET referrals_count=referrals_count+1, stars=stars+?, updated_at=? WHERE id=?",
        (STARS_PER_REFERRAL, now_iso(), referrer_id),
    )
    await db_execute("DELETE FROM pending_referrals WHERE user_id=?", (user_id,))
    return await get_user(referrer_id)


async def create_withdrawal(user_id, gift):
    ts = now_iso()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO withdrawals(user_id, gift_id, gift_title, gift_sticker, stars, status, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (user_id, gift["id"], gift["title"], gift["sticker"], gift["stars"], "pending", ts, ts),
        )
        await db.execute(
            "UPDATE users SET withdrawn_stars=withdrawn_stars+?, updated_at=? WHERE id=?",
            (gift["stars"], ts, user_id),
        )
        await db.commit()
        return cur.lastrowid


async def get_withdrawal(wid):
    return await db_fetchone(
        "SELECT id, user_id, gift_id, gift_title, gift_sticker, stars, status, admin_id, created_at "
        "FROM withdrawals WHERE id=?", (wid,),
    )


async def set_withdrawal_status(wid, status, admin_id):
    await db_execute("UPDATE withdrawals SET status=?, admin_id=?, updated_at=? WHERE id=?",
                     (status, admin_id, now_iso(), wid))


async def refund_withdrawal(wid):
    w = await get_withdrawal(wid)
    if not w:
        return
    user_id, stars = w[1], w[5]
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET withdrawn_stars=MAX(0, withdrawn_stars-?), updated_at=? WHERE id=?",
            (stars, now_iso(), user_id),
        )
        await db.execute("UPDATE withdrawals SET status='rejected', updated_at=? WHERE id=?",
                         (now_iso(), wid))
        await db.commit()


async def pending_withdrawals(limit=10):
    return await db_fetchall(
        "SELECT id, user_id, gift_title, gift_sticker, stars, status FROM withdrawals "
        "WHERE status='pending' ORDER BY id DESC LIMIT ?", (limit,),
    )


# ----- поддержка -----------------------------------------------------------

ACTIVE_DIALOG: dict[int, int] = {}  # admin_id -> user_id


async def support_open(user_id: int):
    await db_execute(
        "INSERT INTO support_threads(user_id, open, unread_user, unread_admin, updated_at) "
        "VALUES (?,1,0,1,?) ON CONFLICT(user_id) DO UPDATE SET open=1, updated_at=excluded.updated_at",
        (user_id, now_iso()),
    )


async def support_close(user_id: int):
    await db_execute("UPDATE support_threads SET open=0, updated_at=? WHERE user_id=?",
                     (now_iso(), user_id))


async def support_is_open(user_id: int) -> bool:
    row = await db_fetchone("SELECT open FROM support_threads WHERE user_id=?", (user_id,))
    return bool(row and row[0])


async def support_assign(user_id: int, admin_id: int):
    await db_execute("UPDATE support_threads SET admin_id=?, open=1, updated_at=? WHERE user_id=?",
                     (admin_id, now_iso(), user_id))


async def support_add_message(user_id: int, sender: str, text, has_media: bool):
    ts = now_iso()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO support_messages(user_id, sender, text, has_media, created_at) "
            "VALUES (?,?,?,?,?)",
            (user_id, sender, text, 1 if has_media else 0, ts),
        )
        if sender == "user":
            await db.execute(
                "UPDATE support_threads SET unread_admin=unread_admin+1, updated_at=? WHERE user_id=?",
                (ts, user_id),
            )
        else:
            await db.execute(
                "UPDATE support_threads SET unread_user=unread_user+1, updated_at=? WHERE user_id=?",
                (ts, user_id),
            )
        await db.commit()


async def support_history(user_id: int, limit: int = 10):
    return await db_fetchall(
        "SELECT sender, text, has_media, created_at FROM support_messages "
        "WHERE user_id=? ORDER BY id DESC LIMIT ?", (user_id, limit),
    )


async def open_support_threads():
    return await db_fetchall(
        "SELECT user_id, admin_id, unread_user, unread_admin, updated_at "
        "FROM support_threads WHERE open=1 ORDER BY updated_at DESC"
    )


def _has_media(message) -> bool:
    return bool(message.photo or message.video or message.voice or message.video_note
                or message.audio or message.document or message.sticker or message.animation)


def _msg_preview(message) -> str:
    if message.text:
        return message.text
    for kind in ("photo","video","voice","video_note","audio","document","sticker","animation"):
        if getattr(message, kind, None):
            return f"[{kind}]"
    return "[сообщение]"


async def total_stats():
    row = await db_fetchone(
        "SELECT COUNT(*), COALESCE(SUM(referrals_count),0), COALESCE(SUM(stars),0), "
        "COALESCE(SUM(CASE WHEN banned=1 THEN 1 ELSE 0 END),0), "
        "COALESCE(SUM(CASE WHEN is_admin=1 THEN 1 ELSE 0 END),0) FROM users"
    )
    return row or (0, 0, 0, 0, 0)


# ---------------------------------------------------------------------------
# Telegram API
# ---------------------------------------------------------------------------

async def fetch_available_gifts(session):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/getAvailableGifts"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            data = await resp.json()
    except Exception as exc:
        logger.warning("не удалось получить каталог: %s", exc)
        return []
    if not data.get("ok"):
        return []
    result = []
    for gift in data.get("result", {}).get("gifts", []):
        if gift.get("sold_out_count") or gift.get("require_premium"):
            continue
        sticker = gift.get("sticker") if isinstance(gift.get("sticker"), dict) else {}
        emoji = sticker.get("emoji") or "🎁"
        stars = gift.get("star_count") or 0
        gid = gift.get("id")
        if not gid or not stars:
            continue
        result.append({
            "id": str(gid), "sticker": emoji,
            "title": gift.get("title") or GIFT_TITLES.get(emoji, "Подарок"),
            "stars": int(stars), "limited": bool(gift.get("limited")),
        })
    result.sort(key=lambda g: (g["stars"], g["title"]))
    return result


async def send_gift_api(session, user_id, gift_id, text=None):
    payload = {"user_id": user_id, "gift_id": gift_id}
    if text:
        payload["text"] = text
    async with session.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendGift",
                            json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
        return await resp.json()


# ---------------------------------------------------------------------------
# Бот
# ---------------------------------------------------------------------------

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
router = Router()

GIFTS = []
HTTP_SESSION = None
BOT_USERNAME = ""


class WithdrawSG(StatesGroup):
    pick = State()
    confirm = State()


class AdminSG(StatesGroup):
    stars = State()
    broadcast = State()
    search = State()
    uaction = State()
    reply = State()


class BanMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if user and await is_banned(user.id):
            if isinstance(event, CallbackQuery):
                await event.answer("Доступ запрещён.", show_alert=True)
            elif isinstance(event, Message):
                with suppress(Exception):
                    await event.answer("Ты заблокирован в боте.")
            return
        return await handler(event, data)


# ----- клавиатуры ----------------------------------------------------------

def menu_kb(admin=False):
    b = InlineKeyboardBuilder()
    b.button(text="⭐ Профиль", callback_data="profile")
    b.button(text="👥 Пригласить", callback_data="invite")
    b.button(text="🎁 Вывод", callback_data="withdraw")
    b.button(text="💬 Поддержка", callback_data="support")
    if admin:
        b.button(text="🛠 Админка", callback_data="admin")
    b.button(text="📢 Канал", url=CHANNEL_INVITE)
    b.adjust(2, 2, 1, 1) if admin else b.adjust(2, 2, 1)
    return b.as_markup()


def sub_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📢 Подписаться", url=CHANNEL_INVITE)],
        [InlineKeyboardButton(text="✅ Проверить", callback_data="check_sub")],
    ])


def back_kb(cb="menu"):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="« Назад", callback_data=cb)]
    ])


def gifts_kb(balance):
    b = InlineKeyboardBuilder()
    for g in GIFTS or FALLBACK_GIFTS:
        mark = "✅" if balance >= g["stars"] else "🔒"
        lim = " 📌" if g.get("limited") else ""
        b.button(text=f"{mark} {g['sticker']} {g['title']}{lim} — {g['stars']}⭐",
                 callback_data=f"pick:{g['id']}")
    b.button(text="« Назад", callback_data="menu")
    b.adjust(1)
    return b.as_markup()


def confirm_pick_kb(gift_id):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Да, оформить", callback_data=f"cfrm:{gift_id}"),
        InlineKeyboardButton(text="❌ Отмена", callback_data="withdraw"),
    ]])


def admin_wd_kb(wid):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Выдать подарок", callback_data=f"adm:send:{wid}")],
        [InlineKeyboardButton(text="✅ Одобрить", callback_data=f"adm:approve:{wid}"),
         InlineKeyboardButton(text="❌ Отклонить", callback_data=f"adm:reject:{wid}")],
    ])


def admin_kb():
    b = InlineKeyboardBuilder()
    b.button(text="📊 Статистика", callback_data="adm:stats")
    b.button(text="👥 Пользователи", callback_data="ulist:0")
    b.button(text="🔍 Найти", callback_data="adm:search")
    b.button(text="🏆 Топ", callback_data="adm:top")
    b.button(text="📋 Заявки", callback_data="adm:reqs")
    b.button(text="⭐ Звёзды", callback_data="adm:stars")
    b.button(text="📨 Рассылка", callback_data="adm:broadcast")
    b.button(text="🔄 Подарки", callback_data="adm:reloadgifts")
    b.button(text="💬 Поддержка", callback_data="adm:support")
    b.button(text="« В меню", callback_data="menu")
    b.adjust(2, 2, 2, 1, 1, 1)
    return b.as_markup()


def users_kb(users, page, total):
    b = InlineKeyboardBuilder()
    for u in users:
        uid, uname, fname = u[0], u[1], u[2]
        name = (fname or "—")[:18]
        un = f"@{uname}" if uname else "—"
        b.button(text=f"{name} | {un} | {uid}", callback_data=f"udetail:{uid}")
    b.adjust(1)
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"ulist:{page-1}"))
    pages = max(1, (total + USERS_PER_PAGE - 1) // USERS_PER_PAGE)
    nav.append(InlineKeyboardButton(text=f"{page+1}/{pages}", callback_data="noop"))
    if (page + 1) * USERS_PER_PAGE < total:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"ulist:{page+1}"))
    b.row(*nav)
    b.row(InlineKeyboardButton(text="« К админке", callback_data="admin"))
    return b.as_markup()


def user_detail_kb(u):
    uid, _un, _fn, _ref, stars, withdrawn, refs, adm, banned, _created = u
    avail = max(0, stars - withdrawn)
    b = InlineKeyboardBuilder()
    b.button(text=f"⭐ Выдать звёзды ({avail})", callback_data=f"uact:stars:{uid}")
    if banned:
        b.button(text="✅ Разбанить", callback_data=f"uact:unban:{uid}")
    else:
        b.button(text="🚫 Забанить", callback_data=f"uact:ban:{uid}")
    if adm:
        if uid not in ENV_ADMINS:
            b.button(text="🧹 Снять админку", callback_data=f"uact:removeadmin:{uid}")
    else:
        b.button(text="👑 Дать админку", callback_data=f"uact:addadmin:{uid}")
    b.button(text="📦 Выводы", callback_data=f"uact:withdrawals:{uid}")
    b.button(text="« К списку", callback_data="ulist:0")
    b.adjust(1, 2, 1, 1)
    return b.as_markup()


def user_support_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📜 История", callback_data="sup:history")],
        [InlineKeyboardButton(text="❌ Закрыть диалог", callback_data="close_support")],
    ])


def admin_support_threads_kb(threads):
    b = InlineKeyboardBuilder()
    for user_id, admin_id, unread_user, unread_admin, _ in threads:
        mark = "🔵" if unread_admin else "•"
        b.button(text=f"{mark} Диалог {user_id}", callback_data=f"asup:open:{user_id}")
    b.button(text="« К админке", callback_data="admin")
    b.adjust(1)
    return b.as_markup()


def admin_thread_kb(user_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📜 История", callback_data=f"asup:hist:{user_id}")],
        [InlineKeyboardButton(text="❌ Закрыть диалог", callback_data=f"asup:close:{user_id}")],
        [InlineKeyboardButton(text="« К диалогам", callback_data="adm:support")],
    ])


def cancel_admin_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Отмена", callback_data="admin")]
    ])


# ----- утилиты -------------------------------------------------------------

async def is_subscribed(user_id):
    target = CHANNEL_ID if CHANNEL_ID is not None else f"@{CHANNEL_USERNAME}"
    try:
        m = await bot.get_chat_member(chat_id=target, user_id=user_id)
    except TelegramBadRequest as exc:
        logger.warning("проверка подписки: %s", exc)
        return False
    return m.status in {ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR,
                        ChatMemberStatus.MEMBER, ChatMemberStatus.RESTRICTED}


def ref_link(user_id):
    return f"https://t.me/{BOT_USERNAME}?start={user_id}"


def find_gift(gift_id):
    for g in GIFTS or FALLBACK_GIFTS:
        if g["id"] == gift_id:
            return g
    return None


def gift_line(g):
    lim = " 📌" if g.get("limited") else ""
    return f"{g['sticker']} <b>{g['title']}</b>{lim} — {g['stars']} ⭐"


def profile_text(u):
    _id, uname, fname, _ref, stars, withdrawn, refs, adm, banned, _created = u
    avail = max(0, stars - withdrawn)
    tags = []
    if adm:
        tags.append("👑 админ")
    if banned:
        tags.append("🚫 бан")
    tag_line = f"Статус: {' '.join(tags)}\n" if tags else ""
    uname_line = f"@{uname}" if uname else "—"
    lines = [
        "<b>⭐ Профиль</b>",
        f"Имя: {fname or '—'}",
        f"Юзернейм: {uname_line}",
        f"ID: <code>{_id}</code>",
    ]
    if tag_line:
        lines.append(tag_line.rstrip())
    lines += [
        f"Баланс: <b>{avail}</b> ⭐",
        f"Всего заработано: {stars} ⭐",
        f"Приглашено: <b>{refs}</b> чел.",
    ]
    return "\n".join(lines)


async def resolve_user(text: str):
    """Принимает ID или @username, возвращает строку пользователя или None."""
    if not text:
        return None
    text = text.strip()
    if text.startswith("@"):
        text = text[1:]
    # ID
    if text.lstrip("-").isdigit():
        return await get_user(int(text))
    # по username в базе
    row = await get_user_by_username(text)
    if row:
        return row
    # пробуем через Telegram
    try:
        chat = await bot.get_chat(f"@{text}")
        return await upsert_user(chat.id, chat.username, chat.full_name)
    except Exception:
        return None


def user_label(u):
    if not u:
        return "неизвестно"
    _id, uname, fname = u[0], u[1], u[2]
    name = fname or "—"
    un = f"@{uname}" if uname else "—"
    return f"{name} ({un}), <code>{_id}</code>"


async def notify_channel(text):
    target = REQUESTS_CHANNEL_ID or CHANNEL_ID or f"@{CHANNEL_USERNAME}"
    with suppress(Exception):
        await bot.send_message(target, text)


# ----- старт ---------------------------------------------------------------

@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject):
    user = await upsert_user(message.from_user.id, message.from_user.username,
                             message.from_user.full_name)
    code = command.args
    if code and code.isdigit():
        rid = int(code)
        if rid != message.from_user.id and await get_user(rid) and user[3] is None:
            await set_pending_referral(message.from_user.id, rid)

    admin = await is_admin(message.from_user.id)
    if await is_subscribed(message.from_user.id):
        await confirm_pending_referral(message.from_user.id)
        await message.answer(
            f"С возвращением, {message.from_user.full_name} 👋\n"
            "Зови друзей — за каждого подписавшегося капает ⭐.\n\n"
            f"Твоя ссылка:\n{ref_link(message.from_user.id)}",
            reply_markup=menu_kb(admin), disable_web_page_preview=True,
        )
    else:
        await message.answer(
            "Привет! Чтобы зайти в бота, подпишись на канал и нажми «Проверить».\n\n"
            f"👉 {CHANNEL_INVITE}", reply_markup=sub_kb(),
        )


@router.callback_query(F.data == "check_sub")
async def cb_check(call: CallbackQuery):
    if not await is_subscribed(call.from_user.id):
        await call.answer("Подписка не найдена. Подпишись и попробуй ещё раз.", show_alert=True)
        return
    referrer = await confirm_pending_referral(call.from_user.id)
    admin = await is_admin(call.from_user.id)
    await call.answer("Готово, ты в деле ✅")
    if referrer:
        with suppress(Exception):
            await bot.send_message(
                referrer[0],
                f"🎉 Новый реферал! Тебе прилетело <b>+{STARS_PER_REFERRAL} ⭐</b>.\n"
                f"Всего приглашено: {referrer[6]}.",
            )
    await call.message.edit_text(
        "Спасибо за подписку! Теперь можно зарабатывать звёзды.\n\n"
        f"Твоя ссылка:\n{ref_link(call.from_user.id)}",
        reply_markup=menu_kb(admin), disable_web_page_preview=True,
    )


@router.callback_query(F.data == "menu")
async def cb_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    admin = await is_admin(call.from_user.id)
    await call.message.edit_text("Главное меню:", reply_markup=menu_kb(admin))


@router.callback_query(F.data == "noop")
async def cb_noop(call: CallbackQuery):
    await call.answer()


# ----- профиль / приглашение ----------------------------------------------

@router.callback_query(F.data == "profile")
async def cb_profile(call: CallbackQuery):
    u = await get_user(call.from_user.id) or await upsert_user(
        call.from_user.id, call.from_user.username, call.from_user.full_name)
    text = profile_text(u) + f"\n\n🔗 {ref_link(call.from_user.id)}"
    await call.message.edit_text(text, reply_markup=back_kb(), disable_web_page_preview=True)


@router.callback_query(F.data == "invite")
async def cb_invite(call: CallbackQuery):
    await call.message.edit_text(
        "<b>👥 Как приглашать</b>\n\n"
        "Кидай друзьям свою ссылку. За каждого, кто перейдёт по ней и подпишется на канал, "
        f"тебе прилетает <b>{STARS_PER_REFERRAL} ⭐</b>.\n\n"
        f"🔗 {ref_link(call.from_user.id)}",
        reply_markup=back_kb(), disable_web_page_preview=True,
    )


# ----- вывод ---------------------------------------------------------------

@router.callback_query(F.data == "withdraw")
async def cb_withdraw(call: CallbackQuery, state: FSMContext):
    if not await is_subscribed(call.from_user.id):
        await call.message.edit_text("Сначала нужно подписаться на канал.", reply_markup=sub_kb())
        return
    u = await get_user(call.from_user.id) or await upsert_user(
        call.from_user.id, call.from_user.username, call.from_user.full_name)
    avail = max(0, u[4] - u[5])
    lines = ["<b>🎁 Каталог подарков</b>", "",
             "Выбирай, что хочешь вывести. Если звёзд не хватает — приводи друзей.", ""]
    for g in GIFTS or FALLBACK_GIFTS:
        lines.append(gift_line(g))
    lines += ["", f"💰 Твой баланс: <b>{avail}</b> ⭐"]
    await state.set_state(WithdrawSG.pick)
    await call.message.edit_text("\n".join(lines), reply_markup=gifts_kb(avail))


@router.callback_query(WithdrawSG.pick, F.data.startswith("pick:"))
async def cb_pick(call: CallbackQuery, state: FSMContext):
    g = find_gift(call.data.split(":", 1)[1])
    if not g:
        await call.answer("Подарок не найден", show_alert=True)
        return
    u = await get_user(call.from_user.id)
    avail = max(0, u[4] - u[5])
    if avail < g["stars"]:
        await call.answer(f"Не хватает звёзд. Нужно {g['stars']}, у тебя {avail}.", show_alert=True)
        return
    await state.update_data(gift=g)
    await state.set_state(WithdrawSG.confirm)
    await call.message.edit_text(
        f"Оформляем вывод:\n\n{gift_line(g)}\n\nПосле подачи заявка уйдёт админу. Подтвердить?",
        reply_markup=confirm_pick_kb(g["id"]),
    )


@router.callback_query(WithdrawSG.confirm, F.data.startswith("cfrm:"))
async def cb_confirm(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    g = data.get("gift")
    if not g:
        await call.answer("Что-то пошло не так", show_alert=True)
        await state.clear()
        return
    u = await get_user(call.from_user.id)
    if max(0, u[4] - u[5]) < g["stars"]:
        await call.answer("Недостаточно звёзд", show_alert=True)
        await state.clear()
        return
    wid = await create_withdrawal(call.from_user.id, g)
    await state.clear()
    admin = await is_admin(call.from_user.id)
    base = (f"🎁 <b>Новая заявка #{wid}</b>\n\nОт: {user_label(u)}\nПодарок: {gift_line(g)}")
    await notify_channel(base)
    admin_ids = ENV_ADMINS | {r[0] for r in await db_fetchall("SELECT id FROM users WHERE is_admin=1")}
    for aid in admin_ids:
        with suppress(Exception):
            await bot.send_message(aid, base + "\n\nДействия:", reply_markup=admin_wd_kb(wid))
    await call.message.edit_text(
        f"✅ Заявка <b>#{wid}</b> оформлена!\n\n{gift_line(g)}\n\n"
        "Админ скоро её обработает. Результат придёт сюда.",
        reply_markup=menu_kb(admin),
    )


# ----- заявки: действия ----------------------------------------------------

@router.callback_query(F.data.startswith("adm:"))
async def cb_admin_dispatch(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        await call.answer("Не для тебя", show_alert=True)
        return
    parts = call.data.split(":")
    action = parts[1]

    if action == "menu":
        await state.clear()
        await call.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_kb())
        return
    if action == "stats":
        users, refs, stars, banned, admins = await total_stats()
        wds = await pending_withdrawals(5)
        text = (
            "<b>📊 Статистика</b>\n\n"
            f"Пользователей: <b>{users}</b>\n"
            f"Админов: {admins}\n"
            f"Забанено: {banned}\n"
            f"Рефералов: {refs}\n"
            f"Звёзд в системе: {stars}\n"
            f"Заявок в ожидании: {len(wds)}"
        )
        await call.message.edit_text(text, reply_markup=admin_kb())
        return
    if action == "reqs":
        wds = await pending_withdrawals(20)
        if not wds:
            await call.answer("Заявок нет", show_alert=True)
            return
        lines = ["<b>📋 Заявки в ожидании:</b>", ""]
        for wid, uid, title, sticker, price, status in wds:
            lines.append(f"#{wid} | <code>{uid}</code> | {sticker} {title} — {price}⭐")
        await call.message.edit_text("\n".join(lines), reply_markup=admin_kb())
        return
    if action == "top":
        top = await top_referrers(15)
        if not top:
            await call.answer("Пока никто никого не пригласил.", show_alert=True)
            return
        lines = ["<b>🏆 Топ пригласивших:</b>", ""]
        medals = ["🥇", "🥈", "🥉"]
        for i, u in enumerate(top):
            prefix = medals[i] if i < 3 else f"{i+1}."
            lines.append(f"{prefix} {user_label(u)} — {u[6]} чел. / {u[4]}⭐")
        await call.message.edit_text("\n".join(lines), reply_markup=admin_kb())
        return
    if action == "reloadgifts":
        if HTTP_SESSION:
            fresh = await fetch_available_gifts(HTTP_SESSION)
            if fresh:
                GIFTS.clear()
                GIFTS.extend(fresh)
        await call.answer(f"Обновлено: {len(GIFTS)} подарков", show_alert=True)
        return
    if action == "broadcast":
        await state.set_state(AdminSG.broadcast)
        await call.message.edit_text("Пришли сообщение для рассылки (текст или медиа).",
                                     reply_markup=cancel_admin_kb())
        return
    if action == "stars":
        await state.set_state(AdminSG.stars)
        await call.message.edit_text(
            "Пришли <code>@username или ID</code> и количество звёзд.\n"
            "Например: <code>@ivan 50</code> или <code>123456 -10</code>",
            reply_markup=cancel_admin_kb())
        return
    if action == "search":
        await state.set_state(AdminSG.search)
        await call.message.edit_text(
            "Введи @username, ID или имя для поиска.", reply_markup=cancel_admin_kb())
        return
    if action == "support":
        threads = await open_support_threads()
        if not threads:
            await call.message.edit_text("Открытых диалогов нет.", reply_markup=admin_kb())
            return
        lines = [f"<b>💬 Открытые диалоги ({len(threads)})</b>", ""]
        for user_id, _adm, _uu, unread_admin, _upd in threads:
            u = await get_user(user_id)
            mark = " 🔵" if unread_admin else ""
            lines.append(f"• {user_label(u)}{mark}")
        await call.message.edit_text("\n".join(lines),
                                     reply_markup=admin_support_threads_kb(threads))
        return

    # действия по заявке
    if action not in {"approve", "reject", "send"} or len(parts) < 3:
        return
    wid = int(parts[2])
    w = await get_withdrawal(wid)
    if not w:
        await call.answer("Заявка не найдена", show_alert=True)
        return
    wid_, user_id, gift_id, gift_title, sticker, stars, status, _adm, _created = w
    g = {"id": gift_id, "title": gift_title, "sticker": sticker, "stars": stars}
    target_user = await get_user(user_id)
    if status in ("sent", "approved", "rejected"):
        await call.answer(f"Уже в статусе «{status}»", show_alert=True)
        return

    if action == "approve":
        await set_withdrawal_status(wid, "approved", call.from_user.id)
        with suppress(Exception):
            await bot.send_message(user_id,
                f"✅ Твоя заявка <b>#{wid}</b> одобрена!\n{gift_line(g)}\n"
                "Совсем скоро подарок прилетит в профиль.")
        await notify_channel(f"✅ <b>Заявка #{wid} одобрена</b>\n"
                             f"Пользователь: {user_label(target_user)}\n{gift_line(g)}")
        with suppress(Exception):
            await call.message.edit_text(
                (call.message.text or "") + "\n\n<i>✅ Одобрено</i>", reply_markup=None)
        await call.answer("Одобрено")
    elif action == "reject":
        await refund_withdrawal(wid)
        await set_withdrawal_status(wid, "rejected", call.from_user.id)
        with suppress(Exception):
            await bot.send_message(user_id,
                f"❌ Заявка <b>#{wid}</b> отклонена.\n{gift_line(g)}\n"
                f"Звёзды ({stars} ⭐) вернулись на баланс.")
        await notify_channel(f"❌ <b>Заявка #{wid} отклонена</b>\n"
                             f"Пользователь: {user_label(target_user)}\n{gift_line(g)}\nЗвёзды возвращены.")
        with suppress(Exception):
            await call.message.edit_text(
                (call.message.text or "") + "\n\n<i>❌ Отклонено</i>", reply_markup=None)
        await call.answer("Отклонено")
    elif action == "send":
        if not HTTP_SESSION:
            await call.answer("HTTP-сессия не готова", show_alert=True)
            return
        result = await send_gift_api(HTTP_SESSION, user_id, gift_id,
                                     text="Спасибо за участие в реферальной программе ⭐")
        if result.get("ok"):
            await set_withdrawal_status(wid, "sent", call.from_user.id)
            with suppress(Exception):
                await bot.send_message(user_id,
                    f"🎉 Подарок {sticker} <b>{gift_title}</b> отправлен тебе в профиль!\n"
                    f"Списано: {stars} ⭐")
            await notify_channel(f"🎁 <b>Заявка #{wid} выдана</b>\n"
                                 f"Пользователь: {user_label(target_user)}\n{gift_line(g)}")
            with suppress(Exception):
                await call.message.edit_text(
                    (call.message.text or "") + "\n\n<i>🎁 Выдано</i>", reply_markup=None)
            await call.answer("Подарок отправлен")
        else:
            desc = result.get("description", "неизвестная ошибка")
            await call.answer(f"Не удалось отправить: {desc}", show_alert=True)


# ----- список и карточки пользователей ------------------------------------

@router.callback_query(F.data.startswith("ulist:"))
async def cb_user_list(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    page = max(0, int(call.data.split(":", 1)[1]))
    users = await list_users(page)
    total = await count_users()
    if not users and page > 0:
        page = 0
        users = await list_users(0)
    if not users:
        await call.answer("Пользователей нет", show_alert=True)
        return
    pages = max(1, (total + USERS_PER_PAGE - 1) // USERS_PER_PAGE)
    text = f"<b>👥 Пользователи</b> — всего {total}, стр. {page+1}/{pages}"
    await call.message.edit_text(text, reply_markup=users_kb(users, page, total))


@router.callback_query(F.data.startswith("udetail:"))
async def cb_user_detail(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    uid = int(call.data.split(":", 1)[1])
    u = await get_user(uid)
    if not u:
        await call.answer("Не найден", show_alert=True)
        return
    await call.message.edit_text(profile_text(u), reply_markup=user_detail_kb(u))


@router.callback_query(F.data.startswith("uact:"))
async def cb_user_action(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    _, action, uid_s = call.data.split(":")
    uid = int(uid_s)
    u = await get_user(uid)
    if not u:
        await call.answer("Не найден", show_alert=True)
        return

    if action == "ban":
        if await is_admin(uid):
            await call.answer("Нельзя забанить админа", show_alert=True)
            return
        await set_banned(uid, True)
        await notify_channel(f"🚫 {user_label(u)} забанен.")
        await call.answer("Забанен")
    elif action == "unban":
        await set_banned(uid, False)
        await notify_channel(f"✅ {user_label(u)} разбанен.")
        await call.answer("Разбанен")
    elif action == "addadmin":
        await set_admin(uid, True)
        with suppress(Exception):
            await bot.send_message(uid, "🎉 Тебе выданы права администратора в боте!")
        await notify_channel(f"👑 {user_label(u)} теперь админ.")
        await call.answer("Админка выдана")
    elif action == "removeadmin":
        if uid in ENV_ADMINS:
            await call.answer("Главного админа нельзя разжалить", show_alert=True)
            return
        await set_admin(uid, False)
        await notify_channel(f"🧹 У {user_label(u)} снята админка.")
        await call.answer("Админка снята")
    elif action == "withdrawals":
        wds = await user_withdrawals(uid, 15)
        if not wds:
            await call.answer("У пользователя нет выводов", show_alert=True)
            return
        lines = [f"<b>📦 Выводы {user_label(u)}:</b>", ""]
        status_map = {"pending": "⏳", "approved": "✅", "rejected": "❌", "sent": "🎁"}
        for wid, title, sticker, price, status, created in wds:
            lines.append(f"#{wid} {sticker} {title} — {price}⭐ {status_map.get(status, status)}")
        await call.message.edit_text("\n".join(lines),
                                     reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                         [InlineKeyboardButton(text="« Назад", callback_data=f"udetail:{uid}")]
                                     ]))
        return
    elif action == "stars":
        await state.update_data(stars_uid=uid)
        await state.set_state(AdminSG.uaction)
        await call.message.edit_text(
            f"Сколько звёзд выдать {user_label(u)}?\n"
            "Введи число (можно отрицательное для списания).",
            reply_markup=cancel_admin_kb())
        await call.answer()
        return

    u = await get_user(uid)
    await call.message.edit_text(profile_text(u), reply_markup=user_detail_kb(u))


# ----- админ: ввод текста --------------------------------------------------

@router.message(AdminSG.stars)
async def adm_stars(message: Message, state: FSMContext):
    await state.clear()
    parts = (message.text or "").strip().split()
    if len(parts) < 2:
        await message.answer("Нужно: <code>@username или ID количество</code>.",
                             reply_markup=admin_kb())
        return
    amount_s = parts[-1]
    ident = " ".join(parts[:-1])
    if not amount_s.lstrip("-").isdigit():
        await message.answer("Количество должно быть числом.", reply_markup=admin_kb())
        return
    amount = int(amount_s)
    u = await resolve_user(ident)
    if not u:
        await message.answer("Пользователь не найден. Проверь @username или ID.",
                             reply_markup=admin_kb())
        return
    await db_execute("UPDATE users SET stars=MAX(0, stars+?), updated_at=? WHERE id=?",
                     (amount, now_iso(), u[0]))
    u = await get_user(u[0])
    await notify_channel(f"⭐ {user_label(u)}: баланс изменён на {amount:+d}⭐ → {u[4]}⭐")
    await message.answer(f"Готово. {user_label(u)}: {u[4]}⭐", reply_markup=admin_kb())


@router.message(AdminSG.uaction)
async def adm_uaction(message: Message, state: FSMContext):
    data = await state.get_data()
    uid = data.get("stars_uid")
    await state.clear()
    if not uid or not (message.text and message.text.strip().lstrip("-").isdigit()):
        await message.answer("Нужно число.", reply_markup=admin_kb())
        return
    amount = int(message.text.strip())
    u = await get_user(uid)
    if not u:
        await message.answer("Пользователь не найден.", reply_markup=admin_kb())
        return
    await db_execute("UPDATE users SET stars=MAX(0, stars+?), updated_at=? WHERE id=?",
                     (amount, now_iso(), uid))
    u = await get_user(uid)
    await notify_channel(f"⭐ {user_label(u)}: баланс изменён на {amount:+d}⭐ → {u[4]}⭐")
    await message.answer(f"Готово. {user_label(u)}: {u[4]}⭐", reply_markup=admin_kb())


@router.message(AdminSG.search)
async def adm_search(message: Message, state: FSMContext):
    await state.clear()
    q = (message.text or "").strip()
    if not q:
        await message.answer("Пустой запрос.", reply_markup=admin_kb())
        return
    # сначала пробуем как точный @username/ID
    u = await resolve_user(q)
    if u:
        await message.answer(profile_text(u), reply_markup=user_detail_kb(u))
        return
    # иначе поиск по части ника/имени
    results = await search_users(q, 10)
    if not results:
        await message.answer("Никого не нашёл.", reply_markup=admin_kb())
        return
    b = InlineKeyboardBuilder()
    for u in results:
        name = (u[2] or "—")[:20]
        un = f"@{u[1]}" if u[1] else "—"
        b.button(text=f"{name} | {un} | {u[0]}", callback_data=f"udetail:{u[0]}")
    b.button(text="« К админке", callback_data="admin")
    b.adjust(1)
    await message.answer(f"Найдено {len(results)}:", reply_markup=b.as_markup())


@router.message(AdminSG.broadcast)
async def adm_broadcast(message: Message, state: FSMContext):
    await state.clear()
    ids = await all_user_ids()
    ok = fail = 0
    for uid in ids:
        try:
            if message.text:
                await bot.send_message(uid, message.text)
            else:
                await bot.copy_message(uid, message.from_user.id, message.message_id)
            ok += 1
        except Exception:
            fail += 1
        await asyncio.sleep(0.04)
    await message.answer(f"📨 Рассылка завершена.\nДоставлено: {ok}\nНе доставлено: {fail}",
                         reply_markup=admin_kb())


@router.message(AdminSG.reply)
async def adm_reply(message: Message, state: FSMContext):
    data = await state.get_data()
    target = data.get("reply_to")
    await state.clear()
    if not target:
        return
    try:
        if message.text:
            await bot.send_message(target, f"💬 <b>Ответ поддержки:</b>\n\n{message.text}")
        else:
            await bot.send_message(target, "💬 <b>Ответ поддержки:</b>")
            await bot.copy_message(target, message.from_user.id, message.message_id)
        u = await get_user(target)
        await notify_channel(f"💬 Поддержка ответила {user_label(u)}.")
        await message.answer("Ответ отправлен ✅", reply_markup=admin_kb())
    except TelegramForbiddenError:
        await message.answer("Пользователь заблокировал бота.", reply_markup=admin_kb())
    except Exception as exc:
        await message.answer(f"Не удалось отправить: {exc}", reply_markup=admin_kb())


@router.callback_query(F.data == "admin")
async def cb_admin_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    if not await is_admin(call.from_user.id):
        await call.answer("Не для тебя", show_alert=True)
        return
    await call.message.edit_text("🛠 <b>Админ-панель</b>", reply_markup=admin_kb())


# ----- поддержка -----------------------------------------------------------

@router.callback_query(F.data == "support")
async def cb_support(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await support_open(call.from_user.id)
    await db_execute("UPDATE support_threads SET unread_user=0, updated_at=? WHERE user_id=?",
                     (now_iso(), call.from_user.id))
    await call.message.edit_text(
        "💬 <b>Поддержка</b>\n\n"
        "Просто пришли сообщение — ответ придёт прямо сюда. Можно писать несколько раз подряд "
        "и прикладывать фото/видео/документы. Когда вопрос решён — нажми «Закрыть диалог».",
        reply_markup=user_support_kb(),
    )


@router.callback_query(F.data == "sup:history")
async def cb_user_history(call: CallbackQuery):
    rows = await support_history(call.from_user.id, 15)
    if not rows:
        await call.answer("История пуста.", show_alert=True)
        return
    lines = ["<b>📜 История диалога</b>", ""]
    for sender, text, has_media, _created in reversed(rows):
        who = "👤 Ты" if sender == "user" else "🛠 Поддержка"
        body = text or ("[вложение]" if has_media else "[пусто]")
        lines.append(f"{who}: {body}")
    await call.message.edit_text("\n".join(lines)[:4000], reply_markup=user_support_kb())


@router.callback_query(F.data == "close_support")
async def cb_close_support(call: CallbackQuery):
    await support_close(call.from_user.id)
    admin = await is_admin(call.from_user.id)
    await call.message.edit_text(
        "Диалог с поддержкой закрыт. Если что — пиши снова 👋",
        reply_markup=menu_kb(admin),
    )


@router.callback_query(F.data.startswith("asup:open:"))
async def cb_asup_open(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    target = int(call.data.split(":")[-1])
    await support_assign(target, call.from_user.id)
    await db_execute("UPDATE support_threads SET unread_admin=0, updated_at=? WHERE user_id=?",
                     (now_iso(), target))
    ACTIVE_DIALOG[call.from_user.id] = target
    await state.set_state(AdminSG.reply)
    u = await get_user(target)
    await call.message.edit_text(
        f"💬 <b>Диалог с {user_label(u)}</b>\n\n"
        "Все следующие твои сообщения уйдут пользователю. Чтобы выйти — жми кнопку ниже.",
        reply_markup=admin_thread_kb(target),
    )


@router.callback_query(F.data.startswith("asup:hist:"))
async def cb_asup_hist(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    target = int(call.data.split(":")[-1])
    rows = await support_history(target, 20)
    u = await get_user(target)
    lines = [f"<b>📜 История с {user_label(u)}</b>", ""]
    for sender, text, has_media, _created in reversed(rows):
        who = "👤" if sender == "user" else "🛠"
        body = text or ("[вложение]" if has_media else "[пусто]")
        lines.append(f"{who} {body}")
    await call.message.edit_text("\n".join(lines)[:4000], reply_markup=admin_thread_kb(target))


@router.callback_query(F.data.startswith("asup:close:"))
async def cb_asup_close(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    target = int(call.data.split(":")[-1])
    await support_close(target)
    ACTIVE_DIALOG.pop(call.from_user.id, None)
    if await state.get_state() == AdminSG.reply:
        await state.clear()
    with suppress(Exception):
        await bot.send_message(
            target,
            "🛠 Диалог с поддержкой закрыт администратором. Если появится новый вопрос — пиши.",
        )
    await call.message.edit_text(f"Диалог с <code>{target}</code> закрыт.", reply_markup=admin_kb())


@router.message(AdminSG.reply)
async def admin_supports_reply(message: Message, state: FSMContext):
    target = ACTIVE_DIALOG.get(message.from_user.id)
    if not target:
        await state.clear()
        await message.answer("Нет активного диалога. Открой его через админку.",
                             reply_markup=admin_kb())
        return
    if not await support_is_open(target):
        ACTIVE_DIALOG.pop(message.from_user.id, None)
        await state.clear()
        await message.answer("Пользователь закрыл диалог.", reply_markup=admin_kb())
        return
    try:
        if message.text:
            await bot.send_message(target, f"💬 <b>Поддержка:</b>\n\n{message.text}")
        else:
            await bot.send_message(target, "💬 <b>Поддержка:</b>")
            await bot.copy_message(target, message.from_user.id, message.message_id)
        await support_add_message(target, "admin",
                                   message.text if message.text else None,
                                   _has_media(message))
        await message.answer("✅ Отправлено. Можешь продолжать или закрыть диалог.")
    except TelegramForbiddenError:
        await message.answer("Пользователь заблокировал бота.",
                             reply_markup=admin_thread_kb(target))
    except Exception as exc:
        await message.answer(f"Не удалось отправить: {exc}",
                             reply_markup=admin_thread_kb(target))


@router.message()
async def user_support_message(message: Message, state: FSMContext):
    """Любое сообщение от пользователя внутри открытого диалога поддержки."""
    cur_state = await state.get_state()
    if cur_state is not None:
        return  # активен админский FSM-диалог — не перехватываем
    await state.clear()
    if not await support_is_open(message.from_user.id):
        return
    if await is_admin(message.from_user.id) and message.from_user.id in ACTIVE_DIALOG:
        # на всякий случай — должно ловиться AdminSG.reply выше
        return
    preview = _msg_preview(message)
    await support_add_message(message.from_user.id, "user",
                               message.text if message.text else preview,
                               _has_media(message))
    u = await get_user(message.from_user.id)
    base = (f"🆕 <b>Сообщение в поддержку</b>\n\nОт: {user_label(u)}\n\n{preview}")
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✍️ Ответить",
                             callback_data=f"asup:open:{message.from_user.id}")
    ]])
    admin_ids = ENV_ADMINS | {r[0] for r in await db_fetchall("SELECT id FROM users WHERE is_admin=1")}
    for aid in admin_ids:
        with suppress(Exception):
            await bot.send_message(aid, base, reply_markup=kb)
            if not message.text:
                with suppress(Exception):
                    await bot.copy_message(aid, message.from_user.id, message.message_id)
    await notify_channel(f"💬 Поддержка: новое сообщение от {user_label(u)}")
    with suppress(Exception):
        await message.answer("Сообщение доставлено в поддержку 👌")


# ----- health и запуск ----------------------------------------------------

async def _self_pinger():
    """Раз в 10 минут дёргает собственный /health, чтобы free-тариф Render не засыпал."""
    public_url = os.getenv("PUBLIC_URL", "https://darkness-star-bot.onrender.com").rstrip("/")
    interval = int(os.getenv("SELF_PING_INTERVAL", "600"))
    await asyncio.sleep(30)
    while True:
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(f"{public_url}/health", timeout=aiohttp.ClientTimeout(total=20)) as r:
                    logger.info("self-ping -> %s", r.status)
        except Exception as exc:
            logger.warning("self-ping ошибка: %s", exc)
        await asyncio.sleep(interval)


async def health_server():
    from aiohttp import web

    async def health(_):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.getenv("PORT", "8080"))
    await web.TCPSite(runner, "0.0.0.0", port).start()
    logger.info("health слушает порт %d", port)


async def on_startup():
    global HTTP_SESSION, BOT_USERNAME, GIFTS
    await init_db()
    for aid in ENV_ADMINS:
        await ensure_admin(aid)
        with suppress(Exception):
            chat = await bot.get_chat(aid)
            await upsert_user(aid, chat.username, chat.full_name)
            await ensure_admin(aid)
    HTTP_SESSION = aiohttp.ClientSession()
    GIFTS = await fetch_available_gifts(HTTP_SESSION) or FALLBACK_GIFTS
    me = await bot.get_me()
    BOT_USERNAME = me.username
    logger.info("бот @%s готов, подарков: %d", BOT_USERNAME, len(GIFTS))


async def run():
    await on_startup()
    dp.message.middleware(BanMiddleware())
    dp.callback_query.middleware(BanMiddleware())
    dp.include_router(router)
    await asyncio.gather(
        health_server(),
        _self_pinger(),
        dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types()),
    )


if __name__ == "__main__":
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN не задан.")
    try:
        asyncio.run(run())
    except (KeyboardInterrupt, SystemExit):
        logger.info("остановлен")
