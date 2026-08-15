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
from aiogram import Bot, Dispatcher, F, Router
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
ADMIN_IDS = {int(x) for x in os.getenv("ADMINS", "956327348").split(",") if x.strip().isdigit()}
ADMIN_STARS = 9_999_999

CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "DarknessZvesd").replace("@", "")
CHANNEL_INVITE = os.getenv("CHANNEL_INVITE", f"https://t.me/{CHANNEL_USERNAME}")
CHANNEL_ID_ENV = os.getenv("CHANNEL_ID", "").strip()
CHANNEL_ID = int(CHANNEL_ID_ENV) if CHANNEL_ID_ENV.lstrip("-").isdigit() else None

# Канал, куда постятся заявки на вывод. Если пусто — пробуем основной канал.
REQ_CHANNEL_ENV = os.getenv("REQUESTS_CHANNEL_ID", "").strip()
REQUESTS_CHANNEL_ID = int(REQ_CHANNEL_ENV) if REQ_CHANNEL_ENV.lstrip("-").isdigit() else None

STARS_PER_REFERRAL = 1
DB_PATH = os.getenv("DB_PATH", "star_bot.db")

# Человеческие названия подарков по эмодзи (в API у обычных гифтов нет title).
GIFT_TITLES: dict[str, str] = {
    "💝": "Сердечко",
    "❤️": "Сердечко",
    "🧸": "Плюшевый мишка",
    "🎁": "Подарок",
    "🌹": "Роза",
    "🎂": "Торт",
    "💐": "Букет",
    "🚀": "Ракета",
    "🍾": "Шампанское",
    "🏆": "Кубок",
    "👑": "Корона",
    "💍": "Кольцо",
    "💎": "Кристалл",
    "🎈": "Шарики",
    "⭐": "Звезда",
}

# Фолбэк на случай, если Telegram не отдаст каталог. Цены официальные.
FALLBACK_GIFTS: list[dict[str, Any]] = [
    {"id": "5170145012310081615", "sticker": "💝", "title": "Сердечко", "stars": 15},
    {"id": "5170233102089322756", "sticker": "🧸", "title": "Плюшевый мишка", "stars": 15},
    {"id": "5170250947678437525", "sticker": "🎁", "title": "Подарок", "stars": 25},
    {"id": "5168103777563050263", "sticker": "🌹", "title": "Роза", "stars": 25},
    {"id": "5170144170496491616", "sticker": "🎂", "title": "Торт", "stars": 50},
    {"id": "5170314324215857265", "sticker": "💐", "title": "Букет", "stars": 50},
    {"id": "5170564780938756245", "sticker": "🚀", "title": "Ракета", "stars": 50},
    {"id": "6028601630662853006", "sticker": "🍾", "title": "Шампанское", "stars": 50},
    {"id": "5168043875654172773", "sticker": "🏆", "title": "Кубок", "stars": 100},
    {"id": "5170690322832818290", "sticker": "💍", "title": "Кольцо", "stars": 100},
    {"id": "5170521118301225164", "sticker": "💎", "title": "Кристалл", "stars": 100},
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
    updated_at TEXT NOT NULL
);
"""


async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA)
        await db.commit()


def now_iso() -> str:
    return dt.datetime.utcnow().isoformat()


async def db_fetchone(query: str, params: tuple = ()) -> tuple | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        row = await cur.fetchone()
        return tuple(row) if row else None


async def db_fetchall(query: str, params: tuple = ()) -> list[tuple]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(query, params)
        rows = await cur.fetchall()
        return [tuple(r) for r in rows]


async def db_execute(query: str, params: tuple = ()) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(query, params)
        await db.commit()


async def get_user(user_id: int) -> tuple | None:
    return await db_fetchone(
        "SELECT id, username, full_name, referrer_id, stars, withdrawn_stars, referrals_count, created_at "
        "FROM users WHERE id=?",
        (user_id,),
    )


async def upsert_user(user_id: int, username: str | None, full_name: str | None) -> tuple:
    existing = await get_user(user_id)
    ts = now_iso()
    if existing is None:
        await db_execute(
            "INSERT INTO users(id, username, full_name, stars, withdrawn_stars, referrals_count, created_at, updated_at) "
            "VALUES (?,?,?,0,0,0,?,?)",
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


async def ensure_admin(user_id: int) -> None:
    """Гарантирует, что админ есть в базе и у него нужный баланс звёзд."""
    existing = await get_user(user_id)
    ts = now_iso()
    if existing is None:
        await db_execute(
            "INSERT INTO users(id, username, full_name, stars, withdrawn_stars, referrals_count, created_at, updated_at) "
            "VALUES (?,?,?,?,0,0,?,?)",
            (user_id, "admin", "Админ", ADMIN_STARS, ts, ts),
        )
    else:
        # доливаем звёзды админу, если кто-то успел потратить
        if existing[4] < ADMIN_STARS:
            await db_execute(
                "UPDATE users SET stars=?, updated_at=? WHERE id=?",
                (ADMIN_STARS, ts, user_id),
            )


async def set_pending_referral(user_id: int, referrer_id: int) -> None:
    if user_id == referrer_id:
        return
    existing = await db_fetchone("SELECT user_id FROM pending_referrals WHERE user_id=?", (user_id,))
    if existing:
        await db_execute(
            "UPDATE pending_referrals SET referrer_id=?, created_at=? WHERE user_id=?",
            (referrer_id, now_iso(), user_id),
        )
    else:
        await db_execute(
            "INSERT INTO pending_referrals(user_id, referrer_id, created_at) VALUES (?,?,?)",
            (user_id, referrer_id, now_iso()),
        )


async def confirm_pending_referral(user_id: int) -> tuple | None:
    pending = await db_fetchone(
        "SELECT referrer_id FROM pending_referrals WHERE user_id=?", (user_id,)
    )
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


async def create_withdrawal(user_id: int, gift: dict) -> int:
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


async def get_withdrawal(wid: int) -> tuple | None:
    return await db_fetchone(
        "SELECT id, user_id, gift_id, gift_title, gift_sticker, stars, status, admin_id, created_at "
        "FROM withdrawals WHERE id=?",
        (wid,),
    )


async def set_withdrawal_status(wid: int, status: str, admin_id: int) -> None:
    await db_execute(
        "UPDATE withdrawals SET status=?, admin_id=?, updated_at=? WHERE id=?",
        (status, admin_id, now_iso(), wid),
    )


async def refund_withdrawal(wid: int) -> None:
    w = await get_withdrawal(wid)
    if not w:
        return
    user_id, stars = w[1], w[5]
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET withdrawn_stars=MAX(0, withdrawn_stars-?), updated_at=? WHERE id=?",
            (stars, now_iso(), user_id),
        )
        await db.execute(
            "UPDATE withdrawals SET status='rejected', updated_at=? WHERE id=?",
            (now_iso(), wid),
        )
        await db.commit()


async def total_stats() -> tuple[int, int, int]:
    row = await db_fetchone(
        "SELECT COUNT(*), COALESCE(SUM(referrals_count),0), COALESCE(SUM(stars),0) FROM users"
    )
    return row or (0, 0, 0)


# ---------------------------------------------------------------------------
# Telegram API: подарки
# ---------------------------------------------------------------------------

async def fetch_available_gifts(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/getAvailableGifts"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            data = await resp.json()
    except Exception as exc:
        logger.warning("не удалось получить каталог подарков: %s", exc)
        return []
    if not data.get("ok"):
        logger.warning("getAvailableGifts ошибка: %s", data)
        return []
    result = []
    for gift in data.get("result", {}).get("gifts", []):
        if gift.get("sold_out_count"):
            continue
        if gift.get("require_premium"):
            continue
        sticker = gift.get("sticker") if isinstance(gift.get("sticker"), dict) else {}
        emoji = sticker.get("emoji") or "🎁"
        stars = gift.get("star_count") or gift.get("price") or 0
        gift_id = gift.get("id")
        if not gift_id or not stars:
            continue
        result.append({
            "id": str(gift_id),
            "sticker": emoji,
            "title": gift.get("title") or GIFT_TITLES.get(emoji, "Подарок"),
            "stars": int(stars),
            "limited": bool(gift.get("limited")),
        })
    result.sort(key=lambda g: (g["stars"], g["title"]))
    return result


async def send_gift_api(session: aiohttp.ClientSession, user_id: int, gift_id: str,
                        text: str | None = None) -> dict[str, Any]:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendGift"
    payload: dict[str, Any] = {"user_id": user_id, "gift_id": gift_id}
    if text:
        payload["text"] = text
    async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
        return await resp.json()


# ---------------------------------------------------------------------------
# Бот
# ---------------------------------------------------------------------------

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
router = Router()

GIFTS: list[dict[str, Any]] = []
HTTP_SESSION: aiohttp.ClientSession | None = None
BOT_USERNAME: str = ""


class WithdrawSG(StatesGroup):
    pick = State()
    confirm = State()


class SupportSG(StatesGroup):
    writing = State()


class AdminReplySG(StatesGroup):
    waiting = State()


# ----- клавиатуры ----------------------------------------------------------

def menu_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="⭐ Профиль", callback_data="profile")
    b.button(text="👥 Пригласить", callback_data="invite")
    b.button(text="🎁 Вывод", callback_data="withdraw")
    b.button(text="💬 Поддержка", callback_data="support")
    b.button(text="📢 Канал", url=CHANNEL_INVITE)
    b.adjust(2, 2, 1)
    return b.as_markup()


def sub_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📢 Подписаться", url=CHANNEL_INVITE)],
        [InlineKeyboardButton(text="✅ Проверить", callback_data="check_sub")],
    ])


def back_kb(cb: str = "menu") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="« Назад", callback_data=cb)]
    ])


def gifts_kb(balance: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for g in GIFTS or FALLBACK_GIFTS:
        ok = balance >= g["stars"]
        mark = "✅" if ok else "🔒"
        lim = " 📌" if g.get("limited") else ""
        b.button(
            text=f"{mark} {g['sticker']} {g['title']}{lim} — {g['stars']}⭐",
            callback_data=f"pick:{g['id']}",
        )
    b.button(text="« Назад", callback_data="menu")
    b.adjust(1)
    return b.as_markup()


def confirm_pick_kb(gift_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Да, оформить", callback_data=f"cfrm:{gift_id}"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="withdraw"),
        ]
    ])


def admin_wd_kb(wid: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Выдать подарок", callback_data=f"adm:send:{wid}")],
        [
            InlineKeyboardButton(text="✅ Одобрить", callback_data=f"adm:approve:{wid}"),
            InlineKeyboardButton(text="❌ Отклонить", callback_data=f"adm:reject:{wid}"),
        ],
    ])


def support_cancel_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Закрыть", callback_data="close_support")]
    ])


# ----- утилиты -------------------------------------------------------------

async def is_subscribed(user_id: int) -> bool:
    target: Any = CHANNEL_ID if CHANNEL_ID is not None else f"@{CHANNEL_USERNAME}"
    try:
        m = await bot.get_chat_member(chat_id=target, user_id=user_id)
    except TelegramBadRequest as exc:
        logger.warning("проверка подписки не удалась: %s", exc)
        return False
    return m.status in {
        ChatMemberStatus.CREATOR,
        ChatMemberStatus.ADMINISTRATOR,
        ChatMemberStatus.MEMBER,
        ChatMemberStatus.RESTRICTED,
    }


def ref_link(user_id: int) -> str:
    return f"https://t.me/{BOT_USERNAME}?start={user_id}"


def find_gift(gift_id: str) -> dict | None:
    for g in GIFTS or FALLBACK_GIFTS:
        if g["id"] == gift_id:
            return g
    return None


def profile_text(u: tuple) -> str:
    _id, uname, fname, _ref, stars, withdrawn, refs, _created = u
    avail = max(0, stars - withdrawn)
    uname_line = f"@{uname}" if uname else "—"
    return (
        f"<b>⭐ Твой профиль</b>\n"
        f"Имя: {fname or '—'}\n"
        f"Юзернейм: {uname_line}\n"
        f"ID: <code>{_id}</code>\n"
        f"Баланс: <b>{avail}</b> ⭐\n"
        f"Всего заработано: {stars} ⭐\n"
        f"Приглашено: <b>{refs}</b> чел.\n"
    )


def gift_line(g: dict) -> str:
    lim = " 📌" if g.get("limited") else ""
    return f"{g['sticker']} <b>{g['title']}</b>{lim} — {g['stars']} ⭐"


# ----- старт ---------------------------------------------------------------

@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject) -> None:
    user = await upsert_user(message.from_user.id, message.from_user.username, message.from_user.full_name)
    code = command.args
    if code and code.isdigit():
        rid = int(code)
        if rid != message.from_user.id and await get_user(rid):
            if user[3] is None:
                await set_pending_referral(message.from_user.id, rid)

    if await is_subscribed(message.from_user.id):
        await confirm_pending_referral(message.from_user.id)
        await message.answer(
            f"С возвращением, {message.from_user.full_name} 👋\n"
            f"Приглашай друзей — за каждого подписавшегося капает ⭐.\n\n"
            f"Твоя ссылка:\n{ref_link(message.from_user.id)}",
            reply_markup=menu_kb(),
            disable_web_page_preview=True,
        )
    else:
        await message.answer(
            "Привет! Чтобы зайти в бота, подпишись на канал, потом жми «Проверить».\n\n"
            f"👉 {CHANNEL_INVITE}",
            reply_markup=sub_kb(),
        )


@router.callback_query(F.data == "check_sub")
async def cb_check(call: CallbackQuery) -> None:
    if not await is_subscribed(call.from_user.id):
        await call.answer("Подписка не найдена. Подпишись и попробуй ещё раз.", show_alert=True)
        return
    referrer = await confirm_pending_referral(call.from_user.id)
    await call.answer("Готово, ты в деле ✅")
    if referrer:
        with suppress(Exception):
            await bot.send_message(
                referrer[0],
                f"🎉 Новый реферал! Тебе прилетело <b>+{STARS_PER_REFERRAL} ⭐</b>.\n"
                f"Всего приглашено: {referrer[6]}.",
            )
    await call.message.edit_text(
        f"Спасибо за подписку! Теперь можно зарабатывать звёзды.\n\n"
        f"Твоя ссылка:\n{ref_link(call.from_user.id)}",
        reply_markup=menu_kb(),
        disable_web_page_preview=True,
    )


@router.callback_query(F.data == "menu")
async def cb_menu(call: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await call.message.edit_text("Главное меню:", reply_markup=menu_kb())


# ----- профиль -------------------------------------------------------------

@router.callback_query(F.data == "profile")
async def cb_profile(call: CallbackQuery) -> None:
    u = await get_user(call.from_user.id) or await upsert_user(
        call.from_user.id, call.from_user.username, call.from_user.full_name
    )
    text = profile_text(u) + f"\n🔗 {ref_link(call.from_user.id)}"
    await call.message.edit_text(text, reply_markup=back_kb(), disable_web_page_preview=True)


@router.callback_query(F.data == "invite")
async def cb_invite(call: CallbackQuery) -> None:
    await call.message.edit_text(
        "<b>👥 Как приглашать</b>\n\n"
        "Кидай друзьям свою ссылку. За каждого, кто перейдёт по ней и подпишется на канал, "
        f"ты получаешь <b>{STARS_PER_REFERRAL} ⭐</b>.\n\n"
        f"🔗 {ref_link(call.from_user.id)}",
        reply_markup=back_kb(),
        disable_web_page_preview=True,
    )


# ----- вывод ---------------------------------------------------------------

@router.callback_query(F.data == "withdraw")
async def cb_withdraw(call: CallbackQuery, state: FSMContext) -> None:
    if not await is_subscribed(call.from_user.id):
        await call.message.edit_text("Сначала нужно подписаться на канал.", reply_markup=sub_kb())
        return
    u = await get_user(call.from_user.id)
    if not u:
        u = await upsert_user(call.from_user.id, call.from_user.username, call.from_user.full_name)
    avail = max(0, u[4] - u[5])
    lines = [
        "<b>🎁 Каталог подарков</b>",
        "",
        "Выбирай, что хочешь вывести. Если не хватает звёзд — приводи ещё друзей.",
        "",
    ]
    for g in GIFTS or FALLBACK_GIFTS:
        lines.append(gift_line(g))
    lines.append("")
    lines.append(f"💰 Твой баланс: <b>{avail}</b> ⭐")
    await state.set_state(WithdrawSG.pick)
    await call.message.edit_text("\n".join(lines), reply_markup=gifts_kb(avail))


@router.callback_query(WithdrawSG.pick, F.data.startswith("pick:"))
async def cb_pick(call: CallbackQuery, state: FSMContext) -> None:
    gid = call.data.split(":", 1)[1]
    g = find_gift(gid)
    if not g:
        await call.answer("Подарок не найден", show_alert=True)
        return
    u = await get_user(call.from_user.id)
    assert u
    avail = max(0, u[4] - u[5])
    if avail < g["stars"]:
        await call.answer(f"Не хватает звёзд. Нужно {g['stars']}, у тебя {avail}.", show_alert=True)
        return
    await state.update_data(gift=g)
    await state.set_state(WithdrawSG.confirm)
    await call.message.edit_text(
        f"Оформляем вывод:\n\n{gift_line(g)}\n\n"
        f"После подачи заявка уйдёт админу. Подтвердить?",
        reply_markup=confirm_pick_kb(gid),
    )


@router.callback_query(WithdrawSG.confirm, F.data.startswith("cfrm:"))
async def cb_confirm(call: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    g: dict = data.get("gift")
    if not g:
        await call.answer("Что-то пошло не так", show_alert=True)
        await state.clear()
        return
    u = await get_user(call.from_user.id)
    assert u
    avail = max(0, u[4] - u[5])
    if avail < g["stars"]:
        await call.answer("Недостаточно звёзд", show_alert=True)
        await state.clear()
        return
    wid = await create_withdrawal(call.from_user.id, g)
    await state.clear()

    uname = f"@{u[1]}" if u[1] else "—"
    base = (
        f"🎁 <b>Новая заявка на вывод #{wid}</b>\n\n"
        f"От: {u[2] or '—'} ({uname})\n"
        f"ID: <code>{u[0]}</code>\n"
        f"Подарок: {g['sticker']} <b>{g['title']}</b>\n"
        f"Цена: <b>{g['stars']}</b> ⭐"
    )

    # пост в канал заявок
    target = REQUESTS_CHANNEL_ID or CHANNEL_ID or (f"@{CHANNEL_USERNAME}" if not REQUESTS_CHANNEL_ID else None)
    if target is not None:
        with suppress(Exception):
            await bot.send_message(target, base)
    else:
        logger.warning("канал для заявок не задан — сообщение уйдёт только админам в ЛС")

    # админам — с кнопками
    for aid in ADMIN_IDS:
        with suppress(Exception):
            await bot.send_message(aid, base + "\n\nДействия:", reply_markup=admin_wd_kb(wid))

    await call.message.edit_text(
        f"✅ Заявка <b>#{wid}</b> оформлена!\n\n"
        f"{gift_line(g)}\n\n"
        "Админ скоро её обработает. Результат придёт сюда.",
        reply_markup=menu_kb(),
    )


# ----- админ: обработка заявок --------------------------------------------

@router.callback_query(F.data.startswith("adm:"))
async def cb_admin(call: CallbackQuery) -> None:
    if call.from_user.id not in ADMIN_IDS:
        await call.answer("Не для тебя", show_alert=True)
        return
    _, action, wid_s = call.data.split(":", 2)
    wid = int(wid_s)
    w = await get_withdrawal(wid)
    if not w:
        await call.answer("Заявка не найдена", show_alert=True)
        return
    wid_, user_id, gift_id, gift_title, sticker, stars, status, _admin, _created = w
    g = {"id": gift_id, "title": gift_title, "sticker": sticker, "stars": stars}

    if status in ("sent", "approved"):
        await call.answer(f"Заявка уже в статусе «{status}»", show_alert=True)
        return

    if action == "approve":
        await set_withdrawal_status(wid, "approved", call.from_user.id)
        with suppress(Exception):
            await bot.send_message(
                user_id,
                f"✅ Твоя заявка <b>#{wid}</b> одобрена!\n{gift_line(g)}\n"
                "Скоро подарок прилетит в профиль.",
            )
        await call.message.edit_text(
            call.message.text + "\n\n<i>✅ Одобрено</i>",
            reply_markup=None,
        )
        await call.answer("Одобрено")

    elif action == "reject":
        await refund_withdrawal(wid)
        await set_withdrawal_status(wid, "rejected", call.from_user.id)
        with suppress(Exception):
            await bot.send_message(
                user_id,
                f"❌ Заявка <b>#{wid}</b> отклонена.\n{gift_line(g)}\n"
                f"Звёзды ({stars} ⭐) вернулись на баланс.",
            )
        await call.message.edit_text(call.message.text + "\n\n<i>❌ Отклонено</i>", reply_markup=None)
        await call.answer("Отклонено, звёзды возвращены")

    elif action == "send":
        if HTTP_SESSION is None:
            await call.answer("HTTP-сессия не готова", show_alert=True)
            return
        result = await send_gift_api(
            HTTP_SESSION, user_id, gift_id,
            text="Спасибо за участие в реферальной программе ⭐",
        )
        if result.get("ok"):
            await set_withdrawal_status(wid, "sent", call.from_user.id)
            with suppress(Exception):
                await bot.send_message(
                    user_id,
                    f"🎉 Подарок {sticker} <b>{gift_title}</b> отправлен тебе в профиль!\n"
                    f"Списано: {stars} ⭐",
                )
            await call.message.edit_text(call.message.text + "\n\n<i>🎁 Выдано</i>", reply_markup=None)
            await call.answer("Подарок отправлен")
        else:
            desc = result.get("description", "неизвестная ошибка")
            await call.answer(f"Не удалось отправить: {desc}", show_alert=True)
            logger.warning("sendGift ошибка по заявке #%s: %s", wid, result)


# ----- поддержка -----------------------------------------------------------

@router.callback_query(F.data == "support")
async def cb_support(call: CallbackQuery, state: FSMContext) -> None:
    await db_execute(
        "INSERT INTO support_threads(user_id, open, updated_at) VALUES (?,?,?) "
        "ON CONFLICT(user_id) DO UPDATE SET open=1, updated_at=excluded.updated_at",
        (call.from_user.id, now_iso()),
    )
    await state.set_state(SupportSG.writing)
    await call.message.edit_text(
        "💬 <b>Поддержка</b>\n\n"
        "Опиши проблему одним сообщением. Мы ответим сюда, как только разберёмся.\n"
        "Чтобы закрыть диалог — жми кнопку ниже.",
        reply_markup=support_cancel_kb(),
    )


@router.callback_query(F.data == "close_support")
async def cb_close_support(call: CallbackQuery, state: FSMContext) -> None:
    await db_execute("UPDATE support_threads SET open=0, updated_at=? WHERE user_id=?",
                     (now_iso(), call.from_user.id))
    await state.clear()
    await call.message.edit_text("Диалог с поддержкой закрыт. Если что — пиши снова 👋",
                                 reply_markup=menu_kb())


@router.message(SupportSG.writing)
async def msg_support(message: Message, state: FSMContext) -> None:
    await state.clear()
    await db_execute("UPDATE support_threads SET open=1, updated_at=? WHERE user_id=?",
                     (now_iso(), message.from_user.id))
    uname = f"@{message.from_user.username}" if message.from_user.username else "—"
    text = (
        f"🆘 <b>Новое сообщение в поддержку</b>\n\n"
        f"От: {message.from_user.full_name} ({uname})\n"
        f"ID: <code>{message.from_user.id}</code>\n\n"
        f"{message.text or '(медиа или другой тип сообщения)'}"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✍️ Ответить", callback_data=f"reply:{message.from_user.id}")]
    ])
    for aid in ADMIN_IDS:
        with suppress(Exception):
            if message.text:
                await bot.send_message(aid, text, reply_markup=kb)
            else:
                await bot.send_message(aid, text)
                with suppress(Exception):
                    await bot.copy_message(aid, message.from_user.id, message.message_id)
    await message.answer("Сообщение отправлено в поддержку. Жди ответа сюда 👌",
                         reply_markup=menu_kb())


@router.callback_query(F.data.startswith("reply:"))
async def cb_reply(call: CallbackQuery, state: FSMContext) -> None:
    if call.from_user.id not in ADMIN_IDS:
        await call.answer("Не для тебя", show_alert=True)
        return
    target = int(call.data.split(":", 1)[1])
    await state.update_data(reply_to=target)
    await state.set_state(AdminReplySG.waiting)
    await call.message.answer("Напиши ответ пользователю. Следующее твоё сообщение уйдёт ему.")
    await call.answer()


@router.message(AdminReplySG.waiting)
async def send_reply(message: Message, state: FSMContext) -> None:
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
        await message.answer("Ответ отправлен ✅")
    except TelegramForbiddenError:
        await message.answer("Пользователь заблокировал бота — ответ не доставлен.")
    except Exception as exc:
        await message.answer(f"Не удалось отправить: {exc}")


# ----- админ-команды -------------------------------------------------------

@router.message(Command("admin"))
async def cmd_admin(message: Message) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    users, refs, stars = await total_stats()
    wds = await db_fetchall(
        "SELECT id, user_id, gift_title, gift_sticker, stars, status FROM withdrawals "
        "WHERE status='pending' ORDER BY id DESC LIMIT 10"
    )
    lines = [
        "<b>🛠 Админка</b>",
        f"Юзеров: {users}",
        f"Рефералов: {refs}",
        f"Звёзд в системе: {stars}",
        f"Заявок в ожидании: {len(wds)}",
        "",
    ]
    if wds:
        lines.append("<b>Последние:</b>")
        for wid, uid, title, sticker, price, status in wds:
            lines.append(f"#{wid} | <code>{uid}</code> | {sticker} {title} — {price}⭐")
    await message.answer("\n".join(lines))


@router.message(Command("addstars"))
async def cmd_addstars(message: Message, command: CommandObject) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    args = (command.args or "").split()
    if len(args) < 2 or not args[0].isdigit() or not args[1].lstrip("-").isdigit():
        await message.answer("Формат: /addstars <user_id> <количество>")
        return
    uid, amount = int(args[0]), int(args[1])
    if not await get_user(uid):
        await message.answer("Такого пользователя нет в базе.")
        return
    await db_execute("UPDATE users SET stars=MAX(0, stars+?), updated_at=? WHERE id=?",
                     (amount, now_iso(), uid))
    await message.answer(f"Готово. {uid}: {amount:+d} ⭐")


@router.message(Command("gifts"))
async def cmd_gifts(message: Message) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    lines = ["<b>Каталог:</b>", ""]
    for g in GIFTS or FALLBACK_GIFTS:
        lines.append(f"{gift_line(g)}  <code>{g['id']}</code>")
    await message.answer("\n".join(lines))


# ----- health и запуск ----------------------------------------------------

async def health_server() -> None:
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


async def on_startup() -> None:
    global HTTP_SESSION, BOT_USERNAME, GIFTS
    await init_db()
    for aid in ADMIN_IDS:
        await ensure_admin(aid)
        # пытаемся подтянуть ник админа
        with suppress(Exception):
            chat = await bot.get_chat(aid)
            await upsert_user(aid, chat.username, chat.full_name)
            await ensure_admin(aid)
    HTTP_SESSION = aiohttp.ClientSession()
    GIFTS = await fetch_available_gifts(HTTP_SESSION) or FALLBACK_GIFTS
    logger.info("загружено подарков: %d", len(GIFTS))
    me = await bot.get_me()
    BOT_USERNAME = me.username
    logger.info("бот @%s готов", BOT_USERNAME)


async def run() -> None:
    await on_startup()
    dp.include_router(router)
    await asyncio.gather(
        health_server(),
        dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types()),
    )


if __name__ == "__main__":
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN не задан.")
    try:
        asyncio.run(run())
    except (KeyboardInterrupt, SystemExit):
        logger.info("остановлен")
