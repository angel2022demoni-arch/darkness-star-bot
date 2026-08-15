"""
Telegram-бот «Звёзды за рефералов» — ОДИН ФАЙЛ.

Что умеет:
- старт по реферальной ссылке;
- обязательная проверка подписки на @DarknessZvesd;
- после подписки рефереру засчитывается реферал и +1 звезда;
- профиль с балансом звёзд, числом рефералов и реферальной ссылкой;
- вывод обычных подарков Telegram (Regular Gifts) по РЕАЛЬНЫМ ценам Telegram;
- подарки тянутся напрямую из Bot API (getAvailableGifts), без NFT/limited/sold-out;
- вывод доступен от 5 рефералов;
- база данных SQLite (aiosqlite), без отдельных файлов;
- админ-панель: статистика и список заявок на вывод.

ЗАПУСК:
    pip install -r requirements.txt
    python bot.py

ВАЖНО ПРО БЕЗОПАСНОСТЬ:
    Токен бота был прислан в чате — после настройки ОБЯЗАТЕЛЬНО
    отзови его в @BotFixture (/revoke) и вставь новый сюда или в .env.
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
from aiogram.exceptions import TelegramBadRequest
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
import aiohttp

# ---------------------------------------------------------------------------
# Настройки
# ---------------------------------------------------------------------------

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMINS", "").split(",") if x.strip().isdigit()}

CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "DarknessZvesd").replace("@", "")
CHANNEL_INVITE = os.getenv("CHANNEL_INVITE", f"https://t.me/{CHANNEL_USERNAME}")
CHANNEL_ID_ENV = os.getenv("CHANNEL_ID", "").strip()
CHANNEL_ID = int(CHANNEL_ID_ENV) if CHANNEL_ID_ENV.lstrip("-").isdigit() else None

STARS_PER_REFERRAL = 1
MIN_REFERRALS_FOR_WITHDRAW = 5
DB_PATH = os.getenv("DB_PATH", "star_bot.db")

# Фолбэк-список обычных подарков Telegram с ОФИЦИАЛЬНЫМИ ценами.
# Если Bot API не отдаст актуальный список — используем эти цены.
# Коллекционные/limited/NFT/удалённые сюда не входят.
# Карта эмодзи → человекочитаемое название. В Telegram API у обычных подарков
# поле title часто отсутствует, поэтому показываем понятные русские названия.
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

FALLBACK_REGULAR_GIFTS: list[dict[str, Any]] = [
    {"id": "heart", "sticker": "❤️", "title": "Сердечко", "stars": 15},
    {"id": "teddy_bear", "sticker": "🧸", "title": "Плюшевый мишка", "stars": 15},
    {"id": "present", "sticker": "🎁", "title": "Подарок", "stars": 25},
    {"id": "rose", "sticker": "🌹", "title": "Роза", "stars": 25},
    {"id": "cake", "sticker": "🎂", "title": "Торт", "stars": 50},
    {"id": "bouquet", "sticker": "💐", "title": "Букет", "stars": 50},
    {"id": "rocket", "sticker": "🚀", "title": "Ракета", "stars": 50},
    {"id": "champagne", "sticker": "🍾", "title": "Шампанское", "stars": 50},
    {"id": "trophy", "sticker": "🏆", "title": "Кубок", "stars": 100},
    {"id": "crown", "sticker": "👑", "title": "Корона", "stars": 100},
    {"id": "ring", "sticker": "💍", "title": "Кольцо", "stars": 100},
    {"id": "diamond", "sticker": "💎", "title": "Кристалл", "stars": 100},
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
    updated_at TEXT NOT NULL,
    FOREIGN KEY (referrer_id) REFERENCES users(id)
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
    stars INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL,
    sent_at TEXT,
    FOREIGN KEY (user_id) REFERENCES users(id)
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
    """Если пользователь был в ожидании — засчитываем реферера и начисляем звезду."""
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
    if user and user[3] is None:  # referrer_id
        await db_execute("UPDATE users SET referrer_id=? WHERE id=?", (referrer_id, user_id))

    # Рефереру: +1 реферал, +1 звезда
    await db_execute(
        "UPDATE users SET referrals_count=referrals_count+1, stars=stars+?, updated_at=? WHERE id=?",
        (STARS_PER_REFERRAL, now_iso(), referrer_id),
    )
    await db_execute("DELETE FROM pending_referrals WHERE user_id=?", (user_id,))
    return await get_user(referrer_id)


async def create_withdrawal(user_id: int, gift_id: str, gift_title: str, stars: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO withdrawals(user_id, gift_id, gift_title, stars, status, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (user_id, gift_id, gift_title, stars, "pending", now_iso()),
        )
        await db.execute(
            "UPDATE users SET withdrawn_stars=withdrawn_stars+?, updated_at=? WHERE id=?",
            (stars, now_iso(), user_id),
        )
        await db.commit()
        return cur.lastrowid


async def list_pending_withdrawals() -> list[tuple]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT w.id, w.user_id, u.username, u.full_name, w.gift_id, w.gift_title, w.stars, w.created_at "
            "FROM withdrawals w JOIN users u ON u.id=w.user_id WHERE w.status='pending' ORDER BY w.id"
        )
        rows = await cur.fetchall()
        return [tuple(r) for r in rows]


async def total_stats() -> tuple[int, int, int]:
    row = await db_fetchone(
        "SELECT COUNT(*) AS users, COALESCE(SUM(referrals_count),0), COALESCE(SUM(stars),0) FROM users"
    )
    return row or (0, 0, 0)


# ---------------------------------------------------------------------------
# Telegram API: подарки
# ---------------------------------------------------------------------------

async def fetch_available_gifts(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    """Тянем доступные подарки через getAvailableGifts и оставляем обычные."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/getAvailableGifts"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            data = await resp.json()
    except Exception as exc:
        logger.warning("Не удалось получить подарки из API: %s", exc)
        return []

    if not data.get("ok"):
        logger.warning("getAvailableGifts вернул ошибку: %s", data)
        return []

    result = []
    for gift in data.get("result", {}).get("gifts", []):
        # Отсекаем limited / sold_out / premium-only / unique/collectible.
        if gift.get("limited") or gift.get("sold_out_count"):
            continue
        if gift.get("is_limited") or gift.get("total_count") is not None:
            continue
        if gift.get("require_premium"):
            continue
        stars = gift.get("star_count") or gift.get("price") or gift.get("stars")
        gift_id = gift.get("id") or gift.get("gift_id")
        sticker = gift.get("sticker") if isinstance(gift.get("sticker"), dict) else {}
        sticker_emoji = sticker.get("emoji") or "🎁"
        title = gift.get("title") or GIFT_TITLES.get(sticker_emoji) or "Подарок"
        if not gift_id or not stars:
            continue
        result.append({
            "id": str(gift_id),
            "sticker": sticker_emoji or "🎁",
            "title": title,
            "stars": int(stars),
        })

    # На всякий случай сортируем по цене.
    result.sort(key=lambda g: g["stars"])
    return result


async def send_gift_api(
    session: aiohttp.ClientSession, user_id: int, gift_id: str, text: str | None = None
) -> dict[str, Any]:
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

GIFTS_CACHE: list[dict[str, Any]] = []
HTTP_SESSION: aiohttp.ClientSession | None = None


class WithdrawStates(StatesGroup):
    choosing_gift = State()
    confirming = State()


# ----- утилиты клавиатур --------------------------------------------------

def main_menu_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="👤 Профиль", callback_data="profile")
    b.button(text="⭐ Заработать звёзды", callback_data="earn")
    b.button(text="🎁 Вывести подарок", callback_data="withdraw")
    b.button(text="📢 Канал", url=CHANNEL_INVITE)
    b.adjust(2, 1, 1)
    return b.as_markup()


def channel_check_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="📢 Подписаться на канал", url=CHANNEL_INVITE)
    b.button(text="✅ Я подписался", callback_data="check_sub")
    b.adjust(1)
    return b.as_markup()


def back_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ В меню", callback_data="menu")]
    ])


def gifts_kb(available_stars: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for gift in GIFTS_CACHE or FALLBACK_REGULAR_GIFTS:
        affordable = available_stars >= gift["stars"]
        mark = "✅" if affordable else "🔒"
        b.button(
            text=f"{mark} {gift['sticker']} {gift['title']} — {gift['stars']}⭐",
            callback_data=f"gift:{gift['id']}",
        )
    b.button(text="⬅️ В меню", callback_data="menu")
    b.adjust(1)
    return b.as_markup()


def confirm_gift_kb(gift_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Подтвердить", callback_data=f"confirm_gift:{gift_id}"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="withdraw"),
        ]
    ])


# ----- проверка подписки ---------------------------------------------------

async def is_subscribed(user_id: int) -> bool:
    target: Any = CHANNEL_ID if CHANNEL_ID is not None else f"@{CHANNEL_USERNAME}"
    try:
        member = await bot.get_chat_member(chat_id=target, user_id=user_id)
    except TelegramBadRequest as exc:
        logger.warning("get_chat_member ошибка: %s", exc)
        return False
    return member.status in {
        ChatMemberStatus.CREATOR,
        ChatMemberStatus.ADMINISTRATOR,
        ChatMemberStatus.MEMBER,
        ChatMemberStatus.RESTRICTED,
    }


# ----- форматирование ------------------------------------------------------

def profile_text(user: tuple) -> str:
    (uid, username, full_name, referrer_id, stars, withdrawn, refs, created_at) = user
    available = max(0, stars - withdrawn)
    can_out = "✅ да" if refs >= MIN_REFERRALS_FOR_WITHDRAW else f"❌ нужно {MIN_REFERRALS_FOR_WITHDRAW} рефералов"
    uname = f"@{username}" if username else "—"
    return (
        f"<b>👤 Ваш профиль</b>\n"
        f"Имя: {full_name or '—'}\n"
        f"ID: <code>{uid}</code>\n"
        f"Username: {uname}\n\n"
        f"⭐ Звёзд всего: <b>{stars}</b>\n"
        f"🎁 В заявках: <b>{withdrawn}</b>\n"
        f"💰 Доступно: <b>{available}</b>⭐\n"
        f"👥 Приглашено: <b>{refs}</b>\n"
        f"📤 Вывод открыт: {can_out}\n"
    )


def ref_link(bot_username: str, user_id: int) -> str:
    return f"https://t.me/{bot_username}?start={user_id}"


def gifts_list_text() -> str:
    items = GIFTS_CACHE or FALLBACK_REGULAR_GIFTS
    lines = [
        "<b>🎁 Обычные подарки Telegram</b>",
        "Цены взяты из официального каталога Telegram (getAvailableGifts).",
        "NFT, limited и удалённые подарки не показываются.",
        "",
    ]
    for g in items:
        lines.append(f"{g['sticker']} <b>{g['title']}</b> — {g['stars']}⭐")
    lines.append("")
    lines.append("1 реферал = 1 звезда. Вывод — от 5 рефералов.")
    return "\n".join(lines)


# ----- хендлеры ------------------------------------------------------------

@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject) -> None:
    user = await upsert_user(message.from_user.id, message.from_user.username, message.from_user.full_name)

    # Сохраняем реферальный код, если он есть.
    ref_code = command.args
    if ref_code and ref_code.isdigit():
        referrer_id = int(ref_code)
        if referrer_id != message.from_user.id:
            # Проверим, что пригласитель существует.
            referrer = await get_user(referrer_id)
            if referrer:
                # Если у этого пользователя ещё нет пригласителя — фиксируем ожидание.
                if user[3] is None:  # referrer_id
                    await set_pending_referral(message.from_user.id, referrer_id)

    subscribed = await is_subscribed(message.from_user.id)
    if subscribed:
        # Если подписался прямо по переходу — засчитываем.
        await confirm_pending_referral(message.from_user.id)
        me = await bot.get_me()
        user = await get_user(message.from_user.id)
        assert user
        await message.answer(
            f"👋 Привет, {message.from_user.full_name}!\n\n"
            f"Это бот звёздной реферальной программы.\n"
            f"Приглашай друзей — за каждого подписавшегося на канал ты получишь <b>+1 ⭐</b>.\n"
            f"Вывод подарков доступен от <b>{MIN_REFERRALS_FOR_WITHDRAW} рефералов</b>.\n\n"
            f"🔗 Твоя ссылка:\n{ref_link(me.username, message.from_user.id)}",
            reply_markup=main_menu_kb(),
        )
    else:
        await message.answer(
            "👋 Чтобы получить доступ, подпишись на наш канал:\n\n"
            f"👉 {CHANNEL_INVITE}\n\n"
            "После подписки нажми «✅ Я подписался».",
            reply_markup=channel_check_kb(),
        )


@router.callback_query(F.data == "check_sub")
async def cb_check_sub(call: CallbackQuery) -> None:
    if not await is_subscribed(call.from_user.id):
        await call.answer("Ты ещё не подписался на канал.", show_alert=True)
        return

    referrer = await confirm_pending_referral(call.from_user.id)
    await call.answer("Подписка подтверждена! Добро пожаловать 🎉", show_alert=False)

    # Уведомить реферера, если это новый реферал.
    if referrer:
        referrer_id = referrer[0]
        with suppress(Exception):
            me = await bot.get_me()
            await bot.send_message(
                referrer_id,
                f"🎉 Новый реферал! Тебе начислено <b>+{STARS_PER_REFERRAL} ⭐</b>.\n"
                f"Приглашено всего: <b>{referrer[6]}</b>.",
            )

    me = await bot.get_me()
    user = await get_user(call.from_user.id)
    assert user
    await call.message.edit_text(
        f"Спасибо за подписку! Теперь ты в игре.\n\n"
        f"🔗 Твоя реферальная ссылка:\n{ref_link(me.username, call.from_user.id)}\n\n"
        f"Зарабатывай <b>{STARS_PER_REFERRAL}⭐</b> за каждого приглашённого, кто подпишется на канал.",
        reply_markup=main_menu_kb(),
    )


@router.callback_query(F.data == "menu")
async def cb_menu(call: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await call.message.edit_text("🌟 <b>Главное меню</b>", reply_markup=main_menu_kb())


@router.callback_query(F.data == "profile")
async def cb_profile(call: CallbackQuery) -> None:
    user = await get_user(call.from_user.id)
    if not user:
        user = await upsert_user(call.from_user.id, call.from_user.username, call.from_user.full_name)
    me = await bot.get_me()
    text = profile_text(user)
    text += f"\n🔗 Твоя ссылка:\n{ref_link(me.username, call.from_user.id)}"
    await call.message.edit_text(text, reply_markup=back_kb())


@router.callback_query(F.data == "earn")
async def cb_earn(call: CallbackQuery) -> None:
    me = await bot.get_me()
    link = ref_link(me.username, call.from_user.id)
    await call.message.edit_text(
        "⭐ <b>Как заработать звёзды?</b>\n\n"
        "1. Нажми на свою реферальную ссылку ниже.\n"
        "2. Отправь её друзьям или размести в соцсетях.\n"
        "3. Друг должен перейти по ссылке и подписаться на канал.\n"
        f"4. За каждого такого друга ты получаешь <b>{STARS_PER_REFERRAL}⭐</b>.\n\n"
        f"🔗 {link}\n\n"
        f"📤 Вывод подарков открывается при {MIN_REFERRALS_FOR_WITHDRAW}+ рефералах.",
        reply_markup=back_kb(),
        disable_web_page_preview=True,
    )


@router.callback_query(F.data == "withdraw")
async def cb_withdraw(call: CallbackQuery, state: FSMContext) -> None:
    user = await get_user(call.from_user.id)
    if not user:
        await call.answer("Сначала нажми /start", show_alert=True)
        return

    if not await is_subscribed(call.from_user.id):
        await call.message.edit_text(
            "Для вывода нужно быть подписанным на канал.", reply_markup=channel_check_kb()
        )
        return

    refs = user[6]
    if refs < MIN_REFERRALS_FOR_WITHDRAW:
        await call.answer(
            f"Вывод доступен от {MIN_REFERRALS_FOR_WITHDRAW} рефералов. Сейчас: {refs}.",
            show_alert=True,
        )
        return

    available = max(0, user[4] - user[5])
    text = gifts_list_text()
    text += f"\n\n💰 Твой баланс: <b>{available}⭐</b>"
    await state.set_state(WithdrawStates.choosing_gift)
    await call.message.edit_text(text, reply_markup=gifts_kb(available))


@router.callback_query(WithdrawStates.choosing_gift, F.data.startswith("gift:"))
async def cb_choose_gift(call: CallbackQuery, state: FSMContext) -> None:
    gift_id = call.data.split(":", 1)[1]
    gift = next((g for g in (GIFTS_CACHE or FALLBACK_REGULAR_GIFTS) if g["id"] == gift_id), None)
    if not gift:
        await call.answer("Подарок не найден", show_alert=True)
        return

    user = await get_user(call.from_user.id)
    assert user
    available = max(0, user[4] - user[5])
    if available < gift["stars"]:
        await call.answer(
            f"Не хватает звёзд. Нужно {gift['stars']}⭐, у тебя {available}⭐.",
            show_alert=True,
        )
        return

    await state.update_data(gift_id=gift["id"], gift_title=gift["title"], gift_stars=gift["stars"])
    await state.set_state(WithdrawStates.confirming)
    await call.message.edit_text(
        f"Ты выбираешь:\n\n"
        f"{gift['sticker']} <b>{gift['title']}</b>\n"
        f"Цена: <b>{gift['stars']}⭐</b>\n\n"
        f"После подтверждения админ отправит подарок на твой аккаунт "
        f"через официальный метод Telegram <code>sendGift</code>.",
        reply_markup=confirm_gift_kb(gift["id"]),
    )


@router.callback_query(WithdrawStates.confirming, F.data.startswith("confirm_gift:"))
async def cb_confirm_gift(call: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    gift_id = data.get("gift_id")
    gift_title = data.get("gift_title")
    gift_stars = data.get("gift_stars")
    if not (gift_id and gift_title and gift_stars):
        await call.answer("Что-то пошло не так", show_alert=True)
        await state.clear()
        return

    user = await get_user(call.from_user.id)
    assert user
    available = max(0, user[4] - user[5])
    if available < gift_stars:
        await call.answer("Недостаточно звёзд", show_alert=True)
        await state.clear()
        return

    wid = await create_withdrawal(call.from_user.id, gift_id, gift_title, gift_stars)
    await state.clear()

    # Уведомляем админов.
    for admin_id in ADMIN_IDS:
        with suppress(Exception):
            await bot.send_message(
                admin_id,
                f"🆕 Новая заявка на подарок #{wid}\n"
                f"От: {user[2] or ''} (@{user[1] or '—'}) <code>{user[0]}</code>\n"
                f"Подарок: <b>{gift_title}</b> ({gift_id})\n"
                f"Цена: {gift_stars}⭐",
            )

    # Сами отправляем подарок через sendGift (бот должен иметь звёзды на балансе).
    sent = False
    if HTTP_SESSION is not None:
        result = await send_gift_api(
            HTTP_SESSION,
            call.from_user.id,
            gift_id,
            text="Спасибо за участие в реферальной программе ⭐",
        )
        sent = bool(result.get("ok"))
        if not sent:
            logger.warning("sendGift не удался: %s", result)

    if sent:
        await call.message.edit_text(
            f"🎉 Поздравляем! Подарок <b>{gift_title}</b> отправлен на твой аккаунт.\n"
            f"Списано: <b>{gift_stars}⭐</b>.",
            reply_markup=main_menu_kb(),
        )
    else:
        await call.message.edit_text(
            f"✅ Заявка <b>#{wid}</b> принята!\n\n"
            f"Подарок <b>{gift_title}</b> ({gift_stars}⭐) будет отправлен вручную админом "
            f"через официальный каталог Telegram. Мы пришлём уведомление.",
            reply_markup=main_menu_kb(),
        )


@router.message(Command("admin"))
async def cmd_admin(message: Message) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    users, refs, stars = await total_stats()
    withdrawals = await list_pending_withdrawals()
    lines = [
        "<b>🛠 Админ-панель</b>",
        f"Пользователей: <b>{users}</b>",
        f"Рефералов всего: <b>{refs}</b>",
        f"Звёзд выдано: <b>{stars}</b>",
        f"Заявок в ожидании: <b>{len(withdrawals)}</b>",
        "",
    ]
    if withdrawals:
        lines.append("<b>Последние заявки:</b>")
        for w in withdrawals[-10:]:
            wid, uid, username, full_name, gid, gtitle, gstars, created = w
            lines.append(
                f"#{wid} | {full_name or ''} @{username or '—'} (<code>{uid}</code>) → "
                f"{gtitle} ({gstars}⭐)"
            )
    await message.answer("\n".join(lines))


@router.message(Command("gifts"))
async def cmd_gifts(message: Message) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    items = GIFTS_CACHE or FALLBACK_REGULAR_GIFTS
    lines = ["<b>Доступные обычные подарки:</b>", ""]
    for g in items:
        lines.append(f"{g['sticker']} {g['title']} — {g['stars']}⭐ (<code>{g['id']}</code>)")
    await message.answer("\n".join(lines))


@router.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    if message.from_user.id not in ADMIN_IDS:
        return
    users, refs, stars = await total_stats()
    await message.answer(
        f"Пользователей: {users}\nРефералов: {refs}\nЗвёзд выдано: {stars}"
    )


# ---------------------------------------------------------------------------
# Запуск
# ---------------------------------------------------------------------------

async def on_startup() -> None:
    global HTTP_SESSION
    await init_db()
    HTTP_SESSION = aiohttp.ClientSession()
    gifts = await fetch_available_gifts(HTTP_SESSION)
    if gifts:
        GIFTS_CACHE.clear()
        GIFTS_CACHE.extend(gifts)
        logger.info("Загружено %d обычных подарков из Telegram API", len(gifts))
    else:
        logger.warning("Используется фолбэк-список подарков с официальными ценами")


async def on_shutdown() -> None:
    if HTTP_SESSION is not None:
        await HTTP_SESSION.close()


async def main() -> None:
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)
    dp.include_router(router)
    logger.info("Бот запускается...")
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


async def health_server() -> None:
    """Маленький HTTP-сервер на 0.0.0.0:$PORT.
    Нужен для Render Web Service (free) — Render требует открытый HTTP-порт.
    На работу бота не влияет.
    """
    from aiohttp import web

    async def health(_: web.Request) -> web.Response:
        return web.Response(text="ok", content_type="text/plain")

    port = int(os.getenv("PORT", "8080"))
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info("Health endpoint слушает порт %d", port)


async def run() -> None:
    await on_startup()
    dp.include_router(router)
    await asyncio.gather(
        health_server(),
        dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types()),
    )


if __name__ == "__main__":
    if not BOT_TOKEN:
        raise SystemExit(
            "BOT_TOKEN не задан. Укажи его в переменных окружения или в .env."
        )
    try:
        asyncio.run(run())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Бот остановлен")
