"""
Gift Tracker Bot — поиск подарков на перепродаже (Telegram Gifts resale)
с чёрным фоном, админ-панель, промокоды, заявки.

Установка:
    pip install -U "aiogram>=3.7" telethon

Запуск:
    python gift_tracker_bot.py
(при первом запуске Telethon спросит номер телефона и код — это сессия сканера)

Секреты лучше задавать переменными окружения BOT_TOKEN, API_ID, API_HASH
или вписать в константы ниже. Никому их не показывай.
"""
import asyncio
import getpass
import html
import json
import logging
import os
import random
import re
import secrets
import sqlite3
import string
import sys
import time

import aiohttp

try:
    from aiogram import Bot, Dispatcher, F
    from aiogram.client.default import DefaultBotProperties
except ImportError:
    raise SystemExit('Старый aiogram. Выполни: pip install -U "aiogram>=3.7" telethon')
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton as Btn,
    InlineKeyboardMarkup as Kb,
    Message,
)
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, SessionPasswordNeededError
from telethon.tl import types as tl
try:
    from telethon.tl.functions.payments import (
        GetResaleStarGiftsRequest,
        GetStarGiftsRequest,
    )
except ImportError:
    raise SystemExit("Старый Telethon (нет методов подарков). Выполни: pip install -U telethon")

# ================== НАСТРОЙКИ ==================
BOT_TOKEN = os.getenv("BOT_TOKEN") or "9141794253:AAGWHu_al8zzzYdkpJOJNhUANeKNenQbI7s"
API_ID = int(os.getenv("API_ID") or 37507378)          # https://my.telegram.org
API_HASH = os.getenv("API_HASH") or "b8107b593202ee1dae7ab82a518a4a1c"

ADMIN_ID = int(os.getenv("ADMIN_ID") or 9159992390)
OWNER_USERNAME = "Wolycaiq"

# Названия фонов (backdrop), считающиеся чёрными/монохромными (в нижнем регистре)
BACKDROPS = {"black", "onyx black", "graphite"}

# NFT, которые ищет трекер (пока один). Ключ -> (название в меню, варианты имени в нижнем регистре)
GIFTS = {
    "snoop": ("🐶 Snoop Dogg", ("snoop dogg", "snoop dog")),
}
# True — искать только с чёрными фонами (BACKDROPS), False — любые фоны
BACKDROP_ONLY = True
# Ключ TON API (необязательно, снимает лимиты): https://tonconsole.com
TONAPI_KEY = os.getenv("TONAPI_KEY") or ""
# Коллекция юзернеймов Telegram на блокчейне TON
USERNAMES_COLLECTION = "EQCA14o1-VWhS2efqoh_9M1b_A9DtKTuoqfmkn83AbJzwnPi"

# ---- Источник данных: чат с парсером в Telegram ----
SELLERS_INTERVAL = 20    # как часто трекер читает новые строки таблицы
# Боты/чаты, сообщения из которых читает твой аккаунт (юзернеймы без @).
# Можно добавлять из бота: /addsource @имя
SOURCE_BOTS: list = ["GiftParserAgent"]
# True — трекер работает ТОЛЬКО по данным парсера (сканер маркета Telegram выключен).
ONLY_PARSER = True

# Приблизительный курс для диапазонов цен: лоты в TON переводятся в звёзды.
# Поменяй под реальный курс (сколько ⭐ примерно стоит 1 TON).
STARS_PER_TON = 200

# Диапазоны цен в звёздах
RANGES = {
    "r1": (500, 1000),
    "r2": (1000, 5000),
    "r3": (5000, 10000),
}

SCAN_INTERVAL = 60      # секунд между автопроходами
MAX_PAGES = 10          # максимум страниц (по 50 лотов) на один подарок
CACHE_TTL = 120         # сколько секунд результат поиска считается свежим
BASE_DIR = os.getenv("DATA_DIR") or os.path.dirname(os.path.abspath(__file__))
os.makedirs(BASE_DIR, exist_ok=True)
DB_FILE = os.path.join(BASE_DIR, "data.json")
TG_SESSION = os.getenv("TG_SESSION") or ""
SESSION_FILE = os.path.join(BASE_DIR, "scanner")
# ===============================================


# ---------------- Neon (Postgres): хранение файлов данных ----------------
# Если задана переменная DATABASE_URL, data.json и sellers.sqlite3 при старте
# восстанавливаются из Neon и периодически сохраняются туда. Остальная логика не меняется.
DATABASE_URL = os.getenv("DATABASE_URL") or ""
_SYNC_FILES = ("data.json", "sellers.sqlite3", "session.string")
_sync_hash: dict = {}


def _neon_conn():
    import psycopg2
    conn = psycopg2.connect(DATABASE_URL, connect_timeout=15)
    with conn, conn.cursor() as c:
        c.execute("CREATE TABLE IF NOT EXISTS bot_files ("
                  "name text PRIMARY KEY, content bytea NOT NULL, "
                  "updated timestamptz DEFAULT now())")
    return conn


def neon_restore():
    if not DATABASE_URL:
        return
    import hashlib
    try:
        conn = _neon_conn()
        try:
            with conn, conn.cursor() as c:
                for name in _SYNC_FILES:
                    c.execute("SELECT content FROM bot_files WHERE name=%s", (name,))
                    row = c.fetchone()
                    if row:
                        data = bytes(row[0])
                        with open(os.path.join(BASE_DIR, name), "wb") as f:
                            f.write(data)
                        _sync_hash[name] = hashlib.md5(data).hexdigest()
                        print(f"☁️ Восстановлено из Neon: {name} ({len(data) // 1024} КБ)")
        finally:
            conn.close()
    except Exception as e:
        # без успешного восстановления не стартуем, чтобы не затереть данные в Neon пустыми файлами
        raise SystemExit(f"Не удалось подключиться к Neon: {e}")


def _read_snapshot(name):
    path = os.path.join(BASE_DIR, name)
    if not os.path.exists(path):
        return None
    if name.endswith(".sqlite3"):
        tmp = path + ".snap"
        src = sqlite3.connect(path)
        dst = sqlite3.connect(tmp)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        with open(tmp, "rb") as f:
            data = f.read()
        os.remove(tmp)
        return data
    with open(path, "rb") as f:
        return f.read()


def neon_push(names):
    if not DATABASE_URL:
        return
    import hashlib
    import psycopg2
    conn = _neon_conn()
    try:
        with conn, conn.cursor() as c:
            for name in names:
                data = _read_snapshot(name)
                if data is None:
                    continue
                h = hashlib.md5(data).hexdigest()
                if _sync_hash.get(name) == h:
                    continue
                c.execute(
                    "INSERT INTO bot_files (name, content, updated) VALUES (%s, %s, now()) "
                    "ON CONFLICT (name) DO UPDATE SET content = EXCLUDED.content, updated = now()",
                    (name, psycopg2.Binary(data)))
                _sync_hash[name] = h
    finally:
        conn.close()


async def neon_sync_loop():
    if not DATABASE_URL:
        return
    n = 0
    while True:
        await asyncio.sleep(30)
        n += 1
        names = ["data.json"] + (["sellers.sqlite3"] if n % 4 == 0 else [])
        try:
            await asyncio.to_thread(neon_push, names)
        except Exception as e:
            print("⚠️ Neon sync:", e)


logging.basicConfig(level=logging.INFO)
bot = Bot(
    BOT_TOKEN,
    default=DefaultBotProperties(
        parse_mode=ParseMode.HTML, link_preview_is_disabled=True
    ),
)
dp = Dispatcher()
from telethon.sessions import StringSession

# Подтягиваем файлы из Neon ДО создания клиента, чтобы взять сохранённый вход (session.string)
neon_restore()
SESSION_STR_FILE = os.path.join(BASE_DIR, "session.string")


def _saved_session() -> str:
    if os.path.exists(SESSION_STR_FILE):
        with open(SESSION_STR_FILE, encoding="utf-8") as f:
            return f.read().strip()
    return ""


_SESSION_STR = _saved_session() or TG_SESSION
_USE_STRING_SESSION = bool(_SESSION_STR or DATABASE_URL or os.getenv("PORT"))
tg = TelegramClient(StringSession(_SESSION_STR) if _USE_STRING_SESSION else SESSION_FILE, API_ID, API_HASH)

# ---------------- база (json) ----------------
db: dict = {"users": {}, "promos": {}, "requests": {}}


def load_db():
    if os.path.exists(DB_FILE):
        with open(DB_FILE, encoding="utf-8") as f:
            db.update(json.load(f))
    for k in ("users", "promos", "requests"):
        db.setdefault(k, {})


def save_db():
    tmp = DB_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(db, f, ensure_ascii=False, indent=1)
    os.replace(tmp, DB_FILE)




def get_user(uid: int, tg_user=None) -> dict:
    u = db["users"].setdefault(
        str(uid), {"name": "", "username": "", "expires": None, "ranges": []}
    )
    if tg_user:
        u["name"] = tg_user.full_name
        u["username"] = tg_user.username or ""
    return u


def gift_key(title) -> str | None:
    t = (title or "").lower()
    for key, (_, names) in GIFTS.items():
        if any(n in t for n in names):
            return key
    return None


def user_gifts(uid: int) -> list:
    return get_user(uid).get("gifts", list(GIFTS))


def has_access(uid: int) -> bool:
    if uid == ADMIN_ID:
        return True
    u = db["users"].get(str(uid))
    if not u:
        return False
    e = u.get("expires")
    return e is not None and (e == 0 or e > time.time())


def grant(uid: int, days: int):
    """days=0 — навсегда."""
    u = get_user(uid)
    if days == 0:
        u["expires"] = 0
    elif u.get("expires") != 0:
        base = max(time.time(), u.get("expires") or 0)
        u["expires"] = base + days * 86400
    save_db()


def revoke(uid: int):
    get_user(uid)["expires"] = None
    save_db()


def fmt_expiry(uid: int) -> str:
    if uid == ADMIN_ID:
        return "админ"
    e = db["users"].get(str(uid), {}).get("expires")
    if e is None:
        return "нет доступа"
    if e == 0:
        return "навсегда"
    return time.strftime("до %d.%m.%Y %H:%M", time.localtime(e))


def new_code() -> str:
    alphabet = string.ascii_uppercase + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(8))


def redeem(uid: int, code: str) -> str:
    code = code.strip().upper()
    p = db["promos"].get(code)
    if not p:
        return "❌ Промокод не найден."
    if str(uid) in p["used_by"]:
        return "❌ Ты уже использовал этот промокод."
    if len(p["used_by"]) >= p["uses"]:
        return "❌ Промокод закончился."
    p["used_by"].append(str(uid))
    grant(uid, p["days"])
    return f"✅ Промокод активирован! Доступ: {fmt_expiry(uid)}"


# ---------------- клавиатуры ----------------
def kb_guest() -> Kb:
    return Kb(inline_keyboard=[
        [Btn(text="💳 Купить подписку", callback_data="buy")],
        [Btn(text="📨 Кинуть заявку в трекер", callback_data="apply")],
    ])


def kb_main(uid: int) -> Kb:
    on = get_user(uid)["ranges"]
    rows = [[Btn(text="🔎 Искать лоты", callback_data="search")]]
    if not ONLY_PARSER:
        rows.append([Btn(text="🎲 Случайные NFT с маркета", callback_data="rnd")])
        gon = user_gifts(uid)
        for key, (label, _) in GIFTS.items():
            mark = "✅" if key in gon else "⬜"
            rows.append([Btn(text=f"{mark} {label}", callback_data=f"g:{key}")])
    for key, (lo, hi) in RANGES.items():
        mark = "✅" if key in on else "⬜"
        rows.append([Btn(text=f"{mark} {lo}–{hi} ⭐", callback_data=f"t:{key}")])
    rows.append([
        Btn(text="👤 Подписка", callback_data="me"),
        Btn(text="🎟 Промокод", callback_data="promo"),
    ])
    if uid == ADMIN_ID:
        rows.append([Btn(text="⚙️ Админ-панель", callback_data="adm")])
    return Kb(inline_keyboard=rows)


def kb_admin() -> Kb:
    return Kb(inline_keyboard=[
        [Btn(text="🎟 Создать промокод", callback_data="adm:new")],
        [Btn(text="📋 Промокоды", callback_data="adm:promos")],
        [Btn(text="📨 Заявки", callback_data="adm:reqs")],
        [Btn(text="👥 Пользователи", callback_data="adm:users")],
        [Btn(text="🕵️ Парсер продавцов", callback_data="adm:sell")],
        [Btn(text="🖥 Просмотр парсера", callback_data="pm:open"),
         Btn(text="⚙️ Конфиг парсера", callback_data="pc")],
        [Btn(text="⬅️ Назад", callback_data="back")],
    ])


def kb_request(uid: int) -> Kb:
    return Kb(inline_keyboard=[[
        Btn(text="✅ Навсегда", callback_data=f"rq:ok:{uid}"),
        Btn(text="✅ 30 дней", callback_data=f"rq:30:{uid}"),
        Btn(text="❌", callback_data=f"rq:no:{uid}"),
    ]])


MAIN_TEXT = (
    "🖤 <b>Трекер подарков</b>\n"
    "Ищу NFT <b>Snoop Dogg</b> на перепродаже и присылаю продавца.\n"
    "Выбери диапазоны для автоуведомлений или жми «Искать лоты»."
)
if ONLY_PARSER:
    MAIN_TEXT = (
        "🖤 <b>Трекер подарков</b>\n"
        "Показываю продавцов и лоты, которые нашёл парсер.\n"
        "Выбери диапазоны цен для автоуведомлений или жми «Искать лоты»."
    )
GUEST_TEXT = "🖤 <b>Трекер подарков</b>\nДоступ к трекеру — по подписке или по заявке."


async def show(c: CallbackQuery, text: str, markup: Kb | None = None):
    try:
        await c.message.edit_text(text, reply_markup=markup)
    except Exception:
        await c.message.answer(text, reply_markup=markup)


async def send_menu(m: Message, uid: int):
    if has_access(uid):
        await m.answer(MAIN_TEXT, reply_markup=kb_main(uid))
    else:
        await m.answer(GUEST_TEXT, reply_markup=kb_guest())


# ---------------- состояния ----------------
class UserSt(StatesGroup):
    promo = State()


class AdminSt(StatesGroup):
    new_promo = State()


# ---------------- команды ----------------
# ---------------- вход в аккаунт сканера прямо в боте ----------------
_login = {"step": None, "phone": None, "hash": None}
SCANNER_TASKS: list = []


def start_scanner():
    if SCANNER_TASKS:
        return
    SCANNER_TASKS.extend([
        asyncio.create_task(pipeline_loop()),
        asyncio.create_task(initial_backfill()),
        asyncio.create_task(crawl_loop()),
    ])
    if not ONLY_PARSER:
        SCANNER_TASKS.append(asyncio.create_task(scanner_loop()))


@dp.message(Command("login"))
async def cmd_login(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    if await tg.is_user_authorized():
        await m.answer("✅ Сканер уже авторизован.")
        return
    _login.update(step="phone", phone=None, hash=None)
    await m.answer("📱 Отправь номер аккаунта для сканера в формате +79001234567\n"
                   "Отмена: /cancel")


@dp.message(Command("cancel"))
async def cmd_cancel_login(m: Message):
    if m.from_user.id == ADMIN_ID and _login["step"]:
        _login.update(step=None, phone=None, hash=None)
        await m.answer("Вход отменён.")


def _is_login_input(m: Message) -> bool:
    return bool(m.from_user and m.from_user.id == ADMIN_ID and _login["step"]
                and m.text and not m.text.startswith("/"))


async def _login_done(m: Message):
    _login.update(step=None, phone=None, hash=None)
    if isinstance(tg.session, StringSession):
        with open(SESSION_STR_FILE, "w", encoding="utf-8") as f:
            f.write(tg.session.save())
        if DATABASE_URL:
            try:
                await asyncio.to_thread(neon_push, ["session.string"])
            except Exception as e:
                await m.answer("⚠️ Вход выполнен, но не сохранился в Neon: "
                               + html.escape(str(e)))
        else:
            await m.answer("⚠️ DATABASE_URL не задан: после перезапуска войти придётся заново.")
    start_scanner()
    await m.answer("✅ Вход выполнен, сканер запущен.")


@dp.message(_is_login_input)
async def login_input(m: Message):
    text = m.text.strip()
    step = _login["step"]
    try:
        if step == "phone":
            phone = re.sub(r"[^\d+]", "", text)
            sent = await tg.send_code_request(phone)
            _login.update(phone=phone, hash=sent.phone_code_hash, step="code")
            await m.answer("📨 Код отправлен в Telegram на этот аккаунт.\n"
                           "Отправь его <b>через дефисы</b>, например <code>1-2-3-4-5</code> "
                           "(если отправить просто цифры, Telegram может заблокировать код).")
        elif step == "code":
            code = re.sub(r"\D", "", text)
            try:
                await m.delete()
            except Exception:
                pass
            try:
                await tg.sign_in(_login["phone"], code, phone_code_hash=_login["hash"])
            except SessionPasswordNeededError:
                _login["step"] = "password"
                await m.answer("🔑 Нужен пароль двухфакторной защиты. Отправь его.")
                return
            await _login_done(m)
        elif step == "password":
            try:
                await m.delete()
            except Exception:
                pass
            await tg.sign_in(password=text)
            await _login_done(m)
    except Exception as e:
        _login.update(step=None, phone=None, hash=None)
        await m.answer("❌ Ошибка: " + html.escape(str(e)) +
                       "\nПопробуй снова: /login (код вводи через дефисы).")


@dp.message(CommandStart())
async def cmd_start(m: Message, state: FSMContext):
    await state.clear()
    get_user(m.from_user.id, m.from_user)
    save_db()
    await send_menu(m, m.from_user.id)


@dp.message(Command("admin"))
async def cmd_admin(m: Message):
    if m.from_user.id == ADMIN_ID:
        await m.answer("⚙️ <b>Админ-панель</b>", reply_markup=kb_admin())


@dp.message(Command("promo"))
async def cmd_promo(m: Message):
    parts = (m.text or "").split()
    if len(parts) < 2:
        return await m.answer("Использование: /promo КОД")
    get_user(m.from_user.id, m.from_user)
    await m.answer(redeem(m.from_user.id, parts[1]))
    await send_menu(m, m.from_user.id)


@dp.message(Command("grant"))
async def cmd_grant(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()
    try:
        uid, days = int(parts[1]), int(parts[2])
    except (IndexError, ValueError):
        return await m.answer("Использование: /grant ID ДНИ  (0 = навсегда)")
    grant(uid, days)
    await m.answer(f"✅ {uid}: {fmt_expiry(uid)}")
    try:
        await bot.send_message(uid, f"✅ Тебе выдан доступ: {fmt_expiry(uid)}\nЖми /start")
    except Exception:
        pass


@dp.message(Command("revoke"))
async def cmd_revoke(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()
    try:
        uid = int(parts[1])
    except (IndexError, ValueError):
        return await m.answer("Использование: /revoke ID")
    revoke(uid)
    await m.answer(f"🚫 Доступ {uid} отключён.")


# ---------------- пользователь ----------------
@dp.callback_query(F.data == "back")
async def cb_back(c: CallbackQuery, state: FSMContext):
    await state.clear()
    uid = c.from_user.id
    if has_access(uid):
        await show(c, MAIN_TEXT, kb_main(uid))
    else:
        await show(c, GUEST_TEXT, kb_guest())
    await c.answer()


@dp.callback_query(F.data == "buy")
async def cb_buy(c: CallbackQuery):
    kb = Kb(inline_keyboard=[
        [Btn(text="✍️ Написать владельцу", url=f"https://t.me/{OWNER_USERNAME}")],
        [Btn(text="🎟 У меня есть промокод", callback_data="promo")],
        [Btn(text="⬅️ Назад", callback_data="back")],
    ])
    await show(
        c,
        f"💳 <b>Покупка подписки</b>\nНапиши владельцу: @{OWNER_USERNAME}",
        kb,
    )
    await c.answer()


@dp.callback_query(F.data == "apply")
async def cb_apply(c: CallbackQuery):
    uid = c.from_user.id
    if has_access(uid):
        return await c.answer("У тебя уже есть доступ.", show_alert=True)
    if str(uid) in db["requests"]:
        return await c.answer("Заявка уже отправлена, ожидай ответа.", show_alert=True)
    get_user(uid, c.from_user)
    db["requests"][str(uid)] = {"ts": time.time()}
    save_db()
    await bot.send_message(ADMIN_ID, request_text(uid), reply_markup=kb_request(uid))
    await show(c, "📨 Заявка отправлена. Как только её рассмотрят — я напишу.", Kb(
        inline_keyboard=[[Btn(text="⬅️ Назад", callback_data="back")]]
    ))
    await c.answer()


def request_text(uid: int) -> str:
    u = db["users"].get(str(uid), {})
    uname = f"@{u['username']}" if u.get("username") else "без username"
    return (
        "📨 <b>Новая заявка в трекер</b>\n"
        f"<a href=\"tg://user?id={uid}\">{html.escape(u.get('name') or str(uid))}</a> "
        f"({uname})\nID: <code>{uid}</code>"
    )


@dp.callback_query(F.data == "me")
async def cb_me(c: CallbackQuery):
    await c.answer(f"Доступ: {fmt_expiry(c.from_user.id)}", show_alert=True)


@dp.callback_query(F.data == "promo")
async def cb_promo(c: CallbackQuery, state: FSMContext):
    await state.set_state(UserSt.promo)
    await c.message.answer("🎟 Отправь промокод сообщением:")
    await c.answer()


@dp.message(UserSt.promo)
async def st_promo(m: Message, state: FSMContext):
    await state.clear()
    get_user(m.from_user.id, m.from_user)
    await m.answer(redeem(m.from_user.id, m.text or ""))
    await send_menu(m, m.from_user.id)


@dp.callback_query(F.data.startswith("g:"))
async def cb_gift(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    key = c.data.split(":")[1]
    if key not in GIFTS:
        return await c.answer()
    cur = list(user_gifts(uid))
    if key in cur:
        cur.remove(key)
    else:
        cur.append(key)
    get_user(uid)["gifts"] = cur
    save_db()
    await c.message.edit_reply_markup(reply_markup=kb_main(uid))
    await c.answer()


@dp.callback_query(F.data.startswith("t:"))
async def cb_toggle(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    key = c.data.split(":")[1]
    cur = get_user(uid)["ranges"]
    if key in cur:
        cur.remove(key)
    else:
        cur.append(key)
    save_db()
    await c.message.edit_reply_markup(reply_markup=kb_main(uid))
    await c.answer()


# ---------------- админ-панель ----------------
def admin_only(c: CallbackQuery) -> bool:
    return c.from_user.id == ADMIN_ID


@dp.callback_query(F.data == "adm")
async def cb_adm(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await show(c, "⚙️ <b>Админ-панель</b>", kb_admin())
    await c.answer()


@dp.callback_query(F.data == "adm:new")
async def cb_adm_new(c: CallbackQuery, state: FSMContext):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await state.set_state(AdminSt.new_promo)
    await c.message.answer(
        "Отправь: <code>ДНИ [КОЛ-ВО_АКТИВАЦИЙ] [СВОЙ_КОД]</code>\n"
        "Примеры:\n<code>30 10</code> — 30 дней, 10 активаций, код случайный\n"
        "<code>7 1 SUMMER</code> — свой код\n"
        "ДНИ = 0 — доступ навсегда."
    )
    await c.answer()


@dp.message(AdminSt.new_promo)
async def st_new_promo(m: Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()
    try:
        days = int(parts[0])
        uses = int(parts[1]) if len(parts) > 1 else 1
        code = parts[2].upper() if len(parts) > 2 else new_code()
        assert days >= 0 and uses >= 1
    except (IndexError, ValueError, AssertionError):
        return await m.answer("Неверный формат. Пример: <code>30 10</code>")
    if code in db["promos"]:
        return await m.answer("Такой код уже есть, выбери другой.")
    db["promos"][code] = {"days": days, "uses": uses, "used_by": []}
    save_db()
    await state.clear()
    d = "навсегда" if days == 0 else f"{days} дн."
    await m.answer(
        f"✅ Промокод создан: <code>{code}</code>\n{d}, активаций: {uses}",
        reply_markup=kb_admin(),
    )


@dp.callback_query(F.data == "adm:promos")
async def cb_adm_promos(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    promos = db["promos"]
    if not promos:
        await show(c, "Промокодов нет.", Kb(inline_keyboard=[
            [Btn(text="⬅️ Назад", callback_data="adm")]]))
        return await c.answer()
    lines, rows = [], []
    for code, p in promos.items():
        d = "навсегда" if p["days"] == 0 else f"{p['days']} дн."
        lines.append(f"<code>{code}</code> — {d}, {len(p['used_by'])}/{p['uses']}")
        rows.append([Btn(text=f"🗑 {code}", callback_data=f"adm:del:{code}")])
    rows.append([Btn(text="⬅️ Назад", callback_data="adm")])
    await show(c, "📋 <b>Промокоды</b>\n" + "\n".join(lines), Kb(inline_keyboard=rows))
    await c.answer()


@dp.callback_query(F.data.startswith("adm:del:"))
async def cb_adm_del(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    db["promos"].pop(c.data.split(":", 2)[2], None)
    save_db()
    await c.answer("Удалён")
    await cb_adm_promos(c)


@dp.callback_query(F.data == "adm:reqs")
async def cb_adm_reqs(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    if not db["requests"]:
        await c.answer("Заявок нет", show_alert=True)
        return
    for uid in list(db["requests"]):
        await c.message.answer(request_text(int(uid)), reply_markup=kb_request(int(uid)))
    await c.answer()


@dp.callback_query(F.data.startswith("rq:"))
async def cb_request(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    _, action, uid_s = c.data.split(":")
    uid = int(uid_s)
    db["requests"].pop(uid_s, None)
    if action == "no":
        save_db()
        await c.message.edit_text(c.message.html_text + "\n\n❌ Отклонено")
        try:
            await bot.send_message(uid, "❌ Твоя заявка в трекер отклонена.")
        except Exception:
            pass
    else:
        grant(uid, 0 if action == "ok" else 30)
        await c.message.edit_text(
            c.message.html_text + f"\n\n✅ Принят ({fmt_expiry(uid)})"
        )
        try:
            await bot.send_message(
                uid, f"✅ Заявка принята! Доступ: {fmt_expiry(uid)}\nЖми /start"
            )
        except Exception:
            pass
    await c.answer()


@dp.callback_query(F.data == "adm:users")
async def cb_adm_users(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    lines = []
    for uid_s, u in db["users"].items():
        if has_access(int(uid_s)) and int(uid_s) != ADMIN_ID:
            uname = f"@{u['username']}" if u.get("username") else html.escape(u.get("name", ""))
            lines.append(f"<code>{uid_s}</code> {uname} — {fmt_expiry(int(uid_s))}")
    text = "👥 <b>Пользователи с доступом</b>\n" + (
        "\n".join(lines[:50]) if lines else "пока никого"
    ) + "\n\n/grant ID ДНИ — выдать (0 = навсегда)\n/revoke ID — забрать"
    await show(c, text, Kb(inline_keyboard=[[Btn(text="⬅️ Назад", callback_data="adm")]]))
    await c.answer()


# ---------------- сканер ----------------
scan_lock = asyncio.Lock()
cache = {"ts": 0.0, "lots": []}
seen: set[int] = set()
stats: dict = {}


def reset_stats():
    stats.clear()
    stats.update(gifts_total=0, gifts_resale=0, listings=0, no_price=0,
                 out_range=0, wrong_bd=0, wrong_gift=0, titles=[], gifts_scanned=0, matched=0, no_black_gifts=0,
                 backdrops=set(), errors=[], sample="")


def get_prices(ug):
    """(звёзды | None, TON | None). Лот может продаваться за ⭐, за TON или за оба."""
    stars = ton = None
    for amt in getattr(ug, "resell_amount", None) or []:
        if isinstance(amt, tl.StarsAmount):
            stars = int(amt.amount)
        elif type(amt).__name__ == "StarsTonAmount":
            ton = int(amt.amount) / 1e9  # наноTON -> TON
    return stars, ton


def price_eq(stars, ton):
    """Цена в звёздах (для TON-лотов — по STARS_PER_TON)."""
    if stars is not None:
        return stars
    if ton is not None:
        return int(ton * STARS_PER_TON)
    return None


def rarity_pct(a) -> str:
    pm = getattr(a, "rarity_permille", None)
    if pm is None:
        pm = getattr(getattr(a, "rarity", None), "permille", None)
    return f" ({pm / 10:g}%)" if pm is not None else ""


def attr_info(ug) -> dict:
    out = {"model": "—", "backdrop": "—", "pattern": "—"}
    for a in ug.attributes:
        name = getattr(a, "name", None)
        if not name:
            continue
        if isinstance(a, tl.StarGiftAttributeModel):
            out["model"] = name + rarity_pct(a)
        elif isinstance(a, tl.StarGiftAttributeBackdrop):
            out["backdrop"] = name + rarity_pct(a)
        elif isinstance(a, tl.StarGiftAttributePattern):
            out["pattern"] = name + rarity_pct(a)
    return out


def range_of(price: int):
    for key, (lo, hi) in RANGES.items():
        if lo <= price < hi or (price == hi and key == list(RANGES)[-1]):
            return key
    return None


def stars_price(ug):
    for amt in getattr(ug, "resell_amount", None) or []:
        if isinstance(amt, tl.StarsAmount):
            return int(amt.amount)
    return None


def user_username(u) -> str | None:
    """Основной юзернейм или любой активный (в т.ч. коллекционный)."""
    if u is None:
        return None
    if getattr(u, "username", None):
        return u.username
    for x in getattr(u, "usernames", None) or []:
        if getattr(x, "active", True) and getattr(x, "username", None):
            return x.username
    return None


def seller_html(ug, users: dict) -> str:
    owner = getattr(ug, "owner_id", None)
    if isinstance(owner, tl.PeerUser):
        u = users.get(owner.user_id)
        un = user_username(u)
        if un:
            return f"@{un}"
        return f'<a href="tg://user?id={owner.user_id}">продавец</a>'
    return html.escape(getattr(ug, "owner_name", None) or "скрыт")


def seller_fields(ug, users: dict) -> dict:
    owner = getattr(ug, "owner_id", None)
    out = {
        "uid": None, "uname": None, "sname": "",
        "wallet": getattr(ug, "owner_address", None) or None,
        "oname": getattr(ug, "owner_name", None) or "",
    }
    if isinstance(owner, tl.PeerUser):
        u = users.get(owner.user_id)
        out["uid"] = owner.user_id
        out["uname"] = user_username(u)
        if u is not None:
            out["sname"] = (
                f"{getattr(u, 'first_name', '') or ''} {getattr(u, 'last_name', '') or ''}"
            ).strip()
    return out


uname_cache: dict = {}


wallet_cache: dict = {}
_tonapi_lock = asyncio.Lock()
_tonapi_last = 0.0


async def wallet_usernames(addr: str) -> list:
    """Telegram-юзернеймы (коллекционные), которыми владеет этот TON-кошелёк."""
    global _tonapi_last
    if addr in wallet_cache:
        return wallet_cache[addr]
    names: list = []
    async with _tonapi_lock:  # без ключа TON API пускает ~1 запрос в секунду
        wait = 1.1 - (time.time() - _tonapi_last)
        if wait > 0:
            await asyncio.sleep(wait)
        try:
            headers = {"Authorization": f"Bearer {TONAPI_KEY}"} if TONAPI_KEY else {}
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as sess:
                async with sess.get(
                    f"https://tonapi.io/v2/accounts/{addr}/nfts",
                    params={"collection": USERNAMES_COLLECTION, "limit": 20},
                ) as r:
                    if r.status == 200:
                        data = await r.json()
                        for it in data.get("nft_items", []):
                            n = (it.get("metadata") or {}).get("name", "")
                            if n.startswith("@") and len(n) > 1:
                                names.append(n[1:])
                    else:
                        logging.warning("tonapi status %s for %s", r.status, addr)
                        _tonapi_last = time.time()
                        return names  # не кэшируем неудачу
        except Exception:
            logging.exception("tonapi lookup failed")
            _tonapi_last = time.time()
            return names
        _tonapi_last = time.time()
    wallet_cache[addr] = names
    return names


async def enrich(lot: dict):
    """Ищем юзернейм продавца: сначала по аккаунту владельца, затем по его TON-кошельку."""
    if lot.get("uname"):
        return
    uid = lot.get("uid")
    if uid:
        if uid not in uname_cache:
            try:
                ent = await tg.get_entity(uid)
                uname_cache[uid] = user_username(ent)
            except Exception:
                uname_cache[uid] = None
        if uname_cache[uid]:
            lot["uname"] = uname_cache[uid]
            lot["seller"] = f"@{uname_cache[uid]}"
            return
    if lot.get("wallet"):
        names = await wallet_usernames(lot["wallet"])
        if names:
            lot["uname"] = names[0]
            lot["via_wallet"] = True
            lot["more_names"] = names[1:4]
            lot["seller"] = f"@{names[0]}"


def lot_kb(lot: dict, extra=None) -> Kb:
    row = []
    if lot.get("uname"):
        row.append(Btn(text="✉️ Написать продавцу", url=f"https://t.me/{lot['uname']}"))
    row.append(Btn(text="🎁 Открыть NFT", url=f"https://t.me/nft/{lot['slug']}"))
    rows = [row]
    row2 = [Btn(text="🔗 Fragment", url=f"https://fragment.com/gift/{lot['slug'].lower()}")]
    if lot.get("wallet"):
        row2.append(Btn(text="👛 Кошелёк", url=f"https://tonviewer.com/{lot['wallet']}"))
    rows.append(row2)
    if extra:
        rows.append(extra)
    return Kb(inline_keyboard=rows)


def fmt_price(lot: dict) -> str:
    stars, ton, eq = lot.get("stars"), lot.get("ton"), lot.get("price")
    if ton is not None and stars is not None:
        return f"{ton:.2f} TON · {stars} ⭐"
    if ton is not None:
        return f"{ton:.2f} TON (≈{eq} ⭐)"
    if stars is not None:
        return f"{stars} ⭐"
    return "—"


def wallet_line(lot: dict) -> str:
    w = lot.get("wallet")
    return f"Кошелёк: <code>{html.escape(w)}</code>\n" if w else ""


def lot_text(lot: dict) -> str:
    seller = lot["seller"]
    if lot.get("via_wallet"):
        seller = f"@{lot['uname']} <i>(найден по кошельку, вероятный владелец)</i>"
        if lot.get("more_names"):
            seller += "\nДругие юзернеймы кошелька: " + ", ".join(
                "@" + n for n in lot["more_names"])
    elif lot.get("sname") and lot.get("uname"):
        seller = f"{html.escape(lot['sname'])} @{lot['uname']}"
    elif not lot.get("uid") and lot.get("wallet"):
        seller = html.escape(lot.get("oname") or "владелец по кошельку")
    return (
        f"🖤 <b>{html.escape(lot['title'])} #{lot['num']}</b>\n"
        f"Цена: <b>{fmt_price(lot)}</b>\n"
        f"Модель: {html.escape(lot.get('model', '—'))}\n"
        f"Фон: {html.escape(lot.get('backdrop', '—'))}\n"
        f"Узор: {html.escape(lot.get('pattern', '—'))}\n"
        f"Продавец: {seller}\n"
        f"{wallet_line(lot)}"
        f"<a href=\"https://t.me/nft/{lot['slug']}\">Открыть подарок</a>"
    )


async def collect_for_gift(g) -> list[dict]:
    max_price = max(hi for _, hi in RANGES.values())
    first = await tg(GetResaleStarGiftsRequest(
        gift_id=g.id, offset="", limit=50, sort_by_price=True
    ))
    attrs = getattr(first, "attributes", None)
    for a in attrs or []:
        if isinstance(a, tl.StarGiftAttributeBackdrop):
            stats["backdrops"].add(a.name)
    flt = None
    res = first
    if BACKDROP_ONLY and attrs:
        ids = [
            a.backdrop_id for a in attrs
            if isinstance(a, tl.StarGiftAttributeBackdrop)
            and a.name.lower() in BACKDROPS
        ]
        if not ids:
            stats["no_black_gifts"] += 1
            return []  # у этого подарка нет чёрных фонов
        flt = [tl.StarGiftAttributeIdBackdrop(backdrop_id=i) for i in ids]
        res = None  # перезапросим уже с фильтром по фону

    lots, offset = [], ""
    for _ in range(MAX_PAGES):
        if res is None:
            res = await tg(GetResaleStarGiftsRequest(
                gift_id=g.id, offset=offset, limit=50,
                sort_by_price=True, attributes=flt,
            ))
        users = {u.id: u for u in getattr(res, "users", [])}
        too_expensive = False
        for ug in res.gifts:
            stats["listings"] += 1
            if not stats["sample"]:
                stats["sample"] = repr(getattr(ug, "resell_amount", None))[:200]
            stars, ton = get_prices(ug)
            price = price_eq(stars, ton)
            if price is None:
                stats["no_price"] += 1
                continue
            if price > max_price:
                too_expensive = True
                break
            key = range_of(price)
            if key is None:
                stats["out_range"] += 1
                continue
            gk = gift_key(ug.title)
            if gk is None:
                stats["wrong_gift"] += 1
                continue
            bd = next(
                (a for a in ug.attributes
                 if isinstance(a, tl.StarGiftAttributeBackdrop)), None
            )
            if BACKDROP_ONLY and (not bd or bd.name.lower() not in BACKDROPS):
                stats["wrong_bd"] += 1
                continue
            stats["matched"] += 1
            lots.append({
                "id": ug.id, "title": ug.title, "num": ug.num, "slug": ug.slug,
                "price": price, "stars": stars, "ton": ton,
                "range": key, "gift": gk,
                "seller": seller_html(ug, users),
                **attr_info(ug),
                **seller_fields(ug, users),
            })
        offset = getattr(res, "next_offset", None)
        res = None
        if too_expensive or not offset:
            break
        await asyncio.sleep(0.5)
    return lots


async def _scan() -> list[dict]:
    """Вызывать только под scan_lock."""
    lots: list[dict] = []
    reset_stats()
    base = await tg(GetStarGiftsRequest(hash=0))
    all_gifts = getattr(base, "gifts", [])
    gifts = [g for g in all_gifts if getattr(g, "availability_resale", 0)]
    stats["gifts_total"], stats["gifts_resale"] = len(all_gifts), len(gifts)
    stats["titles"] = [str(getattr(g, "title", None)) for g in all_gifts][:25]
    wanted = [g for g in gifts if gift_key(getattr(g, "title", None))]
    if not wanted:
        # в списке нет названий — перебираем все, лоты отфильтруются по названию
        wanted = gifts
    gifts = wanted
    stats["gifts_scanned"] = len(gifts)
    logging.info("scan: %d gifts to scan", len(gifts))
    for g in gifts:
        try:
            lots += await collect_for_gift(g)
        except FloodWaitError as e:
            logging.warning("flood wait %s s", e.seconds)
            await asyncio.sleep(e.seconds + 1)
        except Exception as e:
            logging.exception("gift %s failed", getattr(g, "id", "?"))
            if len(stats["errors"]) < 5:
                stats["errors"].append(f"{type(e).__name__}: {e}"[:300])
        await asyncio.sleep(0.5)
    cache["ts"], cache["lots"] = time.time(), lots
    logging.info("scan done: %d matching lots", len(lots))
    return lots


async def get_lots() -> list[dict]:
    if time.time() - cache["ts"] < CACHE_TTL:
        return cache["lots"]
    async with scan_lock:
        if time.time() - cache["ts"] < CACHE_TTL:
            return cache["lots"]
        return await _scan()


async def notify(lot: dict):
    await enrich(lot)
    text = lot_text(lot)
    markup = lot_kb(lot)
    for uid_s, u in list(db["users"].items()):
        if (lot["range"] in u.get("ranges", [])
                and lot["gift"] in u.get("gifts", list(GIFTS))
                and has_access(int(uid_s))):
            try:
                await bot.send_message(int(uid_s), text, reply_markup=markup)
            except Exception as e:
                logging.warning("send fail %s: %s", uid_s, e)
            await asyncio.sleep(0.05)


async def scanner_loop():
    first = True
    err_reported = False
    while True:
        try:
            async with scan_lock:
                lots = await _scan()
            new = [l for l in lots if l["id"] not in seen]
            seen.update(l["id"] for l in lots)
            if not first:  # первый проход — только запоминаем, без спама
                for lot in new:
                    await notify(lot)
            for lot in new:
                await asyncio.to_thread(
                    add_seller, "telegram", lot.get("uname") or "",
                    lot.get("wallet") or "", f"{lot['title']} #{lot['num']}",
                    fmt_price(lot), 1,
                )
            first = False
        except Exception as e:
            logging.exception("scan error")
            if not err_reported:
                err_reported = True
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        f"⚠️ Сканер упал: <code>{html.escape(type(e).__name__)}: "
                        f"{html.escape(str(e))[:500]}</code>\nПодробности в консоли.",
                    )
                except Exception:
                    pass
        await asyncio.sleep(SCAN_INTERVAL)


@dp.callback_query(F.data == "search")
async def cb_search(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    if ONLY_PARSER:
        await c.answer()
        return await search_parser(c.message, uid)
    await c.answer()
    status = await c.message.answer("⏳ Ищу лоты…")
    try:
        lots = await get_lots()
    except Exception:
        logging.exception("manual search failed")
        return await status.edit_text("⚠️ Ошибка поиска, попробуй позже.")
    keys = get_user(uid)["ranges"] or list(RANGES)
    gon = user_gifts(uid)
    mine = sorted(
        (l for l in lots if l["range"] in keys and l["gift"] in gon),
        key=lambda l: l["price"],
    )
    if not mine:
        return await status.edit_text("Ничего не нашёл по выбранным диапазонам.")
    shown = mine[:15]
    await status.edit_text(f"🔎 Найдено: <b>{len(mine)}</b> (показываю {len(shown)}, от дешёвых)")
    for lot in shown:
        await enrich(lot)
        await c.message.answer(lot_text(lot), reply_markup=lot_kb(lot))
        await asyncio.sleep(0.1)


# ---------------- случайные NFT ----------------
rnd_pool = {"ts": 0.0, "gifts": []}
rnd_last: dict[int, float] = {}


def make_lot(ug, users: dict) -> dict:
    stars, ton = get_prices(ug)
    return {
        "id": ug.id, "title": ug.title, "num": ug.num, "slug": ug.slug,
        "price": price_eq(stars, ton), "stars": stars, "ton": ton,
        "range": None, "gift": gift_key(ug.title),
        "seller": seller_html(ug, users),
        **attr_info(ug),
        **seller_fields(ug, users),
    }


def has_username(ug, users: dict) -> bool:
    owner = getattr(ug, "owner_id", None)
    if isinstance(owner, tl.PeerUser):
        u = users.get(owner.user_id)
        return bool(user_username(u))
    return False


async def random_lots(n: int = 5) -> list[dict]:
    """Случайные лоты со всего маркета (любые подарки, цены и фоны)."""
    async with scan_lock:
        if time.time() - rnd_pool["ts"] > 600 or not rnd_pool["gifts"]:
            base = await tg(GetStarGiftsRequest(hash=0))
            rnd_pool["gifts"] = [
                g for g in getattr(base, "gifts", [])
                if getattr(g, "availability_resale", 0)
            ]
            rnd_pool["ts"] = time.time()
        pool = rnd_pool["gifts"]
        lots: list[dict] = []
        for g in random.sample(pool, min(len(pool), n * 2)):
            if len(lots) >= n:
                break
            try:
                res = await tg(GetResaleStarGiftsRequest(
                    gift_id=g.id, offset="", limit=50
                ))
            except FloodWaitError as e:
                logging.warning("flood wait %s s (random)", e.seconds)
                break
            except Exception:
                logging.exception("random gift %s failed", getattr(g, "id", "?"))
                continue
            users = {u.id: u for u in getattr(res, "users", [])}
            items = list(res.gifts)
            if not items:
                continue
            named = [ug for ug in items if has_username(ug, users)]
            lots.append(make_lot(random.choice(named or items), users))
            await asyncio.sleep(0.3)
        return lots


async def send_random(target: Message, uid: int, n: int = 5):
    if time.time() - rnd_last.get(uid, 0) < 10:
        return await target.answer("⏳ Подожди пару секунд перед следующим запросом.")
    rnd_last[uid] = time.time()
    status = await target.answer("⏳ Беру случайные NFT с маркета…")
    try:
        lots = await random_lots(n)
    except Exception:
        logging.exception("random failed")
        return await status.edit_text("⚠️ Не удалось получить лоты, попробуй позже.")
    if not lots:
        return await status.edit_text("Лотов на маркете не нашёл.")
    await status.edit_text(f"🎲 Случайные NFT с маркета ({len(lots)}):")
    for i, lot in enumerate(lots):
        await enrich(lot)
        more = [Btn(text="🎲 Ещё", callback_data="rnd")] if i == len(lots) - 1 else None
        await target.answer(lot_text(lot), reply_markup=lot_kb(lot, more))


@dp.callback_query(F.data == "rnd")
async def cb_random(c: CallbackQuery):
    if not has_access(c.from_user.id):
        return await c.answer("Нет доступа", show_alert=True)
    if ONLY_PARSER:
        return await c.answer("Отключено: трекер работает только по парсеру.", show_alert=True)
    await c.answer()
    await send_random(c.message, c.from_user.id)


@dp.message(Command("random"))
async def cmd_random(m: Message):
    if not has_access(m.from_user.id) or ONLY_PARSER:
        return
    parts = (m.text or "").split()
    n = 5
    if len(parts) > 1 and parts[1].isdigit():
        n = max(1, min(int(parts[1]), 10))
    await send_random(m, m.from_user.id, n)


@dp.message(Command("diag"))
async def cmd_diag(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    import telethon
    status = await m.answer("⏳ Диагностика, это займёт около минуты…")
    try:
        async with scan_lock:
            await _scan()
    except Exception as e:
        logging.exception("diag failed")
        return await status.edit_text(
            f"❌ Сканер упал: <code>{html.escape(type(e).__name__)}: {html.escape(str(e))[:500]}</code>\n"
            f"Telethon {telethon.__version__} — попробуй <code>pip install -U telethon</code>"
        )
    st = stats
    errs = "\n".join(html.escape(x) for x in st["errors"]) or "нет"
    bds = ", ".join(sorted(st["backdrops"]))[:900] or "не получены"
    await status.edit_text(
        f"🧪 <b>Диагностика</b> (Telethon {telethon.__version__})\n"
        f"Подарков всего: {st['gifts_total']}, с перепродажей: {st['gifts_resale']}\n"
        f"Лотов просмотрено: {st['listings']}\n"
        f"— без цены в ⭐: {st['no_price']}\n"
        f"— вне диапазонов: {st['out_range']}\n"
        f"— другой NFT (не Snoop): {st['wrong_gift']}\n"
        f"— не чёрный фон: {st['wrong_bd']}\n"
        f"Подарков сканировано: {st['gifts_scanned']}\n"
        f"— подарков без чёрных фонов: {st['no_black_gifts']}\n"
        f"<b>Подошло: {st['matched']}</b>\n\n"
        f"Пример resell_amount: <code>{html.escape(st['sample'])}</code>\n"
        f"Названия фонов: {html.escape(bds)}\n"
        f"Названия подарков: {html.escape(', '.join(st['titles']))[:700]}\n"
        f"Ошибки:\n{errs}"
    )


# ---------------- парсер маркетов -> таблица sellers -> трекер ----------------
# Схема: парсер страниц -> sellers(SQLite) -> резолвер username -> бот (админ-чат)
SELLERS_DB = os.path.join(BASE_DIR, "sellers.sqlite3")
ADDR_RE = re.compile(r"^(?:EQ|UQ)[A-Za-z0-9_-]{46}$")
USER_RE = re.compile(r"^@?([A-Za-z][A-Za-z0-9_]{4,31})$")


def _conn():
    return sqlite3.connect(SELLERS_DB)


def init_sellers_db():
    with _conn() as c:
        c.execute(
            """CREATE TABLE IF NOT EXISTS sellers(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_url TEXT, username TEXT DEFAULT '', address TEXT DEFAULT '',
                nft TEXT DEFAULT '', price TEXT DEFAULT '', seen_at INTEGER,
                notified INTEGER DEFAULT 0,
                UNIQUE(address, username, nft))"""
        )


def add_seller(source, username, address, nft, price, notified=0) -> bool:
    username, address = (username or "").lstrip("@"), address or ""
    if not username and not address:
        return False
    with _conn() as c:
        cur = c.execute(
            "INSERT OR IGNORE INTO sellers(source_url,username,address,nft,price,seen_at,notified)"
            " VALUES(?,?,?,?,?,?,?)",
            (source, username, address, nft or "", str(price or ""), int(time.time()), notified),
        )
        return cur.rowcount > 0


def new_seller_rows(limit=30):
    with _conn() as c:
        return c.execute(
            "SELECT id,source_url,username,address,nft,price FROM sellers"
            " WHERE notified=0 ORDER BY id LIMIT ?", (limit,)
        ).fetchall()


def mark_seller(row_id, username=None):
    with _conn() as c:
        if username:
            try:
                c.execute("UPDATE sellers SET username=?, notified=1 WHERE id=?", (username, row_id))
                return
            except sqlite3.IntegrityError:
                pass
        c.execute("UPDATE sellers SET notified=1 WHERE id=?", (row_id,))


def last_sellers(n=10):
    with _conn() as c:
        return c.execute(
            "SELECT username,address,nft,price,source_url FROM sellers ORDER BY id DESC LIMIT ?", (n,)
        ).fetchall()


def seller_count() -> int:
    with _conn() as c:
        return c.execute("SELECT COUNT(*) FROM sellers").fetchone()[0]


async def pipeline_loop():
    """Читает новые строки sellers, дописывает username по кошельку и шлёт в админ-чат."""
    while True:
        try:
            for rid, src, user, addr, nft, price in await asyncio.to_thread(new_seller_rows):
                via = ""
                if not user and addr:
                    names = await wallet_usernames(addr)
                    if names:
                        user, via = names[0], " <i>(по кошельку, вероятно)</i>"
                text = "🕵️ <b>Продавец</b>\n"
                text += f"@{user}{via}\n" if user else "юзернейм не найден\n"
                if addr:
                    text += f"Кошелёк: <code>{html.escape(addr)}</code>\n"
                if nft:
                    text += f"NFT: {html.escape(nft)}\n"
                if price:
                    text += f"Цена: {html.escape(price)}\n"
                text += f"Источник: {html.escape(src)}"
                rows = []
                if user:
                    rows.append([Btn(text="✉️ Написать", url=f"https://t.me/{user}")])
                if addr:
                    rows.append([Btn(text="👛 Кошелёк", url=f"https://tonviewer.com/{addr}")])
                markup = Kb(inline_keyboard=rows) if rows else None
                try:
                    await bot.send_message(ADMIN_ID, text, reply_markup=markup)
                except Exception as e:
                    logging.warning("pipeline send failed: %s", e)
                if ONLY_PARSER and not src.startswith("telegram"):
                    eq = price_to_eq(price)
                    user_text = text.rsplit("\nИсточник", 1)[0]
                    for uid_s, u in list(db["users"].items()):
                        uid = int(uid_s)
                        rngs = u.get("ranges", [])
                        if uid == ADMIN_ID or not rngs or not has_access(uid):
                            continue
                        if eq is not None and range_of(eq) not in rngs:
                            continue
                        try:
                            await bot.send_message(uid, user_text, reply_markup=markup)
                        except Exception as e:
                            logging.warning("user send failed %s: %s", uid, e)
                        await asyncio.sleep(0.05)
                await asyncio.to_thread(mark_seller, rid, user or None)
        except Exception:
            logging.exception("pipeline error")
        await asyncio.sleep(SELLERS_INTERVAL)


# ---- админ: просмотр и управление ----
@dp.callback_query(F.data == "adm:sell")
async def cb_adm_sell(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    rows = await asyncio.to_thread(last_sellers)
    lines = []
    for user, addr, nft, price, src in rows:
        who = f"@{user}" if user else (addr[:10] + "…" if addr else "—")
        lines.append(f"{html.escape(who)} · {html.escape(nft or '—')} · {html.escape(price or '—')}")
    text = (
        f"🕵️ <b>Парсер продавцов</b>\nВ таблице: {await asyncio.to_thread(seller_count)}\n"
        f"Источник: {', '.join('@' + x for x in all_sources()) or 'нет'}\n\n"
        + ("\n".join(lines) if lines else "Пока пусто.")
        + "\n\n/pull — перечитать всю историю чата\n/pull 100 — последние 100 сообщений"
    )
    kb = Kb(inline_keyboard=[
        [Btn(text="🔄 Перечитать всю историю", callback_data="adm:reread")],
        [Btn(text="⬅️ Назад", callback_data="adm")],
    ])
    await show(c, text, kb)
    await c.answer()


# ---------------- чтение сообщений других ботов/чатов (через твой аккаунт) ----------------
PRICE_RE = re.compile(
    r"(\d{1,3}(?:[ \u00a0,]\d{3})+(?:\.\d+)?|\d+(?:[.,]\d+)?)[ \t]*(TON|⭐|stars|звезд)", re.I
)
IGNORE_LINKS = {"nft", "c", "share", "addlist", "joinchat", "boost", "giftcode", "addstickers"}


def all_sources() -> list:
    return [x.lstrip("@").lower() for x in dict.fromkeys(SOURCE_BOTS + db.get("sources", []))]


def _extract_rows(text: str, urls: list, source: str) -> list[dict]:
    """Все продавцы из одного куска текста: по строке на каждого найденного человека."""
    blob = text + "\n" + "\n".join(urls)
    users = []
    for m in re.finditer(r"@([A-Za-z][A-Za-z0-9_]{4,31})", text):
        users.append(m.group(1))
    for m in re.finditer(r"(?:t\.me/|domain=)([A-Za-z][A-Za-z0-9_]{4,31})", blob):
        if m.group(1).lower() not in IGNORE_LINKS:
            users.append(m.group(1))
    users = list(dict.fromkeys(
        u for u in users if u.lower() != source and not u.lower().endswith("bot")
    ))
    addrs = list(dict.fromkeys(re.findall(r"\b(?:EQ|UQ)[A-Za-z0-9_-]{46}\b", blob)))

    nft = ""
    m = re.search(r"([^\n#]{2,40}?)\s*#(\d{1,7})", text)
    if m:
        nft = f"{m.group(1).strip(' 🎁🖤*_')} #{m.group(2)}"
    else:
        m = re.search(r"t\.me/nft/([A-Za-z0-9_-]+)", blob)
        if m:
            nft = m.group(1)
    price = ""
    m = PRICE_RE.search(text)
    if m:
        price = f"{m.group(1).strip()} {m.group(2)}"

    rows = []
    if users:
        for i, u in enumerate(users):
            if i < len(addrs):
                addr = addrs[i]
            else:
                addr = addrs[0] if len(addrs) == 1 else ""
            rows.append({"username": u, "address": addr, "nft": nft, "price": price})
    else:
        for a in addrs:
            rows.append({"username": "", "address": a, "nft": nft, "price": price})
    return rows


LIST_RE = re.compile(
    r"^\s*\d+\.\s*(?:\[\w+\]\s*)?@([A-Za-z][A-Za-z0-9_]{4,31})\s*[-–—]\s*(.+?)\s*#(\d{1,8})\s*(\S*)\s*$",
    re.M,
)


def parse_list_lines(text: str) -> list[dict]:
    """Формат парсера: «120. [T] @username - Snoop Dogg #217621 🟩» — по строке на лот."""
    rows = []
    for m in LIST_RE.finditer(text or ""):
        sq = m.group(4)
        rows.append({
            "username": m.group(1), "address": "",
            "nft": f"{m.group(2).strip()} #{m.group(3)}" + (f" {sq}" if sq else ""),
            "price": "",
        })
    return rows


def parse_message(msg, source: str) -> list[dict]:
    listed = parse_list_lines(msg.raw_text or "")
    if listed:
        return listed
    return _parse_message_generic(msg, source)


def _parse_message_generic(msg, source: str) -> list[dict]:
    """Достаёт ВСЕХ продавцов из сообщения (текст, ссылки, кнопки). Список лотов делит по пустым строкам."""
    text = msg.raw_text or ""
    urls = []
    try:
        for row in (msg.buttons or []):
            for b in row:
                if getattr(b, "url", None):
                    urls.append(b.url)
        for ent, _inner in (msg.get_entities_text() or []):
            if isinstance(ent, tl.MessageEntityTextUrl):
                urls.append(ent.url)
    except Exception:
        pass
    blocks = [b for b in re.split(r"\n\s*\n|\n[-—_=]{3,}\n", text) if b.strip()]
    if len(blocks) <= 1:
        return _extract_rows(text, urls, source)
    rows = []
    for b in blocks:
        rows += _extract_rows(b, [u for u in urls if u in b], source)
    leftover = [u for u in urls if not any(u in b for b in blocks)]
    if leftover:
        rows += _extract_rows("", leftover, source)
    return rows or _extract_rows(text, urls, source)


async def backfill_source(name: str, full: bool = False):
    """Читает ВСЮ историю чата с источником (при full или в первый раз), иначе только новое.
    История записывается без уведомлений. Возвращает (сообщений, новых продавцов, пример текста)."""
    name = name.lstrip("@")
    key = name.lower()
    st = db.setdefault("source_state", {}).setdefault(key, {"last": 0, "full": False})
    min_id = 0 if (full or not st["full"]) else st["last"]
    ent = await tg.get_entity(name)
    scanned = found = 0
    max_id = st["last"]
    sample = ""
    async for msg in tg.iter_messages(ent, min_id=min_id, reverse=True, limit=None):
        scanned += 1
        max_id = max(max_id, msg.id)
        if msg.raw_text:
            sample = msg.raw_text[:300]
        for row in parse_message(msg, key):
            if await asyncio.to_thread(
                add_seller, f"bot:@{key}", row["username"], row["address"],
                row["nft"], row["price"], 1,
            ):
                found += 1
        if scanned % 100 == 0:
            await asyncio.sleep(0.5)
    st["last"], st["full"] = max_id, True
    save_db()
    return scanned, found, sample


async def initial_backfill():
    for name in all_sources():
        try:
            scanned, found, _ = await backfill_source(name)
            await bot.send_message(
                ADMIN_ID, f"📥 @{name}: прочитано сообщений {scanned}, найдено продавцов {found}."
            )
        except Exception as e:
            logging.exception("backfill failed for %s", name)
            try:
                await bot.send_message(
                    ADMIN_ID,
                    f"⚠️ Не смог прочитать историю @{html.escape(name)}: "
                    f"<code>{html.escape(type(e).__name__)}: {html.escape(str(e))[:300]}</code>\n"
                    "Открой этого бота со своего аккаунта и нажми Start.",
                )
            except Exception:
                pass


@dp.callback_query(F.data == "adm:reread")
async def cb_adm_reread(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await c.answer("Читаю историю…")
    msg = await c.message.answer("⏳ Перечитываю всю историю чата…")
    lines = []
    for name in all_sources():
        try:
            scanned, found, _ = await backfill_source(name, full=True)
            lines.append(f"@{name}: сообщений {scanned}, новых продавцов {found}")
        except Exception as e:
            lines.append(f"@{name}: ошибка {type(e).__name__}: {str(e)[:200]}")
    await msg.edit_text("✅ Готово.\n" + "\n".join(html.escape(x) for x in lines))


@tg.on(events.NewMessage(incoming=True))
@tg.on(events.MessageEdited(incoming=True))
async def on_source_message(event):
    try:
        sender = await event.get_sender()
        uname = (getattr(sender, "username", None) or "").lower()
        if not uname or uname not in all_sources():
            return
        st = db.setdefault("source_state", {}).setdefault(uname, {"last": 0, "full": False})
        st["last"] = max(st["last"], event.message.id)
        save_db()
        for row in parse_message(event.message, uname):
            await asyncio.to_thread(
                add_seller, f"bot:@{uname}", row["username"], row["address"],
                row["nft"], row["price"],
            )
    except Exception:
        logging.exception("source message handler failed")


@dp.message(Command("addsource"))
async def cmd_addsource(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()
    if len(parts) < 2:
        return await m.answer("Использование: /addsource @имя_бота")
    name = parts[1].lstrip("@")
    src = db.setdefault("sources", [])
    if name.lower() not in [x.lower() for x in src]:
        src.append(name)
        save_db()
    await m.answer(
        f"✅ Источник @{name} добавлен. Открой этого бота со своего аккаунта и нажми Start, "
        "затем /pull для проверки."
    )


@dp.message(Command("sources"))
async def cmd_sources(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    custom = db.get("sources", [])
    lines = [f"• @{x} (в коде)" for x in SOURCE_BOTS]
    lines += [f"{i + 1}. @{x}" for i, x in enumerate(custom)]
    await m.answer("\n".join(lines) or "Источников нет.")


@dp.message(Command("delsource"))
async def cmd_delsource(m: Message):
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()
    try:
        db.get("sources", []).pop(int(parts[1]) - 1)
        save_db()
        await m.answer("🗑 Удалено.")
    except (IndexError, ValueError):
        await m.answer("Использование: /delsource НОМЕР (см. /sources)")


@dp.message(Command("pull"))
async def cmd_pull(m: Message):
    """/pull — перечитать всю историю источников; /pull 100 — только последние 100 сообщений."""
    if m.from_user.id != ADMIN_ID:
        return
    parts = (m.text or "").split()[1:]
    limit = next((int(x) for x in parts if x.isdigit()), None)
    names = [x.lstrip("@") for x in parts if not x.isdigit() and x.lower() != "all"] or all_sources()
    if not names:
        return await m.answer("Источников нет. Добавь: /addsource @имя")
    status = await m.answer("⏳ Читаю чат… Большая история может занять несколько минут.")
    lines, sample = [], ""
    for name in names:
        try:
            if limit is None:
                scanned, found, smp = await backfill_source(name, full=True)
            else:
                scanned = found = 0
                smp = ""
                ent = await tg.get_entity(name)
                async for msg in tg.iter_messages(ent, limit=min(limit, 1000)):
                    scanned += 1
                    if not smp and msg.raw_text:
                        smp = msg.raw_text[:300]
                    for row in parse_message(msg, name.lower()):
                        if await asyncio.to_thread(
                            add_seller, f"bot:@{name.lower()}", row["username"],
                            row["address"], row["nft"], row["price"], 1,
                        ):
                            found += 1
            sample = sample or smp
            lines.append(f"@{name}: сообщений {scanned}, новых продавцов {found}")
        except Exception as e:
            logging.exception("pull failed")
            lines.append(f"@{name}: ❌ {type(e).__name__}: {str(e)[:200]}")
    text = "✅ Готово.\n" + "\n".join(html.escape(x) for x in lines)
    if sample:
        text += f"\n\nПример сообщения:\n<code>{html.escape(sample)}</code>"
    await status.edit_text(text)


# ---------------- поиск только по данным парсера ----------------
def price_to_eq(price: str):
    """Цена из строки парсера -> звёзды (TON по STARS_PER_TON). None, если не разобрать."""
    m = PRICE_RE.search(price or "")
    if not m:
        return None
    try:
        num = m.group(1).replace("\u00a0", "").replace(" ", "")
        if re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?", num):
            num = num.replace(",", "")
        val = float(num.replace(",", "."))
    except ValueError:
        return None
    return int(val * STARS_PER_TON) if m.group(2).upper() == "TON" else int(val)


def search_rows(limit=200):
    srcs = [f"bot:@{x}" for x in all_sources()]
    if not srcs:
        return []
    marks = ",".join("?" * len(srcs))
    with _conn() as c:
        return c.execute(
            "SELECT username,address,nft,price,source_url FROM sellers"
            f" WHERE LOWER(source_url) IN ({marks}) ORDER BY id DESC LIMIT ?",
            (*srcs, limit),
        ).fetchall()


async def search_parser(target: Message, uid: int):
    status = await target.answer("⏳ Смотрю данные парсера…")
    rows = await asyncio.to_thread(search_rows)
    keys = get_user(uid)["ranges"]
    shown = []
    for user, addr, nft, price, src in rows:
        eq = price_to_eq(price)
        if keys and eq is not None and range_of(eq) not in keys:
            continue
        shown.append((user, addr, nft, price, src))
    if not shown:
        txt = "Парсер пока ничего не нашёл."
        if uid == ADMIN_ID:
            txt += "\nПроверь источник: /sources, затем /pull."
        return await status.edit_text(txt)
    shown = shown[:15]
    await status.edit_text(f"🔎 Найдено парсером: <b>{len(shown)}</b> (последние)")
    for user, addr, nft, price, src in shown:
        if not user and addr:
            names = await wallet_usernames(addr)
            user = names[0] if names else ""
        text = "🕵️ <b>Лот</b>\n"
        if nft:
            text += f"NFT: {html.escape(nft)}\n"
        if price:
            text += f"Цена: {html.escape(price)}\n"
        text += f"Продавец: @{user}\n" if user else "Продавец: юзернейм не найден\n"
        if addr:
            text += f"Кошелёк: <code>{html.escape(addr)}</code>"
        btns = []
        if user:
            btns.append([Btn(text="✉️ Написать продавцу", url=f"https://t.me/{user}")])
        if addr:
            btns.append([Btn(text="👛 Кошелёк", url=f"https://tonviewer.com/{addr}")])
        await target.answer(text, reply_markup=Kb(inline_keyboard=btns) if btns else None)
        await asyncio.sleep(0.1)


# ---------------- просмотр страниц парсера и конфиги ----------------
PCFG_DEFAULTS = {
    "chat": "", "auto": False, "interval": 10, "max_pages": 60,
    "start_cmd": "/start", "menu_path": [],
    "db_switch": True,   # после каждого прохода по лотам переключать базу в парсере
    "db_path": [],       # путь кнопок до смены базы (пусто = автопоиск кнопки «база»)
    "db_idx": 0,         # счётчик ротации баз (если последняя кнопка пути — «#»)
}
DB_BTN_RE = re.compile(r"баз|data\s*base|\bdb\b|датаб", re.I)
SKIP_BTN_RE = re.compile(r"назад|back|меню|menu|главн|home|⬅|🏠|отмен|cancel", re.I)
_fresh = {"need": False}   # после смены базы старую страницу результатов не берём
NAV_RE = re.compile(r"^\s*(\d+)\s*/\s*(\d+)\s*$")
PAGE_RE = re.compile(r"Страница\s+(\d+)\s+из\s+(\d+)", re.I)


def pcfg() -> dict:
    c = dict(PCFG_DEFAULTS)
    c.update(db.get("pcfg", {}))
    if not c["chat"]:
        c["chat"] = (all_sources() or [""])[0]
    return c


def count_source(src: str) -> int:
    with _conn() as c:
        return c.execute(
            "SELECT COUNT(*) FROM sellers WHERE LOWER(source_url)=?", (src.lower(),)
        ).fetchone()[0]


def nav_pos(msg):
    """(ряд, индекс счётчика «N/M») в клавиатуре сообщения."""
    for i, row in enumerate(msg.buttons or []):
        for j, b in enumerate(row):
            if NAV_RE.match(b.text or ""):
                return i, j
    return None


def page_numbers(msg):
    m = PAGE_RE.search(msg.raw_text or "")
    if m:
        return int(m.group(1)), int(m.group(2))
    pos = nav_pos(msg)
    if pos:
        n = NAV_RE.match(msg.buttons[pos[0]][pos[1]].text)
        return int(n.group(1)), int(n.group(2))
    return None, None


def find_button(msg, label: str):
    label = label.lower()
    for i, row in enumerate(msg.buttons or []):
        for j, b in enumerate(row):
            if label in (b.text or "").lower():
                return i, j
    return None


async def click_and_wait(ent, msg, i, j):
    """Нажимает кнопку и ждёт, пока бот изменит сообщение или пришлёт новое."""
    old_text, old_id = msg.raw_text or "", msg.id
    try:
        await asyncio.wait_for(msg.click(i, j), timeout=8)
    except Exception:
        pass
    for _ in range(8):
        await asyncio.sleep(0.7)
        recent = await tg.get_messages(ent, limit=3)
        newer = next((m for m in recent if m.id > old_id and m.buttons), None)
        if newer:
            return newer
        upd = await tg.get_messages(ent, ids=old_id)
        if upd and (upd.raw_text or "") != old_text:
            return upd
    return None


async def latest_with_buttons(ent):
    async for m in tg.iter_messages(ent, limit=8):
        if m.buttons:
            return m
    return None


async def find_results_msg(ent):
    async for m in tg.iter_messages(ent, limit=20):
        if m.raw_text and PAGE_RE.search(m.raw_text) and m.buttons:
            return m
    return None


async def open_results(ent, cfg):
    fresh = _fresh["need"] and bool(cfg["menu_path"])
    msg = None if fresh else await find_results_msg(ent)
    if msg or not cfg["menu_path"]:
        return msg
    await tg.send_message(ent, cfg["start_cmd"])
    await asyncio.sleep(2)
    cur = await latest_with_buttons(ent)
    for label in cfg["menu_path"]:
        pos = find_button(cur, label) if cur else None
        if not pos:
            return None
        cur = await click_and_wait(ent, cur, *pos) or await latest_with_buttons(ent)
    _fresh["need"] = False
    return await find_results_msg(ent)


async def save_page(msg, key: str, notified: int = 1) -> tuple[int, int]:
    rows = parse_message(msg, key)
    new = 0
    for r in rows:
        if await asyncio.to_thread(
            add_seller, f"bot:@{key}", r["username"], r["address"], r["nft"], r["price"], notified
        ):
            new += 1
    return len(rows), new


async def switch_database(ent, cfg) -> str:
    """Заходит в чат парсера, переключает базу данных. Возвращает пустую строку при успехе,
    иначе — текст проблемы."""
    await tg.send_message(ent, cfg["start_cmd"])
    await asyncio.sleep(2)
    cur = await latest_with_buttons(ent)
    if not cur:
        return "парсер не ответил на старт-команду"
    path = list(cfg["db_path"])
    rotate = bool(path) and path[-1] == "#"
    if rotate:
        path = path[:-1]
    if not path and not rotate:
        # автопоиск: кнопка со словом «база» в стартовом меню
        pos = next(((i, j) for i, row in enumerate(cur.buttons or [])
                    for j, b in enumerate(row) if DB_BTN_RE.search(b.text or "")), None)
        if not pos:
            return "не нашёл кнопку смены базы — задай «🗄 Путь смены базы» в конфиге"
        cur = await click_and_wait(ent, cur, *pos) or await latest_with_buttons(ent)
        return "" if cur else "кнопка смены базы не ответила"
    for label in path:
        pos = find_button(cur, label) if cur else None
        if not pos:
            return f"нет кнопки «{label}» в пути смены базы"
        cur = await click_and_wait(ent, cur, *pos) or await latest_with_buttons(ent)
    if rotate:
        cands = [(i, j) for i, row in enumerate(cur.buttons or []) for j, b in enumerate(row)
                 if (b.text or "").strip() and not NAV_RE.match(b.text) and not SKIP_BTN_RE.search(b.text)]
        if not cands:
            return "в списке баз нет кнопок для выбора"
        idx = int(cfg.get("db_idx", 0)) % len(cands)
        db.setdefault("pcfg", {})["db_idx"] = idx + 1
        save_db()
        cur = await click_and_wait(ent, cur, *cands[idx]) or cur
    return ""


async def crawl_results() -> dict:
    """Листает все страницы результатов парсера (в начало, потом вперёд) и пишет продавцов в таблицу."""
    cfg = pcfg()
    if not cfg["chat"]:
        return {"error": "Чат парсера не задан (⚙️ Конфиг парсера)."}
    ent = await tg.get_entity(cfg["chat"])
    msg = await open_results(ent, cfg)
    if not msg:
        return {"error": "Не нашёл страницу «Результаты». Открой её в чате парсера вручную "
                         "или задай путь кнопок в ⚙️ Конфиге."}
    key = cfg["chat"].lower()
    notified = 1 if await asyncio.to_thread(count_source, f"bot:@{key}") == 0 else 0
    taken, stats, clicks = set(), {"pages": 0, "rows": 0, "new": 0}, 0
    limit = cfg["max_pages"] * 3

    async def take(m):
        cur, _ = page_numbers(m)
        if cur in taken:
            return
        taken.add(cur)
        rows, new = await save_page(m, key, notified)
        stats["pages"] += 1
        stats["rows"] += rows
        stats["new"] += new

    for step in (-1, +1):  # сначала назад к первой странице, затем вперёд до конца
        while clicks < limit:
            cur, total = page_numbers(msg)
            await take(msg)
            if cur is None or (step < 0 and cur <= 1) or (step > 0 and cur >= total):
                break
            pos = nav_pos(msg)
            row = msg.buttons[pos[0]] if pos else []
            j = pos[1] + step if pos else -1
            if not pos or j < 0 or j >= len(row):
                break
            nxt = await click_and_wait(ent, msg, pos[0], j)
            clicks += 1
            if not nxt:
                break
            msg = nxt
            await asyncio.sleep(0.6)
    if cfg.get("db_switch", True):
        try:
            warn = await switch_database(ent, cfg)
        except Exception as e:
            logging.exception("switch db")
            warn = f"{type(e).__name__}: {e}"
        stats["db_warn"] = warn
        if not warn:
            _fresh["need"] = True
    return stats


crawl_lock = asyncio.Lock()
_crawl_err = {"last": ""}


async def crawl_loop():
    while True:
        cfg = pcfg()
        if cfg["auto"] and cfg["chat"]:
            try:
                async with crawl_lock:
                    r = await crawl_results()
                err = r.get("error", "") or (
                    f"база не переключена: {r['db_warn']}" if r.get("db_warn") else "")
                if err and err != _crawl_err["last"]:
                    await bot.send_message(ADMIN_ID, f"⚠️ Автосбор парсера: {html.escape(err)}")
                _crawl_err["last"] = err
            except Exception as e:
                logging.exception("crawl loop")
                if str(e) != _crawl_err["last"]:
                    _crawl_err["last"] = str(e)
                    try:
                        await bot.send_message(
                            ADMIN_ID, f"⚠️ Автосбор парсера: <code>{html.escape(str(e))[:300]}</code>")
                    except Exception:
                        pass
        await asyncio.sleep(max(60, int(cfg["interval"]) * 60))


# ---- зеркало чата парсера в нашем боте ----
async def safe_edit(c: CallbackQuery, text: str, kb: Kb):
    try:
        await c.message.edit_text(text, reply_markup=kb)
    except Exception as e:
        if "not modified" in str(e).lower():
            return
        await c.message.answer(text, reply_markup=kb)


def mirror_kb(msg) -> Kb:
    rows, n = [], 0
    for i, row in enumerate(msg.buttons or []):
        r = []
        for j, b in enumerate(row):
            if n >= 90:
                break
            label = (b.text or "·")[:28]
            if getattr(b, "url", None):
                r.append(Btn(text=label, url=b.url))
            else:
                r.append(Btn(text=label, callback_data=f"pm:{msg.id}:{i}:{j}"))
            n += 1
        if r:
            rows.append(r)
    rows.append([
        Btn(text="🔄 Обновить", callback_data="pm:open"),
        Btn(text="📥 Собрать все страницы", callback_data="pm:crawl"),
    ])
    rows.append([Btn(text="⬅️ Назад", callback_data="adm")])
    return Kb(inline_keyboard=rows)


async def show_mirror(c: CallbackQuery, msg, saved: str = ""):
    text = html.escape((msg.raw_text or "(пусто)")[:3500])
    cfg = pcfg()
    await safe_edit(c, f"🖥 <b>{html.escape(cfg['chat'])}</b>\n\n{text}{saved}", mirror_kb(msg))


@dp.callback_query(F.data == "pm:open")
async def cb_pm_open(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await c.answer()
    cfg = pcfg()
    if not cfg["chat"]:
        return await safe_edit(c, "Чат парсера не задан.", Kb(inline_keyboard=[
            [Btn(text="⚙️ Конфиг парсера", callback_data="pc")]]))
    try:
        ent = await tg.get_entity(cfg["chat"])
        msg = await latest_with_buttons(ent)
        if not msg:
            await tg.send_message(ent, cfg["start_cmd"])
            await asyncio.sleep(2)
            msg = await latest_with_buttons(ent)
        if not msg:
            return await safe_edit(c, "Парсер не ответил. Открой чат с ним и нажми Start.",
                                   Kb(inline_keyboard=[[Btn(text="⬅️ Назад", callback_data="adm")]]))
        await show_mirror(c, msg)
    except Exception as e:
        logging.exception("mirror open")
        await safe_edit(c, f"❌ <code>{html.escape(type(e).__name__)}: {html.escape(str(e))[:300]}</code>",
                        Kb(inline_keyboard=[[Btn(text="⬅️ Назад", callback_data="adm")]]))


@dp.callback_query(F.data.regexp(r"^pm:\d+:\d+:\d+$"))
async def cb_pm_click(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    _, mid, i, j = c.data.split(":")
    cfg = pcfg()
    try:
        ent = await tg.get_entity(cfg["chat"])
        msg = await tg.get_messages(ent, ids=int(mid))
        if not msg:
            return await c.answer("Сообщение устарело — нажми 🔄", show_alert=True)
        await c.answer()
        cur = await click_and_wait(ent, msg, int(i), int(j)) or await tg.get_messages(ent, ids=int(mid)) or msg
        rows, new = await save_page(cur, cfg["chat"].lower())
        saved = f"\n\n💾 Записано с этой страницы: {rows} (новых {new})" if rows else ""
        await show_mirror(c, cur, saved)
    except Exception as e:
        logging.exception("mirror click")
        await c.message.answer(f"❌ <code>{html.escape(type(e).__name__)}: {html.escape(str(e))[:300]}</code>")


@dp.callback_query(F.data == "pm:crawl")
async def cb_pm_crawl(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    if crawl_lock.locked():
        return await c.answer("Сбор уже идёт…", show_alert=True)
    await c.answer("Собираю…")
    status = await c.message.answer("⏳ Листаю страницы парсера, это займёт несколько минут…")
    try:
        async with crawl_lock:
            r = await crawl_results()
    except Exception as e:
        logging.exception("crawl")
        return await status.edit_text(f"❌ <code>{html.escape(str(e))[:300]}</code>")
    if r.get("error"):
        return await status.edit_text(f"⚠️ {html.escape(r['error'])}")
    await status.edit_text(
        f"✅ Страниц: {r['pages']}, лотов: {r['rows']}, новых продавцов: {r['new']}\n"
        + ("🗄 База парсера переключена." if not r.get("db_warn") and pcfg().get("db_switch", True)
           else (f"⚠️ База не переключена: {html.escape(r['db_warn'])}" if r.get("db_warn") else ""))
    )


# ---- конфиг парсера ----
class CfgSt(StatesGroup):
    value = State()


CFG_HINTS = {
    "interval": "Интервал автосбора в минутах (число, минимум 1).",
    "max_pages": "Максимум страниц за один сбор (число).",
    "chat": "Юзернейм чата/бота парсера, например @GiftParserAgent",
    "start_cmd": "Команда, которой открывается парсер, например /start",
    "menu_path": "Кнопки, которые нужно нажать от меню до результатов, через « > ». "
                 "Например: Результаты > Все. Отправь «-», чтобы очистить.",
    "db_path": "Кнопки до смены базы в парсере, через « > ». Например: Настройки > Сменить базу. "
               "Если там список баз — добавь в конце « > #», бот будет брать следующую по кругу. "
               "«-» — автопоиск кнопки со словом «база».",
}


def pcfg_text() -> str:
    c = pcfg()
    return (
        "⚙️ <b>Конфиг парсера</b>\n"
        f"Чат: @{html.escape(c['chat'] or '—')}\n"
        f"Автосбор: {'вкл' if c['auto'] else 'выкл'}\n"
        f"Интервал: {c['interval']} мин\n"
        f"Макс. страниц: {c['max_pages']}\n"
        f"Команда старта: {html.escape(c['start_cmd'])}\n"
        f"Путь кнопок: {html.escape(' > '.join(c['menu_path']) or '—')}\n"
        f"Смена базы после прохода: {'вкл' if c['db_switch'] else 'выкл'}\n"
        f"Путь смены базы: {html.escape(' > '.join(c['db_path']) or 'авто')}"
    )


def pcfg_kb() -> Kb:
    c = pcfg()
    return Kb(inline_keyboard=[
        [Btn(text=f"🔁 Автосбор: {'вкл' if c['auto'] else 'выкл'}", callback_data="pc:auto")],
        [Btn(text="⏱ Интервал", callback_data="pc:set:interval"),
         Btn(text="📄 Макс. страниц", callback_data="pc:set:max_pages")],
        [Btn(text="💬 Чат", callback_data="pc:set:chat"),
         Btn(text="▶️ Старт-команда", callback_data="pc:set:start_cmd")],
        [Btn(text="🧭 Путь кнопок", callback_data="pc:set:menu_path")],
        [Btn(text=f"🗄 Смена базы: {'вкл' if c['db_switch'] else 'выкл'}", callback_data="pc:dbsw"),
         Btn(text="🗄 Путь смены базы", callback_data="pc:set:db_path")],
        [Btn(text="⬅️ Назад", callback_data="adm")],
    ])


@dp.callback_query(F.data == "pc")
async def cb_pc(c: CallbackQuery, state: FSMContext):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await state.clear()
    await safe_edit(c, pcfg_text(), pcfg_kb())
    await c.answer()


@dp.callback_query(F.data == "pc:auto")
async def cb_pc_auto(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    cfg = db.setdefault("pcfg", {})
    cfg["auto"] = not pcfg()["auto"]
    save_db()
    await safe_edit(c, pcfg_text(), pcfg_kb())
    await c.answer()


@dp.callback_query(F.data == "pc:dbsw")
async def cb_pc_dbsw(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    cfg = db.setdefault("pcfg", {})
    cfg["db_switch"] = not pcfg()["db_switch"]
    save_db()
    await safe_edit(c, pcfg_text(), pcfg_kb())
    await c.answer()


@dp.callback_query(F.data.startswith("pc:set:"))
async def cb_pc_set(c: CallbackQuery, state: FSMContext):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    key = c.data.split(":")[2]
    await state.set_state(CfgSt.value)
    await state.update_data(key=key)
    await c.message.answer(CFG_HINTS[key])
    await c.answer()


@dp.message(CfgSt.value)
async def st_pc_value(m: Message, state: FSMContext):
    if m.from_user.id != ADMIN_ID:
        return
    key = (await state.get_data()).get("key")
    raw = (m.text or "").strip()
    cfg = db.setdefault("pcfg", {})
    try:
        if key in ("interval", "max_pages"):
            v = int(raw)
            assert v >= 1
            cfg[key] = v
        elif key == "chat":
            name = raw.lstrip("@")
            assert re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", name)
            cfg["chat"] = name
            src = db.setdefault("sources", [])
            if name.lower() not in all_sources():
                src.append(name)
        elif key == "start_cmd":
            assert raw
            cfg["start_cmd"] = raw
        elif key == "menu_path":
            cfg["menu_path"] = [] if raw == "-" else [x.strip() for x in raw.split(">") if x.strip()]
        elif key == "db_path":
            cfg["db_path"] = [] if raw == "-" else [x.strip() for x in raw.split(">") if x.strip()]
            cfg["db_idx"] = 0
    except (ValueError, AssertionError):
        return await m.answer("Неверное значение, попробуй ещё раз.\n" + CFG_HINTS[key])
    save_db()
    await state.clear()
    await m.answer(pcfg_text(), reply_markup=pcfg_kb())


# ---------------- запуск ----------------
async def start_health_server():
    """Мини-HTTP для Render Web Service. На Background Worker (нет PORT) ничего не делает."""
    port = os.getenv("PORT")
    if not port:
        return
    from aiohttp import web
    app = web.Application()
    app.router.add_get("/", lambda r: web.Response(text="ok"))
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(port)).start()


async def ensure_login() -> bool:
    await tg.connect()
    if await tg.is_user_authorized():
        print("✅ Вход в Telegram выполнен (сессия найдена).")
        return True
    if sys.stdin is not None and sys.stdin.isatty():
        print("🔐 Нужен вход в аккаунт для сканера")
        phone = input("Номер телефона в формате +79001234567: ").strip()
        await tg.send_code_request(phone)
        code = input("Код из Telegram: ").strip()
        try:
            await tg.sign_in(phone, code)
        except SessionPasswordNeededError:
            await tg.sign_in(password=getpass.getpass("Пароль двухфакторной защиты: "))
        print("✅ Вход выполнен.")
        return True
    print("⚠️ Сканер не авторизован. Отправь боту команду /login.")
    return False


async def main():
    print("▶ Запуск… Python", sys.version.split()[0])
    if not BOT_TOKEN or not API_ID or not API_HASH:
        raise SystemExit("Задай BOT_TOKEN, API_ID, API_HASH.")
    await start_health_server()
    load_db()
    init_sellers_db()
    authorized = await ensure_login()
    me = await bot.get_me()
    print(f"✅ Бот @{me.username} запущен.")
    tasks = [asyncio.create_task(neon_sync_loop())]
    if authorized:
        start_scanner()
    else:
        try:
            await bot.send_message(
                ADMIN_ID, "⚠️ Сканер не авторизован. Отправь /login, чтобы войти в аккаунт.")
        except Exception as e:
            print("Не удалось написать админу:", e)
    try:
        await dp.start_polling(bot)
    finally:
        for t in tasks + SCANNER_TASKS:
            t.cancel()
        try:
            await asyncio.to_thread(neon_push, list(_SYNC_FILES))
        except Exception as e:
            print("⚠️ Neon final sync:", e)


if __name__ == "__main__":
    asyncio.run(main())
