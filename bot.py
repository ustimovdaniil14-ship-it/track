"""
Gift Tracker Bot — поиск подарков на перепродаже (Telegram Gifts resale)
с чёрным фоном, админ-панель, промокоды, заявки.

Установка:
    pip install -U "aiogram>=3.7" telethon

Запуск:
    python bot.py
(на Render вход в аккаунт сканера делается командой /login в боте)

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
from urllib.parse import quote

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
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    LabeledPrice,
    LinkPreviewOptions,
    PreCheckoutQuery,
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
try:
    from telethon.tl.functions.payments import GetUniqueStarGiftRequest
except ImportError:
    GetUniqueStarGiftRequest = None

# ================== НАСТРОЙКИ ==================
BOT_TOKEN = os.getenv("BOT_TOKEN") or "9141794253:AAGWHu_al8zzzYdkpJOJNhUANeKNenQbI7s"
API_ID = int(os.getenv("API_ID") or 37507378)          # https://my.telegram.org
API_HASH = os.getenv("API_HASH") or "b8107b593202ee1dae7ab82a518a4a1c"

# Список админов по ID через запятую. Первый — главный.
ADMIN_IDS = [int(x) for x in re.split(r"[,\s]+", os.getenv("ADMIN_IDS") or "9159992390,8692269091,8780040185") if x]
ADMIN_ID = ADMIN_IDS[0]
OWNER_USERNAME = "Wolycaiq"

# ---- тарифы: ключ -> (название, дней (0 = навсегда), звёзды, GRAM) ----
TARIFFS = {
    "day": ("На день", 1, 20, "0.5"),
    "week": ("На неделю", 7, 150, "5"),
    "month": ("На месяц", 30, 400, "10"),
    "forever": ("Навсегда", 0, 950, "25"),
}
GRAM_WALLET = "UQAAbD75Xw3bblr-dbQUK7Z4xka1j6rfrD4_xrHb9x6hXY0a"

# Названия фонов (backdrop), считающиеся чёрными/монохромными (в нижнем регистре)
BACKDROPS = {"black", "onyx black"}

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
SOURCE_BOTS: list = ["MonzaGiftsParser_Bot"]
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

logging.basicConfig(level=logging.INFO)
bot = Bot(
    BOT_TOKEN,
    default=DefaultBotProperties(
        parse_mode=ParseMode.HTML, link_preview_is_disabled=True
    ),
)
dp = Dispatcher()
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
    if uid in ADMIN_IDS:
        return True
    u = db["users"].get(str(uid))
    if not u:
        return False
    e = u.get("expires")
    return e is not None and (e == 0 or e > time.time())


def grant(uid: int, days: int, plan: str | None = None):
    """days=0 — навсегда. plan — подпись «Тип» в профиле."""
    u = get_user(uid)
    if plan:
        u["plan"] = plan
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
    if uid in ADMIN_IDS:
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
    grant(uid, p["days"], f"promo:{code}")
    return f"✅ Промокод активирован! Доступ: {fmt_expiry(uid)}"


from datetime import datetime, timezone, timedelta

MSK = timezone(timedelta(hours=3))
CHANNEL_URL = ""        # ссылка на твой канал для кнопки «Канал» (пусто — кнопка скрыта)
REF_BONUS_DAYS = 1      # сколько дней доступа получает пригласивший (0 — без бонуса)
PROMO_RE = re.compile(r"^[A-Za-z0-9_/\-]{3,32}$")
_me = {"username": ""}


def fmt_msk(ts: float) -> str:
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y %H:%M МСК")


# ---------------- клавиатуры ----------------
def sbtn(text: str, cb: str | None = None, url: str | None = None, style: str | None = None):
    """Inline-кнопка с цветом. style: primary (синяя), success (зелёная), danger (красная)."""
    kw = {"text": text}
    if cb:
        kw["callback_data"] = cb
    if url:
        kw["url"] = url
    if style:
        try:
            return Btn(**kw, style=style)
        except Exception:
            pass
    return Btn(**kw)


def rbtn(text: str, style: str | None = None):
    """Кнопка обычной клавиатуры (внизу, на месте клавиатуры) с цветом."""
    if style:
        try:
            return KeyboardButton(text=text, style=style)
        except Exception:
            pass
    return KeyboardButton(text=text)


MENU_BTN = sbtn("🏠 В меню", "menu:new", style="primary")
BACK_MENU = sbtn("🏠 В меню", "back", style="primary")   # правит текущее сообщение


# ---- удаление лишних сообщений ----
def track(uid: int, msg):
    """Запоминает сообщение с лотом/статусом, чтобы удалить при следующем поиске."""
    if msg is not None:
        feed = get_user(uid).setdefault("feed", [])
        feed.append(msg.message_id)
        del feed[:-200]
        save_db()
    return msg


async def delete_quietly(chat_id: int, ids: list):
    for i in range(0, len(ids), 100):
        try:
            await bot.delete_messages(chat_id, ids[i:i + 100])
        except Exception as e:  # например, сообщения старше 48 часов
            logging.warning("delete failed %s: %s", chat_id, e)


async def clear_feed(uid: int):
    u = get_user(uid)
    ids, u["feed"] = u.get("feed", []), []
    save_db()
    await delete_quietly(uid, ids)


async def replace_msg(uid: int, slot: str, msg):
    """Держит в чате только одно сообщение этого типа (меню, панель)."""
    u = get_user(uid)
    old, u[slot] = u.get(slot), msg.message_id
    save_db()
    if old:
        await delete_quietly(msg.chat.id, [old])


async def drop_user_msg(m: Message):
    try:
        await m.delete()
    except Exception:
        pass

# ---- состояние трекера (вкл/выкл) ----
stop_search: set = set()   # кому надо прервать идущий поиск


def is_tracking(uid: int) -> bool:
    return get_user(uid).get("tracking", True)


def set_tracking(uid: int, on: bool):
    get_user(uid)["tracking"] = on
    save_db()


BTN_SEARCH = "🔎 Искать лоты"
BTN_STOP = "⏹ Остановить поиск"
BTN_START = "▶️ Запустить трекер"
BTN_MENU = "🏠 Меню"
BTN_REFRESH = "🔄 Обновить лоты"


def kb_reply(uid: int):
    """Цветные кнопки внизу экрана (вместо обычной клавиатуры)."""
    if not has_access(uid):
        return ReplyKeyboardRemove()
    if is_tracking(uid):
        rows = [[rbtn(BTN_REFRESH, "success"), rbtn(BTN_SEARCH, "primary")],
                [rbtn(BTN_STOP, "danger"), rbtn(BTN_MENU, "primary")]]
    else:
        rows = [[rbtn(BTN_START, "success")], [rbtn(BTN_MENU, "primary")]]
    return ReplyKeyboardMarkup(
        keyboard=rows, resize_keyboard=True, is_persistent=True,
        input_field_placeholder="Трекер подарков",
    )


def kb_stop() -> Kb:
    return Kb(inline_keyboard=[[sbtn("⏹ Остановить поиск", "trk:stop", style="danger")]])


async def send_panel(m: Message, uid: int, text: str | None = None):
    if not has_access(uid):
        return
    if text is None:
        text = "🟢 Трекер работает" if is_tracking(uid) else "🔴 Трекер остановлен"
    await replace_msg(uid, "panel", await m.answer(text, reply_markup=kb_reply(uid)))


def with_menu(kb: Kb | None = None) -> Kb:
    """Добавляет под сообщением кнопку «Меню» (новое сообщение с главным меню)."""
    rows = [list(r) for r in kb.inline_keyboard] if kb else []
    rows.append([MENU_BTN])
    return Kb(inline_keyboard=rows)


def kb_guest() -> Kb:
    return Kb(inline_keyboard=[
        [sbtn("💎 Подписка", "buy", style="primary")],
        [sbtn("⭐ Промокод", "promo", style="primary")],
        [sbtn("📨 Кинуть заявку в трекер", "apply", style="primary")],
    ])


def kb_main(uid: int) -> Kb:
    rows = [
        [sbtn("👤 Мой профиль", "me", style="primary")],
        [sbtn("💎 Подписка", "buy", style="primary")],
        [sbtn("👥 Пригласить друга", "ref", style="success")],
        [sbtn("✨ Услуги", "svc", style="primary")],
        [sbtn("❓ Мои Лоты", "lots", style="primary")],
        [sbtn("⭐ Промокод", "promo", style="primary")],
    ]
    if CHANNEL_URL:
        rows.append([sbtn("📣 Канал", url=CHANNEL_URL, style="primary")])
    rows.append([sbtn("⚙️ Настройки", "set", style="primary")])
    if uid in ADMIN_IDS:
        rows.append([sbtn("🛠 Админ-панель", "adm", style="danger")])
    return Kb(inline_keyboard=rows)


def kb_admin() -> Kb:
    return Kb(inline_keyboard=[
        [Btn(text="➕ Принять человека", callback_data="adm:give")],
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
    return Kb(inline_keyboard=[
        [Btn(text="✅ На день", callback_data=f"rq:d1:{uid}"),
         Btn(text="✅ 7 дней", callback_data=f"rq:d7:{uid}")],
        [Btn(text="✅ Месяц", callback_data=f"rq:30:{uid}"),
         Btn(text="✅ Навсегда", callback_data=f"rq:ok:{uid}")],
        [Btn(text="❌ Отклонить", callback_data=f"rq:no:{uid}")],
    ])


MAIN_TEXT = (
    "🖤 <b>Трекер подарков</b>\n"
    "Ищу NFT <b>Snoop Dogg</b> на перепродаже и присылаю продавца.\n"
    "Жми «Искать лоты» или включи трекер — лоты будут приходить сами."
)
if ONLY_PARSER:
    MAIN_TEXT = (
        "🖤 <b>Трекер подарков</b>\n"
        "Показываю продавцов и лоты, которые нашёл парсер.\n"
        "Жми «Искать лоты» или включи трекер — лоты будут приходить сами."
    )
GUEST_TEXT = "🖤 <b>Трекер подарков</b>\nДоступ к трекеру — по подписке или по заявке."


def welcome_text(uid: int) -> str:
    name = html.escape(get_user(uid).get("name") or "друг")
    return (
        f"🏢 <b>Добро пожаловать, {name}!</b>\n\n"
        "<blockquote>🎁 Этот бот трекает ресейл NFT-подарков и присылает "
        "горячие лоты первым подписчикам.</blockquote>\n\n"
        "Выбери нужный раздел ниже ↓"
    )


def main_text(uid: int) -> str:
    return welcome_text(uid)


def guest_text(uid: int) -> str:
    return welcome_text(uid) + "\n\n🔒 Доступ — по подписке, промокоду или заявке."


async def show(c: CallbackQuery, text: str, markup: Kb | None = None):
    try:
        await c.message.edit_text(text, reply_markup=markup)
    except Exception:
        await c.message.answer(text, reply_markup=markup)


async def send_menu(m: Message, uid: int):
    if has_access(uid):
        msg = await m.answer(main_text(uid), reply_markup=kb_main(uid))
    else:
        msg = await m.answer(guest_text(uid), reply_markup=kb_guest())
    await replace_msg(uid, "menu", msg)


# ---------------- состояния ----------------
class UserSt(StatesGroup):
    promo = State()
    cfgcode = State()
    template = State()
    gsearch = State()


class AdminSt(StatesGroup):
    new_promo = State()
    give_user = State()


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
        asyncio.create_task(gift_emoji_loop()),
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
    uid = m.from_user.id
    is_new = str(uid) not in db["users"]
    get_user(uid, m.from_user)
    parts = (m.text or "").split(maxsplit=1)
    if is_new and len(parts) > 1 and parts[1].startswith("ref_"):
        ref = parts[1][4:]
        if ref.isdigit() and int(ref) != uid and ref in db["users"]:
            get_user(uid)["ref_by"] = int(ref)
            inv = get_user(int(ref))
            inv["invited"] = inv.get("invited", 0) + 1
            if REF_BONUS_DAYS:
                grant(int(ref), REF_BONUS_DAYS)
            try:
                await bot.send_message(
                    int(ref), "👥 По твоей ссылке пришёл новый человек!"
                    + (f"\n🎁 +{REF_BONUS_DAYS} дн. доступа: {fmt_expiry(int(ref))}" if REF_BONUS_DAYS else ""))
            except Exception:
                pass
    save_db()
    await send_menu(m, uid)
    await send_panel(m, uid)


# ---- кнопки внизу экрана и управление трекером ----
# (стоят выше обработчиков состояний, чтобы работать в любой момент)
@dp.message(F.text == BTN_STOP)
async def msg_stop(m: Message, state: FSMContext):
    uid = m.from_user.id
    if not has_access(uid):
        return
    await state.clear()
    stop_search.add(uid)
    set_tracking(uid, False)
    await drop_user_msg(m)
    await send_panel(m, uid, "⏹ <b>Поиск и трекер остановлены.</b>\nАвтоуведомления не приходят. "
                             "Чтобы включить снова — «▶️ Запустить трекер».")


@dp.message(F.text == BTN_START)
async def msg_start_tracker(m: Message, state: FSMContext):
    uid = m.from_user.id
    if not has_access(uid):
        return
    await state.clear()
    set_tracking(uid, True)
    await drop_user_msg(m)
    await send_panel(m, uid, "▶️ <b>Трекер запущен.</b> Новые лоты снова будут приходить.")


@dp.message(F.text == BTN_MENU)
async def msg_menu(m: Message, state: FSMContext):
    await state.clear()
    await drop_user_msg(m)
    await send_menu(m, m.from_user.id)


@dp.message(F.text.in_({BTN_SEARCH, BTN_REFRESH}))
async def msg_search(m: Message, state: FSMContext):
    uid = m.from_user.id
    if not has_access(uid):
        return
    await state.clear()
    await drop_user_msg(m)
    if ONLY_PARSER:
        return await search_parser(m, uid)
    status = await m.answer("⏳ Ищу лоты…")
    await status.edit_text("Для ручного поиска по маркету жми «🔎 Искать лоты» в меню.",
                           reply_markup=with_menu())


@dp.callback_query(F.data == "trk:toggle")
async def cb_trk_toggle(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    now = not is_tracking(uid)
    set_tracking(uid, now)
    if not now:
        stop_search.add(uid)
    try:
        await c.message.edit_reply_markup(reply_markup=kb_main(uid))
    except Exception:
        pass
    await c.answer("Трекер запущен" if now else "Трекер остановлен")
    await send_panel(c.message, uid)


@dp.callback_query(F.data == "seen:reset")
async def cb_seen_reset(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    get_user(uid)["seen"] = []
    save_db()
    await c.answer("Список показанных очищен")
    await search_parser(c.message, uid)


@dp.callback_query(F.data == "trk:stop")
async def cb_trk_stop(c: CallbackQuery):
    uid = c.from_user.id
    if not has_access(uid):
        return await c.answer("Нет доступа", show_alert=True)
    stop_search.add(uid)
    set_tracking(uid, False)
    await c.answer("Останавливаю…")
    await send_panel(c.message, uid, "⏹ <b>Поиск и трекер остановлены.</b>")


@dp.message(Command("admin"))
async def cmd_admin(m: Message):
    if m.from_user.id in ADMIN_IDS:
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
    if m.from_user.id not in ADMIN_IDS:
        return
    parts = (m.text or "").split()
    try:
        uid, days = int(parts[1]), int(parts[2])
    except (IndexError, ValueError):
        return await m.answer("Использование: /grant ID ДНИ  (0 = навсегда)")
    grant(uid, days, "выдан админом")
    await m.answer(f"✅ {uid}: {fmt_expiry(uid)}")
    try:
        await bot.send_message(uid, f"✅ Тебе выдан доступ: {fmt_expiry(uid)}\nЖми /start")
    except Exception:
        pass


@dp.message(Command("revoke"))
async def cmd_revoke(m: Message):
    if m.from_user.id not in ADMIN_IDS:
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
        await show(c, main_text(uid), kb_main(uid))
    else:
        await show(c, guest_text(uid), kb_guest())
    await c.answer()


@dp.callback_query(F.data == "buy")
async def cb_buy(c: CallbackQuery):
    await show(c, "💳 <b>Покупка подписки</b>\nЧем будешь платить?", Kb(inline_keyboard=[
        [sbtn("⭐ Звёздами", "pay:stars", style="success")],
        [sbtn("💎 Грамами (TON)", "pay:gram", style="primary")],
        [Btn(text="🎟 У меня есть промокод", callback_data="promo")],
        [Btn(text="⬅️ Назад", callback_data="back")],
    ]))
    await c.answer()


@dp.callback_query(F.data.in_({"pay:stars", "pay:gram"}))
async def cb_pay_method(c: CallbackQuery):
    method = c.data.split(":")[1]
    rows = []
    for key, (name, _, stars, gram) in TARIFFS.items():
        price = f"{stars} ⭐" if method == "stars" else f"{gram.replace('.', ',')} GRAM"
        rows.append([sbtn(f"{name} — {price}", f"tar:{method}:{key}", style="primary")])
    rows.append([Btn(text="⬅️ Назад", callback_data="buy")])
    await show(c, "Выбери срок:", Kb(inline_keyboard=rows))
    await c.answer()


@dp.callback_query(F.data.startswith("tar:"))
async def cb_tariff(c: CallbackQuery):
    _, method, key = c.data.split(":")
    if key not in TARIFFS:
        return await c.answer()
    name, _, stars, gram = TARIFFS[key]
    uid = c.from_user.id
    get_user(uid, c.from_user)
    save_db()
    await c.answer()
    if method == "stars":
        invoice = await bot.send_invoice(
            chat_id=uid,
            title=f"Подписка: {name.lower()}",
            description="Доступ к трекеру подарков",
            payload=f"sub:{key}",
            currency="XTR",           # XTR = Telegram Stars
            provider_token="",
            prices=[LabeledPrice(label=name, amount=stars)],
        )
        track(uid, invoice)
        return

    amount = gram.replace(".", ",")
    tag = f"@{c.from_user.username}" if c.from_user.username else str(uid)
    text = (
        f"💎 <b>Оплатить грам — {name.lower()}</b>\n\n"
        f"Адрес (нажми, чтобы скопировать):\n<code>{GRAM_WALLET}</code>\n"
        "Tonkeeper, сеть TON\n\n"
        f"Отправьте ровно: <b>{amount} GRAM</b>\n"
        "Комиссия сети списывается сверху, поэтому оставьте на балансе "
        "запас около 0,05 GRAM.\n\n"
        "Отправьте ровно столько и в комментарии вставьте свой юзернейм:\n"
        f"<code>{tag}</code>\n"
        "После оплаты напишите владельцу."
    )
    note = quote(f"Оплатил подписку {name.lower()}: {amount} GRAM. Мой ID: {uid}")
    rows = []
    try:
        from aiogram.types import CopyTextButton
        rows.append([Btn(text="📋 Скопировать адрес", copy_text=CopyTextButton(text=GRAM_WALLET))])
    except ImportError:
        pass  # старый aiogram: адрес всё равно копируется нажатием
    rows.append([sbtn("✍️ Написать владельцу",
                      url=f"https://t.me/{OWNER_USERNAME}?text={note}", style="success")])
    rows.append([Btn(text="⬅️ Назад", callback_data="pay:gram")])
    await show(c, text, Kb(inline_keyboard=rows))


@dp.pre_checkout_query()
async def pre_checkout(q: PreCheckoutQuery):
    key = q.invoice_payload.removeprefix("sub:")
    ok = (key in TARIFFS and q.currency == "XTR" and q.total_amount == TARIFFS[key][2])
    await q.answer(ok=ok, error_message=None if ok else "Счёт устарел, создай новый.")


# должен стоять выше обработчиков состояний
@dp.message(F.successful_payment)
async def paid(m: Message, state: FSMContext):
    pay = m.successful_payment
    uid = m.from_user.id
    key = pay.invoice_payload.removeprefix("sub:")
    done = db.setdefault("payments", {})
    if key not in TARIFFS or pay.telegram_payment_charge_id in done:
        return
    await state.clear()
    get_user(uid, m.from_user)
    done[pay.telegram_payment_charge_id] = {
        "uid": uid, "tariff": key, "stars": pay.total_amount, "ts": int(time.time())}
    grant(uid, TARIFFS[key][1], f"оплата: {TARIFFS[key][0].lower()}")   # grant сохраняет базу
    await m.answer(f"✅ Оплата прошла! Доступ: {fmt_expiry(uid)}")
    await send_menu(m, uid)
    await send_panel(m, uid)
    for admin in ADMIN_IDS:
        try:
            await bot.send_message(
                admin, f"💰 Оплата {pay.total_amount} ⭐ ({TARIFFS[key][0].lower()}) "
                       f"от <code>{uid}</code>")
        except Exception:
            pass


@dp.message(Command("paysupport"))
async def cmd_paysupport(m: Message):
    await m.answer(f"По вопросам оплаты напиши @{OWNER_USERNAME}")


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
    for admin in ADMIN_IDS:
        try:
            await bot.send_message(admin, request_text(uid), reply_markup=kb_request(uid))
        except Exception as e:
            logging.warning("админ %s недоступен: %s", admin, e)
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


def profile_text(uid: int) -> str:
    u = get_user(uid)
    uname = f"@{html.escape(u['username'])}" if u.get("username") else "—"
    if uid in ADMIN_IDS:
        typ, exp = "админ", "никогда"
    else:
        typ = html.escape(u.get("plan") or "—")
        e = u.get("expires")
        exp = "никогда" if e == 0 else (fmt_msk(e) if e else "—")
    status = "🟢 Активна" if has_access(uid) else "🔴 Нет доступа"
    return (
        "👤 <b>Мой профиль</b>\n\n"
        f"<blockquote>🪪 ID: {uid}\n👤 Ник: {uname}</blockquote>\n\n"
        f"<blockquote>💎 Статус: {status}\n⭐ Тип: {typ}\n"
        f"📅 Истекает: 🕐 {exp}\n👑 VIP: {'да' if u.get('vip') else 'нет'}</blockquote>\n\n"
        f"<blockquote>📈 Забрано лотов: {u.get('lots_n', 0)}</blockquote>"
    )


@dp.callback_query(F.data == "me")
async def cb_me(c: CallbackQuery, state: FSMContext):
    await state.clear()
    uid = c.from_user.id
    get_user(uid, c.from_user)
    await show(c, profile_text(uid), Kb(inline_keyboard=[
        [sbtn("💎 Оформить подписку", "buy", style="primary")],
        [BACK_MENU],
    ]))
    await c.answer()


@dp.callback_query(F.data == "promo")
async def cb_promo(c: CallbackQuery, state: FSMContext):
    await state.set_state(UserSt.promo)
    await show(c, "⭐ <b>Введи промокод</b>\n\n<blockquote>Латиница, цифры и - / _ (3..32 символа).\n"
                  "Просто отправь его сообщением.</blockquote>", Kb(inline_keyboard=[[BACK_MENU]]))
    await c.answer()


@dp.message(UserSt.promo)
async def st_promo(m: Message, state: FSMContext):
    uid = m.from_user.id
    get_user(uid, m.from_user)
    code = (m.text or "").strip()
    if not PROMO_RE.match(code):
        return await m.answer("❌ Латиница, цифры и - / _ (3..32 символа). Попробуй ещё раз.",
                              reply_markup=Kb(inline_keyboard=[[BACK_MENU]]))
    res = redeem(uid, code)
    if not res.startswith("✅"):
        return await m.answer(res, reply_markup=Kb(inline_keyboard=[[BACK_MENU]]))
    await state.clear()
    await m.answer(res)
    await send_menu(m, uid)
    await send_panel(m, uid)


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
    return c.from_user.id in ADMIN_IDS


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
    if m.from_user.id not in ADMIN_IDS:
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
        grant(uid, DAYS_BY_ACTION.get(action, 30), "заявка")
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
        if has_access(int(uid_s)) and int(uid_s) not in ADMIN_IDS:
            uname = f"@{u['username']}" if u.get("username") else html.escape(u.get("name", ""))
            lines.append(f"<code>{uid_s}</code> {uname} — {fmt_expiry(int(uid_s))}")
    text = "👥 <b>Пользователи с доступом</b>\n" + (
        "\n".join(lines[:50]) if lines else "пока никого"
    ) + "\n\n/grant ID ДНИ — выдать (0 = навсегда)\n/revoke ID — забрать\nИли кнопка «➕ Принять человека» в админ-панели."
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


def slug_from_nft(nft: str) -> str | None:
    """«Snoop Dogg #217621 🟩» -> «SnoopDogg-217621» (так выглядит ссылка t.me/nft/...)."""
    nft = (nft or "").strip()
    m = re.search(r"([^#\n]+?)\s*#(\d{1,8})", nft)
    if m:
        name = re.sub(r"[^A-Za-z0-9]", "", m.group(1))
        if name:
            return f"{name}-{m.group(2)}"
    if re.fullmatch(r"[A-Za-z0-9_]+-\d+", nft):
        return nft
    return None


bd_cache: dict = {}
bd_failed: dict = {}   # не удалось узнать фон: повтор через 10 минут
BD_RE = re.compile(r"Backdrop\s*</th>\s*<td[^>]*>(.*?)</td>", re.I | re.S)


def _clean_bd(name: str) -> str:
    name = html.unescape(re.sub(r"<[^>]+>", " ", name or ""))
    name = re.sub(r"\s*\d+(?:[.,]\d+)?\s*%\s*$", "", name.strip())
    return re.sub(r"\s+", " ", name).strip()


async def nft_backdrop(slug: str):
    """Название фона NFT (например «Onyx Black»). Сначала через Telegram, затем со страницы t.me/nft."""
    if not slug:
        return None
    if slug in bd_cache:
        return bd_cache[slug]
    if time.time() - bd_failed.get(slug, 0) < 600:
        return None
    name = None
    if GetUniqueStarGiftRequest is not None:
        try:
            res = await tg(GetUniqueStarGiftRequest(slug=slug))
            for a in getattr(getattr(res, "gift", None), "attributes", None) or []:
                if isinstance(a, tl.StarGiftAttributeBackdrop):
                    name = a.name
                    break
        except FloodWaitError as e:
            await asyncio.sleep(min(e.seconds, 30))
        except Exception:
            logging.warning("backdrop via telegram failed for %s", slug)
    if not name:
        try:
            timeout = aiohttp.ClientTimeout(total=12)
            async with aiohttp.ClientSession(
                timeout=timeout, headers={"User-Agent": "Mozilla/5.0"}
            ) as sess:
                async with sess.get(f"https://t.me/nft/{slug}") as r:
                    if r.status == 200:
                        m = BD_RE.search(await r.text())
                        if m:
                            name = m.group(1)
        except Exception:
            logging.warning("backdrop via page failed for %s", slug)
    name = _clean_bd(name) if name else None
    if name:
        if len(bd_cache) > 5000:
            bd_cache.clear()
        bd_cache[slug] = name
        with _conn() as c:
            c.execute("INSERT OR REPLACE INTO backdrops VALUES(?,?)", (slug, name))
    else:
        bd_failed[slug] = time.time()
    return name


async def send_lot(chat_id: int, text: str, markup, slug: str | None = None):
    """Шлёт лот обычным сообщением: картинка NFT берётся из превью ссылки t.me/nft."""
    if not slug:
        return await bot.send_message(chat_id, text, reply_markup=markup)
    url = f"https://t.me/nft/{slug}"
    if url not in text:
        text = f'{text.rstrip()}\n<a href="{url}">Открыть подарок</a>'
    return await bot.send_message(
        chat_id, text, reply_markup=markup,
        link_preview_options=LinkPreviewOptions(
            url=url, prefer_large_media=True, show_above_text=True),
        disable_web_page_preview=None,
    )


def lot_kb(lot: dict, extra=None) -> Kb:
    row = []
    if lot.get("uname"):
        row.append(sbtn("✉️ Написать продавцу", url=f"https://t.me/{lot['uname']}", style="success"))
    row.append(sbtn("🎁 Открыть NFT", url=f"https://t.me/nft/{lot['slug']}", style="primary"))
    rows = [row]
    row2 = [Btn(text="🔗 Fragment", url=f"https://fragment.com/gift/{lot['slug'].lower()}")]
    if lot.get("wallet"):
        row2.append(Btn(text="👛 Кошелёк", url=f"https://tonviewer.com/{lot['wallet']}"))
    rows.append(row2)
    if extra:
        rows.append(extra)
    return with_menu(Kb(inline_keyboard=rows))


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
        if (lot["gift"] in u.get("gifts", list(GIFTS))
                and u.get("tracking", True)
                and has_access(int(uid_s))):
            try:
                await send_lot(int(uid_s), text, markup, lot.get("slug"))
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
    gon = user_gifts(uid)
    mine = sorted(
        (l for l in lots if l["gift"] in gon),
        key=lambda l: l["price"] or 0,
    )
    if not mine:
        return await status.edit_text("Ничего не нашёл.")
    shown = mine[:15]
    await status.edit_text(f"🔎 Найдено: <b>{len(mine)}</b> (показываю {len(shown)}, от дешёвых)")
    for lot in shown:
        await enrich(lot)
        await send_lot(c.message.chat.id, lot_text(lot), lot_kb(lot), lot.get("slug"))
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
        await send_lot(target.chat.id, lot_text(lot), lot_kb(lot, more), lot.get("slug"))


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
    if m.from_user.id not in ADMIN_IDS:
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
        c.execute("CREATE TABLE IF NOT EXISTS backdrops(slug TEXT PRIMARY KEY, name TEXT)")
        bd_cache.update(c.execute("SELECT slug,name FROM backdrops").fetchall())


def msg_ts(msg) -> int:
    """Время сообщения парсера (для фильтра по дате)."""
    try:
        return int(msg.date.timestamp())
    except Exception:
        return int(time.time())


def add_seller(source, username, address, nft, price, notified=0, ts=None) -> bool:
    username, address = (username or "").lstrip("@"), address or ""
    if not username and not address:
        return False
    with _conn() as c:
        cur = c.execute(
            "INSERT OR IGNORE INTO sellers(source_url,username,address,nft,price,seen_at,notified)"
            " VALUES(?,?,?,?,?,?,?)",
            (source, username, address, nft or "", str(price or ""), int(ts or time.time()), notified),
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
                text += f"Источник: {html.escape(src)}"
                slug = slug_from_nft(nft)
                rows = []
                if user:
                    rows.append([sbtn("✉️ Написать", url=f"https://t.me/{user}", style="success")])
                if slug:
                    rows.append([sbtn("🎁 Открыть NFT", url=f"https://t.me/nft/{slug}", style="primary")])
                if addr:
                    rows.append([sbtn("👛 Кошелёк", url=f"https://tonviewer.com/{addr}")])
                markup = with_menu(Kb(inline_keyboard=rows) if rows else None)

                def mk_for(uid_, user=user, nft=nft, rows=rows, markup=markup):
                    tpl = db["users"].get(str(uid_), {}).get("template")
                    if not (tpl and user and rows):
                        return markup
                    txt = tpl.replace("{nft}", nft or "").replace("{user}", user)
                    r2 = [list(r) for r in rows]
                    r2[0] = [sbtn("✉️ Написать", url=f"https://t.me/{user}?text={quote(txt)}", style="success")]
                    return with_menu(Kb(inline_keyboard=r2))
                user_text = text.rsplit("\nИсточник", 1)[0]
                targets = list(ADMIN_IDS)
                if ONLY_PARSER and not src.startswith("telegram"):
                    targets += [int(x) for x in list(db["users"]) if int(x) not in ADMIN_IDS]
                links = seller_links(await asyncio.to_thread(search_rows))
                for uid in targets:
                    if uid in searching or not has_access(uid) or not is_tracking(uid):
                        continue
                    seen_list = get_user(uid).setdefault("seen", [])
                    ids = seller_ids(user, addr, links)
                    if ids & set(seen_list):
                        continue
                    ok, _ = await seller_check(get_filters(uid), user, addr, nft, {"n": 10, "bd": 3})
                    if not ok:
                        continue
                    try:
                        track(uid, await send_lot(
                            uid, text if uid in ADMIN_IDS else user_text, mk_for(uid), slug))
                        seen_list.extend(ids)
                        _uu = get_user(uid)
                        _uu["lots_n"] = _uu.get("lots_n", 0) + 1
                        _lg = _uu.setdefault("lots_log", [])
                        _lg.append([user or "", nft or "", int(time.time())])
                        del _lg[:-30]
                        save_db()
                    except Exception as e:
                        logging.warning("send failed %s: %s", uid, e)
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
        lines.append(f"{html.escape(who)} · {html.escape(nft or '—')}")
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
    rm = re.search(r"(?:рейтинг|rating|rank|⭐|★)\s*[:=]?\s*(\d)\b", text, re.I)
    if nft and rm and rating_of(nft) is None:
        nft += f" ⭐{rm.group(1)}"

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
    r"^\s*\d+\.\s*(?:\[\w+\]\s*)?@([A-Za-z][A-Za-z0-9_]{4,31})\s*[-–—]\s*(.+?)\s*#(\d{1,8})[ \t]*(.*?)\s*$",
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
                row["nft"], row["price"], 1, msg_ts(msg),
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
                row["nft"], row["price"], 0, msg_ts(event.message),
            )
    except Exception:
        logging.exception("source message handler failed")


@dp.message(Command("addsource"))
async def cmd_addsource(m: Message):
    if m.from_user.id not in ADMIN_IDS:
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
    if m.from_user.id not in ADMIN_IDS:
        return
    custom = db.get("sources", [])
    lines = [f"• @{x} (в коде)" for x in SOURCE_BOTS]
    lines += [f"{i + 1}. @{x}" for i, x in enumerate(custom)]
    await m.answer("\n".join(lines) or "Источников нет.")


@dp.message(Command("delsource"))
async def cmd_delsource(m: Message):
    if m.from_user.id not in ADMIN_IDS:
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
    if m.from_user.id not in ADMIN_IDS:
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
                            row["address"], row["nft"], row["price"], 1, msg_ts(msg),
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


def search_rows(limit=-1, since=0):   # -1 = вся таблица; since — не старше этого времени (unix)
    srcs = [f"bot:@{x}" for x in all_sources()]
    if not srcs:
        return []
    marks = ",".join("?" * len(srcs))
    with _conn() as c:
        return c.execute(
            "SELECT username,address,nft,price,source_url FROM sellers"
            f" WHERE LOWER(source_url) IN ({marks}) AND seen_at>=? ORDER BY id DESC LIMIT ?",
            (*srcs, int(since or 0), limit),
        ).fetchall()


def seller_links(rows) -> dict:
    """Связывает юзернейм и кошелёк одного продавца."""
    links: dict = {}
    for user, addr, *_ in rows:
        if user and addr:
            links.setdefault(user.lower(), set()).add(addr)
            links.setdefault(addr, set()).add(user.lower())
    return links


def seller_ids(user, addr, links: dict) -> set:
    ids = {x for x in ((user or "").lstrip("@").lower(), addr or "") if x}
    for x in list(ids):
        ids |= links.get(x, set())
    return ids


searching: set = set()   # у кого поиск уже идёт (защита от двойного нажатия)
CRAWL_COOLDOWN = 300     # не чаще раза в 5 минут листаем парсер по запросу из поиска
_last_crawl = {"ts": 0.0}


async def fresh_from_parser() -> dict:
    """Собирает свежие страницы из чата парсера. Если сбор уже идёт — ждёт его."""
    if crawl_lock.locked():
        async with crawl_lock:
            return {}
    if time.time() - _last_crawl["ts"] < CRAWL_COOLDOWN:
        return {}
    async with crawl_lock:
        _last_crawl["ts"] = time.time()
        try:
            return await crawl_results()
        except Exception as e:
            logging.exception("crawl from search")
            return {"error": f"{type(e).__name__}: {e}"[:300]}


async def match_sellers(uid: int, f: dict, seen_set: set, budget: dict) -> list:
    """До 15 ещё не показанных продавцов из таблицы парсера, прошедших фильтры."""
    rows = await asyncio.to_thread(search_rows, -1, since_of(f))
    links = seller_links(rows)
    shown, batch = [], set()
    for user, addr, nft, price, src in rows:
        if uid in stop_search:
            break
        ids = seller_ids(user, addr, links)
        if not ids or ids & seen_set or ids & batch:
            continue
        ok, user = await seller_check(f, user, addr, nft, budget)
        if not ok:
            continue
        ids |= seller_ids(user, addr, links)
        if ids & seen_set or ids & batch:
            continue
        batch |= ids
        shown.append((ids, user, addr, nft, src))
        if len(shown) >= 15:
            break
    return shown


async def search_parser(target: Message, uid: int):
    if uid in searching:
        return
    searching.add(uid)
    try:
        await clear_feed(uid)
        await _search_parser(target, uid)
    finally:
        searching.discard(uid)


async def _search_parser(target: Message, uid: int):
    """Показывает ТОЛЬКО новых продавцов: тех, кого уже показывали, пропускает."""
    stop_search.discard(uid)
    status = track(uid, await target.answer("⏳ Ищу новых продавцов…", reply_markup=kb_stop()))
    f = get_filters(uid)
    active = filters_active(f)
    u = get_user(uid)
    seen_list = u.setdefault("seen", [])
    seen_set = set(seen_list)
    budget = {"n": PREM_LOOKUPS_PER_SEARCH, "bd": BD_LOOKUPS_PER_SEARCH}
    shown = await match_sellers(uid, f, seen_set, budget)
    parser_error = ""
    if not shown and not budget.get("skipped") and uid not in stop_search:
        await status.edit_text("⏳ Смотрю в парсере свежие страницы, это может занять пару минут…",
                               reply_markup=kb_stop())
        task = asyncio.create_task(fresh_from_parser())
        while not task.done() and uid not in stop_search:
            await asyncio.wait({task}, timeout=1)
        if task.done():   # при «Стоп» сбор спокойно доработает в фоне
            parser_error = task.result().get("error", "")
            shown = await match_sellers(uid, f, seen_set, budget)
    if uid in stop_search:
        stop_search.discard(uid)
        return await status.edit_text("⏹ Поиск остановлен.", reply_markup=with_menu())
    if not shown:
        if budget.get("skipped"):
            txt = (f"Подходящих пока нет. Не успел проверить лотов: {len(budget['skipped'])} "
                   "(лимит запросов Telegram). Нажми «Обновить лоты» чуть позже.")
        elif seen_set and not active:
            txt = "Новых продавцов пока нет — все, что нашёл парсер, ты уже видел."
        elif active:
            txt = "Новых лотов по твоим фильтрам не нашлось. Попробуй ослабить фильтры."
        else:
            txt = "Парсер пока ничего не нашёл."
        if uid in ADMIN_IDS:
            if parser_error:
                txt += f"\n⚠️ Парсер: {html.escape(parser_error)}"
            txt += "\nПроверь источник: /sources, затем /pull."
        kb_rows = [[sbtn("🔄 Обновить лоты", "search", style="success")]]
        if seen_set:
            kb_rows.append([sbtn("♻️ Показать всех заново", "seen:reset", style="danger")])
        kb_rows.append([sbtn("🎛 Фильтры по людям", "flt", style="primary")])
        kb_rows.append([MENU_BTN])
        return await status.edit_text(txt, reply_markup=Kb(inline_keyboard=kb_rows))
    rows = await asyncio.to_thread(search_rows, -1, since_of(f))
    links = seller_links(rows)
    lines, first_slug = [], None
    for ids, user, addr, nft, src in shown:
        if uid in stop_search:
            break
        if not user and addr:
            names = await wallet_usernames(addr)
            user = names[0] if names else ""
            if user and user.lower() in seen_set:   # этот человек уже был
                seen_list.extend(ids)
                continue
        gifts = await person_gifts(rows, links, ids, nft, f, budget)
        first_slug = first_slug or next(filter(None, map(slug_from_nft, gifts)), None)
        lines.append(person_line(len(lines) + 1, user, addr, gifts))
        ids = ids | ({user.lower()} if user else set())
        seen_list.extend(ids)
        seen_set |= ids
    stopped = uid in stop_search
    stop_search.discard(uid)
    if len(seen_list) > 20000:
        del seen_list[:len(seen_list) - 20000]
    save_db()
    await delete_quietly(target.chat.id, [status.message_id])
    title = f"🔎 <b>Новых продавцов: {len(lines)}</b>" + (" · с фильтрами 🎛" if active else "")
    if stopped:
        title += "\n⏹ Поиск остановлен."
    markup = Kb(inline_keyboard=[
        [sbtn("🔄 Обновить лоты", "search", style="success")],
        [sbtn("🎛 Фильтры по людям", "flt", style="primary")],
        [MENU_BTN],
    ])
    preview = {}
    if first_slug:   # в одном сообщении Telegram показывает одну картинку
        preview = dict(link_preview_options=LinkPreviewOptions(
            url=f"https://t.me/nft/{first_slug}", prefer_large_media=True,
            show_above_text=True), disable_web_page_preview=None)
    track(uid, await target.answer(
        title + "\n\n" + "\n".join(lines), reply_markup=markup, **preview))


GIFTS_PER_PERSON = 4     # больше не влезает в одно сообщение на 15 человек


async def person_gifts(rows, links: dict, ids: set, main_nft: str, f: dict, budget) -> list:
    """Подарки одного продавца из таблицы парсера (с учётом фильтров по метке и фону)."""
    only_gift = dict(FILTER_DEFAULTS, marks=f["marks"], black_only=f.get("black_only", False),
                     gifts=f.get("gifts", []), upgraded=f.get("upgraded", False),
                     rating_max=f.get("rating_max", 0))
    found = {slug_from_nft(main_nft) or main_nft: main_nft} if main_nft else {}
    for user, addr, nft, price, src in rows:
        key = slug_from_nft(nft) or nft
        if not nft or key in found or not seller_ids(user, addr, links) & ids:
            continue
        ok, _ = await seller_check(only_gift, user, addr, nft, budget)
        if ok:
            found[key] = nft
    return list(found.values())


def person_line(num: int, user: str, addr: str, gifts: list) -> str:
    """«1. @username — Snoop Dogg #217621 🟩, ...»; название подарка — ссылка на NFT."""
    if user:
        who = f"@{user}"
    elif addr:
        who = f'<a href="https://tonviewer.com/{addr}">кошелёк {addr[:4]}…{addr[-4:]}</a>'
    else:
        who = "без юзернейма"
    names = []
    for nft in gifts[:GIFTS_PER_PERSON]:
        slug = slug_from_nft(nft)
        name = html.escape(nft)
        names.append(f'<a href="https://t.me/nft/{slug}">{name}</a>' if slug else name)
    if len(gifts) > GIFTS_PER_PERSON:
        names.append(f"ещё {len(gifts) - GIFTS_PER_PERSON}")
    return f"{num}. {who} — {', '.join(names) or 'подарок не указан'}"


# ---------------- фильтры по людям и общие конфиги ----------------
FILTER_DEFAULTS = {"premium": "any", "need_username": False, "nft_min": 0, "nft_max": 0, "marks": [],
                   "black_only": False, "gifts": [],
                   "upgraded": False, "days": 0, "rating_max": 0}
BD_LOOKUPS_PER_SEARCH = 60         # максимум новых проверок фона NFT за один поиск
DAYS_STEPS = [0, 1, 3, 7, 30]        # фильтр по дате: 0 = за всё время
RATING_STEPS = [0, 1, 2, 3, 5]       # фильтр по рейтингу: 0 = любой, N = от 1 до N
NFT_MIN_STEPS = [0, 2, 3, 5, 10]
NFT_MAX_STEPS = [0, 1, 3, 5, 10, 20]
PREM_TTL = 12 * 3600               # сколько часов помним, есть ли у человека Premium
PREM_LOOKUPS_PER_SEARCH = 40       # максимум новых проверок аккаунтов за один поиск
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"   # без похожих O/0, I/1
MAX_CODES_PER_USER = 20
prem_cache: dict = {}
_prem_lock = asyncio.Lock()
_prem = {"last": 0.0, "block_until": 0.0}


def get_filters(uid: int) -> dict:
    f = dict(FILTER_DEFAULTS)
    f.update(get_user(uid).get("filters", {}))
    f["marks"] = list(f["marks"])
    f["gifts"] = list(f.get("gifts") or [])
    return f


def filters_active(f: dict) -> bool:
    return f != FILTER_DEFAULTS


def row_mark(nft: str) -> str:
    """Метка парсера в конце названия лота, например 🟩 («Snoop Dogg #217621 🟩»)."""
    parts = (nft or "").split()
    if len(parts) >= 2:
        last = parts[-1]
        if not any(ch.isalnum() for ch in last) and not last.startswith("#"):
            return last
    return ""


def known_marks(n: int = 6) -> list:
    with _conn() as c:
        rows = c.execute("SELECT nft FROM sellers ORDER BY id DESC LIMIT 800").fetchall()
    seen: list = []
    for (nft,) in rows:
        m = row_mark(nft)
        if m and m not in seen:
            seen.append(m)
        if len(seen) >= n:
            break
    return seen


def seller_nft_count(user: str, addr: str) -> int:
    """Сколько разных NFT у продавца по всем данным парсера."""
    with _conn() as c:
        return c.execute(
            "SELECT COUNT(DISTINCT nft) FROM sellers WHERE (username!='' AND LOWER(username)=?)"
            " OR (address!='' AND address=?)",
            ((user or "").lower(), addr or ""),
        ).fetchone()[0]


async def is_premium(username: str):
    """True/False, либо None, если узнать не удалось."""
    key = username.lower()
    hit = prem_cache.get(key)
    if hit and time.time() - hit[1] < PREM_TTL:
        return hit[0]
    if time.time() < _prem["block_until"]:
        return None
    async with _prem_lock:
        wait = 0.5 - (time.time() - _prem["last"])
        if wait > 0:
            await asyncio.sleep(wait)
        try:
            ent = await tg.get_entity(username)
            val = bool(getattr(ent, "premium", False))
        except FloodWaitError as e:
            _prem["block_until"] = time.time() + min(int(getattr(e, "seconds", 60)), 3600)
            logging.warning("premium lookup flood wait %s s", getattr(e, "seconds", "?"))
            return None
        except Exception:
            val = None
        finally:
            _prem["last"] = time.time()
    prem_cache[key] = (val, time.time())
    return val


def _unchecked(budget, nft) -> None:
    """Лот отложен: фильтр не смог его проверить (лимит или Telegram не ответил)."""
    if budget is not None:
        budget.setdefault("skipped", set()).add(nft)


def norm_gift(name) -> str:
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())


def gift_name_of(nft) -> str:
    """«Snoop Dogg #217621 🟩» или «SnoopDogg-217621» -> «snoopdogg» (без пробелов и регистра)."""
    nft = (nft or "").strip()
    mm = re.match(r"\s*(.*?)\s*#\d+", nft)
    if mm:
        return norm_gift(mm.group(1))
    mm = re.fullmatch(r"([A-Za-z0-9_]+)-\d+", nft)
    return norm_gift(mm.group(1)) if mm else ""


def is_upgraded(nft) -> bool:
    """Улучшенный подарок — уникальный NFT с номером: «Name #123» или ссылка-слаг «Name-123»."""
    nft = (nft or "").strip()
    return bool(re.search(r"#\d+", nft) or re.fullmatch(r"[A-Za-z0-9_]+-\d+", nft))


def rating_of(nft):
    """Числовой рейтинг после номера лота («… #123 ⭐2», «… #123 2️⃣», «… #123 2») или None."""
    mm = re.search(r"#\d+(.*)$", nft or "")
    if not mm:
        return None
    r = re.search(r"(?:^|[\s(⭐★:=])([1-9])(?:\ufe0f?\u20e3)?(?=$|[\s)/⭐★])", mm.group(1))
    return int(r.group(1)) if r else None


def since_of(f: dict) -> int:
    return int(time.time() - f["days"] * 86400) if f.get("days") else 0


async def seller_check(f: dict, user, addr, nft, budget=None) -> tuple:
    """Проходит ли продавец фильтры. Возвращает (ок, юзернейм — возможно, найденный по кошельку)."""
    user = (user or "").lstrip("@")
    if not filters_active(f):
        return True, user
    if f["marks"] and row_mark(nft) not in f["marks"]:
        return False, user
    if f.get("upgraded") and not is_upgraded(nft):
        return False, user
    if f.get("gifts") and gift_name_of(nft) not in {norm_gift(g) for g in f["gifts"]}:
        return False, user
    if f.get("rating_max"):
        r = rating_of(nft)
        if r is None or r > f["rating_max"]:
            return False, user
    if f.get("black_only"):
        slug = slug_from_nft(nft)
        if not slug:
            return False, user
        if slug not in bd_cache:
            if time.time() - bd_failed.get(slug, 0) < 600:
                _unchecked(budget, nft)
                return False, user
            if budget is not None and budget.get("bd", 0) <= 0:
                _unchecked(budget, nft)
                return False, user
            if budget is not None:
                budget["bd"] = budget.get("bd", 0) - 1
            await asyncio.sleep(0.3)
        bd = await nft_backdrop(slug)
        if not bd:
            _unchecked(budget, nft)
        if not bd or bd.lower() not in BACKDROPS:
            return False, user
    if f["nft_min"] or f["nft_max"]:
        n = await asyncio.to_thread(seller_nft_count, user, addr)
        if f["nft_min"] and n < f["nft_min"]:
            return False, user
        if f["nft_max"] and n > f["nft_max"]:
            return False, user
    if (f["need_username"] or f["premium"] != "any") and not user and addr:
        if addr in wallet_cache or budget is None or budget["n"] > 0:
            if addr not in wallet_cache and budget is not None:
                budget["n"] -= 1
            names = await wallet_usernames(addr)
            user = names[0] if names else ""
    if f["need_username"] and not user:
        return False, user
    if f["premium"] != "any":
        if not user:
            return False, user
        if user.lower() not in prem_cache and budget is not None:
            if budget["n"] <= 0:
                _unchecked(budget, nft)
                return False, user
            budget["n"] -= 1
        val = await is_premium(user)
        if val is None:
            _unchecked(budget, nft)
        if val is None or (f["premium"] == "yes") != val:
            return False, user
    return True, user


PREM_LABEL = {"any": "любой", "yes": "только с Premium", "no": "только без Premium"}


def DAYS_LABEL(d: int) -> str:
    return "за всё время" if not d else ("за последние сутки" if d == 1 else f"за последние {d} дн.")


def RATING_LABEL(n: int) -> str:
    return "любой" if not n else ("только 1" if n == 1 else f"от 1 до {n}")


def gifts_label(f: dict, limit: int = 0) -> str:
    g = f.get("gifts") or []
    if not g:
        return "все"
    if limit and len(g) > limit:
        return ", ".join(g[:limit]) + f" и ещё {len(g) - limit}"
    return ", ".join(g) if limit else f"выбрано {len(g)}"


def filters_text(uid: int) -> str:
    f = get_filters(uid)
    nmin = f["nft_min"] or "—"
    nmax = f["nft_max"] or "∞"
    return (
        "🎛 <b>Фильтры по людям</b>\n"
        f"👑 Premium: {PREM_LABEL[f['premium']]}\n"
        f"🔗 Только с @юзернеймом: {'да' if f['need_username'] else 'нет'}\n"
        f"📦 Сколько NFT у продавца: от {nmin} до {nmax}\n"
        f"🖤 Только чёрные фоны: {'да' if f.get('black_only') else 'нет'}\n"
        f"⬆️ Только улучшенные подарки: {'да' if f.get('upgraded') else 'нет'}\n"
        f"🎁 Подарки: {gifts_label(f, 5)}\n"
        f"📅 За период: {DAYS_LABEL(f['days'])}\n"
        f"⭐ Рейтинг: {RATING_LABEL(f['rating_max'])}\n"
        f"🏷 Рейтинг (метка парсера): {' '.join(f['marks']) or 'любая'}\n"
        "\n"
        "Фильтры работают и в «Искать лоты», и в автоуведомлениях."
    )


def kb_filters(uid: int) -> Kb:
    f = get_filters(uid)
    rows = [
        [sbtn(f"🖤 Только чёрные фоны: {'да' if f.get('black_only') else 'нет'}", "flt:black",
              style="success" if f.get("black_only") else "primary")],
        [sbtn(f"👑 Premium: {PREM_LABEL[f['premium']]}", "flt:prem", style="primary")],
        [sbtn(f"⬆️ Только улучшенные: {'да' if f.get('upgraded') else 'нет'}", "flt:upg",
              style="success" if f.get("upgraded") else "primary")],
        [sbtn(f"🎁 Подарки: {gifts_label(f)}", "fg:l:1", style="primary")],
        [Btn(text=f"📅 {DAYS_LABEL(f['days'])}", callback_data="flt:days"),
         Btn(text=f"⭐ Рейтинг: {RATING_LABEL(f['rating_max'])}", callback_data="flt:rate")],
        [Btn(text=f"🔗 Только с @юзернеймом: {'да' if f['need_username'] else 'нет'}",
             callback_data="flt:user")],
        [Btn(text=f"📦 NFT от: {f['nft_min'] or '—'}", callback_data="flt:nmin"),
         Btn(text=f"📦 NFT до: {f['nft_max'] or '∞'}", callback_data="flt:nmax")],
    ]
    marks = known_marks()
    for m in f["marks"]:
        if m not in marks:
            marks.append(m)
    if marks:
        rows.append([Btn(text=f"{'✅' if m in f['marks'] else '⬜'} {m}", callback_data=f"flt:mark:{m}")
                     for m in marks[:6]])
    rows += [
        [sbtn("♻️ Сбросить фильтры", "flt:reset", style="danger")],
        [Btn(text="📤 Поделиться конфигом", callback_data="cfg:share"),
         Btn(text="📥 Конфиг от друга", callback_data="cfg:import")],
        [Btn(text="⬅️ Назад", callback_data="back")],
    ]
    return Kb(inline_keyboard=rows)


def _next(steps: list, cur: int) -> int:
    return steps[(steps.index(cur) + 1) % len(steps)] if cur in steps else steps[0]


def _access(c: CallbackQuery) -> bool:
    return has_access(c.from_user.id)


@dp.callback_query(F.data == "menu:new")
async def cb_menu_new(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await c.answer()
    await send_menu(c.message, c.from_user.id)


@dp.callback_query(F.data == "flt")
async def cb_flt(c: CallbackQuery, state: FSMContext):
    if not _access(c):
        return await c.answer("Нет доступа", show_alert=True)
    await state.clear()
    await show(c, filters_text(c.from_user.id), kb_filters(c.from_user.id))
    await c.answer()


@dp.callback_query(F.data.startswith("flt:"))
async def cb_flt_action(c: CallbackQuery):
    uid = c.from_user.id
    if not _access(c):
        return await c.answer("Нет доступа", show_alert=True)
    parts = c.data.split(":", 2)
    act = parts[1]
    f = get_filters(uid)
    if act == "prem":
        f["premium"] = {"any": "yes", "yes": "no", "no": "any"}[f["premium"]]
    elif act == "user":
        f["need_username"] = not f["need_username"]
    elif act == "black":
        f["black_only"] = not f.get("black_only", False)
    elif act == "upg":
        f["upgraded"] = not f.get("upgraded", False)
    elif act == "days":
        f["days"] = _next(DAYS_STEPS, f.get("days", 0))
    elif act == "rate":
        f["rating_max"] = _next(RATING_STEPS, f.get("rating_max", 0))
    elif act == "nmin":
        f["nft_min"] = _next(NFT_MIN_STEPS, f["nft_min"])
        if f["nft_max"] and f["nft_min"] > f["nft_max"]:
            f["nft_max"] = 0
    elif act == "nmax":
        f["nft_max"] = _next(NFT_MAX_STEPS, f["nft_max"])
        if f["nft_max"] and f["nft_min"] > f["nft_max"]:
            f["nft_min"] = 0
    elif act == "mark" and len(parts) == 3:
        m = parts[2]
        if m in f["marks"]:
            f["marks"].remove(m)
        else:
            f["marks"].append(m)
    elif act == "reset":
        f = dict(FILTER_DEFAULTS)
    if f != get_filters(uid):
        get_user(uid)["seen"] = []   # новые фильтры — ищем по всей таблице заново
    get_user(uid)["filters"] = f
    save_db()
    await show(c, filters_text(uid), kb_filters(uid))
    await c.answer()


def new_cfg_code() -> str:
    cfgs = db.setdefault("cfgs", {})
    while True:
        code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(6))
        if code not in cfgs:
            return code
    while True:
        code = "".join(random.choices(CODE_ALPHABET, k=6))
        if code not in cfgs:
            return code


@dp.callback_query(F.data == "cfg:share")
async def cb_cfg_share(c: CallbackQuery):
    uid = c.from_user.id
    if not _access(c):
        return await c.answer("Нет доступа", show_alert=True)
    data = {"filters": get_filters(uid), "ranges": list(get_user(uid)["ranges"])}
    cfgs = db.setdefault("cfgs", {})
    code = next((k for k, v in cfgs.items() if v.get("owner") == uid and v.get("data") == data), None)
    if not code:
        mine = sorted((k for k, v in cfgs.items() if v.get("owner") == uid), key=lambda k: cfgs[k].get("ts", 0))
        for old in mine[: max(0, len(mine) - MAX_CODES_PER_USER + 1)]:
            cfgs.pop(old, None)
        code = new_cfg_code()
        cfgs[code] = {"owner": uid, "data": data, "ts": int(time.time())}
        save_db()
    await c.answer()
    await c.message.answer(
        f"📤 <b>Конфиг сохранён</b>\nКод: <code>{code}</code>\n\n"
        "Отправь код другу: в боте он нажмёт «📥 Ввести конфиг от друга» и пришлёт этот код.\n\n"
        + filters_text(uid),
        reply_markup=with_menu(),
    )


@dp.callback_query(F.data == "cfg:import")
async def cb_cfg_import(c: CallbackQuery, state: FSMContext):
    if not _access(c):
        return await c.answer("Нет доступа", show_alert=True)
    await state.set_state(UserSt.cfgcode)
    await c.answer()
    await c.message.answer("📥 Пришли код конфига от друга (6 символов, буквы и цифры).\n"
                           "Чтобы отменить — нажми «Меню».", reply_markup=with_menu())


@dp.message(UserSt.cfgcode)
async def st_cfg_code(m: Message, state: FSMContext):
    uid = m.from_user.id
    if not has_access(uid):
        await state.clear()
        return await send_menu(m, uid)
    code = re.sub(r"[^A-Za-z0-9]", "", m.text or "").upper()
    entry = db.get("cfgs", {}).get(code)
    if not entry:
        return await m.answer("Такого кода нет. Проверь и отправь ещё раз.", reply_markup=with_menu())
    data = entry["data"]
    u = get_user(uid, m.from_user)
    f = dict(FILTER_DEFAULTS)
    f.update(data.get("filters", {}))
    f["marks"] = list(f.get("marks", []))
    f["gifts"] = list(f.get("gifts") or [])
    if f != get_filters(uid):
        u["seen"] = []
    u["filters"] = f
    if data.get("ranges"):
        u["ranges"] = list(data["ranges"])
    save_db()
    await state.clear()
    await m.answer("✅ Конфиг применён.\n\n" + filters_text(uid), reply_markup=kb_filters(uid))


# ---------------- просмотр страниц парсера и конфиги ----------------
PCFG_DEFAULTS = {
    "chat": "", "auto": False, "interval": 10, "max_pages": 60,
    "start_cmd": "/start", "menu_path": [],
    "db_switch": False,  # после каждого прохода по лотам переключать базу в парсере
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
            add_seller, f"bot:@{key}", r["username"], r["address"], r["nft"], r["price"], notified,
            msg_ts(msg),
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
    if m.from_user.id not in ADMIN_IDS:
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


# ======================================================================
# 🎁 БАЗА ПОДАРКОВ в админ-панели (копия интерфейса парсера)
#   Админ-панель -> «🎁 База подарков»:
#   • 12 страниц по 12 подарков с иконками (premium-эмодзи на кнопках)
#   • 🔎 Поиск по названию, 🌐 ВСЯ БАЗА
#   • список «[T] @username - Подарок #номер», по 7 на страницу
#   • «🙈 Скрыто ранее просмотренных» — уже показанные ники прячутся
# Иконки на кнопках работают, если у ВЛАДЕЛЬЦА бота есть Telegram Premium.
# /gemoji_auto — перезагрузить иконки, /gemoji Название 😀 — задать вручную.
# ======================================================================
from aiogram.exceptions import TelegramBadRequest

GDB_NAMES = [
    "Artisan Brick", "Astral Shard", "B Day Candle", "Berry Box", "Big Year", "Bling Binky",
    "Bonded Ring", "Bow Tie", "Bunny Muffin", "Candy Cane", "Chill Flame", "Clover Pin",
    "Cookie Heart", "Crystal Ball", "Cupid Charm", "Desk Calendar", "Diamond Ring", "Durovs Cap",
    "Durovs Glasses", "Easter Egg", "Electric Skull", "Eternal Candle", "Eternal Rose", "Evil Eye",
    "Faith Amulet", "Fine Pen", "Flying Broom", "Fresh Socks", "Gem Signet", "Genie Lamp",
    "Ginger Cookie", "Hanging Star", "Happy Brownie", "Heart Locket", "Heroic Helmet", "Hex Pot",
    "Hoarse Horse", "Holiday Drink", "Homemade Cake", "Honey Pot", "Hypno Lollipop", "Ice Cream",
    "Input Key", "Instant Ramen", "Ion Gem", "Ionic Dryer", "Jack In The Box", "Jelly Bunny",
    "Jester Hat", "Jingle Bells", "Jolly Chimp", "Joyful Bundle", "Khabibs Papakha", "Kissed Frog",
    "Liberty Figure", "Light Sword", "Lol Pop", "Loot Bag", "Love Candle", "Love Potion",
    "Low Rider", "Lucky Locket", "Lunar Snake", "Lush Bouquet", "Mad Pumpkin", "Magic Potion",
    "Mighty Arm", "Mini Oscar", "Mirage Lamp", "Money Pot", "Mood Pack", "Moon Pendant",
    "Mousse Cake", "Mystery Box", "Myth Mask", "Nail Bracelet", "Neko Helmet", "Party Sparkler",
    "Perfume Bottle", "Pet Snake", "Plush Pepe", "Pool Float", "Precious Peach", "Pretty Posy",
    "Rare Bird", "Record Player", "Resistance Dog", "Restless Jar", "Rocket", "Sakura Flower",
    "Santa Hat", "Scared Cat", "Sharp Tongue", "Signet Ring", "Skull Flower", "Sky Stilettos",
    "Sleigh Bell", "Snake Box", "Snoop Cigar", "Snoop Dogg", "Snow Globe", "Snow Mittens",
    "Snowflake", "Space Helmet", "Spiced Wine", "Spring Basket", "Spy Agaric", "Star Notepad",
    "Stellar Rocket", "Strawberry Box", "Street Sign", "Surge Board", "Swag Bag", "Swiss Watch",
    "Tama Gadget", "Teddy Bear", "Timeless Book", "Tiny Sword", "Top Hat", "Toxic Potion",
    "Toy Bear", "Trapped Heart", "Trophy", "U F C Strike", "Umbrella", "Valentine Box",
    "Vice Cream", "Victory Medal", "Vintage Cigar", "Voodoo Doll", "Westside Sign", "Whip Cupcake",
    "Winter Wreath", "Witch Hat", "Wizard Hat", "Wooden Heart", "Wrestling Belt", "Xmas Stocking",
    "Zodiac Sign",
]
GDB_PER_PAGE = 12
_icons = {"on": True}


def gemoji_map() -> dict:
    return db.setdefault("gift_emoji", {})


async def refresh_gift_emoji(force: bool = False) -> int:
    """Подбирает custom-emoji id иконок подарков через аккаунт-сканер."""
    m, found = gemoji_map(), 0
    miss = db.setdefault("gift_emoji_miss", [])
    if force:
        miss.clear()
    try:   # 1) обычные подарки: название -> стикер
        res = await tg(GetStarGiftsRequest(hash=0))
        for g in getattr(res, "gifts", None) or []:
            title = (getattr(g, "title", "") or "").strip().lower()
            st = getattr(g, "sticker", None)
            if title and st is not None and title not in m:
                m[title] = st.id
                found += 1
    except Exception as e:
        logging.warning("gift emoji (list): %s", e)
    model_cls = getattr(tl, "StarGiftAttributeModel", None)
    if GetUniqueStarGiftRequest and model_cls:   # 2) остальные — модель первого экземпляра
        for name in GDB_NAMES:
            key = name.lower()
            if key in m or key in miss:
                continue
            slug = re.sub(r"[^A-Za-z0-9]", "", name) + "-1"
            try:
                r = await tg(GetUniqueStarGiftRequest(slug=slug))
                attrs = getattr(r.gift, "attributes", None) or []
                doc = next((a.document for a in attrs if isinstance(a, model_cls)), None)
                if doc is not None:
                    m[key] = doc.id
                    found += 1
                else:
                    miss.append(key)
            except FloodWaitError as e:
                await asyncio.sleep(min(e.seconds, 30))
            except Exception:
                miss.append(key)
            await asyncio.sleep(0.4)
    save_db()
    return found


async def gift_emoji_loop():
    await asyncio.sleep(5)
    while True:
        try:
            n = await refresh_gift_emoji()
            logging.info("gift emoji: +%s, всего %s", n, len(gemoji_map()))
        except Exception:
            logging.exception("gift emoji loop")
        await asyncio.sleep(24 * 3600)


def gbtn(text: str, cb: str, icon=None, style: str | None = None, icons: bool = True):
    kw = {"text": text, "callback_data": cb}
    if icon and icons and _icons["on"]:
        kw["icon_custom_emoji_id"] = str(icon)
    if style:
        kw["style"] = style
    try:
        return Btn(**kw)
    except Exception:
        return Btn(text=text, callback_data=cb)


def gdb_pages() -> int:
    return (len(GDB_NAMES) + GDB_PER_PAGE - 1) // GDB_PER_PAGE


async def gdb_send(c: CallbackQuery, text: str, build, new: bool = False):
    """Отправка/правка с иконками; если Telegram их не принял — повтор без иконок."""
    variants = (True, False) if _icons["on"] else (False,)
    for icons in variants:
        kb = build(icons)
        try:
            if new:
                return await c.message.answer(text, reply_markup=kb)
            return await c.message.edit_text(text, reply_markup=kb)
        except TelegramBadRequest as e:
            s = str(e).lower()
            if "not modified" in s:
                return None
            if icons and any(w in s for w in ("emoji", "icon", "button")):
                _icons["on"] = False
                logging.warning("иконки кнопок отклонены: %s", e)
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        "⚠️ Telegram не принял иконки на кнопках "
                        f"(<code>{html.escape(str(e))[:200]}</code>).\n"
                        "Нужен Premium у владельца бота. Работаю без иконок; "
                        "/gemoji_auto — попробовать снова.")
                except Exception:
                    pass
                continue
            if not new:
                return await c.message.answer(text, reply_markup=build(False))
            raise


GFT_PER_PAGE = 12
_gq: dict = {}     # uid -> текущий поисковый запрос в списке подарков


def gft_names(query: str | None) -> list | None:
    return None if not query else [n for n in GDB_NAMES if query in n.lower()]


def gft_text(uid: int, names: list | None = None) -> str:
    f = get_filters(uid)
    n = len(f["gifts"])
    head = "🎁 <b>Какие подарки искать</b>\n"
    head += f"Выбрано: {n}" if n else "Ничего не выбрано — ищу <b>все</b> подарки"
    head += "\n<i>Нажимай на подарки, чтобы включить или выключить.</i>"
    if names is not None:
        head += f"\n\n🔎 Найдено: {len(names)}" + (f" (показаны первые {GFT_PER_PAGE})"
                                                    if len(names) > GFT_PER_PAGE else "")
    return head


def gft_kb(uid: int, page: int, icons: bool = True, names: list | None = None) -> Kb:
    sel = {g.lower() for g in get_filters(uid)["gifts"]}
    em = gemoji_map()
    rows = [[gbtn("🔎 Поиск по названию", "fg:s", icons=False)]]
    if sel:
        rows.append([gbtn("🌐 Искать все подарки (сбросить выбор)", "fg:all", icons=False)])
    if names is None:
        total = max(1, (len(GDB_NAMES) + GFT_PER_PAGE - 1) // GFT_PER_PAGE)
        page = min(max(page, 1), total)
        idxs = list(range((page - 1) * GFT_PER_PAGE, min(page * GFT_PER_PAGE, len(GDB_NAMES))))
        ctx = str(page)
    else:
        idxs = [GDB_NAMES.index(n) for n in names[:GFT_PER_PAGE]]
        ctx = "s"
    for k in range(0, len(idxs), 2):
        rows.append([
            gbtn(f"{'✅' if GDB_NAMES[i].lower() in sel else '⬜'} {GDB_NAMES[i]}",
                 f"fg:t:{i}:{ctx}", em.get(GDB_NAMES[i].lower()), icons=icons)
            for i in idxs[k:k + 2]
        ])
    if names is None:
        prev_p = page - 1 if page > 1 else total
        next_p = page + 1 if page < total else 1
        rows.append([
            gbtn("◀️", f"fg:l:{prev_p}", icons=False),
            gbtn(f"{page} / {total}", "fg:noop", icons=False),
            gbtn("▶️", f"fg:l:{next_p}", icons=False),
        ])
    else:
        rows.append([gbtn("📋 Весь список", "fg:l:1", icons=False)])
    rows.append([gbtn("⬅️ К фильтрам", "flt", icons=False)])
    return Kb(inline_keyboard=rows)


def gft_save(uid: int, f: dict) -> None:
    if f != get_filters(uid):
        get_user(uid)["seen"] = []   # новые фильтры — ищем по всей таблице заново
    get_user(uid)["filters"] = f
    save_db()


async def gft_render(c: CallbackQuery, page: int, query: str | None = None):
    uid = c.from_user.id
    names = gft_names(query)
    await gdb_send(c, gft_text(uid, names), lambda ic: gft_kb(uid, page, ic, names))


@dp.callback_query(F.data.startswith("fg:"))
async def cb_gft(c: CallbackQuery, state: FSMContext):
    uid = c.from_user.id
    if not _access(c):
        return await c.answer("Нет доступа", show_alert=True)
    p = c.data.split(":")
    act = p[1]
    if act == "noop":
        return await c.answer()
    await c.answer()
    if act == "l":
        _gq.pop(uid, None)
        await state.clear()
        return await gft_render(c, int(p[2]))
    if act == "s":
        await state.set_state(UserSt.gsearch)
        return await c.message.answer(
            "🔎 Введи название подарка (можно часть, например <code>bunny</code>):",
            reply_markup=Kb(inline_keyboard=[[Btn(text="⬅️ К подаркам", callback_data="fg:l:1")]]))
    f = get_filters(uid)
    if act == "all":
        f["gifts"] = []
        gft_save(uid, f)
        _gq.pop(uid, None)
        return await gft_render(c, 1)
    if act == "t" and len(p) == 4 and p[2].isdigit() and int(p[2]) < len(GDB_NAMES):
        name = GDB_NAMES[int(p[2])]
        have = {g.lower(): g for g in f["gifts"]}
        if name.lower() in have:
            f["gifts"].remove(have[name.lower()])
        else:
            f["gifts"].append(name)
        gft_save(uid, f)
        if p[3] == "s" and _gq.get(uid):
            return await gft_render(c, 1, _gq[uid])
        return await gft_render(c, int(p[3]) if p[3].isdigit() else 1)


@dp.message(UserSt.gsearch)
async def st_gft_search(m: Message, state: FSMContext):
    uid = m.from_user.id
    if not has_access(uid):
        await state.clear()
        return await send_menu(m, uid)
    q = (m.text or "").strip().lower()
    await state.clear()
    if not q:
        return await m.answer("Пустой запрос.")
    names = gft_names(q)
    back = Kb(inline_keyboard=[[Btn(text="📋 Весь список", callback_data="fg:l:1")]])
    if not names:
        return await m.answer(f"Подарок «{html.escape(q)}» не найден.", reply_markup=back)
    _gq[uid] = q
    try:
        await m.answer(gft_text(uid, names), reply_markup=gft_kb(uid, 1, _icons["on"], names))
    except TelegramBadRequest:
        await m.answer(gft_text(uid, names), reply_markup=gft_kb(uid, 1, False, names))


@dp.message(Command("gemoji"))
async def cmd_gemoji(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    text = m.text or ""
    ents = [e for e in (m.entities or []) if e.type == "custom_emoji"]
    arg = text.split(maxsplit=1)[1] if len(text.split(maxsplit=1)) > 1 else ""
    if not ents or not arg:
        return await m.answer(
            "Задать иконку вручную (нужен Premium):\n"
            "<code>/gemoji Bunny Muffin</code> + premium-эмодзи в этом же сообщении.\n"
            "/gemoji_auto — подобрать иконки автоматически.")
    for e in ents:
        arg = arg.replace(e.extract_from(text), "")
    name = arg.strip()
    real = next((n for n in GDB_NAMES if n.lower() == name.lower()), None)
    if not real:
        return await m.answer(f"Нет такого подарка в списке: «{html.escape(name)}».")
    gemoji_map()[real.lower()] = ents[0].custom_emoji_id
    save_db()
    await m.answer(f"✅ Иконка для {html.escape(real)} сохранена.")


@dp.message(Command("gemoji_auto"))
async def cmd_gemoji_auto(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    _icons["on"] = True
    st = await m.answer("⏳ Подбираю иконки подарков…")
    n = await refresh_gift_emoji(force=True)
    await st.edit_text(f"✅ Найдено новых иконок: {n}. Всего: {len(gemoji_map())} из {len(GDB_NAMES)}.")




# ---------------- ➕ принять человека на срок ----------------
DAYS_BY_ACTION = {"d1": 1, "d7": 7, "30": 30, "ok": 0}
DUR_NAMES = {1: "на день", 7: "на 7 дней", 30: "на месяц", 0: "навсегда"}


def kb_durations(uid: int) -> Kb:
    return Kb(inline_keyboard=[
        [Btn(text="📅 На день", callback_data=f"gv:{uid}:1"),
         Btn(text="📅 7 дней", callback_data=f"gv:{uid}:7")],
        [Btn(text="📅 Месяц", callback_data=f"gv:{uid}:30"),
         Btn(text="♾ Навсегда", callback_data=f"gv:{uid}:0")],
        [Btn(text="⬅️ Назад", callback_data="adm")],
    ])


@dp.callback_query(F.data == "adm:give")
async def cb_adm_give(c: CallbackQuery, state: FSMContext):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    await state.set_state(AdminSt.give_user)
    await c.message.answer(
        "➕ Кого принять? Отправь <b>ID</b> или <b>@username</b>.\n"
        "Можно переслать любое сообщение этого человека.")
    await c.answer()


@dp.message(AdminSt.give_user)
async def st_give_user(m: Message, state: FSMContext):
    if m.from_user.id not in ADMIN_IDS:
        return
    uid, label = None, ""
    fwd = getattr(m, "forward_origin", None)
    if fwd is not None and getattr(fwd, "sender_user", None):
        uid = fwd.sender_user.id
        label = fwd.sender_user.full_name
    else:
        t = (m.text or "").strip()
        if re.fullmatch(r"\d{5,15}", t):
            uid = int(t)
        else:
            name = t.lstrip("@").lower()
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", name):
                for k, u in db["users"].items():
                    if (u.get("username") or "").lower() == name:
                        uid = int(k)
                        break
                if uid is None:
                    try:
                        ent = await tg.get_entity(name)
                        uid = ent.id
                    except Exception:
                        uid = None
    if uid is None:
        return await m.answer("Не нашёл такого человека. Пришли числовой ID, @username "
                              "(он должен был запускать бота) или перешли его сообщение.")
    await state.clear()
    u = db["users"].get(str(uid), {})
    who = label or (f"@{u['username']}" if u.get("username") else u.get("name") or "")
    await m.answer(
        f"👤 <code>{uid}</code> {html.escape(who)}\nСейчас: {fmt_expiry(uid)}\n\nНа какой срок принять?",
        reply_markup=kb_durations(uid))


@dp.callback_query(F.data.startswith("gv:"))
async def cb_give(c: CallbackQuery):
    if not admin_only(c):
        return await c.answer("Нет доступа", show_alert=True)
    _, uid_s, days_s = c.data.split(":")
    uid, days = int(uid_s), int(days_s)
    grant(uid, days, "выдан админом")
    await c.message.edit_text(
        f"✅ <code>{uid}</code> принят {DUR_NAMES.get(days, '')}.\nДоступ: {fmt_expiry(uid)}",
        reply_markup=Kb(inline_keyboard=[
            [Btn(text="➕ Принять ещё", callback_data="adm:give")],
            [Btn(text="⬅️ Админ-панель", callback_data="adm")],
        ]))
    try:
        await bot.send_message(uid, f"✅ Тебе выдан доступ: {fmt_expiry(uid)}\nЖми /start")
    except Exception:
        await c.message.answer("⚠️ Доступ выдан, но человек ещё не запускал бота — уведомление не дошло.")
    await c.answer()



# ---------------- экраны меню (как в образце) ----------------
async def _bot_username() -> str:
    if not _me["username"]:
        _me["username"] = (await bot.get_me()).username or ""
    return _me["username"]


@dp.callback_query(F.data == "ref")
async def cb_ref(c: CallbackQuery):
    uid = c.from_user.id
    link = f"https://t.me/{await _bot_username()}?start=ref_{uid}"
    n = get_user(uid).get("invited", 0)
    bonus = f"\nЗа каждого друга: <b>+{REF_BONUS_DAYS} дн.</b> доступа." if REF_BONUS_DAYS else ""
    await show(c, "👥 <b>Пригласить друга</b>\n\n"
                  f"<blockquote>Твоя ссылка:\n{link}</blockquote>\n\n"
                  f"Приглашено: <b>{n}</b>{bonus}", Kb(inline_keyboard=[
        [sbtn("📤 Поделиться", url="https://t.me/share/url?url=" + quote(link)
              + "&text=" + quote("Трекер NFT-подарков"), style="success")],
        [BACK_MENU],
    ]))
    await c.answer()


@dp.callback_query(F.data == "svc")
async def cb_svc(c: CallbackQuery):
    await show(c, "✨ <b>Услуги</b>\n\n<blockquote>Реклама, индивидуальные заказы и вопросы по оплате — "
                  "пиши владельцу.</blockquote>", Kb(inline_keyboard=[
        [sbtn("💬 Написать владельцу", url=f"https://t.me/{OWNER_USERNAME}", style="primary")],
        [BACK_MENU],
    ]))
    await c.answer()


@dp.callback_query(F.data == "lots")
async def cb_lots(c: CallbackQuery):
    u = get_user(c.from_user.id)
    log = u.get("lots_log", [])
    lines = []
    for i, (user, nft, _ts) in enumerate(reversed(log[-10:]), 1):
        who = f"@{html.escape(user)}" if user else "—"
        lines.append(f"{i}. {who} — {html.escape(nft or '—')}")
    await show(c, "❓ <b>Мои Лоты</b>\n\n"
                  f"<blockquote>📈 Забрано лотов: {u.get('lots_n', 0)}</blockquote>\n\n"
                  + ("\n".join(lines) if lines else "Пока пусто — лоты появятся, когда трекер что-то пришлёт."),
               Kb(inline_keyboard=[[sbtn("🔎 Искать лоты", "search", style="success")], [BACK_MENU]]))
    await c.answer()


def settings_text(uid: int) -> str:
    tpl = get_user(uid).get("template")
    tail = (f"Шаблон продавцу:\n<code>{html.escape(tpl)}</code>" if tpl
            else "Шаблон продавцу пока не задан.")
    return ("⚙️ <b>Настройки</b>\n\n<blockquote>Настрой VIP-фильтр и шаблон сообщения продавцу.\n"
            f"{tail}</blockquote>")


def kb_settings() -> Kb:
    return Kb(inline_keyboard=[
        [sbtn("👑 VIP-фильтр — ранний доступ", "flt", style="primary")],
        [sbtn("📝 Шаблон продавцу", "tpl", style="primary")],
        [BACK_MENU],
    ])


@dp.callback_query(F.data == "set")
async def cb_set(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(c, settings_text(c.from_user.id), kb_settings())
    await c.answer()


@dp.callback_query(F.data == "tpl")
async def cb_tpl(c: CallbackQuery, state: FSMContext):
    await state.set_state(UserSt.template)
    await show(c, "📝 <b>Шаблон продавцу</b>\n\n<blockquote>Отправь текст сообщения, которое будет подставляться, "
                  "когда ты жмёшь «✉️ Написать» под лотом.\n"
                  "Можно использовать <code>{nft}</code> (подарок) и <code>{user}</code> (ник продавца).\n"
                  "Пример: <code>Привет! Продаёшь {nft}? Беру сразу.</code></blockquote>",
               Kb(inline_keyboard=[
                   [sbtn("🗑 Удалить шаблон", "tpl:del", style="danger")],
                   [sbtn("⬅️ Настройки", "set", style="primary")],
               ]))
    await c.answer()


@dp.callback_query(F.data == "tpl:del")
async def cb_tpl_del(c: CallbackQuery, state: FSMContext):
    await state.clear()
    get_user(c.from_user.id).pop("template", None)
    save_db()
    await show(c, settings_text(c.from_user.id), kb_settings())
    await c.answer("Шаблон удалён")


@dp.message(UserSt.template)
async def st_template(m: Message, state: FSMContext):
    t = (m.text or "").strip()
    if not t or len(t) > 500:
        return await m.answer("Нужен текст до 500 символов.")
    await state.clear()
    get_user(m.from_user.id)["template"] = t
    save_db()
    await m.answer("✅ Шаблон сохранён.\n\n" + settings_text(m.from_user.id), reply_markup=kb_settings())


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


OLD_SOURCES = {"giftparseragent"}


def migrate_source():
    """Убираем прежний парсер из сохранённых настроек, чтобы остался только новый."""
    db["sources"] = [x for x in db.get("sources", []) if x.lstrip("@").lower() not in OLD_SOURCES]
    pc = db.get("pcfg")
    if pc and str(pc.get("chat", "")).lstrip("@").lower() in OLD_SOURCES:
        pc.update(chat="", menu_path=[], db_path=[], db_switch=False)
    for k in list(db.get("source_state", {})):
        if k.lower() in OLD_SOURCES:
            db["source_state"].pop(k, None)
    save_db()


async def main():
    print("▶ Запуск… Python", sys.version.split()[0])
    if not BOT_TOKEN or not API_ID or not API_HASH:
        raise SystemExit("Задай BOT_TOKEN, API_ID, API_HASH.")
    await start_health_server()
    load_db()
    migrate_source()
    init_sellers_db()
    authorized = await ensure_login()
    me = await bot.get_me()
    _me["username"] = me.username or ""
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
