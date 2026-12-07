"""CHAT FIGHT style bot: group me sabse zyada chat karne wale ka leaderboard.
Single file: requirements.txt ya railway.json ki zaroorat nahi. Sirf `python bot.py`."""
import importlib
import importlib.util
import subprocess
import sys


def _bootstrap():
    """Libraries missing ho to khud install kar leta hai (Railway par requirements.txt nahi chahiye)."""
    need = []
    if importlib.util.find_spec("telegram") is None or importlib.util.find_spec("apscheduler") is None:
        need.append("python-telegram-bot[job-queue]>=21.0")
    if importlib.util.find_spec("tzdata") is None:
        need.append("tzdata")
    if importlib.util.find_spec("PIL") is None:
        need.append("Pillow>=10.1")
    if not need:
        return
    print("Installing:", ", ".join(need), flush=True)
    if importlib.util.find_spec("pip") is None:
        subprocess.call([sys.executable, "-m", "ensurepip", "--upgrade"])
    base = [sys.executable, "-m", "pip", "install", "-q", "--no-input", *need]
    for extra in ([], ["--break-system-packages"]):
        if subprocess.call(base + extra) == 0:
            break
    else:
        raise SystemExit("Libraries install nahi ho paayi: " + ", ".join(need))
    importlib.invalidate_caches()


_bootstrap()

import asyncio
import html
import io
import logging
import os
import sqlite3
import threading
import unicodedata
from collections import defaultdict
from datetime import date, datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo

from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Update
from telegram.constants import ChatMemberStatus, ChatType, ParseMode
from telegram.error import BadRequest, Forbidden, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)


LOW, HIGH = "0000-00-00", "9999-99-99"


class DB:
    """Message counts per group/user/day. Writes are buffered and flushed in batches."""

    def __init__(self, path):
        folder = os.path.dirname(path)
        if folder:
            os.makedirs(folder, exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.buf = defaultdict(int)
        self.names = {}
        self.chats = {}
        with self.lock:
            self.conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS counts(
                    chat_id INTEGER, user_id INTEGER, day TEXT, cnt INTEGER,
                    PRIMARY KEY(chat_id, user_id, day));
                CREATE TABLE IF NOT EXISTS users(
                    user_id INTEGER PRIMARY KEY, name TEXT, username TEXT);
                CREATE TABLE IF NOT EXISTS chats(
                    chat_id INTEGER PRIMARY KEY, title TEXT, daily INTEGER DEFAULT 1);
                CREATE INDEX IF NOT EXISTS idx_counts_day ON counts(day);
                """
            )

    def add(self, chat_id, user_id, day, name, username, title):
        with self.lock:
            self.buf[(chat_id, user_id, day)] += 1
            self.names[user_id] = (name or "User", username)
            self.chats[chat_id] = title or ""

    def flush(self):
        with self.lock:
            if not self.buf and not self.names and not self.chats:
                return
            rows = [(c, u, d, n) for (c, u, d), n in self.buf.items()]
            users = [(u, n, un) for u, (n, un) in self.names.items()]
            chats = [(c, t) for c, t in self.chats.items()]
            self.conn.executemany(
                "INSERT INTO counts VALUES(?,?,?,?) "
                "ON CONFLICT(chat_id,user_id,day) DO UPDATE SET cnt=cnt+excluded.cnt",
                rows,
            )
            self.conn.executemany(
                "INSERT INTO users VALUES(?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET name=excluded.name, username=excluded.username",
                users,
            )
            self.conn.executemany(
                "INSERT INTO chats(chat_id,title) VALUES(?,?) "
                "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title",
                chats,
            )
            self.conn.commit()
            self.buf.clear()
            self.names.clear()
            self.chats.clear()

    def top(self, chat_id, lo=LOW, hi=HIGH, limit=10):
        self.flush()
        with self.lock:
            return self.conn.execute(
                "SELECT c.user_id, COALESCE(u.name,'User'), u.username, SUM(c.cnt) t "
                "FROM counts c LEFT JOIN users u ON u.user_id=c.user_id "
                "WHERE c.chat_id=? AND c.day>=? AND c.day<=? "
                "GROUP BY c.user_id ORDER BY t DESC LIMIT ?",
                (chat_id, lo, hi, limit),
            ).fetchall()

    def total(self, chat_id, lo=LOW, hi=HIGH):
        self.flush()
        with self.lock:
            r = self.conn.execute(
                "SELECT COALESCE(SUM(cnt),0) FROM counts WHERE chat_id=? AND day>=? AND day<=?",
                (chat_id, lo, hi),
            ).fetchone()
        return r[0]

    def user_stat(self, chat_id, user_id, lo=LOW, hi=HIGH):
        """Returns (messages, rank) for one user. rank is None if no messages."""
        self.flush()
        with self.lock:
            mine = self.conn.execute(
                "SELECT COALESCE(SUM(cnt),0) FROM counts "
                "WHERE chat_id=? AND user_id=? AND day>=? AND day<=?",
                (chat_id, user_id, lo, hi),
            ).fetchone()[0]
            if not mine:
                return 0, None
            ahead = self.conn.execute(
                "SELECT COUNT(*) FROM (SELECT SUM(cnt) t FROM counts "
                "WHERE chat_id=? AND day>=? AND day<=? GROUP BY user_id) WHERE t>?",
                (chat_id, lo, hi, mine),
            ).fetchone()[0]
        return mine, ahead + 1

    def streak(self, chat_id, user_id, today_date):
        """Kitne din lagataar (aaj ya kal tak) is user ne group me message kiya."""
        self.flush()
        with self.lock:
            days = {
                r[0]
                for r in self.conn.execute(
                    "SELECT DISTINCT day FROM counts WHERE chat_id=? AND user_id=? "
                    "ORDER BY day DESC LIMIT 400",
                    (chat_id, user_id),
                )
            }
        cur = today_date
        if str(cur) not in days:
            cur = today_date - timedelta(days=1)
        n = 0
        while str(cur) in days:
            n += 1
            cur -= timedelta(days=1)
        return n

    def set_daily(self, chat_id, flag):
        self.flush()
        with self.lock:
            self.conn.execute(
                "INSERT INTO chats(chat_id,title,daily) VALUES(?,?,?) "
                "ON CONFLICT(chat_id) DO UPDATE SET daily=excluded.daily",
                (chat_id, "", 1 if flag else 0),
            )
            self.conn.commit()

    def get_daily(self, chat_id):
        self.flush()
        with self.lock:
            r = self.conn.execute(
                "SELECT daily FROM chats WHERE chat_id=?", (chat_id,)
            ).fetchone()
        return True if r is None else bool(r[0])

    def daily_chats(self, day):
        self.flush()
        with self.lock:
            return [
                r[0]
                for r in self.conn.execute(
                    "SELECT DISTINCT c.chat_id FROM counts c "
                    "LEFT JOIN chats h ON h.chat_id=c.chat_id "
                    "WHERE c.day=? AND COALESCE(h.daily,1)=1",
                    (day,),
                ).fetchall()
            ]

    def stats(self):
        self.flush()
        with self.lock:
            g = self.conn.execute("SELECT COUNT(DISTINCT chat_id) FROM counts").fetchone()[0]
            u = self.conn.execute("SELECT COUNT(DISTINCT user_id) FROM counts").fetchone()[0]
            m = self.conn.execute("SELECT COALESCE(SUM(cnt),0) FROM counts").fetchone()[0]
        return g, u, m


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("chatfight")

# ============ CONFIG: sab kuch yahin likha hai, Railway Variables ki zaroorat nahi ============
BOT_TOKEN = "9278647061:AAFrIQ3ikKcVGnPuWHZ358nOVgyP3xoYl00"
ADMIN_IDS_TEXT = "6363076072"      # owner Telegram IDs, comma se alag
TIMEZONE = "Asia/Kolkata"          # din ka reset is time zone se hota hai
BOT_NAME = "CHAT FIGHT"
SUPPORT_URL = "https://t.me/Siku_Verse"   # Join Group button
OWNER_USERNAME = "invisible_frag"          # Owner button (bina @ ke)
START_IMAGE = ""                           # khali = bot ki apni profile photo; ya photo ka link
# =================================================================================

# Variables daalo to ye upar ki values ko override kar dete hain (optional).
TOKEN = (os.getenv("BOT_TOKEN") or BOT_TOKEN).strip()
if not TOKEN:
    raise SystemExit("BOT_TOKEN khali hai. bot.py ke upar CONFIG me token likho.")

TZ = ZoneInfo(os.getenv("TIMEZONE") or TIMEZONE)
# Railway Volume ko /data pe mount karoge to data redeploy ke baad bhi bacha rahega.
DATA_DIR = os.getenv("DATA_DIR") or ("/data" if os.path.isdir("/data") else ".")
OWNER_IDS = {
    int(x)
    for x in (os.getenv("ADMIN_IDS") or ADMIN_IDS_TEXT).replace(" ", "").split(",")
    if x.isdigit()
}
BOT_NAME = os.getenv("BOT_NAME") or BOT_NAME

db = DB(os.path.join(DATA_DIR, "chatfight.db"))

MEDALS = ["🥇", "🥈", "🥉"]
TITLES = {"today": "Today", "week": "Last 7 days", "all": "Overall"}
GROUPS = (ChatType.GROUP, ChatType.SUPERGROUP)


def today():
    return datetime.now(TZ).date()


def bounds(period):
    d = today()
    if period == "today":
        return str(d), str(d)
    if period == "week":
        return str(d - timedelta(days=6)), str(d)
    return LOW, HIGH


def fmt(n):
    return f"{n:,}".replace(",", ".")


def short(name, limit=14):
    name = " ".join((name or "User").split())
    return name if len(name) <= limit else name[: limit - 1].rstrip() + "..."


# ---------------- LEADERBOARD IMAGE ----------------
def _font(size):
    from PIL import ImageFont

    try:
        return ImageFont.load_default(size=size)  # Pillow >= 10.1 (built-in scalable font)
    except TypeError:
        pass
    for path in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
    ):
        try:
            return ImageFont.truetype(path, size)
        except OSError:
            continue
    return ImageFont.load_default()


def clean_label(name, username, user_id, limit=11):
    """Image ke liye plain naam: fancy letters ko normal banata hai, emoji/symbols hata deta hai."""
    txt = unicodedata.normalize("NFKD", name or "").encode("ascii", "ignore").decode()
    txt = " ".join("".join(c for c in txt if c.isalnum() or c in " _.-").split())
    if len(txt) < 2:
        txt = username or f"User{str(user_id)[-4:]}"
    return txt if len(txt) <= limit else txt[: limit - 1].rstrip() + "..."


def _canvas(S):
    """Dark red themed background with decorative rings and a rounded panel."""
    from PIL import Image, ImageDraw

    W, H = 1280, 720

    def sc(v):
        return int(v * S)

    bg = Image.new("RGBA", (sc(W), sc(H)), (24, 3, 8, 255))
    deco = Image.new("RGBA", bg.size, (0, 0, 0, 0))
    dd = ImageDraw.Draw(deco)
    for cx, cy, r, w in ((95, 60, 150, 36), (1240, 300, 140, 32), (1090, 650, 210, 40), (40, 470, 120, 30), (640, 760, 170, 30)):
        dd.ellipse((sc(cx - r), sc(cy - r), sc(cx + r), sc(cy + r)), outline=(176, 44, 58, 255), width=sc(w))
    bg = Image.alpha_composite(bg, deco)
    panel = Image.new("RGBA", bg.size, (0, 0, 0, 0))
    pd = ImageDraw.Draw(panel)
    pd.rounded_rectangle((sc(52), sc(128), sc(1228), sc(676)), radius=sc(30), fill=(20, 2, 6, 228), outline=(128, 26, 38, 255), width=sc(4))
    img = Image.alpha_composite(bg, panel)
    return img, ImageDraw.Draw(img), sc


def render_board(rows):
    """rows: [(user_id, name, username, count)] -> PNG bytes (dark red bar chart)."""
    from PIL import Image, ImageDraw

    S = 2  # supersampling for smooth edges
    W, H = 1280, 720
    img, d, sc = _canvas(S)

    title_font = _font(sc(66))
    title = "LEADERBOARD"
    tb = d.textbbox((0, 0), title, font=title_font, stroke_width=sc(2))
    d.text(((sc(W) - (tb[2] - tb[0])) / 2, sc(34)), title, font=title_font, fill="white", stroke_width=sc(2), stroke_fill="white")

    label_font, num_font = _font(sc(21)), _font(sc(21))
    rows = rows[:10]
    if not rows:
        msg_font = _font(sc(34))
        msg = "No messages yet"
        mb = d.textbbox((0, 0), msg, font=msg_font)
        d.text(((sc(W) - (mb[2] - mb[0])) / 2, sc(380)), msg, font=msg_font, fill=(230, 150, 158))
    else:
        top = max(r[3] for r in rows)
        x0, x1 = 322, 1190
        pitch, bar_h, y = 49, 36, 152
        for uid, name, uname, n in rows:
            label = clean_label(name, uname, uid)
            lb = d.textbbox((0, 0), label, font=label_font, stroke_width=1)
            d.text((sc(84), sc(y + bar_h / 2) - (lb[1] + lb[3]) / 2), label, font=label_font, fill="white", stroke_width=1, stroke_fill="white")
            width = max(86, int((x1 - x0) * n / top))
            d.rounded_rectangle((sc(x0), sc(y), sc(x0 + width), sc(y + bar_h)), radius=sc(bar_h / 2), fill=(201, 78, 90, 255))
            num = str(n)
            nb = d.textbbox((0, 0), num, font=num_font, stroke_width=1)
            d.text((sc(x0 + width / 2) - (nb[2] - nb[0]) / 2, sc(y + bar_h / 2) - (nb[1] + nb[3]) / 2), num, font=num_font, fill="white", stroke_width=1, stroke_fill="white")
            y += pitch

    # small chat-bubble logo, bottom right
    lx, ly = 1138, 612
    d.rounded_rectangle((sc(lx), sc(ly), sc(lx + 54), sc(ly + 40)), radius=sc(12), fill="white")
    d.polygon([(sc(lx + 10), sc(ly + 36)), (sc(lx + 8), sc(ly + 52)), (sc(lx + 26), sc(ly + 38))], fill="white")
    d.line((sc(lx + 17), sc(ly + 11), sc(lx + 37), sc(ly + 29)), fill=(150, 30, 42), width=sc(5))
    d.line((sc(lx + 37), sc(ly + 11), sc(lx + 17), sc(ly + 29)), fill=(150, 30, 42), width=sc(5))

    out = img.convert("RGB").resize((W, H), Image.LANCZOS)
    buf = io.BytesIO()
    out.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def render_banner():
    """Welcome photo (jab bot ki profile photo na mile)."""
    from PIL import Image

    S = 2
    img, d, sc = _canvas(S)
    W, H = 1280, 720
    big, small = _font(sc(130)), _font(sc(40))
    title = BOT_NAME.upper()
    tb = d.textbbox((0, 0), title, font=big, stroke_width=sc(3))
    d.text(((sc(W) - (tb[2] - tb[0])) / 2, sc(250)), title, font=big, fill="white", stroke_width=sc(3), stroke_fill="white")
    sub = "Who talks the most?"
    sb = d.textbbox((0, 0), sub, font=small)
    d.text(((sc(W) - (sb[2] - sb[0])) / 2, sc(430)), sub, font=small, fill=(230, 150, 158))
    out = img.convert("RGB").resize((W, H), Image.LANCZOS)
    buf = io.BytesIO()
    out.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def board_caption(chat_id, period):
    lo, hi = bounds(period)
    rows = db.top(chat_id, lo, hi, 10)
    total = db.total(chat_id, lo, hi)
    lines = ["📈 <b>LEADERBOARD</b>"]
    if not rows:
        lines.append("Abhi koi message nahi. Chat shuru karo! 💬")
    for i, (uid, name, _un, n) in enumerate(rows, start=1):
        line = f"{i}. 👤 {html.escape(short(name))} • {fmt(n)}"
        if i == 1:
            st = db.streak(chat_id, uid, today())
            if st >= 2:
                line += f"  🔥 {st}d"
        lines.append(line)
    lines.append(f"\n✉️ <b>Total messages:</b> {fmt(total)}")
    return "\n".join(lines), rows


def board_kb(active):
    def b(key):
        label = {"today": "Today", "week": "Week", "all": "Overall"}[key]
        mark = " ✅" if key == active else ""
        return InlineKeyboardButton(f"🔘 {label}{mark}", callback_data=f"top:{key}")

    rest = [k for k in ("today", "week", "all") if k != active]
    first = [b(active)] if active in ("today", "week", "all") else []
    if not first:
        rest = ["today", "week", "all"]
    return InlineKeyboardMarkup([first, [b(k) for k in rest]] if first else [[b(k) for k in rest]])


async def build_board(chat_id, period):
    """(caption, png_bytes_or_None, keyboard). Image fail ho to sirf text chalega."""
    caption, rows = await asyncio.to_thread(board_caption, chat_id, period)
    try:
        png = await asyncio.to_thread(render_board, rows)
    except Exception as e:  # Pillow na ho ya koi aur dikkat
        log.warning("image render failed: %s", e)
        png = None
    return caption, png, board_kb(period)


async def count_message(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat, user, msg = update.effective_chat, update.effective_user, update.effective_message
    if not (chat and user and msg) or user.is_bot or chat.type not in GROUPS:
        return
    db.add(chat.id, user.id, str(today()), user.full_name, user.username, chat.title)


async def show_top(update: Update, ctx: ContextTypes.DEFAULT_TYPE, period=None):
    chat, msg = update.effective_chat, update.effective_message
    if chat.type not in GROUPS:
        return await msg.reply_text("Ye command group me use karo.")
    if period is None:
        arg = ctx.args[0].lower() if ctx.args else "overall"
        period = {"day": "today", "daily": "today", "weekly": "week", "overall": "all",
                  "alltime": "all", "month": "all"}.get(arg, arg)
        if period not in TITLES:
            period = "all"
    caption, png, kb = await build_board(chat.id, period)
    if png:
        await msg.reply_photo(photo=png, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
    else:
        await msg.reply_text(caption, parse_mode=ParseMode.HTML, reply_markup=kb)


def period_cmd(period):
    async def handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        await show_top(update, ctx, period)

    return handler


async def top_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    period = q.data.split(":", 1)[1]
    if period not in TITLES or not q.message:
        return await q.answer()
    caption, png, kb = await build_board(q.message.chat.id, period)
    try:
        if png and q.message.photo:
            await q.edit_message_media(
                InputMediaPhoto(media=png, caption=caption, parse_mode=ParseMode.HTML), reply_markup=kb
            )
        elif q.message.photo:
            await q.edit_message_caption(caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
        else:
            await q.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=kb)
    except BadRequest:
        pass  # message not modified
    await q.answer()


async def rank_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat, user = update.effective_chat, update.effective_user
    if chat.type not in GROUPS:
        return await update.effective_message.reply_text("Ye command group me use karo.")
    lines = [f"📊 <b>{html.escape(user.full_name)}</b> ke stats\n━━━━━━━━━━━━━━"]
    for key in ("today", "week", "all"):
        lo, hi = bounds(key)
        n, rank = db.user_stat(chat.id, user.id, lo, hi)
        lines.append(f"{TITLES[key]}: {n:,} msgs" + (f" (#{rank})" if rank else ""))
    await update.effective_message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


async def is_group_admin(ctx, chat_id, user_id):
    if user_id in OWNER_IDS:
        return True
    try:
        m = await ctx.bot.get_chat_member(chat_id, user_id)
        return m.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    except TelegramError:
        return False


async def daily_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat, user = update.effective_chat, update.effective_user
    if chat.type not in GROUPS:
        return await update.effective_message.reply_text("Ye command group me use karo.")
    if not await is_group_admin(ctx, chat.id, user.id):
        return await update.effective_message.reply_text("❌ Sirf group admin ye kar sakta hai.")
    arg = (ctx.args[0].lower() if ctx.args else "")
    if arg not in ("on", "off"):
        state = "ON" if db.get_daily(chat.id) else "OFF"
        return await update.effective_message.reply_text(f"Daily winner post abhi: {state}\nUsage: /daily on  ya  /daily off")
    db.set_daily(chat.id, arg == "on")
    await update.effective_message.reply_text(f"✅ Daily winner post {arg.upper()} kar diya.")


async def stats_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return await update.effective_message.reply_text("❌ Admin only command.")
    g, u, m = db.stats()
    await update.effective_message.reply_text(f"📈 Groups: {g:,}\n👥 Users: {u:,}\n💬 Messages: {m:,}")


HELP = (
    f"📖 <b>{html.escape(BOT_NAME)} — Commands</b>\n\n"
    "🏆 <b>Leaderboard</b>\n"
    "/top — Leaderboard image with Today / Week / Overall buttons\n"
    "/today — Today's leaderboard\n"
    "/week — Last 7 days\n"
    "/overall — All-time leaderboard\n\n"
    "📊 <b>Your stats</b>\n"
    "/rank — Your messages and rank\n\n"
    "⚙️ <b>Group admins</b>\n"
    "/daily on|off — Daily winners post at midnight\n\n"
    "👑 <b>Owner only</b>\n"
    "/stats — Bot statistics\n\n"
    "ℹ️ /start — Welcome menu\n"
    "ℹ️ /help — This list"
)

_start_photo = {"id": None}


def welcome_text(name):
    return (
        f"✨ <b>Welcome to {html.escape(BOT_NAME)}</b> ✨\n\n"
        f"Hey <b>{name}</b>! 👋\n"
        "I turn your group chat into a friendly competition and show who talks the most.\n\n"
        "🏆 Live leaderboards: Today, Week and Overall\n"
        "📊 Your personal rank and message stats\n"
        "🔥 Daily chat streaks\n"
        "🌙 Winners announced every midnight\n\n"
        "Add me to your group and let the fight begin! ⚔️"
    )


def main_kb(bot_username, help_button=True):
    rows = [
        [InlineKeyboardButton("➕ Add me to your group", url=f"https://t.me/{bot_username}?startgroup=true")],
        [
            InlineKeyboardButton("👥 Join Group", url=SUPPORT_URL),
            InlineKeyboardButton("👑 Owner", url=f"https://t.me/{OWNER_USERNAME}"),
        ],
    ]
    if help_button:
        rows.append([InlineKeyboardButton("📖 Help", callback_data="menu:help")])
    return InlineKeyboardMarkup(rows)


def back_kb():
    return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="menu:home")]])


async def get_start_photo(ctx):
    """Bot ki profile photo; na mile to generated banner."""
    if START_IMAGE:
        return START_IMAGE
    if _start_photo["id"]:
        return _start_photo["id"]
    try:
        photos = await ctx.bot.get_user_profile_photos(ctx.bot.id, limit=1)
        if photos.total_count and photos.photos:
            _start_photo["id"] = photos.photos[0][-1].file_id
            return _start_photo["id"]
    except TelegramError as e:
        log.warning("bot photo not available: %s", e)
    try:
        return await asyncio.to_thread(render_banner)
    except Exception as e:
        log.warning("banner render failed: %s", e)
        return None


async def start_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg, user = update.effective_message, update.effective_user
    name = html.escape(user.first_name) if user and user.first_name else "there"
    caption, kb = welcome_text(name), main_kb(ctx.bot.username)
    photo = await get_start_photo(ctx)
    if photo:
        try:
            sent = await msg.reply_photo(photo=photo, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
            if isinstance(photo, (bytes, bytearray)) and sent.photo and not START_IMAGE:
                _start_photo["id"] = sent.photo[-1].file_id
            return
        except TelegramError as e:
            log.warning("start photo failed: %s", e)
            _start_photo["id"] = None
    await msg.reply_text(caption, parse_mode=ParseMode.HTML, reply_markup=kb)


async def help_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        HELP, parse_mode=ParseMode.HTML, reply_markup=main_kb(ctx.bot.username, help_button=False)
    )


async def menu_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not q.message:
        return await q.answer()
    if q.data.split(":", 1)[1] == "help":
        text, kb = HELP, back_kb()
    else:
        text, kb = welcome_text(html.escape(q.from_user.first_name or "there")), main_kb(ctx.bot.username)
    try:
        if q.message.photo:
            await q.edit_message_caption(caption=text, parse_mode=ParseMode.HTML, reply_markup=kb)
        else:
            await q.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
    except BadRequest:
        pass
    await q.answer()


async def flush_job(ctx: ContextTypes.DEFAULT_TYPE):
    db.flush()


async def daily_job(ctx: ContextTypes.DEFAULT_TYPE):
    y = str(today() - timedelta(days=1))
    for chat_id in db.daily_chats(y):
        rows = db.top(chat_id, y, y, 3)
        total = db.total(chat_id, y, y)
        if not rows:
            continue
        lines = [f"🌙 <b>{html.escape(BOT_NAME)}</b> — Kal ke winners\n━━━━━━━━━━━━━━"]
        for i, (_uid, name, _un, n) in enumerate(rows):
            lines.append(f"{MEDALS[i]} <b>{html.escape(name)}</b> — {n:,} msgs")
        lines.append(f"━━━━━━━━━━━━━━\n💬 Total: {total:,} messages")
        try:
            await ctx.bot.send_message(chat_id, "\n".join(lines), parse_mode=ParseMode.HTML)
        except Forbidden:
            db.set_daily(chat_id, False)
        except TelegramError as e:
            log.warning("daily post failed for %s: %s", chat_id, e)


async def on_error(update, ctx: ContextTypes.DEFAULT_TYPE):
    log.error("Error: %s", ctx.error)


async def post_init(app: Application):
    await app.bot.set_my_commands(
        [
            BotCommand("top", "Leaderboard (Today/Week/Overall)"),
            BotCommand("today", "Aaj ka leaderboard"),
            BotCommand("week", "7 din ka leaderboard"),
            BotCommand("overall", "All time leaderboard"),
            BotCommand("rank", "Mere stats"),
            BotCommand("daily", "Daily winner post on/off"),
            BotCommand("help", "All commands"),
            BotCommand("start", "Welcome menu"),
        ]
    )
    log.info("%s started as @%s", BOT_NAME, app.bot.username)


async def post_shutdown(app: Application):
    db.flush()


def main():
    app = Application.builder().token(TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()

    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("top", show_top))
    app.add_handler(CommandHandler("today", period_cmd("today")))
    app.add_handler(CommandHandler("week", period_cmd("week")))
    app.add_handler(CommandHandler(["overall", "alltime"], period_cmd("all")))
    app.add_handler(CommandHandler("rank", rank_cmd))
    app.add_handler(CommandHandler("daily", daily_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CallbackQueryHandler(top_button, pattern=r"^top:"))
    app.add_handler(CallbackQueryHandler(menu_button, pattern=r"^menu:"))
    app.add_handler(
        MessageHandler(
            filters.ChatType.GROUPS & ~filters.COMMAND & ~filters.StatusUpdate.ALL & filters.UpdateType.MESSAGE,
            count_message,
        ),
        group=1,
    )
    app.add_error_handler(on_error)

    app.job_queue.run_repeating(flush_job, interval=5, first=5)
    app.job_queue.run_daily(daily_job, time=dtime(0, 0, 10, tzinfo=TZ))

    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
