import asyncio
import base64
import html
import json
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
    TelegramObject,
    User,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("nomark-bot")

router = Router()

URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
YT_PROGRESS_RE = re.compile(
    r"\[download\]\s+(\d+(?:\.\d+)?)%.*?ETA\s+(\d+:\d+(?::\d+)?)"
)
OG_IMAGE_RE = re.compile(
    r'<meta[^>]+(?:property|name)=["\'](?:og:image|twitter:image)["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE,
)
PINIMG_RE = re.compile(r"https://i\.pinimg\.com/[^\s\"'<>\\]+", re.IGNORECASE)

UPSCALE_4K_STARS = int(os.getenv("UPSCALE_4K_STARS", "15"))
ENHANCE_120_STARS = int(os.getenv("ENHANCE_120_STARS", "35"))
AUDIO_PRO_STARS = int(os.getenv("AUDIO_PRO_STARS", "10"))
REF_BONUS_PER_FRIEND = int(os.getenv("REF_BONUS_PER_FRIEND", "1"))

PAID_EFFECTS = ("4k", "120", "mp3_pro")
JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_HOURS", "6")) * 3600
DB_PATH = Path(os.getenv("DB_PATH", "/tmp/nomark_bot.db"))

DEFAULT_ADMIN_ID = 6040416043
_admin_raw = os.getenv("ADMIN_ID", "").strip()
ADMIN_ID: int = int(_admin_raw) if _admin_raw.isdigit() else DEFAULT_ADMIN_ID

_log_ch_raw = os.getenv("LOG_CHANNEL_ID", "").strip()
LOG_CHANNEL_ID: int | None = (
    int(_log_ch_raw) if _log_ch_raw.lstrip("-").isdigit() else None
)
LIVE_NOTIFY_ADMIN = os.getenv("LIVE_NOTIFY_ADMIN", "0").strip().lower() in (
    "1",
    "true",
    "yes",
)

ADMIN_CONTACT = os.getenv("ADMIN_CONTACT", "").strip()
SUPPORT_LINE = (
    f"Если что-то пошло не так — стучись сюда: {html.escape(ADMIN_CONTACT)}"
    if ADMIN_CONTACT
    else "Если что-то пошло не так — пиши в саппорт."
)

ENHANCE_TITLES: dict[str, str] = {
    "4k": "4K эко",
    "90": "90 FPS эко",
    "120": "120 FPS PRO",
    "mp3_pro": "Аудио 320k + громкость",
}

CLOCK_FRAMES = ("🪩", "🌀")
TIMER_FRAMES = ("⚡", "🔥")
JOB_LOCKS: dict[str, asyncio.Lock] = {}
ENHANCE_SEMAPHORE = asyncio.Semaphore(1)

CANCELLED_TASKS: set[tuple[int, str]] = set()
ACTIVE_PROCS: dict[tuple[int, str], set[asyncio.subprocess.Process]] = {}

SEEN_UPDATES: dict[str, float] = {}
SEEN_TTL_SEC = 120.0


class TaskCancelledError(Exception):
    pass


def effect_price_stars(effect: str) -> int:
    if effect == "4k":
        return UPSCALE_4K_STARS
    if effect == "120":
        return ENHANCE_120_STARS
    if effect == "mp3_pro":
        return AUDIO_PRO_STARS
    return 0


def is_pinterest_url(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return "pinterest." in host or host == "pin.it" or host.endswith(".pin.it")


def register_proc(task_key: tuple[int, str] | None, proc: asyncio.subprocess.Process) -> None:
    if not task_key:
        return
    ACTIVE_PROCS.setdefault(task_key, set()).add(proc)


def unregister_proc(task_key: tuple[int, str] | None, proc: asyncio.subprocess.Process) -> None:
    if not task_key:
        return
    procs = ACTIVE_PROCS.get(task_key)
    if procs:
        procs.discard(proc)
        if not procs:
            ACTIVE_PROCS.pop(task_key, None)


def check_not_cancelled(task_key: tuple[int, str] | None) -> None:
    if task_key and task_key in CANCELLED_TASKS:
        raise TaskCancelledError()


async def terminate_task_procs(task_key: tuple[int, str]) -> None:
    procs = list(ACTIVE_PROCS.get(task_key, ()))
    for proc in procs:
        if proc.returncode is None:
            try:
                proc.terminate()
            except ProcessLookupError:
                pass
    if procs:
        await asyncio.sleep(0.4)
        for proc in procs:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass


def format_user_tag(user: User | None) -> str:
    if not user:
        return "unknown"
    parts = [f"ID <code>{user.id}</code>"]
    if user.username:
        parts.append(f"@{html.escape(user.username)}")
    full_name = " ".join(p for p in (user.first_name, user.last_name) if p).strip()
    if full_name:
        parts.append(html.escape(full_name))
    return " · ".join(parts)


class DeduplicateUpdatesMiddleware(BaseMiddleware):
    async def __call__(self, handler, event: TelegramObject, data: dict):
        key: str | None = None
        if isinstance(event, Message):
            key = f"msg:{event.chat.id}:{event.message_id}"
        elif isinstance(event, CallbackQuery):
            key = f"cb:{event.id}"

        if key:
            now = time.monotonic()
            expired = [k for k, ts in SEEN_UPDATES.items() if now - ts > SEEN_TTL_SEC]
            for k in expired:
                SEEN_UPDATES.pop(k, None)
            if key in SEEN_UPDATES:
                return None
            SEEN_UPDATES[key] = now

        return await handler(event, data)


@dataclass
class ActiveProgress:
    label: str
    started_at: float
    task_key: tuple[int, str] | None = None
    stage: str = "тяну с сервера"
    stage_started_at: float = 0.0
    duration_sec: float = 0.0
    processed_sec: float = 0.0
    percent: float | None = None
    eta_sec: int | None = None
    smoothed_speed: float | None = None
    attempt: int = 1
    uploading: bool = False
    done: bool = False


ACTIVE_TASKS: dict[tuple[int, str], ActiveProgress] = {}


@dataclass
class JobRecord:
    job_id: str
    user_id: int
    url: str
    work_dir: Path
    source_path: Path | None
    created_at: float


class Storage:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = asyncio.Lock()
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    url TEXT NOT NULL,
                    work_dir TEXT NOT NULL,
                    source_path TEXT,
                    created_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS payments (
                    charge_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    job_id TEXT NOT NULL,
                    effect TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'paid',
                    created_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    started_at REAL,
                    last_seen_at REAL NOT NULL,
                    messages_count INTEGER NOT NULL DEFAULT 0,
                    is_banned INTEGER NOT NULL DEFAULT 0,
                    referred_by INTEGER,
                    referrals_count INTEGER NOT NULL DEFAULT 0,
                    bonus_credits INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            # Мягкая миграция для старых баз SQLite
            cols = {
                row["name"]
                for row in self.conn.execute("PRAGMA table_info(users)").fetchall()
            }
            if "is_banned" not in cols:
                self.conn.execute("ALTER TABLE users ADD COLUMN is_banned INTEGER NOT NULL DEFAULT 0")
            if "referred_by" not in cols:
                self.conn.execute("ALTER TABLE users ADD COLUMN referred_by INTEGER")
            if "referrals_count" not in cols:
                self.conn.execute("ALTER TABLE users ADD COLUMN referrals_count INTEGER NOT NULL DEFAULT 0")
            if "bonus_credits" not in cols:
                self.conn.execute("ALTER TABLE users ADD COLUMN bonus_credits INTEGER NOT NULL DEFAULT 0")

            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS activity_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    username TEXT,
                    kind TEXT NOT NULL,
                    content TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )

    async def touch_user(self, user: User | None, *, is_start: bool = False) -> bool:
        if not user:
            return False
        now = time.time()
        async with self.lock:
            row = self.conn.execute(
                "SELECT started_at FROM users WHERE user_id = ?", (user.id,)
            ).fetchone()
            is_new = row is None
            started_at = row["started_at"] if row and row["started_at"] else (now if is_start else None)
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, username, first_name, last_name, started_at, last_seen_at, messages_count)
                    VALUES (?, ?, ?, ?, ?, ?, 1)
                    ON CONFLICT(user_id) DO UPDATE SET
                        username = excluded.username,
                        first_name = excluded.first_name,
                        last_name = excluded.last_name,
                        started_at = COALESCE(users.started_at, excluded.started_at),
                        last_seen_at = excluded.last_seen_at,
                        messages_count = users.messages_count + 1
                    """,
                    (
                        user.id,
                        user.username,
                        user.first_name,
                        user.last_name,
                        started_at,
                        now,
                    ),
                )
            return is_new

    async def is_banned(self, user_id: int | None) -> bool:
        if not user_id or user_id == ADMIN_ID:
            return False
        async with self.lock:
            row = self.conn.execute(
                "SELECT is_banned FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
        return bool(row and row["is_banned"])

    async def set_ban(self, target_id: int, banned: bool) -> None:
        now = time.time()
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, last_seen_at, is_banned)
                    VALUES (?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET is_banned = excluded.is_banned
                    """,
                    (target_id, now, 1 if banned else 0),
                )

    async def apply_referral_if_eligible(self, new_user_id: int, referrer_id: int) -> bool:
        if new_user_id == referrer_id:
            return False
        async with self.lock:
            row = self.conn.execute(
                "SELECT referred_by FROM users WHERE user_id = ?", (new_user_id,)
            ).fetchone()
            if not row or row["referred_by"] is not None:
                return False
            ref_row = self.conn.execute(
                "SELECT user_id FROM users WHERE user_id = ?", (referrer_id,)
            ).fetchone()
            if not ref_row:
                return False
            with self.conn:
                self.conn.execute(
                    "UPDATE users SET referred_by = ? WHERE user_id = ?",
                    (referrer_id, new_user_id),
                )
                self.conn.execute(
                    """
                    UPDATE users
                    SET referrals_count = referrals_count + 1,
                        bonus_credits = bonus_credits + ?
                    WHERE user_id = ?
                    """,
                    (REF_BONUS_PER_FRIEND, referrer_id),
                )
            return True

    async def get_referral_stats(self, user_id: int) -> tuple[int, int]:
        async with self.lock:
            row = self.conn.execute(
                "SELECT referrals_count, bonus_credits FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
        if not row:
            return 0, 0
        return int(row["referrals_count"]), int(row["bonus_credits"])

    async def consume_bonus_credit(self, user_id: int) -> bool:
        async with self.lock:
            with self.conn:
                cur = self.conn.execute(
                    """
                    UPDATE users
                    SET bonus_credits = bonus_credits - 1
                    WHERE user_id = ? AND bonus_credits > 0
                    """,
                    (user_id,),
                )
            return cur.rowcount > 0

    async def log_activity(
        self, user: User | None, kind: str, content: str
    ) -> None:
        if not user:
            return
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO activity_log (user_id, username, kind, content, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (user.id, user.username, kind, content[:1500], time.time()),
                )

    async def get_stats(self) -> tuple[int, int, int, int]:
        async with self.lock:
            total_users = self.conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            started_users = self.conn.execute(
                "SELECT COUNT(*) FROM users WHERE started_at IS NOT NULL"
            ).fetchone()[0]
            banned_users = self.conn.execute(
                "SELECT COUNT(*) FROM users WHERE is_banned = 1"
            ).fetchone()[0]
            total_logs = self.conn.execute("SELECT COUNT(*) FROM activity_log").fetchone()[0]
        return total_users, started_users, banned_users, total_logs

    async def get_recent_users(self, limit: int = 25) -> list[sqlite3.Row]:
        async with self.lock:
            return self.conn.execute(
                """
                SELECT user_id, username, first_name, last_name, started_at, last_seen_at,
                       messages_count, is_banned, referrals_count, bonus_credits
                FROM users
                ORDER BY last_seen_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

    async def get_recent_logs(self, limit: int = 30) -> list[sqlite3.Row]:
        async with self.lock:
            return self.conn.execute(
                """
                SELECT id, user_id, username, kind, content, created_at
                FROM activity_log
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

    async def save_job(self, job: JobRecord) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT OR REPLACE INTO jobs (job_id, user_id, url, work_dir, source_path, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job.job_id,
                        job.user_id,
                        job.url,
                        str(job.work_dir),
                        str(job.source_path) if job.source_path else None,
                        job.created_at,
                    ),
                )

    async def get_job(self, job_id: str) -> JobRecord | None:
        async with self.lock:
            row = self.conn.execute(
                "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        if not row:
            return None
        return JobRecord(
            job_id=row["job_id"],
            user_id=row["user_id"],
            url=row["url"],
            work_dir=Path(row["work_dir"]),
            source_path=Path(row["source_path"]) if row["source_path"] else None,
            created_at=row["created_at"],
        )

    async def set_source_path(self, job_id: str, source_path: Path) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    "UPDATE jobs SET source_path = ? WHERE job_id = ?",
                    (str(source_path), job_id),
                )

    async def record_payment_if_new(
        self,
        charge_id: str,
        user_id: int,
        job_id: str,
        effect: str,
        mode: str,
        amount: int,
    ) -> bool:
        async with self.lock:
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO payments
                    (charge_id, user_id, job_id, effect, mode, amount, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'paid', ?)
                """,
                (charge_id, user_id, job_id, effect, mode, amount, time.time()),
            )
            self.conn.commit()
            return cur.rowcount > 0

    async def mark_refunded(self, charge_id: str) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    "UPDATE payments SET status = 'refunded' WHERE charge_id = ?",
                    (charge_id,),
                )

    async def pop_expired_jobs(self, cutoff: float) -> list[JobRecord]:
        async with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM jobs WHERE created_at < ?", (cutoff,)
            ).fetchall()
            with self.conn:
                self.conn.execute("DELETE FROM jobs WHERE created_at < ?", (cutoff,))
        return [
            JobRecord(
                job_id=r["job_id"],
                user_id=r["user_id"],
                url=r["url"],
                work_dir=Path(r["work_dir"]),
                source_path=Path(r["source_path"]) if r["source_path"] else None,
                created_at=r["created_at"],
            )
            for r in rows
        ]


STORAGE = Storage(DB_PATH)


class BanCheckMiddleware(BaseMiddleware):
    async def __call__(self, handler, event: TelegramObject, data: dict):
        user: User | None = data.get("event_from_user")
        if user and await STORAGE.is_banned(user.id):
            if isinstance(event, CallbackQuery):
                try:
                    await event.answer("Доступ ограничен.", show_alert=True)
                except Exception:
                    pass
            return None
        return await handler(event, data)


async def notify_admin_activity(
    bot: Bot, user: User | None, event_text: str
) -> None:
    targets: list[int] = []
    if LOG_CHANNEL_ID is not None:
        targets.append(LOG_CHANNEL_ID)
    elif LIVE_NOTIFY_ADMIN and user and user.id != ADMIN_ID:
        targets.append(ADMIN_ID)

    if not targets:
        return

    msg = f"📡 <b>Активность</b> · {format_user_tag(user)}\n{event_text}"
    for chat_id in targets:
        try:
            await bot.send_message(chat_id, msg, disable_web_page_preview=True)
        except Exception:
            pass


def prepare_cookies_file() -> str | None:
    cookies_file = Path(os.getenv("YTDLP_COOKIES_FILE", "/tmp/yt_cookies.txt"))
    cookies_b64 = os.getenv("YTDLP_COOKIES_B64", "").strip()
    cookies_txt = os.getenv("YTDLP_COOKIES_TEXT", "")

    if cookies_b64:
        try:
            raw = base64.b64decode(cookies_b64)
            cookies_file.parent.mkdir(parents=True, exist_ok=True)
            cookies_file.write_bytes(raw)
            os.environ["YTDLP_COOKIES_FILE"] = str(cookies_file)
            return str(cookies_file)
        except Exception:
            logger.exception("Failed to decode YTDLP_COOKIES_B64")

    if cookies_txt.strip():
        cookies_file.parent.mkdir(parents=True, exist_ok=True)
        normalized = cookies_txt.replace("\r\n", "\n")
        cookies_file.write_text(normalized, encoding="utf-8")
        os.environ["YTDLP_COOKIES_FILE"] = str(cookies_file)
        return str(cookies_file)

    if cookies_file.exists():
        return str(cookies_file)

    return None


def is_admin_user(user_id: int | None) -> bool:
    return user_id is not None and user_id == ADMIN_ID


def get_job_lock(job_id: str) -> asyncio.Lock:
    lock = JOB_LOCKS.get(job_id)
    if lock is None:
        lock = asyncio.Lock()
        JOB_LOCKS[job_id] = lock
    return lock


def get_max_file_bytes() -> int:
    mb = int(os.getenv("MAX_FILE_SIZE_MB", "1900"))
    return max(1, mb) * 1024 * 1024


def create_bot() -> Bot:
    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения Railway.")

    defaults = DefaultBotProperties(parse_mode=ParseMode.HTML)
    api_url = os.getenv("BOT_API_SERVER_URL", "").strip()
    if api_url:
        server = TelegramAPIServer.from_base(api_url, is_local=True)
        session = AiohttpSession(api=server)
        return Bot(token=token, session=session, default=defaults)

    return Bot(token=token, default=defaults)


def stop_task_kb(task_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🛑 Стоп", callback_data=f"stop:{task_id}")]
        ]
    )


def format_menu_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🎞️ 720p", callback_data=f"dl:vid720:{job_id}"),
                InlineKeyboardButton(text="🍿 1080p", callback_data=f"dl:vid1080:{job_id}"),
            ],
            [
                InlineKeyboardButton(text="📦 Raw 720p", callback_data=f"dl:doc720:{job_id}"),
                InlineKeyboardButton(text="💎 Raw 1080p", callback_data=f"dl:doc1080:{job_id}"),
            ],
            [
                InlineKeyboardButton(text="🎧 MP3 192k", callback_data=f"dl:mp3:{job_id}"),
                InlineKeyboardButton(
                    text=f"🎛 MP3 PRO · {AUDIO_PRO_STARS}⭐",
                    callback_data=f"enh_menu:mp3_pro:{job_id}",
                ),
            ],
        ]
    )


def pinterest_menu_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📸 Забрать пикчу", callback_data=f"pin_img:{job_id}")],
            [
                InlineKeyboardButton(text="🎞️ 720p", callback_data=f"dl:vid720:{job_id}"),
                InlineKeyboardButton(text="💎 Raw 1080p", callback_data=f"dl:doc1080:{job_id}"),
            ],
        ]
    )


def upsells_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"🔮 4K · {UPSCALE_4K_STARS}⭐",
                    callback_data=f"enh_menu:4k:{job_id}",
                ),
                InlineKeyboardButton(
                    text="⚡ 90 FPS",
                    callback_data=f"enh_menu:90:{job_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text=f"🚀 120 FPS · {ENHANCE_120_STARS}⭐",
                    callback_data=f"enh_menu:120:{job_id}",
                ),
                InlineKeyboardButton(
                    text="🖼️ Рамка",
                    callback_data=f"wm_free:{job_id}",
                ),
            ],
        ]
    )


def enhance_choice_kb(effect: str, job_id: str) -> InlineKeyboardMarkup:
    if effect == "mp3_pro":
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="🎧 Забрать трек",
                        callback_data=f"enh_send:{effect}:doc:{job_id}",
                    )
                ]
            ]
        )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📦 Файлом",
                    callback_data=f"enh_send:{effect}:doc:{job_id}",
                ),
                InlineKeyboardButton(
                    text="📱 В ленту",
                    callback_data=f"enh_send:{effect}:vid:{job_id}",
                ),
            ]
        ]
    )


def get_clock_frame(started_at: float) -> str:
    idx = int((time.monotonic() - started_at) // 1.0) % len(CLOCK_FRAMES)
    return CLOCK_FRAMES[idx]


def get_timer_frame(started_at: float) -> str:
    idx = int((time.monotonic() - started_at) // 0.7) % len(TIMER_FRAMES)
    return TIMER_FRAMES[idx]


def build_animated_bar(percent: float | None, started_at: float, width: int = 8) -> str:
    if percent is None:
        pos = int((time.monotonic() - started_at) // 0.45) % width
        cells = ["░"] * width
        cells[pos] = "▓"
        return "[" + "".join(cells) + "] --%"
    clamped = max(0.0, min(100.0, percent))
    filled = int((clamped / 100.0) * width)
    if 0 < clamped < 100.0 and filled == 0:
        filled = 1
    marker = (
        "▓"
        if (time.monotonic() - started_at) % 1.0 < 0.5 and clamped < 100.0
        else "█"
    )
    bar = (marker * filled) + ("░" * (width - filled))
    return f"[{bar}] {clamped:.0f}%"


def stage_emoji(task: ActiveProgress) -> str:
    if task.uploading:
        return "🚀"
    if "тян" in task.stage or "скач" in task.stage:
        return "🧲"
    if "копир" in task.stage:
        return "📦"
    return "🎛️"


def format_progress_reply(task: ActiveProgress) -> str:
    clock = get_clock_frame(task.started_at)
    timer = get_timer_frame(task.started_at)
    ico = stage_emoji(task)
    elapsed = int(time.monotonic() - task.started_at)
    retry_note = f" · бэкап {task.attempt}" if task.attempt > 1 else ""
    label = html.escape(task.label)
    stage = html.escape(task.stage)

    if task.uploading:
        bar = build_animated_bar(100.0, task.started_at)
        return (
            f"{clock} {ico} <b>{label}</b> — уже летит в чат{retry_note}\n"
            f"{bar} · {timer} {elapsed}с\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    if task.percent is not None:
        rem_pct = max(0.0, 100.0 - task.percent)
        bar = build_animated_bar(task.percent, task.started_at)
        eta_part = (
            f"~{task.eta_sec}с"
            if (task.eta_sec is not None and task.percent < 100.0)
            else "финал"
        )
        return (
            f"{clock} {ico} <b>{label}</b> ({stage}{retry_note})\n"
            f"{bar} · {timer} {elapsed}с · осталось ~{rem_pct:.0f}% ({eta_part})\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    bar = build_animated_bar(None, task.started_at)
    return (
        f"{clock} {ico} <b>{label}</b> ({stage}{retry_note})\n"
        f"{bar} · {timer} {elapsed}с\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


def format_status_message(task: ActiveProgress) -> str:
    clock = get_clock_frame(task.started_at)
    timer = get_timer_frame(task.started_at)
    ico = stage_emoji(task)
    elapsed = int(time.monotonic() - task.started_at)
    retry_note = f" · бэкап {task.attempt}" if task.attempt > 1 else ""
    label = html.escape(task.label)
    stage = html.escape(task.stage)

    if task.uploading:
        return (
            f"{clock} {ico} <b>{label}</b>\n"
            f"Заливаю в чат{retry_note} · {timer} {elapsed}с\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    bar = build_animated_bar(task.percent, task.started_at)
    eta_txt = (
        f" · {timer} ~{task.eta_sec}с"
        if (task.eta_sec is not None and (task.percent or 0.0) < 100.0)
        else ""
    )
    return (
        f"{clock} {ico} <b>{label}</b> ({stage}{retry_note})\n"
        f"{bar} · {elapsed}с{eta_txt}\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


async def animate_status_message(
    status: Message,
    progress: ActiveProgress,
    interval: float = 1.6,
) -> None:
    last_text = ""
    while not progress.done:
        await asyncio.sleep(interval)
        if progress.done or (progress.task_key and progress.task_key in CANCELLED_TASKS):
            break
        text = format_status_message(progress)
        if text == last_text:
            continue
        last_text = text
        try:
            await status.edit_text(
                text,
                reply_markup=stop_task_kb(progress.task_key[1]) if progress.task_key else None,
            )
        except Exception:
            pass


def parse_eta_to_sec(eta_str: str) -> int | None:
    parts = eta_str.split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None
    if len(nums) == 2:
        return nums[0] * 60 + nums[1]
    if len(nums) == 3:
        return nums[0] * 3600 + nums[1] * 60 + nums[2]
    return None


async def run_cmd(
    *args: str, task_key: tuple[int, str] | None = None
) -> tuple[int, str, str]:
    check_not_cancelled(task_key)
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    register_proc(task_key, proc)
    try:
        out, err = await proc.communicate()
    finally:
        unregister_proc(task_key, proc)
    check_not_cancelled(task_key)
    return proc.returncode, out.decode(errors="ignore"), err.decode(errors="ignore")


async def probe_duration(path: Path) -> float:
    code, out, _ = await run_cmd(
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(path),
    )
    if code == 0:
        try:
            return max(0.0, float(out.strip()))
        except ValueError:
            pass
    return 0.0


async def probe_video_info(path: Path) -> tuple[str, int]:
    code, out, _ = await run_cmd(
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=codec_name,height",
        "-of",
        "csv=p=0",
        str(path),
    )
    if code == 0 and out.strip():
        parts = out.strip().split(",")
        codec = parts[0].strip() if parts else ""
        height = int(parts[1]) if len(parts) > 1 and parts[1].strip().isdigit() else 0
        return codec, height
    return "", 0


async def fetch_pinterest_image(url: str, dst_dir: Path) -> Path | None:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9,ru;q=0.8",
    }
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
        async with session.get(url, allow_redirects=True) as resp:
            if resp.status != 200:
                return None
            content_type = (resp.headers.get("Content-Type") or "").lower()
            if content_type.startswith("image/"):
                raw = await resp.read()
                ext = ".jpg" if "jpeg" in content_type else ".png" if "png" in content_type else ".webp"
                out_path = dst_dir / f"pin_photo{ext}"
                out_path.write_bytes(raw)
                return out_path
            page_html = await resp.text(errors="ignore")

        candidates: list[str] = []
        m = OG_IMAGE_RE.search(page_html)
        if m:
            candidates.append(html.unescape(m.group(1)))
        for raw_url in PINIMG_RE.findall(page_html):
            candidates.append(html.unescape(raw_url).split("\\")[0])

        prioritized: list[str] = []
        for cand in candidates:
            orig = re.sub(r"/(?:236x|474x|564x|736x)/", "/originals/", cand)
            if orig != cand:
                prioritized.append(orig)
            prioritized.append(cand)

        seen: set[str] = set()
        for img_url in prioritized:
            if img_url in seen:
                continue
            seen.add(img_url)
            try:
                async with session.get(img_url, allow_redirects=True) as img_resp:
                    if img_resp.status != 200:
                        continue
                    ctype = (img_resp.headers.get("Content-Type") or "").lower()
                    if not ctype.startswith("image/"):
                        continue
                    raw = await img_resp.read()
                    if len(raw) < 2048:
                        continue
                    ext = ".png" if "png" in ctype else ".webp" if "webp" in ctype else ".jpg"
                    out_path = dst_dir / f"pin_photo{ext}"
                    out_path.write_bytes(raw)
                    return out_path
            except Exception:
                continue

    return None


async def ensure_job_ready(job: JobRecord, progress: ActiveProgress | None = None) -> JobRecord:
    task_key = progress.task_key if progress else None
    check_not_cancelled(task_key)
    job.work_dir.mkdir(parents=True, exist_ok=True)
    async with get_job_lock(job.job_id):
        check_not_cancelled(task_key)
        if job.source_path and job.source_path.exists():
            return job

        if progress:
            progress.stage = "тяну с сервера"
            progress.stage_started_at = time.monotonic()
            progress.percent = None
            progress.eta_sec = None
            progress.smoothed_speed = None

        out_template = str(job.work_dir / "source.%(ext)s")
        cookies_file = os.getenv("YTDLP_COOKIES_FILE", "").strip()
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--newline",
            "--remote-components",
            "ejs:github",
            "--js-runtimes",
            "node",
            "-f",
            "bv*[vcodec^=avc1]+ba/bv*+ba/b",
            "--merge-output-format",
            "mp4",
            "-o",
            out_template,
        ]
        if cookies_file and Path(cookies_file).exists():
            cmd += ["--cookies", cookies_file]
        cmd.append(job.url)

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        register_proc(task_key, proc)
        err_chunks: list[str] = []

        async def read_stderr() -> None:
            assert proc.stderr is not None
            while True:
                line = await proc.stderr.readline()
                if not line:
                    break
                err_chunks.append(line.decode(errors="ignore"))

        stderr_task = asyncio.create_task(read_stderr())
        try:
            assert proc.stdout is not None
            while True:
                check_not_cancelled(task_key)
                line = await proc.stdout.readline()
                if not line:
                    break
                text = line.decode(errors="ignore").strip()
                m = YT_PROGRESS_RE.search(text)
                if m and progress:
                    progress.percent = min(99.0, float(m.group(1)))
                    progress.eta_sec = parse_eta_to_sec(m.group(2))
            await stderr_task
            code = await proc.wait()
        finally:
            unregister_proc(task_key, proc)

        check_not_cancelled(task_key)
        if code != 0:
            raise RuntimeError(f"yt-dlp споткнулся: {''.join(err_chunks)[-400:]}")

        matches = list(job.work_dir.glob("source.*"))
        if not matches:
            raise RuntimeError("Файл не нашёлся после загрузки.")
        job.source_path = matches[0]
        await STORAGE.set_source_path(job.job_id, job.source_path)
        return job


async def run_ffmpeg_with_progress(
    args: list[str],
    progress: ActiveProgress | None = None,
    attempt: int = 1,
) -> tuple[int, str]:
    task_key = progress.task_key if progress else None
    check_not_cancelled(task_key)

    if progress:
        progress.stage = "кручу кадры"
        progress.stage_started_at = time.monotonic()
        progress.attempt = attempt
        progress.processed_sec = 0.0
        progress.eta_sec = None
        if attempt == 1:
            progress.percent = None
            progress.smoothed_speed = None

    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    register_proc(task_key, proc)
    err_chunks: list[str] = []

    async def read_stderr() -> None:
        assert proc.stderr is not None
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            err_chunks.append(line.decode(errors="ignore"))

    stderr_task = asyncio.create_task(read_stderr())
    try:
        assert proc.stdout is not None
        last_sec = 0.0
        last_ts = time.monotonic()

        while True:
            check_not_cancelled(task_key)
            line = await proc.stdout.readline()
            if not line:
                break
            text = line.decode(errors="ignore").strip()
            if text.startswith("out_time_ms=") and progress:
                val = text.split("=", 1)[1]
                if val.isdigit():
                    sec = int(val) / 1_000_000.0
                    now = time.monotonic()
                    dt = max(0.05, now - last_ts)
                    dsec = max(0.0, sec - last_sec)
                    inst_speed = dsec / dt
                    if inst_speed > 0.01:
                        if progress.smoothed_speed is None:
                            progress.smoothed_speed = inst_speed
                        else:
                            progress.smoothed_speed = (
                                0.75 * progress.smoothed_speed + 0.25 * inst_speed
                            )
                    last_sec = sec
                    last_ts = now
                    progress.processed_sec = sec

                    if progress.duration_sec > 0 and sec > 0:
                        pct = min(99.0, (sec / progress.duration_sec) * 100.0)
                        if progress.percent is None or pct >= progress.percent:
                            progress.percent = pct
                        if (
                            progress.smoothed_speed
                            and (now - progress.stage_started_at) >= 2.0
                        ):
                            rem_video = max(0.0, progress.duration_sec - sec)
                            progress.eta_sec = int(rem_video / progress.smoothed_speed)
            elif text == "progress=end" and progress:
                progress.percent = 100.0
                progress.eta_sec = 0

        await stderr_task
        rc = await proc.wait()
    finally:
        unregister_proc(task_key, proc)

    check_not_cancelled(task_key)
    return rc, "".join(err_chunks)


async def run_ffmpeg_safe(
    src: Path,
    dst: Path,
    vf: str,
    preset: str = "fast",
    crf: str = "18",
    bitrate: str | None = None,
    threads: int = 2,
    audio_copy: bool = False,
    progress: ActiveProgress | None = None,
) -> None:
    task_key = progress.task_key if progress else None
    check_not_cancelled(task_key)

    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(src)

    audio_args = (
        ["-c:a", "copy"]
        if audio_copy
        else [
            "-af",
            "aformat=sample_fmts=fltp:channel_layouts=stereo,aresample=async=1:first_pts=0",
            "-ar",
            "48000",
            "-ac",
            "2",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
        ]
    )

    rate_args = (
        ["-b:v", bitrate, "-maxrate", bitrate, "-bufsize", bitrate]
        if bitrate
        else ["-crf", crf]
    )

    cmd1 = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(src),
        "-vf",
        vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        preset,
        *rate_args,
        "-threads",
        str(max(1, threads)),
        *audio_args,
        "-movflags",
        "+faststart",
        "-max_muxing_queue_size",
        "1024",
        str(dst),
    ]
    code, err = await run_ffmpeg_with_progress(cmd1, progress, attempt=1)
    if code == 0:
        return

    fallback_vf = "scale=trunc(iw/2)*2:trunc(ih/2)*2"
    cmd2 = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(src),
        "-vf",
        fallback_vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        *rate_args,
        "-threads",
        "1",
        "-af",
        "aformat=sample_fmts=fltp:channel_layouts=stereo",
        "-ar",
        "48000",
        "-ac",
        "2",
        "-c:a",
        "aac",
        "-b:a",
        "192k",
        "-movflags",
        "+faststart",
        str(dst),
    ]
    code2, err2 = await run_ffmpeg_with_progress(cmd2, progress, attempt=2)
    if code2 == 0:
        return

    cmd3 = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(src),
        "-vf",
        fallback_vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        *rate_args,
        "-threads",
        "1",
        "-an",
        "-movflags",
        "+faststart",
        str(dst),
    ]
    code3, err3 = await run_ffmpeg_with_progress(cmd3, progress, attempt=3)
    if code3 != 0:
        raise RuntimeError(f"{err[-250:] or err2[-250:] or err3[-250:]}")


async def render_video_resolution(
    job: JobRecord,
    height: int,
    as_file: bool = False,
    progress: ActiveProgress | None = None,
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    tag = "doc" if as_file else "vid"
    dst = job.work_dir / f"{tag}_{height}p.mp4"
    if dst.exists():
        return dst

    codec, src_height = await probe_video_info(job.source_path)
    allowed = ("h264", "hevc", "h265") if as_file else ("h264",)
    if codec in allowed and 0 < src_height <= height:
        if progress:
            progress.stage = "копирую без пересжатия"
            progress.stage_started_at = time.monotonic()
            progress.percent = None
            progress.eta_sec = None
        code, _, _ = await run_cmd(
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            str(job.source_path),
            "-c",
            "copy",
            "-movflags",
            "+faststart",
            str(dst),
            task_key=progress.task_key if progress else None,
        )
        if code == 0 and dst.exists():
            if progress:
                progress.percent = 100.0
                progress.eta_sec = None
            return dst

    vf = (
        f"scale=-2:{height}:force_original_aspect_ratio=decrease:flags=lanczos,"
        "crop=trunc(iw/2)*2:trunc(ih/2)*2"
    )
    await run_ffmpeg_safe(
        job.source_path,
        dst,
        vf=vf,
        preset="veryfast",
        crf="18",
        bitrate=None,
        threads=2,
        progress=progress,
    )
    return dst


async def render_audio_mp3(
    job: JobRecord,
    pro: bool = False,
    progress: ActiveProgress | None = None,
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / ("audio_pro.mp3" if pro else "audio_free.mp3")
    if dst.exists():
        return dst

    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(job.source_path)

    bitrate = "320k" if pro else "192k"
    af_filter = (
        "loudnorm=I=-14:TP=-1.5:LRA=11,aformat=sample_fmts=fltp:channel_layouts=stereo"
        if pro
        else "aformat=sample_fmts=fltp:channel_layouts=stereo"
    )

    cmd1 = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-guess_layout_max",
        "0",
        "-i",
        str(job.source_path),
        "-vn",
        "-map_metadata",
        "-1",
        "-af",
        af_filter,
        "-ar",
        "48000",
        "-ac",
        "2",
        "-c:a",
        "libmp3lame",
        "-b:a",
        bitrate,
        str(dst),
    ]
    code, err = await run_ffmpeg_with_progress(cmd1, progress, attempt=1)
    if code == 0 and dst.exists():
        return dst

    cookies_file = os.getenv("YTDLP_COOKIES_FILE", "").strip()
    audio_tpl = str(job.work_dir / "audio_direct.%(ext)s")
    yt_cmd = [
        "yt-dlp",
        "--no-playlist",
        "--remote-components",
        "ejs:github",
        "--js-runtimes",
        "node",
        "-f",
        "ba[ext=m4a]/ba[acodec!=none]/ba",
        "-x",
        "--audio-format",
        "mp3",
        "--audio-quality",
        "0" if pro else "5",
        "-o",
        audio_tpl,
    ]
    if cookies_file and Path(cookies_file).exists():
        yt_cmd += ["--cookies", cookies_file]
    yt_cmd.append(job.url)

    code_yt, _, err_yt = await run_cmd(
        *yt_cmd, task_key=progress.task_key if progress else None
    )
    direct_mp3 = list(job.work_dir.glob("audio_direct.mp3"))
    if code_yt == 0 and direct_mp3:
        direct_mp3[0].replace(dst)
        return dst

    raise RuntimeError(f"Звук не собрался: {(err or err_yt)[-400:]}")


async def render_watermark_video(
    job: JobRecord,
    progress: ActiveProgress | None = None,
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / "wm_frame.mp4"

    async with ENHANCE_SEMAPHORE:
        check_not_cancelled(progress.task_key if progress else None)
        vf = (
            "scale=trunc(iw/2)*2:trunc(ih/2)*2,"
            "pad=iw+24:ih+24:12:12:color=black@0.75,"
            "drawtext=text='NoMark':"
            "x=w-tw-28:y=h-th-28:"
            "fontsize=22:fontcolor=white@0.65:"
            "box=1:boxcolor=black@0.35:boxborderw=8"
        )
        await run_ffmpeg_safe(
            job.source_path,
            dst,
            vf=vf,
            preset="veryfast",
            crf="20",
            threads=1,
            progress=progress,
        )
    return dst


async def render_enhance(
    job: JobRecord,
    effect: Literal["4k", "90", "120"],
    progress: ActiveProgress | None = None,
) -> Path:
    task_key = progress.task_key if progress else None
    check_not_cancelled(task_key)
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / f"enh_{effect}.mp4"
    if dst.exists():
        return dst

    async with ENHANCE_SEMAPHORE:
        check_not_cancelled(task_key)
        if dst.exists():
            return dst

        if effect == "4k":
            vf = (
                "scale=2160:-2:force_original_aspect_ratio=decrease:flags=bilinear,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "superfast"
            crf = "21"
            threads = 1
        elif effect == "90":
            vf = (
                "scale=-2:1080:force_original_aspect_ratio=decrease:flags=bilinear,"
                "fps=90,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "ultrafast"
            crf = "22"
            threads = 1
        else:
            vf = (
                "scale=-2:1080:force_original_aspect_ratio=decrease:flags=lanczos,"
                "fps=120,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "fast"
            crf = "18"
            threads = 2

        await run_ffmpeg_safe(
            job.source_path,
            dst,
            vf=vf,
            preset=preset,
            crf=crf,
            threads=threads,
            audio_copy=True,
            progress=progress,
        )
    return dst


async def send_media_safe(
    message: Message,
    file_path: Path,
    mode: Literal["video", "document", "audio", "photo"],
    caption: str | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
    progress: ActiveProgress | None = None,
) -> None:
    check_not_cancelled(progress.task_key if progress else None)
    size = file_path.stat().st_size
    max_bytes = get_max_file_bytes()
    if size > max_bytes:
        size_mb = size / (1024 * 1024)
        limit_mb = max_bytes / (1024 * 1024)
        await message.answer(
            f"Файл тяжёлый ({size_mb:.1f} МБ), лимит сейчас {limit_mb:.0f} МБ.\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
        return

    if progress:
        progress.uploading = True
        progress.eta_sec = None

    media = FSInputFile(file_path)
    if mode == "document":
        await message.answer_document(
            media,
            caption=caption,
            disable_content_type_detection=True,
            reply_markup=reply_markup,
        )
    elif mode == "audio":
        await message.answer_audio(media, caption=caption, reply_markup=reply_markup)
    elif mode == "photo":
        await message.answer_photo(media, caption=caption, reply_markup=reply_markup)
    else:
        await message.answer_video(
            media,
            caption=caption,
            supports_streaming=True,
            reply_markup=reply_markup,
        )


async def execute_enhance_and_send(
    message: Message,
    job: JobRecord,
    effect: Literal["4k", "90", "120", "mp3_pro"],
    mode: Literal["document", "video"],
) -> None:
    chat_id = message.chat.id
    task_id = uuid.uuid4().hex[:8]
    task_key = (chat_id, task_id)
    CANCELLED_TASKS.discard(task_key)
    title = ENHANCE_TITLES[effect]
    prog = ActiveProgress(label=title, started_at=time.monotonic(), task_key=task_key)
    ACTIVE_TASKS[task_key] = prog

    status = await message.answer(format_status_message(prog), reply_markup=stop_task_kb(task_id))
    anim_task = asyncio.create_task(animate_status_message(status, prog))
    try:
        caption_support = f"\nСаппорт: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
        if effect == "mp3_pro":
            output_path = await render_audio_mp3(job, pro=True, progress=prog)
            check_not_cancelled(task_key)
            size_mb = output_path.stat().st_size / (1024 * 1024)
            await send_media_safe(
                message,
                output_path,
                "audio",
                caption=f"🎛️ Звук выровнен в 320k ({size_mb:.1f} МБ) — звучит плотно.{caption_support}",
                progress=prog,
            )
        else:
            output_path = await render_enhance(job, effect, progress=prog)
            check_not_cancelled(task_key)
            size_mb = output_path.stat().st_size / (1024 * 1024)
            place = "в ленту" if mode == "video" else "файлом"
            await send_media_safe(
                message,
                output_path,
                mode,
                caption=f"🔥 {title} готов ({place}, {size_mb:.1f} МБ).{caption_support}",
                reply_markup=upsells_kb(job.job_id),
                progress=prog,
            )
    except TaskCancelledError:
        try:
            await status.edit_text(f"🛑 Тормознули. <i>{SUPPORT_LINE}</i>")
        except Exception:
            pass
        return
    except Exception as exc:
        logger.exception("Enhance failed")
        try:
            await status.edit_text(
                f"Не вывезло ({html.escape(title)}): {html.escape(str(exc))}\n"
                f"<i>{SUPPORT_LINE}</i>"
            )
        except Exception:
            pass
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop(task_key, None)
        CANCELLED_TASKS.discard(task_key)

    try:
        await status.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("stop:"))
async def on_stop_task(callback: CallbackQuery) -> None:
    _, task_id = callback.data.split(":", 1)
    chat_id = callback.message.chat.id
    task_key = (chat_id, task_id)

    CANCELLED_TASKS.add(task_key)
    prog = ACTIVE_TASKS.get(task_key)
    if prog:
        prog.done = True

    await terminate_task_procs(task_key)
    await callback.answer("Стопаю...")

    try:
        await callback.message.edit_text(f"🛑 Остановлено. <i>{SUPPORT_LINE}</i>")
    except Exception:
        pass


@router.message(CommandStart())
async def cmd_start(message: Message, bot: Bot) -> None:
    user = message.from_user
    is_new = await STORAGE.touch_user(user, is_start=True)

    # Проверяем реферальную ссылку вида /start ref_123456
    ref_note = ""
    parts = (message.text or "").split(maxsplit=1)
    if is_new and user and len(parts) > 1 and parts[1].startswith("ref_"):
        raw_ref = parts[1][4:].strip()
        if raw_ref.isdigit():
            referrer_id = int(raw_ref)
            applied = await STORAGE.apply_referral_if_eligible(user.id, referrer_id)
            if applied:
                ref_note = f" (пришёл по рефералке от {referrer_id})"
                try:
                    await bot.send_message(
                        referrer_id,
                        f"🎁 По твоей ссылке зашёл друг! Накинул тебе "
                        f"<b>+{REF_BONUS_PER_FRIEND}</b> бесплатный PRO-прогон (4K / 120 FPS / MP3 PRO).",
                    )
                except Exception:
                    pass

    await STORAGE.log_activity(user, "start", f"/start{ref_note}")
    tag = "новенький" if is_new else "вернулся"
    await notify_admin_activity(bot, user, f"Нажал /start ({tag}){ref_note}")

    await message.answer(
        "Йо, кидай ссылку на TikTok, Reels, Shorts или Pinterest — заберём без лишнего шума.\n\n"
        "База летит бесплатно, а за приглашённого друга (/ref) даём бесплатный PRO-прогон!\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("ref"))
async def cmd_ref(message: Message, bot: Bot) -> None:
    user = message.from_user
    if not user:
        return
    await STORAGE.touch_user(user, is_start=False)
    me = await bot.get_me()
    ref_link = f"https://t.me/{me.username}?start=ref_{user.id}"
    refs, bonuses = await STORAGE.get_referral_stats(user.id)
    await message.answer(
        f"🎁 <b>Зови друзей — забирай PRO бесплатно</b>\n\n"
        f"Твоя ссылка:\n<code>{ref_link}</code>\n\n"
        f"• Приглашено: <b>{refs}</b>\n"
        f"• Свободных PRO-бонусов: <b>{bonuses}</b>\n\n"
        f"За каждого нового друга прилетает <b>+{REF_BONUS_PER_FRIEND}</b> бесплатный прогон "
        "(4K, 120 FPS или MP3 PRO — спишется сам вместо звёзд)."
    )


@router.message(Command("ban"))
async def cmd_ban(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: <code>/ban &lt;user_id&gt;</code>")
        return
    target_id = int(parts[1])
    if target_id == ADMIN_ID:
        await message.answer("Себя банить нельзя.")
        return
    await STORAGE.set_ban(target_id, True)
    await message.answer(f"🚫 Пользователь <code>{target_id}</code> забанен.")


@router.message(Command("unban"))
async def cmd_unban(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: <code>/unban &lt;user_id&gt;</code>")
        return
    target_id = int(parts[1])
    await STORAGE.set_ban(target_id, False)
    await message.answer(f"✅ Пользователь <code>{target_id}</code> разбанен.")


@router.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    total_users, started_users, banned_users, total_logs = await STORAGE.get_stats()
    await message.answer(
        f"📊 <b>Стата</b>\n"
        f"• Людей: <b>{total_users}</b>\n"
        f"• Жмякнули /start: <b>{started_users}</b>\n"
        f"• В бане: <b>{banned_users}</b>\n"
        f"• Событий в логе: <b>{total_logs}</b>\n"
        f"• Команды: /users [N], /logs [N], /ban &lt;id&gt;, /unban &lt;id&gt;, /refund"
    )


@router.message(Command("users"))
async def cmd_users(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    limit = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 20
    limit = max(1, min(limit, 50))
    rows = await STORAGE.get_recent_users(limit=limit)
    if not rows:
        await message.answer("Пока пусто.")
        return

    lines = [f"👥 <b>Последние ({len(rows)})</b>:"]
    for r in rows:
        uname = f"@{html.escape(r['username'])}" if r["username"] else "без @"
        name = html.escape(" ".join(p for p in (r["first_name"], r["last_name"]) if p) or "—")
        st = "✅" if r["started_at"] else "—"
        ban_tag = " 🚫" if r["is_banned"] else ""
        lines.append(
            f"• <code>{r['user_id']}</code>{ban_tag} · {uname} · {name} · "
            f"start:{st} · refs:{r['referrals_count']} · bon:{r['bonus_credits']} · msgs:{r['messages_count']}"
        )
    await message.answer("\n".join(lines))


@router.message(Command("logs"))
async def cmd_logs(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    limit = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 25
    limit = max(1, min(limit, 50))
    rows = await STORAGE.get_recent_logs(limit=limit)
    if not rows:
        await message.answer("Логов пока нет.")
        return

    lines = [f"📝 <b>Лента ({len(rows)})</b>:"]
    for r in rows:
        uname = f"@{html.escape(r['username'])}" if r["username"] else f"id:{r['user_id']}"
        content = html.escape(r["content"].replace("\n", " "))[:140]
        lines.append(f"• [{html.escape(r['kind'])}] <b>{uname}</b>: {content}")
    await message.answer("\n".join(lines)[:4000])


@router.message(Command("refund"))
async def cmd_refund(message: Message, bot: Bot) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit():
        await message.answer(
            "Формат: /refund &lt;user_id&gt; &lt;charge_id&gt;\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
        return
    user_id = int(parts[1])
    charge_id = parts[2].strip()
    ok = await bot.refund_star_payment(
        user_id=user_id,
        telegram_payment_charge_id=charge_id,
    )
    if ok:
        await STORAGE.mark_refunded(charge_id)
        await message.answer("Звёзды вернул.")
    else:
        await message.answer(f"Возврат не прошёл. <i>{SUPPORT_LINE}</i>")


@router.message(F.text)
async def handle_text_or_link(message: Message, bot: Bot) -> None:
    user = message.from_user
    user_id = user.id if user else 0
    text = (message.text or "").strip()
    await STORAGE.touch_user(user, is_start=False)

    match = URL_RE.search(text)
    if match:
        url = match.group(0)
        await STORAGE.log_activity(user, "link", url)
        await notify_admin_activity(
            bot, user, f"Кинул ссылку: <code>{html.escape(url)}</code>"
        )
    else:
        await STORAGE.log_activity(user, "text", text)
        await notify_admin_activity(
            bot, user, f"Написал: {html.escape(text[:500])}"
        )

    if not match:
        chat_id = message.chat.id
        active = [
            t for (cid, _), t in ACTIVE_TASKS.items() if cid == chat_id and not t.done
        ]
        if active:
            await message.answer("\n\n".join(format_progress_reply(t) for t in active))
            return
        await message.answer(
            "Нужна нормальная ссылка — TikTok, Insta, Pinterest или YouTube.\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
        return

    url = match.group(0)
    job_id = uuid.uuid4().hex[:10]
    work_dir = Path(tempfile.mkdtemp(prefix=f"nomark_{job_id}_"))
    job = JobRecord(
        job_id=job_id,
        user_id=user_id,
        url=url,
        work_dir=work_dir,
        source_path=None,
        created_at=time.time(),
    )
    await STORAGE.save_job(job)

    kb = pinterest_menu_kb(job_id) if is_pinterest_url(url) else format_menu_kb(job_id)
    await message.answer(
        "Поймал. В каком вайбе забираем?",
        reply_markup=kb,
    )


@router.message()
async def handle_non_text(message: Message, bot: Bot) -> None:
    user = message.from_user
    await STORAGE.touch_user(user, is_start=False)
    ctype = message.content_type
    detail = f"media:{ctype}"
    if message.caption:
        detail += f" ({message.caption[:120]})"
    await STORAGE.log_activity(user, "media", detail)
    await notify_admin_activity(bot, user, f"Кинул медиа: <code>{html.escape(detail)}</code>")


@router.callback_query(F.data.startswith("pin_img:"))
async def on_pinterest_image(callback: CallbackQuery, bot: Bot) -> None:
    _, job_id = callback.data.split(":", 1)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Ссылка протухла, кинь заново.", show_alert=True)
        return

    user = callback.from_user
    await STORAGE.touch_user(user, is_start=False)
    await STORAGE.log_activity(user, "action", f"pin_img:{job.url}")
    await notify_admin_activity(bot, user, f"Тянет пикчу Pinterest: {html.escape(job.url)}")

    chat_id = callback.message.chat.id
    task_id = uuid.uuid4().hex[:8]
    task_key = (chat_id, task_id)
    CANCELLED_TASKS.discard(task_key)
    prog = ActiveProgress(label="Пикча Pinterest", started_at=time.monotonic(), task_key=task_key)
    ACTIVE_TASKS[task_key] = prog

    await callback.answer()
    status = await callback.message.answer(format_status_message(prog), reply_markup=stop_task_kb(task_id))
    anim_task = asyncio.create_task(animate_status_message(status, prog))

    try:
        job.work_dir.mkdir(parents=True, exist_ok=True)
        photo_path = await fetch_pinterest_image(job.url, job.work_dir)
        check_not_cancelled(task_key)
        if not photo_path or not photo_path.exists():
            raise RuntimeError("Картинку не нашли на странице.")
        mb = photo_path.stat().st_size / (1024 * 1024)
        caption_support = f"\nСаппорт: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
        await send_media_safe(
            callback.message,
            photo_path,
            "photo",
            caption=f"📸 Держи ({mb:.2f} МБ).{caption_support}",
            progress=prog,
        )
    except TaskCancelledError:
        try:
            await status.edit_text(f"🛑 Стопанули. <i>{SUPPORT_LINE}</i>")
        except Exception:
            pass
        return
    except Exception as exc:
        logger.exception("Pinterest photo failed")
        try:
            await status.edit_text(
                f"Не вышло забрать пикчу: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>"
            )
        except Exception:
            pass
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop(task_key, None)
        CANCELLED_TASKS.discard(task_key)

    try:
        await status.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("wm_free:"))
async def on_watermark_free(callback: CallbackQuery, bot: Bot) -> None:
    _, job_id = callback.data.split(":", 1)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Ссылка протухла, кинь заново.", show_alert=True)
        return

    user = callback.from_user
    await STORAGE.touch_user(user, is_start=False)
    await STORAGE.log_activity(user, "action", f"wm_free:{job.url}")
    await notify_admin_activity(bot, user, f"Базовая рамка: {html.escape(job.url)}")

    chat_id = callback.message.chat.id
    task_id = uuid.uuid4().hex[:8]
    task_key = (chat_id, task_id)
    CANCELLED_TASKS.discard(task_key)
    prog = ActiveProgress(label="Рамка", started_at=time.monotonic(), task_key=task_key)
    ACTIVE_TASKS[task_key] = prog

    await callback.answer("Накидываю рамку...")
    status = await callback.message.answer(format_status_message(prog), reply_markup=stop_task_kb(task_id))
    anim_task = asyncio.create_task(animate_status_message(status, prog))

    try:
        path = await render_watermark_video(job, progress=prog)
        check_not_cancelled(task_key)
        mb = path.stat().st_size / (1024 * 1024)
        await send_media_safe(
            callback.message,
            path,
            "video",
            caption=f"🖼️ Готово с рамкой ({mb:.1f} МБ).",
            reply_markup=upsells_kb(job_id),
            progress=prog,
        )
    except TaskCancelledError:
        try:
            await status.edit_text(f"🛑 Стопанули. <i>{SUPPORT_LINE}</i>")
        except Exception:
            pass
        return
    except Exception as exc:
        try:
            await status.edit_text(f"Ошибка рамки: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>")
        except Exception:
            pass
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop(task_key, None)
        CANCELLED_TASKS.discard(task_key)

    try:
        await status.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("dl:"))
async def on_download_format(callback: CallbackQuery, bot: Bot) -> None:
    _, fmt, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Ссылка протухла, кинь заново.", show_alert=True)
        return

    user = callback.from_user
    await STORAGE.touch_user(user, is_start=False)
    await STORAGE.log_activity(user, "action", f"dl:{fmt}:{job.url}")
    await notify_admin_activity(
        bot, user, f"Выбрал <b>{html.escape(fmt)}</b> для {html.escape(job.url)}"
    )

    chat_id = callback.message.chat.id
    task_id = uuid.uuid4().hex[:8]
    task_key = (chat_id, task_id)
    CANCELLED_TASKS.discard(task_key)
    labels = {
        "vid720": "720p",
        "vid1080": "1080p",
        "doc720": "Raw 720p",
        "doc1080": "Raw 1080p",
        "mp3": "MP3 192k",
    }
    title = labels.get(fmt, fmt)
    prog = ActiveProgress(label=title, started_at=time.monotonic(), task_key=task_key)
    ACTIVE_TASKS[task_key] = prog

    await callback.answer()
    status = await callback.message.answer(format_status_message(prog), reply_markup=stop_task_kb(task_id))
    anim_task = asyncio.create_task(animate_status_message(status, prog))

    try:
        if fmt in ("vid720", "vid1080", "doc720", "doc1080"):
            height = 720 if "720" in fmt else 1080
            as_file = fmt.startswith("doc")
            mode: Literal["document", "video"] = "document" if as_file else "video"
            path = await render_video_resolution(job, height, as_file=as_file, progress=prog)
            check_not_cancelled(task_key)
            mb = path.stat().st_size / (1024 * 1024)
            await send_media_safe(
                callback.message,
                path,
                mode,
                caption=f"✨ Готово ({mb:.1f} МБ) — хошь ещё прокачать?",
                reply_markup=upsells_kb(job_id),
                progress=prog,
            )
        elif fmt == "mp3":
            path = await render_audio_mp3(job, pro=False, progress=prog)
            check_not_cancelled(task_key)
            mb = path.stat().st_size / (1024 * 1024)
            caption_support = f"\nСаппорт: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
            await send_media_safe(
                callback.message,
                path,
                "audio",
                caption=f"🎧 MP3 192k ({mb:.1f} МБ).{caption_support}",
                progress=prog,
            )
    except TaskCancelledError:
        try:
            await status.edit_text(f"🛑 Стопанули. <i>{SUPPORT_LINE}</i>")
        except Exception:
            pass
        return
    except Exception as exc:
        logger.exception("Download failed")
        try:
            await status.edit_text(
                f"Не вывезло: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>"
            )
        except Exception:
            pass
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop(task_key, None)
        CANCELLED_TASKS.discard(task_key)

    try:
        await status.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("enh_menu:"))
async def on_enhance_menu(callback: CallbackQuery) -> None:
    _, effect, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Ссылка протухла, кинь заново.", show_alert=True)
        return

    await callback.answer()
    title = ENHANCE_TITLES.get(effect, effect)
    stars = effect_price_stars(effect)
    price_note = f" · {stars}⭐" if stars > 0 else " · фри"
    await callback.message.answer(
        f"<b>{html.escape(title)}</b>{price_note} — как кидать?",
        reply_markup=enhance_choice_kb(effect, job_id),
    )


@router.callback_query(F.data.startswith("enh_send:"))
async def on_enhance_send(callback: CallbackQuery, bot: Bot) -> None:
    _, effect, mode_short, job_id = callback.data.split(":", 3)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Ссылка протухла, кинь заново.", show_alert=True)
        return

    if effect not in ("4k", "90", "120", "mp3_pro"):
        await callback.answer("Не тот режим.", show_alert=True)
        return

    mode: Literal["document", "video"] = "document" if mode_short == "doc" else "video"
    user = callback.from_user
    user_id = user.id if user else 0
    stars = effect_price_stars(effect)

    await STORAGE.touch_user(user, is_start=False)
    await STORAGE.log_activity(user, "enhance", f"{effect}:{mode}:{job.url}")
    await notify_admin_activity(
        bot, user, f"Жмёт {html.escape(effect)} ({mode}) для {html.escape(job.url)}"
    )

    if stars > 0 and not is_admin_user(user_id):
        if await STORAGE.consume_bonus_credit(user_id):
            await callback.answer("Списал 1 бонус за друга!")
            await callback.message.answer("🎁 Пошёл бесплатный PRO-прогон за приглашённого друга.")
            await execute_enhance_and_send(callback.message, job, effect, mode)
            return

        await callback.answer()
        payload = json.dumps(
            {
                "effect": effect,
                "mode": mode,
                "job_id": job_id,
                "url": job.url,
            }
        )
        title = ENHANCE_TITLES[effect]
        await bot.send_invoice(
            chat_id=callback.message.chat.id,
            title=title,
            description=f"Прокачка {title} в NoMark.",
            payload=payload,
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice(label=title, amount=stars)],
        )
        return

    await callback.answer("Погнали...")
    await execute_enhance_and_send(callback.message, job, effect, mode)


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    try:
        if pre_checkout_query.currency != "XTR":
            await pre_checkout_query.answer(ok=False, error_message="Нужны звёзды XTR.")
            return
        data = json.loads(pre_checkout_query.invoice_payload)
        effect = data.get("effect")
        if effect not in PAID_EFFECTS or not data.get("url"):
            await pre_checkout_query.answer(ok=False, error_message="Битый заказ.")
            return
        expected_stars = effect_price_stars(effect)
        if pre_checkout_query.total_amount < expected_stars:
            await pre_checkout_query.answer(ok=False, error_message="Мало звёзд.")
            return
        await pre_checkout_query.answer(ok=True)
    except Exception:
        await pre_checkout_query.answer(ok=False, error_message="Сбой проверки.")


@router.message(F.successful_payment)
async def on_successful_payment(message: Message, bot: Bot) -> None:
    payment = message.successful_payment
    if not payment or payment.currency != "XTR":
        return

    try:
        data = json.loads(payment.invoice_payload)
    except Exception:
        await message.answer(f"Звёзды дошли, но заказ не прочитался. <i>{SUPPORT_LINE}</i>")
        return

    effect = data.get("effect")
    mode = data.get("mode")
    job_id = data.get("job_id")
    url = data.get("url")
    user = message.from_user
    user_id = user.id if user else 0

    if effect not in PAID_EFFECTS or mode not in ("document", "video") or not job_id or not url:
        await message.answer(f"Звёзды дошли, но данных задачи не хватило. <i>{SUPPORT_LINE}</i>")
        return

    is_new = await STORAGE.record_payment_if_new(
        charge_id=payment.telegram_payment_charge_id,
        user_id=user_id,
        job_id=job_id,
        effect=effect,
        mode=mode,
        amount=payment.total_amount,
    )
    if not is_new:
        return

    await STORAGE.log_activity(user, "payment", f"{payment.total_amount} XTR · {effect}")
    await notify_admin_activity(
        bot, user, f"Занёс <b>{payment.total_amount}⭐</b> за {html.escape(effect)}"
    )

    job = await STORAGE.get_job(job_id)
    if not job:
        work_dir = Path(tempfile.mkdtemp(prefix=f"nomark_{job_id}_"))
        job = JobRecord(
            job_id=job_id,
            user_id=user_id,
            url=url,
            work_dir=work_dir,
            source_path=None,
            created_at=time.time(),
        )
        await STORAGE.save_job(job)

    await execute_enhance_and_send(message, job, effect, mode)


async def cleanup_loop() -> None:
    while True:
        await asyncio.sleep(900)
        expired = await STORAGE.pop_expired_jobs(time.time() - JOB_TTL_SECONDS)
        for job in expired:
            shutil.rmtree(job.work_dir, ignore_errors=True)
            JOB_LOCKS.pop(job.job_id, None)


async def main() -> None:
    prepare_cookies_file()
    bot = create_bot()
    dp = Dispatcher()
    dp.message.middleware(DeduplicateUpdatesMiddleware())
    dp.callback_query.middleware(DeduplicateUpdatesMiddleware())
    dp.message.middleware(BanCheckMiddleware())
    dp.callback_query.middleware(BanCheckMiddleware())
    dp.include_router(router)

    await bot.delete_webhook(drop_pending_updates=True)

    cleaner = asyncio.create_task(cleanup_loop())
    try:
        await dp.start_polling(bot)
    finally:
        cleaner.cancel()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
