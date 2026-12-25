import asyncio
import hashlib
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from aiogram import Bot, Dispatcher, F, Router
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
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("nomark-bot")

router = Router()

URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
RANGE_RE = re.compile(r"(\d{1,2}:\d{2}(?::\d{2})?)\s*[-–]\s*(\d{1,2}:\d{2}(?::\d{2})?)")
YT_PROGRESS_RE = re.compile(
    r"\[download\]\s+(\d+(?:\.\d+)?)%.*?ETA\s+(\d+:\d+(?::\d+)?)"
)

UPSCALE_4K_STARS = int(os.getenv("UPSCALE_4K_STARS", "15"))
PACK_3_4K_STARS = int(os.getenv("PACK_3_4K_STARS", "35"))
HEAVY_PRESET_STARS = int(os.getenv("HEAVY_PRESET_STARS", "5"))
MAX_HEAVY_CONCURRENCY = max(1, int(os.getenv("MAX_HEAVY_CONCURRENCY", "2")))
JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_HOURS", "6")) * 3600
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_HOURS", "12")) * 3600
MIN_FREE_TMP_MB = max(128, int(os.getenv("MIN_FREE_TMP_MB", "512")))
BASE_DIR = Path(os.getenv("WORK_BASE_DIR", "./data")).resolve()
DB_PATH = Path(os.getenv("DB_PATH", str(BASE_DIR / "nomark_bot.db")))
CACHE_DIR = Path(os.getenv("CACHE_DIR", "./cache")).resolve()

DEFAULT_ADMIN_ID = 6040416043
_admin_raw = os.getenv("ADMIN_ID", "").strip()
ADMIN_ID: int = int(_admin_raw) if _admin_raw.isdigit() else DEFAULT_ADMIN_ID

ADMIN_CONTACT = os.getenv("ADMIN_CONTACT", "поддержка").strip()
SUPPORT_LINE = f"По всем вопросам: {html.escape(ADMIN_CONTACT)}"

HEAVY_SEMAPHORE = asyncio.Semaphore(MAX_HEAVY_CONCURRENCY)

HAS_DRAWTEXT = False
HAS_WHISPER = False

ENHANCE_TITLES: dict[str, str] = {
    "4k": "Апскейл 4K",
    "90": "90 FPS (HQ)",
    "120": "120 FPS (HQ)",
}

HEAVY_EFFECT_TITLES: dict[str, str] = {
    "mirror": "Зеркало",
    "reverse": "Реверс",
    "blur916": "9:16 размытие",
    "square11": "Квадрат 1:1",
    "pad916": "9:16 с полями",
    "speed125": "Ускорение 1.25x",
    "speed15": "Ускорение 1.5x",
    "slo08": "Лёгкий slo-mo 0.8x",
    "loop": "Луп x3",
    "vhs": "VHS / ретро",
    "compare": "Сравнение до/после",
    "sheet": "Сетка кадров",
    "watermark": "Знак канала",
    "loudnorm": "Нормализация звука",
    "nosilence": "Без тишины",
    "bass": "Bass Boost",
    "nightcore": "Nightcore",
    "slowed": "Slowed",
    "voice": "Голосовое .ogg",
    "fit10": "Сжатие до 10 МБ",
    "fit50": "Сжатие до 50 МБ",
    "concat": "Склейка с прошлым",
    "subtitles": "Авто-субтитры",
}

CLOCK_FRAMES = ("⏳", "⌛")
TIMER_FRAMES = ("⏱", "⏲")
JOB_LOCKS: dict[str, asyncio.Lock] = {}
ACTIVE_PROCS: dict[str, set[asyncio.subprocess.Process]] = {}
CANCELLED_TASKS: set[str] = set()
USER_QUEUES: dict[int, asyncio.Queue[tuple[Message, str, bool, tuple[float, float] | None, bool]]] = {}
USER_WORKERS: dict[int, asyncio.Task] = {}

SEEN_MESSAGES: dict[tuple[int, int], float] = {}
SEEN_CALLBACKS: dict[tuple[int, str], float] = {}


def is_duplicate_message(chat_id: int, message_id: int, ttl: float = 30.0) -> bool:
    now = time.monotonic()
    for k, ts in list(SEEN_MESSAGES.items()):
        if now - ts > ttl:
            SEEN_MESSAGES.pop(k, None)
    key = (chat_id, message_id)
    if key in SEEN_MESSAGES:
        return True
    SEEN_MESSAGES[key] = now
    return False


def is_duplicate_callback(user_id: int, data: str, ttl: float = 2.5) -> bool:
    now = time.monotonic()
    for k, ts in list(SEEN_CALLBACKS.items()):
        if now - ts > ttl:
            SEEN_CALLBACKS.pop(k, None)
    key = (user_id, data)
    if key in SEEN_CALLBACKS:
        return True
    SEEN_CALLBACKS[key] = now
    return False


@dataclass
class ActiveProgress:
    task_id: str
    job_id: str
    label: str
    started_at: float
    stage: str = "скачивание"
    stage_started_at: float = 0.0
    duration_sec: float = 0.0
    processed_sec: float = 0.0
    percent: float | None = None
    eta_sec: int | None = None
    smoothed_speed: float | None = None
    attempt: int = 1
    uploading: bool = False
    cancelled: bool = False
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
    save_chat_id: int | None = None


class TaskCancelledError(Exception):
    pass


class Storage:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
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
                    save_chat_id INTEGER,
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
                    referred_by INTEGER,
                    free_4k_credits INTEGER NOT NULL DEFAULT 0,
                    heavy_credits INTEGER NOT NULL DEFAULT 0,
                    downloads_count INTEGER NOT NULL DEFAULT 0,
                    mp3_count INTEGER NOT NULL DEFAULT 0,
                    remux_1080_count INTEGER NOT NULL DEFAULT 0,
                    saved_bytes INTEGER NOT NULL DEFAULT 0,
                    streak_days INTEGER NOT NULL DEFAULT 0,
                    last_active_day TEXT,
                    last_daily_day TEXT,
                    quiet_hours INTEGER NOT NULL DEFAULT 1,
                    default_preset TEXT NOT NULL DEFAULT 'vid1080',
                    last_job_id TEXT,
                    prev_job_id TEXT,
                    created_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS promos (
                    code TEXT PRIMARY KEY,
                    uses_left INTEGER NOT NULL,
                    free_4k INTEGER NOT NULL DEFAULT 1,
                    created_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS promo_redemptions (
                    code TEXT NOT NULL,
                    user_id INTEGER NOT NULL,
                    redeemed_at REAL NOT NULL,
                    PRIMARY KEY (code, user_id)
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS format_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    fmt TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS url_cache (
                    url_hash TEXT PRIMARY KEY,
                    file_path TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )

    @staticmethod
    def _today_str() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")

    async def ensure_user(self, user_id: int, referrer_id: int | None = None) -> None:
        today = self._today_str()
        async with self.lock:
            row = self.conn.execute(
                "SELECT user_id, last_active_day, streak_days FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            if row is None:
                ref = referrer_id if (referrer_id and referrer_id != user_id) else None
                bonus = 1 if ref else 0
                with self.conn:
                    self.conn.execute(
                        """
                        INSERT INTO users (
                            user_id, referred_by, free_4k_credits, streak_days, last_active_day, created_at
                        )
                        VALUES (?, ?, ?, 1, ?, ?)
                        """,
                        (user_id, ref, bonus, today, time.time()),
                    )
                    if ref:
                        self.conn.execute(
                            "INSERT OR IGNORE INTO users (user_id, created_at) VALUES (?, ?)",
                            (ref, time.time()),
                        )
                        self.conn.execute(
                            "UPDATE users SET free_4k_credits = free_4k_credits + 1 WHERE user_id = ?",
                            (ref,),
                        )
            else:
                if row["last_active_day"] != today:
                    new_streak = (row["streak_days"] or 0) + 1
                    with self.conn:
                        self.conn.execute(
                            "UPDATE users SET streak_days = ?, last_active_day = ? WHERE user_id = ?",
                            (new_streak, today, user_id),
                        )

    async def set_last_job(self, user_id: int, job_id: str) -> None:
        async with self.lock:
            row = self.conn.execute(
                "SELECT last_job_id FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            prev = row["last_job_id"] if row and row["last_job_id"] != job_id else None
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, last_job_id, prev_job_id, created_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        prev_job_id = COALESCE(?, users.prev_job_id),
                        last_job_id = excluded.last_job_id
                    """,
                    (user_id, job_id, prev, time.time(), prev),
                )

    async def get_last_job_id(self, user_id: int) -> str | None:
        async with self.lock:
            row = self.conn.execute(
                "SELECT last_job_id FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
        return row["last_job_id"] if row and row["last_job_id"] else None

    async def get_prev_job_id(self, user_id: int) -> str | None:
        async with self.lock:
            row = self.conn.execute(
                "SELECT prev_job_id FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
        return row["prev_job_id"] if row and row["prev_job_id"] else None

    async def set_preset(self, user_id: int, preset: str) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, default_preset, created_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET default_preset = excluded.default_preset
                    """,
                    (user_id, preset, time.time()),
                )

    async def toggle_quiet(self, user_id: int) -> bool:
        async with self.lock:
            row = self.conn.execute(
                "SELECT quiet_hours FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            cur = 0 if (row and row["quiet_hours"]) else 1
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, quiet_hours, created_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET quiet_hours = excluded.quiet_hours
                    """,
                    (user_id, cur, time.time()),
                )
            return bool(cur)

    async def is_quiet_time(self, user_id: int) -> bool:
        async with self.lock:
            row = self.conn.execute(
                "SELECT quiet_hours FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
        if row and not row["quiet_hours"]:
            return False
        hour = datetime.now().hour
        return hour >= 23 or hour < 7

    async def record_download_stats(
        self,
        user_id: int,
        fmt: str,
        is_mp3: bool = False,
        is_remux_1080: bool = False,
        saved_bytes: int = 0,
    ) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (
                        user_id, downloads_count, mp3_count, remux_1080_count, saved_bytes, created_at
                    )
                    VALUES (?, 1, ?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        downloads_count = downloads_count + 1,
                        mp3_count = mp3_count + excluded.mp3_count,
                        remux_1080_count = remux_1080_count + excluded.remux_1080_count,
                        saved_bytes = saved_bytes + excluded.saved_bytes
                    """,
                    (
                        user_id,
                        1 if is_mp3 else 0,
                        1 if is_remux_1080 else 0,
                        max(0, saved_bytes),
                        time.time(),
                    ),
                )
                self.conn.execute(
                    "INSERT INTO format_events (fmt, created_at) VALUES (?, ?)",
                    (fmt, time.time()),
                )

    async def get_top_formats(self, days: int = 7) -> list[tuple[str, int]]:
        cutoff = time.time() - days * 86400
        async with self.lock:
            rows = self.conn.execute(
                """
                SELECT fmt, COUNT(*) AS cnt
                FROM format_events
                WHERE created_at >= ?
                GROUP BY fmt
                ORDER BY cnt DESC
                LIMIT 5
                """,
                (cutoff,),
            ).fetchall()
        return [(r["fmt"], int(r["cnt"])) for r in rows]

    async def claim_daily(self, user_id: int) -> tuple[bool, str]:
        today = self._today_str()
        async with self.lock:
            row = self.conn.execute(
                "SELECT last_daily_day FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            if row and row["last_daily_day"] == today:
                return False, "Сундук уже открыт сегодня."
            reward = (user_id + int(time.time() // 86400)) % 3
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, last_daily_day, created_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET last_daily_day = excluded.last_daily_day
                    """,
                    (user_id, today, time.time()),
                )
                if reward == 0:
                    self.conn.execute(
                        "UPDATE users SET heavy_credits = heavy_credits + 1 WHERE user_id = ?",
                        (user_id,),
                    )
                    return True, "Выпал +1 бонус на тяжёлый монтаж/эффект."
                elif reward == 1:
                    self.conn.execute(
                        "UPDATE users SET free_4k_credits = free_4k_credits + 1 WHERE user_id = ?",
                        (user_id,),
                    )
                    return True, "Выпал +1 бесплатный апскейл 4K."
                else:
                    self.conn.execute(
                        "UPDATE users SET heavy_credits = heavy_credits + 2 WHERE user_id = ?",
                        (user_id,),
                    )
                    return True, "Выпало +2 бонуса на тяжёлые эффекты."

    async def grant_credits(self, user_id: int, free_4k: int = 0, heavy: int = 0) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, free_4k_credits, heavy_credits, created_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        free_4k_credits = free_4k_credits + excluded.free_4k_credits,
                        heavy_credits = heavy_credits + excluded.heavy_credits
                    """,
                    (user_id, free_4k, heavy, time.time()),
                )

    async def consume_free_4k_credit(self, user_id: int, count: int = 1) -> bool:
        async with self.lock:
            cur = self.conn.execute(
                """
                UPDATE users
                SET free_4k_credits = free_4k_credits - ?
                WHERE user_id = ? AND free_4k_credits >= ?
                """,
                (count, user_id, count),
            )
            self.conn.commit()
            return cur.rowcount > 0

    async def consume_heavy_credit(self, user_id: int) -> bool:
        async with self.lock:
            cur = self.conn.execute(
                """
                UPDATE users
                SET heavy_credits = heavy_credits - 1
                WHERE user_id = ? AND heavy_credits > 0
                """,
                (user_id,),
            )
            self.conn.commit()
            return cur.rowcount > 0

    async def get_user_stats(self, user_id: int) -> sqlite3.Row | None:
        async with self.lock:
            return self.conn.execute(
                "SELECT * FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()

    async def create_promo(self, code: str, uses: int, free_4k: int) -> None:
        norm = code.strip().upper()
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT OR REPLACE INTO promos (code, uses_left, free_4k, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (norm, max(1, uses), max(1, free_4k), time.time()),
                )

    async def redeem_promo(self, code: str, user_id: int) -> tuple[bool, str, int]:
        norm = code.strip().upper()
        async with self.lock:
            promo = self.conn.execute(
                "SELECT code, uses_left, free_4k FROM promos WHERE code = ?", (norm,)
            ).fetchone()
            if not promo:
                return False, "Промокод не найден.", 0
            if promo["uses_left"] <= 0:
                return False, "Лимит активаций промокода исчерпан.", 0
            used = self.conn.execute(
                "SELECT 1 FROM promo_redemptions WHERE code = ? AND user_id = ?",
                (norm, user_id),
            ).fetchone()
            if used:
                return False, "Ты уже активировал этот промокод.", 0
            bonus = int(promo["free_4k"])
            with self.conn:
                self.conn.execute(
                    "UPDATE promos SET uses_left = uses_left - 1 WHERE code = ?", (norm,)
                )
                self.conn.execute(
                    "INSERT INTO promo_redemptions (code, user_id, redeemed_at) VALUES (?, ?, ?)",
                    (norm, user_id, time.time()),
                )
                self.conn.execute(
                    """
                    INSERT INTO users (user_id, free_4k_credits, created_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        free_4k_credits = free_4k_credits + excluded.free_4k_credits
                    """,
                    (user_id, bonus, time.time()),
                )
            return True, "Промокод активирован.", bonus

    async def save_job(self, job: JobRecord) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT OR REPLACE INTO jobs (job_id, user_id, url, work_dir, source_path, save_chat_id, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job.job_id,
                        job.user_id,
                        job.url,
                        str(job.work_dir),
                        str(job.source_path) if job.source_path else None,
                        job.save_chat_id,
                        job.created_at,
                    ),
                )

    async def get_job(self, job_id: str) -> JobRecord | None:
        async with self.lock:
            row = self.conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if not row:
            return None
        return JobRecord(
            job_id=row["job_id"],
            user_id=row["user_id"],
            url=row["url"],
            work_dir=Path(row["work_dir"]),
            source_path=Path(row["source_path"]) if row["source_path"] else None,
            created_at=row["created_at"],
            save_chat_id=row["save_chat_id"],
        )

    async def set_source_path(self, job_id: str, source_path: Path) -> None:
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    "UPDATE jobs SET source_path = ? WHERE job_id = ?",
                    (str(source_path), job_id),
                )

    async def get_cached_source(self, url: str) -> Path | None:
        h = hashlib.sha256(url.encode()).hexdigest()
        cutoff = time.time() - CACHE_TTL_SECONDS
        async with self.lock:
            row = self.conn.execute(
                "SELECT file_path, created_at FROM url_cache WHERE url_hash = ?", (h,)
            ).fetchone()
        if not row or row["created_at"] < cutoff:
            return None
        p = Path(row["file_path"])
        return p if p.exists() else None

    async def put_cached_source(self, url: str, src: Path) -> Path:
        h = hashlib.sha256(url.encode()).hexdigest()
        dst = CACHE_DIR / f"{h}{src.suffix or '.mp4'}"
        shutil.copy2(src, dst)
        async with self.lock:
            with self.conn:
                self.conn.execute(
                    "INSERT OR REPLACE INTO url_cache (url_hash, file_path, created_at) VALUES (?, ?, ?)",
                    (h, str(dst), time.time()),
                )
        return dst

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
            rows = self.conn.execute("SELECT * FROM jobs WHERE created_at < ?", (cutoff,)).fetchall()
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
                save_chat_id=r["save_chat_id"],
            )
            for r in rows
        ]

    async def evict_oldest_cache_entries(self, count: int = 10) -> None:
        async with self.lock:
            rows = self.conn.execute(
                "SELECT url_hash, file_path FROM url_cache ORDER BY created_at ASC LIMIT ?",
                (max(1, count),),
            ).fetchall()
            for r in rows:
                Path(r["file_path"]).unlink(missing_ok=True)
                self.conn.execute("DELETE FROM url_cache WHERE url_hash = ?", (r["url_hash"],))

    async def cleanup_cache(self, max_mb: int = 2048) -> None:
        cutoff = time.time() - CACHE_TTL_SECONDS
        async with self.lock:
            rows = self.conn.execute(
                "SELECT url_hash, file_path, created_at FROM url_cache ORDER BY created_at ASC"
            ).fetchall()
            total = 0
            kept: list[tuple[str, Path, int]] = []
            for r in rows:
                p = Path(r["file_path"])
                if r["created_at"] < cutoff or not p.exists():
                    p.unlink(missing_ok=True)
                    self.conn.execute("DELETE FROM url_cache WHERE url_hash = ?", (r["url_hash"],))
                else:
                    sz = p.stat().st_size
                    total += sz
                    kept.append((r["url_hash"], p, sz))
            limit = max_mb * 1024 * 1024
            for h, p, sz in kept:
                if total <= limit:
                    break
                p.unlink(missing_ok=True)
                self.conn.execute("DELETE FROM url_cache WHERE url_hash = ?", (h,))
                total -= sz


STORAGE = Storage(DB_PATH)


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
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения.")
    defaults = DefaultBotProperties(parse_mode=ParseMode.HTML)
    api_url = os.getenv("BOT_API_SERVER_URL", "").strip()
    if api_url:
        server = TelegramAPIServer.from_base(api_url, is_local=True)
        return Bot(token=token, session=AiohttpSession(api=server), default=defaults)
    return Bot(token=token, default=defaults)


def format_menu_kb(job_id: str, default_preset: str = "vid1080") -> InlineKeyboardMarkup:
    def lbl(code: str, text: str) -> str:
        return f"• {text}" if default_preset == code else text

    rows = [
        [
            InlineKeyboardButton(text=lbl("vid720", "▶ Видео 720p"), callback_data=f"dl:vid720:{job_id}"),
            InlineKeyboardButton(text=lbl("vid1080", "▶ Видео 1080p"), callback_data=f"dl:vid1080:{job_id}"),
        ],
        [
            InlineKeyboardButton(text=lbl("doc720", "📄 Файл 720p"), callback_data=f"dl:doc720:{job_id}"),
            InlineKeyboardButton(text=lbl("doc1080", "📄 Файл 1080p"), callback_data=f"dl:doc1080:{job_id}"),
        ],
        [
            InlineKeyboardButton(text=lbl("mp3", "🎵 Аудио MP3"), callback_data=f"dl:mp3:{job_id}"),
            InlineKeyboardButton(text="ℹ️ Инфо", callback_data=f"info:{job_id}"),
        ],
        [
            InlineKeyboardButton(
                text=f"✨ 4K ({UPSCALE_4K_STARS} ⭐)", callback_data=f"enh_menu:4k:{job_id}"
            ),
            InlineKeyboardButton(
                text=f"🎁 3×4K ({PACK_3_4K_STARS} ⭐)", callback_data=f"pack3:{job_id}"
            ),
        ],
        [
            InlineKeyboardButton(text="⚡ 90 FPS", callback_data=f"enh_menu:90:{job_id}"),
            InlineKeyboardButton(text="🚀 120 FPS", callback_data=f"enh_menu:120:{job_id}"),
        ],
        [
            InlineKeyboardButton(text="🎛 Платные пресеты", callback_data=f"heavy_menu:{job_id}"),
        ],
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def heavy_menu_kb(job_id: str) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="🪞 Зеркало", callback_data=f"heavy:{job_id}:mirror"),
            InlineKeyboardButton(text="⏪ Реверс", callback_data=f"heavy:{job_id}:reverse"),
        ],
        [
            InlineKeyboardButton(text="🌫 9:16 размытие", callback_data=f"heavy:{job_id}:blur916"),
            InlineKeyboardButton(text="⬜ 1:1", callback_data=f"heavy:{job_id}:square11"),
        ],
        [
            InlineKeyboardButton(text="⚡ 1.25x", callback_data=f"heavy:{job_id}:speed125"),
            InlineKeyboardButton(text="🐢 Slo-mo 0.8x", callback_data=f"heavy:{job_id}:slo08"),
        ],
        [
            InlineKeyboardButton(text="🔁 Луп x3", callback_data=f"heavy:{job_id}:loop"),
            InlineKeyboardButton(text="📼 VHS", callback_data=f"heavy:{job_id}:vhs"),
        ],
        [
            InlineKeyboardButton(text="🔊 Loudnorm", callback_data=f"heavy:{job_id}:loudnorm"),
            InlineKeyboardButton(text="🎙 Голосовое", callback_data=f"heavy:{job_id}:voice"),
        ],
        [
            InlineKeyboardButton(text="📉 ≤10 МБ", callback_data=f"heavy:{job_id}:fit10"),
            InlineKeyboardButton(text="📉 ≤50 МБ", callback_data=f"heavy:{job_id}:fit50"),
        ],
        [
            InlineKeyboardButton(text="🔍 До/после", callback_data=f"heavy:{job_id}:compare"),
            InlineKeyboardButton(text="🖼 Сетка кадров", callback_data=f"heavy:{job_id}:sheet"),
        ],
        [
            InlineKeyboardButton(text="🔗 Склейка", callback_data=f"heavy:{job_id}:concat"),
        ],
    ]
    if HAS_DRAWTEXT:
        rows[-1].append(InlineKeyboardButton(text="© Знак канала", callback_data=f"heavy:{job_id}:watermark"))
    if HAS_WHISPER:
        rows.append([InlineKeyboardButton(text="📝 Субтитры", callback_data=f"heavy:{job_id}:subtitles")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def enhance_choice_kb(effect: str, job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📄 Файл", callback_data=f"enh_send:{effect}:doc:{job_id}"),
                InlineKeyboardButton(text="🎬 Галерея", callback_data=f"enh_send:{effect}:vid:{job_id}"),
            ]
        ]
    )


def cancel_task_kb(task_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⛔ Отменить", callback_data=f"cancel:{task_id}")]]
    )


def get_clock_frame(started_at: float) -> str:
    return CLOCK_FRAMES[int((time.monotonic() - started_at) // 1.0) % len(CLOCK_FRAMES)]


def get_timer_frame(started_at: float) -> str:
    return TIMER_FRAMES[int((time.monotonic() - started_at) // 0.7) % len(TIMER_FRAMES)]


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
    marker = "▓" if (time.monotonic() - started_at) % 1.0 < 0.5 and clamped < 100.0 else "█"
    return f"[{(marker * filled) + ('░' * (width - filled))}] {clamped:.0f}%"


def stage_emoji(task: ActiveProgress) -> str:
    if task.uploading:
        return "📤"
    if "скач" in task.stage:
        return "📥"
    if "копир" in task.stage:
        return "📦"
    return "⚙️"


def format_progress_reply(task: ActiveProgress) -> str:
    clock = get_clock_frame(task.started_at)
    timer = get_timer_frame(task.started_at)
    ico = stage_emoji(task)
    elapsed = int(time.monotonic() - task.started_at)
    label = html.escape(task.label)
    stage = html.escape(task.stage)
    if task.uploading:
        return (
            f"{clock} {ico} {label} (отправка)\n"
            f"{build_animated_bar(100.0, task.started_at)} · {timer} {elapsed} сек\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
    if task.percent is not None:
        rem = max(0.0, 100.0 - task.percent)
        eta = f" ({timer} ~{task.eta_sec} сек)" if (task.eta_sec is not None and task.percent < 100.0) else ""
        return (
            f"{clock} {ico} {label} ({stage})\n"
            f"{build_animated_bar(task.percent, task.started_at)} · {elapsed} сек · осталось ~{rem:.0f}%{eta}\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
    return (
        f"{clock} {ico} {label} ({stage})\n"
        f"{build_animated_bar(None, task.started_at)} · {timer} {elapsed} сек\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


def format_status_message(task: ActiveProgress) -> str:
    clock = get_clock_frame(task.started_at)
    timer = get_timer_frame(task.started_at)
    ico = stage_emoji(task)
    elapsed = int(time.monotonic() - task.started_at)
    label = html.escape(task.label)
    stage = html.escape(task.stage)
    if task.uploading:
        return f"{clock} {ico} {label}\nОтправка · {timer} {elapsed} сек\n<i>{SUPPORT_LINE}</i>"
    eta = f" · {timer} ~{task.eta_sec} сек" if (task.eta_sec is not None and (task.percent or 0.0) < 100.0) else ""
    return (
        f"{clock} {ico} {label} ({stage})\n"
        f"{build_animated_bar(task.percent, task.started_at)} · {elapsed} сек{eta}\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


async def animate_status_message(status: Message, progress: ActiveProgress, interval: float = 1.6) -> None:
    last = ""
    while not progress.done:
        await asyncio.sleep(interval)
        if progress.done:
            break
        txt = format_status_message(progress)
        if txt != last:
            last = txt
            try:
                await status.edit_text(txt, reply_markup=cancel_task_kb(progress.task_id))
            except Exception:
                pass


def register_proc(task_id: str, proc: asyncio.subprocess.Process) -> None:
    ACTIVE_PROCS.setdefault(task_id, set()).add(proc)


def unregister_proc(task_id: str, proc: asyncio.subprocess.Process) -> None:
    procs = ACTIVE_PROCS.get(task_id)
    if procs:
        procs.discard(proc)
        if not procs:
            ACTIVE_PROCS.pop(task_id, None)


async def cancel_task_by_id(task_id: str) -> bool:
    CANCELLED_TASKS.add(task_id)
    for prog in ACTIVE_TASKS.values():
        if prog.task_id == task_id:
            prog.cancelled = True
    procs = list(ACTIVE_PROCS.get(task_id, ()))
    for proc in procs:
        try:
            proc.terminate()
        except Exception:
            pass
    await asyncio.sleep(0.3)
    for proc in procs:
        if proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
    return bool(procs) or any(p.task_id == task_id for p in ACTIVE_TASKS.values())


def parse_eta_to_sec(eta_str: str) -> int | None:
    try:
        nums = [int(p) for p in eta_str.split(":")]
    except ValueError:
        return None
    return nums[0] * 60 + nums[1] if len(nums) == 2 else (nums[0] * 3600 + nums[1] * 60 + nums[2] if len(nums) == 3 else None)


def parse_time_to_sec(raw: str) -> float | None:
    raw = raw.strip()
    if raw.replace(".", "", 1).isdigit():
        return float(raw)
    try:
        nums = [float(p) for p in raw.split(":")]
    except ValueError:
        return None
    return nums[0] * 60 + nums[1] if len(nums) == 2 else (nums[0] * 3600 + nums[1] * 60 + nums[2] if len(nums) == 3 else None)


async def run_cmd(*args: str, task_id: str | None = None) -> tuple[int, str, str]:
    if task_id and task_id in CANCELLED_TASKS:
        raise TaskCancelledError("Задача отменена.")
    proc = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    if task_id:
        register_proc(task_id, proc)
    try:
        out, err = await proc.communicate()
    finally:
        if task_id:
            unregister_proc(task_id, proc)
    if task_id and task_id in CANCELLED_TASKS:
        raise TaskCancelledError("Задача отменена.")
    return proc.returncode, out.decode(errors="ignore"), err.decode(errors="ignore")


async def detect_capabilities() -> None:
    global HAS_DRAWTEXT, HAS_WHISPER
    HAS_WHISPER = shutil.which("whisper") is not None
    rc, out, _ = await run_cmd("ffmpeg", "-hide_banner", "-filters")
    HAS_DRAWTEXT = rc == 0 and " drawtext " in f" {out} "
    logger.info("Capabilities: drawtext=%s whisper=%s", HAS_DRAWTEXT, HAS_WHISPER)


async def ensure_tmp_space() -> None:
    check_dir = CACHE_DIR if CACHE_DIR.exists() else Path(".")
    free_mb = shutil.disk_usage(check_dir).free / 1048576
    if free_mb >= MIN_FREE_TMP_MB:
        return
    logger.warning("Low disk space (%.1f MB), cleaning expired jobs and cache", free_mb)
    expired = await STORAGE.pop_expired_jobs(time.time() - 600)
    for job in expired:
        shutil.rmtree(job.work_dir, ignore_errors=True)
        JOB_LOCKS.pop(job.job_id, None)
    await STORAGE.cleanup_cache(max_mb=512)
    if shutil.disk_usage(check_dir).free / 1048576 < MIN_FREE_TMP_MB:
        await STORAGE.evict_oldest_cache_entries(count=15)


async def probe_duration(path: Path) -> float:
    code, out, _ = await run_cmd(
        "ffprobe", "-v", "error", "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1", str(path),
    )
    if code == 0:
        try:
            return max(0.0, float(out.strip()))
        except ValueError:
            pass
    return 0.0


async def probe_video_info(path: Path) -> tuple[str, int, int]:
    code, out, _ = await run_cmd(
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=codec_name,width,height", "-of", "csv=p=0", str(path),
    )
    if code == 0 and out.strip():
        p = out.strip().split(",")
        codec = p[0].strip() if p else ""
        w = int(p[1]) if len(p) > 1 and p[1].strip().isdigit() else 0
        h = int(p[2]) if len(p) > 2 and p[2].strip().isdigit() else 0
        return codec, w, h
    return "", 0, 0


async def probe_has_audio(path: Path) -> bool:
    code, out, _ = await run_cmd(
        "ffprobe", "-v", "error", "-select_streams", "a:0",
        "-show_entries", "stream=index", "-of", "csv=p=0", str(path),
    )
    return code == 0 and bool(out.strip())


async def normalize_clip_for_concat(
    src: Path, dst: Path, task_id: str | None = None
) -> None:
    has_audio = await probe_has_audio(src)
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(src),
    ]
    if has_audio:
        cmd += [
            "-vf", "scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:(ow-iw)/2:(oh-ih)/2,fps=30,format=yuv420p",
            "-af", "aresample=async=1:first_pts=0,aformat=sample_fmts=fltp:channel_layouts=stereo:sample_rates=48000",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
            "-c:a", "aac", "-b:a", "160k",
        ]
    else:
        cmd += [
            "-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000",
            "-vf", "scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:(ow-iw)/2:(oh-ih)/2,fps=30,format=yuv420p",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
            "-c:a", "aac", "-b:a", "160k", "-shortest",
        ]
    cmd += ["-movflags", "+faststart", str(dst)]
    rc, _, err = await run_cmd(*cmd, task_id=task_id)
    if rc != 0:
        raise RuntimeError(err[-250:] or "ошибка нормализации клипа")


async def ensure_job_ready(job: JobRecord, progress: ActiveProgress | None = None) -> JobRecord:
    await ensure_tmp_space()
    job.work_dir.mkdir(parents=True, exist_ok=True)
    async with get_job_lock(job.job_id):
        if progress and (progress.cancelled or progress.task_id in CANCELLED_TASKS):
            raise TaskCancelledError("Задача отменена.")
        if job.source_path and job.source_path.exists():
            return job
        cached = await STORAGE.get_cached_source(job.url)
        if cached:
            dst = job.work_dir / f"source{cached.suffix}"
            shutil.copy2(cached, dst)
            job.source_path = dst
            await STORAGE.set_source_path(job.job_id, dst)
            return job

        if progress:
            progress.stage = "скачивание"
            progress.stage_started_at = time.monotonic()
            progress.percent = None
            progress.eta_sec = None

        out_template = str(job.work_dir / "source.%(ext)s")
        proc = await asyncio.create_subprocess_exec(
            "yt-dlp", "--no-playlist", "--newline",
            "-f", "bv*[vcodec^=avc1]+ba/bv*+ba/b",
            "--merge-output-format", "mp4", "-o", out_template, job.url,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        if progress:
            register_proc(progress.task_id, proc)
        err_chunks: list[str] = []

        async def read_err() -> None:
            assert proc.stderr is not None
            while True:
                line = await proc.stderr.readline()
                if not line:
                    break
                err_chunks.append(line.decode(errors="ignore"))

        et = asyncio.create_task(read_err())
        assert proc.stdout is not None
        try:
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                m = YT_PROGRESS_RE.search(line.decode(errors="ignore").strip())
                if m and progress:
                    progress.percent = min(99.0, float(m.group(1)))
                    progress.eta_sec = parse_eta_to_sec(m.group(2))
        finally:
            await et
            code = await proc.wait()
            if progress:
                unregister_proc(progress.task_id, proc)
        if progress and (progress.cancelled or progress.task_id in CANCELLED_TASKS):
            raise TaskCancelledError("Задача отменена.")
        if code != 0:
            raise RuntimeError(f"Ошибка yt-dlp: {''.join(err_chunks)[-400:]}")
        matches = list(job.work_dir.glob("source.*"))
        if not matches:
            raise RuntimeError("Файл не найден после скачивания.")
        job.source_path = matches[0]
        await STORAGE.set_source_path(job.job_id, job.source_path)
        await STORAGE.put_cached_source(job.url, job.source_path)
        return job


async def run_ffmpeg_with_progress(
    args: list[str], progress: ActiveProgress | None = None, attempt: int = 1
) -> tuple[int, str]:
    if progress and (progress.cancelled or progress.task_id in CANCELLED_TASKS):
        raise TaskCancelledError("Задача отменена.")
    if progress:
        progress.stage = "обработка"
        progress.stage_started_at = time.monotonic()
        progress.attempt = attempt
        progress.eta_sec = None
        if attempt == 1:
            progress.percent = None
            progress.smoothed_speed = None
    proc = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    if progress:
        register_proc(progress.task_id, proc)
    err_chunks: list[str] = []

    async def read_err() -> None:
        assert proc.stderr is not None
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            err_chunks.append(line.decode(errors="ignore"))

    et = asyncio.create_task(read_err())
    assert proc.stdout is not None
    last_sec = 0.0
    last_ts = time.monotonic()
    try:
        while True:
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
                    spd = max(0.0, sec - last_sec) / dt
                    if spd > 0.01:
                        progress.smoothed_speed = (
                            spd
                            if progress.smoothed_speed is None
                            else 0.75 * progress.smoothed_speed + 0.25 * spd
                        )
                    last_sec, last_ts = sec, now
                    if progress.duration_sec > 0 and sec > 0:
                        pct = min(99.0, (sec / progress.duration_sec) * 100.0)
                        if progress.percent is None or pct >= progress.percent:
                            progress.percent = pct
                        if progress.smoothed_speed and (now - progress.stage_started_at) >= 2.0:
                            progress.eta_sec = int(
                                max(0.0, progress.duration_sec - sec) / progress.smoothed_speed
                            )
            elif text == "progress=end" and progress:
                progress.percent = 100.0
                progress.eta_sec = 0
    finally:
        await et
        rc = await proc.wait()
        if progress:
            unregister_proc(progress.task_id, proc)
    if progress and (progress.cancelled or progress.task_id in CANCELLED_TASKS):
        raise TaskCancelledError("Задача отменена.")
    return rc, "".join(err_chunks)


async def run_ffmpeg_safe(
    src: Path, dst: Path, vf: str, preset: str = "fast", crf: str = "18",
    bitrate: str | None = None, audio_copy: bool = False, af: str | None = None,
    progress: ActiveProgress | None = None,
) -> None:
    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(src)
    audio_args = (
        ["-c:a", "copy"]
        if audio_copy
        else [
            "-af", af or "aresample=async=1:first_pts=0",
            "-ar", "48000", "-ac", "2", "-c:a", "aac", "-b:a", "192k",
        ]
    )
    rate_args = ["-b:v", bitrate, "-maxrate", bitrate, "-bufsize", bitrate] if bitrate else ["-crf", crf]
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-progress", "pipe:1", "-nostats",
        "-i", str(src), "-vf", vf, "-pix_fmt", "yuv420p", "-c:v", "libx264", "-preset", preset,
        *rate_args, "-threads", "4", *audio_args, "-movflags", "+faststart", str(dst),
    ]
    code, err = await run_ffmpeg_with_progress(cmd, progress, attempt=1)
    if code == 0:
        return
    fb_cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-progress", "pipe:1", "-nostats",
        "-i", str(src), "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2", "-pix_fmt", "yuv420p",
        "-c:v", "libx264", "-preset", preset, *rate_args, "-threads", "4", "-an",
        "-movflags", "+faststart", str(dst),
    ]
    code2, err2 = await run_ffmpeg_with_progress(fb_cmd, progress, attempt=2)
    if code2 != 0:
        raise RuntimeError(f"{err[-200:] or err2[-200:]}")


async def render_video_resolution(
    job: JobRecord, height: int, as_file: bool = False, progress: ActiveProgress | None = None
) -> tuple[Path, bool, int]:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    src_bytes = job.source_path.stat().st_size
    dst = job.work_dir / f"{'doc' if as_file else 'vid'}_{height}p.mp4"
    if dst.exists():
        return dst, False, 0
    codec, _, src_h = await probe_video_info(job.source_path)
    allowed = ("h264", "hevc", "h265") if as_file else ("h264",)
    if codec in allowed and 0 < src_h <= height:
        if progress:
            progress.stage = "копирование потока"
            progress.stage_started_at = time.monotonic()
            progress.percent = None
            progress.eta_sec = None
        rc, _, _ = await run_cmd(
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-i", str(job.source_path), "-c", "copy", "-movflags", "+faststart", str(dst),
            task_id=progress.task_id if progress else None,
        )
        if rc == 0 and dst.exists():
            if progress:
                progress.percent = 100.0
            return dst, True, max(0, src_bytes - dst.stat().st_size)
    vf = (
        f"scale=-2:{height}:force_original_aspect_ratio=decrease:flags=lanczos,"
        "crop=trunc(iw/2)*2:trunc(ih/2)*2"
    )
    await run_ffmpeg_safe(job.source_path, dst, vf=vf, preset="veryfast", crf="18", progress=progress)
    return dst, False, 0


async def render_audio_mp3(job: JobRecord, progress: ActiveProgress | None = None) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / "audio.mp3"
    if dst.exists():
        return dst
    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(job.source_path)
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-progress", "pipe:1", "-nostats",
        "-i", str(job.source_path), "-vn", "-af", "aresample=async=1:first_pts=0",
        "-ar", "48000", "-ac", "2", "-c:a", "libmp3lame", "-b:a", "320k", str(dst),
    ]
    rc, err = await run_ffmpeg_with_progress(cmd, progress, attempt=1)
    if rc != 0:
        raise RuntimeError(f"Ошибка ffmpeg (mp3): {err[-300:]}")
    return dst


async def render_enhance(
    job: JobRecord, effect: Literal["4k", "90", "120"], progress: ActiveProgress | None = None
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / f"enh_{effect}.mp4"
    if dst.exists():
        return dst
    if effect == "4k":
        vf = (
            "scale=2160:-2:force_original_aspect_ratio=decrease:flags=lanczos,"
            "crop=trunc(iw/2)*2:trunc(ih/2)*2"
        )
    elif effect == "90":
        vf = (
            "minterpolate=fps=90:mi_mode=mci:mc_mode=aobmc:me_mode=bidir:vsbmc=1,"
            "crop=trunc(iw/2)*2:trunc(ih/2)*2"
        )
    else:
        vf = (
            "minterpolate=fps=120:mi_mode=mci:mc_mode=aobmc:me_mode=bidir:vsbmc=1,"
            "crop=trunc(iw/2)*2:trunc(ih/2)*2"
        )
    async with HEAVY_SEMAPHORE:
        await run_ffmpeg_safe(
            job.source_path, dst, vf=vf, preset="fast", crf="17", audio_copy=True, progress=progress
        )
    return dst


async def send_media_safe(
    message: Message, file_path: Path,
    mode: Literal["video", "document", "audio", "video_note", "animation"],
    caption: str | None = None, reply_markup: InlineKeyboardMarkup | None = None,
    progress: ActiveProgress | None = None, save_chat_id: int | None = None,
) -> None:
    size = file_path.stat().st_size
    if size > get_max_file_bytes():
        await message.answer(
            f"Файл слишком большой ({size / 1048576:.1f} МБ).\n<i>{SUPPORT_LINE}</i>"
        )
        return
    if progress:
        progress.uploading = True
        progress.eta_sec = None
    media = FSInputFile(file_path)
    if mode == "document":
        msg = await message.answer_document(
            media, caption=caption, disable_content_type_detection=True, reply_markup=reply_markup
        )
    elif mode == "audio":
        msg = await message.answer_audio(media, caption=caption, reply_markup=reply_markup)
    elif mode == "video_note":
        msg = await message.answer_video_note(media, reply_markup=reply_markup)
    elif mode == "animation":
        msg = await message.answer_animation(media, caption=caption, reply_markup=reply_markup)
    else:
        msg = await message.answer_video(
            media, caption=caption, supports_streaming=True, reply_markup=reply_markup
        )
    if save_chat_id:
        try:
            await msg.copy_to(save_chat_id)
        except Exception:
            pass


async def execute_enhance_and_send(
    message: Message, job: JobRecord, effect: Literal["4k", "90", "120"], mode: Literal["document", "video"]
) -> None:
    task_id = uuid.uuid4().hex[:8]
    title = ENHANCE_TITLES[effect]
    prog = ActiveProgress(task_id=task_id, job_id=job.job_id, label=title, started_at=time.monotonic())
    ACTIVE_TASKS[(message.chat.id, task_id)] = prog
    status = await message.answer(format_status_message(prog), reply_markup=cancel_task_kb(task_id))
    anim = asyncio.create_task(animate_status_message(status, prog))
    try:
        out = await render_enhance(job, effect, progress=prog)
        mb = out.stat().st_size / 1048576
        await send_media_safe(
            message, out, mode,
            caption=f"Готово: {title} ({mb:.1f} МБ)\n{SUPPORT_LINE}",
            progress=prog, save_chat_id=job.save_chat_id,
        )
        await STORAGE.record_download_stats(job.user_id, f"enh_{effect}")
    except TaskCancelledError:
        await status.edit_text(f"⛔ Задача отменена.\n<i>{SUPPORT_LINE}</i>")
        return
    except Exception as exc:
        await status.edit_text(f"Ошибка: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>")
        return
    finally:
        prog.done = True
        CANCELLED_TASKS.discard(task_id)
        anim.cancel()
        await asyncio.gather(anim, return_exceptions=True)
        ACTIVE_TASKS.pop((message.chat.id, task_id), None)
    await status.delete()


async def execute_heavy_effect(message: Message, job: JobRecord, effect: str, bot: Bot) -> None:
    task_id = uuid.uuid4().hex[:8]
    title = HEAVY_EFFECT_TITLES.get(effect, effect)
    prog = ActiveProgress(task_id=task_id, job_id=job.job_id, label=title, started_at=time.monotonic())
    ACTIVE_TASKS[(message.chat.id, task_id)] = prog
    status = await message.answer(format_status_message(prog), reply_markup=cancel_task_kb(task_id))
    anim = asyncio.create_task(animate_status_message(status, prog))
    try:
        async with HEAVY_SEMAPHORE:
            job = await ensure_job_ready(job, prog)
            assert job.source_path is not None
            dur = await probe_duration(job.source_path)
            prog.duration_sec = dur
            if effect in ("reverse", "loop") and dur > 35:
                raise RuntimeError("Для реверса и лупа лимит длительности — до 35 сек.")

            if effect == "voice":
                out = job.work_dir / f"voice_{uuid.uuid4().hex[:6]}.ogg"
                rc, _, err = await run_cmd(
                    "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                    "-i", str(job.source_path), "-vn", "-c:a", "libopus", "-b:a", "64k", str(out),
                    task_id=task_id,
                )
                if rc != 0:
                    raise RuntimeError(err[-250:])
                await bot.send_voice(message.chat.id, FSInputFile(out))
            elif effect == "sheet":
                out = job.work_dir / f"sheet_{uuid.uuid4().hex[:6]}.jpg"
                rc, _, err = await run_cmd(
                    "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                    "-i", str(job.source_path), "-vf", "fps=1/2,scale=320:-1,tile=3x3",
                    "-frames:v", "1", str(out), task_id=task_id,
                )
                if rc != 0:
                    raise RuntimeError(err[-250:])
                await message.answer_photo(FSInputFile(out), caption="Сетка кадров 3×3")
            elif effect == "compare":
                out = job.work_dir / f"cmp_{uuid.uuid4().hex[:6]}.jpg"
                f1 = job.work_dir / "c1.png"
                f2 = job.work_dir / "c2.png"
                await run_cmd(
                    "ffmpeg", "-y", "-ss", "1", "-i", str(job.source_path),
                    "-frames:v", "1", "-vf", "scale=640:-1", str(f1), task_id=task_id,
                )
                await run_cmd(
                    "ffmpeg", "-y", "-ss", "1", "-i", str(job.source_path),
                    "-frames:v", "1",
                    "-vf", "scale=1280:-1:flags=lanczos,unsharp=5:5:1.0:5:5:0.0,scale=640:-1",
                    str(f2), task_id=task_id,
                )
                rc, _, err = await run_cmd(
                    "ffmpeg", "-y", "-i", str(f1), "-i", str(f2),
                    "-filter_complex", "hstack", str(out), task_id=task_id,
                )
                if rc != 0:
                    raise RuntimeError(err[-250:])
                await message.answer_photo(FSInputFile(out), caption="Слева оригинал, справа усиление")
            elif effect == "subtitles":
                if not HAS_WHISPER:
                    raise RuntimeError("Локальный whisper не установлен.")
                rc, _, err = await run_cmd(
                    "whisper", str(job.source_path), "--model", "tiny",
                    "--output_format", "txt", "--output_dir", str(job.work_dir), task_id=task_id,
                )
                txt_files = list(job.work_dir.glob("*.txt"))
                if rc != 0 or not txt_files:
                    raise RuntimeError(err[-250:] or "не удалось распознать речь")
                txt = txt_files[0].read_text(errors="ignore")[:3500]
                await message.answer(f"📝 <b>Расшифровка:</b>\n{html.escape(txt)}")
            elif effect == "concat":
                prev_id = await STORAGE.get_prev_job_id(job.user_id)
                prev_job = await STORAGE.get_job(prev_id) if prev_id else None
                if not prev_job:
                    raise RuntimeError("Нет предыдущего ролика для склейки.")
                prev_job = await ensure_job_ready(prev_job, prog)
                assert prev_job.source_path is not None
                n1 = job.work_dir / "n1.mp4"
                n2 = job.work_dir / "n2.mp4"
                await normalize_clip_for_concat(prev_job.source_path, n1, task_id=task_id)
                await normalize_clip_for_concat(job.source_path, n2, task_id=task_id)
                lst = job.work_dir / "concat.txt"
                lst.write_text(f"file '{n1}'\nfile '{n2}'\n")
                out = job.work_dir / f"concat_{uuid.uuid4().hex[:6]}.mp4"
                rc, _, err = await run_cmd(
                    "ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", str(lst),
                    "-c", "copy", "-movflags", "+faststart", str(out), task_id=task_id,
                )
                if rc != 0:
                    raise RuntimeError(err[-250:])
                await send_media_safe(
                    message, out, "video", caption="Склейка готова.",
                    progress=prog, save_chat_id=job.save_chat_id,
                )
            elif effect == "loop":
                norm = job.work_dir / "loop_norm.mp4"
                await normalize_clip_for_concat(job.source_path, norm, task_id=task_id)
                lst = job.work_dir / "loop.txt"
                lst.write_text("\n".join([f"file '{norm}'" for _ in range(3)]) + "\n")
                out = job.work_dir / f"loop_{uuid.uuid4().hex[:6]}.mp4"
                rc, _, err = await run_cmd(
                    "ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", str(lst),
                    "-c", "copy", "-movflags", "+faststart", str(out), task_id=task_id,
                )
                if rc != 0:
                    raise RuntimeError(err[-250:])
                await send_media_safe(
                    message, out, "video", caption="Луп x3 готов.",
                    progress=prog, save_chat_id=job.save_chat_id,
                )
            else:
                out = job.work_dir / f"h_{effect}_{uuid.uuid4().hex[:6]}.mp4"
                vf = "scale=-2:1080:flags=lanczos,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                af: str | None = None
                bitrate: str | None = None
                if effect == "mirror":
                    vf = "hflip,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                elif effect == "reverse":
                    vf = "reverse,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "areverse"
                elif effect == "blur916":
                    vf = (
                        "split[bg][fg];"
                        "[bg]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,boxblur=20:5[b];"
                        "[fg]scale=1080:-2:force_original_aspect_ratio=decrease[f];"
                        "[b][f]overlay=(W-w)/2:(H-h)/2,format=yuv420p"
                    )
                elif effect == "square11":
                    vf = "scale=1080:1080:force_original_aspect_ratio=decrease,pad=1080:1080:(ow-iw)/2:(oh-ih)/2:black,format=yuv420p"
                elif effect == "pad916":
                    vf = "scale=1080:1920:force_original_aspect_ratio=decrease,pad=1080:1920:(ow-iw)/2:(oh-ih)/2:black,format=yuv420p"
                elif effect == "speed125":
                    vf = "setpts=PTS/1.25,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "atempo=1.25"
                elif effect == "speed15":
                    vf = "setpts=PTS/1.5,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "atempo=1.5"
                elif effect == "slo08":
                    vf = "setpts=PTS/0.8,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "atempo=0.8"
                elif effect == "vhs":
                    vf = "hue=s=1.4,noise=alls=18:allf=t+u,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                elif effect == "loudnorm":
                    af = "loudnorm=I=-16:TP=-1.5:LRA=11"
                elif effect == "nosilence":
                    af = "silenceremove=start_periods=1:start_silence=0.4:start_threshold=-40dB:stop_periods=-1:stop_silence=0.4:stop_threshold=-40dB"
                elif effect == "bass":
                    af = "bass=g=12:f=110:w=0.6"
                elif effect == "nightcore":
                    vf = "setpts=PTS/1.18,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "asetrate=48000*1.18,aresample=48000"
                elif effect == "slowed":
                    vf = "setpts=PTS/0.85,crop=trunc(iw/2)*2:trunc(ih/2)*2"
                    af = "asetrate=48000*0.85,aresample=48000"
                elif effect == "watermark":
                    if not HAS_DRAWTEXT:
                        raise RuntimeError("Фильтр drawtext недоступен в текущей сборке ffmpeg.")
                    mark = html.escape(ADMIN_CONTACT).replace(":", "\\:")
                    vf = f"drawtext=text='{mark}':x=w-tw-24:y=h-th-24:fontsize=28:fontcolor=white@0.75"
                elif effect in ("fit10", "fit50"):
                    target_mb = 10 if effect == "fit10" else 50
                    kbps = max(250, int((target_mb * 8192) / max(1.0, dur or 10.0)) - 128)
                    bitrate = f"{kbps}k"
                await run_ffmpeg_safe(
                    job.source_path, out, vf=vf, af=af, bitrate=bitrate, progress=prog
                )
                await send_media_safe(
                    message, out, "video", caption=f"Готово: {title}",
                    progress=prog, save_chat_id=job.save_chat_id,
                )
        await STORAGE.record_download_stats(job.user_id, effect)
    except TaskCancelledError:
        await status.edit_text(f"⛔ Задача отменена.\n<i>{SUPPORT_LINE}</i>")
        return
    except Exception as exc:
        await status.edit_text(f"Ошибка: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>")
        return
    finally:
        prog.done = True
        CANCELLED_TASKS.discard(task_id)
        anim.cancel()
        await asyncio.gather(anim, return_exceptions=True)
        ACTIVE_TASKS.pop((message.chat.id, task_id), None)
    await status.delete()


async def run_download_fmt(message: Message, job: JobRecord, fmt: str) -> None:
    task_id = uuid.uuid4().hex[:8]
    labels = {
        "vid720": "Видео 720p",
        "vid1080": "Видео 1080p",
        "doc720": "Файл 720p",
        "doc1080": "Файл 1080p",
        "mp3": "Аудио MP3",
    }
    prog = ActiveProgress(
        task_id=task_id, job_id=job.job_id, label=labels.get(fmt, fmt), started_at=time.monotonic()
    )
    ACTIVE_TASKS[(message.chat.id, task_id)] = prog
    quiet = await STORAGE.is_quiet_time(job.user_id)
    status = await message.answer(
        format_status_message(prog), reply_markup=cancel_task_kb(task_id), disable_notification=quiet
    )
    anim = asyncio.create_task(animate_status_message(status, prog))
    try:
        if fmt in ("vid720", "vid1080", "doc720", "doc1080"):
            h = 720 if "720" in fmt else 1080
            as_file = fmt.startswith("doc")
            path, is_remux, saved = await render_video_resolution(job, h, as_file=as_file, progress=prog)
            mb = path.stat().st_size / 1048576
            await send_media_safe(
                message, path, "document" if as_file else "video",
                caption=f"Готово ({mb:.1f} МБ)", progress=prog, save_chat_id=job.save_chat_id,
            )
            await STORAGE.record_download_stats(
                job.user_id, fmt, is_remux_1080=(is_remux and h == 1080), saved_bytes=saved
            )
        elif fmt == "mp3":
            path = await render_audio_mp3(job, progress=prog)
            mb = path.stat().st_size / 1048576
            await send_media_safe(
                message, path, "audio",
                caption=f"Аудио MP3 ({mb:.1f} МБ)\n{SUPPORT_LINE}",
                progress=prog, save_chat_id=job.save_chat_id,
            )
            await STORAGE.record_download_stats(job.user_id, "mp3", is_mp3=True)
    except TaskCancelledError:
        await status.edit_text(f"⛔ Задача отменена.\n<i>{SUPPORT_LINE}</i>")
        return
    except Exception as exc:
        await status.edit_text(f"Ошибка: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>")
        return
    finally:
        prog.done = True
        CANCELLED_TASKS.discard(task_id)
        anim.cancel()
        await asyncio.gather(anim, return_exceptions=True)
        ACTIVE_TASKS.pop((message.chat.id, task_id), None)
    await status.delete()


async def queue_worker(user_id: int) -> None:
    q = USER_QUEUES[user_id]
    while True:
        message, url, save_flag, cut_range, auto_mp3 = await q.get()
        try:
            job_id = uuid.uuid4().hex[:10]
            work_dir = Path(tempfile.mkdtemp(prefix=f"nomark_{job_id}_", dir=str(BASE_DIR)))
            save_chat_id = message.chat.id if save_flag else None
            job = JobRecord(
                job_id=job_id, user_id=user_id, url=url, work_dir=work_dir,
                source_path=None, created_at=time.time(), save_chat_id=save_chat_id,
            )
            await STORAGE.save_job(job)
            await STORAGE.set_last_job(user_id, job_id)
            row = await STORAGE.get_user_stats(user_id)
            preset = row["default_preset"] if row and row["default_preset"] else "vid1080"
            if cut_range:
                job = await ensure_job_ready(job)
                assert job.source_path is not None
                out = work_dir / f"auto_cut_{uuid.uuid4().hex[:6]}.mp4"
                await run_cmd(
                    "ffmpeg", "-y", "-ss", str(cut_range[0]),
                    "-t", str(max(1.0, cut_range[1] - cut_range[0])),
                    "-i", str(job.source_path), "-c", "copy", "-movflags", "+faststart", str(out),
                )
                await send_media_safe(message, out, "video", caption="Фрагмент готов.", save_chat_id=save_chat_id)
            elif auto_mp3 or preset == "mp3":
                await run_download_fmt(message, job, "mp3")
            else:
                await message.answer(
                    "Выбери формат скачивания:\n"
                    "<i>Совет: «Видео» — в плеере; «Файл» — без сжатия; платные пресеты — в меню ниже.</i>\n"
                    f"<i>{SUPPORT_LINE}</i>",
                    reply_markup=format_menu_kb(job_id, preset),
                )
        finally:
            q.task_done()


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split(maxsplit=1)
    ref_id = (
        int(parts[1][4:])
        if len(parts) == 2 and parts[1].startswith("ref_") and parts[1][4:].isdigit()
        else None
    )
    if user_id:
        await STORAGE.ensure_user(user_id, referrer_id=ref_id)
    await message.answer(
        "Скинь 1–5 ссылок на TikTok, Instagram или YouTube / Shorts "
        "(можно добавить <code>mp3</code>, <code>00:05-00:15</code> или <code>save</code>).\n"
        f"4K: {UPSCALE_4K_STARS} ⭐ · пакет 3×4K: {PACK_3_4K_STARS} ⭐ · тяжёлые эффекты: {HEAVY_PRESET_STARS} ⭐.\n"
        "Команды: /cut, /split, /note, /gif, /frame, /stats, /top, /daily, /ref, /promo, /gift4k, /preset, /quiet, /cancel.\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("split"))
async def cmd_split(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split()
    seg = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 15
    seg = max(5, min(120, seg))
    job_id = await STORAGE.get_last_job_id(user_id)
    job = await STORAGE.get_job(job_id) if job_id else None
    if not job:
        await message.answer("Сначала отправь ссылку.")
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    out_dir = job.work_dir / f"split_{uuid.uuid4().hex[:6]}"
    out_dir.mkdir(parents=True, exist_ok=True)
    pattern = str(out_dir / "part_%03d.mp4")
    rc, _, err = await run_cmd(
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(job.source_path), "-c", "copy", "-map", "0",
        "-f", "segment", "-segment_time", str(seg), "-reset_timestamps", "1", pattern,
    )
    parts_files = sorted(out_dir.glob("part_*.mp4"))
    if rc != 0 or not parts_files:
        await message.answer(f"Ошибка нарезки: {html.escape(err[-250:])}")
        return
    for idx, f in enumerate(parts_files[:10], start=1):
        await send_media_safe(message, f, "video", caption=f"Часть {idx}/{len(parts_files)}")


@router.message(Command("preset"))
async def cmd_preset(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split()
    valid = {"vid720", "vid1080", "doc720", "doc1080", "mp3"}
    if len(parts) < 2 or parts[1] not in valid:
        await message.answer("Использование: /preset vid720|vid1080|doc720|doc1080|mp3")
        return
    await STORAGE.set_preset(user_id, parts[1])
    await message.answer(f"Сохранён пресет по умолчанию: <code>{parts[1]}</code>.")


@router.message(Command("quiet"))
async def cmd_quiet(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    state = await STORAGE.toggle_quiet(user_id)
    await message.answer("Тихий ночной режим: включён." if state else "Тихий ночной режим: выключен.")


@router.message(Command("top"))
async def cmd_top(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    rows = await STORAGE.get_top_formats(7)
    lines = (
        "\n".join(f"{i+1}. <code>{html.escape(fmt)}</code> — {cnt}" for i, (fmt, cnt) in enumerate(rows))
        or "Пока пусто."
    )
    row = await STORAGE.get_user_stats(message.from_user.id if message.from_user else 0)
    streak = row["streak_days"] if row else 0
    await message.answer(
        f"🏆 <b>Топ форматов за 7 дней</b>\n{lines}\nТвой стрик: {streak} дн.\n<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("daily"))
async def cmd_daily(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    await STORAGE.ensure_user(user_id)
    _, msg = await STORAGE.claim_daily(user_id)
    await message.answer(f"🎁 {msg}\n<i>{SUPPORT_LINE}</i>")


@router.message(Command("gift4k"))
async def cmd_gift4k(message: Message, bot: Bot) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Использование: /gift4k &lt;user_id&gt;")
        return
    target_id = int(parts[1])
    payload = json.dumps({"kind": "gift4k", "target_id": target_id})
    await bot.send_invoice(
        chat_id=message.chat.id, title="Подарочный 4K",
        description=f"Передаёт +1 апскейл 4K пользователю {target_id}. {SUPPORT_LINE}",
        payload=payload, provider_token="", currency="XTR",
        prices=[LabeledPrice(label="Подарочный 4K", amount=UPSCALE_4K_STARS)],
    )


@router.message(Command("health"))
async def cmd_health(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    check_dir = CACHE_DIR if CACHE_DIR.exists() else Path(".")
    free_mb = shutil.disk_usage(check_dir).free / 1048576
    db_mb = DB_PATH.stat().st_size / 1048576 if DB_PATH.exists() else 0.0
    active_cnt = sum(1 for t in ACTIVE_TASKS.values() if not t.done)
    proc_cnt = sum(len(v) for v in ACTIVE_PROCS.values())
    await message.answer(
        f"🩺 <b>Health</b>\nСвободно на диске: {free_mb:.0f} МБ · SQLite: {db_mb:.2f} МБ\n"
        f"Активных задач: {active_cnt} · Процессов: {proc_cnt}\n"
        f"drawtext: {HAS_DRAWTEXT} · whisper: {HAS_WHISPER}"
    )


@router.message(Command("cancel"))
async def cmd_cancel(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    active = [t for (cid, _), t in ACTIVE_TASKS.items() if cid == message.chat.id and not t.done]
    if not active:
        await message.answer("Активных задач нет.")
        return
    for t in active:
        await cancel_task_by_id(t.task_id)
    await message.answer("⛔ Останавливаю активные задачи...")


@router.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    row = await STORAGE.get_user_stats(user_id)
    dl = row["downloads_count"] if row else 0
    mp3 = row["mp3_count"] if row else 0
    remux = row["remux_1080_count"] if row else 0
    saved_mb = (row["saved_bytes"] if row else 0) / 1048576
    c4k = row["free_4k_credits"] if row else 0
    ch = row["heavy_credits"] if row else 0
    streak = row["streak_days"] if row else 0
    badges = [
        b
        for cond, b in [
            (dl >= 1, "Первый 1080p"),
            (mp3 >= 3, "Любитель MP3"),
            (remux >= 5, "Мастер ремукса"),
            (streak >= 7, "Недельный стрик"),
            (saved_mb >= 500, "500+ МБ"),
        ]
        if cond
    ]
    await message.answer(
        f"📊 <b>Статистика</b>\nСкачано: {dl} · MP3: {mp3} · Ремуксов 1080p: {remux}\n"
        f"Сэкономлено: {saved_mb:.1f} МБ · Стрик: {streak} дн.\n"
        f"Бонусы: 4K ×{c4k}, эффекты ×{ch}\n"
        f"Ачивки: {', '.join(badges) if badges else 'пока нет'}\n<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("ref"))
async def cmd_ref(message: Message, bot: Bot) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    await STORAGE.ensure_user(user_id)
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{user_id}"
    await message.answer(
        f"🔗 Реферальная ссылка: <code>{html.escape(link)}</code>\n+1 бесплатный 4K вам обоим.\n<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("promo"))
async def cmd_promo(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Использование: /promo КОД")
        return
    ok, msg, bonus = await STORAGE.redeem_promo(parts[1], user_id)
    await message.answer(f"✅ {msg} +{bonus} 4K." if ok else f"{msg}\n<i>{SUPPORT_LINE}</i>")


@router.message(Command("create_promo"))
async def cmd_create_promo(message: Message) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) < 3 or not parts[2].isdigit():
        await message.answer("Использование: /create_promo КОД <кол-во> [4k]")
        return
    await STORAGE.create_promo(
        parts[1], int(parts[2]), int(parts[3]) if len(parts) >= 4 and parts[3].isdigit() else 1
    )
    await message.answer("Промокод создан.")


@router.message(Command("cut"))
async def cmd_cut(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split()
    if len(parts) < 3:
        await message.answer("Использование: /cut <старт> <конец> [vid|doc]")
        return
    s, e = parse_time_to_sec(parts[1]), parse_time_to_sec(parts[2])
    if s is None or e is None or e <= s:
        await message.answer("Неверный интервал.")
        return
    job_id = await STORAGE.get_last_job_id(user_id)
    job = await STORAGE.get_job(job_id) if job_id else None
    if not job:
        await message.answer("Сначала отправь ссылку.")
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    out = job.work_dir / f"cut_{uuid.uuid4().hex[:6]}.mp4"
    await run_cmd(
        "ffmpeg", "-y", "-ss", str(s), "-t", str(e - s), "-i", str(job.source_path),
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "18", "-pix_fmt", "yuv420p",
        "-movflags", "+faststart", str(out),
    )
    await send_media_safe(
        message, out, "document" if (len(parts) >= 4 and parts[3] == "doc") else "video",
        caption="Фрагмент готов.",
    )


@router.message(Command("note"))
async def cmd_note(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    job_id = await STORAGE.get_last_job_id(message.from_user.id if message.from_user else 0)
    job = await STORAGE.get_job(job_id) if job_id else None
    if not job:
        await message.answer("Сначала отправь ссылку.")
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    out = job.work_dir / f"note_{uuid.uuid4().hex[:6]}.mp4"
    await run_ffmpeg_safe(
        job.source_path, out, vf="crop=min(iw\\,ih):min(iw\\,ih),scale=512:512", preset="veryfast", crf="23"
    )
    await send_media_safe(message, out, "video_note")


@router.message(Command("gif"))
async def cmd_gif(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    job_id = await STORAGE.get_last_job_id(message.from_user.id if message.from_user else 0)
    job = await STORAGE.get_job(job_id) if job_id else None
    if not job:
        await message.answer("Сначала отправь ссылку.")
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    out = job.work_dir / f"anim_{uuid.uuid4().hex[:6]}.gif"
    await run_cmd(
        "ffmpeg", "-y", "-t", "8", "-i", str(job.source_path),
        "-vf", "fps=15,scale=480:-1:flags=lanczos", str(out),
    )
    await send_media_safe(message, out, "animation", caption="GIF готов.")


@router.message(Command("frame"))
async def cmd_frame(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    user_id = message.from_user.id if message.from_user else 0
    parts = (message.text or "").split(maxsplit=1)
    sec = parse_time_to_sec(parts[1]) if len(parts) == 2 else 1.0
    job_id = await STORAGE.get_last_job_id(user_id)
    job = await STORAGE.get_job(job_id) if job_id else None
    if not job:
        await message.answer("Сначала отправь ссылку.")
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    out = job.work_dir / f"frame_{uuid.uuid4().hex[:6]}.png"
    await run_cmd(
        "ffmpeg", "-y", "-ss", str(sec or 1.0), "-i", str(job.source_path), "-frames:v", "1", str(out)
    )
    await message.answer_photo(FSInputFile(out), caption=f"Кадр на {sec or 1.0:.1f} сек.")


@router.message(Command("refund"))
async def cmd_refund(message: Message, bot: Bot) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit():
        await message.answer("Использование: /refund &lt;user_id&gt; &lt;charge_id&gt;")
        return
    ok = await bot.refund_star_payment(
        user_id=int(parts[1]), telegram_payment_charge_id=parts[2].strip()
    )
    if ok:
        await STORAGE.mark_refunded(parts[2].strip())
    await message.answer("Возврат выполнен." if ok else "Не удалось выполнить возврат.")


@router.message(F.text)
async def handle_text_or_link(message: Message) -> None:
    if is_duplicate_message(message.chat.id, message.message_id):
        return
    text = message.text or ""
    urls = URL_RE.findall(text)[:5]
    user_id = message.from_user.id if message.from_user else 0
    if user_id:
        await STORAGE.ensure_user(user_id)
    if not urls:
        active = [t for (cid, _), t in ACTIVE_TASKS.items() if cid == message.chat.id and not t.done]
        if active:
            await message.answer("\n\n".join(format_progress_reply(t) for t in active))
            return
        await message.answer(f"Пришли ссылку на TikTok, Instagram или YouTube.\n<i>{SUPPORT_LINE}</i>")
        return

    save_flag = bool(re.search(r"\bsave\b", text, re.IGNORECASE))
    auto_mp3 = bool(re.search(r"\bmp3\b", text, re.IGNORECASE))
    rm = RANGE_RE.search(text)
    cut_range = (
        (parse_time_to_sec(rm.group(1)) or 0.0, parse_time_to_sec(rm.group(2)) or 0.0)
        if rm
        else None
    )

    q = USER_QUEUES.setdefault(user_id, asyncio.Queue())
    if user_id not in USER_WORKERS or USER_WORKERS[user_id].done():
        USER_WORKERS[user_id] = asyncio.create_task(queue_worker(user_id))
    for u in urls:
        await q.put((message, u, save_flag, cut_range, auto_mp3))
    if len(urls) > 1:
        await message.answer(f"Добавлено в очередь: {len(urls)} ссылок.")


@router.callback_query(F.data.startswith("cancel:"))
async def on_cancel_callback(callback: CallbackQuery) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    ok = await cancel_task_by_id((callback.data or "").split(":", 1)[1])
    await callback.answer("Останавливаю..." if ok else "Уже завершено.")


@router.callback_query(F.data.startswith("info:"))
async def on_info_callback(callback: CallbackQuery) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    job = await STORAGE.get_job((callback.data or "").split(":", 1)[1])
    if not job:
        await callback.answer("Устарело.", show_alert=True)
        return
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    codec, w, h = await probe_video_info(job.source_path)
    dur = await probe_duration(job.source_path)
    mb = job.source_path.stat().st_size / 1048576
    await callback.answer(f"{w}x{h} · {codec} · {dur:.1f}с · {mb:.1f}МБ", show_alert=True)


@router.callback_query(F.data.startswith("dl:"))
async def on_download_format(callback: CallbackQuery) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    _, fmt, job_id = (callback.data or "").split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела.", show_alert=True)
        return
    await callback.answer()
    await run_download_fmt(callback.message, job, fmt)


@router.callback_query(F.data.startswith("pack3:"))
async def on_pack3_callback(callback: CallbackQuery, bot: Bot) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    job_id = (callback.data or "").split(":", 1)[1]
    await callback.answer()
    await bot.send_invoice(
        chat_id=callback.message.chat.id, title="Пакет 3×4K",
        description=f"3 апскейла 4K со скидкой. {SUPPORT_LINE}",
        payload=json.dumps({"kind": "pack3", "job_id": job_id}),
        provider_token="", currency="XTR",
        prices=[LabeledPrice(label="3×4K", amount=PACK_3_4K_STARS)],
    )


@router.callback_query(F.data.startswith("heavy_menu:"))
async def on_heavy_menu(callback: CallbackQuery) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    job_id = (callback.data or "").split(":", 1)[1]
    await callback.answer()
    await callback.message.answer(
        f"Платные эффекты и монтаж ({HEAVY_PRESET_STARS} ⭐ или бонус):\n<i>{SUPPORT_LINE}</i>",
        reply_markup=heavy_menu_kb(job_id),
    )


@router.callback_query(F.data.startswith("heavy:"))
async def on_heavy_callback(callback: CallbackQuery, bot: Bot) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    _, job_id, effect = (callback.data or "").split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела.", show_alert=True)
        return
    if not is_admin_user(uid) and not await STORAGE.consume_heavy_credit(uid):
        await callback.answer()
        await bot.send_invoice(
            chat_id=callback.message.chat.id,
            title=HEAVY_EFFECT_TITLES.get(effect, effect),
            description=f"Платная обработка ({HEAVY_PRESET_STARS} ⭐). {SUPPORT_LINE}",
            payload=json.dumps({"kind": "heavy", "effect": effect, "job_id": job_id}),
            provider_token="", currency="XTR",
            prices=[LabeledPrice(label="Обработка", amount=HEAVY_PRESET_STARS)],
        )
        return
    await callback.answer("Запускаю...")
    await execute_heavy_effect(callback.message, job, effect, bot)


@router.callback_query(F.data.startswith("enh_menu:"))
async def on_enhance_menu(callback: CallbackQuery) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    _, effect, job_id = (callback.data or "").split(":", 2)
    await callback.answer()
    await callback.message.answer(
        f"Как отправить ({ENHANCE_TITLES.get(effect, effect)})?\n<i>{SUPPORT_LINE}</i>",
        reply_markup=enhance_choice_kb(effect, job_id),
    )


@router.callback_query(F.data.startswith("enh_send:"))
async def on_enhance_send(callback: CallbackQuery, bot: Bot) -> None:
    uid = callback.from_user.id if callback.from_user else 0
    if is_duplicate_callback(uid, callback.data or ""):
        await callback.answer()
        return
    _, effect, mode_short, job_id = (callback.data or "").split(":", 3)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела.", show_alert=True)
        return
    mode: Literal["document", "video"] = "document" if mode_short == "doc" else "video"
    if effect == "4k" and not is_admin_user(uid):
        if await STORAGE.consume_free_4k_credit(uid, 1):
            await callback.answer("Запускаю 4K по бонусу...")
            await execute_enhance_and_send(callback.message, job, "4k", mode)
            return
        await callback.answer()
        await bot.send_invoice(
            chat_id=callback.message.chat.id, title="Апскейл 4K",
            description=f"Обработка видео в 4K. {SUPPORT_LINE}",
            payload=json.dumps(
                {"kind": "4k", "effect": "4k", "mode": mode, "job_id": job_id, "url": job.url}
            ),
            provider_token="", currency="XTR",
            prices=[LabeledPrice(label="Апскейл 4K", amount=UPSCALE_4K_STARS)],
        )
        return
    await callback.answer("Запускаю...")
    await execute_enhance_and_send(callback.message, job, effect, mode)


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    try:
        data = json.loads(pre_checkout_query.invoice_payload)
        kind = data.get("kind") or data.get("effect")
        expected = {
            "4k": UPSCALE_4K_STARS,
            "gift4k": UPSCALE_4K_STARS,
            "pack3": PACK_3_4K_STARS,
            "heavy": HEAVY_PRESET_STARS,
        }.get(kind)
        if (
            pre_checkout_query.currency != "XTR"
            or not expected
            or pre_checkout_query.total_amount < expected
        ):
            await pre_checkout_query.answer(ok=False, error_message="Неверная сумма.")
            return
        await pre_checkout_query.answer(ok=True)
    except Exception:
        await pre_checkout_query.answer(ok=False, error_message="Ошибка счёта.")


@router.message(F.successful_payment)
async def on_successful_payment(message: Message, bot: Bot) -> None:
    payment = message.successful_payment
    if not payment or payment.currency != "XTR":
        return
    data = json.loads(payment.invoice_payload)
    kind = data.get("kind") or data.get("effect")
    uid = message.from_user.id if message.from_user else 0
    if not await STORAGE.record_payment_if_new(
        payment.telegram_payment_charge_id,
        uid,
        str(data.get("job_id", "")),
        str(kind),
        str(data.get("mode", "")),
        payment.total_amount,
    ):
        return
    if kind == "gift4k":
        target = int(data["target_id"])
        await STORAGE.grant_credits(target, free_4k=1)
        await message.answer(f"Подарок отправлен пользователю {target}.")
        return
    if kind == "pack3":
        await STORAGE.grant_credits(uid, free_4k=3)
        await message.answer("Начислено 3 обработки 4K.")
        return
    job = await STORAGE.get_job(str(data.get("job_id", "")))
    if not job:
        return
    if kind == "heavy":
        await execute_heavy_effect(message, job, str(data.get("effect", "mirror")), bot)
    else:
        mode: Literal["document", "video"] = "document" if data.get("mode") == "document" else "video"
        await execute_enhance_and_send(message, job, "4k", mode)


async def cleanup_loop() -> None:
    while True:
        await asyncio.sleep(900)
        for job in await STORAGE.pop_expired_jobs(time.time() - JOB_TTL_SECONDS):
            shutil.rmtree(job.work_dir, ignore_errors=True)
            JOB_LOCKS.pop(job.job_id, None)
        await STORAGE.cleanup_cache()
        await ensure_tmp_space()


async def main() -> None:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    await detect_capabilities()
    await ensure_tmp_space()
    bot = create_bot()
    dp = Dispatcher()
    dp.include_router(router)
    cleaner = asyncio.create_task(cleanup_loop())
    try:
        await dp.start_polling(bot, drop_pending_updates=True)
    finally:
        cleaner.cancel()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
