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

UPSCALE_4K_STARS = int(os.getenv("UPSCALE_4K_STARS", "15"))
ENHANCE_120_STARS = int(os.getenv("ENHANCE_120_STARS", "35"))
PAID_EFFECTS = ("4k", "120")
JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_HOURS", "6")) * 3600
DB_PATH = Path(os.getenv("DB_PATH", "/tmp/nomark_bot.db"))

DEFAULT_ADMIN_ID = 6040416043
_admin_raw = os.getenv("ADMIN_ID", "").strip()
ADMIN_ID: int = int(_admin_raw) if _admin_raw.isdigit() else DEFAULT_ADMIN_ID

ADMIN_CONTACT = os.getenv("ADMIN_CONTACT", "").strip()
SUPPORT_LINE = (
    f"По всем вопросам пишите мне: {html.escape(ADMIN_CONTACT)}"
    if ADMIN_CONTACT
    else "По всем вопросам пишите в поддержку."
)

ENHANCE_TITLES: dict[str, str] = {
    "4k": "Апскейл 4K (эко)",
    "90": "90 FPS (эко)",
    "120": "120 FPS (PRO)",
}

CLOCK_FRAMES = ("⏳", "⌛")
TIMER_FRAMES = ("⏱", "⏲")
JOB_LOCKS: dict[str, asyncio.Lock] = {}
ENHANCE_SEMAPHORE = asyncio.Semaphore(1)

SEEN_UPDATES: dict[str, float] = {}
SEEN_TTL_SEC = 120.0


def effect_price_stars(effect: str) -> int:
    if effect == "4k":
        return UPSCALE_4K_STARS
    if effect == "120":
        return ENHANCE_120_STARS
    return 0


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
    stage: str = "скачивание"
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
            logger.info("Loaded yt-dlp cookies from YTDLP_COOKIES_B64 -> %s", cookies_file)
            return str(cookies_file)
        except Exception:
            logger.exception("Failed to decode YTDLP_COOKIES_B64")

    if cookies_txt.strip():
        cookies_file.parent.mkdir(parents=True, exist_ok=True)
        normalized = cookies_txt.replace("\r\n", "\n")
        cookies_file.write_text(normalized, encoding="utf-8")
        os.environ["YTDLP_COOKIES_FILE"] = str(cookies_file)
        logger.info("Loaded yt-dlp cookies from YTDLP_COOKIES_TEXT -> %s", cookies_file)
        return str(cookies_file)

    if cookies_file.exists():
        logger.info("Using existing yt-dlp cookies file: %s", cookies_file)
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
        logger.info("Using local Bot API server: %s", api_url)
        server = TelegramAPIServer.from_base(api_url, is_local=True)
        session = AiohttpSession(api=server)
        return Bot(token=token, session=session, default=defaults)

    logger.info("Using default Telegram Bot API server")
    return Bot(token=token, default=defaults)


def format_menu_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="▶ Видео 720p", callback_data=f"dl:vid720:{job_id}"),
                InlineKeyboardButton(text="▶ Видео 1080p", callback_data=f"dl:vid1080:{job_id}"),
            ],
            [
                InlineKeyboardButton(text="📄 Файл 720p", callback_data=f"dl:doc720:{job_id}"),
                InlineKeyboardButton(text="📄 Файл 1080p", callback_data=f"dl:doc1080:{job_id}"),
            ],
            [
                InlineKeyboardButton(text="🎵 Аудио MP3 файлом", callback_data=f"dl:mp3:{job_id}"),
            ],
        ]
    )


def upsells_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"✨ Апскейл 4K ({UPSCALE_4K_STARS} ⭐)",
                    callback_data=f"enh_menu:4k:{job_id}",
                ),
                InlineKeyboardButton(
                    text="⚡ 90 FPS (эко)",
                    callback_data=f"enh_menu:90:{job_id}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text=f"🚀 120 FPS PRO ({ENHANCE_120_STARS} ⭐)",
                    callback_data=f"enh_menu:120:{job_id}",
                ),
            ],
        ]
    )


def enhance_choice_kb(effect: str, job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📄 Файл",
                    callback_data=f"enh_send:{effect}:doc:{job_id}",
                ),
                InlineKeyboardButton(
                    text="🎬 Как через галерею",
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
    retry_note = f" · резерв {task.attempt}" if task.attempt > 1 else ""
    label = html.escape(task.label)
    stage = html.escape(task.stage)

    if task.uploading:
        bar = build_animated_bar(100.0, task.started_at)
        return (
            f"{clock} {ico} {label} (отправка в Telegram{retry_note})\n"
            f"{bar} · {timer} прошло {elapsed} сек · остаток зависит от сети\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    if task.percent is not None:
        rem_pct = max(0.0, 100.0 - task.percent)
        bar = build_animated_bar(task.percent, task.started_at)
        if task.eta_sec is not None and task.percent < 100.0:
            eta_part = f"осталось ~{rem_pct:.0f}% ({timer} ~{task.eta_sec} сек)"
        elif task.percent >= 100.0:
            eta_part = "рендер завершён"
        else:
            eta_part = f"осталось ~{rem_pct:.0f}% ({timer} расчёт...)"
        return (
            f"{clock} {ico} {label} ({stage}{retry_note})\n"
            f"{bar} · прошло {elapsed} сек · {eta_part}\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    bar = build_animated_bar(None, task.started_at)
    return (
        f"{clock} {ico} {label} ({stage}{retry_note})\n"
        f"{bar} · {timer} прошло {elapsed} сек · без оценки остатка\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


def format_status_message(task: ActiveProgress) -> str:
    clock = get_clock_frame(task.started_at)
    timer = get_timer_frame(task.started_at)
    ico = stage_emoji(task)
    elapsed = int(time.monotonic() - task.started_at)
    retry_note = f" · резерв {task.attempt}" if task.attempt > 1 else ""
    label = html.escape(task.label)
    stage = html.escape(task.stage)

    if task.uploading:
        return (
            f"{clock} {ico} {label}\n"
            f"Этап: отправка в Telegram{retry_note} · {timer} {elapsed} сек\n"
            f"<i>{SUPPORT_LINE}</i>"
        )

    bar = build_animated_bar(task.percent, task.started_at)
    eta_txt = (
        f" · {timer} ~{task.eta_sec} сек"
        if (task.eta_sec is not None and (task.percent or 0.0) < 100.0)
        else ""
    )
    return (
        f"{clock} {ico} {label} ({stage}{retry_note})\n"
        f"{bar} · {elapsed} сек{eta_txt}\n"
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
        if progress.done:
            break
        text = format_status_message(progress)
        if text == last_text:
            continue
        last_text = text
        try:
            await status.edit_text(text)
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


async def run_cmd(*args: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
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


async def ensure_job_ready(job: JobRecord, progress: ActiveProgress | None = None) -> JobRecord:
    job.work_dir.mkdir(parents=True, exist_ok=True)
    async with get_job_lock(job.job_id):
        if job.source_path and job.source_path.exists():
            return job

        if progress:
            progress.stage = "скачивание"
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

        err_chunks: list[str] = []

        async def read_stderr() -> None:
            assert proc.stderr is not None
            while True:
                line = await proc.stderr.readline()
                if not line:
                    break
                err_chunks.append(line.decode(errors="ignore"))

        stderr_task = asyncio.create_task(read_stderr())
        assert proc.stdout is not None
        while True:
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
        if code != 0:
            raise RuntimeError(f"Ошибка yt-dlp: {''.join(err_chunks)[-400:]}")

        matches = list(job.work_dir.glob("source.*"))
        if not matches:
            raise RuntimeError("Файл не найден после скачивания.")
        job.source_path = matches[0]
        await STORAGE.set_source_path(job.job_id, job.source_path)
        return job


async def run_ffmpeg_with_progress(
    args: list[str],
    progress: ActiveProgress | None = None,
    attempt: int = 1,
) -> tuple[int, str]:
    if progress:
        progress.stage = "обработка"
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
    err_chunks: list[str] = []

    async def read_stderr() -> None:
        assert proc.stderr is not None
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            err_chunks.append(line.decode(errors="ignore"))

    stderr_task = asyncio.create_task(read_stderr())
    assert proc.stdout is not None
    last_sec = 0.0
    last_ts = time.monotonic()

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
    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(src)

    audio_args = (
        ["-c:a", "copy"]
        if audio_copy
        else [
            "-af",
            "aresample=async=1:first_pts=0",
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
        "aresample=async=1:first_pts=0",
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
            progress.stage = "копирование потока"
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
    try:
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
    except Exception as exc:
        raise RuntimeError(f"Ошибка ffmpeg ({height}p): {exc}") from exc
    return dst


async def render_audio_mp3(
    job: JobRecord, progress: ActiveProgress | None = None
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / "audio.mp3"
    if dst.exists():
        return dst

    if progress and progress.duration_sec <= 0:
        progress.duration_sec = await probe_duration(job.source_path)

    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(job.source_path),
        "-vn",
        "-af",
        "aresample=async=1:first_pts=0",
        "-ar",
        "48000",
        "-ac",
        "2",
        "-c:a",
        "libmp3lame",
        "-b:a",
        "320k",
        str(dst),
    ]
    code, err = await run_ffmpeg_with_progress(cmd, progress, attempt=1)
    if code != 0:
        raise RuntimeError(f"Ошибка ffmpeg (mp3): {err[-400:]}")
    return dst


async def render_enhance(
    job: JobRecord,
    effect: Literal["4k", "90", "120"],
    progress: ActiveProgress | None = None,
) -> Path:
    job = await ensure_job_ready(job, progress)
    assert job.source_path is not None
    dst = job.work_dir / f"enh_{effect}.mp4"
    if dst.exists():
        return dst

    async with ENHANCE_SEMAPHORE:
        if dst.exists():
            return dst

        if effect == "4k":
            # Эко-режим: наполовину нагрузки (bilinear/fast, 1 поток)
            vf = (
                "scale=2160:-2:force_original_aspect_ratio=decrease:flags=bilinear,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "superfast"
            crf = "21"
            threads = 1
        elif effect == "90":
            # Эко-режим: облегчённый 90 FPS без тяжёлого mci
            vf = (
                "scale=-2:1080:force_original_aspect_ratio=decrease:flags=bilinear,"
                "fps=90,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "ultrafast"
            crf = "22"
            threads = 1
        else:
            # Полная мощность PRO для 120 FPS
            vf = (
                "minterpolate=fps=120:mi_mode=mci:mc_mode=aobmc:me_mode=bidir:vsbmc=1,"
                "crop=trunc(iw/2)*2:trunc(ih/2)*2"
            )
            preset = "medium"
            crf = "16"
            threads = max(2, min(4, os.cpu_count() or 2))

        try:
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
        except Exception as exc:
            raise RuntimeError(f"Ошибка ffmpeg ({effect}): {exc}") from exc
    return dst


async def send_media_safe(
    message: Message,
    file_path: Path,
    mode: Literal["video", "document", "audio"],
    caption: str | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
    progress: ActiveProgress | None = None,
) -> None:
    size = file_path.stat().st_size
    max_bytes = get_max_file_bytes()
    if size > max_bytes:
        size_mb = size / (1024 * 1024)
        limit_mb = max_bytes / (1024 * 1024)
        await message.answer(
            f"Файл слишком большой ({size_mb:.1f} МБ), текущий лимит {limit_mb:.0f} МБ.\n"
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
    effect: Literal["4k", "90", "120"],
    mode: Literal["document", "video"],
) -> None:
    chat_id = message.chat.id
    task_id = uuid.uuid4().hex[:8]
    title = ENHANCE_TITLES[effect]
    prog = ActiveProgress(label=title, started_at=time.monotonic())
    ACTIVE_TASKS[(chat_id, task_id)] = prog

    status = await message.answer(format_status_message(prog))
    anim_task = asyncio.create_task(animate_status_message(status, prog))
    try:
        output_path = await render_enhance(job, effect, progress=prog)
        size_mb = output_path.stat().st_size / (1024 * 1024)
        label = "файл" if mode == "document" else "галерея"
        caption_support = f"\nПо всем вопросам пишите мне: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
        await send_media_safe(
            message,
            output_path,
            mode,
            caption=(
                f"Готово: {title} ({label}, {size_mb:.1f} МБ)"
                f"{caption_support}"
            ),
            reply_markup=upsells_kb(job.job_id),
            progress=prog,
        )
    except Exception as exc:
        logger.exception("Enhance failed")
        await status.edit_text(
            f"Ошибка при обработке {html.escape(title)}: {html.escape(str(exc))}\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop((chat_id, task_id), None)

    await status.delete()


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Скинь ссылку на TikTok, Instagram или YouTube / Shorts.\n"
        f"После скачивания доступны: Апскейл 4K эко ({UPSCALE_4K_STARS} ⭐), "
        "90 FPS эко (бесплатно) и "
        f"120 FPS PRO на полную мощность ({ENHANCE_120_STARS} ⭐).\n"
        "<i>Совет: «Видео» — предпросмотр в плеере, «Файл» — оригинал без сжатия, "
        "«Аудио MP3» — только звук.</i>\n"
        f"<i>{SUPPORT_LINE}</i>"
    )


@router.message(Command("refund"))
async def cmd_refund(message: Message, bot: Bot) -> None:
    if not is_admin_user(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit():
        await message.answer(
            "Использование: /refund &lt;user_id&gt; &lt;telegram_payment_charge_id&gt;\n"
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
        await message.answer("Возврат звёзд выполнен.")
    else:
        await message.answer(f"Не удалось выполнить возврат.\n<i>{SUPPORT_LINE}</i>")


@router.message(F.text)
async def handle_text_or_link(message: Message) -> None:
    text = message.text or ""
    match = URL_RE.search(text)
    if not match:
        chat_id = message.chat.id
        active = [
            t for (cid, _), t in ACTIVE_TASKS.items() if cid == chat_id and not t.done
        ]
        if active:
            await message.answer("\n\n".join(format_progress_reply(t) for t in active))
            return
        await message.answer(
            "Пришли корректную ссылку на TikTok, Instagram или YouTube.\n"
            f"<i>{SUPPORT_LINE}</i>"
        )
        return

    user_id = message.from_user.id if message.from_user else 0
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

    await message.answer(
        "Выбери формат скачивания:\n"
        "<i>Совет: «Видео» — в плеере; «Файл» — без сжатия (быстрый копипаст, если подходит); "
        "«MP3» — только дорожка.</i>\n"
        f"<i>{SUPPORT_LINE}</i>",
        reply_markup=format_menu_kb(job_id),
    )


@router.callback_query(F.data.startswith("dl:"))
async def on_download_format(callback: CallbackQuery) -> None:
    _, fmt, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела, отправь ссылку заново.", show_alert=True)
        return

    chat_id = callback.message.chat.id
    task_id = uuid.uuid4().hex[:8]
    labels = {
        "vid720": "Видео 720p",
        "vid1080": "Видео 1080p",
        "doc720": "Файл 720p",
        "doc1080": "Файл 1080p",
        "mp3": "Аудио MP3",
    }
    title = labels.get(fmt, fmt)
    prog = ActiveProgress(label=title, started_at=time.monotonic())
    ACTIVE_TASKS[(chat_id, task_id)] = prog

    await callback.answer()
    status = await callback.message.answer(format_status_message(prog))
    anim_task = asyncio.create_task(animate_status_message(status, prog))

    try:
        if fmt in ("vid720", "vid1080", "doc720", "doc1080"):
            height = 720 if "720" in fmt else 1080
            as_file = fmt.startswith("doc")
            mode: Literal["document", "video"] = "document" if as_file else "video"
            path = await render_video_resolution(job, height, as_file=as_file, progress=prog)
            mb = path.stat().st_size / (1024 * 1024)
            await send_media_safe(
                callback.message,
                path,
                mode,
                caption=f"Готово ({mb:.1f} МБ)",
                reply_markup=upsells_kb(job_id),
                progress=prog,
            )
        elif fmt == "mp3":
            path = await render_audio_mp3(job, progress=prog)
            mb = path.stat().st_size / (1024 * 1024)
            caption_support = f"\nПо всем вопросам пишите мне: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
            await send_media_safe(
                callback.message,
                path,
                "audio",
                caption=f"Аудио MP3 ({mb:.1f} МБ){caption_support}",
                progress=prog,
            )
    except Exception as exc:
        logger.exception("Download failed")
        await status.edit_text(
            f"Ошибка при обработке: {html.escape(str(exc))}\n<i>{SUPPORT_LINE}</i>"
        )
        return
    finally:
        prog.done = True
        anim_task.cancel()
        await asyncio.gather(anim_task, return_exceptions=True)
        ACTIVE_TASKS.pop((chat_id, task_id), None)

    await status.delete()


@router.callback_query(F.data.startswith("enh_menu:"))
async def on_enhance_menu(callback: CallbackQuery) -> None:
    _, effect, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела, отправь ссылку заново.", show_alert=True)
        return

    title = ENHANCE_TITLES.get(effect, effect)
    stars = effect_price_stars(effect)
    price_note = f" · {stars} ⭐" if stars > 0 else " · бесплатно"
    await callback.answer()
    await callback.message.answer(
        f"Как отправить результат ({html.escape(title)}{price_note})?\n"
        "<i>Совет: «Файл» — без сжатия в чате; «Как через галерею» — с превью видео.</i>\n"
        f"<i>{SUPPORT_LINE}</i>",
        reply_markup=enhance_choice_kb(effect, job_id),
    )


@router.callback_query(F.data.startswith("enh_send:"))
async def on_enhance_send(callback: CallbackQuery, bot: Bot) -> None:
    _, effect, mode_short, job_id = callback.data.split(":", 3)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела, отправь ссылку заново.", show_alert=True)
        return

    if effect not in ("4k", "90", "120"):
        await callback.answer("Неизвестный режим.", show_alert=True)
        return

    mode: Literal["document", "video"] = "document" if mode_short == "doc" else "video"
    user_id = callback.from_user.id if callback.from_user else 0
    stars = effect_price_stars(effect)

    if stars > 0 and not is_admin_user(user_id):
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
        desc_support = f" По всем вопросам пишите мне: {ADMIN_CONTACT}" if ADMIN_CONTACT else ""
        await bot.send_invoice(
            chat_id=callback.message.chat.id,
            title=title,
            description=(
                f"Обработка {title} "
                f"({'файл' if mode == 'document' else 'как через галерею'})."
                f"{desc_support}"
            ),
            payload=payload,
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice(label=title, amount=stars)],
        )
        return

    if stars > 0 and is_admin_user(user_id):
        await callback.answer("Запускаю обработку (админ-доступ)...")
    else:
        await callback.answer(f"Запускаю {ENHANCE_TITLES[effect]}...")

    await execute_enhance_and_send(callback.message, job, effect, mode)


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    try:
        if pre_checkout_query.currency != "XTR":
            await pre_checkout_query.answer(ok=False, error_message="Неверная валюта.")
            return
        data = json.loads(pre_checkout_query.invoice_payload)
        effect = data.get("effect")
        if effect not in PAID_EFFECTS or not data.get("url"):
            await pre_checkout_query.answer(ok=False, error_message="Некорректный заказ.")
            return
        expected_stars = effect_price_stars(effect)
        if pre_checkout_query.total_amount < expected_stars:
            await pre_checkout_query.answer(ok=False, error_message="Неверная сумма.")
            return
        await pre_checkout_query.answer(ok=True)
    except Exception:
        await pre_checkout_query.answer(ok=False, error_message="Ошибка проверки счёта.")


@router.message(F.successful_payment)
async def on_successful_payment(message: Message) -> None:
    payment = message.successful_payment
    if not payment or payment.currency != "XTR":
        return

    try:
        data = json.loads(payment.invoice_payload)
    except Exception:
        await message.answer(
            f"Оплата прошла, но не удалось прочитать данные заказа.\n<i>{SUPPORT_LINE}</i>"
        )
        return

    effect = data.get("effect")
    mode = data.get("mode")
    job_id = data.get("job_id")
    url = data.get("url")
    user_id = message.from_user.id if message.from_user else 0

    if effect not in PAID_EFFECTS or mode not in ("document", "video") or not job_id or not url:
        await message.answer(
            f"Оплата получена, но данные задачи неполные.\n<i>{SUPPORT_LINE}</i>"
        )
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
