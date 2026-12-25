import asyncio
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

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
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

UPSCALE_4K_STARS = int(os.getenv("UPSCALE_4K_STARS", "15"))
JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_HOURS", "6")) * 3600
DB_PATH = Path(os.getenv("DB_PATH", "/tmp/nomark_bot.db"))

DEFAULT_ADMIN_ID = 6040416043
_admin_raw = os.getenv("ADMIN_ID", "").strip()
ADMIN_ID: int = int(_admin_raw) if _admin_raw.isdigit() else DEFAULT_ADMIN_ID

ENHANCE_TITLES: dict[str, str] = {
    "4k": "Апскейл 4K",
    "90": "90 FPS",
    "120": "120 FPS",
}

JOB_LOCKS: dict[str, asyncio.Lock] = {}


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


def is_admin(message: Message) -> bool:
    return message.from_user is not None and message.from_user.id == ADMIN_ID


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

    api_url = os.getenv("BOT_API_SERVER_URL", "").strip()
    if api_url:
        logger.info("Using local Bot API server: %s", api_url)
        server = TelegramAPIServer.from_base(api_url, is_local=True)
        session = AiohttpSession(api=server)
        return Bot(token=token, session=session)

    logger.info("Using default Telegram Bot API server")
    return Bot(token=token)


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
                )
            ],
            [
                InlineKeyboardButton(
                    text="⚡ Плавность 90 FPS",
                    callback_data=f"enh_menu:90:{job_id}",
                ),
                InlineKeyboardButton(
                    text="🚀 Плавность 120 FPS",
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


async def run_cmd(*args: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    return proc.returncode, out.decode(errors="ignore"), err.decode(errors="ignore")


async def ensure_job_ready(job: JobRecord) -> JobRecord:
    job.work_dir.mkdir(parents=True, exist_ok=True)
    async with get_job_lock(job.job_id):
        if job.source_path and job.source_path.exists():
            return job

        out_template = str(job.work_dir / "source.%(ext)s")
        code, _, err = await run_cmd(
            "yt-dlp",
            "--no-playlist",
            "-f",
            "bv*+ba/b",
            "--merge-output-format",
            "mp4",
            "-o",
            out_template,
            job.url,
        )
        if code != 0:
            raise RuntimeError(f"Ошибка yt-dlp: {err[-400:]}")

        matches = list(job.work_dir.glob("source.*"))
        if not matches:
            raise RuntimeError("Файл не найден после скачивания.")
        job.source_path = matches[0]
        await STORAGE.set_source_path(job.job_id, job.source_path)
        return job


async def run_ffmpeg_safe(
    src: Path,
    dst: Path,
    vf: str,
    preset: str = "veryfast",
    crf: str = "23",
    audio_copy: bool = False,
) -> None:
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
            "128k",
        ]
    )

    code, _, err = await run_cmd(
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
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
        "-crf",
        crf,
        "-threads",
        "2",
        *audio_args,
        "-movflags",
        "+faststart",
        "-max_muxing_queue_size",
        "1024",
        str(dst),
    )
    if code == 0:
        return

    # Фолбэк 1: перекодируем видео с чётким стерео-звуком 48 кГц
    fallback_vf = "scale=trunc(iw/2)*2:trunc(ih/2)*2"
    code2, _, err2 = await run_cmd(
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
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
        "-crf",
        "25",
        "-threads",
        "2",
        "-af",
        "aresample=async=1:first_pts=0",
        "-ar",
        "48000",
        "-ac",
        "2",
        "-c:a",
        "aac",
        "-b:a",
        "128k",
        "-movflags",
        "+faststart",
        str(dst),
    )
    if code2 == 0:
        return

    # Фолбэк 2: если звук всё равно битый — отдаём видео без аудиодорожки
    code3, _, err3 = await run_cmd(
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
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
        "-crf",
        "25",
        "-threads",
        "2",
        "-an",
        "-movflags",
        "+faststart",
        str(dst),
    )
    if code3 != 0:
        raise RuntimeError(f"{err[-250:] or err2[-250:] or err3[-250:]}")


async def render_video_resolution(job: JobRecord, height: int) -> Path:
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    dst = job.work_dir / f"video_{height}p.mp4"
    if dst.exists():
        return dst

    vf = (
        f"scale=-2:{height}:force_original_aspect_ratio=decrease:flags=lanczos,"
        "crop=trunc(iw/2)*2:trunc(ih/2)*2"
    )
    try:
        await run_ffmpeg_safe(job.source_path, dst, vf=vf, preset="veryfast", crf="23")
    except Exception as exc:
        raise RuntimeError(f"Ошибка ffmpeg ({height}p): {exc}") from exc
    return dst


async def render_audio_mp3(job: JobRecord) -> Path:
    job = await ensure_job_ready(job)
    assert job.source_path is not None
    dst = job.work_dir / "audio.mp3"
    if dst.exists():
        return dst

    code, _, err = await run_cmd(
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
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
        "-q:a",
        "2",
        str(dst),
    )
    if code != 0:
        raise RuntimeError(f"Ошибка ffmpeg (mp3): {err[-400:]}")
    return dst


async def render_enhance(job: JobRecord, effect: Literal["4k", "90", "120"]) -> Path:
    job = await ensure_job_ready(job)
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

    try:
        await run_ffmpeg_safe(
            job.source_path,
            dst,
            vf=vf,
            preset="fast",
            crf="20",
            audio_copy=True,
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
) -> None:
    size = file_path.stat().st_size
    max_bytes = get_max_file_bytes()
    if size > max_bytes:
        size_mb = size / (1024 * 1024)
        limit_mb = max_bytes / (1024 * 1024)
        await message.answer(
            f"Файл слишком большой ({size_mb:.1f} МБ), текущий лимит {limit_mb:.0f} МБ."
        )
        return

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
    title = ENHANCE_TITLES[effect]
    status = await message.answer(f"Обрабатываю {title}, подожди...")
    try:
        output_path = await render_enhance(job, effect)
        label = "файл" if mode == "document" else "галерея"
        await send_media_safe(
            message,
            output_path,
            mode,
            caption=f"Готово: {title} ({label})",
        )
    except Exception as exc:
        logger.exception("Enhance failed")
        await status.edit_text(f"Ошибка при обработке {title}: {exc}")
        return
    await status.delete()


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Скинь ссылку на TikTok, Instagram или YouTube / Shorts.\n"
        f"После скачивания доступны Апскейл 4K ({UPSCALE_4K_STARS} ⭐), 90 FPS и 120 FPS."
    )


@router.message(Command("refund"))
async def cmd_refund(message: Message, bot: Bot) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit():
        await message.answer("Использование: /refund <user_id> <telegram_payment_charge_id>")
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
        await message.answer("Не удалось выполнить возврат.")


@router.message(F.text)
async def handle_link(message: Message) -> None:
    match = URL_RE.search(message.text or "")
    if not match:
        await message.answer("Пришли корректную ссылку на TikTok, Instagram или YouTube.")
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
        "Выбери формат скачивания:",
        reply_markup=format_menu_kb(job_id),
    )


@router.callback_query(F.data.startswith("dl:"))
async def on_download_format(callback: CallbackQuery) -> None:
    _, fmt, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела, отправь ссылку заново.", show_alert=True)
        return

    await callback.answer()
    status = await callback.message.answer("Готовлю файл...")

    try:
        if fmt == "vid720":
            path = await render_video_resolution(job, 720)
            await send_media_safe(
                callback.message,
                path,
                "video",
                caption="Готово: Видео 720p",
                reply_markup=upsells_kb(job_id),
            )
        elif fmt == "vid1080":
            path = await render_video_resolution(job, 1080)
            await send_media_safe(
                callback.message,
                path,
                "video",
                caption="Готово: Видео 1080p",
                reply_markup=upsells_kb(job_id),
            )
        elif fmt == "doc720":
            path = await render_video_resolution(job, 720)
            await send_media_safe(
                callback.message,
                path,
                "document",
                caption="Готово: Файл 720p",
                reply_markup=upsells_kb(job_id),
            )
        elif fmt == "doc1080":
            path = await render_video_resolution(job, 1080)
            await send_media_safe(
                callback.message,
                path,
                "document",
                caption="Готово: Файл 1080p",
                reply_markup=upsells_kb(job_id),
            )
        elif fmt == "mp3":
            path = await render_audio_mp3(job)
            await send_media_safe(callback.message, path, "audio", caption="Аудио MP3 файлом")
    except Exception as exc:
        logger.exception("Download failed")
        await status.edit_text(f"Ошибка при обработке: {exc}")
        return

    await status.delete()


@router.callback_query(F.data.startswith("enh_menu:"))
async def on_enhance_menu(callback: CallbackQuery) -> None:
    _, effect, job_id = callback.data.split(":", 2)
    job = await STORAGE.get_job(job_id)
    if not job:
        await callback.answer("Задача устарела, отправь ссылку заново.", show_alert=True)
        return

    title = ENHANCE_TITLES.get(effect, effect)
    await callback.answer()
    await callback.message.answer(
        f"Как отправить результат ({title})?",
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
    await callback.answer()

    if effect == "4k":
        payload = json.dumps(
            {
                "effect": "4k",
                "mode": mode,
                "job_id": job_id,
                "url": job.url,
            }
        )
        await bot.send_invoice(
            chat_id=callback.message.chat.id,
            title="Апскейл 4K",
            description=f"Обработка видео в 4K ({'файл' if mode == 'document' else 'как через галерею'}).",
            payload=payload,
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice(label="Апскейл 4K", amount=UPSCALE_4K_STARS)],
        )
        return

    await execute_enhance_and_send(callback.message, job, effect, mode)


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    try:
        if pre_checkout_query.currency != "XTR":
            await pre_checkout_query.answer(ok=False, error_message="Неверная валюта.")
            return
        if pre_checkout_query.total_amount < UPSCALE_4K_STARS:
            await pre_checkout_query.answer(ok=False, error_message="Неверная сумма.")
            return
        data = json.loads(pre_checkout_query.invoice_payload)
        if data.get("effect") != "4k" or not data.get("url"):
            await pre_checkout_query.answer(ok=False, error_message="Некорректный заказ.")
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
        await message.answer("Оплата прошла, но не удалось прочитать данные заказа.")
        return

    effect = data.get("effect")
    mode = data.get("mode")
    job_id = data.get("job_id")
    url = data.get("url")
    user_id = message.from_user.id if message.from_user else 0

    if effect != "4k" or mode not in ("document", "video") or not job_id or not url:
        await message.answer("Оплата получена, но данные задачи неполные.")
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

    await execute_enhance_and_send(message, job, "4k", mode)


async def cleanup_loop() -> None:
    while True:
        await asyncio.sleep(900)
        expired = await STORAGE.pop_expired_jobs(time.time() - JOB_TTL_SECONDS)
        for job in expired:
            shutil.rmtree(job.work_dir, ignore_errors=True)
            JOB_LOCKS.pop(job.job_id, None)


async def main() -> None:
    bot = create_bot()
    dp = Dispatcher()
    dp.include_router(router)

    cleaner = asyncio.create_task(cleanup_loop())
    try:
        await dp.start_polling(bot)
    finally:
        cleaner.cancel()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
