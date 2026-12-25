import asyncio
import logging
import os
import re
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from aiogram import Bot, Dispatcher, F, types
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.filters import CommandStart
from aiogram.types import FSInputFile, LabeledPrice, PreCheckoutQuery
from aiogram.utils.keyboard import InlineKeyboardBuilder
import yt_dlp

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "ТВОЙ_ТОКЕН_ИЗ_BOTFATHER")
BOT_API_SERVER_URL = os.getenv("BOT_API_SERVER_URL", "").strip()
MAX_FILE_SIZE_MB = float(os.getenv("MAX_FILE_SIZE_MB", "1900"))


def _parse_admin_ids() -> set[int]:
    raw = os.getenv("ADMIN_IDS", "6040416043")
    result: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            result.add(int(part))
    return result


ADMIN_IDS: set[int] = _parse_admin_ids()

PRICE_UPSCALE = 15
PRICE_FPS_90 = 25
PRICE_FPS_120 = 35

MAX_INTERPOLATE_SECONDS = 25
RENDER_TIMEOUT_SECONDS = 420

# Примерные множители рендера (сек обработки на 1 сек видео)
ETA_MULTIPLIERS = {
    "upscale_lite": 1.2,
    "fps90": 14.0,
    "fps120": 28.0,
}

DOWNLOAD_DIR = Path("downloads")
DOWNLOAD_DIR.mkdir(exist_ok=True)

COOKIES_PATH = Path("cookies.txt")
YT_COOKIES = os.getenv("YT_COOKIES")
if YT_COOKIES:
    COOKIES_PATH.write_text(YT_COOKIES, encoding="utf-8")

URL_RE = re.compile(
    r"https?://(?:www\.|m\.|vm\.|vt\.|music\.)?"
    r"(?:tiktok\.com|instagram\.com|youtube\.com|youtu\.be)/\S+",
    re.IGNORECASE,
)


@dataclass
class ActiveRender:
    job_id: str
    label: str
    started_at: float
    estimated_total_sec: float
    proc: asyncio.subprocess.Process | None = None


PENDING_JOBS: dict[str, dict] = {}
PENDING_MEDIA: dict[str, Path] = {}
ACTIVE_RENDERS: dict[int, ActiveRender] = {}


def _build_bot() -> Bot:
    if BOT_API_SERVER_URL:
        server = TelegramAPIServer.from_base(BOT_API_SERVER_URL, is_local=True)
        session = AiohttpSession(api=server)
        logging.info("Using local Bot API server: %s", BOT_API_SERVER_URL)
        return Bot(token=BOT_TOKEN, session=session)
    logging.warning("BOT_API_SERVER_URL not set; cloud Bot API still enforces ~50 MB upload limit.")
    return Bot(token=BOT_TOKEN)


bot = _build_bot()
dp = Dispatcher()


def extract_url(text: str | None) -> str | None:
    if not text:
        return None
    match = URL_RE.search(text)
    if not match:
        return None
    return match.group(0).rstrip(").,]>\"'")


def _format_eta_text(active: ActiveRender) -> str:
    elapsed = int(time.monotonic() - active.started_at)
    est = int(active.estimated_total_sec)
    if est <= 0:
        return f"⏳ Подождите, видео готовится ({active.label}). Прошло {elapsed} сек."
    remaining = est - elapsed
    if remaining > 5:
        return (
            f"⏳ Подождите, видео готовится ({active.label}). "
            f"Прошло {elapsed} сек, примерно осталось ~{remaining} сек (оценка ~{est} сек)."
        )
    return (
        f"⏳ Подождите, видео готовится ({active.label}). "
        f"Прошло {elapsed} сек — оценка (~{est} сек) пройдена, дожимаю финальные кадры."
    )


async def get_video_duration(path: Path) -> float:
    proc = await asyncio.create_subprocess_exec(
        "ffprobe",
        "-v", "error",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        str(path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, _ = await proc.communicate()
    try:
        return float(out.decode().strip())
    except Exception:
        return 0.0


def _download_media_sync(url: str, mode: str, job_id: str) -> Path:
    out_tmpl = str(DOWNLOAD_DIR / f"{job_id}.%(ext)s")

    common_opts = {
        "outtmpl": out_tmpl,
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "extractor_args": {
            "youtube": {"player_client": ["android", "web"]},
        },
    }

    if COOKIES_PATH.exists():
        common_opts["cookiefile"] = str(COOKIES_PATH)

    if mode == "audio":
        ydl_opts = {
            **common_opts,
            "format": "bestaudio/best",
            "postprocessors": [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }
            ],
        }
    elif mode == "hd_doc":
        ydl_opts = {
            **common_opts,
            "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
            "merge_output_format": "mp4",
        }
    else:
        ydl_opts = {
            **common_opts,
            "format": "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best[height<=720][ext=mp4]/best",
            "merge_output_format": "mp4",
        }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        prepared = Path(ydl.prepare_filename(info))

    if mode == "audio":
        mp3_path = prepared.with_suffix(".mp3")
        if mp3_path.exists():
            return mp3_path

    mp4_path = prepared.with_suffix(".mp4")
    if mp4_path.exists():
        return mp4_path

    candidates = sorted(DOWNLOAD_DIR.glob(f"{job_id}.*"))
    if candidates:
        return candidates[0]

    raise FileNotFoundError("Не удалось найти скачанный файл.")


async def run_ffmpeg_effect(
    input_path: Path,
    output_path: Path,
    effect: str,
    duration: float,
    render_state: ActiveRender,
) -> None:
    if effect == "upscale_lite":
        cmd = [
            "ffmpeg", "-y", "-i", str(input_path),
            "-vf", "scale=trunc(iw*1.25/2)*2:trunc(ih*1.25/2)*2:flags=bilinear,cas=0.25",
            "-c:v", "libx264", "-preset", "ultrafast", "-crf", "24",
            "-c:a", "copy",
            str(output_path),
        ]
    elif effect == "fps90":
        if duration > MAX_INTERPOLATE_SECONDS:
            raise RuntimeError(
                f"90 FPS доступен для роликов до {MAX_INTERPOLATE_SECONDS} сек (сейчас {duration:.0f} сек)."
            )
        vf = "minterpolate=fps=90:mi_mode=mci:mc_mode=obmc:me_mode=esa:vsbmc=0:scd=none"
        cmd = [
            "ffmpeg", "-y", "-i", str(input_path),
            "-vf", vf,
            "-c:v", "libx264",
            "-preset", "veryfast",
            "-crf", "22",
            "-b:v", "8M",
            "-maxrate", "12M",
            "-bufsize", "16M",
            "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "192k",
            "-movflags", "+faststart",
            str(output_path),
        ]
    elif effect == "fps120":
        if duration > MAX_INTERPOLATE_SECONDS:
            raise RuntimeError(
                f"120 FPS (HQ) доступен для роликов до {MAX_INTERPOLATE_SECONDS} сек (сейчас {duration:.0f} сек)."
            )
        vf = (
            "minterpolate=fps=120:mi_mode=mci:mc_mode=aobmc:"
            "me_mode=bidir:vsbmc=1:scd=fdiff"
        )
        cmd = [
            "ffmpeg", "-y", "-i", str(input_path),
            "-vf", vf,
            "-c:v", "libx264",
            "-preset", "medium",
            "-crf", "16",
            "-b:v", "25M",
            "-maxrate", "35M",
            "-bufsize", "50M",
            "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "320k",
            "-movflags", "+faststart",
            str(output_path),
        ]
    else:
        raise ValueError("Неизвестный режим обработки")

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    render_state.proc = proc

    try:
        _, stderr = await asyncio.wait_for(
            proc.communicate(),
            timeout=RENDER_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        raise RuntimeError(f"Превышен лимит ожидания ({RENDER_TIMEOUT_SECONDS} сек).")
    except Exception:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()
        raise

    if proc.returncode != 0:
        raise RuntimeError(stderr.decode(errors="ignore")[:300])


async def _heartbeat_status(
    status_msg: types.Message,
    render_state: ActiveRender,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=20)
            break
        except asyncio.TimeoutError:
            try:
                await status_msg.edit_text(_format_eta_text(render_state))
            except Exception:
                pass


async def process_fx_and_send(
    message: types.Message,
    status_msg: types.Message,
    user_id: int,
    job_id: str,
    effect: str,
):
    input_path = PENDING_MEDIA.get(job_id)
    if not input_path or not input_path.exists():
        await status_msg.edit_text("Файл уже удалился. Скинь ссылку ещё раз.")
        return

    labels = {
        "upscale_lite": "Апскейл 4К (лайт)",
        "fps90": "90 FPS (лайт)",
        "fps120": "120 FPS (HQ)",
    }
    label = labels.get(effect, effect)
    output_path = DOWNLOAD_DIR / f"fx_{effect}_{job_id}.mp4"
    should_delete_input = False

    duration = await get_video_duration(input_path)
    mult = ETA_MULTIPLIERS.get(effect, 10.0)
    est_sec = max(10.0, duration * mult) if duration > 0 else 60.0

    render_state = ActiveRender(
        job_id=job_id,
        label=label,
        started_at=time.monotonic(),
        estimated_total_sec=est_sec,
    )
    ACTIVE_RENDERS[user_id] = render_state
    stop_event = asyncio.Event()
    heartbeat_task = asyncio.create_task(_heartbeat_status(status_msg, render_state, stop_event))

    try:
        await status_msg.edit_text(_format_eta_text(render_state))
        logging.info(
            "Render start user=%s job=%s effect=%s dur=%.1fs est=%.0fs",
            user_id, job_id, effect, duration, est_sec,
        )
        await run_ffmpeg_effect(input_path, output_path, effect, duration, render_state)
        size_mb = output_path.stat().st_size / (1024 * 1024)
        if size_mb > MAX_FILE_SIZE_MB:
            await status_msg.edit_text(
                f"{label} получился {size_mb:.1f} МБ — это больше лимита ({MAX_FILE_SIZE_MB:.0f} МБ)."
            )
            return

        doc = FSInputFile(str(output_path), filename=f"{effect}_{job_id}.mp4")
        await message.answer_document(
            document=doc,
            caption=f"Файл без сжатия: {label} ({size_mb:.1f} МБ).",
            disable_content_type_detection=True,
        )
        await status_msg.delete()
        should_delete_input = True
        logging.info("Render done user=%s job=%s size=%.1fMB", user_id, job_id, size_mb)
    except Exception as e:
        logging.exception("Render error user=%s job=%s", user_id, job_id)
        await status_msg.edit_text(f"Ошибка при обработке ({label}): {e}")
    finally:
        stop_event.set()
        heartbeat_task.cancel()
        if ACTIVE_RENDERS.get(user_id) is render_state:
            ACTIVE_RENDERS.pop(user_id, None)
        if output_path.exists():
            try:
                output_path.unlink()
            except Exception:
                pass
        if should_delete_input:
            PENDING_MEDIA.pop(job_id, None)
            try:
                if input_path.exists():
                    input_path.unlink()
            except Exception:
                pass


@dp.message(CommandStart())
async def cmd_start(message: types.Message):
    await message.answer(
        "Скинь ссылку на **TikTok**, **Instagram** или **YouTube / Shorts**.\n"
        "Видео отдаю **только файлом без сжатия**, а после доступны **Апскейл 4К**, "
        "**90 FPS** и **120 FPS HQ**.",
        parse_mode="Markdown",
    )


@dp.message(F.text)
async def handle_text(message: types.Message):
    url = extract_url(message.text)
    if not url:
        user_id = message.from_user.id if message.from_user else 0
        active = ACTIVE_RENDERS.get(user_id)
        if active and (active.proc is None or active.proc.returncode is None):
            await message.answer(_format_eta_text(active))
            return
        await message.answer("Пришли корректную ссылку на TikTok, Instagram или YouTube.")
        return

    job_id = uuid.uuid4().hex[:10]
    PENDING_JOBS[job_id] = {"url": url, "user_id": message.from_user.id}

    kb = InlineKeyboardBuilder()
    kb.button(text="📄 Файл 720p", callback_data=f"dl:{job_id}:sd_doc")
    kb.button(text="📄 Файл MAX", callback_data=f"dl:{job_id}:hd_doc")
    kb.row()
    kb.button(text="🎵 Аудио MP3 файлом", callback_data=f"dl:{job_id}:audio")
    kb.adjust(2, 1)

    await message.answer("Выбери формат скачивания (только файл):", reply_markup=kb.as_markup())


@dp.callback_query(F.data.startswith("dl:"))
async def on_download_choice(callback: types.CallbackQuery):
    _, job_id, mode = callback.data.split(":", 2)
    job = PENDING_JOBS.get(job_id)
    if not job:
        await callback.answer("Ссылка устарела, отправь её заново.", show_alert=True)
        return

    await callback.answer()
    status_msg = await callback.message.edit_text("⏳ Скачиваю медиа файлом...")

    try:
        file_path = await asyncio.to_thread(_download_media_sync, job["url"], mode, job_id)
        size_mb = file_path.stat().st_size / (1024 * 1024)

        if size_mb > MAX_FILE_SIZE_MB:
            file_path.unlink(missing_ok=True)
            await status_msg.edit_text(
                f"Файл весит {size_mb:.1f} МБ — выше лимита ({MAX_FILE_SIZE_MB:.0f} МБ)."
            )
            return

        caption = f"Готово файлом ({size_mb:.1f} МБ)"
        input_file = FSInputFile(str(file_path), filename=file_path.name)
        await callback.message.answer_document(
            document=input_file,
            caption=caption,
            disable_content_type_detection=True,
        )
        await status_msg.delete()

        if mode in ("sd_doc", "hd_doc"):
            media_id = uuid.uuid4().hex[:10]
            PENDING_MEDIA[media_id] = file_path

            kb = InlineKeyboardBuilder()
            kb.button(
                text=f"✨ Апскейл 4К ({PRICE_UPSCALE} ⭐)",
                callback_data=f"buy_fx:{media_id}:upscale_lite",
            )
            kb.row()
            kb.button(
                text=f"⚡ 90 FPS ({PRICE_FPS_90} ⭐)",
                callback_data=f"buy_fx:{media_id}:fps90",
            )
            kb.button(
                text=f"🚀 120 FPS HQ ({PRICE_FPS_120} ⭐)",
                callback_data=f"buy_fx:{media_id}:fps120",
            )
            kb.adjust(1, 2)

            await callback.message.answer(
                "Дополнительная обработка (строго файлом без сжатия):",
                reply_markup=kb.as_markup(),
            )
        else:
            file_path.unlink(missing_ok=True)

    except Exception as e:
        logging.exception("Download error")
        await status_msg.edit_text(f"Не удалось скачать: {e}")


@dp.callback_query(F.data.startswith("buy_fx:"))
async def buy_fx(callback: types.CallbackQuery):
    _, media_id, effect = callback.data.split(":", 2)
    file_path = PENDING_MEDIA.get(media_id)
    if not file_path or not file_path.exists():
        await callback.answer("Файл уже удалился, скачай видео заново.", show_alert=True)
        return

    invoices = {
        "upscale_lite": ("Апскейл 4К", "Лёгкий апскейл (~25-30%) без нагрузки на сервер", PRICE_UPSCALE),
        "fps90": ("90 FPS", "Облегчённая интерполяция до 90 FPS", PRICE_FPS_90),
        "fps120": ("120 FPS HQ", "Максимальное качество и высокий битрейт 120 FPS", PRICE_FPS_120),
    }
    if effect not in invoices:
        await callback.answer("Неизвестный режим.", show_alert=True)
        return

    user_id = callback.from_user.id if callback.from_user else 0
    if user_id in ADMIN_IDS:
        if user_id in ACTIVE_RENDERS:
            await callback.answer("У тебя уже идёт обработка видео.", show_alert=True)
            return
        await callback.answer("Режим админа: без оплаты")
        status_msg = await callback.message.answer("🛠 Запускаю обработку (админ-доступ)...")
        asyncio.create_task(process_fx_and_send(callback.message, status_msg, user_id, media_id, effect))
        return

    title, desc, price = invoices[effect]
    await callback.message.answer_invoice(
        title=title,
        description=desc,
        payload=f"{effect}:{media_id}",
        currency="XTR",
        prices=[LabeledPrice(label=title, amount=price)],
    )
    await callback.answer()


@dp.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)


@dp.message(F.successful_payment)
async def on_successful_payment(message: types.Message):
    payload = message.successful_payment.invoice_payload
    if ":" not in payload:
        await message.answer("Оплата прошла, но не удалось определить режим.")
        return

    effect, media_id = payload.split(":", 1)
    user_id = message.from_user.id if message.from_user else 0
    status_msg = await message.answer("✅ Оплата прошла! Запускаю обработку...")
    asyncio.create_task(process_fx_and_send(message, status_msg, user_id, media_id, effect))


async def main():
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
