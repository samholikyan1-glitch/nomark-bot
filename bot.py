import asyncio
import logging
import os
import re
import uuid
from pathlib import Path

from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import CommandStart
from aiogram.types import FSInputFile, LabeledPrice, PreCheckoutQuery
from aiogram.utils.keyboard import InlineKeyboardBuilder
import yt_dlp

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "ТВОЙ_ТОКЕН_ИЗ_BOTFATHER")
UPSCALE_PRICE_STARS = 25

DOWNLOAD_DIR = Path("downloads")
DOWNLOAD_DIR.mkdir(exist_ok=True)

URL_RE = re.compile(
    r"https?://(?:www\.|m\.|vm\.|vt\.|music\.)?"
    r"(?:tiktok\.com|instagram\.com|youtube\.com|youtu\.be)/\S+",
    re.IGNORECASE,
)

# Временное хранилище задач
PENDING_JOBS: dict[str, dict] = {}
PENDING_UPSCALE: dict[str, Path] = {}

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


def extract_url(text: str | None) -> str | None:
    if not text:
        return None
    match = URL_RE.search(text)
    if not match:
        return None
    return match.group(0).rstrip(").,]>\"'")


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
    elif mode in ("hd_doc", "hd_vid"):
        ydl_opts = {
            **common_opts,
            "format": "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/best[height<=1080][ext=mp4]/best",
            "merge_output_format": "mp4",
        }
    else:
        # sd_doc / sd_vid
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


async def run_ffmpeg_upscale_x2(input_path: Path, output_path: Path) -> None:
    # Реальный апскейл x2 + резкость через ffmpeg (без тяжёлого 4K-рендера на сервере)
    cmd = [
        "ffmpeg", "-y", "-i", str(input_path),
        "-vf", "scale=iw*2:ih*2:flags=lanczos,cas=0.6",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
        "-c:a", "copy",
        str(output_path),
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(stderr.decode(errors="ignore")[:300])


async def process_upscale_and_send(message: types.Message, status_msg: types.Message, job_id: str):
    input_path = PENDING_UPSCALE.pop(job_id, None)
    if not input_path or not input_path.exists():
        await status_msg.edit_text("Файл уже удалился. Скинь ссылку ещё раз.")
        return

    output_path = DOWNLOAD_DIR / f"upscaled_4k_{job_id}.mp4"
    try:
        await run_ffmpeg_upscale_x2(input_path, output_path)
        size_mb = output_path.stat().st_size / (1024 * 1024)
        if size_mb > 49:
            await status_msg.edit_text(
                f"Файл после обработки весит {size_mb:.1f} МБ — это больше лимита Telegram Bot API (~50 МБ)."
            )
            return

        await message.answer_document(
            document=FSInputFile(str(output_path)),
            caption=f"✨ Готово! Апскейл 4К отправлен файлом ({size_mb:.1f} МБ).",
        )
        await status_msg.delete()
    except Exception as e:
        await status_msg.edit_text(f"Ошибка при Апскейл 4К: {e}")
    finally:
        for p in (input_path, output_path):
            try:
                if p.exists():
                    p.unlink()
            except Exception:
                pass


@dp.message(CommandStart())
async def cmd_start(message: types.Message):
    await message.answer(
        "Привет! Скинь ссылку на **TikTok**, **Instagram Reels/пост** или **YouTube / Shorts**.\n\n"
        "Можно скачать видео в плеере, файлом (без сжатия), вытащить MP3 или сделать **Апскейл 4К** за звёзды.",
        parse_mode="Markdown",
    )


@dp.message(F.text)
async def handle_link(message: types.Message):
    url = extract_url(message.text)
    if not url:
        await message.answer("Пришли корректную ссылку на TikTok, Instagram или YouTube.")
        return

    job_id = uuid.uuid4().hex[:10]
    PENDING_JOBS[job_id] = {"url": url, "user_id": message.from_user.id}

    kb = InlineKeyboardBuilder()
    kb.button(text="▶️ Видео 720p", callback_data=f"dl:{job_id}:sd_vid")
    kb.button(text="▶️ Видео 1080p", callback_data=f"dl:{job_id}:hd_vid")
    kb.row()
    kb.button(text="📄 Файл 720p", callback_data=f"dl:{job_id}:sd_doc")
    kb.button(text="📄 Файл 1080p", callback_data=f"dl:{job_id}:hd_doc")
    kb.row()
    kb.button(text="🎵 Аудио MP3 файлом", callback_data=f"dl:{job_id}:audio")
    kb.adjust(2, 2, 1)

    await message.answer("Выбери формат скачивания:", reply_markup=kb.as_markup())


@dp.callback_query(F.data.startswith("dl:"))
async def on_download_choice(callback: types.CallbackQuery):
    _, job_id, mode = callback.data.split(":", 2)
    job = PENDING_JOBS.get(job_id)
    if not job:
        await callback.answer("Ссылка устарела, отправь её заново.", show_alert=True)
        return

    await callback.answer()
    status_msg = await callback.message.edit_text("⏳ Скачиваю медиа, подожди...")

    try:
        file_path = await asyncio.to_thread(_download_media_sync, job["url"], mode, job_id)
        size_mb = file_path.stat().st_size / (1024 * 1024)

        if size_mb > 49:
            file_path.unlink(missing_ok=True)
            await status_msg.edit_text(
                f"Файл весит {size_mb:.1f} МБ — это больше лимита Telegram Bot API (~50 МБ). Попробуй формат попроще."
            )
            return

        caption = f"Готово ({size_mb:.1f} МБ)"
        input_file = FSInputFile(str(file_path))

        if mode in ("sd_vid", "hd_vid"):
            await callback.message.answer_video(video=input_file, caption=caption)
        else:
            await callback.message.answer_document(document=input_file, caption=caption)

        await status_msg.delete()

        if mode in ("sd_vid", "hd_vid", "sd_doc", "hd_doc"):
            upscale_id = uuid.uuid4().hex[:10]
            PENDING_UPSCALE[upscale_id] = file_path

            kb = InlineKeyboardBuilder()
            kb.button(
                text=f"✨ Апскейл 4К ({UPSCALE_PRICE_STARS} ⭐)",
                callback_data=f"buy_upscale:{upscale_id}",
            )
            await callback.message.answer(
                "Нужен **Апскейл 4К** файлом без сжатия?",
                reply_markup=kb.as_markup(),
                parse_mode="Markdown",
            )
        else:
            file_path.unlink(missing_ok=True)

    except Exception as e:
        logging.exception("Download error")
        await status_msg.edit_text(f"Не удалось скачать: {e}")


@dp.callback_query(F.data.startswith("buy_upscale:"))
async def buy_upscale(callback: types.CallbackQuery):
    upscale_id = callback.data.split(":", 1)[1]
    file_path = PENDING_UPSCALE.get(upscale_id)
    if not file_path or not file_path.exists():
        await callback.answer("Файл уже удалился, скачай видео заново.", show_alert=True)
        return

    await callback.message.answer_invoice(
        title="Апскейл 4К",
        description="Повышение чёткости x2 и отправка готовым файлом",
        payload=upscale_id,
        currency="XTR",
        prices=[LabeledPrice(label="Апскейл 4К (1 видео)", amount=UPSCALE_PRICE_STARS)],
    )
    await callback.answer()


@dp.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)


@dp.message(F.successful_payment)
async def on_successful_payment(message: types.Message):
    upscale_id = message.successful_payment.invoice_payload
    status_msg = await message.answer("✅ Оплата прошла! Запускаю Апскейл 4К...")
    asyncio.create_task(process_upscale_and_send(message, status_msg, upscale_id))


async def main():
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
