import asyncio
import logging
import os
import re
import uuid
from pathlib import Path

from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import CommandStart
from aiogram.types import FSInputFile, InlineKeyboardButton, InlineKeyboardMarkup
from aiogram.utils.keyboard import InlineKeyboardBuilder
import yt_dlp

# Вставь свой токен от @BotFather
BOT_TOKEN = os.getenv("BOT_TOKEN", "ТВОЙ_ТОКЕН_ЗДЕСЬ")

DOWNLOAD_DIR = Path("downloads")
DOWNLOAD_DIR.mkdir(exist_ok=True)

# Регулярное выражение для проверки ссылок TikTok и Instagram
URL_PATTERN = re.compile(
    r"https?://(?:www\.|vm\.|vt\.|m\.)?(?:tiktok\.com|instagram\.com)/\S+",
    re.IGNORECASE,
)

# Временное хранилище ссылок (callback_id -> url)
# В Telegram callback_data ограничена 64 байтами, поэтому саму ссылку туда не кладем
url_cache: dict[str, str] = {}

logging.basicConfig(level=logging.INFO)
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


def build_choice_keyboard(req_id: str) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.row(
        InlineKeyboardButton(text="🎬 1080p (MP4)", callback_data=f"dl:{req_id}:1080"),
        InlineKeyboardButton(text="🎬 720p (MP4)", callback_data=f"dl:{req_id}:720"),
    )
    builder.row(
        InlineKeyboardButton(text="🎵 Только аудио (MP3)", callback_data=f"dl:{req_id}:audio"),
    )
    return builder.as_markup()


def download_media(url: str, mode: str, file_prefix: Path) -> Path:
    """Скачивает видео или аудио через yt-dlp и возвращает путь к готовому файлу."""
    output_template = str(file_prefix) + ".%(ext)s"

    if mode == "audio":
        ydl_opts = {
            "format": "bestaudio/best",
            "outtmpl": output_template,
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
            "postprocessors": [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }
            ],
        }
    else:
        height = int(mode)  # 720 или 1080
        # Берем лучшее видео не выше заданной высоты + лучшее аудио и мерджим в mp4
        ydl_opts = {
            "format": f"bestvideo[height<={height}][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<={height}]+bestaudio/best[height<={height}]/best",
            "merge_output_format": "mp4",
            "outtmpl": output_template,
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
        }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        ydl.download([url])

    # Ищем созданный файл по префиксу
    files = list(file_prefix.parent.glob(f"{file_prefix.name}.*"))
    if not files:
        raise FileNotFoundError("Файл не найден после загрузки.")
    return files[0]


@dp.message(CommandStart())
async def cmd_start(message: types.Message):
    await message.answer(
        "Привет! Отправь мне ссылку на видео из **TikTok** или **Instagram**.\n"
        "Я предложу скачать его без водяного знака в **1080p / 720p** или извлечь **только аудио (MP3)**.",
        parse_mode="Markdown",
    )


@dp.message(F.text)
async def handle_link(message: types.Message):
    match = URL_PATTERN.search(message.text)
    if not match:
        await message.answer("Отправь корректную ссылку на TikTok или Instagram.")
        return

    url = match.group(0)
    req_id = uuid.uuid4().hex[:8]
    url_cache[req_id] = url

    await message.reply(
        "Выбери формат для скачивания:",
        reply_markup=build_choice_keyboard(req_id),
    )


@dp.callback_query(F.data.startswith("dl:"))
async def process_download(callback: types.CallbackQuery):
    _, req_id, mode = callback.data.split(":", 2)
    url = url_cache.get(req_id)

    if not url:
        await callback.answer("Ссылка устарела, отправь её ещё раз.", show_alert=True)
        return

    await callback.answer("Начинаю загрузку...")
    status_msg = await callback.message.edit_text("⏳ Скачиваю и обрабатываю, подожди...")

    file_prefix = DOWNLOAD_DIR / uuid.uuid4().hex
    downloaded_file: Path | None = None

    try:
        # Запускаем блокирующий yt-dlp в отдельном потоке, чтобы бот не зависал
        downloaded_file = await asyncio.to_thread(download_media, url, mode, file_prefix)

        # Проверка лимита Telegram Bot API (50 МБ)
        file_size_mb = downloaded_file.stat().st_size / (1024 * 1024)
        if file_size_mb > 49.5:
            await status_msg.edit_text(
                f"❌ Файл слишком большой ({file_size_mb:.1f} МБ). "
                "Telegram ограничивает отправку через бота до 50 МБ. Попробуй 720p или аудио."
            )
            return

        input_file = FSInputFile(downloaded_file)
        if mode == "audio":
            await callback.message.answer_audio(input_file)
        else:
            await callback.message.answer_video(input_file, supports_streaming=True)

        await status_msg.delete()

    except Exception as e:
        logging.exception("Ошибка при загрузке")
        await status_msg.edit_text(f"❌ Не удалось скачать файл.\nОшибка: `{e}`", parse_mode="Markdown")

    finally:
        # Удаляем временный файл с диска
        if downloaded_file and downloaded_file.exists():
            downloaded_file.unlink(missing_ok=True)
        for leftover in DOWNLOAD_DIR.glob(f"{file_prefix.name}.*"):
            leftover.unlink(missing_ok=True)


async def main():
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
