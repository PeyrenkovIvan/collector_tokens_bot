# -*- coding: utf-8 -*-
import asyncio
import logging
from pathlib import Path

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, FSInputFile

import config
from utils import setup_logging
from collector import run_collect_and_write
from cg_collector import collect_coingecko_index

logger = logging.getLogger(__name__)

# ---- Клавиатура ----
def main_keyboard() -> ReplyKeyboardMarkup:
    kb = ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="Sparse все токены (биржи)")],
            [KeyboardButton(text="Sparse CoinGecko")],
            [KeyboardButton(text="Отправить общий JSON")],
            [KeyboardButton(text="Отправить JSON по биржам")],
            [KeyboardButton(text="Отправить CoinGecko JSON")],
        ],
        resize_keyboard=True,
        is_persistent=True,
    )
    return kb

# ---- Хэндлеры ----
async def cmd_start(message: Message):
    await message.answer(
        "Привет! Я умею:\n"
        "• Собирать все спот-пары с 12 бирж\n"
        "• Скачивать полный список монет с CoinGecko\n"
        "• Присылать общий JSON и отдельные JSON по биржам\n\n"
        "Выбирай команду ниже.",
        reply_markup=main_keyboard(),
    )

async def cmd_sparse_exchanges(message: Message):
    await message.answer("Запускаю сбор с 12 бирж... Это может занять немного времени.")
    try:
        all_path, _ = await run_collect_and_write()
    except Exception as e:
        logger.exception("Ошибка сбора бирж")
        await message.answer(f"Упс. Ошибка: {e}")
        return

    await message.answer("Готово! Отправляю общий файл.")
    try:
        doc = FSInputFile(all_path)
        await message.answer_document(document=doc, caption="tokens_all.json")
    except Exception as e:
        logger.exception("Не удалось отправить файл tokens_all.json")
        await message.answer(f"Не удалось приложить файл: {e}")

async def cmd_sparse_coingecko(message: Message):
    await message.answer("Запускаю скачивание списка монет CoinGecko…")
    try:
        path = await collect_coingecko_index()
    except Exception as e:
        logger.exception("Ошибка CoinGecko")
        await message.answer(f"CoinGecko не отвечает: {e}")
        return

    await message.answer("Готово! Отправляю CoinGecko JSON.")
    try:
        doc = FSInputFile(path)
        await message.answer_document(document=doc, caption="coins_index.json")
    except Exception as e:
        logger.exception("Не удалось отправить coins_index.json")
        await message.answer(f"Не удалось приложить файл: {e}")

async def cmd_send_all(message: Message):
    path = Path(config.OUTPUT_DIR) / config.TOKENS_ALL_FILENAME
    if not path.exists():
        await message.answer("Файл tokens_all.json ещё не создан. Сначала нажми «Sparse все токены (биржи)».")
        return
    try:
        await message.answer_document(FSInputFile(str(path)), caption="tokens_all.json")
    except Exception as e:
        logger.exception("Не удалось отправить tokens_all.json")
        await message.answer(f"Не удалось приложить файл: {e}")

async def cmd_send_by_exchange(message: Message):
    dir_path = Path(config.OUTPUT_DIR) / config.BY_EXCHANGE_DIRNAME
    if not dir_path.exists():
        await message.answer("Папка с файлами по биржам отсутствует. Сначала нажми «Sparse все токены (биржи)».")
        return

    files = sorted(list(dir_path.glob("*.json")))
    if not files:
        await message.answer("Нет файлов по биржам. Сначала нажми «Sparse все токены (биржи)».")
        return

    await message.answer(f"Отправляю {len(files)} файлов по биржам (по одному сообщению)...")
    # Отправляем последовательно, чтобы не спамить слишком быстро
    for i, f in enumerate(files, 1):
        try:
            await message.answer_document(FSInputFile(str(f)), caption=f.name)
        except Exception as e:
            logger.exception("Не удалось отправить %s", f)
            await message.answer(f"Не удалось приложить {f.name}: {e}")
        await asyncio.sleep(0.4)  # щадим лимиты Telegram

async def cmd_send_cg(message: Message):
    path = Path(config.OUTPUT_DIR) / config.COINGECKO_DIR / config.COINGECKO_INDEX_FILENAME
    if not path.exists():
        await message.answer("Файл CoinGecko ещё не создан. Нажми «Sparse CoinGecko».")
        return
    try:
        await message.answer_document(FSInputFile(str(path)), caption="coins_index.json")
    except Exception as e:
        logger.exception("Не удалось отправить coins_index.json")
        await message.answer(f"Не удалось приложить файл: {e}")

# ---- Роутинг ----
def create_dispatcher() -> Dispatcher:
    dp = Dispatcher()
    dp.message.register(cmd_start, CommandStart())

    # команды
    dp.message.register(cmd_sparse_exchanges, Command("sparse"))
    dp.message.register(cmd_sparse_coingecko, Command("cg"))
    dp.message.register(cmd_send_all, Command("send_all"))
    dp.message.register(cmd_send_by_exchange, Command("send_by_exchange"))
    dp.message.register(cmd_send_cg, Command("send_cg"))

    # кнопки
    dp.message.register(cmd_sparse_exchanges, F.text.lower() == "sparse все токены (биржи)")
    dp.message.register(cmd_sparse_coingecko, F.text.lower() == "sparse coingecko")
    dp.message.register(cmd_send_all, F.text.lower() == "отправить общий json")
    dp.message.register(cmd_send_by_exchange, F.text.lower() == "отправить json по биржам")
    dp.message.register(cmd_send_cg, F.text.lower() == "отправить coingecko json")
    return dp

async def run_bot():
    setup_logging(config.LOGS_DIR, config.LOG_FILE, config.LOG_LEVEL)
    logger.info("Старт бота...")

    bot = Bot(token=config.BOT_TOKEN, parse_mode=None)
    dp = create_dispatcher()

    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(run_bot())
