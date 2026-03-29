# -*- coding: utf-8 -*-
import asyncio
import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Tuple

import aiohttp
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

import config
from utils import ensure_dir, atomic_write_json

logger = logging.getLogger(__name__)

def _cg_out_path() -> Path:
    return Path(config.OUTPUT_DIR) / config.COINGECKO_DIR / config.COINGECKO_INDEX_FILENAME

@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(config.COINGECKO_RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=0.8, min=1.0, max=10.0),
    reraise=True,
)
async def _fetch_coingecko_list(session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
    """
    Тянем единый индекс монет CoinGecko:
      GET /coins/list?include_platform=true
    Возвращаем список объектов { id, symbol, name, platforms }.
    """
    timeout = aiohttp.ClientTimeout(total=config.COINGECKO_TIMEOUT_SEC)
    url = config.COINGECKO_LIST_URL
    headers = {
        "User-Agent": config.COINGECKO_UA
    }
    logger.info("[CG] GET %s ...", url)
    async with session.get(url, headers=headers, timeout=timeout) as resp:
        if resp.status >= 400:
            text = await resp.text()
            raise RuntimeError(f"CoinGecko HTTP {resp.status}: {text[:200]}")
        data = await resp.json(content_type=None)
        if not isinstance(data, list):
            raise ValueError("CoinGecko unexpected payload (not a list)")
        logger.info("[CG] получено записей: %d", len(data))
        return data

async def collect_coingecko_index() -> str:
    """
    Скачивает полный список монет CoinGecko и сохраняет в:
      output/coingecko/coins_index.json
    Возвращает путь к файлу.
    """
    out_dir = Path(config.OUTPUT_DIR) / config.COINGECKO_DIR
    ensure_dir(str(out_dir))

    async with aiohttp.ClientSession() as session:
        data = await _fetch_coingecko_list(session)

    out_path = _cg_out_path()
    atomic_write_json(str(out_path), data)
    logger.info("[CG] записано: %s", out_path)
    return str(out_path)
