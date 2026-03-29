# -*- coding: utf-8 -*-
import json
import logging
import os
import shutil
import sys
import time
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, Iterable


# --------- ЛОГИ ---------

def setup_logging(log_dir: str, log_filename: str, level: str = "INFO") -> None:
    Path(log_dir).mkdir(parents=True, exist_ok=True)
    log_path = os.path.join(log_dir, log_filename)

    logger = logging.getLogger()
    logger.handlers.clear()

    log_level = getattr(logging, level.upper(), logging.INFO)
    logger.setLevel(log_level)

    # Консоль
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(log_level)
    console.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s: %(message)s"))
    logger.addHandler(console)

    # Файл (ротация)
    file_handler = RotatingFileHandler(log_path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
    file_handler.setLevel(log_level)
    file_handler.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    ))
    logger.addHandler(file_handler)


# --------- IO: атомарная запись JSON ---------

def ensure_dir(path: str) -> None:
    Path(path).mkdir(parents=True, exist_ok=True)

def atomic_write_json(path: str, data: Any) -> None:
    ensure_dir(str(Path(path).parent))
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    shutil.move(tmp_path, path)


# --------- ПРОЧЕЕ ---------

def now_ts_ms() -> int:
    return int(time.time() * 1000)

def sanitize_symbol(symbol: str) -> str:
    # Ничего хитрого: оставляем как есть (CCXT уже норм)
    return symbol.strip()

def normalize_record(exchange: str, market: Dict[str, Any]) -> Dict[str, Any]:
    """
    Приводим запись рынка к минимальной схеме:
    {
      "exchange": str,
      "symbol": "BASE/QUOTE",
      "base": str,
      "quote": str,
      "status": "trading" | "inactive" | "halted" | "delisted"
    }
    """
    symbol = sanitize_symbol(market.get("symbol") or "")
    base = (market.get("base") or "").strip()
    quote = (market.get("quote") or "").strip()

    # active → status
    status = "trading"
    active = market.get("active")
    if active is False:
        status = "inactive"

    # иногда встречаются явные статусы в info
    info = market.get("info") or {}
    for k in ("state", "status"):
        v = (info.get(k) or "").lower()
        if v in ("offline", "suspend", "suspended", "halted", "pause", "paused"):
            status = "halted"
        if v in ("delist", "delisted"):
            status = "delisted"

    return {
        "exchange": exchange,
        "symbol": symbol,
        "base": base,
        "quote": quote,
        "status": status,
    }

def split_by_exchange(rows: Iterable[Dict[str, Any]]) -> Dict[str, list]:
    per_ex: Dict[str, list] = {}
    for r in rows:
        ex = r.get("exchange", "unknown")
        per_ex.setdefault(ex, []).append(r)
    return per_ex
