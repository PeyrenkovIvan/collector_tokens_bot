"""
Запуск - python3 collect_tokens_plain.py
Опции --no-enrich   # не подмешивать контракты из CoinGecko в tokens_all.json

pip:
  ccxt==4.* (async_support)
  aiohttp
  tenacity
"""

import asyncio
import json
import logging
import os
import random
import sys
from argparse import ArgumentParser
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# ====== НАСТРОЙКИ ======
EXCHANGES = [
    "binance", "okx", "bitget", "kraken", "bybit",
    "gate", "mexc", "kucoin", "htx", "bingx", "lbank", "xt",
]

OUTPUT_DIR = "output"
BY_EXCHANGE_DIRNAME = "by_exchange"
TOKENS_ALL_FILENAME = "tokens_all.json"

LOGS_DIR = "logs"
LOG_FILE = "collector.log"
LOG_LEVEL = "INFO"

# Сбор рынков
SPOT_ONLY = True
INCLUDE_INACTIVE = True
PER_HOST_RPS = 0.8
JITTER_SEC = 0.2
TIMEOUT_SEC = 12
RETRY_ATTEMPTS = 3

# CoinGecko
ENRICH_WITH_COINGECKO = True
COINGECKO_DIR = "coingecko"
COINGECKO_INDEX_FILENAME = "coins_index.json"
COINGECKO_LIST_URL = "https://api.coingecko.com/api/v3/coins/list?include_platform=true"
COINGECKO_UA = "collector_tokens_plain/1.0"
COINGECKO_TIMEOUT_SEC = 25
COINGECKO_RETRY_ATTEMPTS = 3

# ====== ИМПОРТЫ БИБЛИОТЕК ======
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
import aiohttp
import ccxt.async_support as ccxt

# ====== УТИЛИТЫ ======
def ensure_dir(path: str):
    Path(path).mkdir(parents=True, exist_ok=True)

def atomic_write_json(path: str, data: Any):
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)

def setup_logging():
    level = getattr(logging, LOG_LEVEL.upper(), logging.INFO)
    ensure_dir(LOGS_DIR)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(Path(LOGS_DIR) / LOG_FILE, encoding="utf-8")
        ],
    )

def normalize_record(exchange_id: str, m: Dict[str, Any]) -> Dict[str, Any]:
    symbol = (m.get("symbol") or "").strip()
    base = (m.get("base") or "").strip()
    quote = (m.get("quote") or "").strip()
    active = bool(m.get("active", True))
    status = "trading" if active else "inactive"

    rec = {
        "exchange": exchange_id,
        "symbol": symbol,
        "base": base,
        "quote": quote,
        "status": status,
    }
    return rec

def split_by_exchange(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    out: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        ex = r.get("exchange", "unknown")
        out.setdefault(ex, []).append(r)
    return out

# ====== КОЛЛЕКТОР БИРЖ ======
async def _throttle_sleep():
    base = 1.0 / max(PER_HOST_RPS, 0.1)
    jitter = random.uniform(0, JITTER_SEC)
    await asyncio.sleep(base + jitter)

def _ccxt_exchange_class(exchange_id: str):
    if not hasattr(ccxt, exchange_id):
        raise ValueError(f"CCXT: exchange '{exchange_id}' не найден")
    return getattr(ccxt, exchange_id)

@dataclass
class FetchStats:
    raw_markets: int = 0
    considered: int = 0
    collected: int = 0
    skipped_missing_base_quote: int = 0
    skipped_no_symbol: int = 0
    skipped_non_spot: int = 0

class Collector:
    def __init__(self, exchanges: List[str]):
        self.exchanges = exchanges
        self.stats: Dict[str, Dict[str, int]] = {}

    @retry(
        retry=retry_if_exception_type(Exception),
        stop=stop_after_attempt(RETRY_ATTEMPTS),
        wait=wait_exponential(multiplier=0.8, min=0.8, max=8.0),
        reraise=True,
    )
    async def _fetch_one(self, exchange_id: str) -> Tuple[str, List[Dict[str, Any]], Dict[str, int]]:
        cls = _ccxt_exchange_class(exchange_id)
        ex = cls({"enableRateLimit": True, "timeout": int(TIMEOUT_SEC * 1000)})
        s = FetchStats()

        try:
            await _throttle_sleep()
            if exchange_id == "okx":
                rows: List[Dict[str, Any]] = []

                async def okx_try_public_public():
                    logging.info("[okx] publicGetPublicInstruments(instType=SPOT) ...")
                    resp = await ex.publicGetPublicInstruments({'instType': 'SPOT'})
                    return (resp or {}).get('data') or []

                async def okx_try_public_instruments():
                    logging.info("[okx] publicGetInstruments(instType=SPOT) ...")
                    resp = await ex.publicGetInstruments({'instType': 'SPOT'})
                    return (resp or {}).get('data') or []

                async def okx_try_fetch_markets():
                    logging.info("[okx] fetch_markets({'type':'spot'}) ...")
                    mkts = await ex.fetch_markets({'type': 'spot'})
                    ex.set_markets(mkts)
                    return [{
                        'instId': m.get('id') or m.get('symbol'),
                        'baseCcy': m.get('base'),
                        'quoteCcy': m.get('quote'),
                        'state': 'live' if (m.get('active') or m.get('spot') is True) else 'suspend'
                    } for m in mkts]

                data = []
                for idx, attempt in enumerate((okx_try_public_public, okx_try_public_instruments, okx_try_fetch_markets), start=1):
                    try:
                        await _throttle_sleep()
                        data = await attempt()
                        if data:
                            logging.info(f"[okx] способ #{idx} вернул {len(data)} инструментов")
                            break
                    except Exception as e:
                        logging.warning(f"[okx] способ #{idx} упал: {type(e).__name__}: {e}")
                        await asyncio.sleep(0.8)

                if not data:
                    raise RuntimeError("OKX: не удалось получить список SPOT-инструментов ни одним способом.")

                s.raw_markets = len(data)
                for it in data:
                    s.considered += 1
                    inst_id = (it.get("instId") or "").strip()
                    base = (it.get("baseCcy") or "").strip()
                    quote = (it.get("quoteCcy") or "").strip()
                    state = (it.get("state") or "").lower().strip()
                    symbol = f"{base}/{quote}" if base and quote else ""
                    if (not base or not quote) and inst_id and "-" in inst_id:
                        a, b = inst_id.split("-", 1)
                        base = base or a.strip()
                        quote = quote or b.strip()
                        symbol = f"{base}/{quote}" if base and quote else ""
                    if not base or not quote:
                        s.skipped_missing_base_quote += 1
                        continue
                    if not symbol:
                        s.skipped_no_symbol += 1
                        continue
                    active = (state == "live")
                    m_local = {"symbol": symbol, "base": base, "quote": quote, "active": active, "info": {"state": state}}
                    rows.append(normalize_record(exchange_id, m_local))
                    s.collected += 1

                self.stats[exchange_id] = s.__dict__
                logging.info(
                    f"[{exchange_id}] raw={s.raw_markets}, considered={s.considered}, collected={s.collected}, "
                    f"skipped(non_spot={s.skipped_non_spot}, missing_bq={s.skipped_missing_base_quote}, no_symbol={s.skipped_no_symbol})"
                )
                return exchange_id, rows, self.stats[exchange_id]

            # ---- Остальные биржи (через load_markets) ----
            logging.info(f"[{exchange_id}] load_markets() ...")
            markets = await ex.load_markets()
            s.raw_markets = len(markets or {})
            rows: List[Dict[str, Any]] = []
            for m in markets.values():
                s.considered += 1
                if SPOT_ONLY:
                    is_spot = (m.get("spot") is True) or (m.get("type") == "spot")
                    if not is_spot:
                        s.skipped_non_spot += 1
                        continue
                base = (m.get("base") or "").strip()
                quote = (m.get("quote") or "").strip()
                symbol = (m.get("symbol") or "").strip()
                if (not base or not quote) and symbol and "/" in symbol:
                    a, b = symbol.split("/", 1)
                    base = base or a.strip()
                    quote = quote or b.strip()
                if not base or not quote:
                    s.skipped_missing_base_quote += 1
                    continue
                if not symbol:
                    symbol = f"{base}/{quote}"
                m_local = dict(m)
                m_local["base"] = base
                m_local["quote"] = quote
                m_local["symbol"] = symbol
                # 'active' может отсутствовать; считаем активным, если не указано обратное
                m_local["active"] = bool(m.get("active", True))
                rows.append(normalize_record(exchange_id, m_local))
                s.collected += 1

            self.stats[exchange_id] = s.__dict__
            logging.info(
                f"[{exchange_id}] raw={s.raw_markets}, considered={s.considered}, collected={s.collected}, "
                f"skipped(non_spot={s.skipped_non_spot}, missing_bq={s.skipped_missing_base_quote}, no_symbol={s.skipped_no_symbol})"
            )
            return exchange_id, rows, self.stats[exchange_id]

        finally:
            try:
                await ex.close()
            except Exception:
                pass

    async def collect(self) -> List[Dict[str, Any]]:
        tasks = [asyncio.create_task(self._fetch_one(ex)) for ex in self.exchanges]
        results: List[Dict[str, Any]] = []
        errors: List[str] = []
        for task in asyncio.as_completed(tasks):
            try:
                _, rows, _ = await task
                results.extend(rows)
            except Exception as e:
                logging.exception(f"Ошибка при сборе: {e}")
                errors.append(str(e))
        if errors:
            logging.warning(f"Были ошибки у {len(errors)} бирж (см. лог).")

        logging.info("===== СВОДКА ПО БИРЖАМ =====")
        total_collected = 0
        total_skipped = 0
        for ex_id in sorted(self.stats.keys()):
            s = self.stats[ex_id]
            logging.info(
                f"{ex_id}: collected={s['collected']}, skipped(non_spot={s['skipped_non_spot']}, "
                f"missing_bq={s['skipped_missing_base_quote']}, no_symbol={s['skipped_no_symbol']})"
            )
            total_collected += s['collected']
            total_skipped += s['skipped_non_spot'] + s['skipped_missing_base_quote'] + s['skipped_no_symbol']
        logging.info(f"ИТОГО: collected={total_collected}, skipped={total_skipped}")
        return results

# ====== CoinGecko: загрузка индекса и обогащение ======
def _norm_sym(s: str) -> str:
    return (s or "").strip().lower()

def _norm_name(s: str) -> str:
    s = (s or "").strip().lower()
    for junk in (" (wormhole)", "(wormhole)", " wormhole", "(bridge)"):
        s = s.replace(junk, "")
    return s

def _build_symbol_index(coins: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    idx: Dict[str, List[Dict[str, Any]]] = {}
    for c in coins:
        sym = _norm_sym(c.get("symbol"))
        if sym:
            idx.setdefault(sym, []).append(c)
    return idx

def _best_match_by_symbol_and_name(base_symbol: str, candidates: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], float]:
    if not candidates:
        return None, 0.0
    if len(candidates) == 1:
        return candidates[0], 1.0
    best, best_score = None, 0.0
    base_name_norm = _norm_name(base_symbol)
    for c in candidates:
        name = _norm_name(c.get("name") or "")
        score = SequenceMatcher(None, base_name_norm, name).ratio()
        if score > best_score:
            best, best_score = c, score
    conf = 0.9 if best_score >= 0.9 else (0.7 if best_score >= 0.7 else 0.6)
    return best, conf

def _attach_cg(record: Dict[str, Any], cg_entry: Optional[Dict[str, Any]], conf: float) -> Dict[str, Any]:
    if not cg_entry:
        record["coingecko"] = None
        return record
    record["coingecko"] = {
        "id": cg_entry.get("id"),
        "name": cg_entry.get("name"),
        "confidence": round(float(conf), 2),
        "platforms": cg_entry.get("platforms") or {},
    }
    return record

@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(COINGECKO_RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=0.8, min=1.0, max=10.0),
    reraise=True,
)
async def _fetch_coingecko_list(session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
    headers = {"User-Agent": COINGECKO_UA}
    timeout = aiohttp.ClientTimeout(total=COINGECKO_TIMEOUT_SEC)
    logging.info("[CG] GET %s ...", COINGECKO_LIST_URL)
    async with session.get(COINGECKO_LIST_URL, headers=headers, timeout=timeout) as resp:
        if resp.status >= 400:
            text = await resp.text()
            raise RuntimeError(f"CoinGecko HTTP {resp.status}: {text[:200]}")
        data = await resp.json(content_type=None)
        if not isinstance(data, list):
            raise ValueError("CoinGecko unexpected payload (not a list)")
        logging.info("[CG] получено записей: %d", len(data))
        return data

async def ensure_coingecko_index() -> List[Dict[str, Any]]:
    cg_dir = Path(OUTPUT_DIR) / COINGECKO_DIR
    ensure_dir(str(cg_dir))
    cg_path = cg_dir / COINGECKO_INDEX_FILENAME
    if cg_path.exists():
        with cg_path.open("r", encoding="utf-8") as f:
            return json.load(f)
    async with aiohttp.ClientSession() as session:
        data = await _fetch_coingecko_list(session)
    atomic_write_json(str(cg_path), data)
    logging.info("[CG] записано: %s", cg_path)
    return data

async def enrich_rows_with_cg(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    coins_index = await ensure_coingecko_index()
    sym_index = _build_symbol_index(coins_index)
    cache: Dict[str, Tuple[Optional[Dict[str, Any]], float]] = {}
    enriched: List[Dict[str, Any]] = []
    for r in rows:
        base = r.get("base") or ""
        base_sym = _norm_sym(base)
        if not base_sym:
            enriched.append(_attach_cg(dict(r), None, 0.0))
            continue
        if base_sym in cache:
            best, conf = cache[base_sym]
        else:
            cands = sym_index.get(base_sym, [])
            best, conf = _best_match_by_symbol_and_name(base, cands)
            cache[base_sym] = (best, conf)
        enriched.append(_attach_cg(dict(r), best, conf))
    return enriched

# ====== MAIN ======
async def main(no_enrich: bool = False):
    setup_logging()
    logging.info("Старт plain-коллектора")

    # 1) Сбор по биржам
    collector = Collector(EXCHANGES)
    rows = await collector.collect()

    # 2 обогащаем контрактами CG
    if ENRICH_WITH_COINGECKO and not no_enrich:
        logging.info("[CG] Обогащаю биржевые токены контрактами из CoinGecko...")
        rows = await enrich_rows_with_cg(rows)
    else:
        await ensure_coingecko_index()

    # 3 Запись файлов
    ensure_dir(OUTPUT_DIR)
    all_path = Path(OUTPUT_DIR) / TOKENS_ALL_FILENAME
    atomic_write_json(str(all_path), rows)
    logging.info("Записано: %s", all_path)

    # удобный разрез по биржам
    by_ex_dir = Path(OUTPUT_DIR) / BY_EXCHANGE_DIRNAME
    ensure_dir(str(by_ex_dir))
    per_ex = split_by_exchange(rows)
    for ex, ex_rows in per_ex.items():
        p = by_ex_dir / f"{ex}.json"
        atomic_write_json(str(p), ex_rows)

    logging.info("Готово.")

if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("--no-enrich", action="store_true", help="не добавлять блок 'coingecko' в tokens_all.json")
    args = parser.parse_args()
    try:
        asyncio.run(main(no_enrich=args.no_enrich))
    except KeyboardInterrupt:
        print("\nInterrupted.")
