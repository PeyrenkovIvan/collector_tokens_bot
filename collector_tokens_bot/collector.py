# -*- coding: utf-8 -*-
import asyncio
import logging
import random
from pathlib import Path
from typing import Any, Dict, List, Tuple, Optional
from difflib import SequenceMatcher

from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

import config
from utils import atomic_write_json, ensure_dir, normalize_record, split_by_exchange

# CCXT async
import ccxt.async_support as ccxt

# если есть модуль загрузки CG-индекса – используем
try:
    from cg_collector import collect_coingecko_index
except Exception:
    collect_coingecko_index = None

logger = logging.getLogger(__name__)


def _ccxt_exchange_class(exchange_id: str):
    if not hasattr(ccxt, exchange_id):
        raise ValueError(f"CCXT: exchange '{exchange_id}' не найден")
    return getattr(ccxt, exchange_id)


async def _throttle_sleep():
    base = 1.0 / max(config.PER_HOST_RPS, 0.1)
    jitter = random.uniform(0, config.JITTER_SEC)
    await asyncio.sleep(base + jitter)


class Collector:
    def __init__(self, exchanges: List[str]):
        self.exchanges = exchanges
        self.stats: Dict[str, Dict[str, int]] = {}

    @retry(
        retry=retry_if_exception_type(Exception),
        stop=stop_after_attempt(config.RETRY_ATTEMPTS),
        wait=wait_exponential(multiplier=0.8, min=0.8, max=8.0),
        reraise=True,
    )
    async def _fetch_one(self, exchange_id: str) -> Tuple[str, List[Dict[str, Any]], Dict[str, int]]:
        cls = _ccxt_exchange_class(exchange_id)
        ex = cls({
            "enableRateLimit": True,
            "timeout": int(config.TIMEOUT_SEC * 1000),
        })
        stats = {
            "raw_markets": 0,
            "considered": 0,
            "collected": 0,
            "skipped_missing_base_quote": 0,
            "skipped_no_symbol": 0,
            "skipped_non_spot": 0,
        }

        try:
            await _throttle_sleep()

            # ===================== OKX (robust) =====================
            if exchange_id == "okx":
                rows: List[Dict[str, Any]] = []

                async def okx_try_public_public():
                    logger.info("[okx] publicGetPublicInstruments(instType=SPOT) ...")
                    resp = await ex.publicGetPublicInstruments({'instType': 'SPOT'})
                    data = (resp or {}).get('data') or []
                    return data

                async def okx_try_public_instruments():
                    logger.info("[okx] publicGetInstruments(instType=SPOT) ...")
                    # У некоторых сборок ccxt метод может называться без 'Public'
                    resp = await ex.publicGetInstruments({'instType': 'SPOT'})
                    data = (resp or {}).get('data') or []
                    return data

                async def okx_try_fetch_markets():
                    logger.info("[okx] fetch_markets({'type':'spot'}) + set_markets ...")
                    mkts = await ex.fetch_markets({'type': 'spot'})
                    ex.set_markets(mkts)
                    # приведём к единому виду со словарём markets
                    return [{'instId': m.get('id') or m.get('symbol'),
                             'baseCcy': m.get('base'),
                             'quoteCcy': m.get('quote'),
                             'state': 'live' if (m.get('active') or m.get('spot') is True) else 'suspend'}
                            for m in mkts]

                data = []
                # каскад из трёх способов с мягкими ретраями внутри
                for idx, attempt in enumerate((okx_try_public_public, okx_try_public_instruments, okx_try_fetch_markets), start=1):
                    try:
                        await _throttle_sleep()
                        data = await attempt()
                        if data:
                            logger.info(f"[okx] способ #{idx} вернул {len(data)} инструментов")
                            break
                    except Exception as e:
                        logger.warning(f"[okx] способ #{idx} упал: {type(e).__name__}: {e}")
                        # маленькая пауза перед следующей стратегией
                        await asyncio.sleep(0.8)

                if not data:
                    raise RuntimeError("OKX: не удалось получить список SPOT-инструментов ни одним способом.")

                stats["raw_markets"] = len(data)
                for it in data:
                    stats["considered"] += 1
                    inst_id = (it.get("instId") or "").strip()
                    base = (it.get("baseCcy") or "").strip()
                    quote = (it.get("quoteCcy") or "").strip()
                    # у fetch_markets фолбэка мы подставили 'state'
                    state = (it.get("state") or "").lower().strip()

                    symbol = f"{base}/{quote}" if base and quote else ""
                    if (not base or not quote) and inst_id and "-" in inst_id:
                        a, b = inst_id.split("-", 1)
                        base = base or a.strip()
                        quote = quote or b.strip()
                        symbol = f"{base}/{quote}" if base and quote else ""

                    if not base or not quote:
                        stats["skipped_missing_base_quote"] += 1
                        continue
                    if not symbol:
                        stats["skipped_no_symbol"] += 1
                        continue

                    active = (state == "live")
                    m_local = {"symbol": symbol, "base": base, "quote": quote, "active": active, "info": {"state": state}}
                    rows.append(normalize_record(exchange_id, m_local))
                    stats["collected"] += 1

                logger.info(
                    f"[{exchange_id}] raw={stats['raw_markets']}, considered={stats['considered']}, "
                    f"collected={stats['collected']}, skipped(non_spot={stats['skipped_non_spot']}, "
                    f"missing_bq={stats['skipped_missing_base_quote']}, no_symbol={stats['skipped_no_symbol']})"
                )
                return exchange_id, rows, stats
            # =================== /OKX (robust) =====================

            # ---- остальные биржи: как было ----
            logger.info(f"[{exchange_id}] load_markets() ...")
            markets = await ex.load_markets()

            stats["raw_markets"] = len(markets or {})
            rows: List[Dict[str, Any]] = []
            for m in markets.values():
                stats["considered"] += 1

                if config.SPOT_ONLY:
                    is_spot = (m.get("spot") is True) or (m.get("type") == "spot")
                    if not is_spot:
                        stats["skipped_non_spot"] += 1
                        continue

                base = (m.get("base") or "").strip()
                quote = (m.get("quote") or "").strip()
                symbol = (m.get("symbol") or "").strip()

                if (not base or not quote) and symbol and "/" in symbol:
                    a, b = symbol.split("/", 1)
                    base = base or a.strip()
                    quote = quote or b.strip()

                if not base or not quote:
                    stats["skipped_missing_base_quote"] += 1
                    continue

                if not symbol:
                    symbol = f"{base}/{quote}"

                m_local = dict(m)
                m_local["base"] = base
                m_local["quote"] = quote
                m_local["symbol"] = symbol
                rows.append(normalize_record(exchange_id, m_local))
                stats["collected"] += 1

            logger.info(
                f"[{exchange_id}] raw={stats['raw_markets']}, considered={stats['considered']}, "
                f"collected={stats['collected']}, skipped(non_spot={stats['skipped_non_spot']}, "
                f"missing_bq={stats['skipped_missing_base_quote']}, no_symbol={stats['skipped_no_symbol']})"
            )
            return exchange_id, rows, stats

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
                ex_id, rows, stats = await task
                self.stats[ex_id] = stats
                results.extend(rows)
            except Exception as e:
                logger.exception(f"Ошибка при сборе: {e}")
                errors.append(str(e))

        if errors:
            logger.warning(f"Были ошибки у {len(errors)} бирж (см. лог).")

        # Сводка
        total_collected = sum(s.get("collected", 0) for s in self.stats.values())
        total_skipped = sum(
            s.get("skipped_non_spot", 0)
            + s.get("skipped_missing_base_quote", 0)
            + s.get("skipped_no_symbol", 0)
            for s in self.stats.values()
        )
        logger.info("===== СВОДКА ПО БИРЖАМ =====")
        for ex_id in sorted(self.stats.keys()):
            s = self.stats[ex_id]
            logger.info(
                f"{ex_id}: collected={s['collected']}, skipped(non_spot={s['skipped_non_spot']}, "
                f"missing_bq={s['skipped_missing_base_quote']}, no_symbol={s['skipped_no_symbol']})"
            )
        logger.info(f"ИТОГО: collected={total_collected}, skipped={total_skipped}")
        return results


# --------- Авто-обогащение контрактами из CoinGecko (async) ---------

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

async def _ensure_coingecko_index() -> List[Dict[str, Any]]:
    import json
    cg_path = Path(config.OUTPUT_DIR) / config.COINGECKO_DIR / config.COINGECKO_INDEX_FILENAME
    if not cg_path.exists():
        if collect_coingecko_index is None:
            raise FileNotFoundError("Не найден индекс CoinGecko и нет функции скачивания (cg_collector.py).")
        logger.info("[CG] Индекса нет — скачиваю...")
        await collect_coingecko_index()
    with cg_path.open("r", encoding="utf-8") as f:
        return json.load(f)

async def _enrich_rows_with_cg(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    coins_index = await _ensure_coingecko_index()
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


async def run_collect_and_write():
    """
    Сбор со всех бирж; если ENRICH_WITH_COINGECKO=True —
    автоматически добавляем блок 'coingecko' с контрактами, и
    пишем те же файлы:
      - output/tokens_all.json
      - output/by_exchange/<ex>.json
    """
    collector = Collector(config.EXCHANGES)
    rows = await collector.collect()

    if config.ENRICH_WITH_COINGECKO:
        logger.info("[CG] Обогащаю биржевые токены контрактами из CoinGecko...")
        rows = await _enrich_rows_with_cg(rows)

    # Общий файл
    ensure_dir(config.OUTPUT_DIR)
    all_path = str(Path(config.OUTPUT_DIR) / config.TOKENS_ALL_FILENAME)
    atomic_write_json(all_path, rows)

    # Разрез по биржам
    written_paths: List[str] = []
    if config.WRITE_BY_EXCHANGE:
        per_ex = split_by_exchange(rows)
        by_ex_dir = str(Path(config.OUTPUT_DIR) / config.BY_EXCHANGE_DIRNAME)
        ensure_dir(by_ex_dir)
        for ex, ex_rows in per_ex.items():
            p = str(Path(by_ex_dir) / f"{ex}.json")
            atomic_write_json(p, ex_rows)
            written_paths.append(p)

    return all_path, written_paths
