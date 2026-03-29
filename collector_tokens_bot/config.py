# -*- coding: utf-8 -*-

# --- БАЗОВЫЕ НАСТРОЙКИ ---

# Впиши свой токен бота:
BOT_TOKEN = ""

# CCXT-идентификаторы 12 бирж (01.11.2025)
EXCHANGES = [
    "binance",
    "okx",
    "bitget",
    "kraken",
    "bybit",
    "gate",
    "mexc",
    "kucoin",
    "htx",
    "bingx",
    "lbank",
    "xt",
]

# Директории/файлы
OUTPUT_DIR = "output"
BY_EXCHANGE_DIRNAME = "by_exchange"
LOGS_DIR = "logs"
TOKENS_ALL_FILENAME = "tokens_all.json"

# Режимы сбора
WRITE_TOKENS_ALL = True
WRITE_BY_EXCHANGE = True
SPOT_ONLY = True
INCLUDE_INACTIVE = True

# Троттлинг/ретраи
PER_HOST_RPS = 0.8
JITTER_SEC = 0.2
TIMEOUT_SEC = 12
RETRY_ATTEMPTS = 3

# Логи
LOG_FILE = "collector.log"
LOG_LEVEL = "INFO"

# --- CoinGecko: авто-обогащение контрактами (встроено в collector) ---
ENRICH_WITH_COINGECKO = True
COINGECKO_DIR = "coingecko"
COINGECKO_INDEX_FILENAME = "coins_index.json"
COINGECKO_LIST_URL = "https://api.coingecko.com/api/v3/coins/list?include_platform=true"
COINGECKO_UA = "collector_tokens_bot/1.0"
COINGECKO_TIMEOUT_SEC = 25
COINGECKO_RETRY_ATTEMPTS = 3