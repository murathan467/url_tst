# -*- coding: utf-8 -*-
"""
Cloud Task Sync Worker — Konfigürasyon
Tüm sabit değerler ve ayarlar burada tanımlanır.
"""

import hashlib
import os

def _load_env_file():
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if os.path.exists(env_path):
        try:
            with open(env_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    key, val = line.split("=", 1)
                    key = key.strip()
                    val = val.strip().strip('"').strip("'")
                    if key and key not in os.environ:
                        os.environ[key] = val
        except Exception:
            pass

_load_env_file()

# ========================
# Bildirim Ayarları
# ========================
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
TELEGRAM_API_URL = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"

# ========================
# Veritabanı Ayarları
# ========================
SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "")
SUPABASE_ACCESS_TOKEN = os.getenv("SUPABASE_ACCESS_TOKEN", "")
SUPABASE_PROJECT_REF = os.getenv("SUPABASE_PROJECT_REF", "vlwvpcirdopiohpuyhso")

# ========================
# Kimlik Doğrulama Ayarları
# ========================
FB_EMAIL = os.getenv("FB_EMAIL", "")
FB_PASSWORD = os.getenv("FB_PASSWORD", "")

# ========================
# Hedef Servis URL'leri (Secret / Env üzerinden çekilir)
# ========================
TARGET_BASE_URL = os.getenv("TARGET_BASE_URL", "").rstrip("/")
MIN_PRICE_FILTER = 15
MAX_PRICE_FILTER = 1400
TARGET_LIST_URL = os.getenv(
    "TARGET_LIST_URL",
    f"{TARGET_BASE_URL}/market/all?min_price={MIN_PRICE_FILTER}&max_price={MAX_PRICE_FILTER}" if TARGET_BASE_URL else ""
)

# ========================
# İşleme Ayarları
# ========================
MAX_BARGAIN_PRICE_DIFFERENCE_PERCENT = 12.5

# Global kritik işlemler arası beklenecek rastgele sürenin sınırları (saniye)
GLOBAL_RATE_LIMIT_MIN = 3.8  # Eskisi: 3
GLOBAL_RATE_LIMIT_MAX = 5.8  # Eskisi: 5

# Detay sayfasında incelenecek maksimum kayıt sayısı
MAX_LISTINGS_TO_CHECK = 5

# Ana döngü arasındaki bekleme süresi (saniye)
CYCLE_SLEEP_MIN = 3
CYCLE_SLEEP_MAX = 6

# Sayfa yükleme bekleme süresi (saniye)
PAGE_LOAD_TIMEOUT = 20

# ========================
# Performans ve Optimizasyon
# ========================
BLOCK_MEDIA = True
BLOCK_CSS = False

# ========================
# Multi-Worker Ayarları
# ========================
MAX_WORKERS = 5 
BATCH_SIZE = 1 
SCAN_INTERVAL_MIN = 4.5      # Eskisi: 3.5 (Monitor'ün ana sayfayı tarama sıklığı)
SCAN_INTERVAL_MAX = 6.5      # Eskisi: 5

# ========================
# WebSocket Tünel & Hibrit Fallback Ayarları
# ========================
WS_ENABLED = os.getenv("WS_ENABLED", "true").strip().lower() not in ("0", "false", "no")
WS_HOST = os.getenv("WS_HOST", "127.0.0.1")
WS_PORT = int(os.getenv("WS_PORT", "8765"))
WS_AUTH_TOKEN = os.getenv("WS_AUTH_TOKEN", "").strip() or (
    hashlib.sha256(f"{SUPABASE_KEY}:ws_tunnel_auth".encode("utf-8")).hexdigest()[:32]
    if SUPABASE_KEY else ""
)
WS_MAX_RETRIES = 4
WS_RETRY_DELAYS = (6.0, 10.0, 14.0, 15.0)
WS_STARTUP_EMPTY_WAIT = 45.0  # İlk açılışta Master tüneli yayınlayana kadar boş ws_url için bekleme sınırı
WS_RECONNECT_PROBE_INTERVAL = 600.0  # Fallback modunda 10 dakikada bir tüneli yokla
DISPATCHER_BACKOFF_STEPS = (2.5, 4.0, 6.0, 9.0)
KNOWN_SKIN_CACHE_MAX = 3000
NOTIFIED_CACHE_MAX = 3000

# ========================
# Tarayıcı Ayarları
# ========================
HEADLESS = True

# ========================
# Filtrelenen Anahtar Kelimeler
# ========================
BLOCKED_ITEM_KEYWORDS = ["sticker", "patch", "pin", "graffiti", "key", "pass", "music kit", "charm"]

# ========================
# Satıcı Filtreleme & Realtime Senkronizasyon Ayarları
# ========================
SELLER_DELTA_SYNC_INTERVAL = int(os.getenv("SELLER_DELTA_SYNC_INTERVAL", "600"))
