# -*- coding: utf-8 -*-
"""
Cloud Task Sync — Bildirim Modülü
Telegram Bot API üzerinden mesaj gönderimi.
"""

import logging
from typing import Optional
import requests

from config import TELEGRAM_API_URL, TELEGRAM_CHAT_ID

logger = logging.getLogger(__name__)


def _build_seller_callback_data(
    action: str, seller: str, max_bytes: int = 64
) -> str:
    """Telegram 64-byte UTF-8 callback_data sınırına uygun güvenli veri üretir."""
    prefix = f"{action}:"
    prefix_bytes = prefix.encode("utf-8")
    budget = max(0, max_bytes - len(prefix_bytes))
    seller_norm = (seller or "").strip().lower()
    seller_bytes = seller_norm.encode("utf-8")
    if len(seller_bytes) <= budget:
        return f"{prefix}{seller_norm}"
    truncated = seller_bytes[:budget].decode("utf-8", errors="ignore")
    return f"{prefix}{truncated}"


def build_seller_inline_keyboard(seller: str) -> Optional[dict]:
    """Kayıtsız satıcı bildirimi için Onayla / Engelle inline klavyesi oluşturur."""
    seller_norm = (seller or "").strip().lower()
    if not seller_norm:
        return None
    return {
        "inline_keyboard": [
            [
                {
                    "text": "✅ Onayla",
                    "callback_data": _build_seller_callback_data(
                        "approve", seller_norm
                    ),
                },
                {
                    "text": "🚫 Engelle",
                    "callback_data": _build_seller_callback_data(
                        "block", seller_norm
                    ),
                },
            ]
        ]
    }


def send_notification(
    skin_name: str,
    seller: str,
    link: str,
    wear_value: str = "",
    is_stattrak: bool = False,
    show_seller_buttons: bool = False,
):
    """
    Bargain bulunan skin için Telegram mesajı gönderir.

    Args:
        skin_name: Skin'in adı
        seller: Satıcının adı/kullanıcı adı
        link: İlana giden direkt link
        wear_value: Aşınmışlık değeri (FT, MW, vb.)
        is_stattrak: StatTrak ürün mü?
        show_seller_buttons: True ise kayıtsız satıcı için Onayla / Engelle butonlarını ekler
    """
    wear_tag = ""
    float_str = ""
    if wear_value:
        try:
            f = float(wear_value)
            if f < 0.07:
                wear_tag = "FN"
            elif f < 0.15:
                wear_tag = "MW"
            elif f < 0.38:
                wear_tag = "FT"
            elif f < 0.45:
                wear_tag = "WW"
            else:
                wear_tag = "BS"
            float_str = f"📏 *Float:* {_escape_markdown(wear_value)}\n🏷️ *Aşınmışlık:* {wear_tag}\n"
        except ValueError:
            # Fallback for non-float string
            float_str = f"🏷️ *Değer:* {_escape_markdown(wear_value)}\n"

    stattrak_str = "⚡ *StatTrak™*\n" if is_stattrak else ""
    message = (
        f"🎯 *BARGAIN BULUNDU!*\n\n"
        f"{stattrak_str}"
        f"🔫 *Skin:* {_escape_markdown(skin_name)}\n"
        f"{float_str}"
        f"👤 *Satıcı:* {_escape_markdown(seller)}\n"
        f"🔗 [İlana Git]({link})"
    )

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
        "disable_web_page_preview": False
    }

    if show_seller_buttons:
        reply_markup = build_seller_inline_keyboard(seller)
        if reply_markup:
            payload["reply_markup"] = reply_markup

    try:
        response = requests.post(TELEGRAM_API_URL, json=payload, timeout=10)
        if response.status_code == 200:
            logger.info(f"Telegram bildirimi gönderildi: {skin_name}")
        else:
            logger.error(
                f"Telegram API hatası: {response.status_code} — {response.text}"
            )
    except requests.exceptions.Timeout:
        logger.error("Telegram mesajı gönderilirken zaman aşımı oluştu.")
    except requests.exceptions.ConnectionError:
        logger.error("Telegram'a bağlanılamadı. İnternet bağlantısını kontrol edin.")
    except Exception as e:
        logger.error(f"Telegram mesaj gönderim hatası: {e}")


def send_startup_message(title: str = "Cloud Sync Worker"):
    """Bot veya worker başlatıldığında bilgi mesajı gönderir."""
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": f"🤖 *{_escape_markdown(title)} başlatıldı!*\n\nİşlem döngüsü aktif...",
        "parse_mode": "Markdown"
    }
    try:
        response = requests.post(TELEGRAM_API_URL, json=payload, timeout=10)
        if response.status_code == 200:
            logger.info("Başlatma mesajı Telegram'a gönderildi.")
        else:
            logger.warning(f"Başlatma mesajı gönderilemedi: {response.status_code}")
    except Exception as e:
        logger.warning(f"Başlatma mesajı gönderilemedi: {e}")


def send_scan_error_message(skin_name: str):
    """Sıralama 'New' yapılamadığında Telegram'a hata mesajı gönderir."""
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": f"⚠️ *TARAMA HATASI!*\n\n👉 *{_escape_markdown(skin_name)}* skin'i taranırken 'New' sıralaması seçilemedi. Hatalı bargain bildirmemek için bu tarama iptal edildi.",
        "parse_mode": "Markdown"
    }
    try:
        requests.post(TELEGRAM_API_URL, json=payload, timeout=10)
    except Exception as e:
        logger.warning(f"Tarama hatası mesajı gönderilemedi: {e}")


def _escape_markdown(text: str) -> str:
    """Markdown özel karakterlerini escape eder."""
    special_chars = ['_', '*', '[', ']', '(', ')', '~', '`', '>', '#', '+', '-', '=', '|', '{', '}', '.', '!']
    for char in special_chars:
        text = text.replace(char, f"\\{char}")
    return text
