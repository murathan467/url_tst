# -*- coding: utf-8 -*-
"""
Satıcı filtreleme, RAM cache, Supabase Realtime WebSocket + Delta Polling
ve 3 kademeli Telegram bildirim birim testleri.
"""

import asyncio
import importlib.util
import json
import os
import sys
import types
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

if importlib.util.find_spec("playwright") is None and "scraper" not in sys.modules:
    _stub_scraper = types.ModuleType("scraper")

    class _DummyDataScraper:
        pass

    _stub_scraper.DataScraper = _DummyDataScraper
    sys.modules["scraper"] = _stub_scraper

import config
import database
import main_local
import main_vm
import main_worker
import telegram_bot


class _FakeQuery:
    """Zincirlenebilir sahte PostgREST sorgu nesnesi."""

    def __init__(self, handler, table_name: str):
        self._handler = handler
        self._table = table_name
        self._select = None
        self._gt = None
        self._order = None
        self._range = None

    def select(self, cols: str):
        self._select = cols
        return self

    def gt(self, col: str, val):
        self._gt = (col, val)
        return self

    def order(self, col: str, desc: bool = False):
        self._order = (col, desc)
        return self

    def range(self, start: int, end: int):
        self._range = (start, end)
        return self

    def execute(self):
        return self._handler(self)


class _FakeClient:
    def __init__(self, handler):
        self._handler = handler

    def table(self, name: str):
        return _FakeQuery(self._handler, name)


def _reset_seller_cache():
    with database._cache_lock:
        database._sellers_cache.clear()
        database._sellers_last_sync = ""
        database._sellers_loaded = False


class TestConfigCleanup(unittest.TestCase):
    def test_blocked_sellers_removed_and_interval_present(self):
        self.assertFalse(
            hasattr(config, "BLOCKED_SELLERS"),
            "Eski manuel BLOCKED_SELLERS listesi config.py icinden tamamen kaldirilmali.",
        )
        self.assertTrue(hasattr(config, "SELLER_DELTA_SYNC_INTERVAL"))
        self.assertIsInstance(config.SELLER_DELTA_SYNC_INTERVAL, int)
        self.assertEqual(config.SELLER_DELTA_SYNC_INTERVAL, 600)


class TestSellerCacheAndSync(unittest.TestCase):
    def setUp(self):
        _reset_seller_cache()

    def tearDown(self):
        _reset_seller_cache()

    def test_load_initial_sellers_paginated_and_only_once(self):
        calls = []
        page_1 = [
            {
                "seller_id": f"Seller_{i}",
                "status": "blocked" if i % 2 == 0 else "approved",
                "updated_at": f"2026-11-26T10:00:{i % 60:02d}+00:00",
            }
            for i in range(1000)
        ]
        page_2 = [
            {
                "seller_id": "  FinalSeller  ",
                "status": "approved",
                "updated_at": "2026-11-26T12:34:56.789000+00:00",
            }
        ]

        def handler(q: _FakeQuery):
            calls.append((q._table, q._select, q._range))
            res = MagicMock()
            if q._range == (0, 999):
                res.data = page_1
            elif q._range == (1000, 1999):
                res.data = page_2
            else:
                res.data = []
            return res

        fake_client = _FakeClient(handler)
        with patch.object(database, "_get_or_create_client", return_value=fake_client):
            count_1 = database.load_initial_sellers()
            count_2 = database.load_initial_sellers()

        self.assertEqual(count_1, 1001)
        self.assertEqual(count_2, 1001)
        # Ilk yukleme 2 sayfa (0-999, 1000-1999) cekti; ikinci cagri DB'ye hic gitmedi
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][2], (0, 999))
        self.assertEqual(calls[1][2], (1000, 1999))
        self.assertEqual(
            database._sellers_last_sync, "2026-11-26T12:34:56.789000+00:00"
        )
        self.assertTrue(database._sellers_loaded)

        # O(1) RAM okuma — DB hic cagrilmamali
        with patch.object(
            database,
            "_get_or_create_client",
            side_effect=AssertionError("get_seller_status DB'ye gidemez!"),
        ):
            self.assertEqual(database.get_seller_status("SELLER_0"), "blocked")
            self.assertEqual(database.get_seller_status("seller_1"), "approved")
            self.assertEqual(database.get_seller_status("  finalseller "), "approved")
            self.assertIsNone(database.get_seller_status("unregistered_user"))
            self.assertIsNone(database.get_seller_status("   "))

    def test_load_initial_sellers_empty_table_sets_utc_timestamp(self):
        def handler(q: _FakeQuery):
            res = MagicMock()
            res.data = []
            return res

        with patch.object(
            database, "_get_or_create_client", return_value=_FakeClient(handler)
        ):
            count = database.load_initial_sellers()

        self.assertEqual(count, 0)
        self.assertTrue(database._sellers_loaded)
        self.assertTrue(bool(database._sellers_last_sync))
        self.assertIn("T", database._sellers_last_sync)

    def test_realtime_payload_insert_update_delete(self):
        database._sellers_last_sync = "2026-11-26T10:00:00+00:00"

        # 1) INSERT (Phoenix postgres_changes tam cerceve)
        database.apply_seller_realtime_payload(
            {
                "topic": "realtime:public:sellers",
                "event": "postgres_changes",
                "payload": {
                    "data": {
                        "schema": "public",
                        "table": "sellers",
                        "type": "INSERT",
                        "commit_timestamp": "2026-11-26T11:00:00Z",
                        "record": {
                            "seller_id": "  AlphaTrader ",
                            "status": "approved",
                            "updated_at": "2026-11-26T11:00:00.123000+00:00",
                        },
                    }
                },
            }
        )
        self.assertEqual(database.get_seller_status("alphatrader"), "approved")
        self.assertEqual(
            database._sellers_last_sync, "2026-11-26T11:00:00.123000+00:00"
        )

        # 2) UPDATE (approved -> blocked, 'new' anahtari ile)
        database.apply_seller_realtime_payload(
            {
                "event": "postgres_changes",
                "payload": {
                    "data": {
                        "eventType": "UPDATE",
                        "new": {
                            "seller_id": "AlphaTrader",
                            "status": "blocked",
                            "updated_at": "2026-11-26T11:05:00+00:00",
                        },
                    }
                },
            }
        )
        self.assertEqual(database.get_seller_status("ALPHATRADER"), "blocked")
        self.assertEqual(
            database._sellers_last_sync, "2026-11-26T11:05:00+00:00"
        )

        # 3) DELETE (old_record ile RAM'den silinmeli)
        database.apply_seller_realtime_payload(
            {
                "topic": "realtime:public:sellers",
                "event": "postgres_changes",
                "payload": {
                    "data": {
                        "type": "DELETE",
                        "commit_timestamp": "2026-11-26T11:10:00+00:00",
                        "old_record": {"seller_id": "alphatrader"},
                    }
                },
            }
        )
        self.assertIsNone(database.get_seller_status("alphatrader"))
        self.assertEqual(
            database._sellers_last_sync, "2026-11-26T11:10:00+00:00"
        )

    def test_sync_sellers_delta_only_queries_gt_last_sync(self):
        database._sellers_cache["old_seller"] = "blocked"
        database._sellers_last_sync = "2026-11-26T12:00:00+00:00"
        database._sellers_loaded = True

        captured_queries = []

        def handler(q: _FakeQuery):
            captured_queries.append((q._table, q._select, q._gt, q._order))
            res = MagicMock()
            res.data = [
                {
                    "seller_id": "DeltaUser",
                    "status": "approved",
                    "updated_at": "2026-11-26T12:05:00+00:00",
                },
                {
                    "seller_id": "old_seller",
                    "status": "approved",
                    "updated_at": "2026-11-26T12:09:30+00:00",
                },
            ]
            return res

        with patch.object(
            database, "_get_or_create_client", return_value=_FakeClient(handler)
        ):
            updated = database.sync_sellers_delta()

        self.assertEqual(updated, 2)
        self.assertEqual(len(captured_queries), 1)
        table_name, select_cols, gt_clause, order_clause = captured_queries[0]
        self.assertEqual(table_name, "sellers")
        self.assertEqual(select_cols, "seller_id, status, updated_at")
        self.assertEqual(gt_clause, ("updated_at", "2026-11-26T12:00:00+00:00"))
        self.assertEqual(order_clause, ("updated_at", False))
        self.assertEqual(database.get_seller_status("deltauser"), "approved")
        self.assertEqual(database.get_seller_status("old_seller"), "approved")
        self.assertEqual(
            database._sellers_last_sync, "2026-11-26T12:09:30+00:00"
        )

    def test_sync_sellers_delta_never_scans_when_last_sync_empty(self):
        with patch.object(
            database,
            "_get_or_create_client",
            side_effect=AssertionError("Bos last_sync ile tam tablo cekilemez!"),
        ):
            updated = database.sync_sellers_delta()
        self.assertEqual(updated, 0)
        self.assertTrue(bool(database._sellers_last_sync))


class TestSellerSyncTaskAsync(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _reset_seller_cache()

    def tearDown(self):
        _reset_seller_cache()

    async def test_seller_sync_task_joins_receives_events_and_reconnects_with_delta(self):
        sent_frames = []
        connect_calls = []
        delta_calls = 0
        keep_running = True

        class _FakeWS:
            def __init__(self, messages, drop_after=False):
                self._messages = list(messages)
                self._drop_after = drop_after
                self.closed = False

            async def send(self, raw):
                sent_frames.append(json.loads(raw))

            async def close(self):
                self.closed = True

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._messages:
                    return self._messages.pop(0)
                if self._drop_after:
                    raise ConnectionError("simulated drop")
                # Ikinci baglantida kapanis tetikle
                nonlocal keep_running
                keep_running = False
                raise StopAsyncIteration

        first_messages = [
            json.dumps(
                {
                    "topic": "realtime:public:sellers",
                    "event": "phx_reply",
                    "payload": {"status": "ok", "response": {}},
                    "ref": "1",
                }
            ),
            json.dumps(
                {
                    "topic": "realtime:public:sellers",
                    "event": "postgres_changes",
                    "payload": {
                        "data": {
                            "type": "INSERT",
                            "record": {
                                "seller_id": "RealtimeSeller",
                                "status": "blocked",
                                "updated_at": "2026-11-26T13:00:00+00:00",
                            },
                        }
                    },
                }
            ),
        ]
        ws_instances = [
            _FakeWS(first_messages, drop_after=True),
            _FakeWS([], drop_after=False),
        ]

        async def fake_connect(url, **kwargs):
            connect_calls.append(url)
            return ws_instances.pop(0)

        def fake_delta():
            nonlocal delta_calls
            delta_calls += 1
            return 0

        fake_ws_mod = MagicMock()
        fake_ws_mod.connect = fake_connect

        original_sleep = asyncio.sleep

        async def fast_sleep(sec):
            await original_sleep(0.01)

        with patch.object(database, "websockets", fake_ws_mod), \
             patch.object(database, "SUPABASE_URL", "https://example.supabase.co"), \
             patch.object(database, "SUPABASE_KEY", "test-anon-key"), \
             patch.object(database, "SELLER_DELTA_SYNC_INTERVAL", 3600), \
             patch.object(database, "sync_sellers_delta", side_effect=fake_delta), \
             patch("database.asyncio.sleep", side_effect=fast_sleep):
            # backoff'u hizli gecmek icin time.monotonic normal kalsin ama _sleep_interruptible kisa olsun
            await asyncio.wait_for(
                database.seller_sync_task(lambda: keep_running), timeout=10.0
            )

        self.assertGreaterEqual(len(connect_calls), 2)
        self.assertIn(
            "wss://example.supabase.co/realtime/v1/websocket?",
            connect_calls[0],
        )
        self.assertIn("vsn=1.0.0", connect_calls[0])

        # phx_join dogrulamasi
        join_frames = [f for f in sent_frames if f.get("event") == "phx_join"]
        self.assertGreaterEqual(len(join_frames), 2)
        self.assertEqual(join_frames[0]["topic"], "realtime:public:sellers")
        self.assertEqual(join_frames[0]["payload"]["access_token"], "test-anon-key")
        pg_changes = join_frames[0]["payload"]["config"]["postgres_changes"]
        self.assertEqual(
            pg_changes, [{"event": "*", "schema": "public", "table": "sellers"}]
        )

        # Realtime INSERT aninda RAM'e islenmis olmali
        self.assertEqual(database.get_seller_status("realtimeseller"), "blocked")
        # Yeniden baglantida delta sync cagrilmis olmali
        self.assertGreaterEqual(delta_calls, 1)


class TestTelegramThreeTierNotifications(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _reset_seller_cache()

    def tearDown(self):
        _reset_seller_cache()

    def test_callback_data_utf8_64_byte_limit(self):
        # Normal satici
        kb = telegram_bot.build_seller_inline_keyboard("  GeRy_Trader ")
        self.assertIsNotNone(kb)
        row = kb["inline_keyboard"][0]
        self.assertEqual(row[0]["text"], "✅ Onayla")
        self.assertEqual(row[0]["callback_data"], "approve:gery_trader")
        self.assertEqual(row[1]["text"], "🚫 Engelle")
        self.assertEqual(row[1]["callback_data"], "block:gery_trader")

        # Cok uzun UTF-8 (Turkce + emoji) satici adi
        long_seller = "Şampiyon_Satıcı_🔥_" * 10
        kb_long = telegram_bot.build_seller_inline_keyboard(long_seller)
        for btn in kb_long["inline_keyboard"][0]:
            cb_bytes = btn["callback_data"].encode("utf-8")
            self.assertLessEqual(len(cb_bytes), 64)
            # Gecerli UTF-8 oldugundan emin ol
            self.assertEqual(cb_bytes.decode("utf-8"), btn["callback_data"])

    def test_send_notification_buttons_toggle(self):
        sent_payloads = []

        def fake_post(url, json=None, timeout=None):
            sent_payloads.append(json)
            resp = MagicMock()
            resp.status_code = 200
            return resp

        with patch.object(telegram_bot.requests, "post", side_effect=fake_post):
            # 1) Onayli satici -> butonsuz
            telegram_bot.send_notification(
                skin_name="AK-47 | Redline",
                seller="ApprovedSeller",
                link="https://example.com/1",
                wear_value="0.1512",
                show_seller_buttons=False,
            )
            # 2) Kayitsiz satici -> 2 butonlu
            telegram_bot.send_notification(
                skin_name="AWP | Asiimov",
                seller="NewSeller_99",
                link="https://example.com/2",
                wear_value="0.2100",
                show_seller_buttons=True,
            )

        self.assertEqual(len(sent_payloads), 2)
        self.assertNotIn("reply_markup", sent_payloads[0])
        self.assertIn("reply_markup", sent_payloads[1])
        buttons = sent_payloads[1]["reply_markup"]["inline_keyboard"][0]
        self.assertEqual(len(buttons), 2)
        self.assertEqual(buttons[0]["callback_data"], "approve:newseller_99")
        self.assertEqual(buttons[1]["callback_data"], "block:newseller_99")

    async def _verify_worker_three_tier(self, module, worker_id):
        with database._cache_lock:
            database._sellers_cache["blocked_guy"] = "blocked"
            database._sellers_cache["approved_guy"] = "approved"
            database._sellers_loaded = True

        bargains = [
            {
                "skin_name": "AK-47 | Slate",
                "seller": "BLOCKED_GUY",
                "link": "https://example.com/blocked",
                "wear_value": "0.10",
                "is_stattrak": False,
            },
            {
                "skin_name": "AK-47 | Slate",
                "seller": "Approved_Guy",
                "link": "https://example.com/approved",
                "wear_value": "0.11",
                "is_stattrak": False,
            },
            {
                "skin_name": "AK-47 | Slate",
                "seller": "Unknown_Guy",
                "link": "https://example.com/unknown",
                "wear_value": "0.12",
                "is_stattrak": True,
            },
        ]

        fake_page = AsyncMock()
        fake_page.is_closed = MagicMock(return_value=False)

        fake_scraper = MagicMock()
        fake_scraper.context = MagicMock()
        fake_scraper.context.new_page = AsyncMock(return_value=fake_page)
        fake_scraper.check_detail_page_for_bargain = AsyncMock(return_value=bargains)

        queue = asyncio.Queue()
        await queue.put(
            [{"id": "1", "name": "AK-47 | Slate", "url": "https://example.com/item/1"}]
        )

        notified_calls = []
        marked_calls = []

        def fake_send(**kwargs):
            notified_calls.append(kwargs)

        def fake_mark(skin_name, seller, float_value=""):
            marked_calls.append((skin_name, seller, float_value))

        orig_running = module.running
        module.running = True

        async def stop_after_drain():
            await queue.join()
            module.running = False

        with patch.object(module, "is_bargain_notified", return_value=False), \
             patch.object(module, "send_notification", side_effect=fake_send), \
             patch.object(module, "mark_bargain_notified", side_effect=fake_mark):
            stopper = asyncio.create_task(stop_after_drain())
            try:
                await asyncio.wait_for(
                    module.worker_task(worker_id, fake_scraper, queue),
                    timeout=5.0,
                )
            finally:
                module.running = orig_running
                if not stopper.done():
                    stopper.cancel()

        # Blocked satici tamamen atlanmis olmali (ne bildirim ne mark_bargain_notified)
        self.assertEqual(len(notified_calls), 2)
        self.assertEqual(len(marked_calls), 2)
        self.assertEqual([c["seller"] for c in notified_calls], ["Approved_Guy", "Unknown_Guy"])
        self.assertEqual([c[1] for c in marked_calls], ["Approved_Guy", "Unknown_Guy"])

        # Approved -> show_seller_buttons=False, Unknown -> show_seller_buttons=True
        self.assertFalse(notified_calls[0]["show_seller_buttons"])
        self.assertTrue(notified_calls[1]["show_seller_buttons"])

    async def test_three_tier_in_main_local(self):
        await self._verify_worker_three_tier(main_local, 1)

    async def test_three_tier_in_main_vm(self):
        await self._verify_worker_three_tier(main_vm, 1)

    async def test_three_tier_in_main_worker(self):
        await self._verify_worker_three_tier(main_worker, "1")


if __name__ == "__main__":
    unittest.main()
