r"""
Full TV1 Test & Verification Pipeline (Unit + Live Integration + Cross-Container).

Run:
    .\.venv\Scripts\python.exe src/tv1_ingestion/test_tv1.py
    .\.venv\Scripts\python.exe src/tv1_ingestion/test_tv1.py --unit-only
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = str(ROOT / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from shared.contracts import (  # noqa: E402
    DEFAULT_FALLBACK_USD_VND_RATE,
    FRAUD_YES_VALUE,
    KAFKA_BOOTSTRAP_HOST,
    KAFKA_MESSAGE_FIELDS,
)
from tv1_ingestion import producer, vcb_rate  # noqa: E402

CSV_PATH = ROOT / "data" / "User0_credit_card_transactions.csv"


class TestVcbRateUnit(unittest.TestCase):
    def setUp(self) -> None:
        vcb_rate._DAILY_CACHE.clear()

    def test_parse_vnd_number_formats(self) -> None:
        self.assertEqual(vcb_rate._parse_vnd_number("26,280.00"), 26280.0)
        self.assertEqual(vcb_rate._parse_vnd_number("26.280,00"), 26280.0)
        self.assertEqual(vcb_rate._parse_vnd_number("26.280"), 26280.0)
        self.assertEqual(vcb_rate._parse_vnd_number(" 25,900.50 VND "), 25900.5)
        for bad in ("", "-", "abc", "999", "500000"):
            with self.assertRaises(ValueError):
                vcb_rate._parse_vnd_number(bad)

    def test_extract_usd_rate_from_html(self) -> None:
        html = """
        <table>
          <tr><th>Ngoại tệ</th><th>Tên</th><th>Mua TM</th><th>Mua CK</th><th>Bán</th></tr>
          <tr><td><span>EUR</span></td><td>Euro</td><td>27.000,00</td><td>27.100,00</td><td>28.000,00</td></tr>
          <tr><td><span>USD</span></td><td>Đô Mỹ</td><td>25.870,00</td><td>25.900,00</td><td>26.280,00</td></tr>
        </table>
        """
        self.assertEqual(vcb_rate._extract_usd_rate_from_html(html), 26280.0)
        with self.assertRaises(ValueError):
            vcb_rate._extract_usd_rate_from_html("<table><tr><td>EUR</td><td>28.000</td></tr></table>")

    def test_fallback_chain_and_daily_cache(self) -> None:
        fake_api = {"currency": "USD", "rate": 26100.0, "source": "api", "fetched_at": "2026-12-06T00:00:00+00:00"}
        fake_scrape = {"currency": "USD", "rate": 26150.0, "source": "scraping", "fetched_at": "2026-12-06T00:00:00+00:00"}

        with (
            patch.object(vcb_rate, "_load_disk_cache", return_value=None),
            patch.object(vcb_rate, "_save_disk_cache"),
            patch.object(vcb_rate, "_fetch_from_vcb_api", return_value=fake_api) as m_api,
        ):
            r1 = vcb_rate.get_usd_to_vnd_rate()
            r2 = vcb_rate.get_usd_to_vnd_rate()
            self.assertEqual(r1["source"], "api")
            self.assertEqual(r2["rate"], 26100.0)
            self.assertEqual(m_api.call_count, 1, "Second call should hit in-memory daily cache")

            vcb_rate.get_usd_to_vnd_rate(force_refresh=True)
            self.assertEqual(m_api.call_count, 2, "force_refresh=True must bypass cache")

        # API fails -> Scraping succeeds
        with (
            patch.object(vcb_rate, "_fetch_from_vcb_api", side_effect=RuntimeError("API down")),
            patch.object(vcb_rate, "_fetch_from_web_scraping", return_value=fake_scrape),
        ):
            r3 = vcb_rate.get_usd_to_vnd_rate(api_url="http://broken", force_refresh=True)
            self.assertEqual(r3["source"], "scraping")
            self.assertEqual(r3["rate"], 26150.0)
            # Custom override URL must NOT overwrite daily cache
            self.assertEqual(vcb_rate._DAILY_CACHE[vcb_rate._today_vn_key()]["source"], "api")

        # Both API & Scraping fail -> Static fallback
        with (
            patch.object(vcb_rate, "_fetch_from_vcb_api", side_effect=RuntimeError("API down")),
            patch.object(vcb_rate, "_fetch_from_web_scraping", side_effect=RuntimeError("Scrape down")),
        ):
            r4 = vcb_rate.get_usd_to_vnd_rate(api_url="http://broken", force_refresh=True)
            self.assertEqual(r4["source"], "fallback")
            self.assertEqual(r4["rate"], float(DEFAULT_FALLBACK_USD_VND_RATE))


class TestProducerUnit(unittest.TestCase):
    def test_map_row_preserves_commas_and_negative_amounts(self) -> None:
        raw = {
            "User": "0",
            "Card": "2",
            "Year": "2015",
            "Month": "11",
            "Day": "15",
            "Time": "12:55",
            "Amount": "$-77.00",
            "Use Chip": "Online Transaction",
            "Merchant Name": "-9092677072201095172",
            "Merchant City": "ONLINE",
            "Merchant State": "",
            "Zip": "",
            "MCC": "4900",
            "Errors?": "Bad PIN,Insufficient Balance",
            "Is Fraud?": "Yes",
        }
        mapped = producer._map_row(raw)
        self.assertEqual(list(mapped.keys()), KAFKA_MESSAGE_FIELDS)
        self.assertEqual(mapped["errors"], "Bad PIN,Insufficient Balance")
        self.assertEqual(mapped["amount"], "$-77.00")
        self.assertEqual(mapped["is_fraud"], "Yes")

    def test_load_rows_curated_and_full(self) -> None:
        curated = producer._load_rows(CSV_PATH, demo_curated=True, limit=12)
        self.assertEqual(len(curated), 12)
        self.assertTrue(any(r["is_fraud"] == FRAUD_YES_VALUE for r in curated), "Curated slice must include Fraud")
        self.assertTrue(any("," in r["errors"] for r in curated), "Curated slice must include comma-containing Errors?")
        self.assertTrue(any(r["merchant_city"].upper() == "ONLINE" for r in curated), "Curated slice must include ONLINE")

        full = producer._load_rows(CSV_PATH, demo_curated=False, limit=0)
        self.assertEqual(len(full), 19963)


class TestTV1LiveIntegration(unittest.TestCase):
    def test_live_vcb_api_and_scraping_consistency(self) -> None:
        api_res = vcb_rate.get_usd_to_vnd_rate(force_refresh=True)
        scrape_res = vcb_rate.get_usd_to_vnd_rate(api_url="http://127.0.0.1:1/broken", force_refresh=True)
        self.assertIn(api_res["source"], ("api", "scraping", "fallback"))
        self.assertIn(scrape_res["source"], ("scraping", "fallback"))
        if api_res["source"] == "api" and scrape_res["source"] == "scraping":
            diff_pct = abs(api_res["rate"] - scrape_res["rate"]) / api_res["rate"]
            self.assertLess(diff_pct, 0.02, f"API ({api_res['rate']}) vs Scrape ({scrape_res['rate']}) diverged!")

    def test_spark_container_can_import_tv1_fx(self) -> None:
        cmd = [
            "docker",
            "exec",
            "odap-spark",
            "python3",
            "-c",
            "from tv1_ingestion.vcb_rate import get_usd_to_vnd_rate; r=get_usd_to_vnd_rate(force_refresh=True); "
            "assert r['source'] in ('api', 'scraping', 'fallback') and r['rate']>10000, r; print(r['source'], r['rate'])",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 0, f"odap-spark FX import failed: {res.stderr}\n{res.stdout}")

    def test_live_kafka_producer_demo_and_bulk(self) -> None:
        from kafka import KafkaConsumer

        test_topic = f"test_tv1_verify_{uuid.uuid4().hex[:8]}"

        # 1. Demo curated (8 rows)
        demo_cmd = [
            sys.executable,
            str(ROOT / "src" / "tv1_ingestion" / "producer.py"),
            "--mode", "demo",
            "--demo-curated",
            "--limit", "8",
            "--min-delay", "0.05",
            "--max-delay", "0.1",
            "--topic", test_topic,
        ]
        demo_res = subprocess.run(demo_cmd, cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(demo_res.returncode, 0, f"Demo producer failed:\n{demo_res.stderr}\n{demo_res.stdout}")

        # 2. Bulk (50 rows)
        bulk_cmd = [
            sys.executable,
            str(ROOT / "src" / "tv1_ingestion" / "producer.py"),
            "--mode", "bulk",
            "--limit", "50",
            "--topic", test_topic,
        ]
        bulk_res = subprocess.run(bulk_cmd, cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(bulk_res.returncode, 0, f"Bulk producer failed:\n{bulk_res.stderr}\n{bulk_res.stdout}")

        # 3. Consume all 58 messages back and validate schema & content
        consumer = KafkaConsumer(
            test_topic,
            bootstrap_servers=KAFKA_BOOTSTRAP_HOST,
            auto_offset_reset="earliest",
            consumer_timeout_ms=5000,
            key_deserializer=lambda k: k.decode("utf-8") if k else "",
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        received = [(m.key, m.value) for m in consumer]
        consumer.close()

        self.assertEqual(len(received), 58, f"Expected 58 messages on {test_topic}, got {len(received)}")
        for key, payload in received:
            self.assertTrue(key.startswith("User0_Card"), f"Unexpected Kafka key: {key}")
            self.assertEqual(list(payload.keys()), KAFKA_MESSAGE_FIELDS)

        first_8 = [p for _, p in received[:8]]
        self.assertTrue(any(p["is_fraud"] == FRAUD_YES_VALUE for p in first_8))
        self.assertTrue(any("," in p["errors"] for p in first_8))
        self.assertTrue(any(p["merchant_city"].upper() == "ONLINE" for p in first_8))


def main() -> int:
    parser = argparse.ArgumentParser(description="Run TV1 unit + integration test pipeline")
    parser.add_argument("--unit-only", action="store_true", help="Skip live network/Docker/Kafka tests")
    args = parser.parse_args()

    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    suite.addTests(loader.loadTestsFromTestCase(TestVcbRateUnit))
    suite.addTests(loader.loadTestsFromTestCase(TestProducerUnit))
    if not args.unit_only:
        suite.addTests(loader.loadTestsFromTestCase(TestTV1LiveIntegration))

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
