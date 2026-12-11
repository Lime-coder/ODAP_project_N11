"""
TV1 Module — Vietcombank USD -> VND Exchange Rate Service.

BRANCH: feat/tv1-ingestion-fx
OWNER:  TV1

Fetches the latest USD -> VND exchange rate from Vietcombank:
  1. Primary: Official Vietcombank XML API (`VCB_API_URL`)
  2. Fallback: Web Scraping (`VCB_SCRAPE_URL` / static HTML table mirror)
  3. Safety net: `DEFAULT_FALLBACK_USD_VND_RATE` if all network sources fail
Caches the rate once per calendar day (UTC+7) in memory and OS temp directory.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from bs4 import BeautifulSoup

SRC_DIR = str(Path(__file__).resolve().parents[1])
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from shared.contracts import (  # noqa: E402
    DEFAULT_FALLBACK_USD_VND_RATE,
    VCB_API_URL,
    VCB_SCRAPE_FALLBACK_URL,
    VCB_SCRAPE_URL,
)

logger = logging.getLogger(__name__)

VN_TZ = timezone(timedelta(hours=7))
CACHE_DIR = Path.home() / ".cache" / "odap_n11"
CACHE_FILE = CACHE_DIR / "vcb_rate_cache.json"
BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
}

_DAILY_CACHE: dict[str, dict] = {}


def _today_vn_key() -> str:
    return datetime.now(VN_TZ).strftime("%Y-%m-%d")


def _parse_vnd_number(raw: str) -> float:
    """Parse both US ('26,280.00') and Vietnamese ('26.280,00' / '26.280') VND numbers."""
    cleaned = re.sub(r"[^\d.,]", "", (raw or "").strip())
    if not cleaned:
        raise ValueError(f"Empty numeric string: {raw!r}")

    if "." in cleaned and "," in cleaned:
        # Whichever separator appears last is the decimal separator
        if cleaned.rfind(",") > cleaned.rfind("."):
            normalized = cleaned.replace(".", "").replace(",", ".")
        else:
            normalized = cleaned.replace(",", "")
    elif "," in cleaned:
        tail = cleaned.rsplit(",", 1)[1]
        if len(tail) == 3 and cleaned.count(",") >= 1:
            normalized = cleaned.replace(",", "")
        else:
            normalized = cleaned.replace(",", ".")
    elif "." in cleaned:
        tail = cleaned.rsplit(".", 1)[1]
        if len(tail) == 3 and cleaned.count(".") >= 1:
            normalized = cleaned.replace(".", "")
        else:
            normalized = cleaned
    else:
        normalized = cleaned

    value = float(normalized)
    if not (10000.0 <= value <= 100000.0):
        raise ValueError(f"Parsed USD->VND rate out of expected range [10000, 100000]: {value}")
    return value


def _fetch_from_vcb_api(url: str, timeout: int = 10) -> dict:
    resp = requests.get(url, headers=BROWSER_HEADERS, timeout=timeout)
    resp.raise_for_status()

    root = ET.fromstring(resp.content)
    vcb_updated_at = (root.findtext(".//DateTime") or "").strip()

    for exrate in root.findall(".//Exrate"):
        code = (exrate.attrib.get("CurrencyCode") or "").strip().upper()
        if code != "USD":
            continue

        sell_raw = exrate.attrib.get("Sell", "")
        transfer_raw = exrate.attrib.get("Transfer", "")
        buy_raw = exrate.attrib.get("Buy", "")

        rate = None
        for candidate in (sell_raw, transfer_raw, buy_raw):
            if candidate and candidate.strip() != "-":
                rate = _parse_vnd_number(candidate)
                break
        if rate is None:
            raise ValueError("USD Exrate entry found in XML but all rate attributes are empty")

        def _opt_parse(val: str) -> float | None:
            if not val or val.strip() == "-":
                return None
            return _parse_vnd_number(val)

        return {
            "currency": "USD",
            "rate": rate,
            "source": "api",
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "buy": _opt_parse(buy_raw),
            "transfer": _opt_parse(transfer_raw),
            "sell": _opt_parse(sell_raw),
            "vcb_updated_at": vcb_updated_at,
        }

    raise ValueError("USD entry not found in Vietcombank XML response")


def _extract_usd_rate_from_html(html: str) -> float:
    soup = BeautifulSoup(html, "html.parser")
    for tr in soup.find_all("tr"):
        cells = tr.find_all(["td", "th"])
        if len(cells) < 2:
            continue
        first_text = cells[0].get_text(" ", strip=True).upper()
        if first_text == "USD" or first_text.startswith("USD "):
            parsed_rates: list[float] = []
            for cell in cells[1:]:
                text = cell.get_text(" ", strip=True)
                try:
                    parsed_rates.append(_parse_vnd_number(text))
                except ValueError:
                    continue
            if parsed_rates:
                # Vietcombank tables list Buy Cash, Buy Transfer, Sell -> take Sell (last)
                return parsed_rates[-1]
    raise ValueError("No USD exchange rate row found in HTML table")


def _fetch_from_web_scraping(scrape_url: str | None = None, timeout: int = 10) -> dict:
    candidates = [scrape_url] if scrape_url else [VCB_SCRAPE_URL, VCB_SCRAPE_FALLBACK_URL]
    errors: list[str] = []

    for url in candidates:
        if not url:
            continue
        try:
            resp = requests.get(url, headers=BROWSER_HEADERS, timeout=timeout)
            resp.raise_for_status()
            rate = _extract_usd_rate_from_html(resp.text)
            return {
                "currency": "USD",
                "rate": rate,
                "source": "scraping",
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "scraped_url": url,
            }
        except Exception as exc:
            errors.append(f"{url}: {exc}")

    raise RuntimeError("Web scraping failed for all candidate URLs: " + " | ".join(errors))


def _load_disk_cache(date_key: str) -> dict | None:
    if not CACHE_FILE.exists():
        return None
    try:
        payload = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
        entry = payload.get(date_key)
        if isinstance(entry, dict) and "rate" in entry and "source" in entry:
            return entry
    except Exception:
        return None
    return None


def _save_disk_cache(date_key: str, data: dict) -> None:
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
        tmp_file = CACHE_DIR / f".vcb_rate_cache.{os.getpid()}.tmp"
        tmp_file.write_text(
            json.dumps({date_key: data}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        os.replace(tmp_file, CACHE_FILE)
    except Exception as exc:
        logger.debug("Could not write FX cache file %s: %s", CACHE_FILE, exc)


def get_usd_to_vnd_rate(
    api_url: str | None = None,
    scrape_url: str | None = None,
    force_refresh: bool = False,
) -> dict:
    """
    Return the latest USD -> VND exchange rate from Vietcombank.

    Tries official XML API first, falls back to Web Scraping on failure,
    and returns DEFAULT_FALLBACK_USD_VND_RATE if all network sources fail.
    """
    use_cache = api_url is None and scrape_url is None
    date_key = _today_vn_key()

    if use_cache and not force_refresh:
        if date_key in _DAILY_CACHE:
            return _DAILY_CACHE[date_key]
        disk_entry = _load_disk_cache(date_key)
        if disk_entry is not None:
            _DAILY_CACHE[date_key] = disk_entry
            return disk_entry

    target_api = api_url or VCB_API_URL
    result: dict | None = None

    try:
        result = _fetch_from_vcb_api(target_api)
    except Exception as api_exc:
        logger.warning("VCB API failed (%s); falling back to Web Scraping.", api_exc)
        try:
            result = _fetch_from_web_scraping(scrape_url)
        except Exception as scrape_exc:
            logger.warning(
                "VCB Web Scraping failed (%s); using static fallback rate %.2f.",
                scrape_exc,
                DEFAULT_FALLBACK_USD_VND_RATE,
            )
            result = {
                "currency": "USD",
                "rate": float(DEFAULT_FALLBACK_USD_VND_RATE),
                "source": "fallback",
                "fetched_at": datetime.now(timezone.utc).isoformat(),
            }

    if use_cache and result is not None:
        _DAILY_CACHE[date_key] = result
        _save_disk_cache(date_key, result)

    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(description="Vietcombank USD -> VND Exchange Rate CLI")
    parser.add_argument("--force-refresh", action="store_true", help="Bypass daily cache")
    parser.add_argument(
        "--simulate-api-down",
        action="store_true",
        help="Force API failure to demonstrate automatic Web Scraping fallback",
    )
    parser.add_argument("--json", action="store_true", help="Print compact JSON output")
    args = parser.parse_args()

    api_override = "http://127.0.0.1:1/simulated-api-down" if args.simulate_api_down else None
    data = get_usd_to_vnd_rate(api_url=api_override, force_refresh=args.force_refresh)

    if args.json:
        print(json.dumps(data, ensure_ascii=False))
    else:
        print(json.dumps(data, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
