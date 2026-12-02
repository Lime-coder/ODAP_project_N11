"""
TV1 Module — Module Tỷ giá USD->VND Vietcombank (STUB).

BRANCH: feat/tv1-ingestion-fx
OWNER:  TV1
"""

from __future__ import annotations

from datetime import datetime, timezone
from shared.contracts import (
    DEFAULT_FALLBACK_USD_VND_RATE,
    VCB_API_URL,
    VCB_SCRAPE_URL,
)


def get_usd_to_vnd_rate(
    api_url: str | None = None,
    scrape_url: str | None = None,
    force_refresh: bool = False,
) -> dict:
    """
    TV1 TODO:
      1. Cache theo ngày (trừ khi force_refresh=True).
      2. Gọi API/XML Vietcombank (`api_url or VCB_API_URL`) lấy tỷ giá USD.
      3. Nếu API lỗi/timeout -> tự động chuyển sang Web Scraping (`scrape_url or VCB_SCRAPE_URL`).
      4. Nếu cả 2 nguồn lỗi -> trả về DEFAULT_FALLBACK_USD_VND_RATE với source="fallback".
    """
    _ = (api_url or VCB_API_URL, scrape_url or VCB_SCRAPE_URL, force_refresh)
    return {
        "currency": "USD",
        "rate": float(DEFAULT_FALLBACK_USD_VND_RATE),
        "source": "stub",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    print(get_usd_to_vnd_rate())
