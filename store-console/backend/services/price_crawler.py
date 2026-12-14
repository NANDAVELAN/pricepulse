"""Reads competitor prices from spencers.in. It runs on this computer because the site refuses requests from AWS."""

from __future__ import annotations

import csv
import json
import re
import threading
import time
import urllib.error
import urllib.request
import urllib.robotparser
from decimal import Decimal
from pathlib import Path
from typing import Callable, Optional

SITE = "https://www.spencers.in"
USER_AGENT = "pricepulse-price-check/1.0"
WAIT_SECONDS = 4  # one slow request at a time, to stay polite to the site
MAX_SECONDS = 9 * 60  # must end before price_sync.STUCK_AFTER, so a restarted sync never overlaps this one
_one_at_a_time = threading.Lock()


def read_links() -> list[dict]:
    with open(Path(__file__).with_name("product_links.csv"), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def read_price(page: str, product_id: str, article_id: str) -> Optional[Decimal]:
    """The price in rupees from a product page, or None if it is missing or cannot be bought."""
    data = "".join(json.loads(s) for s in re.findall(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', page))
    for m in re.finditer(r'"articles":(?=\[)', data):
        for a in json.JSONDecoder().raw_decode(data, m.end())[0]:
            if a.get("productId") == product_id and a.get("id") == article_id and a.get("priceInPaisa"):
                return Decimal(a["priceInPaisa"]) / 100 if a.get("limits", {}).get("maxQty", 1) > 0 else None
    return None


def fetch(url: str) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=20) as r:
            return r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        if e.code in (403, 429):
            raise RuntimeError(f"The competitor site refused the request ({e.code}), so the sync stopped") from e
        raise


def crawl(links: list[dict], on_progress: Callable[[int], None]) -> dict[str, Decimal]:
    """Prices by our product_id. Products that fail are left out, so they keep their current price."""
    if not _one_at_a_time.acquire(blocking=False):
        raise RuntimeError("A price sync is running for another store. Please try again when it finishes")
    try:
        return _crawl(links, on_progress)
    finally:
        _one_at_a_time.release()


def _crawl(links: list[dict], on_progress: Callable[[int], None]) -> dict[str, Decimal]:
    deadline = time.monotonic() + MAX_SECONDS
    robots = urllib.robotparser.RobotFileParser()
    robots.parse(fetch(SITE + "/robots.txt").splitlines())
    prices = {}
    for n, link in enumerate(links, 1):
        url = f"{SITE}/product-detail?id={link['source_product_id']}"
        if not robots.can_fetch(USER_AGENT, url):
            raise RuntimeError("The competitor site no longer allows crawling (robots.txt)")
        if time.monotonic() > deadline:
            raise RuntimeError("The competitor site is too slow right now. Please try again later")
        time.sleep(WAIT_SECONDS)
        try:
            price = read_price(fetch(url), link["source_product_id"], link["source_article_id"])
            if price:
                prices[link["product_id"]] = price
        except (OSError, ValueError) as e:
            print(f"{link['product_id']}: {e!r}")
        on_progress(n)
    return prices
