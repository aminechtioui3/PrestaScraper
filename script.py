#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import re
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from html import unescape
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

import aiohttp
from urllib.robotparser import RobotFileParser


HREF_RE = re.compile(r"""href=["']([^"']+)["']""", re.I)
JSONLD_RE = re.compile(r"""<script[^>]+type=["']application/ld\+json["'][^>]*>(.*?)</script>""", re.I | re.S)

DEFAULT_CONCURRENCY = 12
DEFAULT_RATE = 6.0
DEFAULT_TIMEOUT = 25
DEFAULT_RETRIES = 4
DEFAULT_RETRY_BASE = 0.6

SITEMAP_CANDIDATES = ["sitemap.xml", "sitemap_index.xml", "wp-sitemap.xml"]

LISTING_SEEDS = [
    "/meilleures-ventes",
    "/best-sales",
    "/promotions",
    "/prices-drop",
    "/nouveaux-produits",
    "/new-products",
    "/nos"
]


def norm_base(url: str) -> str:
    url = url.strip()
    if not url:
        raise ValueError("Empty URL")
    if not re.match(r"^https?://", url, re.I):
        url = "https://" + url
    return url.rstrip("/")


def normalize_url(u: str) -> str:
    p = urlparse(u)
    q = p.query
    if q:
        parts = []
        for kv in q.split("&"):
            k = kv.split("=", 1)[0].lower()
            if k in {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid", "srsltid"}:
                continue
            parts.append(kv)
        q = "&".join(parts)
    return urlunparse(p._replace(fragment="", query=q))


def same_origin(base: str, u: str) -> bool:
    pb, pu = urlparse(base), urlparse(u)
    return (pb.scheme, pb.netloc) == (pu.scheme, pu.netloc)


def is_gzip_bytes(b: bytes) -> bool:
    return len(b) >= 2 and b[0] == 0x1F and b[1] == 0x8B


def safe_json(s: str) -> Optional[Any]:
    try:
        return json.loads(s)
    except Exception:
        return None


def looks_like_product_url(u: str) -> bool:
    ul = u.lower()
    if "controller=product" in ul or "id_product=" in ul:
        return True
    if ul.endswith(".html") and re.search(r"/\d+[-_].+\.html$", ul):
        return True
    return False


def parse_price_to_float(s: str) -> Optional[float]:
    if not s:
        return None
    s = unescape(s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    m = re.search(r"([0-9][0-9 .]*[,\.][0-9]{2,3})", s)
    if not m:
        return None
    v = m.group(1).strip().replace(" ", "")
    if v.count(".") > 1 and "," in v:
        v = v.replace(".", "")
    if "," in v and v.count(",") == 1:
        v = v.replace(",", ".")
    try:
        return float(v)
    except Exception:
        return None


class RateLimiter:
    def __init__(self, rate_per_sec: float):
        self.rate = float(rate_per_sec)
        self.capacity = max(1.0, self.rate)
        self.tokens = self.capacity
        self.updated = time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        if self.rate <= 0:
            return
        async with self.lock:
            while True:
                now = time.monotonic()
                elapsed = now - self.updated
                self.updated = now
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                need = (1.0 - self.tokens) / self.rate
                await asyncio.sleep(max(need, 0.01))


@dataclass
class Resp:
    url: str
    status: int
    headers: Dict[str, str]
    body: bytes


class Fetcher:
    def __init__(self, concurrency: int, rate: float, timeout_s: int, retries: int, retry_base: float, user_agent: str):
        self.sem = asyncio.Semaphore(max(1, concurrency))
        self.limiter = RateLimiter(rate)
        self.timeout_s = timeout_s
        self.retries = retries
        self.retry_base = retry_base
        self.user_agent = user_agent
        self.session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self) -> "Fetcher":
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        connector = aiohttp.TCPConnector(limit=0, ttl_dns_cache=300)
        self.session = aiohttp.ClientSession(timeout=timeout, connector=connector)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.session:
            await self.session.close()

    async def get(self, url: str) -> Resp:
        assert self.session is not None
        url = normalize_url(url)
        headers = {
            "User-Agent": self.user_agent,
            "Accept": "*/*",
            "Accept-Encoding": "gzip, deflate",
            "Connection": "keep-alive",
        }

        last_err: Optional[Exception] = None
        for attempt in range(self.retries + 1):
            try:
                await self.limiter.acquire()
                async with self.sem:
                    async with self.session.get(url, headers=headers, allow_redirects=True) as r:
                        body = await r.read()
                        return Resp(url=url, status=int(r.status), headers=dict(r.headers), body=body)
            except Exception as e:
                last_err = e
                if attempt >= self.retries:
                    break
                await asyncio.sleep(min(self.retry_base * (2**attempt) + 0.05 * attempt, 10.0))

        raise RuntimeError(f"GET failed: {url} ({last_err})")

    async def text(self, url: str) -> Tuple[int, Dict[str, str], str]:
        r = await self.get(url)
        b = r.body
        if is_gzip_bytes(b):
            try:
                b = gzip.decompress(b)
            except Exception:
                pass
        return r.status, r.headers, b.decode("utf-8", "ignore")


class Robots:
    def __init__(self, base: str, ua: str, ignore: bool):
        self.base = base
        self.ua = ua
        self.ignore = ignore
        self.rp = RobotFileParser()
        self.loaded = False
        self.sitemaps: List[str] = []

    async def load(self, fetcher: Fetcher) -> None:
        if self.ignore:
            self.loaded = True
            return
        robots_url = urljoin(self.base + "/", "robots.txt")
        try:
            st, _, txt = await fetcher.text(robots_url)
            if st < 400:
                self.rp.parse(txt.splitlines())
                for line in txt.splitlines():
                    if line.lower().startswith("sitemap:"):
                        sm = line.split(":", 1)[1].strip()
                        if sm:
                            self.sitemaps.append(sm)
        except Exception:
            pass
        self.loaded = True

    def allowed(self, url: str) -> bool:
        if self.ignore or not self.loaded:
            return True
        try:
            return self.rp.can_fetch(self.ua, url)
        except Exception:
            return True


def parse_sitemap_locs(xml_text: str) -> List[str]:
    xml_text = xml_text.strip()
    if not xml_text:
        return []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return []
    locs: List[str] = []
    for el in root.iter():
        if el.tag.lower().endswith("loc") and el.text:
            locs.append(el.text.strip())
    return locs


def is_sitemap_index(xml_text: str) -> bool:
    head = xml_text[:800].lower()
    return "sitemapindex" in head


async def discover_product_urls_from_sitemaps(fetcher: Fetcher, robots: Robots, base: str, max_urls: int) -> List[str]:
    queue: List[str] = []
    seen_sm: Set[str] = set()

    for sm in robots.sitemaps:
        queue.append(sm)

    for name in SITEMAP_CANDIDATES:
        queue.append(urljoin(base + "/", name))

    urls: Set[str] = set()

    while queue:
        sm = normalize_url(queue.pop(0))
        if sm in seen_sm:
            continue
        seen_sm.add(sm)

        if not same_origin(base, sm):
            continue
        if not robots.allowed(sm):
            continue

        try:
            st, _, txt = await fetcher.text(sm)
            if st >= 400 or not txt:
                continue
        except Exception:
            continue

        locs = parse_sitemap_locs(txt)
        if not locs:
            continue

        if is_sitemap_index(txt):
            for child in locs[:2000]:
                if same_origin(base, child):
                    queue.append(child)
            continue

        for u in locs:
            if not same_origin(base, u):
                continue
            u = normalize_url(u)
            if looks_like_product_url(u):
                urls.add(u)
                if max_urls and len(urls) >= max_urls:
                    return sorted(urls)

    return sorted(urls)


def extract_links(html: str, base_url: str) -> List[str]:
    out: List[str] = []
    for m in HREF_RE.finditer(html):
        href = m.group(1)
        if not href:
            continue
        if href.startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        absu = normalize_url(urljoin(base_url, href))
        out.append(absu)
    return out


def listing_next_page(current_url: str, html: str, current_page: int) -> Optional[str]:
    links = extract_links(html, current_url)
    cands: List[Tuple[int, str]] = []

    for u in links:
        p = urlparse(u)
        qs = parse_qs(p.query)
        for key in ("page", "p"):
            if key in qs and qs[key]:
                try:
                    n = int(str(qs[key][0]))
                    if n > current_page:
                        cands.append((n, u))
                except Exception:
                    pass

    if not cands:
        return None
    cands.sort(key=lambda x: x[0])
    return cands[0][1]


async def collect_product_urls_from_listing(fetcher: Fetcher, robots: Robots, base: str, listing_url: str, max_urls: int) -> List[str]:
    listing_url = normalize_url(urljoin(base + "/", listing_url.lstrip("/")))
    if not same_origin(base, listing_url) or not robots.allowed(listing_url):
        return []

    urls: Set[str] = set()
    page = 1
    url = listing_url

    while True:
        if not robots.allowed(url):
            break
        try:
            st, _, html = await fetcher.text(url)
            if st >= 400 or not html:
                break
        except Exception:
            break

        links = extract_links(html, url)
        before = len(urls)

        for u in links:
            if not same_origin(base, u):
                continue
            if looks_like_product_url(u):
                urls.add(u)
                if max_urls and len(urls) >= max_urls:
                    return sorted(urls)

        after = len(urls)
        if after == before:
            nxt = listing_next_page(url, html, page)
            if not nxt:
                break
            url = nxt
            page += 1
            continue

        nxt = listing_next_page(url, html, page)
        if not nxt:
            break
        url = nxt
        page += 1

    return sorted(urls)


def jsonld_find_product(html: str) -> Optional[Dict[str, Any]]:
    for m in JSONLD_RE.finditer(html):
        raw = unescape(m.group(1).strip())
        data = safe_json(raw)
        if data is None:
            continue

        def visit(obj: Any) -> Optional[Dict[str, Any]]:
            if isinstance(obj, dict):
                t = obj.get("@type")
                if isinstance(t, list):
                    if any(str(x).lower() == "product" for x in t):
                        return obj
                else:
                    if str(t).lower() == "product":
                        return obj
                g = obj.get("@graph")
                if isinstance(g, list):
                    for x in g:
                        got = visit(x)
                        if got:
                            return got
            elif isinstance(obj, list):
                for x in obj:
                    got = visit(x)
                    if got:
                        return got
            return None

        prod = visit(data)
        if prod:
            return prod
    return None


def extract_first(pattern: str, html: str, flags=0) -> Optional[str]:
    m = re.search(pattern, html, flags)
    return m.group(1).strip() if m else None


def parse_product_page(url: str, html: str) -> Dict[str, Any]:
    url = normalize_url(url)

    pid = None
    m = re.search(r"/(\d+)[-_].+\.html$", url)
    if m:
        pid = m.group(1)
    else:
        qs = parse_qs(urlparse(url).query)
        if "id_product" in qs and qs["id_product"]:
            pid = str(qs["id_product"][0])

    name = None
    price = None
    currency = None
    images: List[str] = []
    brand = None
    sku = None

    ld = jsonld_find_product(html)
    if ld:
        name = ld.get("name") or name
        sku = ld.get("sku") or sku
        im = ld.get("image")
        if isinstance(im, str):
            images.append(im)
        elif isinstance(im, list):
            images.extend([x for x in im if isinstance(x, str)])

        br = ld.get("brand")
        if isinstance(br, dict):
            brand = br.get("name") or brand
        elif isinstance(br, str):
            brand = br

        offers = ld.get("offers")
        offer0 = offers[0] if isinstance(offers, list) and offers else offers if isinstance(offers, dict) else {}
        if isinstance(offer0, dict):
            currency = offer0.get("priceCurrency") or currency
            p = offer0.get("price")
            if p is not None:
                try:
                    price = float(str(p).replace(",", ".").strip())
                except Exception:
                    price = parse_price_to_float(str(p))

    if not name:
        h1 = extract_first(r"<h1[^>]*>(.*?)</h1>", html, re.I | re.S)
        if h1:
            name = unescape(re.sub(r"<[^>]+>", "", h1)).strip()

    if price is None:
        meta_price = extract_first(r'property=["\']product:price:amount["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        if meta_price:
            price = parse_price_to_float(meta_price)
        itemprop_price = extract_first(r'itemprop=["\']price["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        if price is None and itemprop_price:
            price = parse_price_to_float(itemprop_price)
        if price is None:
            m2 = re.search(r"([0-9][0-9 .]*[,\.][0-9]{2,3})\s*(?:TND|DT|EUR|USD|€)", html, re.I)
            if m2:
                price = parse_price_to_float(m2.group(0))

    if not currency:
        meta_cur = extract_first(r'property=["\']product:price:currency["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        if meta_cur:
            currency = meta_cur.strip()

    if not images:
        og = extract_first(r'property=["\']og:image["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        if og:
            images.append(og)
        for mm in re.finditer(r'data-full-size-image-url=["\']([^"\']+)["\']', html, re.I):
            images.append(mm.group(1))
        for mm in re.finditer(r'data-large_image=["\']([^"\']+)["\']', html, re.I):
            images.append(mm.group(1))

    img_out: List[str] = []
    seen = set()
    for im in images:
        im = normalize_url(urljoin(url, im))
        if im and im not in seen:
            seen.add(im)
            img_out.append(im)

    return {
        "id": pid,
        "name": name,
        "sku": sku,
        "brand": brand,
        "price": price,
        "currency": currency,
        "url": url,
        "images": img_out,
    }


async def scrape(base: str, out_path: str, max_products: int, ignore_robots: bool, concurrency: int, rate: float) -> int:
    ua = "Mozilla/5.0 (compatible; PrestaScraper/1.0)"
    async with Fetcher(concurrency=concurrency, rate=rate, timeout_s=DEFAULT_TIMEOUT, retries=DEFAULT_RETRIES, retry_base=DEFAULT_RETRY_BASE, user_agent=ua) as fetcher:
        robots = Robots(base, ua, ignore_robots)
        await robots.load(fetcher)

        prod_urls = await discover_product_urls_from_sitemaps(fetcher, robots, base, max_products)
        if not prod_urls:
            seeds: List[str] = []
            try:
                st, _, home = await fetcher.text(base + "/")
                if st < 400 and home:
                    for u in extract_links(home, base + "/"):
                        if not same_origin(base, u):
                            continue
                        ul = u.lower()
                        if any(k in ul for k in ["meilleures-ventes", "best-sales", "promotions", "prices-drop", "nouveaux-produits", "new-products"]):
                            seeds.append(u)
            except Exception:
                pass

            for s in LISTING_SEEDS:
                seeds.append(urljoin(base + "/", s.lstrip("/")))

            unique_seeds = []
            seen_seed = set()
            for s in seeds:
                s = normalize_url(s)
                if s not in seen_seed and same_origin(base, s):
                    seen_seed.add(s)
                    unique_seeds.append(s)

            all_urls: Set[str] = set()
            for seed in unique_seeds:
                if max_products and len(all_urls) >= max_products:
                    break
                left = (max_products - len(all_urls)) if max_products else 0
                got = await collect_product_urls_from_listing(fetcher, robots, base, seed, left)
                all_urls.update(got)

            prod_urls = sorted(all_urls)

        if max_products:
            prod_urls = prod_urls[:max_products]

        if not prod_urls:
            print("0 products found (no sitemap + no listing links discovered).", file=sys.stderr)
            return 0

        out_f = open(out_path, "w", encoding="utf-8")
        written = 0
        seen = set()
        q: asyncio.Queue[str] = asyncio.Queue()
        for u in prod_urls:
            q.put_nowait(u)

        async def worker():
            nonlocal written
            while True:
                try:
                    u = q.get_nowait()
                except asyncio.QueueEmpty:
                    return
                if not robots.allowed(u):
                    q.task_done()
                    return
                try:
                    st, _, html = await fetcher.text(u)
                    if st < 400 and html:
                        item = parse_product_page(u, html)
                        key = item.get("url")
                        if key and key not in seen:
                            seen.add(key)
                            out_f.write(json.dumps(item, ensure_ascii=False) + "\n")
                            written += 1
                except Exception:
                    pass
                finally:
                    q.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(max(1, concurrency))]
        await q.join()
        for w in workers:
            w.cancel()

        out_f.close()
        return written


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("url", help="Base shop URL (e.g. https://pharma-shop.tn/)")
    ap.add_argument("out", nargs="?", default="products.jsonl", help="Output JSONL file")
    ap.add_argument("--max", type=int, default=0, help="Max products (0 = all found)")
    ap.add_argument("--ignore-robots", action="store_true", help="Ignore robots.txt")
    ap.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    ap.add_argument("--rate", type=float, default=DEFAULT_RATE, help="Requests/sec (0 = unlimited)")
    args = ap.parse_args()

    base = norm_base(args.url)
    try:
        n = asyncio.run(scrape(base, args.out, args.max, args.ignore_robots, args.concurrency, args.rate))
        print(f"Done. Wrote {n} products to: {args.out}")
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()