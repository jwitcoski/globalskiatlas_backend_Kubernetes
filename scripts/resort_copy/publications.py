"""Third-party ski-publication indexer for the resort-copy research pile.

Official resort sites stay primary. These magazines fill gaps (lift upgrades, ownership
changes, season openings, pass networks) that a resort's own marketing pages bury.
Discovery is sitemap/RSS only — no blind spidering. Indexed URLs live in a local SQLite
cache so each domain is crawled once per run and later resorts reuse the index.

Extracted article text becomes research snippets (`source=publication`) that stickies and
top-up already know how to mine. Official pages keep priority for hours and prices.
"""
from __future__ import annotations

import re
import sqlite3
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from .config import cache_root
from .entity import GENERIC_WORDS, mentions_name, name_tokens, squash, squash_keep_space
from .sources import host_of, http_get, jina_get, now_iso, parse_page

# Soft cap per article fed to the model. Enough for a news lede + the fact paragraph.
ARTICLE_CHAR_CAP = 2000
MIN_ARTICLE_CHARS = 300
MAX_ARTICLES_PER_RESORT = 5
DEFAULT_HOST_INTERVAL = 1.5
INDEX_REFRESH_HOURS = 24
# Hard cap so a WordPress post-sitemap flood cannot blow up the SQLite file on first run.
MAX_INDEX_URLS_PER_HOST = 8000

_NEGATIVE_SLUG = re.compile(
    r"(?:^|/)(?:gear|boots?|jackets?|gift[-_]?guides?|reviews?|videos?|podcasts?|"
    r"apparel|helmets?|bindings?|goggles?|skis?[-_]review|shop|buyers?[-_]?guide|"
    r"product[-_]?test|contest|giveaway|subscribe|newsletter)(?:[-_/]|$)",
    re.IGNORECASE,
)
_XML_NS = {
    "sm": "http://www.sitemaps.org/schemas/sitemap/0.9",
    "news": "http://www.google.com/schemas/sitemap-news/0.9",
    "atom": "http://www.w3.org/2005/Atom",
    "content": "http://purl.org/rss/1.0/modules/content/",
}
_TRAILING_JUNK = re.compile(
    r"(?:\s+(?:ski\s+)?(?:resort|area|ski\s+area|ski\s+resort)|\s+(?:inc|llc|ltd)\.?)+$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Publication:
    key: str
    host: str
    label: str
    # Tried in order until one returns usable entries.
    index_urls: tuple[str, ...] = ()
    # Extra path bits that mean "not a resort story" on this site.
    exclude: tuple[str, ...] = ()
    # No usable sitemap: discover pages with site: search when a resort is researched.
    search_seeded: bool = False
    # Homepage is a directory of resort pages (New England Ski History).
    directory_index: bool = False


PUBLICATIONS: tuple[Publication, ...] = (
    Publication(
        "saminfo", "saminfo.com", "Ski Area Management",
        ("https://saminfo.com/sitemap.xml", "https://saminfo.com/feed/"),
    ),
    Publication(
        "snowbrains", "snowbrains.com", "SnowBrains",
        ("https://snowbrains.com/sitemap_index.xml", "https://snowbrains.com/feed/"),
    ),
    Publication(
        "powder", "powder.com", "Powder",
        ("https://powder.com/feed/", "https://powder.com/sitemap_index.xml"),
        exclude=("/gear/",),
    ),
    Publication(
        "skimag", "skimag.com", "SKI Magazine",
        ("https://skimag.com/sitemap_index.xml", "https://skimag.com/feed/"),
        exclude=("/gear/",),
    ),
    Publication(
        "firsttracks", "firsttracksonline.com", "First Tracks Online",
        ("https://firsttracksonline.com/feed/", "https://firsttracksonline.com/sitemap.xml"),
    ),
    Publication(
        "onthesnow", "onthesnow.com", "OnTheSnow",
        ("https://www.onthesnow.com/sitemap.xml",),
    ),
    Publication(
        "fallline", "fall-line.co.uk", "Fall Line",
        ("https://fall-line.co.uk/sitemap_index.xml", "https://fall-line.co.uk/feed/"),
    ),
    Publication(
        "liftblog", "liftblog.com", "Lift Blog",
        ("https://liftblog.com/feed/",),
        exclude=("/instagram-tuesday",),
    ),
    Publication(
        "unofficial", "unofficialnetworks.com", "Unofficial Networks",
        ("https://unofficialnetworks.com/feed/", "https://unofficialnetworks.com/sitemap_index.xml"),
    ),
    Publication(
        "nesh", "newenglandskihistory.com", "New England Ski History",
        ("https://www.newenglandskihistory.com/",),
        directory_index=True,
    ),
    Publication(
        "planetski", "planetski.eu", "PlanetSKI",
        ("https://planetski.eu/sitemap_index.xml", "https://planetski.eu/feed/"),
    ),
    Publication(
        "inthesnow", "inthesnow.com", "InTheSnow",
        ("https://www.inthesnow.com/sitemap_index.xml", "https://www.inthesnow.com/feed/"),
    ),
    Publication(
        "welove2ski", "welove2ski.com", "WeLove2Ski",
        ("https://www.welove2ski.com/sitemap_index.xml", "https://www.welove2ski.com/feed/"),
    ),
    Publication(
        "skicanada", "skicanadamag.com", "Ski Canada",
        ("https://www.skicanadamag.com/sitemap_index.xml", "https://www.skicanadamag.com/feed/"),
    ),
    Publication(
        "skiracing", "skiracing.com", "Ski Racing",
        ("https://www.skiracing.com/feed/", "https://www.skiracing.com/sitemap_index.xml"),
        exclude=("/results/", "/race-results/", "/live-timing/"),
    ),
    Publication(
        "teton", "tetongravity.com", "Teton Gravity Research",
        ("https://www.tetongravity.com/feed/",),
        exclude=("/gear/", "/video/", "/videos/", "/podcast/"),
    ),
    Publication(
        "tripadvisor", "tripadvisor.com", "TripAdvisor",
        (),
        exclude=(
            "/Hotel_Review", "/Restaurant_Review", "/AttractionProductReview",
            "/ShowUserReviews", "/Airline_", "/Cruise_", "/VacationRental",
            "/Tourism-", "/SmartDeals-", "/Hotels-", "/Restaurants-",
        ),
        search_seeded=True,
    ),
    Publication(
        "newschoolers", "newschoolers.com", "NewSchoolers",
        (),
        exclude=("/gear/", "/shop/", "/forums/t/off-topic"),
        search_seeded=True,
    ),
)

_PUB_BY_HOST = {p.host: p for p in PUBLICATIONS}
_MD_LINK = re.compile(r"\[([^\]]*)\]\((https?://[^)\s]+)\)")
_BARE_URL = re.compile(r"https?://[^\s<>\"']+")


SCHEMA = """
CREATE TABLE IF NOT EXISTS publication_urls (
    url TEXT PRIMARY KEY,
    host TEXT NOT NULL,
    publication_key TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    slug TEXT NOT NULL DEFAULT '',
    lastmod TEXT,
    indexed_at TEXT NOT NULL,
    rejected INTEGER NOT NULL DEFAULT 0,
    reject_reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_pub_host ON publication_urls(host);
CREATE INDEX IF NOT EXISTS idx_pub_slug ON publication_urls(slug);
CREATE INDEX IF NOT EXISTS idx_pub_title ON publication_urls(title);

CREATE TABLE IF NOT EXISTS publication_index_runs (
    host TEXT PRIMARY KEY,
    indexed_at TEXT NOT NULL,
    url_count INTEGER NOT NULL DEFAULT 0,
    source_url TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS third_party_articles (
    url TEXT PRIMARY KEY,
    winter_sports_id TEXT,
    resort_name TEXT NOT NULL,
    publication_key TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    lastmod TEXT,
    fetched_at TEXT NOT NULL,
    text TEXT NOT NULL,
    char_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'ok'
);
CREATE INDEX IF NOT EXISTS idx_articles_resort ON third_party_articles(winter_sports_id, resort_name);
"""


def default_db_path() -> Path:
    return cache_root() / "publications" / "publications.sqlite"


def connect(path: Path | None = None) -> sqlite3.Connection:
    db = path or default_db_path()
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _localtext(el: ET.Element | None) -> str:
    if el is None or el.text is None:
        return ""
    return el.text.strip()


def _parse_xml(body: str) -> ET.Element | None:
    try:
        return ET.fromstring(body)
    except ET.ParseError:
        return None


def _slug_of(url: str) -> str:
    path = urlparse(url).path.strip("/")
    return path.rsplit("/", 1)[-1] if path else ""


def _reject_url(url: str, pub: Publication) -> str | None:
    low = url.lower()
    if not low.startswith("http"):
        return "not_http"
    if any(bit.lower() in low for bit in pub.exclude):
        return "site_exclude"
    path = urlparse(url).path.lower()
    if _NEGATIVE_SLUG.search(path):
        return "negative_slug"
    # Sitemaps often list the homepage, category hubs, and author pages.
    parts = [p for p in path.split("/") if p]
    if len(parts) < 1:
        return "too_shallow"
    if parts[-1] in {"feed", "page", "tag", "category", "author", "wp-json"}:
        return "hub_page"
    return None


def _child(el: ET.Element, name: str) -> ET.Element | None:
    """Find a child by local name, ignoring XML namespaces."""
    for child in el:
        if _strip_ns(child.tag).lower() == name.lower():
            return child
    return None


def _children(el: ET.Element, name: str) -> list[ET.Element]:
    return [c for c in el if _strip_ns(c.tag).lower() == name.lower()]


def _walk_sitemap(
    url: str,
    *,
    fetcher,
    seen: set[str],
    depth: int = 0,
    limit: int = MAX_INDEX_URLS_PER_HOST,
) -> list[dict[str, str]]:
    """Return {url, title, lastmod} rows from a sitemap or sitemap index."""
    if depth > 3 or url in seen or limit <= 0:
        return []
    seen.add(url)
    kind, body = _fetch_index_payload(url, fetcher=fetcher)
    if kind == "markdown":
        return _links_from_markdown(body)[:limit]
    if kind != "xml" or not body:
        return []
    root = _parse_xml(body)
    if root is None:
        return _links_from_markdown(body)[:limit]
    tag = _strip_ns(root.tag).lower()
    out: list[dict[str, str]] = []
    if tag == "sitemapindex":
        children = []
        for sm in _children(root, "sitemap"):
            loc = _localtext(_child(sm, "loc"))
            if not loc:
                continue
            # Prefer post/news/article child sitemaps; skip image/video/product ones.
            low = loc.lower()
            if any(bit in low for bit in ("image", "video", "product", "author", "category", "tag")):
                continue
            # Post/news sitemaps first — category hubs are less useful for resort matching.
            rank = 0 if any(bit in low for bit in ("post", "news", "article", "blog")) else 1
            children.append((rank, loc))
        children.sort()
        for _rank, loc in children:
            if len(out) >= limit:
                break
            out.extend(
                _walk_sitemap(loc, fetcher=fetcher, seen=seen, depth=depth + 1, limit=limit - len(out))
            )
        return out[:limit]
    # urlset
    for node in _children(root, "url"):
        if len(out) >= limit:
            break
        loc = _localtext(_child(node, "loc"))
        if not loc:
            continue
        lastmod = _localtext(_child(node, "lastmod"))
        title = ""
        news = _child(node, "news")
        if news is not None:
            title = _localtext(_child(news, "title"))
            if not lastmod:
                lastmod = _localtext(_child(news, "publication_date"))
        out.append({"url": loc, "title": title, "lastmod": lastmod})
    return out


def _looks_like_xml(body: str) -> bool:
    head = body.lstrip()[:400].lower()
    return head.startswith("<?xml") or "<rss" in head or "<urlset" in head or "<sitemapindex" in head or "<feed" in head


def _links_from_markdown(md: str) -> list[dict[str, str]]:
    """Jina often returns a blocked feed as Markdown with titled links instead of raw XML."""
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for title, url in _MD_LINK.findall(md or ""):
        if url in seen:
            continue
        seen.add(url)
        out.append({"url": url, "title": title.strip(), "lastmod": ""})
    if out:
        return out
    for url in _BARE_URL.findall(md or ""):
        url = url.rstrip(").,;]")
        if url in seen:
            continue
        seen.add(url)
        out.append({"url": url, "title": "", "lastmod": ""})
    return out


def _fetch_index_payload(url: str, *, fetcher) -> tuple[str, str]:
    """Return (kind, body) where kind is xml|markdown|empty. Jina recovers bot-walled feeds."""
    res = fetcher(url, 25.0)
    if res.status_code == 200 and res.body and _looks_like_xml(res.body):
        return "xml", res.body
    if res.status_code == 200 and res.body and len(res.body) > 500 and not _challenge_page(res.body):
        # HTML directory pages (NESH) are handled separately; treat as markdown-empty here.
        if "<html" in res.body[:200].lower():
            return "html", res.body
    # Only the real HTTP client gets a Jina retry; unit tests inject a fake fetcher.
    if fetcher is not http_get:
        return "empty", ""
    jina = jina_get(url, timeout=25.0)
    if not jina.body or jina.error:
        return "empty", ""
    if _looks_like_xml(jina.body):
        return "xml", jina.body
    if _challenge_page(jina.body):
        return "empty", ""
    return "markdown", jina.body


def _walk_rss(url: str, *, fetcher) -> list[dict[str, str]]:
    kind, body = _fetch_index_payload(url, fetcher=fetcher)
    if kind == "markdown":
        return _links_from_markdown(body)
    if kind != "xml" or not body:
        return []
    root = _parse_xml(body)
    if root is None:
        return _links_from_markdown(body)
    out: list[dict[str, str]] = []
    # RSS 2.0
    channel = root.find("channel")
    items = channel.findall("item") if channel is not None else []
    if not items:
        # Atom
        items = root.findall("atom:entry", _XML_NS) or root.findall("{http://www.w3.org/2005/Atom}entry")
    for item in items:
        link = _localtext(item.find("link"))
        if not link:
            link_el = item.find("atom:link", _XML_NS) or item.find("{http://www.w3.org/2005/Atom}link")
            if link_el is not None:
                link = (link_el.get("href") or "").strip() or _localtext(link_el)
        title = _localtext(item.find("title")) or _localtext(item.find("atom:title", _XML_NS))
        lastmod = (
            _localtext(item.find("pubDate"))
            or _localtext(item.find("atom:updated", _XML_NS))
            or _localtext(item.find("atom:published", _XML_NS))
        )
        if link:
            out.append({"url": link, "title": title, "lastmod": lastmod})
    return out


def _index_fresh(conn: sqlite3.Connection, host: str) -> bool:
    row = conn.execute("SELECT indexed_at FROM publication_index_runs WHERE host = ?", (host,)).fetchone()
    if not row:
        return False
    try:
        age = time.time() - datetime.fromisoformat(row["indexed_at"].replace("Z", "+00:00")).timestamp()
    except ValueError:
        return False
    return age < INDEX_REFRESH_HOURS * 3600


def _host_matches_pub(host: str, pub: Publication) -> bool:
    if not host:
        return False
    if host == pub.host or host.endswith("." + pub.host):
        return True
    # TripAdvisor country sites: tripadvisor.co.uk, tripadvisor.ca, …
    if pub.host == "tripadvisor.com" and host.startswith("tripadvisor."):
        return True
    return False


def _upsert_index_rows(
    pub: Publication,
    conn: sqlite3.Connection,
    rows: list[dict[str, str]],
    *,
    source_used: str,
) -> int:
    now = now_iso()
    kept = 0
    for row in rows:
        url = (row.get("url") or "").strip()
        if not url:
            continue
        host = host_of(url)
        if not _host_matches_pub(host, pub):
            continue
        reason = _reject_url(url, pub)
        title = row.get("title") or ""
        slug = _slug_of(url)
        conn.execute(
            """INSERT INTO publication_urls(url, host, publication_key, title, slug, lastmod, indexed_at, rejected, reject_reason)
               VALUES(?,?,?,?,?,?,?,?,?)
               ON CONFLICT(url) DO UPDATE SET
                 title=CASE WHEN excluded.title != '' THEN excluded.title ELSE publication_urls.title END,
                 lastmod=COALESCE(excluded.lastmod, publication_urls.lastmod),
                 indexed_at=excluded.indexed_at,
                 rejected=excluded.rejected,
                 reject_reason=excluded.reject_reason
            """,
            (url, pub.host, pub.key, title, slug, row.get("lastmod") or None, now, 1 if reason else 0, reason or ""),
        )
        if not reason:
            kept += 1
    conn.execute(
        """INSERT INTO publication_index_runs(host, indexed_at, url_count, source_url) VALUES(?,?,?,?)
           ON CONFLICT(host) DO UPDATE SET indexed_at=excluded.indexed_at, url_count=excluded.url_count, source_url=excluded.source_url""",
        (pub.host, now, kept, source_used),
    )
    conn.commit()
    return kept


_NESH_STATES = (
    "Connecticut", "Maine", "Massachusetts", "NewHampshire", "RhodeIsland", "Vermont",
)


def _index_directory_nesh(pub: Publication, *, fetcher) -> list[dict[str, str]]:
    """Walk New England Ski History state pages for per-resort .php histories."""
    home = pub.index_urls[0] if pub.index_urls else f"https://www.{pub.host}/"
    res = fetcher(home, 25.0)
    if res.status_code != 200 or not res.body:
        return []
    page = parse_page(res.body, res.final_url or home)
    state_urls = []
    for link in page.get("links") or []:
        url = str(link.get("url") or "")
        if host_of(url) != pub.host and not host_of(url).endswith("." + pub.host):
            continue
        path = urlparse(url).path.strip("/")
        if path in _NESH_STATES or path.lower() in {s.lower() for s in _NESH_STATES}:
            state_urls.append(url)
    if not state_urls:
        state_urls = [f"https://www.{pub.host}/{s}" for s in _NESH_STATES]
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for state_url in state_urls:
        sres = fetcher(state_url, 25.0)
        if sres.status_code != 200 or not sres.body:
            continue
        spage = parse_page(sres.body, sres.final_url or state_url)
        for link in spage.get("links") or []:
            url = str(link.get("url") or "").strip()
            title = str(link.get("text") or "").strip()
            if not url or url in seen:
                continue
            path = urlparse(url).path.lower()
            if not path.endswith(".php"):
                continue
            if path.count("/") < 2:  # /Vermont/stowe.php
                continue
            if any(bit in path for bit in ("advertise", "feedback", "whatsnew", "links", "topics")):
                continue
            seen.add(url)
            out.append({"url": url, "title": title, "lastmod": ""})
            if len(out) >= MAX_INDEX_URLS_PER_HOST:
                return out
    return out


def _search_seed_rows(pub: Publication, *, name: str, state: str | None, country: str | None) -> list[dict[str, str]]:
    """Discover TripAdvisor / forum pages for one resort via local search (no paid API)."""
    from .sources import default_search

    place = " ".join(p for p in (state, country) if p)
    queries = [
        f'site:{pub.host} "{name}" ski',
        f'site:{pub.host} "{name}" {place}'.strip(),
    ]
    if pub.key == "tripadvisor":
        queries = [
            f'site:{pub.host} "{name}" "Ski Resort" OR "Ski Area"',
            f'site:{pub.host} Attraction_Review "{name}" ski',
            f'site:{pub.host} ShowForum "{name}" ski',
        ]
    if pub.key == "newschoolers":
        queries = [
            f'site:{pub.host} "{name}" resort OR mountain OR pass',
            f'site:{pub.host} "{name}" {place}'.strip(),
        ]
    search = default_search(use_ddg=True)
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for query in queries:
        for row in search(query, 8):
            url = (row.get("url") or "").strip()
            if not url or url in seen:
                continue
            host = host_of(url)
            if not _host_matches_pub(host, pub):
                continue
            seen.add(url)
            out.append({"url": url, "title": row.get("title") or "", "lastmod": ""})
    return out


def index_publication(
    pub: Publication,
    conn: sqlite3.Connection,
    *,
    fetcher=http_get,
    force: bool = False,
    log: Callable[[str], None] | None = None,
) -> int:
    """Crawl one publication's sitemap/RSS into the URL index. Returns rows upserted."""
    emit = log or (lambda m: print(m, file=sys.stderr, flush=True))
    if pub.search_seeded and not pub.index_urls:
        emit(f"  publications: {pub.key} is search-seeded (indexed per resort)")
        return 0
    if not force and _index_fresh(conn, pub.host):
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM publication_urls WHERE host = ? AND rejected = 0", (pub.host,)
        ).fetchone()["n"]
        emit(f"  publications: {pub.key} index fresh ({count} urls)")
        return 0
    rows: list[dict[str, str]] = []
    source_used = ""
    if pub.directory_index:
        rows = _index_directory_nesh(pub, fetcher=fetcher)
        source_used = pub.index_urls[0] if pub.index_urls else pub.host
    else:
        for index_url in pub.index_urls:
            tail = index_url.rstrip("/").rsplit("/", 1)[-1]
            if "feed" in tail or tail == "feed":
                rows = _walk_rss(index_url, fetcher=fetcher)
            else:
                rows = _walk_sitemap(index_url, fetcher=fetcher, seen=set())
            if rows:
                source_used = index_url
                break
    if not rows:
        emit(f"  publications: {pub.key} index empty")
        return 0
    kept = _upsert_index_rows(pub, conn, rows, source_used=source_used)
    emit(f"  publications: {pub.key} indexed {kept} urls from {source_used}")
    return kept


def index_all(
    conn: sqlite3.Connection | None = None,
    *,
    fetcher=http_get,
    force: bool = False,
    log: Callable[[str], None] | None = None,
) -> dict[str, int]:
    own = conn is None
    db = conn or connect()
    try:
        return {pub.key: index_publication(pub, db, fetcher=fetcher, force=force, log=log) for pub in PUBLICATIONS}
    finally:
        if own:
            db.close()


def _normalize_resort_needles(name: str) -> list[str]:
    """Match forms: full squash, distinctive tokens joined, short display name without 'Resort'."""
    needles: list[str] = []
    full = squash(name)
    if full and len(full) >= 4:
        needles.append(full)
    short = squash(_TRAILING_JUNK.sub("", name).strip())
    if short and short not in needles and len(short) >= 4:
        needles.append(short)
    tokens = name_tokens(name)
    if tokens:
        joined = "".join(tokens)
        if joined not in needles:
            needles.append(joined)
    return needles


def _needs_place_context(name: str) -> bool:
    """Single short names ('Alta', 'Summit') collide without state/country.

    'Stowe Mountain Resort' keeps only the token 'stowe' after generics are stripped, but the
    full squash is long enough to be distinctive on its own.
    """
    tokens = [t for t in re.findall(r"[a-z0-9]+", squash_keep_space(name)) if t not in GENERIC_WORDS]
    full = squash(name)
    if len(full) >= 10:
        return False
    return len(tokens) <= 1


def match_articles(
    conn: sqlite3.Connection,
    *,
    name: str,
    state: str | None = None,
    country: str | None = None,
    limit: int = MAX_ARTICLES_PER_RESORT,
) -> list[dict[str, Any]]:
    """Top recent indexed URLs whose title or slug names this resort."""
    needles = _normalize_resort_needles(name)
    if not needles:
        return []
    place_tokens = []
    if _needs_place_context(name):
        for part in (state, country):
            if part:
                place_tokens.extend(t for t in name_tokens(part) if len(t) >= 4)
            # Also accept the raw lowercase place word.
            if part and len(part) >= 4:
                place_tokens.append(squash(part))
    rows = conn.execute(
        "SELECT url, host, publication_key, title, slug, lastmod FROM publication_urls WHERE rejected = 0"
    ).fetchall()
    scored: list[tuple[tuple, dict[str, Any]]] = []
    for row in rows:
        blob = squash(f"{row['title']} {row['slug']} {row['url']}")
        if not any(n in blob for n in needles):
            # Distinctive multi-token names: require all tokens in the blob.
            tokens = name_tokens(name)
            if len(tokens) < 2 or not all(t in squash_keep_space(f"{row['title']} {row['slug']}") for t in tokens):
                continue
        if place_tokens and not any(p in blob for p in place_tokens):
            # Weak short names without a place hit are dropped.
            if _needs_place_context(name):
                continue
        # Prefer title matches and fresher lastmod.
        title_hit = 1 if any(n in squash(row["title"] or "") for n in needles) else 0
        lastmod = row["lastmod"] or ""
        scored.append(((-title_hit, lastmod == "", lastmod), dict(row)))
    scored.sort(key=lambda x: x[0])
    # Dedup by URL, keep the top `limit`.
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for _, row in scored:
        url = row["url"]
        if url in seen:
            continue
        seen.add(url)
        out.append(row)
        if len(out) >= limit:
            break
    return out


def _extract_article_text(html: str, url: str) -> tuple[str, str]:
    """Return (title, body). Prefer trafilatura when installed; else the local HTML parser."""
    try:
        import trafilatura  # type: ignore

        downloaded = html
        meta = trafilatura.extract(
            downloaded,
            include_comments=False,
            include_tables=False,
            favor_recall=False,
            url=url,
            output_format="txt",
            with_metadata=True,
        )
        # with_metadata=True returns an XML string; plain extract is cleaner for us.
        text = trafilatura.extract(
            downloaded,
            include_comments=False,
            include_tables=False,
            favor_recall=False,
            url=url,
        ) or ""
        title = ""
        if meta:
            m = re.search(r"<title>(.*?)</title>", meta, re.DOTALL)
            if m:
                title = re.sub(r"\s+", " ", m.group(1)).strip()
        if len(text.strip()) >= MIN_ARTICLE_CHARS:
            return title, text.strip()
    except Exception:
        pass
    page = parse_page(html, url)
    return page.get("title") or "", (page.get("text") or "").strip()


def _paywallish(text: str) -> bool:
    low = text.lower()
    return bool(
        re.search(
            r"subscribe to (?:continue|read)|become a (?:member|subscriber)|"
            r"this (?:article|story) is (?:for|exclusive to) (?:subscribers|members)|"
            r"sign in to read|paywall",
            low,
        )
    ) and len(text) < 800


def _challenge_page(text: str, title: str = "") -> bool:
    blob = f"{title}\n{text[:800]}".lower()
    return bool(
        re.search(
            r"just a moment|attention required|enable javascript|checking your browser|"
            r"cf-browser-verification|challenge-platform|verify you are human|"
            r"this page maybe requiring captcha",
            blob,
        )
    )


def fetch_article(
    url: str,
    *,
    fetcher=http_get,
    sleep: Callable[[float], None] = time.sleep,
    host_last: dict[str, float] | None = None,
    host_interval: float = DEFAULT_HOST_INTERVAL,
) -> dict[str, Any]:
    """Fetch and clean one article. Returns a status row with text when ok."""
    host = host_of(url)
    stamp = host_last if host_last is not None else {}
    wait = host_interval - (time.time() - stamp.get(host, 0.0))
    if wait > 0:
        sleep(wait)
    stamp[host] = time.time()
    res = fetcher(url, 20.0)
    html = res.body
    final = res.final_url or url
    if res.status_code in (401, 403, 402, 429) or not html or (res.status_code or 0) >= 400:
        # Same Jina fallback the official-site registry uses for bot walls / SPA shells.
        jina = jina_get(url, timeout=25.0)
        if jina.body and len(jina.body.strip()) >= MIN_ARTICLE_CHARS and not jina.error:
            text = jina.body.strip()[:ARTICLE_CHAR_CAP]
            title_match = re.match(r"\s*Title:\s*(.+)", text)
            title = title_match.group(1).strip() if title_match else ""
            if _challenge_page(text, title):
                return {"url": url, "status": "blocked", "text": "", "title": title, "char_count": 0}
            if _paywallish(text):
                return {"url": url, "status": "paywall", "text": "", "title": title, "char_count": 0}
            return {
                "url": url,
                "status": "ok",
                "text": text,
                "title": title,
                "char_count": len(text),
                "final_url": jina.final_url or url,
            }
        if res.status_code in (401, 403, 402, 429):
            return {"url": url, "status": "blocked", "text": "", "title": "", "char_count": 0}
        return {"url": url, "status": "failed", "text": "", "title": "", "char_count": 0}
    title, text = _extract_article_text(html, final)
    if _challenge_page(text, title):
        return {"url": url, "status": "blocked", "text": "", "title": title, "char_count": 0}
    if _paywallish(text):
        return {"url": url, "status": "paywall", "text": "", "title": title, "char_count": 0}
    if len(text) < MIN_ARTICLE_CHARS:
        return {"url": url, "status": "too_short", "text": "", "title": title, "char_count": len(text)}
    clipped = text[:ARTICLE_CHAR_CAP]
    return {
        "url": url,
        "status": "ok",
        "text": clipped,
        "title": title,
        "char_count": len(clipped),
        "final_url": res.final_url or url,
    }


def articles_for_resort(
    *,
    name: str,
    state: str | None = None,
    country: str | None = None,
    winter_sports_id: str | None = None,
    conn: sqlite3.Connection | None = None,
    fetcher=http_get,
    limit: int = MAX_ARTICLES_PER_RESORT,
    ensure_index: bool = True,
    log: Callable[[str], None] | None = None,
) -> list[dict[str, Any]]:
    """Index (if stale), match, fetch, and store third-party articles for one resort."""
    emit = log or (lambda m: print(m, file=sys.stderr, flush=True))
    own = conn is None
    db = conn or connect()
    try:
        if ensure_index:
            index_all(db, fetcher=fetcher, log=emit)
            # TripAdvisor / forums have no sitemap we can read; discover pages per resort.
            for pub in PUBLICATIONS:
                if not pub.search_seeded:
                    continue
                try:
                    seeded = _search_seed_rows(pub, name=name, state=state, country=country)
                except Exception as exc:
                    emit(f"  publications: {pub.key} search seed failed ({exc})")
                    continue
                if seeded:
                    kept = _upsert_index_rows(pub, db, seeded, source_used=f"search:{name}")
                    emit(f"  publications: {pub.key} search-seeded {kept} urls for {name}")
        matches = match_articles(db, name=name, state=state, country=country, limit=limit)
        if not matches:
            emit(f"  publications: no matching articles for {name}")
            return []
        host_last: dict[str, float] = {}
        out: list[dict[str, Any]] = []
        for match in matches:
            cached = db.execute(
                "SELECT url, title, text, char_count, status, publication_key, lastmod FROM third_party_articles WHERE url = ?",
                (match["url"],),
            ).fetchone()
            if cached and cached["status"] == "ok" and cached["char_count"] >= MIN_ARTICLE_CHARS:
                row = dict(cached)
            else:
                fetched = fetch_article(match["url"], fetcher=fetcher, host_last=host_last)
                title = fetched.get("title") or match.get("title") or ""
                # Drop an article that never names the resort in body or title.
                blob = f"{title}\n{fetched.get('text') or ''}"
                if fetched["status"] == "ok" and not mentions_name(blob, name):
                    fetched = {**fetched, "status": "unrelated", "text": "", "char_count": 0}
                db.execute(
                    """INSERT INTO third_party_articles(
                         url, winter_sports_id, resort_name, publication_key, title, lastmod,
                         fetched_at, text, char_count, status)
                       VALUES(?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(url) DO UPDATE SET
                         winter_sports_id=excluded.winter_sports_id,
                         resort_name=excluded.resort_name,
                         title=excluded.title,
                         fetched_at=excluded.fetched_at,
                         text=excluded.text,
                         char_count=excluded.char_count,
                         status=excluded.status
                    """,
                    (
                        match["url"],
                        winter_sports_id or "",
                        name,
                        match["publication_key"],
                        title,
                        match.get("lastmod"),
                        now_iso(),
                        fetched.get("text") or "",
                        int(fetched.get("char_count") or 0),
                        fetched["status"],
                    ),
                )
                db.commit()
                row = {
                    "url": match["url"],
                    "title": title,
                    "text": fetched.get("text") or "",
                    "char_count": int(fetched.get("char_count") or 0),
                    "status": fetched["status"],
                    "publication_key": match["publication_key"],
                    "lastmod": match.get("lastmod"),
                }
            if row["status"] != "ok":
                emit(f"  publications: skip {match['url']} ({row['status']})")
                continue
            pub = _PUB_BY_HOST.get(host_of(match["url"])) or next(
                (p for p in PUBLICATIONS if p.key == row["publication_key"]), None
            )
            out.append(
                {
                    **row,
                    "publication_label": pub.label if pub else row["publication_key"],
                    "host": host_of(match["url"]),
                }
            )
            emit(f"  publications: {row['publication_key']} → {match['url'][:80]} ({row['char_count']} chars)")
        return out
    finally:
        if own:
            db.close()


def articles_as_snippets(
    articles: list[dict[str, Any]],
    *,
    id_start: int = 1,
) -> list[dict[str, Any]]:
    """Shape stored articles as research snippets the sticky/top-up pile already accepts."""
    out: list[dict[str, Any]] = []
    for i, art in enumerate(articles):
        label = art.get("publication_label") or art.get("publication_key") or "publication"
        title = art.get("title") or label
        text = str(art.get("text") or "").strip()
        if len(text) < MIN_ARTICLE_CHARS:
            continue
        # Label the source so the model (and humans reading checkpoints) can tell
        # secondary reporting from the resort's own site.
        headed = (
            f"### Secondary Source: 3rd-Party Ski Publications ({label})\n"
            f"{title}\n\n{text}"
        )
        out.append(
            {
                "id": f"P{id_start + i:04d}",
                "source": "publication",
                "title": f"{label}: {title}"[:180],
                "url": art["url"],
                "text": headed[:900],
                "body": headed,
                "fetched": True,
                "read_in_full": True,
                "publication_key": art.get("publication_key"),
                "relevance": {
                    "decision": "entity",
                    "reason": f"third-party ski publication ({label})",
                },
            }
        )
    return out


def gather_publication_snippets(
    *,
    name: str,
    state: str | None = None,
    country: str | None = None,
    winter_sports_id: str | None = None,
    limit: int = MAX_ARTICLES_PER_RESORT,
    ensure_index: bool = True,
    log: Callable[[str], None] | None = None,
) -> list[dict[str, Any]]:
    """One-call entry for the pipeline: index → match → fetch → snippet rows."""
    articles = articles_for_resort(
        name=name,
        state=state,
        country=country,
        winter_sports_id=winter_sports_id,
        limit=limit,
        ensure_index=ensure_index,
        log=log,
    )
    return articles_as_snippets(articles)
