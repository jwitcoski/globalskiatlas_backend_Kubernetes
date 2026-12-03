"""Unit tests for the ski-publication indexer.

Run: python scripts/resort_copy/test_publications.py
"""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent.parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from resort_copy.publications import (  # noqa: E402
    PUBLICATIONS,
    _reject_url,
    articles_as_snippets,
    articles_for_resort,
    connect,
    index_publication,
    match_articles,
)
from resort_copy.sources import HttpResult  # noqa: E402

SITEMAP = """<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"
        xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">
  <url>
    <loc>https://snowbrains.com/stowe-mountain-resort-opens-early/</loc>
    <lastmod>2025-11-20</lastmod>
    <news:news><news:title>Stowe Mountain Resort Opens Early</news:title></news:news>
  </url>
  <url>
    <loc>https://snowbrains.com/gear/best-ski-boots-2025/</loc>
    <lastmod>2025-10-01</lastmod>
  </url>
  <url>
    <loc>https://snowbrains.com/alta-utah-record-snowfall/</loc>
    <lastmod>2025-12-01</lastmod>
    <news:news><news:title>Alta Utah Record Snowfall</news:title></news:news>
  </url>
  <url>
    <loc>https://snowbrains.com/mad-river-glen-single-chair/</loc>
    <lastmod>2025-09-15</lastmod>
    <news:news><news:title>Mad River Glen Keeps Its Single Chair</news:title></news:news>
  </url>
</urlset>
"""

ARTICLE_HTML = """<!DOCTYPE html><html><head><title>Stowe Mountain Resort Opens Early</title></head>
<body><article><h1>Stowe Mountain Resort Opens Early</h1>
<p>Stowe Mountain Resort in Vermont opened its season on November 15 after a cold snap
and early snowmaking. Epic Pass holders skied the Mansfield trails on opening day.
Ownership confirmed a new high-speed quad will replace the aging double next summer.</p>
<p>Night skiing remains limited to the Spruce Peak side this season.</p>
</article></body></html>
"""

GEAR_HTML = """<!DOCTYPE html><html><head><title>Best Boots</title></head>
<body><p>Boot review content about plastic and liners for the coming season.</p></body></html>
"""


def _fetcher(pages: dict[str, str]):
    def fetch(url: str, timeout: float = 15.0) -> HttpResult:
        body = pages.get(url)
        if body is None:
            return HttpResult(404, "text/html", "", url, "missing")
        ctype = "application/xml" if "sitemap" in url or body.lstrip().startswith("<?xml") else "text/html"
        return HttpResult(200, ctype, body, url, "")

    return fetch


class PublicationsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "pub.sqlite"
        self.conn = connect(self.db_path)
        self.pub = next(p for p in PUBLICATIONS if p.key == "snowbrains")

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    def test_catalog_includes_new_sources(self) -> None:
        keys = {p.key for p in PUBLICATIONS}
        for key in (
            "liftblog", "unofficial", "nesh", "planetski", "inthesnow", "welove2ski",
            "skicanada", "skiracing", "teton", "tripadvisor", "newschoolers",
        ):
            self.assertIn(key, keys)
        self.assertTrue(next(p for p in PUBLICATIONS if p.key == "tripadvisor").search_seeded)
        self.assertTrue(next(p for p in PUBLICATIONS if p.key == "nesh").directory_index)

    def test_rejects_gear_slugs(self) -> None:
        self.assertEqual(_reject_url("https://powder.com/gear/boots/", next(p for p in PUBLICATIONS if p.key == "powder")), "site_exclude")
        self.assertEqual(_reject_url("https://snowbrains.com/gift-guide-2025/", self.pub), "negative_slug")
        self.assertIsNone(_reject_url("https://snowbrains.com/stowe-mountain-resort-opens-early/", self.pub))
        self.assertEqual(
            _reject_url("https://www.tripadvisor.com/Hotel_Review-g123-d456", next(p for p in PUBLICATIONS if p.key == "tripadvisor")),
            "site_exclude",
        )

    def test_index_and_match(self) -> None:
        pages = {"https://snowbrains.com/sitemap_index.xml": SITEMAP}
        # Force the sitemap path the catalog lists first for snowbrains.
        pub = self.pub
        n = index_publication(
            pub,
            self.conn,
            fetcher=_fetcher({pub.index_urls[0]: SITEMAP, **pages}),
            force=True,
            log=lambda m: None,
        )
        self.assertGreaterEqual(n, 2)
        rejected = self.conn.execute(
            "SELECT url FROM publication_urls WHERE rejected = 1"
        ).fetchall()
        self.assertTrue(any("gear" in r["url"] for r in rejected))

        stowe = match_articles(self.conn, name="Stowe Mountain Resort", state="Vermont", limit=3)
        self.assertTrue(any("stowe" in r["url"] for r in stowe))

        # Short name needs place context.
        alta_ok = match_articles(self.conn, name="Alta", state="Utah", limit=3)
        self.assertTrue(any("alta" in r["url"] for r in alta_ok))
        alta_bad = match_articles(self.conn, name="Alta", state="Colorado", limit=3)
        self.assertEqual(alta_bad, [])

        mrg = match_articles(self.conn, name="Mad River Glen", state="Vermont", limit=3)
        self.assertTrue(any("mad-river-glen" in r["url"] for r in mrg))

    def test_fetch_and_snippet_shape(self) -> None:
        article_url = "https://snowbrains.com/stowe-mountain-resort-opens-early/"
        pages = {
            self.pub.index_urls[0]: SITEMAP,
            article_url: ARTICLE_HTML,
            "https://snowbrains.com/gear/best-ski-boots-2025/": GEAR_HTML,
        }
        index_publication(self.pub, self.conn, fetcher=_fetcher(pages), force=True, log=lambda m: None)
        arts = articles_for_resort(
            name="Stowe Mountain Resort",
            state="Vermont",
            winter_sports_id="1",
            conn=self.conn,
            fetcher=_fetcher(pages),
            ensure_index=False,
            log=lambda m: None,
        )
        self.assertEqual(len(arts), 1)
        self.assertIn("Epic Pass", arts[0]["text"])
        snips = articles_as_snippets(arts)
        self.assertEqual(snips[0]["source"], "publication")
        self.assertTrue(snips[0]["body"].startswith("### Secondary Source:"))
        self.assertEqual(snips[0]["relevance"]["decision"], "entity")
        # Stored under the resort id for resumability.
        row = self.conn.execute(
            "SELECT winter_sports_id, status FROM third_party_articles WHERE url = ?", (article_url,)
        ).fetchone()
        self.assertEqual(row["winter_sports_id"], "1")
        self.assertEqual(row["status"], "ok")


if __name__ == "__main__":
    unittest.main()
