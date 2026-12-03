"""Research-yield tests: trusted seeds, deterministic mining, roster pass facts, near-miss top-up.

Run: python scripts/resort_copy/test_research_yield.py
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent.parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from resort_copy import notes as notes_mod  # noqa: E402
from resort_copy import research  # noqa: E402
from resort_copy.config import write_char_floor_for, write_floor_for  # noqa: E402
from resort_copy.entity import (  # noqa: E402
    lookup_official_alias,
    preferred_official_host,
    resolve_entity,
    seed_host_overlaps,
    weak_official_host,
)
from resort_copy.evidence import FactStore, validate_fact  # noqa: E402
from resort_copy.fact_mine import mine_facts  # noqa: E402
from resort_copy.pipeline import _near_miss  # noqa: E402
from resort_copy.research import _fallback_search_queries  # noqa: E402
from resort_copy.sources import Budgets, HttpResult, SourceRegistry, is_search_junk_url  # noqa: E402

SHELL_HOME = """<html><head><title>Book Now | Winter Deals</title></head><body>
<div>Accept cookies. Sign up for our newsletter. Buy today and save.</div>
<a href="/about">About</a><a href="/the-mountain">The Mountain</a></body></html>"""
ABOUT = """<html><head><title>About Stowe Mountain Resort</title></head><body>
<p>Stowe Mountain Resort in Stowe, Vermont offers skiing and snowboarding on Mount Mansfield.</p>
<p>Summit elevation: 3,719 ft. Vertical drop: 2,360 ft. 116 trails and 12 lifts across 485 skiable acres.</p>
<p>Opening day is scheduled for November 22, 2025.</p>
<p>Adult lift tickets start at $129 and peak at $219 on holidays. Season passes start at $999.</p>
<p>Stowe is on the Epic Pass.</p>
<p>Snow report: 14 of 116 trails open today, 3 lifts open.</p>
</body></html>"""
ACADEMY_HOME = """<html><head><title>Massanutten Military Academy</title></head><body>
<p>Massanutten Military Academy is a boarding school in Woodstock, Virginia. Admissions open for cadets.</p></body></html>"""


def _fetcher(pages: dict[str, str]):
    def fetch(url: str, timeout: float) -> HttpResult:
        if url.endswith("robots.txt"):
            return HttpResult(404, "", "", url, "")
        body = pages.get(url)
        if body is None:
            return HttpResult(404, "text/html", "", url, "not found")
        return HttpResult(200, "text/html", body, url, "")

    return fetch


def _registry(pages: dict[str, str], entity_id: str = "test") -> SourceRegistry:
    return SourceRegistry(entity_id=entity_id, budgets=Budgets(), fetcher=_fetcher(pages), log=lambda m: None, sleep=lambda s: None)


def _no_search(query: str, n: int) -> list[dict[str, str]]:
    return []


class TrustedSeedTests(unittest.TestCase):
    def test_host_overlap(self) -> None:
        self.assertTrue(seed_host_overlaps("Stowe Mountain Resort", "stowe.com"))
        self.assertTrue(seed_host_overlaps("Mount Snow", "mountsnow.com"))
        self.assertTrue(seed_host_overlaps("Jay Peak", "jaypeakresort.com"))
        self.assertFalse(seed_host_overlaps("Loveland Ski Area", "karlkelman.com"))

    def test_shell_home_page_verified_from_about(self) -> None:
        reg = _registry({"https://stowe.com/": SHELL_HOME, "https://stowe.com/about": ABOUT})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        self.assertEqual(ent.official_domain, "stowe.com")
        self.assertTrue(any("seeded_trusted" in n for n in ent.resolution_notes), ent.resolution_notes)
        about = reg.get(ent.official_source_id or "")
        self.assertEqual(about["url"], "https://stowe.com/about")
        self.assertEqual(about["relevance"]["decision"], "official")

    def test_shell_home_without_section_pages_still_trusted_when_site_mentions_skiing(self) -> None:
        home = SHELL_HOME.replace("Buy today", "Buy your ski pass today")
        reg = _registry({"https://stowe.com/": home})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        self.assertEqual(ent.official_domain, "stowe.com")
        self.assertTrue(any("host name overlap" in n for n in ent.resolution_notes), ent.resolution_notes)

    def test_bot_wall_seed_keeps_domain_without_evidence(self) -> None:
        wall = "<html><body><p>The system cannot process your request. We apologize for any inconvenience. Please reference the following support ID: 18.4d0c.</p></body></html>"
        reg = _registry({"https://stowe.com/": wall})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        self.assertEqual(ent.official_domain, "stowe.com")
        self.assertIsNone(ent.official_source_id)
        self.assertEqual(reg.sources["S0001"]["fetch_status"], "blocked")

    def test_namesake_host_rejected(self) -> None:
        reg = _registry({"https://massanutten.edu/": ACADEMY_HOME})
        ent = resolve_entity("Massanutten", "Virginia", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://massanutten.edu/")
        self.assertIsNone(ent.official_domain)
        self.assertTrue(any("namesake" in n for n in ent.resolution_notes), ent.resolution_notes)

    def test_unrelated_host_rejected(self) -> None:
        reg = _registry({"https://karlkelman.com/": ABOUT})
        ent = resolve_entity("Loveland Ski Area", "Colorado", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://karlkelman.com/")
        self.assertIsNone(ent.official_domain)

    def test_weak_hosts_rejected_and_estore_rewritten(self) -> None:
        self.assertTrue(weak_official_host("estore.gunstock.com"))
        self.assertTrue(weak_official_host("killingtontown.com"))
        self.assertFalse(weak_official_host("gunstock.com"))
        self.assertEqual(preferred_official_host("estore.gunstock.com", "Gunstock Recreation Area"), "gunstock.com")
        self.assertIsNone(preferred_official_host("killingtontown.com", "Killington Resort"))

    def test_failed_homepage_recovers_via_lift_tickets_path(self) -> None:
        tickets = """<html><head><title>Gunstock Lift Tickets</title></head><body>
        <p>Gunstock Recreation Area in Gilford, New Hampshire offers skiing and snowboarding.</p>
        <p>Buy lift tickets online for the mountain.</p></body></html>"""

        def fetch(url: str, timeout: float) -> HttpResult:
            if url.endswith("robots.txt"):
                return HttpResult(404, "", "", url, "")
            if url.rstrip("/") == "https://gunstock.com":
                return HttpResult(None, "", "", url, "RemoteDisconnected")
            if url == "https://gunstock.com/lift-tickets":
                return HttpResult(200, "text/html", tickets, url, "")
            return HttpResult(404, "text/html", "", url, "not found")

        reg = SourceRegistry(entity_id="gunstock", budgets=Budgets(), fetcher=fetch, log=lambda m: None, sleep=lambda s: None)
        ent = resolve_entity(
            "Gunstock Recreation Area", "New Hampshire", "United States of America",
            search=_no_search, registry=reg, seed_official_url="https://gunstock.com/",
        )
        self.assertEqual(ent.official_domain, "gunstock.com")
        self.assertTrue(any("lift-tickets" in n or "recovered" in n for n in ent.resolution_notes), ent.resolution_notes)

    def test_curated_alias_for_jack_frost(self) -> None:
        self.assertEqual(lookup_official_alias("Jack Frost Mountain Resort", "Pennsylvania"), "jfbb.com")
        about = """<html><head><title>Jack Frost Mountain</title></head><body>
        <p>Jack Frost Mountain Resort in Pennsylvania offers skiing and snowboarding on twin mountains.</p>
        </body></html>"""
        reg = _registry({"https://jfbb.com/": about, "https://jfbb.com/about": about})
        ent = resolve_entity(
            "Jack Frost Mountain Resort", "Pennsylvania", "United States of America",
            search=_no_search, registry=reg, seed_official_url=None,
        )
        self.assertEqual(ent.official_domain, "jfbb.com")
        self.assertTrue(any("alias" in n for n in ent.resolution_notes), ent.resolution_notes)

    def test_search_junk_filtered(self) -> None:
        self.assertTrue(is_search_junk_url("https://www.google.com/"))
        self.assertTrue(is_search_junk_url("https://colab.research.google.com/drive/abc"))
        self.assertTrue(is_search_junk_url("https://coolconversion.com/math/factorial/What-is-the-factorial-of_5_"))
        self.assertFalse(is_search_junk_url("https://www.skimag.com/attitash"))
        reg = _registry({})
        rows = reg.record_search(
            "Attitash",
            [
                {"url": "https://www.google.com/", "title": "Google", "snippet": "search"},
                {"url": "https://attitash.com/", "title": "Attitash", "snippet": "ski resort"},
            ],
            topic="entity",
            round_index=0,
        )
        self.assertEqual([r["url"] for r in rows], ["https://attitash.com/"])

    def test_fallback_queries_for_nh_and_pa(self) -> None:
        nh = resolve_entity("Attitash", "New Hampshire", "United States of America", search=_no_search, registry=_registry({}))
        qs = _fallback_search_queries(nh)
        self.assertTrue(any("onthesnow.com" in q for q in qs))
        self.assertTrue(any("newenglandskihistory.com" in q for q in qs))
        self.assertTrue(any("skinh.com" in q for q in qs))
        pa = resolve_entity("Camelback", "Pennsylvania", "United States of America", search=_no_search, registry=_registry({}))
        pqs = _fallback_search_queries(pa)
        self.assertTrue(any("skipa.com" in q for q in pqs))


class MiningTests(unittest.TestCase):
    def _mined(self):
        reg = _registry({"https://stowe.com/": SHELL_HOME, "https://stowe.com/about": ABOUT})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        research._assess_all(ent, reg)
        store = FactStore(reg, ent)
        mine_facts(ent, reg, store, lambda m: None)
        return reg, ent, store

    def test_numbers_prices_passes_and_dates(self) -> None:
        reg, ent, store = self._mined()
        values = {k: f["value"] for k, f in store.facts.items()}
        self.assertEqual(values["summit_elevation"], "3,719 ft")
        self.assertEqual(values["vertical_drop"], "2,360 ft")
        self.assertEqual(values["trail_count"], "116")
        self.assertEqual(values["lift_count"], "12")
        self.assertEqual(values["skiable_acres"], "485 acres")
        self.assertEqual(values["ticket_price_band"], "$129–$219")
        self.assertEqual(values["passes_named_on_site"], ["Epic"])
        self.assertIn("November 22, 2025", values["season_dates"])
        for fact in store.facts.values():
            self.assertEqual(validate_fact(fact, reg), [], fact["topic"])

    def test_snow_report_rows_do_not_set_counts(self) -> None:
        reg = _registry({"https://stowe.com/": ABOUT.replace("116 trails and 12 lifts across 485 skiable acres.", "")})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        research._assess_all(ent, reg)
        store = FactStore(reg, ent)
        mine_facts(ent, reg, store, lambda m: None)
        self.assertNotIn("trail_count", store.facts)
        self.assertNotIn("lift_count", store.facts)

    def test_mined_facts_become_distinct_notes(self) -> None:
        reg, ent, store = self._mined()
        notes = research.ResearchResult(ent, reg, store).to_notes()
        texts = [n["text"] for n in notes]
        self.assertGreaterEqual(len(notes), 8)
        self.assertEqual(len(set(texts)), len(texts))
        self.assertTrue(all(n["snippet_ids"] for n in notes))
        price = next(n for n in notes if n["fact_topic"] == "ticket_price_band")
        self.assertEqual(price["topic"], "price")
        self.assertIn("$129", price["text"])


class RosterPassTests(unittest.TestCase):
    def test_roster_membership_is_a_validated_counting_note(self) -> None:
        reg = _registry({"https://stowe.com/": ABOUT})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        store = FactStore(reg, ent)
        ok = research._roster_pass_fact(
            ent, reg, store, ["Epic"], {},
            {"Epic": {"listed_name": "Stowe", "list_url": "https://www.epicpass.com/regions/us/northeast.aspx"}},
        )
        self.assertTrue(ok)
        fact = store.facts["multi_mountain_pass"]
        self.assertEqual(fact["value"], ["Epic"])
        self.assertEqual(validate_fact(fact, reg), [])
        result = research.ResearchResult(ent, reg, store)
        self.assertEqual(result.verified_count(), 1)
        pass_notes = [n for n in result.to_notes() if n["topic"] == "pass"]
        self.assertEqual(len(pass_notes), 1)
        self.assertEqual(result.to_key_points()["pass_products"][0]["value"], "Epic")
        # Derived roster rows never reach the on-disk registry cache.
        self.assertTrue(reg.sources[fact["source_ids"][0]].get("derived"))

    def test_fetched_provider_page_preferred_over_roster_row(self) -> None:
        provider = "<html><head><title>Ikon destinations</title></head><body><p>Stowe Mountain Resort, Vermont: unlimited access.</p></body></html>"
        reg = _registry({"https://stowe.com/": ABOUT, "https://www.ikonpass.com/en/destinations/stowe": provider})
        ent = resolve_entity("Stowe Mountain Resort", "Vermont", "United States of America",
                             search=_no_search, registry=reg, seed_official_url="https://stowe.com/")
        rec = reg.fetch("https://www.ikonpass.com/en/destinations/stowe", reason="pass_seed_provider", topic="multi_mountain_pass")
        research._assess_all(ent, reg)
        store = FactStore(reg, ent)
        ok = research._roster_pass_fact(ent, reg, store, ["Ikon"], {"Ikon": [rec]}, {"Ikon": {"listed_name": "Stowe"}})
        self.assertTrue(ok)
        fact = store.facts["multi_mountain_pass"]
        self.assertEqual(fact["source_ids"], [rec["source_id"]])
        self.assertIn("Stowe Mountain Resort", fact["evidence_quotes"][0])

    def test_membership_urls_prefer_resort_specific(self) -> None:
        urls = research._membership_urls({
            "url": "https://www.ikonpass.com/en/opening-closing-dates",
            "listed_url": "https://www.ikonpass.com/en/destinations/stowe",
            "list_url": "https://www.ikonpass.com/en/our-resorts",
        })
        self.assertEqual(urls[0], "https://www.ikonpass.com/en/destinations/stowe")
        self.assertEqual(urls[-1], "https://www.ikonpass.com/en/our-resorts")


class NearMissTests(unittest.TestCase):
    def _notes(self, count: int, chars_each: int) -> list[dict[str, str]]:
        return [{"topic": "scene", "text": f"Fact number {i} about the hill " + ("x" * chars_each)} for i in range(count)]

    def test_near_miss_triggers_within_three_notes(self) -> None:
        floor = write_floor_for("medium")
        notes = self._notes(floor - 2, 60)
        self.assertTrue(_near_miss(notes, "medium"))
        self.assertFalse(_near_miss(self._notes(floor - 6, 60), "medium"))

    def test_near_miss_triggers_within_char_ratio(self) -> None:
        char_floor = write_char_floor_for("medium")
        floor = write_floor_for("medium")
        per = int(char_floor * 0.9 / 4)
        self.assertTrue(_near_miss(self._notes(4, per), "medium"))
        self.assertFalse(_near_miss(self._notes(4, int(char_floor * 0.5 / 4)), "medium"))
        self.assertFalse(_near_miss(self._notes(floor, int(char_floor * 1.1 / floor) + 60), "medium"))

    def test_model_abort_skips_remaining_windows(self) -> None:
        calls: list[int] = []

        def fake_call(**kwargs):
            calls.append(1)
            raise RuntimeError("Ollama 500: prediction aborted, token repeat limit reached")

        original = notes_mod._chat_json
        notes_mod._chat_json = fake_call
        try:
            stats: dict = {}
            page = {"url": "https://example.com/p", "title": "p", "body": "word " * 4000}
            facts = notes_mod.read_page_facts(
                page, resort_label="X", name="X", base_url="http://localhost", model="m",
                num_ctx=1024, timeout=1.0, stats=stats,
            )
        finally:
            notes_mod._chat_json = original
        self.assertEqual(facts, [])
        self.assertEqual(len(calls), 1)
        self.assertTrue(stats["aborted"])
        self.assertEqual(stats["windows_read"], 1)


if __name__ == "__main__":
    unittest.main()
