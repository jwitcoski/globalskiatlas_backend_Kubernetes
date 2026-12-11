"""Filter-table tests. Run: python scripts/resort_copy/test_filters.py"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent.parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from resort_copy.filters import (  # noqa: E402
    extract_filters,
    filter_row,
    price_band,
    resort_passes,
    resort_price,
    resort_website,
    select_rows,
)


class FilterTests(unittest.TestCase):
    def test_snowtubing_rentals_and_instructors(self) -> None:
        notes = [
            {"topic": "other", "text": "The resort runs a snow tubing hill on weekends."},
            {"topic": "other", "text": "The rental shop rents skis and snowboards."},
            {"topic": "other", "text": "Ski instructors teach group lessons at the ski school."},
        ]
        flags = extract_filters(notes=notes)
        self.assertTrue(flags["snowtubing"]["value"])
        self.assertTrue(flags["ski_rentals"]["value"])
        self.assertTrue(flags["ski_instructors"]["value"])

    def test_snowmaking_and_waterpark_are_not_snowtubing(self) -> None:
        notes = [
            {
                "topic": "other",
                "text": (
                    "Camelback Mountain Resort usually opens in December with notable snowmaking "
                    "facilities on ski slopes, primarily relying on portable snow guns."
                ),
            },
            {
                "topic": "lodging",
                "text": "Aquatopia Indoor Waterpark has a virtual reality slide and a mountain coaster.",
            },
        ]
        flags = extract_filters(notes=notes)
        self.assertIsNone(flags["snowtubing"]["value"])

    def test_vacation_rental_is_not_a_ski_rental(self) -> None:
        notes = [{"topic": "lodging", "text": "Condo rentals and vacation rentals sit in the village."}]
        flags = extract_filters(notes=notes)
        self.assertIsNone(flags["ski_rentals"]["value"])

    def test_explicit_no_is_false_and_silence_is_unknown(self) -> None:
        notes = [{"topic": "other", "text": "There is no snow tubing at the area."}]
        flags = extract_filters(notes=notes)
        self.assertFalse(flags["snowtubing"]["value"])
        self.assertIsNone(flags["ski_instructors"]["value"])

    def test_key_point_yes_counts(self) -> None:
        flags = extract_filters(key_points={"ski_school": {"value": "yes"}})
        self.assertTrue(flags["ski_instructors"]["value"])
        flags = extract_filters(key_points={"ski_rentals": {"value": "yes"}})
        self.assertTrue(flags["ski_rentals"]["value"])

    def test_medium_large_infer_rentals_and_lessons_when_silent(self) -> None:
        # Corpus prior: medium/large resorts with evidence are ~100% true for
        # rentals and instructors, so silence at those tiers is a research
        # miss, not absence. Small hills keep null (some truly have neither).
        for tier in ("medium", "large"):
            row = filter_row(resort="Example Mountain", tier=tier, notes=[], snippets=[], key_points={})
            self.assertTrue(row["ski_rentals"], tier)
            self.assertTrue(row["ski_instructors"], tier)
            self.assertIn("inferred", row["evidence"]["ski_rentals"])
        small = filter_row(resort="Example Rope Tow", tier="small", notes=[], snippets=[], key_points={})
        self.assertIsNone(small["ski_rentals"])
        self.assertIsNone(small["ski_instructors"])

    def test_inference_never_overrides_explicit_no(self) -> None:
        notes = [{"topic": "other", "text": "There are no ski rentals at this small community hill."}]
        row = filter_row(resort="Community Hill", tier="large", notes=notes, snippets=[], key_points={})
        self.assertFalse(row["ski_rentals"])
        self.assertTrue(row["ski_instructors"])

    def test_snowmaking_prior_is_large_only(self) -> None:
        large = filter_row(resort="Big Mountain", tier="large", notes=[], snippets=[], key_points={})
        self.assertTrue(large["snowmaking"])
        self.assertIn("inferred", large["evidence"]["snowmaking"])
        for tier in ("medium", "small"):
            row = filter_row(resort="Somewhere", tier=tier, notes=[], snippets=[], key_points={})
            self.assertIsNone(row["snowmaking"], tier)
        notes = [{"topic": "other", "text": "There is no snowmaking at this resort."}]
        row = filter_row(resort="Natural Snow Only", tier="large", notes=notes, snippets=[], key_points={})
        self.assertFalse(row["snowmaking"])

    def test_no_terrain_park_prior(self) -> None:
        # Alta and Jackson Hole are large resorts with no terrain park, and
        # sources state presence but rarely absence -- a prior would invent
        # parks. Research-only column.
        row = filter_row(resort="No Park Resort", tier="large", notes=[], snippets=[], key_points={})
        self.assertIsNone(row["terrain_park"])

    def test_overnight_storage_is_not_night_skiing(self) -> None:
        # Regression: "Overnight ski storage is available" used to match the
        # night_skiing yes-regex ("night ski" inside "overnight ski").
        notes = [{"topic": "other", "text": "Overnight ski storage is available for guests."}]
        flags = extract_filters(notes=notes)
        self.assertIsNone(flags["night_skiing"]["value"])

    def test_broader_amenity_phrasing(self) -> None:
        notes = [
            {"topic": "other", "text": "Weekend nights offer skiing under the lights until 10pm."},
            {"topic": "other", "text": "The freestyle park hosts a slopestyle course."},
            {"topic": "other", "text": "All terrain is covered by artificial snow machines."},
            {"topic": "other", "text": "A babysitting service watches toddlers while parents ski."},
            {"topic": "other", "text": "Marked langlauf trails ring the base area."},
        ]
        flags = extract_filters(notes=notes)
        self.assertTrue(flags["night_skiing"]["value"])
        self.assertTrue(flags["terrain_park"]["value"])
        self.assertTrue(flags["snowmaking"]["value"])
        self.assertTrue(flags["childcare"]["value"])
        self.assertTrue(flags["nordic"]["value"])

    def test_missing_amenity_topics_priority_order(self) -> None:
        from resort_copy.filters import missing_amenity_topics

        topics = missing_amenity_topics(notes=[])
        self.assertEqual(
            topics,
            ["rentals", "ski_instructors", "terrain_park", "snowmaking", "night",
             "childcare", "nordic", "snowtubing", "glacier"],
        )
        notes = [{"topic": "other", "text": "The rental shop rents skis."}]
        self.assertNotIn("rentals", missing_amenity_topics(notes=notes))

    def test_select_requires_true(self) -> None:
        rows = [
            {"resort": "A", "snowtubing": True, "ski_rentals": True, "ski_instructors": False},
            {"resort": "B", "snowtubing": True, "ski_rentals": None, "ski_instructors": True},
            {"resort": "C", "snowtubing": None, "ski_rentals": True, "ski_instructors": True},
        ]
        both = select_rows(rows, ["snowtubing", "ski_rentals"], match_all=True)
        self.assertEqual([row["resort"] for row in both], ["A"])
        either = select_rows(rows, ["snowtubing", "ski_instructors"], match_all=False)
        self.assertEqual([row["resort"] for row in either], ["A", "B", "C"])

    def test_price_bands_and_passes(self) -> None:
        self.assertEqual(price_band(50), "$")
        self.assertEqual(price_band(100), "$$")
        self.assertEqual(price_band(200), "$$$")
        self.assertEqual(price_band(201), "$$$$")
        band, _shown = resort_price(key_points={"lift_ticket": {"value": "$34.00 CAD (day)"}})
        self.assertEqual(band, "$")
        band, _shown = resort_price(key_points={"lift_ticket": {"value": "€265 for a 6-day adult pass"}})
        self.assertEqual(band, "$")
        band, _shown = resort_price(key_points={"lift_ticket": {"value": "Adult day price: NZD $149"}})
        self.assertEqual(band, "$$")
        band, _shown = resort_price(key_points={"lift_ticket": {"value": "A Mountain Access Card costs $6"}})
        self.assertIsNone(band)
        passes = resort_passes(
            {"pass_products": [{"value": "Epic Pass"}, {"value": "Ikon Pass"}, {"value": "Mountain Collective"}]}
        )
        self.assertEqual(passes, [])
        official = resort_passes(
            {
                "website": {"value": "https://killington.com/"},
                "pass_products": [
                    {"value": "Ikon", "sources": ["https://killington.com/lift-tickets"]},
                    {"value": "Indy", "sources": ["https://www.indyskipass.com/our-resorts"]},
                    {"value": "Mountain Collective", "sources": ["https://mtninfo.com/passes/"]},
                ],
            }
        )
        self.assertEqual(official, ["Ikon"])
        row = filter_row(
            resort="Killington",
            key_points={
                "website": {"value": "https://killington.com/"},
                "pass_products": [
                    {"value": "Ikon", "sources": ["https://killington.com/lift-tickets"]},
                    {"value": "Indy", "sources": ["https://www.indyskipass.com/our-resorts"]},
                ],
            },
        )
        self.assertIs(row["ikon"], True)
        self.assertIsNone(row["epic"])
        self.assertIsNone(row["indy"])
        self.assertEqual(row["passes"], ["Ikon"])
        self.assertEqual(resort_passes({"pass_affiliation": {"value": "Nord Pass"}}), [])
        self.assertEqual(resort_passes({"pass_affiliation": {"value": "Local area pass: Not found in search results."}}), [])
        unknown = filter_row(
            resort="Nordic",
            key_points={
                "website": {"value": "https://nordic.com/"},
                "pass_products": [
                    {"value": "Nord Pass", "sources": ["https://nordic.com/tickets"]},
                    {"value": "Ikon", "sources": ["https://zrankings.com/passes"]},
                ],
            },
        )
        self.assertEqual(unknown["other_passes"], ["Nord Pass"])
        self.assertIsNone(unknown["ikon"])
        self.assertEqual(
            resort_website({"website": {"value": "https://www.fallscreek.com.au/winter"}}),
            "https://www.fallscreek.com.au/winter",
        )

    def test_source_is_official_only_on_the_resort_host(self) -> None:
        snippets = [
            {"id": "D1", "url": "https://skibeneoin.com/tickets", "title": "Tickets"},
            {"id": "D2", "url": "https://www.liftopia.com/ben-eoin", "title": "Ben Eoin tickets"},
        ]
        row = filter_row(
            resort="Ben Eoin",
            notes=[
                {"topic": "other", "text": "The rental shop rents skis.", "snippet_ids": ["D1"]},
                {"topic": "price", "text": "Adult day ticket is $34.00 CAD.", "snippet_ids": ["D2"]},
            ],
            snippets=snippets,
            key_points={"website": {"value": "https://skibeneoin.com/", "sources": ["https://skibeneoin.com/"]}},
        )
        self.assertEqual(row["sources"]["ski_rentals"]["kind"], "official")
        self.assertEqual(row["sources"]["ski_rentals"]["url"], "https://skibeneoin.com/tickets")
        self.assertEqual(row["sources"]["price_band"]["kind"], "third_party")
        self.assertIn("liftopia.com", row["sources"]["price_band"]["url"])
        self.assertEqual(row["sources"]["website"]["kind"], "official")


class ExtraPassTests(unittest.TestCase):
    def setUp(self) -> None:
        import os
        import tempfile

        from resort_copy.pass_chips import reload_catalog

        self._tmp = tempfile.TemporaryDirectory()
        self._extra = Path(self._tmp.name) / "extra_passes.json"
        self._old = os.environ.get("PASS_CHIPS_EXTRA")
        os.environ["PASS_CHIPS_EXTRA"] = str(self._extra)
        reload_catalog()

    def tearDown(self) -> None:
        import os

        from resort_copy.pass_chips import reload_catalog

        if self._old is None:
            os.environ.pop("PASS_CHIPS_EXTRA", None)
        else:
            os.environ["PASS_CHIPS_EXTRA"] = self._old
        reload_catalog()
        self._tmp.cleanup()

    def test_add_pa_pass_chip(self) -> None:
        from resort_copy.filters import filter_row
        from resort_copy.pass_chips import PASS_COLUMNS, add_pass

        chip = add_pass("PA Pass")
        self.assertEqual(chip.key, "pa_pass")
        self.assertIn("pa_pass", PASS_COLUMNS)
        row = filter_row(
            resort="Camelback",
            key_points={
                "website": {"value": "https://camelback.com/"},
                "pass_products": [
                    {"value": "PA Pass", "sources": ["https://camelback.com/tickets"]},
                ],
            },
        )
        self.assertIs(row["pa_pass"], True)
        self.assertEqual(row["passes"], ["PA Pass"])


if __name__ == "__main__":
    unittest.main()
