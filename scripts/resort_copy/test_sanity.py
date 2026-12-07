"""Grounded geo/pass sanity. python scripts/resort_copy/test_sanity.py"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest import mock

_SCRIPTS = Path(__file__).resolve().parent.parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from resort_copy.filters import is_program_or_race_price, parse_native_day_price, profile_source_allowed  # noqa: E402
from resort_copy.sanity import (  # noqa: E402
    apply_grounded_sanity,
    geo_conflicts,
    grounded_critique,
    ground_truth_card,
    scrub_notes,
)


class SanityTests(unittest.TestCase):
    def test_lake_erie_rejected_for_vermont(self) -> None:
        card = ground_truth_card(name="Cochran's", state="Vermont", country="United States of America")
        reasons = geo_conflicts("Drive 20 miles from Lake Erie", card)
        self.assertTrue(reasons)
        self.assertTrue(any("Lake Erie" in r or "lake erie" in r.lower() for r in reasons))

    def test_wrong_state_location_flagged(self) -> None:
        card = ground_truth_card(name="Gunstock", state="New Hampshire", country="United States of America")
        reasons = geo_conflicts("The area is located in Vermont near the Mad River Valley.", card)
        self.assertTrue(any("Vermont" in r for r in reasons))

    def test_killington_boilerplate_dropped(self) -> None:
        card = ground_truth_card(name="Middlebury College Snow Bowl", state="Vermont")
        notes = [
            {
                "topic": "owner",
                "text": "Killington but operates as a separate resort, however, with a Killington lift tic",
            },
            {"topic": "access", "text": "The base sits on Vermont Route 125."},
        ]
        kept, dropped = scrub_notes(notes, card)
        self.assertEqual(len(kept), 1)
        self.assertIn("Route 125", kept[0]["text"])
        self.assertTrue(dropped)

    def test_false_indy_scrubbed_when_roster_is_epic(self) -> None:
        with mock.patch("resort_copy.sanity.overlay_pass_labels", return_value=["Epic"]):
            notes = [
                {"topic": "pass", "text": "This resort is on the Indy pass."},
                {"topic": "scene", "text": "The base lodge faces the beginner slope."},
            ]
            key_points = {
                "owner": {
                    "value": "Killington but operates as a separate resort, however, with a Killington lift tic"
                },
                "drive": {"value": "20 miles from Lake Erie"},
                "pass_affiliation": {"value": "Indy"},
            }
            cleaned, points, report = apply_grounded_sanity(
                notes=notes,
                key_points=key_points,
                name="Okemo Mountain",
                state="Vermont",
                country="United States of America",
                winter_sports_id="1236284348",
            )
            self.assertEqual(len(cleaned), 1)
            self.assertIn("beginner", cleaned[0]["text"])
            self.assertNotIn("owner", points)
            self.assertNotIn("drive", points)
            self.assertEqual(points["pass_affiliation"]["value"], "Epic")
            self.assertTrue(report["dropped_notes"] or report["dropped_fields"])

    def test_draft_critique_flags_lake_erie(self) -> None:
        card = ground_truth_card(name="Stowe", state="Vermont", country="United States of America")
        critique = grounded_critique(
            "Stowe suits families. Drive 20 miles from Lake Erie to the base.",
            card,
        )
        self.assertTrue(critique["fixes"])
        self.assertTrue(any("Lake Erie" in s for s in critique["unsupported"]))

    def test_racer_price_is_not_a_day_ticket(self) -> None:
        text = "Season passes: $125 per racer | $75 for season pass holders"
        self.assertTrue(is_program_or_race_price(text))
        self.assertIsNone(parse_native_day_price(text))

    def test_owner_source_allowlist(self) -> None:
        self.assertFalse(
            profile_source_allowed(
                ["https://www.skicentral.com/vermont.html"],
                official_host="okemo.com",
            )
        )
        self.assertTrue(
            profile_source_allowed(
                ["https://en.wikipedia.org/wiki/Okemo_Mountain"],
                official_host="okemo.com",
            )
        )
        self.assertTrue(
            profile_source_allowed(
                ["https://www.okemo.com/about"],
                official_host="okemo.com",
            )
        )

    def test_third_party_owner_scrubbed(self) -> None:
        key_points = {
            "owner": {
                "value": "Charles Beauregard & Sons of Marlborough",
                "sources": ["https://www.newenglandskihistory.com/NewHampshire/granitegorge.php"],
            },
            "website": {"value": "https://www.granitegorge.com/", "sources": ["https://www.granitegorge.com/"]},
        }
        cleaned, points, report = apply_grounded_sanity(
            notes=[],
            key_points=key_points,
            name="Granite Gorge Ski Area",
            state="New Hampshire",
            country="United States of America",
            winter_sports_id="450395267",
            official_host="granitegorge.com",
        )
        self.assertNotIn("owner", points)
        self.assertTrue(report["dropped_fields"])

    def test_racer_note_clears_stale_price_band_on_publish(self) -> None:
        from resort_copy.sanity import scrub_publish_row

        row = scrub_publish_row(
            {
                "resort_label": "Granite Gorge Ski Area, New Hampshire, United States of America",
                "winterSportsId": "450395267",
                "pageId": "granite-gorge-ski-area-new-hampshire",
                "status": "complete",
                "notes": [
                    {
                        "topic": "price",
                        "text": "Season passes: $125 per racer | $75 for season pass holders",
                    }
                ],
                "key_points": {
                    "website": {
                        "value": "https://granitegorge.com/",
                        "sources": ["https://granitegorge.com/"],
                    }
                },
                "snippets": [],
            }
        )
        self.assertIsNone((row.get("filters") or {}).get("price_band"))
        self.assertIn("price_band", row.get("_clear_fields") or [])
        self.assertIn("season_pass_raw", row.get("_clear_fields") or [])


if __name__ == "__main__":
    unittest.main()
