"""Grounded geo/pass sanity. python scripts/resort_copy/test_sanity.py"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest import mock

_SCRIPTS = Path(__file__).resolve().parent.parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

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


if __name__ == "__main__":
    unittest.main()
