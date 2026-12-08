"""Guards that keep medium and large copy to what NOTES support."""
from __future__ import annotations

import re
from typing import Any

from . import bedrock

from .config import (
    _tier_key,
)
from .notes import (
    _content_words,
)


_GROUNDING_RULE = (
    "Every proper name, year, distance, and amenity must come from NOTES. "
    "Paraphrase and compress. Do not restack a note's clauses in order. "
    "Connective tissue is allowed when it only relates two NOTES facts (why the drive matters, who the year is for). "
    "Do not invent trail names, lifts, restaurants, events, or amenities. "
    "Do not write brochure mood (cozy, nestled, powder days, how it feels). "
    "A shorter page is correct. Do not pad with leftover NOTES to hit a character count. "
    "Catalog leftover (rates, deals, phones, amenity dimensions) stays unused. "
)


_ATMOSPHERE = re.compile(
    r"\b(?:fire(?:place|side)?|crackling|cozy|cosy|comfy|comfortable|hot (?:cocoa|chocolate)|cocoa|"
    r"snow-?(?:covered|capped|dusted)|snowy|blanket of snow|fresh powder|powder days?|crisp|"
    r"winter wonderland|breathtaking|stunning|picturesque|scenic|charming|magical|unforgettable|"
    r"memories|adventure awaits|whether you(?:'re| are)|perfect (?:for|spot|place|getaway)|"
    r"après|apres|warm up|sipping|bustling|vibrant|thrill-?seekers?|"
    r"leave you|sense of|atmosphere|ambiance|ambience)\b",
    re.IGNORECASE,
)


def _strip_ungrounded(text: str, notes: list[dict[str, Any]], tier: str, name: str = "") -> str:
    """Medium and large pages: drop sentences that are mood filler or not backed by NOTES."""
    if _tier_key(tier) == "small":
        return text
    blob = " ".join(str(n.get("text") or "") for n in notes) + " " + name
    known = _content_words(blob)
    known_nums = set(re.findall(r"\d[\d,.]*", blob))
    paras: list[str] = []
    for para in bedrock._paragraphs(text):
        kept: list[str] = []
        for sentence in re.split(r"(?<=[.!?])\s+", para):
            if _ATMOSPHERE.search(sentence):
                continue
            nums = set(re.findall(r"\d[\d,.]*", sentence))
            if any(n.rstrip(".,") not in {k.rstrip(".,") for k in known_nums} for n in nums):
                continue
            words = _content_words(sentence)
            # A paraphrase can share few exact tokens. Only drop a sentence that
            # barely overlaps the notes at all, so the page is not padded and not gutted.
            if len(words) >= 8 and len(words & known) < 0.2 * len(words):
                continue
            kept.append(sentence)
        if kept:
            paras.append(" ".join(kept))
    return "\n\n".join(paras)
