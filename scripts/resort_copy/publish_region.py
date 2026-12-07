#!/usr/bin/env python3
"""After a region jsonl is finished, overwrite live wiki essays and push facts.

The site reads the essay from DynamoDB atlas-WikiPages.content. Facts go to
atlas-ResortFacts. A finished page replaces the essay whether the run was
complete or insufficient_data, as long as there is a real paragraph. Fact
rows are written for every finished resort; a locked cell is left as the
user set it.

Before push, each resort row is scrubbed with grounded geo/pass/source sanity
so Lake Erie drives, false Indy chips, and third-party owner fields do not
republish.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_REGION", "us-east-1")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from resort_copy.facts import fact_row  # noqa: E402
from resort_copy.facts_ddb import push_facts  # noqa: E402
from resort_copy.sanity import scrub_publish_row  # noqa: E402

MIN_ESSAY = 200


def _load(path: Path) -> list[dict]:
    rows: list[dict] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        rows.append(json.loads(line))
    latest: dict[str, dict] = {}
    order: list[str] = []
    for row in rows:
        key = str(row.get("winterSportsId") or row.get("pageId") or len(order))
        if key not in latest:
            order.append(key)
        latest[key] = row
    return [latest[key] for key in order]


def essay_text(row: dict) -> str:
    """Use the written essay. If the writer never ran, publish the research notes as paragraphs."""
    written = str(row.get("contentMarkdown") or row.get("final") or "").strip()
    if written:
        return written
    if row.get("status") != "insufficient_data":
        return ""
    brief = str(row.get("page_brief") or "").strip()
    paragraphs: list[str] = []
    bucket: list[str] = []

    def flush() -> None:
        if bucket:
            paragraphs.append(" ".join(bucket))
            bucket.clear()

    for line in brief.splitlines():
        line = line.strip()
        if not line or line.startswith("Resort:"):
            flush()
            continue
        if line.startswith("[") and line.endswith("]") and len(line) < 40:
            flush()
            continue
        bucket.append(line)
    flush()
    return "\n\n".join(paragraphs).strip()


def publish(path: Path) -> int:
    import boto3

    rows = [scrub_publish_row(dict(row)) for row in _load(path)]
    wiki = boto3.client("dynamodb", region_name=os.environ["AWS_DEFAULT_REGION"])
    table = os.environ.get("WIKI_TABLE", "atlas-WikiPages")
    essays = 0
    ok_status = {"complete", "thin_complete", "insufficient_data"}
    for row in rows:
        if row.get("status") not in ok_status:
            continue
        page_id = str(row.get("pageId") or "").strip()
        content = essay_text(row)
        if not page_id or len(content) < MIN_ESSAY:
            print(f"skip essay, missing page or text: {row.get('resort_label')}", file=sys.stderr)
            continue
        now = datetime.now(timezone.utc).isoformat()
        wiki.update_item(
            TableName=table,
            Key={"pageId": {"S": page_id}},
            UpdateExpression="SET content = :c, updatedAt = :u",
            ExpressionAttributeValues={":c": {"S": content}, ":u": {"S": now}},
        )
        essays += 1
        kind = row.get("pageKind") or row.get("kind") or "resort"
        print(f"essay {page_id} {kind} {row.get('status')} {len(content)}", file=sys.stderr)
    facts = []
    for row in rows:
        if row.get("status") not in ok_status:
            continue
        # State / country region overviews have no resort fact row.
        if row.get("pageKind") in {"state", "country"} or row.get("kind") == "region_overview":
            continue
        if not str(row.get("winterSportsId") or "").strip():
            continue
        built = fact_row(
            filters=row.get("filters"),
            key_points_record=row if row.get("key_points") else None,
            copy_record=row,
        )
        if built:
            clears = [str(c) for c in (row.get("_clear_fields") or []) if str(c).strip()]
            if clears:
                built["_clear_fields"] = clears
            facts.append(built)
    written = push_facts(facts) if facts else 0
    print(f"published {essays} essays, {written} fact rows from {path.name}", file=sys.stderr)
    return 0


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: publish_region.py REGION.jsonl", file=sys.stderr)
        return 2
    return publish(Path(sys.argv[1]))


if __name__ == "__main__":
    raise SystemExit(main())
