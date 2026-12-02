#!/usr/bin/env python3
"""One-resort OSM pull from PLANET_PBF. No Overpass/MapLark."""
from __future__ import annotations

import os
import time
from pathlib import Path

WID = os.environ.get("WINTER_SPORTS_ID", "45096232")
os.environ.setdefault("PLANET_PBF", "/osm/planet.osm.pbf")
os.environ.setdefault("PLANET_READY", "/osm/planet.ready")
os.environ.setdefault("WORK_DIR", f"/tmp/one_resort/planet-test-{WID}")
Path(os.environ["WORK_DIR"]).mkdir(parents=True, exist_ok=True)

import planet_osm  # noqa: E402
from run_one_resort import fetch_nearby, fetch_winter_sports, write_extracts  # noqa: E402

print("planet", planet_osm.wait_planet_ready(), flush=True)
t0 = time.time()
el = fetch_winter_sports(WID)
print(f"getid {time.time() - t0:.1f}s source={os.environ.get('ALLOW_REMOTE_OSM')!r}", flush=True)
if not el:
    raise SystemExit(f"not in planet: {WID}")
print("id", el.get("id"), "type", el.get("type"), "name", (el.get("tags") or {}).get("name"), flush=True)
t1 = time.time()
nearby = fetch_nearby(el, WID)
print(f"nearby {time.time() - t1:.1f}s elements={len(nearby)}", flush=True)
work = Path(os.environ["WORK_DIR"])
write_extracts(work, el, nearby)
print("files", sorted(p.name for p in work.iterdir()), flush=True)
print("OSM_TEST_OK", flush=True)
