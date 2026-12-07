#!/usr/bin/env python3
"""Write per-box heartbeats and rebuild shared resort-jobs/status.json.

Each worker process calls publish() often. The website cron copies that
status.json to s3://globalskiatlas.com/resort-jobs/status.json.
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

from list_regions_for_pipeline import load_region_rows

_lock = threading.Lock()
_state: dict = {
    "state": "idle",
    "region": "",
    "phase": "",
    "current_item": "",
    "log_tail": [],
}


def data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT") or "/data")


def hostname() -> str:
    return (os.environ.get("HOSTNAME") or os.environ.get("HOST") or "worker").strip()


def box_meta(host: str) -> dict:
    h = host.lower()
    if "9010" in h:
        return {"id": "gis_9010", "name": "9010"}
    if "3070" in h:
        return {"id": "gis_3070", "name": "3070"}
    if "home" in h:
        return {"id": "gis_home", "name": "Homeserver"}
    return {"id": "gis_" + h.replace(" ", "_"), "name": host}


def jobs_dir() -> Path:
    path = data_root() / "resort-jobs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def set_activity(*, state: str, region: str = "", phase: str = "", item: str = "") -> None:
    with _lock:
        _state["state"] = state
        _state["region"] = region
        _state["phase"] = phase
        _state["current_item"] = item or phase
        if item:
            tail = list(_state.get("log_tail") or [])
            stamp = time.strftime("%H:%M:%S", time.gmtime())
            tail.append(f"{stamp} {item}")
            _state["log_tail"] = tail[-12:]


def _done_regions() -> list[str]:
    root = data_root()
    found = []
    for row in load_region_rows():
        region = row[0]
        if (root / region / "ski_areas.parquet").is_file():
            found.append(region)
    return found


def _worker_payload() -> dict:
    host = hostname()
    meta = box_meta(host)
    with _lock:
        st = dict(_state)
    region = st.get("region") or ""
    return {
        "id": meta["id"],
        "name": meta["name"],
        "kind": "gis",
        "host": host,
        "state": st.get("state") or "idle",
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "region": region,
        "region_label": region.replace("/", ", ").replace("-", " ") if region else "",
        "regionSlug": region,
        "phase": st.get("phase") or "",
        "current_item": st.get("current_item") or "",
        "log_tail": list(st.get("log_tail") or []),
    }


def _read_workers() -> list[dict]:
    folder = jobs_dir() / "workers"
    folder.mkdir(parents=True, exist_ok=True)
    by_id: dict[str, dict] = {}
    for path in folder.glob("*.json"):
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            continue
        if isinstance(body, dict) and body.get("id"):
            by_id[str(body["id"])] = body
    order = ["gis_9010", "gis_3070", "gis_home"]
    out = [by_id[k] for k in order if k in by_id]
    for key, body in by_id.items():
        if key not in order:
            out.append(body)
    return out


def rebuild_status() -> Path:
    rows = load_region_rows()
    total = len(rows)
    done = _done_regions()
    workers = _read_workers()
    running_w = [w for w in workers if w.get("state") == "running"]
    skipped = list((jobs_dir() / "region-skipped").glob("*")) if (jobs_dir() / "region-skipped").is_dir() else []
    last_region = (running_w[0].get("region") if running_w else "") or (done[-1] if done else "")
    recent = []
    for region in reversed(done[-20:]):
        parquet = data_root() / region / "ski_areas.parquet"
        recent.append({
            "jobId": region.replace("/", "-"),
            "status": "succeeded",
            "message": "region pipeline",
            "region": region,
            "osm_source": "planet",
            "updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(parquet.stat().st_mtime)),
            "name": region,
        })
    running = []
    for w in running_w:
        running.append({
            "jobId": str(w.get("host") or w.get("id")),
            "status": "running",
            "message": w.get("phase") or "cut",
            "region": w.get("region") or "",
            "osm_source": "planet",
            "updated": w.get("updated_at"),
            "name": w.get("name"),
        })
    queued = max(0, total - len(done) - len(running_w) - len(skipped))
    summary_counts = {
        "succeeded": len(done),
        "failed": len(skipped),
        "running": len(running_w),
        "waiting": queued,
        "queued": queued,
    }
    summary = {
        "updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "lastRegion": last_region,
        "nextRegion": "",
        "regionIndex": len(done),
        "regionCount": total,
        "counts": summary_counts,
        "osm_sources": {
            "planet": {
                "succeeded": len(done),
                "failed": len(skipped),
                "running": len(running_w),
                "queued": queued,
            }
        },
        "running": running,
        "recent": recent,
        "doneRegions": done,
        "workers": [
            dict(w, counts=summary_counts, region_index=len(done), region_total=total)
            for w in workers
        ],
    }
    path = jobs_dir() / "status.json"
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    tmp.replace(path)
    return path


def publish() -> None:
    folder = jobs_dir() / "workers"
    folder.mkdir(parents=True, exist_ok=True)
    payload = _worker_payload()
    dest = folder / (payload["id"] + ".json")
    tmp = dest.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(dest)
    rebuild_status()


def heartbeat_loop() -> None:
    while True:
        try:
            publish()
        except Exception as exc:
            print(f"worker-status: {exc}", flush=True)
        time.sleep(int(os.environ.get("STATUS_HEARTBEAT", "20")))


def start_heartbeat() -> None:
    t = threading.Thread(target=heartbeat_loop, name="worker-status", daemon=True)
    t.start()
