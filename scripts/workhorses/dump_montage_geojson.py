import json
from pathlib import Path
p = Path("/tmp/one_resort/planet-test-45096232/id-45096232.geojson")
print("exists", p.exists(), "size", p.stat().st_size if p.exists() else 0)
if p.exists():
    d = json.loads(p.read_text())
    print("n", len(d.get("features") or []))
    for f in (d.get("features") or [])[:5]:
        print("id", f.get("id"))
        print("props", list((f.get("properties") or {}).items())[:20])
        print("gtype", (f.get("geometry") or {}).get("type"))
