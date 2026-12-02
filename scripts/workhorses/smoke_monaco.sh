#!/bin/bash
set -euo pipefail
mkdir -p /data/osm/test
wget -q -O /data/osm/test/monaco.osm.pbf https://download.geofabrik.de/europe/monaco-latest.osm.pbf
osmium fileinfo /data/osm/test/monaco.osm.pbf
osmium tags-filter -O /data/osm/test/monaco.osm.pbf wr/landuse=winter_sports -o /data/osm/test/ws.osm.pbf
osmium export -f geojson -O -o /data/osm/test/ws.geojson /data/osm/test/ws.osm.pbf
python -c 'import json; d=json.load(open("/data/osm/test/ws.geojson")); print("features", len(d.get("features") or []))'
osmium extract -O --strategy complete_ways -b 7.41,43.72,7.44,43.75 /data/osm/test/monaco.osm.pbf -o /data/osm/test/bbox.osm.pbf
osmium fileinfo /data/osm/test/bbox.osm.pbf
echo SMOKE_OK
