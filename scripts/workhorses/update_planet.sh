#!/bin/sh
# Weekly planet refresh on 9010. While this runs, planet.ready is removed so workers wait.
set -eu
OSM_DIR="${OSM_DIR:-/mnt/ski-data/osm}"
PLANET="${PLANET_PBF:-$OSM_DIR/planet.osm.pbf}"
READY="${PLANET_READY:-$OSM_DIR/planet.ready}"
LOCK="${PLANET_LOCK:-$OSM_DIR/planet.lock}"
WS="${WINTER_SPORTS_PBF:-$OSM_DIR/winter_sports.osm.pbf}"
PLANET_URL="${PLANET_URL:-https://planet.openstreetmap.org/pbf/planet-latest.osm.pbf}"

mkdir -p "$OSM_DIR"
exec 9>"$LOCK"
flock 9

rm -f "$READY"
if [ ! -s "$PLANET" ]; then
  echo "planet: downloading $PLANET_URL"
  wget -O "$PLANET.partial" "$PLANET_URL"
  mv "$PLANET.partial" "$PLANET"
else
  echo "planet: applying replication diffs"
  pyosmium-up-to-date -v "$PLANET"
fi

echo "planet: extracting named winter_sports index"
osmium tags-filter -O "$PLANET" wr/landuse=winter_sports -o "$WS.tmp"
mv "$WS.tmp" "$WS"

date -u +"%Y-%m-%dT%H:%M:%SZ" > "$READY"
echo "planet: ready $(cat "$READY")"

if command -v python3 >/dev/null 2>&1 && [ -f /home/lola/homeserver/ski/code/cut_region_pbfs.py ]; then
  echo "planet: cutting region PBFs"
  PLANET_PBF="$PLANET" OSM_REGIONS_DIR="${OSM_REGIONS_DIR:-$OSM_DIR/regions}" \
    python3 /home/lola/homeserver/ski/code/cut_region_pbfs.py --planet "$PLANET" --skip-existing || \
    echo "planet: region cut failed (planet still usable)"
fi
