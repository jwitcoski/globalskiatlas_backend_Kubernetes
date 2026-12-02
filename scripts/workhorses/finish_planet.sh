#!/bin/sh
OSM=/mnt/ski-data/osm
LOG=$OSM/planet-finish.log
exec >>"$LOG" 2>&1
echo "finish start $(date -u)"
while pgrep -f "planet.osm.pbf.partial" >/dev/null 2>&1; do
  ls -lh "$OSM/planet.osm.pbf.partial" || true
  sleep 30
done
if [ ! -s "$OSM/planet.osm.pbf.partial" ]; then
  echo "missing partial"
  exit 1
fi
mv "$OSM/planet.osm.pbf.partial" "$OSM/planet.osm.pbf"
echo "moved $(ls -lh $OSM/planet.osm.pbf)"
docker run --rm -v /mnt/ski-data/osm:/osm globalskiatlas-pipeline:resume osmium tags-filter -O /osm/planet.osm.pbf wr/landuse=winter_sports -o /osm/winter_sports.osm.pbf.tmp
mv "$OSM/winter_sports.osm.pbf.tmp" "$OSM/winter_sports.osm.pbf"
date -u +"%Y-%m-%dT%H:%M:%SZ" > "$OSM/planet.ready"
ls -lh "$OSM"
echo "finish ok $(cat $OSM/planet.ready)"
