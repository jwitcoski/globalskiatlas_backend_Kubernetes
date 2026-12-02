#!/bin/sh
set -e
osmium fileinfo /tmp/one_resort/planet-test-45096232/id-45096232.osm.pbf
osmium export -f geojson -O -o /tmp/id450.json /tmp/one_resort/planet-test-45096232/id-45096232.osm.pbf
wc -c /tmp/id450.json
head -c 1200 /tmp/id450.json
echo
