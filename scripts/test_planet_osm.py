import os
import tempfile
from pathlib import Path

from planet_osm import feature_to_element, region_pbf, regions_dir


def test_feature_to_element_way():
    feat = {
        "type": "Feature",
        "id": "way/45096232",
        "properties": {"landuse": "winter_sports", "name": "Montage"},
        "geometry": {
            "type": "Polygon",
            "coordinates": [[
                [-75.6, 41.3], [-75.5, 41.3], [-75.5, 41.4], [-75.6, 41.4], [-75.6, 41.3],
            ]],
        },
    }
    el = feature_to_element(feat)
    assert el["type"] == "way"
    assert el["id"] == 45096232
    assert el["tags"]["name"] == "Montage"
    assert el["geometry"][0]["lon"] == -75.6
    assert "bounds" in el
    compact = dict(feat)
    compact["id"] = "w45096232"
    el2 = feature_to_element(compact)
    assert el2["type"] == "way" and el2["id"] == 45096232


def test_region_pbf_lookup():
    with tempfile.TemporaryDirectory() as raw:
        tmp = Path(raw)
        root = tmp / "regions" / "north-america" / "us"
        root.mkdir(parents=True)
        f = root / "pennsylvania.osm.pbf"
        f.write_bytes(b"x" * 2000)
        os.environ["PLANET_PBF"] = str(tmp / "planet.osm.pbf")
        os.environ["OSM_REGIONS_DIR"] = str(tmp / "regions")
        os.environ["REGION"] = "north-america/us/pennsylvania"
        assert region_pbf() == f
        assert regions_dir() == tmp / "regions"
        os.environ.pop("PLANET_PBF", None)
        os.environ.pop("OSM_REGIONS_DIR", None)
        os.environ.pop("REGION", None)


if __name__ == "__main__":
    test_feature_to_element_way()
    test_region_pbf_lookup()
    print("check ok")
