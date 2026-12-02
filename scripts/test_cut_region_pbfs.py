from pathlib import Path

from cut_region_pbfs import poly_url, region_pbf_path


def test_poly_url_and_path():
    url = "https://download.geofabrik.de/north-america/us/pennsylvania-latest.osm.pbf"
    assert poly_url(url) == "https://download.geofabrik.de/north-america/us/pennsylvania.poly"
    p = region_pbf_path("north-america/us/pennsylvania", Path("/osm/regions"))
    assert p.as_posix().endswith("north-america/us/pennsylvania.osm.pbf")


if __name__ == "__main__":
    test_poly_url_and_path()
    print("check ok")
