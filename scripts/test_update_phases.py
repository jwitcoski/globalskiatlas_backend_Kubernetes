from pathlib import Path

from update_phases import load_phases, paths_for_phase, phase_index


def test_phase_order_and_filters():
    phases = load_phases()
    names = [p["name"] for p in phases]
    assert names == ["north-america", "europe", "asia/china", "asia/japan", "rest"]
    all_paths = [
        "north-america/us/colorado",
        "europe/austria",
        "asia/china/xinjiang",
        "asia/japan/hokkaido",
        "asia/south-korea",
        "africa",
        "south-america",
        "australia-oceania",
    ]
    na = paths_for_phase(phases[0], all_paths)
    assert na == ["north-america/us/colorado"]
    china = paths_for_phase(phases[2], all_paths)
    assert china == ["asia/china/xinjiang"]
    rest = paths_for_phase(phases[4], all_paths)
    assert "asia/south-korea" in rest
    assert "africa" in rest
    assert "asia/china/xinjiang" not in rest
    assert "asia/japan/hokkaido" not in rest
    assert phase_index(phases, "europe") == 1


if __name__ == "__main__":
    test_phase_order_and_filters()
    print("check ok")
