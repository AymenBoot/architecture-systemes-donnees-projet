"""Unit tests: validation, thresholds, defect injection, curation.
Run: python -m pytest tests -q   (or plain python tests/test_validation.py)
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]
                       / "4_ingestion" / "scripts"))
from meteo_common import alert_level, plausible, validate_event  # noqa: E402

KNOWN = {"TET-S01", "TNG-S01"}


def ev(**kw):
    base = {"station_id": "TET-S01", "variable": "temperature",
            "valeur": 21.5, "event_ts": "2026-11-01T00:00:00Z",
            "emitted_at": "2026-11-01T00:00:00Z"}
    base.update(kw)
    return base


def test_plausible_ranges():
    assert plausible("temperature", -10) and plausible("temperature", 55)
    assert not plausible("temperature", 999)
    assert not plausible("humidite", 101)
    assert plausible("vent", 200) and not plausible("vent", 201)
    assert not plausible("precipitation", -1)


def test_alert_levels():
    assert alert_level("temperature", 34.9) is None
    assert alert_level("temperature", 35) == "jaune"
    assert alert_level("temperature", 42) == "orange"
    assert alert_level("temperature", 46) == "rouge"
    assert alert_level("vent", 80) == "rouge"
    assert alert_level("precipitation", 10) == "jaune"
    assert alert_level("humidite", 100) is None


def test_validate_event_reasons():
    assert validate_event(ev(), KNOWN) is None
    assert validate_event(ev(valeur=None), KNOWN) == "missing_value"
    assert validate_event(ev(valeur=999), KNOWN) == "out_of_range"
    assert validate_event(ev(station_id="XXX-S99"), KNOWN) == "unknown_station"
    assert validate_event(ev(variable="pression"), KNOWN) == "unknown_variable"
    assert validate_event(
        ev(emitted_at="2026-11-01T06:00:00Z"), KNOWN) == "late_event"


def test_generation_and_curation_counts(tmp_path=None):
    import tempfile
    from build_curated import build
    from generate_stations import generate
    from meteo_common import ROOT, load_cities
    if not (ROOT / "1_brut" / "archive" / "TET.json").exists():
        print("skip generation test: run collect_history.py first")
        return
    cities = [c for c in load_cities() if c["code"] == "TET"]
    stations, types, seuils, mesures, journal = generate(
        cities, ROOT / "1_brut" / "archive", days=3)
    assert len(stations) == 3 and len(types) == 4 and len(seuils) == 9
    with tempfile.TemporaryDirectory() as d:
        m, s = Path(d) / "m.csv.gz", Path(d) / "s.csv"
        mesures.to_csv(m, index=False, compression="gzip")
        stations.to_csv(s, index=False)
        curated, rejected, quality, _ = build(m, s)
    assert quality["reconciliation_ok"]
    assert quality["rows_read"] == len(mesures)
    assert quality["rows_rejected"] == sum(journal["injected"].values())
    assert set(rejected["reason"]) == {
        "missing_value", "out_of_range", "duplicate",
        "unknown_station", "late_event"}


if __name__ == "__main__":
    test_plausible_ranges(); test_alert_levels(); test_validate_event_reasons()
    test_generation_and_curation_counts()
    print("all tests passed")


def test_reference_period_is_fixed():
    from meteo_common import reference_period
    assert reference_period() == ("2025-12-07", "2026-12-06")


def test_producer_emitted_at_stamped_at_send():
    # iter_events must not stamp emitted_at from historical event_ts;
    # main() stamps the real send instant just before producer.send().
    import pandas as pd
    from producer_replay import iter_events
    df = pd.DataFrame([{
        "event_id": "TET-S01:temperature:2025-12-07T00:00:00Z",
        "station_id": "TET-S01", "variable": "temperature", "valeur": 15.0,
        "unite": "°C", "event_ts": pd.Timestamp("2025-12-07", tz="UTC")}])
    ev = next(iter_events(df))
    assert ev["emitted_at"] is None
    assert ev["event_ts"] == "2025-12-07T00:00:00Z"
