"""Shared constants and validation logic for the meteo pipeline.

Single source of truth for variables, plausible ranges and alert
thresholds, used by generation, curation, streaming and tests.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

VARIABLES = {
    # code: (open-meteo hourly name, unit, plausible min, plausible max)
    "temperature": ("temperature_2m", "°C", -10.0, 55.0),
    "humidite": ("relative_humidity_2m", "%", 0.0, 100.0),
    "precipitation": ("precipitation", "mm", 0.0, 150.0),
    "vent": ("wind_speed_10m", "km/h", 0.0, 200.0),
}

# Alert thresholds (pedagogical values fixed by the team).
THRESHOLDS = {
    "temperature": {"jaune": 35.0, "orange": 40.0, "rouge": 45.0},
    "vent": {"jaune": 40.0, "orange": 60.0, "rouge": 80.0},
    "precipitation": {"jaune": 10.0, "orange": 20.0, "rouge": 40.0},
    "humidite": {},
}

LATE_LIMIT_HOURS = 3.0


def load_cities(path=None):
    import yaml
    p = Path(path) if path else ROOT / "config" / "cities.yaml"
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f)["cities"]


def plausible(variable, value):
    if variable not in VARIABLES or value is None:
        return False
    lo, hi = VARIABLES[variable][2], VARIABLES[variable][3]
    return lo <= float(value) <= hi


def alert_level(variable, value):
    """Return 'rouge'/'orange'/'jaune' or None."""
    if value is None:
        return None
    levels = THRESHOLDS.get(variable, {})
    for name in ("rouge", "orange", "jaune"):
        if name in levels and float(value) >= levels[name]:
            return name
    return None


def validate_event(row, known_stations=None):
    """Return a rejection reason string, or None if the event is valid.

    row keys: station_id, variable, valeur, event_ts, emitted_at.
    Duplicate detection is stateful and handled by the caller.
    """
    import pandas as pd
    if row.get("valeur") is None or (isinstance(row.get("valeur"), float)
                                    and pd.isna(row["valeur"])):
        return "missing_value"
    if row.get("variable") not in VARIABLES:
        return "unknown_variable"
    if known_stations is not None and row.get("station_id") not in known_stations:
        return "unknown_station"
    if not plausible(row["variable"], row["valeur"]):
        return "out_of_range"
    ev, em = row.get("event_ts"), row.get("emitted_at")
    if ev is not None and em is not None and not pd.isna(ev) and not pd.isna(em):
        late_h = (pd.Timestamp(em) - pd.Timestamp(ev)).total_seconds() / 3600
        if late_h > LATE_LIMIT_HOURS:
            return "late_event"
    return None


def load_project(path=None):
    """Return config/project.yaml as a dict (fixed reference period)."""
    import yaml
    p = Path(path) if path else ROOT / "config" / "project.yaml"
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def reference_period():
    period = load_project().get("project", {}).get("period", {})
    return str(period["start"]), str(period["end"])


def load_dotenv(path=None):
    """Load ROOT/.env into os.environ without overriding real env vars.

    Deliberately tiny (no python-dotenv dependency): KEY=VALUE lines,
    comments and blank lines ignored, optional quotes stripped.
    """
    p = Path(path) if path else ROOT / ".env"
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)
