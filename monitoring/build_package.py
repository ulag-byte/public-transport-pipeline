"""Build the Lambda folder build/monitoring/ (run again when cities.yaml changes).

Lambda has no YAML library, so the enabled feeds are written as JSON.
"""

import json
import shutil
from pathlib import Path

from ingestion.config import load_enabled_cities

ROOT = Path(__file__).resolve().parent.parent


def build(target, cities):
    target.mkdir(parents=True, exist_ok=True)
    feeds = [[name, feed] for name, city in cities.items() for feed in city["realtime_feeds"]]
    shutil.copy(ROOT / "monitoring" / "collector_check.py", target)
    (target / "feeds.json").write_text(json.dumps(feeds))
    return feeds


if __name__ == "__main__":
    print("packaged feeds:", build(ROOT / "build" / "monitoring", load_enabled_cities()))
