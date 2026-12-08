"""Build build/lambda/, the code package for both Lambda functions.

Run again when cities.yaml changes. Lambda has no YAML library, so the
enabled cities are written as JSON.
"""

import json
import shutil
from pathlib import Path

from ingestion.config import load_enabled_cities

ROOT = Path(__file__).resolve().parent.parent
FILES = ["monitoring/collector_check.py", "collector/static_archive.py"]


def build(target, cities):
    target.mkdir(parents=True, exist_ok=True)
    for file in FILES:
        shutil.copy(ROOT / file, target)
    (target / "cities.json").write_text(json.dumps(cities))


if __name__ == "__main__":
    cities = load_enabled_cities()
    build(ROOT / "build" / "lambda", cities)
    print("packaged cities:", ", ".join(cities))
