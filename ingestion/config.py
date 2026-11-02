"""Read config/cities.yaml for the laptop-side pipeline.

The collector has its own copy of this function on purpose: it is deployed to
the EC2 server on its own (collector/ + config/ only), so it must not import
anything from ingestion/.
"""

from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "cities.yaml"


def load_enabled_cities(config_path=DEFAULT_CONFIG):
    """Return {city_name: city_config} for the cities with enabled: true."""
    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    return {name: city for name, city in config["cities"].items() if city.get("enabled")}
