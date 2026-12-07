"""Generate browsing metadata from C's seed catalog; never copy stock or prices.

Run from the repository root: python3 services/order/tools/build_catalog.py
"""
import importlib.util
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
SEED_BASE = 20261124


def build_catalog():
    source = ROOT / "services/seller/seed/generate_seed.py"
    spec = importlib.util.spec_from_file_location("partstream_catalog_seed", source)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    groups = {
        "Hardware": {"Bolt", "Bracket", "Clamp", "Coupling"},
        "Electrical": {"Sensor", "Relay", "Fuse"},
        "Filters & seals": {"Filter", "Gasket", "Seal", "Hose"},
        "Mechanical": {"Bearing", "Valve", "Pump", "Spring", "Gear"},
    }
    parts = []
    for part_id, name, _price in module.catalog(SEED_BASE):
        noun = name.split()[-1]
        category = next((key for key, nouns in groups.items() if noun in nouns), "Other")
        parts.append({"part_id": part_id, "name": name, "category": category})
    parts.append({"part_id": module.DEMO_PART, "name": "Last-unit demo part", "category": "Demo parts"})
    return {"catalog_version": 1, "seed_base": SEED_BASE, "parts": parts}


if __name__ == "__main__":
    destination = ROOT / "services/order/web/catalog.json"
    destination.write_text(json.dumps(build_catalog(), indent=2) + "\n")
    print(f"Generated {destination.relative_to(ROOT)}")
