"""Reproducible synthetic collision-repair inventory for seller-1 … seller-5.

Same SEED_BASE + same seller id  ->  byte-identical inventory, every time.
All parts are SAMPLE data: fitment is not verified and no OEM match is claimed.

Design (so the coordinator has interesting choices):
  * A shared catalog of 40 parts, PART-0001 … PART-0040, with readable
    collision-repair names and categories (CATALOG_METADATA).
  * Every part is carried by exactly 4 of the 5 sellers (one seller skips it),
    so there is always an alternative seller to replace with.
  * Stock per (seller, part): ~10% zero, ~15% exactly one unit, rest 2-60.
  * Price = catalog base price x seller PRICE_MULTIPLIER x small per-seller jitter.
    Lead time = the seller's DELIVERY_HOURS (24/72/48/120/216 h for seller-1..5).
  * Front-end repair story PART-0041 … PART-0044 (STORY_PARTS): explicit stock and
    prices per seller chosen so the three sourcing policies pick DIFFERENT sellers,
    plus out-of-stock and insufficient-quantity cases. See SCENARIOS.md.
  * PART-0999 "last-unit demo": exactly 1 unit at every seller.

The random stream is unchanged from the original seed, so stock and prices of
PART-0001 … PART-0040 are identical to databases seeded before the rename; only
the names/categories (metadata) differ.

Usage:
    python -m seed.generate_seed --seller-id seller-2 --print     # show rows
    python -m seed.generate_seed --seller-id seller-2 --sql       # emit SQL
    python -m seed.generate_seed --apply                          # insert missing rows (idempotent)
    python -m seed.generate_seed --sync-metadata                  # refresh names/categories only

--apply is "insert if missing" (ON CONFLICT DO NOTHING): it never resets stock,
prices or reservations. --sync-metadata only rewrites name/description/category
of seed parts. Startup runs both when SEED_ON_STARTUP=true.
"""
from __future__ import annotations

import argparse
import random
from dataclasses import dataclass

CATALOG_SIZE = 40
SELLERS = 5
DEMO_PART = "PART-0999"
SAMPLE_NOTE = "Sample collision-repair part for demonstration; vehicle fitment not verified."

# Kept ONLY so the random stream (and therefore stock/prices) matches the original seed.
_NOUNS = ["Bolt", "Bearing", "Gasket", "Valve", "Sensor", "Bracket", "Pump", "Filter",
          "Relay", "Hose", "Spring", "Coupling", "Seal", "Gear", "Fuse", "Clamp"]
_ADJ = ["M6", "M8", "Hex", "Steel", "Brass", "High-temp", "Micro", "Heavy-duty", "Sealed", "24V"]

# Readable metadata per part ID (names roughly follow each part's seeded base price).
CATALOG_METADATA: dict[str, tuple[str, str]] = {
    "PART-0001": ("Fender liner clip set", "Fasteners & clips"),
    "PART-0002": ("Front bumper impact bar", "Brackets & reinforcement"),
    "PART-0003": ("Front grille", "Bumpers & grilles"),
    "PART-0004": ("Grille emblem adhesive pad", "Seals & trim"),
    "PART-0005": ("Side marker lamp", "Lighting"),
    "PART-0006": ("Rocker moulding clip (10 pcs)", "Fasteners & clips"),
    "PART-0007": ("Front fender, primed", "Body panels"),
    "PART-0008": ("Door weatherstrip seal", "Seals & trim"),
    "PART-0009": ("Rear bumper cover", "Bumpers & grilles"),
    "PART-0010": ("Side mirror assembly", "Mirrors & glass"),
    "PART-0011": ("Lower grille insert", "Bumpers & grilles"),
    "PART-0012": ("Parking sensor", "Sensors & electrical"),
    "PART-0013": ("Blind-spot radar sensor", "Sensors & electrical"),
    "PART-0014": ("Front fender liner", "Body panels"),
    "PART-0015": ("Push-pin fastener kit", "Fasteners & clips"),
    "PART-0016": ("Horn assembly", "Sensors & electrical"),
    "PART-0017": ("Headlamp assembly", "Lighting"),
    "PART-0018": ("Fog lamp bezel", "Seals & trim"),
    "PART-0019": ("Washer fluid reservoir", "Cooling"),
    "PART-0020": ("Fog lamp assembly", "Lighting"),
    "PART-0021": ("Hood panel", "Body panels"),
    "PART-0022": ("Bumper side bracket", "Brackets & reinforcement"),
    "PART-0023": ("Radiator support bracket", "Brackets & reinforcement"),
    "PART-0024": ("Condenser fan shroud", "Cooling"),
    "PART-0025": ("Front bumper cover", "Bumpers & grilles"),
    "PART-0026": ("License plate bracket screws", "Fasteners & clips"),
    "PART-0027": ("Radiator", "Cooling"),
    "PART-0028": ("Engine splash shield", "Body panels"),
    "PART-0029": ("A/C condenser", "Cooling"),
    "PART-0030": ("Hood latch", "Hardware"),
    "PART-0031": ("Hood hinge", "Hardware"),
    "PART-0032": ("Rear bumper reinforcement", "Brackets & reinforcement"),
    "PART-0033": ("Bumper bolt and nut kit", "Fasteners & clips"),
    "PART-0034": ("Rear bumper energy absorber", "Bumpers & grilles"),
    "PART-0035": ("Radiator hose", "Cooling"),
    "PART-0036": ("Headlamp adjuster screw", "Lighting"),
    "PART-0037": ("Trunk lid strut pair", "Hardware"),
    "PART-0038": ("Tail lamp", "Lighting"),
    "PART-0039": ("Hood seal", "Seals & trim"),
    "PART-0040": ("Side mirror glass", "Mirrors & glass"),
}

# Front-end collision repair story (SCENARIOS.md). Explicit stored offers per seller:
# {seller_number: (stock, unit_price_cents)}; a seller missing from the dict does not
# carry the part. Lead times are each seller's DELIVERY_HOURS. These are DATA: no
# application code knows which seller "should" win.
STORY_PARTS: dict[str, tuple[str, str, dict[int, tuple[int, int]]]] = {
    "PART-0041": ("Front bumper reinforcement bar", "Brackets & reinforcement",
                  {1: (4, 18_900), 3: (3, 14_900), 2: (2, 12_900), 4: (6, 9_400)}),
    "PART-0042": ("Front bumper energy absorber", "Bumpers & grilles",
                  {1: (0, 9_900), 3: (2, 8_400), 2: (5, 7_200), 4: (3, 6_100), 5: (9, 4_800)}),
    "PART-0043": ("Bumper cover retainer clip kit (25 pcs)", "Fasteners & clips",
                  {1: (40, 1_850), 3: (60, 1_550), 2: (25, 1_400), 4: (15, 1_100), 5: (100, 850)}),
    "PART-0044": ("Front bumper mounting bracket, left", "Brackets & reinforcement",
                  {1: (0, 5_200), 3: (1, 4_900), 2: (3, 4_600), 4: (4, 3_900)}),
}
DEMO_METADATA = ("Last-unit demo part", "Demo parts")


@dataclass(frozen=True)
class SeedRow:
    part_id: str
    description: str
    unit_price_cents: int
    quantity: int
    name: str = ""
    category: str = "Uncategorized"


def catalog(seed_base: int) -> list[tuple[str, str, int]]:
    """(part_id, name, base_price_cents) shared by all sellers."""
    rng = random.Random(seed_base)
    out = []
    for i in range(1, CATALOG_SIZE + 1):
        rng.choice(_ADJ), rng.choice(_NOUNS)          # keep the original random stream
        base = rng.randint(150, 25_000)
        part_id = f"PART-{i:04d}"
        out.append((part_id, CATALOG_METADATA[part_id][0], base))
    return out


def metadata(part_id: str) -> tuple[str, str, str] | None:
    """(name, category, description) for a seed part, or None for any other part."""
    if part_id in CATALOG_METADATA:
        name, cat = CATALOG_METADATA[part_id]
    elif part_id in STORY_PARTS:
        name, cat = STORY_PARTS[part_id][:2]
    elif part_id == DEMO_PART:
        return DEMO_METADATA[0], DEMO_METADATA[1], "One unit at every seller, for last-unit race demonstrations."
    else:
        return None
    return name, cat, f"{name}. {SAMPLE_NOTE}"


def seller_rows(seed_base: int, seller_number: int, price_multiplier: float = 1.0) -> list[SeedRow]:
    if not 1 <= seller_number <= SELLERS:
        raise ValueError("seller_number must be 1..5")
    rng = random.Random(seed_base * 1000 + seller_number)
    rows: list[SeedRow] = []

    def row(part_id: str, price: int, qty: int) -> SeedRow:
        name, cat, desc = metadata(part_id)  # type: ignore[misc]
        return SeedRow(part_id, desc, price, qty, name, cat)

    for idx, (part_id, _name, base) in enumerate(catalog(seed_base), start=1):
        if idx % SELLERS == seller_number % SELLERS:   # each part skipped by exactly one seller
            continue
        roll = rng.random()
        qty = 0 if roll < 0.10 else 1 if roll < 0.25 else rng.randint(2, 60)
        price = max(1, round(base * price_multiplier * rng.uniform(0.9, 1.1)))
        rows.append(row(part_id, price, qty))
    for part_id, (_n, _c, offers) in STORY_PARTS.items():
        if seller_number in offers:
            qty, price = offers[seller_number]
            rows.append(row(part_id, price, qty))
    rows.append(row(DEMO_PART, max(1, round(9_999 * price_multiplier)), 1))
    return rows


def to_sql(rows: list[SeedRow]) -> str:
    def lit(s: str) -> str:
        return "'" + s.replace("'", "''") + "'"
    values = ",\n".join(
        f"  ({lit(r.part_id)}, {lit(r.name)}, {lit(r.description)}, {lit(r.category)}, TRUE,"
        f" {r.unit_price_cents}, {r.quantity}, {r.quantity})" for r in rows
    )
    return ("INSERT INTO inventory (part_id, name, description, category, listed,"
            " unit_price_cents, total_quantity, available_quantity)\n"
            f"VALUES\n{values}\nON CONFLICT (part_id) DO NOTHING;\n")


def apply(engine, seed_base: int, seller_number: int, price_multiplier: float) -> int:
    """Insert missing rows. Returns number of rows inserted (0 on a restarted seller).
    Never changes an existing row: stock, prices and reservations are untouched."""
    from sqlalchemy import text

    rows = seller_rows(seed_base, seller_number, price_multiplier)
    stmt = text(
        "INSERT INTO inventory (part_id, name, description, category, listed,"
        "                       unit_price_cents, total_quantity, available_quantity)"
        " VALUES (:part_id, :name, :description, :category, TRUE, :price, :qty, :qty)"
        " ON CONFLICT (part_id) DO NOTHING"
    )
    inserted = 0
    with engine.begin() as conn:
        for r in rows:
            inserted += conn.execute(stmt, {"part_id": r.part_id, "name": r.name, "description": r.description,
                                            "category": r.category, "price": r.unit_price_cents,
                                            "qty": r.quantity}).rowcount
    return inserted


def sync_metadata(engine, seed_base: int, seller_number: int) -> int:
    """Refresh name/description/category (and listed) of the seed parts this seller
    carries. Metadata only: never stock, price, lead time or reservations.
    Returns the number of rows that actually changed (0 when already in sync)."""
    from sqlalchemy import text

    stmt = text(
        "UPDATE inventory SET name = :name, description = :description, category = :category,"
        "                     listed = TRUE, updated_at = now()"
        " WHERE part_id = :part_id"
        "   AND (name, description, category, listed)"
        "       IS DISTINCT FROM (CAST(:name AS text), CAST(:description AS text), CAST(:category AS text), TRUE)"
    )
    changed = 0
    with engine.begin() as conn:
        for r in seller_rows(seed_base, seller_number, 1.0):
            changed += conn.execute(stmt, {"part_id": r.part_id, "name": r.name, "description": r.description,
                                           "category": r.category}).rowcount
    return changed


def _main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seller-id", help="e.g. seller-3 (default: SELLER_ID from env)")
    p.add_argument("--seed-base", type=int, help="default: SEED_BASE from env")
    p.add_argument("--price-multiplier", type=float, help="default: PRICE_MULTIPLIER from env")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--print", action="store_true", help="print a table (default)")
    mode.add_argument("--sql", action="store_true", help="print INSERT SQL")
    mode.add_argument("--apply", action="store_true", help="insert missing rows into the seller DB (uses app settings)")
    mode.add_argument("--sync-metadata", action="store_true",
                      help="refresh names/categories of seed parts in the seller DB (no stock/price change)")
    a = p.parse_args()

    if a.apply or a.sync_metadata or not (a.seller_id and a.seed_base is not None and a.price_multiplier is not None):
        from app.config import get_settings
        s = get_settings()
        seller_id = a.seller_id or s.seller_id
        seed_base = a.seed_base if a.seed_base is not None else s.seed_base
        mult = a.price_multiplier if a.price_multiplier is not None else s.price_multiplier
    else:
        s = None
        seller_id, seed_base, mult = a.seller_id, a.seed_base, a.price_multiplier
    number = int("".join(c for c in seller_id if c.isdigit()) or 1)

    if a.apply or a.sync_metadata:
        from app.db import make_engine
        assert s is not None  # --apply/--sync-metadata always load settings above
        engine = make_engine(s)
        if a.apply:
            n = apply(engine, seed_base, number, mult)
            print(f"{seller_id}: inserted {n} new inventory rows")
        else:
            n = sync_metadata(engine, seed_base, number)
            print(f"{seller_id}: refreshed metadata on {n} rows")
        return
    rows = seller_rows(seed_base, number, mult)
    if a.sql:
        print(to_sql(rows), end="")
        return
    print(f"{seller_id} (seed_base={seed_base}, price_multiplier={mult}): {len(rows)} parts, "
          f"{sum(r.quantity for r in rows)} units")
    for r in rows:
        print(f"  {r.part_id}  {r.quantity:>3} units  {r.unit_price_cents/100:>9.2f}  {r.category:<26} {r.name}")


if __name__ == "__main__":
    _main()
