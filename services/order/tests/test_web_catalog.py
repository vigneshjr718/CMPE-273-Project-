"""Public browsing and catalog provenance; no seller/database effects."""
import json
from pathlib import Path

from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import create_app

SERVICE = Path(__file__).resolve().parents[1]


async def test_public_page_and_assets_are_served_without_authentication(tmp_path):
    app = create_app(Settings(_env_file=None, database_url=f"sqlite+aiosqlite:///{tmp_path / 'unused.db'}", kafka_enabled=False))
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        page = await client.get("/")
        assert page.status_code == 200
        for path, content_type in [("catalog.json", "application/json"), ("model.js", "javascript"), ("app.js", "javascript"), ("styles.css", "text/css")]:
            result = await client.get("/assets/" + path)
            assert result.status_code == 200
            assert content_type in result.headers["content-type"]
        assert (await client.get("/assets/../app/config.py")).status_code == 404


def test_legacy_catalog_fixture_has_no_live_stock_or_price_claims():
    actual = json.loads((SERVICE / "web/catalog.json").read_text())
    # Historical fixture remains readable; production browsing uses /api/catalog.
    # Seller metadata changed in C-01 and is authoritative through that API.
    parts = actual["parts"]
    assert len(parts) == 41
    assert len({p["part_id"] for p in parts}) == len(parts)
    assert {p["part_id"] for p in parts} == {f"PART-{i:04d}" for i in range(1,41)} | {"PART-0999"}
    assert all(set(p) == {"part_id", "name", "category"} for p in parts)
