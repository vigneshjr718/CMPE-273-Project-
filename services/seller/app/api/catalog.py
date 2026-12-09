"""Internal seller catalog: stored part metadata only (no stock, no price).

The order service aggregates this across configured sellers for the public
GET /api/catalog. Not routed by the public proxy.
"""
from __future__ import annotations

from fastapi import APIRouter, Query, Request

from app.api.deps import before
from app.schemas import CatalogPage
from app.services import inventory

router = APIRouter(tags=["catalog"])


@router.get("/catalog", response_model=CatalogPage)
def get_catalog(request: Request,
                search: str | None = Query(default=None, max_length=100),
                category: str | None = Query(default=None, max_length=60),
                limit: int = Query(default=20, ge=1, le=100),
                offset: int = Query(default=0, ge=0, le=100_000)):
    """Listed parts this seller carries, sorted by part_id.

    search: case-insensitive substring of part ID, name, description or category.
    category: case-insensitive exact category. has_more: another page exists.
    """
    before(request, "catalog")
    return inventory.catalog_page(request.app.state.engine, (search or "").strip() or None,
                                  (category or "").strip() or None, limit, offset)
