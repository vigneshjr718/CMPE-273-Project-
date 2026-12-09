import asyncio
from dataclasses import dataclass

import httpx
from pydantic import ValidationError

from app.config import Settings
from app.schemas import CatalogItem


class CatalogUnavailable(Exception):
    pass


@dataclass
class SellerCatalogResult:
    seller_id: str
    items: list[CatalogItem]
    has_more: bool


async def _fetch_seller_catalog(
    client: httpx.AsyncClient,
    seller_id: str,
    base_url: str,
    search: str | None,
    category: str | None,
) -> SellerCatalogResult:
    params: dict[str, str | int] = {
        "limit": 100,
        "offset": 0,
    }

    if search:
        params["search"] = search

    if category:
        params["category"] = category

    response = await client.get(
        f"{base_url.rstrip('/')}/catalog",
        params=params,
    )
    response.raise_for_status()

    body = response.json()

    try:
        items = [
            CatalogItem.model_validate(item)
            for item in body.get("items", [])
        ]
    except ValidationError as exc:
        raise CatalogUnavailable(
            f"Invalid catalog response from {seller_id}"
        ) from exc

    return SellerCatalogResult(
        seller_id=seller_id,
        items=items,
        has_more=bool(body.get("has_more", False)),
    )


async def aggregate_catalog(
    settings: Settings,
    search: str | None,
    category: str | None,
    limit: int,
    offset: int,
) -> tuple[list[CatalogItem], bool, bool]:
    timeout = httpx.Timeout(
        settings.seller_request_timeout_seconds
    )

    results: list[SellerCatalogResult] = []
    incomplete = False

    async with httpx.AsyncClient(timeout=timeout) as client:
        requests = [
            _fetch_seller_catalog(
                client,
                seller_id,
                base_url,
                search,
                category,
            )
            for seller_id, base_url in sorted(
                settings.seller_url_map.items()
            )
        ]

        responses = await asyncio.gather(
            *requests,
            return_exceptions=True,
        )

    for result in responses:
        if isinstance(result, SellerCatalogResult):
            results.append(result)
        else:
            incomplete = True

    if not results:
        raise CatalogUnavailable(
            "All seller catalog services are unavailable"
        )

    unique: dict[str, CatalogItem] = {}

    for seller_result in sorted(
        results,
        key=lambda item: item.seller_id,
    ):
        for item in sorted(
            seller_result.items,
            key=lambda item: item.part_id,
        ):
            unique.setdefault(item.part_id, item)

    ordered = [
        unique[part_id]
        for part_id in sorted(unique)
    ]

    page = ordered[offset : offset + limit]

    has_more = (
        len(ordered) > offset + limit
        or any(result.has_more for result in results)
    )

    return page, has_more, incomplete