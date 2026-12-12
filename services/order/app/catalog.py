import asyncio
from dataclasses import dataclass

import httpx
from pydantic import ValidationError

from app.config import Settings
from app.schemas import CatalogItem


PAGE_SIZE = 100
MAX_SELLER_ITEMS = 100000


class CatalogUnavailable(Exception):
    pass


@dataclass
class SellerCatalogResult:
    seller_id: str
    items: list[CatalogItem]


def _parse_catalog_page(
    body: object,
    seller_id: str,
    requested_offset: int,
) -> tuple[list[CatalogItem], bool]:
    if not isinstance(body, dict):
        raise CatalogUnavailable(
            f"{seller_id} returned a non-object catalog response"
        )

    required_fields = {
        "items",
        "limit",
        "offset",
        "has_more",
    }

    if not required_fields.issubset(body):
        raise CatalogUnavailable(
            f"{seller_id} returned an incomplete catalog response"
        )

    if (
        not isinstance(body["items"], list)
        or not isinstance(body["limit"], int)
        or not isinstance(body["offset"], int)
        or not isinstance(body["has_more"], bool)
    ):
        raise CatalogUnavailable(
            f"{seller_id} returned invalid catalog fields"
        )

    if body["offset"] != requested_offset:
        raise CatalogUnavailable(
            f"{seller_id} returned an unexpected catalog offset"
        )

    try:
        items = [
            CatalogItem.model_validate(item)
            for item in body["items"]
        ]
    except (ValidationError, TypeError) as exc:
        raise CatalogUnavailable(
            f"{seller_id} returned malformed catalog items"
        ) from exc

    if body["has_more"] and not items:
        raise CatalogUnavailable(
            f"{seller_id} returned an empty page with has_more=true"
        )

    return items, body["has_more"]


async def _fetch_seller_catalog(
    client: httpx.AsyncClient,
    seller_id: str,
    base_url: str,
    search: str,
    category: str,
) -> SellerCatalogResult:
    all_items: list[CatalogItem] = []
    offset = 0

    while True:
        params = {
            "limit": PAGE_SIZE,
            "offset": offset,
        }

        if search:
            params["search"] = search

        if category:
            params["category"] = category

        try:
            response = await client.get(
                f"{base_url.rstrip('/')}/catalog",
                params=params,
            )
            response.raise_for_status()
            body = response.json()

        except (httpx.HTTPError, ValueError) as exc:
            raise CatalogUnavailable(
                f"{seller_id} catalog request failed"
            ) from exc

        items, has_more = _parse_catalog_page(
            body=body,
            seller_id=seller_id,
            requested_offset=offset,
        )

        all_items.extend(items)

        if len(all_items) > MAX_SELLER_ITEMS:
            raise CatalogUnavailable(
                f"{seller_id} returned too many catalog items"
            )

        if not has_more:
            break

        offset += PAGE_SIZE

        if offset > MAX_SELLER_ITEMS:
            raise CatalogUnavailable(
                f"{seller_id} catalog pagination exceeded its limit"
            )

    return SellerCatalogResult(
        seller_id=seller_id,
        items=all_items,
    )


async def aggregate_catalog(
    settings: Settings,
    search: str,
    category: str,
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
                client=client,
                seller_id=seller_id,
                base_url=base_url,
                search=search,
                category=category,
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
    has_more = len(ordered) > offset + limit

    return page, has_more, incomplete