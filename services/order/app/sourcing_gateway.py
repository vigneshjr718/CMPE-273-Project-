import httpx

from app.config import Settings
from app.schemas import (
    SourcingCompareRequest,
    SourcingCompareResponse,
    SourcingValidateRequest,
    SourcingValidateResponse,
)


class SourcingGatewayError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def _error_from_response(
    response: httpx.Response,
) -> SourcingGatewayError:
    try:
        body = response.json()
    except ValueError:
        body = {}

    if not isinstance(body, dict):
        body = {}

    return SourcingGatewayError(
        status_code=response.status_code,
        code=str(
            body.get("code")
            or "COORDINATOR_ERROR"
        ),
        message=str(
            body.get("message")
            or f"Coordinator returned HTTP {response.status_code}"
        ),
    )


async def compare(
    client: httpx.AsyncClient,
    settings: Settings,
    request: SourcingCompareRequest,
) -> SourcingCompareResponse:
    url = (
        settings.coordinator_base_url.rstrip("/")
        + "/sourcing/compare"
    )

    payload = request.model_dump(
        mode="json",
        exclude_none=True,
    )

    if not request.line_policies:
        payload.pop("line_policies", None)

    try:
        response = await client.post(
            url,
            json=payload,
            timeout=settings.coordinator_request_timeout_seconds,
        )
    except httpx.HTTPError as exc:
        raise SourcingGatewayError(
            status_code=503,
            code="COORDINATOR_UNAVAILABLE",
            message=(
                "Sourcing comparison is temporarily unavailable"
            ),
        ) from exc

    if response.status_code != 200:
        raise _error_from_response(response)

    try:
        return SourcingCompareResponse.model_validate(
            response.json()
        )
    except Exception as exc:
        raise SourcingGatewayError(
            status_code=502,
            code="INVALID_COORDINATOR_RESPONSE",
            message="Coordinator returned an invalid comparison",
        ) from exc


async def validate(
    client: httpx.AsyncClient,
    settings: Settings,
    option: SourcingValidateRequest,
) -> SourcingValidateResponse:
    url = (
        settings.coordinator_base_url.rstrip("/")
        + "/sourcing/validate"
    )

    try:
        response = await client.post(
            url,
            json=option.model_dump(mode="json"),
            timeout=settings.coordinator_request_timeout_seconds,
        )
    except httpx.HTTPError as exc:
        raise SourcingGatewayError(
            status_code=503,
            code="COORDINATOR_UNAVAILABLE",
            message=(
                "Sourcing validation is temporarily unavailable"
            ),
        ) from exc

    if response.status_code != 200:
        raise _error_from_response(response)

    try:
        return SourcingValidateResponse.model_validate(
            response.json()
        )
    except Exception as exc:
        raise SourcingGatewayError(
            status_code=502,
            code="INVALID_COORDINATOR_RESPONSE",
            message="Coordinator returned an invalid validation",
        ) from exc