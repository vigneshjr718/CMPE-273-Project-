"""Internal only; customer auth, CSRF and snapshot ownership belong to order service."""
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.schemas import ContractModel, Identifier
from app.sourcing import CompareRequest, SourcingError, SourcingOption


class APIError(ContractModel):
    code: str
    message: str


class CompareResponse(ContractModel):
    comparison_incomplete: bool
    options: list[SourcingOption]
    exclusions: dict[Identifier, list[dict[str, str]]]

router = APIRouter(prefix="/sourcing", tags=["sourcing"])


@router.post("/compare", response_model=CompareResponse, responses={
    413: {"model": APIError}, 422: {"model": APIError},
})
async def compare(body: CompareRequest, request: Request):
    return await request.app.state.sourcing.compare(body)


@router.post("/validate", response_model=SourcingOption, responses={
    409: {"model": APIError}, 413: {"model": APIError},
    422: {"model": APIError}, 503: {"model": APIError},
})
async def validate(body: SourcingOption, request: Request):
    return await request.app.state.sourcing.validate(body)


async def sourcing_error(request, error: SourcingError):
    return JSONResponse(status_code=error.status, content={"code": error.code, "message": error.message})
