import asyncio
import logging
from pathlib import Path
from typing import Literal

from fastapi import HTTPException
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from iat_service.iat_app import IATApp
from iat_service.models import (
    IATAppRouters,
    IATRequest,
    IATResponse,
    IATRouterArgs,
    IATServiceConfig,
)
from iat_service.router import IATRouter
from pydantic import ConfigDict, Field, field_validator

from agent_pipeline.run_deposit_agent import ask_deposit_agent
from ingestion_pipeline.parser_class import read_sources, rule_pdf_path


LOGGER = logging.getLogger(__name__)


class ReconciliationRequest(IATRequest):
    model_config = ConfigDict(populate_by_name=True, alias_generator=None)

    message: str = Field(min_length=1, max_length=500)

    @field_validator("message")
    @classmethod
    def validate_message(cls, value):
        message = value.strip()
        if not message:
            raise ValueError("Enter a question or certificate ID.")
        return message


class ReconciliationResponse(IATResponse):
    model_config = ConfigDict(populate_by_name=True, alias_generator=None)

    status: Literal["complete", "review_required"]
    answer: str


class DepositService:
    def __init__(self):
        # Run one request at a time against the local model.
        self.lock = asyncio.Lock()

    async def reconcile(self, request):
        async with self.lock:
            try:
                report = await asyncio.wait_for(
                    ask_deposit_agent(request.message), timeout=420
                )
            except TimeoutError as error:
                raise HTTPException(
                    status_code=504,
                    detail="The agent took too long to respond. Try again.",
                ) from error
            except Exception as error:
                LOGGER.exception("Fixed-deposit agent failed")
                raise HTTPException(
                    status_code=503,
                    detail="The agent could not return a report. Check Oracle and Ollama, then try again.",
                ) from error

        needs_review = any(line.startswith("Review required.") for line in report.splitlines())
        return ReconciliationResponse(
            status="review_required" if needs_review else "complete",
            answer=report,
        )


class ReconciliationRouter(IATRouter):
    async def __call__(self, request: ReconciliationRequest) -> ReconciliationResponse:
        return await self.additional_kwargs["deposit_service"].reconcile(request)


config = IATServiceConfig(
    routers={
        "reconciliation": IATAppRouters(
            label="reconciliation",
            router_class=ReconciliationRouter,
            router_args=IATRouterArgs(
                path="/chat",
                methods=["POST"],
                response_model=ReconciliationResponse,
            ),
            additional_kwargs={"deposit_service": DepositService()},
        )
    },
)
iat_application = IATApp(
    config=config,
    router_args=list(config.routers.values()),
    middlewares=[],
    shutdown_hooks={},
    health_checks_calls={},
)
app = iat_application.app


@app.get("/", include_in_schema=False)
def home():
    return RedirectResponse("/ui/")


@app.get("/rules/{document_id}", include_in_schema=False)
def show_rule_pdf(document_id: str):
    for source in read_sources():
        if (
            source["document_id"] == document_id
            and source["approval_status"] == "APPROVED"
            and source["ingestion_hold"] is False
        ):
            path = rule_pdf_path(source["filename"])
            if path.is_file():
                return FileResponse(path, media_type="application/pdf")
    raise HTTPException(status_code=404, detail="Rule document not found.")


app.mount(
    "/ui",
    StaticFiles(directory=Path(__file__).resolve().parents[1] / "frontend", html=True),
    name="ui",
)
