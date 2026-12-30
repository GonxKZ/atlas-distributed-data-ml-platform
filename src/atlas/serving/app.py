"""The service through HTTP. It has no key and no limit of requests yet, so it is only for a network that is trusted."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from importlib.metadata import version

from fastapi import FastAPI, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from atlas.core.errors import ConfigurationError, ConflictError
from atlas.core.predictions import Prediction, PredictionRequest
from atlas.runtime import Runtime
from atlas.serving.predictor import Predictor
from atlas.serving.settings import ServingSettings

_log = logging.getLogger(__name__)


def create(runtime: Runtime) -> FastAPI:
    predictor, seconds = Predictor(runtime), ServingSettings().refresh_seconds

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncGenerator[None]:
        asking = asyncio.create_task(_ask_for_changes(predictor, seconds))
        yield
        asking.cancel()

    # The pages of documentation bring their scripts from another site. The schema is still in /openapi.json.
    app = FastAPI(title="Atlas", version=version("atlas-platform"), lifespan=lifespan, docs_url=None, redoc_url=None)

    @app.post("/v1/predictions")
    def predict(request: PredictionRequest) -> Prediction:  # pyright: ignore[reportUnusedFunction]
        return predictor.predict(request)

    @app.get("/health")
    def health() -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        return {"status": "alive"}

    @app.get("/ready")
    def ready() -> dict[str, int | None]:  # pyright: ignore[reportUnusedFunction]
        if not predictor.ready:
            raise ConfigurationError("there is nothing to answer with yet")
        return {"version": predictor.version}

    @app.exception_handler(RequestValidationError)
    def refused(_: Request, error: RequestValidationError) -> Response:  # pyright: ignore[reportUnusedFunction]
        """Which field is wrong and why, without what came in it: half a surrogate pair or a NaN cannot be sent back."""
        problems = [{name: problem[name] for name in ("type", "loc", "msg")} for problem in error.errors()]
        return Response(json.dumps({"detail": problems}), status.HTTP_422_UNPROCESSABLE_CONTENT, media_type="application/json")

    @app.exception_handler(ConflictError)
    def conflict(_: Request, error: Exception) -> JSONResponse:  # pyright: ignore[reportUnusedFunction]
        return JSONResponse({"detail": str(error)}, status.HTTP_409_CONFLICT)

    @app.exception_handler(ConfigurationError)
    def unavailable(_: Request, error: Exception) -> JSONResponse:  # pyright: ignore[reportUnusedFunction]
        return JSONResponse({"detail": str(error)}, status.HTTP_503_SERVICE_UNAVAILABLE)

    return app


async def _ask_for_changes(predictor: Predictor, seconds: float) -> None:
    while True:
        await asyncio.sleep(seconds)
        try:
            await asyncio.to_thread(predictor.refresh)
        except Exception:  # what is in memory still answers
            _log.warning("the version in service could not be read", exc_info=True)
