from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import FileResponse

UI_DIR = Path(__file__).resolve().parent
PAGES_DIR = UI_DIR / "pages"
STATIC_DIR = UI_DIR / "static"

ui_router = APIRouter(include_in_schema=False)


def _page(name: str) -> FileResponse:
    return FileResponse(PAGES_DIR / name, media_type="text/html")


@ui_router.get("/")
async def landing_page() -> FileResponse:
    return _page("landing.html")


@ui_router.get("/playground")
async def playground_page() -> FileResponse:
    return _page("playground.html")


@ui_router.get("/telemetry")
@ui_router.get("/dashboard")
async def telemetry_page() -> FileResponse:
    return _page("telemetry.html")


@ui_router.get("/benchmarks")
async def benchmarks_page() -> FileResponse:
    return _page("benchmarks.html")
