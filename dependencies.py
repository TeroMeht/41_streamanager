"""Create and close the app's long-lived resources."""

from __future__ import annotations

import asyncpg
from data_sources.polygon.history_source import (
    PolygonSource,
    connect as polygon_connect,
    disconnect as polygon_disconnect,
    from_config as polygon_from_config,
)

from core.config import settings


async def create_db_pool(min_size: int = 2, max_size: int = 20) -> asyncpg.Pool:
    """Create the asyncpg pool. Call once; the caller closes it."""
    return await asyncpg.create_pool(
        dsn=settings.DATABASE_URL,
        min_size=min_size,
        max_size=max_size,
    )


async def create_polygon() -> PolygonSource:
    """Build the PolygonSource and open its HTTP session. Call once."""
    source = polygon_from_config(settings)
    await polygon_connect(source)
    return source


async def close_polygon(source: PolygonSource) -> None:
    """Close the session. Safe to call more than once."""
    await polygon_disconnect(source)