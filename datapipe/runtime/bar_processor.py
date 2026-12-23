from __future__ import annotations

import logging
from typing import Awaitable, Callable

import asyncpg

from db.writers import insert_livestream_bar
from indicators.speed import SpeedStore, SpeedValue
from indicators.session_state import SessionStore
from datapipe.schemas import CandleRow

logger = logging.getLogger(__name__)




async def process_bar(
    pool: asyncpg.Pool,
    store: SessionStore,
    bar: CandleRow,
    speed_store: SpeedStore,
) -> CandleRow:
    """
    Enrich ``bar`` via session state, add speed, persist to livestream,
    fire sink.

    Returns the enriched CandleRow so callers doing synchronous follow-up
    work (unit tests) can inspect the same object the sink saw.
    """
    st = store.get(bar.symbol)
    enriched = st.apply_bar(bar)
    speed = speed_store.update(enriched)

    await insert_livestream_bar(pool, enriched, speed)

    return enriched
