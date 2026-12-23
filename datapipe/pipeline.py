"""Run the datapipe: universe check, cleanup, backfill, then livestream."""

from __future__ import annotations

import logging
from datetime import date

import asyncpg
from data_sources.polygon.history_source import PolygonSource

from datapipe.historian import backfill_all_symbols
from datapipe.runtime.livestream import run_livestream
from db.partitions import data_cleanup
from db.readers import get_last_backfill_run, load_active_symbol_map
from db.writers import empty_livestream_table, ensure_livestream_speed_columns

logger = logging.getLogger(__name__)


async def run(pool: asyncpg.Pool, polygon: PolygonSource) -> None:
    """Prepare the data, then stream until cancelled or a fatal error."""
    today = date.today()
    logger.info("today = %s", today)

    symbol_map = await load_active_symbol_map(pool)
    if not symbol_map:
        raise RuntimeError("no active symbols -- refusing to start")
    logger.info("%d active symbols", len(symbol_map))

    await data_cleanup(pool, today)
    await ensure_livestream_speed_columns(pool)
    await empty_livestream_table(pool)

    last_daily, last_intraday = await get_last_backfill_run(pool)
    need_daily = last_daily is None or last_daily.date() < today
    need_intraday = last_intraday is None or last_intraday.date() < today

    if need_daily or need_intraday:
        await backfill_all_symbols(
            pool, polygon, today, symbol_map,
            need_daily=need_daily, need_intraday=need_intraday,
        )
        logger.info("Historian backfill complete")
    else:
        logger.info("Backfill already ran today (daily @ %s, intraday @ %s)",
                    last_daily, last_intraday)

    await run_livestream(pool, polygon, symbol_map)