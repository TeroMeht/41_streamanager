from __future__ import annotations

import asyncio
import logging
import signal
import sys
from contextlib import AsyncExitStack
from datetime import date
from types import SimpleNamespace

from core.log_setup import setup_logging
from core.config import settings
from datapipe import pipeline
from db.connection import connect
from db.initdb import create_day_partitions, create_schema,create_database
from db.selection_snapshot import create_run
from dependencies import close_polygon, create_db_pool, create_polygon
from selectionpipe.runner import run_selection_pipeline

logger = logging.getLogger(__name__)


def init_database() -> None:
    with connect() as conn:
        result = create_schema(conn)
        create_day_partitions(conn, date.today())
        conn.commit()

    for name, created in result.items():
        logger.info("Table %-20s %s", name, "CREATED" if created else "already exists")


async def main() -> None:
    logger.info("41_streamanager starting up")

    if sys.platform != "win32":  # clean shutdown under systemd/Docker
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, asyncio.current_task().cancel
        )

    # pipeline still expects an "app" with .state
    app = SimpleNamespace(state=SimpleNamespace())

    async with AsyncExitStack() as stack:
        pool = await create_db_pool()
        stack.push_async_callback(pool.close)

        polygon = await create_polygon()
        stack.push_async_callback(close_polygon, polygon)

        await pipeline.run(pool, polygon)

if __name__ == "__main__":
    setup_logging()
    try:
        # Database and tables are created if they don't exist yet.
        db_name, created = create_database()
        logger.info("Database '%s' %s", db_name, "CREATED" if created else "already exists")
        
        init_database()
        run_selection_pipeline()

        asyncio.run(main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("41_streamanager stopped")