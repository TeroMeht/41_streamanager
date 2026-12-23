from __future__ import annotations
import logging

import asyncio
from datetime import date, timedelta


import pandas as pd

from core.config import settings

from data_sources.polygon.history_source import open_history

from db.connection import connect
from db.initdb import create_database,create_schema
from db.selection_snapshot import create_run, fail_run, finish_run, save_results
from db.active_symbols import update_active_symbols
from selectionpipe import fetch
from selectionpipe.filters import filter_liquidity, filter_market_cap, filter_price



log = logging.getLogger(__name__)




def _lookback_days(today: date, n: int) -> list[date]:
    """The n calendar days before today, newest first."""
    return [today - timedelta(days=i) for i in range(1, n + 1)]


async def collect(today: date) -> dict:

    
    """All stages. Fetching is async, the filters in between are plain functions."""
    universe = fetch.fetch_universe()
    log.info("Universe: %d tickers", len(universe))


    async with open_history() as hist: # this open history will now manage client connection to polygon and will be used for all fetches in this run.
        prices = await fetch.fetch_prices(hist)

        s1 = filter_price(universe, 
                          prices, 
                          settings.MIN_PRICE)
        
        log.info("Price filter:      kept %d, dropped %d", len(s1.kept), len(s1.dropped))

        details = await fetch.fetch_details(hist, list(s1.kept["symbol"]))

        s2 = filter_market_cap(s1.kept, 
                               details, 
                               settings.MIN_MARKET_CAP)
    
        log.info("Market cap filter: kept %d, dropped %d", len(s2.kept), len(s2.dropped))

        days = _lookback_days(today, settings.LOOKBACK_DAYS)
        bars, trading_days, failed_days = await fetch.fetch_daily_bars(hist, days, set(s2.kept["symbol"]))



    s3 = filter_liquidity(
        s2.kept, bars,
        min_adv=settings.MIN_ADV_DOLLAR,
        atr_period=settings.ATR_PERIOD,
        min_atr_pct=settings.MIN_ATR_PCT,
    )
    log.info("Liquidity/ATR:     kept %d, dropped %d", len(s3.kept), len(s3.dropped))

    dropped = pd.concat([s1.dropped, s2.dropped, s3.dropped], ignore_index=True)
    return {
        "universe_size": len(universe),
        "final": s3.kept,
        "dropped": dropped,
        "trading_days": trading_days,
        "failed_days": failed_days,
    }


def run_selection_pipeline() -> None:
    today = date.today()
    config = {   # only parameters that affect the result, no secrets
        key: getattr(settings, key)
        for key in ("MIN_PRICE", "MIN_MARKET_CAP", "LOOKBACK_DAYS",
                    "MIN_ADV_DOLLAR", "ATR_PERIOD", "MIN_ATR_PCT")
    }

    with connect() as conn:
        run_id = create_run(conn, today, config)
        conn.commit()
    log.info("Started selection run %d", run_id)

    try:
        out = asyncio.run(collect(today))
        final, dropped = out["final"], out["dropped"]
        if final.empty:
            raise RuntimeError("No symbols passed the filters, refusing to replace the universe")

        counts = {
            "input": out["universe_size"],
            "final": len(final),
            **dropped["reason"].value_counts().to_dict(),
        }
        if out["failed_days"]:
            log.warning("%d days failed, ADV may be understated", len(out["failed_days"]))

        all_rows = pd.concat([
            final.assign(passed=True, drop_reason=None),
            dropped.rename(columns={"reason": "drop_reason"}).assign(passed=False),
        ], ignore_index=True)

        with connect() as conn:   # one transaction: snapshot + universe + status
            save_results(conn, run_id, all_rows)
            deleted, inserted = update_active_symbols(conn, final)
            finish_run(conn, run_id, out["trading_days"], out["failed_days"], counts)
            conn.commit()

        log.info("Run %d: %s", run_id, counts)
        log.info("active_symbols: deleted %d, inserted %d", deleted, inserted)

    except Exception as e:
        with connect() as conn:
            fail_run(conn, run_id, repr(e))
            conn.commit()
        raise