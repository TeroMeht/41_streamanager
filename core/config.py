from pathlib import Path
from pydantic_settings import BaseSettings
import os
from data_sources.polygon._config import PolygonSourceConfig

class Settings(PolygonSourceConfig,BaseSettings):

    # --- Database ---
    DATABASE_URL:str

    # --- Stock universe filter thresholds ---
    MIN_PRICE:       float
    MIN_MARKET_CAP:  int
    MIN_ADV_DOLLAR:  int
    LOOKBACK_DAYS:   int
    ATR_PERIOD: int
    MIN_ATR_PCT: float



    # Backfill parameters
    INTRADAY_BACKFILL_DAYS:int    
    DAILY_BACKFILL_DAYS:int
        
    # Indicator parameters
    RVOL_SAMPLE_SESSIONS:int
    ATR_SAMPLE_SESSIONS:int

    SMA200_SAMPLE_SESSIONS:int

    class Config:
        env_file = Path(os.getenv("ENV_REPO", "C:/codebase/env-repo")) / "41_streamanager.env"
        env_file_encoding = "utf-8"
        case_sensitive = True
        extra = "ignore"

        

settings = Settings()
