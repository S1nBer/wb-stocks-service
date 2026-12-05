import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    wb_token: str
    content_api_base: str
    marketplace_api_base: str
    common_api_base: str
    warehouse_id: int | None
    csv_path: str
    stale_threshold_minutes: int
    request_interval_sec: float
    burst_limit: int
    web_port: int


def load_settings() -> Settings:
    wh = os.getenv("WAREHOUSE_ID", "").strip()
    return Settings(
        wb_token=os.getenv("WB_TOKEN", "").strip(),
        content_api_base=os.getenv("CONTENT_API_BASE", "https://content-api.essentq.ru").rstrip("/"),
        marketplace_api_base=os.getenv("MARKETPLACE_API_BASE", "https://marketplace-api.essentq.ru").rstrip("/"),
        common_api_base=os.getenv("COMMON_API_BASE", "https://common-api.essentq.ru").rstrip("/"),
        warehouse_id=int(wh) if wh.isdigit() else None,
        csv_path=os.getenv("CSV_PATH", "./data/stocks.csv"),
        stale_threshold_minutes=int(os.getenv("STALE_THRESHOLD_MINUTES", "60")),
        request_interval_sec=float(os.getenv("REQUEST_INTERVAL_SEC", "0.2")),
        burst_limit=int(os.getenv("BURST_LIMIT", "20")),
        web_port=int(os.getenv("WEB_PORT", "8080")),
    )