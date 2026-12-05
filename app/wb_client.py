import asyncio
import json
import logging
import time

import httpx

from .config import Settings

log = logging.getLogger("wb_client")


class RateLimiter:
    """Глобальный лимитер: не чаще одного запроса в interval_sec, с burst-окном."""

    def __init__(self, interval_sec: float, burst: int) -> None:
        self.interval = interval_sec
        self.burst = burst
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            now = time.monotonic()
            # соблюдаем интервал между запросами
            sleep_for = self.interval - (now - self._last)
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            self._last = time.monotonic()


class WBClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.limiter = RateLimiter(settings.request_interval_sec, settings.burst_limit)
        self._client = httpx.AsyncClient(timeout=30.0)

    async def close(self) -> None:
        await self._client.aclose()

    def _headers(self) -> dict:
        return {"Authorization": self.settings.wb_token, "Content-Type": "application/json"}

    def _log_request(self, method: str, url: str, body: dict | None, resp: httpx.Response | None, err: str | None) -> None:
        safe_headers = {"Authorization": "***", "Content-Type": "application/json"}
        log.info("→ %s %s headers=%s body=%s", method, url, safe_headers, json.dumps(body, ensure_ascii=False) if body else None)
        if resp is not None:
            log.info("← %s %s status=%s body=%s", method, url, resp.status_code, resp.text[:2000])
        if err:
            log.error("!! %s %s error=%s", method, url, err)

    async def _request(self, method: str, url: str, body: dict | None = None) -> httpx.Response:
        await self.limiter.wait()
        try:
            resp = await self._client.request(method, url, headers=self._headers(), json=body)
            self._log_request(method, url, body, resp, None)
            return resp
        except Exception as e:
            self._log_request(method, url, body, None, str(e))
            raise

    async def get_cards_page(self, cursor: dict | None = None, limit: int = 100) -> dict:
        url = f"{self.settings.content_api_base}/content/v2/get/cards/list"
        body = {
            "settings": {
                "cursor": {"limit": limit, **(cursor or {})},
                "filter": {"withPhoto": -1},
            }
        }
        resp = await self._request("POST", url, body)
        resp.raise_for_status()
        return resp.json()

    async def get_warehouses(self) -> list[dict]:
        url = f"{self.settings.marketplace_api_base}/api/v3/warehouses"
        resp = await self._request("GET", url)
        resp.raise_for_status()
        return resp.json()

    async def update_stocks(self, warehouse_id: int, items: list[dict]) -> httpx.Response:
        """items: [{"chrtId": int, "amount": int}] — до 1000 за запрос."""
        url = f"{self.settings.marketplace_api_base}/api/v3/stocks/{warehouse_id}"
        body = {"stocks": items}
        return await self._request("PUT", url, body)