import asyncio
import logging
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from .config import load_settings
from .csv_reader import read_stocks
from .mapping import build_barcode_to_chrt
from .state import AppState, PassResult, state
from .wb_client import WBClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("main")

settings = load_settings()
app = FastAPI(title="WB Stocks Service")
client = WBClient(settings)

# маппинг держим в памяти, обновляем при старте
barcode_to_chrt: dict[str, int] = {}
mapping_ready = asyncio.Event()


async def ensure_warehouse_id() -> int | None:
    if settings.warehouse_id:
        return settings.warehouse_id
    log.warning("WAREHOUSE_ID не задан, пробуем GET /api/v3/warehouses")
    try:
        warehouses = await client.get_warehouses()
        for wh in warehouses:
            log.info("доступный склад: id=%s name=%s", wh.get("id"), wh.get("name"))
        if warehouses:
            log.error("Укажи WAREHOUSE_ID в .env из списка выше и перезапусти сервис")
    except Exception as e:
        log.error("Не удалось получить список складов: %s", e)
    return None


async def run_pass(wh_id: int) -> PassResult:
    result = PassResult(started_at=datetime.now(timezone.utc))
    csv_path = Path(settings.csv_path)

    # 1. проверка устаревания файла
    stale = False
    if not csv_path.exists():
        log.warning("CSV файл отсутствует — режим stale_fallback")
        stale = True
    else:
        age_min = (datetime.now(timezone.utc).timestamp() - csv_path.stat().st_mtime) / 60
        if age_min > settings.stale_threshold_minutes:
            log.warning("CSV файл старше %s мин — режим stale_fallback", settings.stale_threshold_minutes)
            stale = True

    # 2. формируем список (barcode, qty)
    if stale:
        result.mode = "stale_fallback"
        rows = [(bc, 1) for bc in barcode_to_chrt.keys()]
    else:
        result.mode = "normal"
        try:
            parsed, parse_errors = read_stocks(settings.csv_path)
        except Exception as e:
            result.error = f"Ошибка чтения CSV: {e}"
            result.finished_at = datetime.now(timezone.utc)
            return result
        if parse_errors:
            log.warning("Ошибки парсинга CSV: %s", parse_errors)
        rows = [(r.barcode, r.quantity) for r in parsed]

    result.total_items = len(rows)

    # 3. маппинг и отправка батчами по 1000 (лимит WB), но у нас 3k — 3 батча
    payload: list[dict] = []
    for barcode, qty in rows:
        chrt = barcode_to_chrt.get(barcode)
        if chrt is None:
            result.failed.append({"barcode": barcode, "chrtId": None, "reason": "no chrtId mapping"})
            continue
        payload.append({"chrtId": chrt, "amount": qty})

    BATCH = 1000
    for i in range(0, len(payload), BATCH):
        batch = payload[i:i + BATCH]
        attempt = 0
        while True:
            attempt += 1
            try:
                resp = await client.update_stocks(wh_id, batch)
            except Exception as e:
                log.error("Сетевая ошибка при отправке батча: %s", e)
                if attempt >= 3:
                    for it in batch:
                        result.failed.append({"barcode": None, "chrtId": it["chrtId"], "reason": f"network: {e}"})
                    break
                await asyncio.sleep(2 ** attempt)
                continue

            if resp.status_code in (200, 204):
                result.updated += len(batch)
                break
            if resp.status_code == 429:
                log.warning("429 rate limit, backoff")
                await asyncio.sleep(5 * attempt)
                if attempt >= 5:
                    for it in batch:
                        result.failed.append({"barcode": None, "chrtId": it["chrtId"], "reason": "429 limit"})
                    break
                continue
            if 500 <= resp.status_code < 600:
                if attempt >= 3:
                    for it in batch:
                        result.failed.append({"barcode": None, "chrtId": it["chrtId"], "reason": f"5xx: {resp.text[:200]}"})
                    break
                await asyncio.sleep(2 ** attempt)
                continue
            # 4xx — не ретраим
            for it in batch:
                result.failed.append({"barcode": None, "chrtId": it["chrtId"], "reason": f"{resp.status_code}: {resp.text[:200]}"})
            break

    result.finished_at = datetime.now(timezone.utc)
    return result


async def scheduler_loop() -> None:
    await mapping_ready.wait()
    wh_id = await ensure_warehouse_id()
    if wh_id is None:
        log.error("Сервис не может стартовать без WAREHOUSE_ID. Ждём...")
        return
    while True:
        try:
            res = await run_pass(wh_id)
            await state.set_last(res)
            log.info("проход завершён: mode=%s total=%s updated=%s failed=%s",
                     res.mode, res.total_items, res.updated, len(res.failed))
        except Exception as e:
            log.exception("Ошибка прохода: %s", e)
            await state.set_last(PassResult(error=str(e), finished_at=datetime.now(timezone.utc)))
        await asyncio.sleep(60)


@app.on_event("startup")
async def on_startup() -> None:
    async def init_mapping() -> None:
        global barcode_to_chrt
        try:
            barcode_to_chrt = await build_barcode_to_chrt(client)
        except Exception as e:
            log.exception("Не удалось получить маппинг: %s", e)
        mapping_ready.set()

    asyncio.create_task(init_mapping())
    asyncio.create_task(scheduler_loop())


@app.on_event("shutdown")
async def on_shutdown() -> None:
    await client.close()


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    snap = await state.snapshot()
    failed_rows = "".join(
        f"<tr><td>{f.get('barcode') or '-'}</td><td>{f.get('chrtId') or '-'}</td><td>{f.get('reason')}</td></tr>"
        for f in snap.failed[:200]
    )
    return f"""
    <html><head><meta charset="utf-8"><title>WB Stocks</title>
    <style>body{{font-family:system-ui;margin:2rem}}table{{border-collapse:collapse}}td,th{{border:1px solid #ccc;padding:4px 8px}}</style>
    </head><body>
    <h1>Сервис остатков WB</h1>
    <button onclick="fetch('/run-now', {{method:'POST'}}).then(()=>location.reload())" style="padding:10px 20px; font-size:16px; cursor:pointer; margin-bottom:20px;">Запустить проход сейчас</button>
    <p><b>Последний проход:</b> {snap.started_at} — {snap.finished_at}</p>
    <p><b>Режим:</b> {snap.mode}</p>
    <p><b>Всего товаров:</b> {snap.total_items}</p>
    <p><b>Обновлено:</b> {snap.updated}</p>
    <p><b>Не прошло:</b> {len(snap.failed)}</p>
    {f"<p style='color:red'><b>Ошибка:</b> {snap.error}</p>" if snap.error else ""}
    <h2>Не прошло</h2>
    <table><tr><th>Баркод</th><th>chrtId</th><th>Причина</th></tr>{failed_rows}</table>
    </body></html>
    """


@app.get("/health")
async def health() -> dict:
    return {"ok": True, "mapping_size": len(barcode_to_chrt)}

@app.post("/run-now")
async def run_now():
    wh_id = await ensure_warehouse_id()
    if not wh_id:
        return {"ok": False, "error": "WAREHOUSE_ID is not set"}
    
    res = await run_pass(wh_id)
    await state.set_last(res)
    return {
        "ok": True, 
        "mode": res.mode, 
        "updated": res.updated, 
        "failed": len(res.failed)
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app.main:app", host="0.0.0.0", port=settings.web_port, reload=False)