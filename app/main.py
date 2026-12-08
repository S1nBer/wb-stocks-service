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

barcode_to_chrt: dict[str, int] = {}
mapping_ready = asyncio.Event()

# Загружаем коды маркировки из файла
SGTIN_CODES = []
sgtin_path = Path("data/sgtin_codes.txt")
if sgtin_path.exists():
    with sgtin_path.open("r", encoding="utf-8") as f:
        SGTIN_CODES = [line.strip().replace('\u001d', '') for line in f if line.strip()]
    log.info(f"Загружено {len(SGTIN_CODES)} кодов маркировки")
else:
    log.warning("Файл data/sgtin_codes.txt не найден! Маркировка работать не будет.")

# Защита от повторного назначения кода (храним ID заказов, которым уже выдали код)
processed_orders = set()

async def ensure_warehouse_id() -> int | None:
    # В новой логике у нас несколько складов, поэтому эта функция больше не нужна,
    # но оставим её для совместимости (возвращает первый склад из .env)
    return settings.warehouse_id

async def run_pass(wh_id: int | None = None) -> PassResult:
    result = PassResult(started_at=datetime.now(timezone.utc))
    csv_path = Path(settings.csv_path)

    stale = False
    if not csv_path.exists():
        stale = True
    else:
        age_min = (datetime.now(timezone.utc).timestamp() - csv_path.stat().st_mtime) / 60
        if age_min > settings.stale_threshold_minutes:
            stale = True

    # Формируем словарь: {warehouse_id: [(barcode, qty), ...]}
    payload_by_wh: dict[int, list[tuple[str, int]]] = {}

    if stale:
        result.mode = "stale_fallback"
        # Если файла нет, шлём всем 1 на все известные склады
        for wh in [282978, 526136]:
            payload_by_wh[wh] = [(bc, 1) for bc in barcode_to_chrt.keys()]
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
        
        for r in parsed:
            payload_by_wh.setdefault(r.warehouse_id, []).append((r.barcode, r.quantity))

    total_sent = 0
    # Отправляем отдельно для каждого склада
    for wh_id, rows in payload_by_wh.items():
        result.total_items += len(rows)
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
                
                for it in batch:
                    result.failed.append({"barcode": None, "chrtId": it["chrtId"], "reason": f"{resp.status_code}: {resp.text[:200]}"})
                break

    result.finished_at = datetime.now(timezone.utc)
    return result

async def scheduler_loop() -> None:
    await mapping_ready.wait()
    while True:
        try:
            res = await run_pass()
            await state.set_last(res)
            log.info("проход завершён: mode=%s total=%s updated=%s failed=%s",
                     res.mode, res.total_items, res.updated, len(res.failed))
        except Exception as e:
            log.exception("Ошибка прохода: %s", e)
            await state.set_last(PassResult(error=str(e), finished_at=datetime.now(timezone.utc)))
        await asyncio.sleep(60)

# --- ФОНОВАЯ ЗАДАЧА ДЛЯ ЗАКАЗОВ ---
async def orders_loop():
    log.info("Запущен цикл обработки заказов и маркировки")
    while True:
        try:
            # 1. Получаем новые заказы
            orders = await client.get_new_orders()
            if not orders:
                await asyncio.sleep(30)
                continue

            for order in orders:
                order_id = order.get("id")
                if order_id in processed_orders:
                    continue # Уже обработан

                # Проверяем, есть ли баркоды, требующие маркировки
                # В API заказов skus могут быть в order["skus"] или order["items"]
                order_skus = order.get("skus", [])
                
                # Если есть свободные коды и заказ подходит:
                if SGTIN_CODES and order.get("supplierStatus") == "confirm":
                    sgtin = SGTIN_CODES.pop(0)
                    await asyncio.sleep(3)  # Увеличили паузу
                    resp = await client.set_order_sgtin(order_id, sgtin)
                    if resp.status_code in (200, 204):
                        log.info(f"✅ Код {sgtin} закреплен за заказом {order_id}")
                        processed_orders.add(order_id)
                    else:
                        log.error(f"❌ Ошибка закрепления кода за {order_id}: {resp.text}")
                        SGTIN_CODES.insert(0, sgtin)
                elif SGTIN_CODES:
                    log.info(f"Заказ {order_id} пропущен: статус {order.get('supplierStatus')} (нужен confirm)")

        except Exception as e:
            log.error(f"Ошибка в цикле заказов: {e}")
        
        await asyncio.sleep(30) # Опрос каждые 30 секунд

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
    asyncio.create_task(orders_loop()) # Запуск обработки заказов

@app.on_event("shutdown")
async def on_shutdown() -> None:
    await client.close()

@app.post("/run-now")
async def run_now():
    res = await run_pass()
    await state.set_last(res)
    return {"ok": True, "mode": res.mode, "updated": res.updated, "failed": len(res.failed)}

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
    return {"ok": True, "mapping_size": len(barcode_to_chrt), "sgtin_left": len(SGTIN_CODES)}