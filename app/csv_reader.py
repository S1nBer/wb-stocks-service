import csv
from dataclasses import dataclass
from pathlib import Path

WAREHOUSE_MAP = {
    "Основной": 282978,
    "Мытищи": 526136,
}

@dataclass
class StockRow:
    barcode: str
    warehouse_id: int
    quantity: int

def read_stocks(path: str) -> tuple[list[StockRow], list[str]]:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"CSV файл не найден: {path}")

    rows: list[StockRow] = []
    errors: list[str] = []

    with p.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader, None)
        if header is None:
            return [], ["Файл пустой"]

        for lineno, raw in enumerate(reader, start=2):
            if not raw or all(not c.strip() for c in raw):
                continue
            if len(raw) < 3:
                errors.append(f"строка {lineno}: ожидалось 3 колонки, получено {len(raw)}")
                continue
            barcode = raw[0].strip()
            wh_name = raw[1].strip()
            qty_raw = raw[2].strip()

            if not barcode.isdigit():
                errors.append(f"строка {lineno}: баркод '{barcode}' не число")
                continue
            
            wh_id = WAREHOUSE_MAP.get(wh_name)
            if not wh_id:
                errors.append(f"строка {lineno}: неизвестный склад '{wh_name}'")
                continue

            try:
                qty = int(qty_raw)
            except ValueError:
                errors.append(f"строка {lineno}: остаток '{qty_raw}' не число")
                continue
            if qty < 0:
                errors.append(f"строка {lineno}: отрицательный остаток {qty}")
                continue
            
            rows.append(StockRow(barcode=barcode, warehouse_id=wh_id, quantity=qty))

    return rows, errors