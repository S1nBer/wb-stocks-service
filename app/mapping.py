import logging

from .wb_client import WBClient

log = logging.getLogger("mapping")


async def build_barcode_to_chrt(client: WBClient) -> dict[str, int]:
    """Итерируется по всем карточкам через cursor, собирает skus->chrtID."""
    mapping: dict[str, int] = {}
    cursor: dict | None = None
    page = 0

    while True:
        page += 1
        data = await client.get_cards_page(cursor=cursor, limit=100)
        cards = data.get("cards", [])
        log.info("mapping: страница %s, карточек=%s", page, len(cards))
        for card in cards:
            for size in card.get("sizes", []):
                chrt = size.get("chrtID")
                for sku in size.get("skus", []) or []:
                    if chrt is not None and sku:
                        mapping[str(sku)] = int(chrt)
        cursor = data.get("cursor")
        if not cursor or not cards:
            break
        # защита от бесконечного цикла
        if page > 200:
            log.warning("mapping: превышено 200 страниц, останавливаемся")
            break

    log.info("mapping: собрано %s баркодов", len(mapping))
    return mapping