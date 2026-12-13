"""Спільні допоміжні функції для HTTP."""
from __future__ import annotations

import aiohttp


async def read_body(resp: aiohttp.ClientResponse, limit: int) -> bytes:
    """Читає тіло відповіді повністю, але не більше limit байтів.

    Увага: resp.content.read(n) в aiohttp повертає лише те, що вже надійшло
    (до n байтів), а не все тіло. Через це великі сторінки та стрічки
    обрізались, і feedparser перемикався на неправильне кодування.
    """
    chunks, total = [], 0
    async for chunk in resp.content.iter_chunked(65536):
        chunks.append(chunk)
        total += len(chunk)
        if total >= limit:
            break
    return b"".join(chunks)[:limit]
