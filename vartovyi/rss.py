"""Стеження за RSS/Atom-стрічками. Побачені записи зберігаються в SQLite,
тому після перезапуску бот не повторює старі новини."""
from __future__ import annotations

import asyncio
import hashlib
import html
import logging
import re
import sqlite3
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional

import aiohttp
import feedparser

log = logging.getLogger("vartovyi.rss")

B, C, R = "\x02", "\x03", "\x0f"

# Колір тегу категорії в IRC (номери кольорів mIRC)
CATEGORY_COLORS = {
    "програмування": "12",   # синій
    "кібербезпека": "04",    # червоний
    "електроніка": "07",     # помаранчевий
    "ші": "06",              # фіолетовий
}

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")


def clean(text: str, limit: int = 220) -> str:
    text = html.unescape(_TAG_RE.sub("", text or ""))
    text = _WS_RE.sub(" ", text).strip()
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


@dataclass
class FeedStatus:
    last_ok: float = 0.0
    last_error: str = ""
    errors: int = 0
    announced: int = 0


SayFn = Callable[[str], Awaitable[None]]


class RSSWatcher:
    def __init__(self, cfg: dict, say: SayFn):
        self.cfg = cfg
        self.say = say
        self.feeds: List[dict] = cfg.get("feeds", [])
        self.status: Dict[str, FeedStatus] = {f["url"]: FeedStatus() for f in self.feeds}
        self.db = sqlite3.connect(cfg.get("db_path", "vartovyi.db"))
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS seen (
                feed TEXT NOT NULL, item TEXT NOT NULL, ts REAL NOT NULL,
                PRIMARY KEY (feed, item));
            CREATE TABLE IF NOT EXISTS feed_meta (
                feed TEXT PRIMARY KEY, etag TEXT, modified TEXT, initialized INTEGER DEFAULT 0);
        """)
        self.db.commit()
        self._session: Optional[aiohttp.ClientSession] = None
        self._lock = asyncio.Lock()

    # ---------- база ----------

    def _meta(self, url: str):
        row = self.db.execute(
            "SELECT etag, modified, initialized FROM feed_meta WHERE feed=?", (url,)).fetchone()
        return row or (None, None, 0)

    def _set_meta(self, url: str, etag, modified, initialized: int) -> None:
        self.db.execute(
            "INSERT INTO feed_meta(feed, etag, modified, initialized) VALUES(?,?,?,?) "
            "ON CONFLICT(feed) DO UPDATE SET etag=excluded.etag, modified=excluded.modified, "
            "initialized=excluded.initialized", (url, etag, modified, initialized))

    def _is_seen(self, url: str, item: str) -> bool:
        return self.db.execute(
            "SELECT 1 FROM seen WHERE feed=? AND item=?", (url, item)).fetchone() is not None

    def _mark_seen(self, url: str, item: str) -> None:
        self.db.execute("INSERT OR IGNORE INTO seen VALUES(?,?,?)", (url, item, time.time()))

    def prune(self, days: int = 120) -> None:
        self.db.execute("DELETE FROM seen WHERE ts < ?", (time.time() - days * 86400,))
        self.db.commit()

    # ---------- завантаження ----------

    @staticmethod
    def _item_id(e) -> str:
        key = e.get("id") or e.get("link") or (e.get("title", "") + e.get("published", ""))
        return hashlib.sha1(key.encode("utf-8", "replace")).hexdigest()

    async def _fetch(self, feed: dict) -> Optional[list]:
        url = feed["url"]
        etag, modified, _ = self._meta(url)
        headers = {}
        if etag:
            headers["If-None-Match"] = etag
        if modified:
            headers["If-Modified-Since"] = modified
        timeout = aiohttp.ClientTimeout(total=30)
        async with self._session.get(url, headers=headers, timeout=timeout) as r:
            if r.status == 304:
                return []
            if r.status != 200:
                raise RuntimeError(f"HTTP {r.status}")
            body = await r.content.read(5_000_000)
            new_etag, new_mod = r.headers.get("ETag"), r.headers.get("Last-Modified")
        parsed = await asyncio.get_running_loop().run_in_executor(None, feedparser.parse, body)
        if parsed.bozo and not parsed.entries:
            raise RuntimeError(f"не вдалося розібрати стрічку: {parsed.get('bozo_exception')}")
        _, _, init = self._meta(url)
        self._set_meta(url, new_etag, new_mod, init)
        return parsed.entries

    async def poll_feed(self, feed: dict) -> int:
        url = feed["url"]
        st = self.status.setdefault(url, FeedStatus())
        try:
            entries = await self._fetch(feed)
        except Exception as e:
            st.errors += 1
            st.last_error = str(e)[:120] or e.__class__.__name__
            log.warning("Стрічка %s: %s", feed.get("name", url), st.last_error)
            return 0
        st.errors, st.last_error, st.last_ok = 0, "", time.time()
        if not entries:
            self.db.commit()
            return 0

        etag, modified, initialized = self._meta(url)
        new = [e for e in entries if not self._is_seen(url, self._item_id(e))]
        for e in new:
            self._mark_seen(url, self._item_id(e))

        if not initialized:
            # перший запуск: лише запам'ятовуємо, щоб не засипати канал архівом
            self._set_meta(url, etag, modified, 1)
            self.db.commit()
            log.info("Стрічка %s ініціалізована (%d записів)", feed.get("name", url), len(entries))
            return 0
        self.db.commit()

        limit = int(feed.get("max_items", self.cfg.get("max_items_per_feed", 3)))
        # стрічки зазвичай від нових до старих — оголошуємо найсвіжіші, у хронологічному порядку
        to_announce = list(reversed(new[:limit]))
        for e in to_announce:
            await self.say(self.format(feed, e))
        if len(new) > limit:
            await self.say(f"{C}14… і ще {len(new) - limit} з «{feed.get('name', url)}»{R}")
        st.announced += len(to_announce)
        return len(to_announce)

    def format(self, feed: dict, e) -> str:
        cat = feed.get("category", "")
        color = CATEGORY_COLORS.get(cat.lower(), "14")
        tag = f"{C}{color}{B}[{cat}]{B}{R} " if cat else ""
        title = clean(e.get("title", "(без назви)"))
        link = e.get("link", "")
        return f"{tag}{B}{feed.get('name', '')}{B}: {title} {C}14{link}{R}"

    async def poll_all(self) -> int:
        async with self._lock:
            if self._session is None or self._session.closed:
                self._session = aiohttp.ClientSession(headers={
                    "User-Agent": "Mozilla/5.0 (compatible; vartovyi-rss/1.0)"})
            sem = asyncio.Semaphore(5)

            async def one(f):
                async with sem:
                    return await self.poll_feed(f)
            counts = await asyncio.gather(*(one(f) for f in self.feeds))
            return sum(counts)

    async def loop(self) -> None:
        interval = int(self.cfg.get("interval", 900))
        await asyncio.sleep(20)
        n = 0
        while True:
            try:
                await self.poll_all()
                n += 1
                if n % 96 == 0:
                    self.prune()
            except Exception:
                log.exception("Помилка циклу RSS")
            await asyncio.sleep(interval)

    def report(self) -> List[str]:
        lines = []
        for f in self.feeds:
            st = self.status.get(f["url"], FeedStatus())
            if st.last_error:
                mark = f"{C}04✘{R}"
                info = f"помилка ({st.errors}×): {st.last_error}"
            elif st.last_ok:
                mark = f"{C}03✔{R}"
                info = f"ок, оголошено за сесію: {st.announced}"
            else:
                mark, info = "…", "ще не перевірялась"
            lines.append(f"{mark} [{f.get('category', '-')}] {f.get('name', f['url'])} — {info}")
        return lines or ["Стрічок не налаштовано."]

    async def close(self) -> None:
        if self._session:
            await self._session.close()
        self.db.close()
