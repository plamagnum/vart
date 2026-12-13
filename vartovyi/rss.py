"""Стеження за RSS/Atom-стрічками. Побачені записи зберігаються в SQLite,
тому після перезапуску бот не повторює старі новини."""
from __future__ import annotations

import asyncio
import calendar
import hashlib
import html
import logging
import re
import sqlite3
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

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

# Канонічне написання відомих категорій (для !addfeed без урахування регістру)
CANONICAL_CATEGORIES = {
    "програмування": "Програмування",
    "кібербезпека": "Кібербезпека",
    "електроніка": "Електроніка",
    "ші": "ШІ",
}

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")


# Кодування, якими найчастіше помилково читають UTF-8 (сайтом або парсером)
_MOJIBAKE_CODECS = ("cp1252", "cp1250", "iso8859-2", "latin-1", "cp1251")
_NON_ASCII_RUN = re.compile(r"[^\x00-\x7f]{2,}")


def _to_bytes(run: str, enc: str) -> Tuple[bytes, int]:
    """Як run.encode(enc), але керівні символи U+0080–U+009F перетворюються
    на відповідні байти: так поводяться Windows і браузери з байтами,
    яких немає в кодуванні (напр. 0x81 у cp1250). Повертає ще й кількість таких замін."""
    out, passthrough = bytearray(), 0
    for ch in run:
        try:
            out += ch.encode(enc)
        except UnicodeEncodeError:
            if 0x80 <= ord(ch) <= 0x9F:
                out.append(ord(ch))
                passthrough += 1
            else:
                raise
    return bytes(out), passthrough


def _case_anomalies(text: str) -> int:
    """Скільки великих літер стоїть одразу після малих («нОвая») — ознака не того кодування."""
    return sum(1 for a, b in zip(text, text[1:]) if a.islower() and b.isupper())


def _fix_run(m: "re.Match") -> str:
    run = m.group(0)
    best = None
    for i, enc in enumerate(_MOJIBAKE_CODECS):
        try:
            raw, passthrough = _to_bytes(run, enc)
            fixed = raw.decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
        if fixed == run or any(0x80 <= ord(c) <= 0x9F or c == "\ufffd" for c in fixed):
            continue
        score = (_case_anomalies(fixed), passthrough, i)
        if best is None or score < best[0]:
            best = (score, fixed)
    return best[1] if best else run


def fix_mojibake(text: str) -> str:
    """Виправляє «кракозябри» на зразок «Đ˝ĐľĐ˛Đ°ŃŹ» → «новая», «â€”» → «—».

    Кожну послідовність не-ASCII символів пробуємо перекодувати назад у байти
    поширеними однобайтовими кодуваннями і прочитати як UTF-8. Нормальний текст
    (кирилиця, «café», «Łódź») так не перекодовується, тому залишається як є.
    """
    if not text or text.isascii():
        return text
    return _NON_ASCII_RUN.sub(_fix_run, text)


def clean(text: str, limit: int = 220) -> str:
    text = fix_mojibake(html.unescape(_TAG_RE.sub("", text or "")))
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
        self.db = sqlite3.connect(cfg.get("db_path", "vartovyi.db"))
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS seen (
                feed TEXT NOT NULL, item TEXT NOT NULL, ts REAL NOT NULL,
                PRIMARY KEY (feed, item));
            CREATE TABLE IF NOT EXISTS feed_meta (
                feed TEXT PRIMARY KEY, etag TEXT, modified TEXT, initialized INTEGER DEFAULT 0);
            -- стрічки, додані командою !addfeed
            CREATE TABLE IF NOT EXISTS user_feeds (
                url TEXT PRIMARY KEY, name TEXT NOT NULL, category TEXT NOT NULL,
                added_by TEXT, added_at REAL);
            -- стрічки з config.toml, вимкнені командою !delfeed
            CREATE TABLE IF NOT EXISTS disabled_feeds (url TEXT PRIMARY KEY);
        """)
        self.db.commit()
        self.feeds: List[dict] = self._load_feeds()
        self.status: Dict[str, FeedStatus] = {f["url"]: FeedStatus() for f in self.feeds}
        self._session: Optional[aiohttp.ClientSession] = None
        self._lock = asyncio.Lock()
        self._news_lock = asyncio.Lock()

    # ---------- список стрічок ----------

    def _load_feeds(self) -> List[dict]:
        disabled = {r[0] for r in self.db.execute("SELECT url FROM disabled_feeds")}
        feeds, urls = [], set()
        for f in self.cfg.get("feeds", []):
            if f["url"] in disabled or f["url"] in urls:
                continue
            feeds.append(dict(f, source="config"))
            urls.add(f["url"])
        for url, name, cat, by in self.db.execute(
                "SELECT url, name, category, added_by FROM user_feeds ORDER BY added_at"):
            if url not in urls:
                feeds.append({"url": url, "name": name, "category": cat,
                              "source": "irc", "added_by": by})
                urls.add(url)
        return feeds

    def _find(self, query: str) -> Tuple[Optional[dict], str]:
        """Пошук стрічки за номером зі списку !feeds, назвою або URL."""
        q = query.strip()
        if q.isdigit():
            i = int(q)
            if 1 <= i <= len(self.feeds):
                return self.feeds[i - 1], ""
            return None, f"Немає стрічки з номером {i} (усього {len(self.feeds)})."
        ql = q.lower()
        for f in self.feeds:
            if f["url"] == q or f.get("name", "").lower() == ql:
                return f, ""
        hits = [f for f in self.feeds if ql in f.get("name", "").lower()]
        if len(hits) == 1:
            return hits[0], ""
        if hits:
            names = ", ".join(f.get("name", "?") for f in hits[:5])
            return None, f"Під «{q}» підходить кілька стрічок: {names}. Уточни або вкажи номер."
        return None, f"Стрічку «{q}» не знайдено. Номери видно в !feeds."

    async def add_feed(self, category: str, url: str, name: str, added_by: str) -> str:
        u = urlparse(url)
        if u.scheme not in ("http", "https") or not u.netloc:
            return "Адреса має починатися з http:// або https://"
        if any(f["url"] == url for f in self.feeds):
            return "Ця стрічка вже є в списку."
        category = CANONICAL_CATEGORIES.get(category.lower(), category)[:30]

        self._ensure_session()
        try:
            status, body, _ = await self._download(url)
            if status != 200:
                return f"Не вдалося завантажити стрічку: HTTP {status}"
            parsed = await asyncio.get_running_loop().run_in_executor(None, feedparser.parse, body)
        except Exception as e:
            return f"Не вдалося завантажити стрічку: {str(e)[:120] or e.__class__.__name__}"
        if not parsed.entries:
            hint = " Схоже, це звичайна сторінка, а не RSS/Atom." if parsed.bozo else ""
            return "За цією адресою немає записів стрічки." + hint

        name = clean(name or parsed.feed.get("title", "") or u.netloc, 60)
        # запам'ятовуємо наявні записи, щоб не засипати канал архівом
        for e in parsed.entries:
            self._mark_seen(url, self._item_id(e))
        self._set_meta(url, None, None, 1)
        self.db.execute("DELETE FROM disabled_feeds WHERE url=?", (url,))
        in_config = any(f["url"] == url for f in self.cfg.get("feeds", []))
        if in_config:
            feed = next(dict(f, source="config") for f in self.cfg["feeds"] if f["url"] == url)
        else:
            self.db.execute(
                "INSERT OR REPLACE INTO user_feeds VALUES(?,?,?,?,?)",
                (url, name, category, added_by, time.time()))
            feed = {"url": url, "name": name, "category": category,
                    "source": "irc", "added_by": added_by}
        self.db.commit()
        self.feeds.append(feed)
        self.status[url] = FeedStatus(last_ok=time.time())
        num = len(self.feeds)
        return (f"Додано №{num}: [{feed['category']}] {feed['name']} — {len(parsed.entries)} записів "
                f"у стрічці. Нові з'являтимуться в {self.cfg.get('channel', 'каналі')}.")

    def remove_feed(self, query: str) -> str:
        feed, err = self._find(query)
        if feed is None:
            return err
        url = feed["url"]
        if feed.get("source") == "config":
            self.db.execute("INSERT OR IGNORE INTO disabled_feeds VALUES(?)", (url,))
            note = " Вона з config.toml, тому лише вимкнена; повернути: !addfeed з тією ж адресою."
        else:
            self.db.execute("DELETE FROM user_feeds WHERE url=?", (url,))
            note = ""
        self.db.commit()
        self.feeds = [f for f in self.feeds if f["url"] != url]
        self.status.pop(url, None)
        return f"Видалено: [{feed.get('category', '-')}] {feed.get('name', url)}.{note}"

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

    def _ensure_session(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(headers={
                "User-Agent": "Mozilla/5.0 (compatible; vartovyi-rss/1.0)"})

    async def _download(self, url: str, etag=None, modified=None):
        headers = {}
        if etag:
            headers["If-None-Match"] = etag
        if modified:
            headers["If-Modified-Since"] = modified
        timeout = aiohttp.ClientTimeout(total=30)
        async with self._session.get(url, headers=headers, timeout=timeout) as r:
            body = await r.content.read(5_000_000) if r.status == 200 else b""
            return r.status, body, r.headers

    async def _fetch(self, feed: dict) -> Optional[list]:
        url = feed["url"]
        etag, modified, _ = self._meta(url)
        status, body, hdrs = await self._download(url, etag, modified)
        if status == 304:
            return []
        if status != 200:
            raise RuntimeError(f"HTTP {status}")
        new_etag, new_mod = hdrs.get("ETag"), hdrs.get("Last-Modified")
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

    # ---------- перегляд на запит (!news) ----------

    def _select(self, query: str) -> Tuple[List[dict], str, str]:
        """Повертає (стрічки, назва вибірки, помилка)."""
        q = query.strip()
        if not q or q.lower() in ("все", "всі", "all", "*"):
            return list(self.feeds), "усіх стрічок", ""
        cat = [f for f in self.feeds if f.get("category", "").lower() == q.lower()]
        if cat:
            return cat, f"категорії {cat[0]['category']}", ""
        feed, err = self._find(q)
        if feed is None:
            return [], "", err
        return [feed], feed.get("name", feed["url"]), ""

    async def latest(self, query: str, count: int) -> List[str]:
        """Завантажує стрічки зараз і повертає останні записи. Нічого не позначає як побачене."""
        feeds, title, err = self._select(query)
        if err:
            return [err]
        if not feeds:
            return ["Стрічок немає. Додати: !addfeed <категорія> <url> [назва]"]
        if self._news_lock.locked():
            return ["Попередній !news ще виконується, зачекай."]
        async with self._news_lock:
            self._ensure_session()
            loop = asyncio.get_running_loop()
            sem = asyncio.Semaphore(5)

            async def one(f):
                async with sem:
                    status, body, _ = await self._download(f["url"])
                    if status != 200:
                        raise RuntimeError(f"HTTP {status}")
                    return (await loop.run_in_executor(None, feedparser.parse, body)).entries

            results = await asyncio.gather(*(one(f) for f in feeds), return_exceptions=True)

        items, failed = [], []
        for f, res in zip(feeds, results):
            if isinstance(res, Exception):
                failed.append(f.get("name", f["url"]))
                continue
            for idx, e in enumerate(res[:count]):
                t = e.get("published_parsed") or e.get("updated_parsed")
                items.append((calendar.timegm(t) if t else None, idx, f, e))
        if len(feeds) > 1:
            # зі змішаних стрічок — найновіші за датою; записи без дати в кінці
            items.sort(key=lambda x: (x[0] is not None, x[0] or 0), reverse=True)
        items = items[:count]

        lines = [f"{B}Останні записи {title}{B} ({len(items)}):"]
        for ts, _, f, e in items:
            date = time.strftime("%d.%m %H:%M", time.localtime(ts)) if ts else "—"
            lines.append(f"{C}14{date}{R} " + self.format(f, e))
        if not items:
            lines.append("Записів не знайдено.")
        if failed:
            lines.append(f"{C}04Не вдалося завантажити:{R} " + ", ".join(failed[:5]))
        return lines

    def format(self, feed: dict, e) -> str:
        cat = feed.get("category", "")
        color = CATEGORY_COLORS.get(cat.lower(), "14")
        tag = f"{C}{color}{B}[{cat}]{B}{R} " if cat else ""
        title = clean(e.get("title", "(без назви)"))
        link = e.get("link", "")
        return f"{tag}{B}{feed.get('name', '')}{B}: {title} {C}14{link}{R}"

    async def poll_all(self) -> int:
        async with self._lock:
            self._ensure_session()
            sem = asyncio.Semaphore(5)

            async def one(f):
                async with sem:
                    return await self.poll_feed(f)
            counts = await asyncio.gather(*(one(f) for f in list(self.feeds)))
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
        for i, f in enumerate(self.feeds, 1):
            st = self.status.get(f["url"], FeedStatus())
            if st.last_error:
                mark = f"{C}04✘{R}"
                info = f"помилка ({st.errors}×): {st.last_error}"
            elif st.last_ok:
                mark = f"{C}03✔{R}"
                info = f"ок, оголошено за сесію: {st.announced}"
            else:
                mark, info = "…", "ще не перевірялась"
            who = f" {C}14(+{f['added_by']}){R}" if f.get("added_by") else ""
            lines.append(f"{i}. {mark} [{f.get('category', '-')}] {f.get('name', f['url'])}{who} — {info}")
        return lines or ["Стрічок немає. Додати: !addfeed <категорія> <url> [назва]"]

    async def close(self) -> None:
        if self._session:
            await self._session.close()
        self.db.close()
