"""Записник: окремий канал, куди адміністратор скидає посилання і нотатки
з хештегами. Записи зберігаються в SQLite; їх можна фільтрувати за тегами,
шукати і сортувати."""
from __future__ import annotations

import asyncio
import html
import logging
import re
import sqlite3
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

import aiohttp

from .netutil import read_body

log = logging.getLogger("vartovyi.notes")

B, C, R = "\x02", "\x03", "\x0f"

URL_RE = re.compile(r"https?://[^\s<>\"']+")
# Тег: # і слово, що містить хоча б одну літеру (#linux, #ідеї, #c99; але не #123)
TAG_RE = re.compile(r"(?<![\w&/#])#(\w*[^\W\d_][\w-]*)")
TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)
META_CHARSET_RE = re.compile(rb"<meta[^>]+charset=[\"']?([\w-]+)", re.I)
_WS_RE = re.compile(r"\s+")

# Порядок абетки для сортування тегів (кирилиця за українською абеткою, далі решта)
_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzабвгґдеєжзиіїйклмнопрстуфхцчшщьюяёыэъ"
_ORDER = {ch: i for i, ch in enumerate(_ALPHABET)}


def _alpha_key(tag: str):
    return [_ORDER.get(ch, 1000 + ord(ch)) for ch in tag]


def find_urls(text: str) -> List[str]:
    urls = []
    for u in URL_RE.findall(text):
        u = u.rstrip(".,;:!?»”’")
        if u.endswith(")") and u.count("(") < u.count(")"):
            u = u[:-1]
        urls.append(u)
    return urls


def parse_tags(text: str) -> List[str]:
    text = URL_RE.sub(" ", text)  # «#розділ» усередині посилання — не тег
    return sorted({t.lower().rstrip("-_") for t in TAG_RE.findall(text)})


def _norm_tag(raw: str) -> Optional[str]:
    raw = raw.strip().lstrip("#")
    tags = parse_tags("#" + raw)
    return tags[0] if len(tags) == 1 and tags[0] == raw.lower().rstrip("-_") else None


@dataclass
class _Pending:
    note_id: int
    last: float
    reply_to: str
    truncated: bool
    handle: Optional[asyncio.TimerHandle] = None


Say = Callable[[str, str], None]  # (кому, текст)


class Notes:
    def __init__(self, cfg: dict, say: Say):
        self.cfg = cfg
        self.say = say
        self.channel: str = cfg["channel"]
        self.max_len = int(cfg.get("max_length", 1000))
        self.merge_seconds = float(cfg.get("merge_seconds", 3))
        self.page_size = int(cfg.get("page_size", 10))
        self.fetch_titles = bool(cfg.get("fetch_titles", True))
        self.db = sqlite3.connect(cfg.get("db_path", "vartovyi.db"))
        # SQLite LOWER() не знає кирилиці, тож пошук без урахування регістру — через Python
        self.db.create_function("ulower", 1, lambda s: (s or "").lower(), deterministic=True)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS notes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL NOT NULL, author TEXT NOT NULL,
                text TEXT NOT NULL, title TEXT);
            CREATE TABLE IF NOT EXISTS note_tags (
                note_id INTEGER NOT NULL, tag TEXT NOT NULL,
                PRIMARY KEY (note_id, tag));
            CREATE INDEX IF NOT EXISTS note_tags_tag ON note_tags(tag);
        """)
        self.db.commit()
        self._pending: Dict[str, _Pending] = {}
        self._session: Optional[aiohttp.ClientSession] = None

    def is_channel(self, target: str) -> bool:
        return target.lower() == self.channel.lower()

    # ---------- запис ----------

    def _clip(self, text: str) -> Tuple[str, bool]:
        if len(text) > self.max_len:
            return text[: self.max_len], True
        return text, False

    def _set_tags(self, note_id: int, tags: List[str]) -> None:
        self.db.executemany("INSERT OR IGNORE INTO note_tags VALUES(?,?)",
                            [(note_id, t) for t in tags])

    def _insert(self, author: str, text: str) -> Tuple[int, bool]:
        tags = parse_tags(text)  # з повного тексту: теги зазвичай у кінці, їх не можна губити
        text, truncated = self._clip(text)
        cur = self.db.execute("INSERT INTO notes(ts, author, text) VALUES(?,?,?)",
                              (time.time(), author, text))
        note_id = cur.lastrowid
        self._set_tags(note_id, tags)
        self.db.commit()
        return note_id, truncated

    def _append(self, note_id: int, extra: str) -> bool:
        row = self.db.execute("SELECT text FROM notes WHERE id=?", (note_id,)).fetchone()
        if not row:
            return False
        text, truncated = self._clip(row[0].rstrip() + " " + extra.lstrip())
        self.db.execute("UPDATE notes SET text=? WHERE id=?", (text, note_id))
        self._set_tags(note_id, parse_tags(extra))
        self.db.commit()
        return truncated

    def _last_id(self, author: str) -> Optional[int]:
        row = self.db.execute("SELECT MAX(id) FROM notes WHERE author=?", (author,)).fetchone()
        return row[0] if row and row[0] else None

    def capture(self, author: str, text: str, reply_to: str) -> None:
        """Звичайне повідомлення в каналі записника.

        Повідомлення від того самого автора, що надійшли одне за одним
        (irssi сам ділить довгий текст на кілька), склеюються в один запис.
        Рядок, що починається з «+», дописується до останнього запису."""
        text = text.strip()
        if not text:
            return
        now = time.monotonic()
        p = self._pending.get(author)

        if text.startswith("+") and len(text) > 1:
            note_id = p.note_id if p else self._last_id(author)
            if not note_id:
                self.say(reply_to, "Немає запису, до якого можна дописати.")
                return
            truncated = self._append(note_id, text[1:])
            if p and p.note_id == note_id:
                truncated = truncated or p.truncated
            self._schedule(author, note_id, reply_to, truncated, now)
            return

        if p and now - p.last <= self.merge_seconds:
            truncated = self._append(p.note_id, text)
            self._schedule(author, p.note_id, reply_to, truncated or p.truncated, now)
            return

        note_id, truncated = self._insert(author, text)
        self._schedule(author, note_id, reply_to, truncated, now)

    def _schedule(self, author: str, note_id: int, reply_to: str, truncated: bool, now: float) -> None:
        old = self._pending.get(author)
        if old and old.note_id != note_id and old.handle:
            # попередній запис уже не зміниться — підтверджуємо його одразу
            old.handle.cancel()
            asyncio.ensure_future(self._confirm(old.note_id, old.reply_to, old.truncated))
        elif old and old.handle:
            old.handle.cancel()
        p = _Pending(note_id, now, reply_to, truncated)
        loop = asyncio.get_running_loop()
        p.handle = loop.call_later(self.merge_seconds + 0.5, self._fire, author, p)
        self._pending[author] = p

    def _fire(self, author: str, p: _Pending) -> None:
        if self._pending.get(author) is p:
            del self._pending[author]
        asyncio.ensure_future(self._confirm(p.note_id, p.reply_to, p.truncated))

    async def save_now(self, author: str, text: str, reply_to: str) -> None:
        """!note текст — зберегти одразу, без склеювання."""
        note_id, truncated = self._insert(author, text.strip())
        await self._confirm(note_id, reply_to, truncated)

    async def _confirm(self, note_id: int, reply_to: str, truncated: bool) -> None:
        row = self.db.execute("SELECT text, title FROM notes WHERE id=?", (note_id,)).fetchone()
        if not row:
            return
        text, title = row
        urls = find_urls(text)
        if self.fetch_titles and urls and not title:
            title = await self.fetch_title(urls[0])
            if title:
                self.db.execute("UPDATE notes SET title=? WHERE id=?", (title, note_id))
                self.db.commit()
        tags = self.tags_of(note_id)
        msg = f"📝 №{note_id} збережено · " + (
            "теги: " + ", ".join(tags) if tags else f"{C}14без тегів{R}")
        if title:
            msg += f" · «{title}»"
        if truncated:
            msg += f" · {C}04обрізано до {self.max_len} символів{R}"
        self.say(reply_to, msg)

    # ---------- назви сторінок ----------

    def _ensure_session(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(headers={
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) vartovyi-notes/1.0",
                "Accept": "text/html,application/xhtml+xml"})

    async def fetch_title(self, url: str) -> str:
        self._ensure_session()
        try:
            async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=10),
                                         allow_redirects=True) as r:
                if r.status != 200 or "html" not in r.headers.get("Content-Type", "").lower():
                    return ""
                charset = r.charset
                body = await read_body(r, 512_000)
        except Exception as e:
            log.info("Не вдалося отримати назву %s: %s", url, e)
            return ""
        if not charset:
            m = META_CHARSET_RE.search(body[:16384])
            charset = m.group(1).decode("ascii", "ignore") if m else "utf-8"
        try:
            page = body.decode(charset, "replace")
        except LookupError:
            page = body.decode("utf-8", "replace")
        m = TITLE_RE.search(page)
        if not m:
            return ""
        title = _WS_RE.sub(" ", html.unescape(m.group(1))).strip()
        return title if len(title) <= 150 else title[:149].rstrip() + "…"

    # ---------- читання ----------

    def tags_of(self, note_id: int) -> List[str]:
        return [r[0] for r in self.db.execute(
            "SELECT tag FROM note_tags WHERE note_id=? ORDER BY tag", (note_id,))]

    @staticmethod
    def _date(ts: float, full: bool = False) -> str:
        return time.strftime("%d.%m.%Y %H:%M" if full else "%d.%m %H:%M", time.localtime(ts))

    def _line(self, note_id: int, ts: float, text: str, title: Optional[str]) -> str:
        preview = _WS_RE.sub(" ", text)
        if len(preview) > 160:
            preview = preview[:159].rstrip() + "…"
        bare = URL_RE.sub("", TAG_RE.sub("", text)).strip()
        if not bare and title:
            preview += f" — «{title}»"
        return f"{C}14№{note_id} {self._date(ts)}{R} {preview}"

    def _page(self, where: str, params: list, oldest: bool, page: int,
              header: str, more_cmd: str) -> List[str]:
        total = self.db.execute(f"SELECT COUNT(*) FROM notes n {where}", params).fetchone()[0]
        if not total:
            return [f"{header}: записів немає."]
        pages = (total + self.page_size - 1) // self.page_size
        page = max(1, min(page, pages))
        order = "ASC" if oldest else "DESC"
        rows = self.db.execute(
            f"SELECT n.id, n.ts, n.text, n.title FROM notes n {where} "
            f"ORDER BY n.id {order} LIMIT ? OFFSET ?",
            params + [self.page_size, (page - 1) * self.page_size]).fetchall()
        lines = [f"{B}{header}{B} — {total} зап., сторінка {page} з {pages}"
                 + (", від старих" if oldest else "") + ":"]
        lines += [self._line(*r) for r in rows]
        if page < pages:
            lines.append(f"{C}14Далі: {more_cmd} {page + 1}{R}")
        return lines

    def list_notes(self, tags: List[str], oldest: bool, page: int) -> List[str]:
        if tags:
            ph = ",".join("?" * len(tags))
            where = (f"WHERE n.id IN (SELECT note_id FROM note_tags WHERE tag IN ({ph}) "
                     f"GROUP BY note_id HAVING COUNT(DISTINCT tag)=?)")
            params: list = list(tags) + [len(tags)]
            header = "Записи " + " ".join("#" + t for t in tags)
        else:
            where, params, header = "", [], "Останні записи"
        cmd = "!notes" + "".join(" #" + t for t in tags) + (" старі" if oldest else "")
        return self._page(where, params, oldest, page, header, cmd)

    def find(self, words: List[str], page: int) -> List[str]:
        words = [w.lower() for w in words if w]
        where = "WHERE " + " AND ".join(
            "instr(ulower(n.text || ' ' || COALESCE(n.title, '')), ?) > 0" for _ in words)
        q = " ".join(words)
        return self._page(where, words, False, page, f"Пошук «{q}»", f"!find {q}")

    def show(self, note_id: int) -> List[str]:
        row = self.db.execute("SELECT ts, author, text, title FROM notes WHERE id=?",
                              (note_id,)).fetchone()
        if not row:
            return [f"Запису №{note_id} немає."]
        ts, author, text, title = row
        tags = self.tags_of(note_id)
        lines = [f"{B}№{note_id}{B} · {self._date(ts, True)} · {author} · "
                 + ("теги: " + ", ".join(tags) if tags else "без тегів")]
        lines += [ln for ln in text.splitlines() if ln.strip()] or [text]
        if title:
            lines.append(f"{C}14Сторінка: «{title}»{R}")
        return lines

    def tags_summary(self, alphabetical: bool) -> List[str]:
        rows = self.db.execute("SELECT tag, COUNT(*) FROM note_tags GROUP BY tag").fetchall()
        if not rows:
            return ["Тегів ще немає. Додай #тег у текст запису."]
        if alphabetical:
            rows.sort(key=lambda r: _alpha_key(r[0]))
        else:
            rows.sort(key=lambda r: (-r[1], _alpha_key(r[0])))
        body = " · ".join(f"#{t} ({n})" for t, n in rows)
        return [f"{B}Теги ({len(rows)}){B}" + (", за абеткою" if alphabetical else "") + ": " + body]

    # ---------- зміна ----------

    def delete(self, note_id: int) -> str:
        row = self.db.execute("SELECT ts, text, title FROM notes WHERE id=?", (note_id,)).fetchone()
        if not row:
            return f"Запису №{note_id} немає."
        self.db.execute("DELETE FROM note_tags WHERE note_id=?", (note_id,))
        self.db.execute("DELETE FROM notes WHERE id=?", (note_id,))
        self.db.commit()
        return "Видалено: " + self._line(note_id, *row)

    def retag(self, note_id: int, ops: List[str]) -> str:
        if not self.db.execute("SELECT 1 FROM notes WHERE id=?", (note_id,)).fetchone():
            return f"Запису №{note_id} немає."
        bad = []
        for op in ops:
            sign, name = op[:1], op[1:]
            tag = _norm_tag(name) if sign in "+-" else None
            if not tag:
                bad.append(op)
            elif sign == "+":
                self.db.execute("INSERT OR IGNORE INTO note_tags VALUES(?,?)", (note_id, tag))
            else:
                self.db.execute("DELETE FROM note_tags WHERE note_id=? AND tag=?", (note_id, tag))
        self.db.commit()
        tags = self.tags_of(note_id)
        msg = f"№{note_id}: " + ("теги: " + ", ".join(tags) if tags else "без тегів")
        if bad:
            msg += f" · не зрозумів: {' '.join(bad)} (формат: +тег або -тег)"
        return msg

    async def close(self) -> None:
        for p in self._pending.values():
            if p.handle:
                p.handle.cancel()
        if self._session:
            await self._session.close()
        self.db.close()
