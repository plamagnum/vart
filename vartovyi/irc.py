"""Мінімальний асинхронний IRC-клієнт: TLS, SASL PLAIN, NickServ,
автоперепідключення, захист від флуду."""
from __future__ import annotations

import asyncio
import base64
import logging
import ssl
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable, List, Optional

log = logging.getLogger("vartovyi.irc")

# Максимальна довжина тексту в одному PRIVMSG (з запасом під префікс сервера).
MAX_TEXT_BYTES = 400


@dataclass
class Message:
    prefix: str = ""
    command: str = ""
    params: List[str] = field(default_factory=list)

    @property
    def nick(self) -> str:
        return self.prefix.split("!", 1)[0]


def parse_line(line: str) -> Message:
    msg = Message()
    if line.startswith("@"):  # IRCv3 tags — ігноруємо
        _, _, line = line.partition(" ")
    if line.startswith(":"):
        msg.prefix, _, line = line[1:].partition(" ")
    trailing = None
    if " :" in line:
        line, _, trailing = line.partition(" :")
    elif line.startswith(":"):
        trailing = line[1:]
        line = ""
    parts = line.split()
    if parts:
        msg.command = parts[0].upper()
        msg.params = parts[1:]
    if trailing is not None:
        msg.params.append(trailing)
    return msg


def split_text(text: str, limit: int = MAX_TEXT_BYTES) -> List[str]:
    """Ділить текст на рядки, що влазять у PRIVMSG, не ламаючи UTF-8."""
    out: List[str] = []
    for raw in text.replace("\r", "").split("\n"):
        line = raw
        while len(line.encode("utf-8")) > limit:
            cut = limit
            chunk = line.encode("utf-8")[:cut].decode("utf-8", "ignore")
            space = chunk.rfind(" ")
            if space > len(chunk) // 2:
                chunk = chunk[:space]
            out.append(chunk)
            line = line[len(chunk):].lstrip()
        if line:
            out.append(line)
    return out


OnPrivmsg = Callable[[str, str, str], Awaitable[None]]  # (prefix, target, text)


class IRCClient:
    def __init__(self, cfg: dict, on_privmsg: OnPrivmsg):
        self.cfg = cfg
        self.on_privmsg = on_privmsg
        self.nick = cfg["nick"]
        self.channels: List[str] = list(cfg.get("channels", []))
        self.registered = asyncio.Event()
        self._writer: Optional[asyncio.StreamWriter] = None
        self._queue: "asyncio.Queue[str]" = asyncio.Queue(maxsize=500)
        self._last_rx = time.monotonic()

    # ---------- надсилання ----------

    async def _raw(self, line: str) -> None:
        """Пряме надсилання в обхід черги (реєстрація, PONG)."""
        if self._writer is None:
            return
        if not line.startswith(("PASS", "AUTHENTICATE")) and "IDENTIFY" not in line:
            log.debug(">> %s", line)
        self._writer.write(line.encode("utf-8", "replace") + b"\r\n")
        await self._writer.drain()

    def send(self, line: str) -> None:
        try:
            self._queue.put_nowait(line)
        except asyncio.QueueFull:
            log.warning("Черга відправки переповнена, повідомлення відкинуто")

    def say(self, target: str, text: str) -> None:
        for part in split_text(text):
            self.send(f"PRIVMSG {target} :{part}")

    async def _sender(self) -> None:
        """Token bucket: до 4 повідомлень одразу, далі 1 на 1.5 с."""
        tokens, cap, rate = 4.0, 4.0, 1 / 1.5
        last = time.monotonic()
        while True:
            line = await self._queue.get()
            await self.registered.wait()
            while True:
                now = time.monotonic()
                tokens = min(cap, tokens + (now - last) * rate)
                last = now
                if tokens >= 1:
                    tokens -= 1
                    break
                await asyncio.sleep((1 - tokens) / rate)
            try:
                await self._raw(line)
            except (ConnectionError, OSError):
                # з'єднання впало — повернемо рядок, щоб не загубити алерт
                self._queue.put_nowait(line)
                await asyncio.sleep(1)

    async def _dispatch(self, prefix: str, target: str, text: str) -> None:
        try:
            await self.on_privmsg(prefix, target, text)
        except Exception:
            log.exception("Помилка обробки повідомлення")

    # ---------- з'єднання ----------

    async def run_forever(self) -> None:
        sender = asyncio.ensure_future(self._sender())
        delay = 5
        try:
            while True:
                started = time.monotonic()
                try:
                    await self._session()
                except (OSError, asyncio.TimeoutError, ConnectionError) as e:
                    log.warning("З'єднання з IRC втрачено: %s", e)
                except Exception:
                    log.exception("Неочікувана помилка IRC-сесії")
                finally:
                    self.registered.clear()
                    if self._writer is not None:
                        self._writer.close()
                        self._writer = None
                if time.monotonic() - started > 120:
                    delay = 5
                log.info("Перепідключення через %d с", delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 300)
        finally:
            sender.cancel()

    async def _session(self) -> None:
        c = self.cfg
        ctx = None
        if c.get("tls", False):
            ctx = ssl.create_default_context()
            if not c.get("tls_verify", True):
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
        log.info("Підключення до %s:%s (tls=%s)", c["host"], c["port"], bool(ctx))
        reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(c["host"], int(c["port"]), ssl=ctx), 30)
        self.nick = c["nick"]
        self._last_rx = time.monotonic()

        if c.get("sasl_username"):
            await self._raw("CAP REQ :sasl")
        if c.get("server_password"):
            await self._raw(f"PASS {c['server_password']}")
        await self._raw(f"NICK {self.nick}")
        await self._raw(f"USER {c.get('username', self.nick)} 0 * :{c.get('realname', 'vartovyi')}")

        pinged = False
        while True:
            try:
                raw = await asyncio.wait_for(reader.readline(), 120)
            except asyncio.TimeoutError:
                if pinged:
                    raise ConnectionError("сервер не відповідає на PING")
                await self._raw(f"PING :keepalive-{int(time.time())}")
                pinged = True
                continue
            if not raw:
                raise ConnectionError("сервер закрив з'єднання")
            pinged = False
            self._last_rx = time.monotonic()
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if not line:
                continue
            log.debug("<< %s", line)
            await self._handle(parse_line(line))

    async def _handle(self, m: Message) -> None:
        c = self.cfg
        cmd = m.command
        if cmd == "PING":
            await self._raw(f"PONG :{m.params[-1] if m.params else ''}")
        elif cmd == "CAP" and len(m.params) >= 3:
            sub = m.params[1].upper()
            if sub == "ACK" and "sasl" in m.params[-1]:
                await self._raw("AUTHENTICATE PLAIN")
            elif sub == "NAK":
                log.warning("Сервер не підтримує SASL")
                await self._raw("CAP END")
        elif cmd == "AUTHENTICATE" and m.params and m.params[0] == "+":
            u, p = c["sasl_username"], c.get("sasl_password", "")
            token = base64.b64encode(f"{u}\0{u}\0{p}".encode()).decode()
            await self._raw(f"AUTHENTICATE {token}")
        elif cmd == "903":
            log.info("SASL-автентифікація успішна")
            await self._raw("CAP END")
        elif cmd in ("902", "904", "905", "906", "907"):
            log.error("SASL-автентифікація не вдалася (%s)", cmd)
            await self._raw("CAP END")
        elif cmd == "001":
            self.nick = m.params[0] if m.params else self.nick
            log.info("Зареєстровано як %s", self.nick)
            if c.get("nickserv_password"):
                await self._raw(f"PRIVMSG NickServ :IDENTIFY {c['nickserv_password']}")
                await asyncio.sleep(2)
            keys = c.get("channel_keys", {}) or {}
            for ch in self.channels:
                key = keys.get(ch)
                await self._raw(f"JOIN {ch} {key}" if key else f"JOIN {ch}")
            self.registered.set()
        elif cmd == "433":  # нік зайнятий
            self.nick += "_"
            await self._raw(f"NICK {self.nick}")
        elif cmd == "KICK" and len(m.params) >= 2 and m.params[1] == self.nick:
            ch = m.params[0]
            log.warning("Бота кікнули з %s, повторний вхід через 30 с", ch)
            asyncio.get_running_loop().call_later(30, self.send, f"JOIN {ch}")
        elif cmd == "PRIVMSG" and len(m.params) >= 2:
            target, text = m.params[0], m.params[1]
            if text.startswith("\x01"):  # CTCP
                if text.startswith("\x01VERSION"):
                    self.send(f"NOTICE {m.nick} :\x01VERSION vartovyi monitor bot\x01")
                return
            # команди можуть виконуватись довго (!check, !rss) — не блокуємо читання
            asyncio.ensure_future(self._dispatch(m.prefix, target, text))
        elif cmd == "ERROR":
            raise ConnectionError(" ".join(m.params))
