"""Головний модуль: конфігурація, команди, запуск усіх компонентів."""
from __future__ import annotations

import argparse
import asyncio
import fnmatch
import logging
import signal
import sys
import time

try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # AlmaLinux 9 має Python 3.9
    import tomli as tomllib  # type: ignore

from . import __version__
from .irc import IRCClient
from .monitor import Monitor
from .notes import Notes
from .rss import RSSWatcher

log = logging.getLogger("vartovyi")

HELP = [
    "Команди: !status — стан сервера і сайту | !check — перевірити зараз | "
    "!problems — лише проблеми",
    "!feeds — список RSS-стрічок з номерами | !rss — оновити стрічки зараз | "
    "!mute [хвилини] — приглушити алерти (типово 60) | !unmute | !version",
    "!addfeed <категорія> <url> [назва] — додати стрічку | "
    "!delfeed <номер або назва> — видалити. Категорії: Програмування, Кібербезпека, Електроніка, ШІ",
    "!news — 5 найновіших записів з усіх стрічок | !news <номер, назва або категорія> [кількість], "
    "напр.: !news 6 | !news hackaday 10 | !news ші",
    "Записник: усе, що пишеш у каналі записника, зберігається (рядок з «+» — дописати до попереднього). "
    "!notes [#тег ...] [старі] [сторінка] | !tags [абетка] | !find слова | !note <№ або текст> | "
    "!delnote <№> | !tag <№> +тег -тег",
]

NEWS_MAX = 15  # більше за раз не показуємо, щоб не флудити


class Bot:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        icfg = cfg["irc"]
        self.prefix = icfg.get("command_prefix", "!")
        self.admins = icfg.get("admins", [])
        self.alert_channel = cfg.get("alerts", {}).get("channel")
        self.alert_users = cfg.get("alerts", {}).get("notify_users", [])
        self.rss_channel = cfg.get("rss", {}).get("channel", self.alert_channel)
        ncfg = dict(cfg.get("notes", {}))
        self.notes = None
        if ncfg.get("channel"):
            ncfg.setdefault("db_path", cfg.get("rss", {}).get("db_path", "vartovyi.db"))
            self.notes = Notes(ncfg, self.irc_say)

        chans = list(icfg.get("channels", []))
        for ch in (self.alert_channel, self.rss_channel, self.notes and self.notes.channel):
            if ch and ch not in chans:
                chans.append(ch)
        icfg["channels"] = chans

        self.irc = IRCClient(icfg, self.on_privmsg)
        self.monitor = Monitor(cfg.get("monitor", {}), self.send_alert)
        self.rss = RSSWatcher(cfg.get("rss", {}), self.send_rss)
        self.started = time.time()

    # ---------- вихід ----------

    def irc_say(self, target: str, text: str) -> None:
        self.irc.say(target, text)

    async def send_alert(self, text: str) -> None:
        if self.alert_channel:
            self.irc.say(self.alert_channel, text)
        for u in self.alert_users:
            self.irc.say(u, text)

    async def send_rss(self, text: str) -> None:
        if self.rss_channel:
            self.irc.say(self.rss_channel, text)

    # ---------- команди ----------

    def is_admin(self, prefix: str) -> bool:
        return any(fnmatch.fnmatchcase(prefix.lower(), m.lower()) for m in self.admins)

    async def on_privmsg(self, prefix: str, target: str, text: str) -> None:
        is_cmd = text.startswith(self.prefix)
        in_notes = self.notes is not None and self.notes.is_channel(target)
        if not is_cmd and not in_notes:
            return
        nick = prefix.split("!", 1)[0]
        reply_to = nick if target == self.irc.nick else target
        if not self.is_admin(prefix):
            if is_cmd:
                log.info("Відхилено команду від %s: %s", prefix, text)
            return
        if not is_cmd:
            self.notes.capture(nick, text, target)
            return
        log.info("Команда від %s: %s", prefix, text)

        cmd, _, arg = text[len(self.prefix):].strip().partition(" ")
        cmd, arg = cmd.lower(), arg.strip()
        say = lambda t: self.irc.say(reply_to, t)  # noqa: E731

        if cmd in ("help", "допомога"):
            for line in HELP:
                say(line)
        elif cmd == "status":
            lines = self.monitor.report()
            if self.monitor.last_run:
                lines[0] += f", остання перевірка {int(time.time() - self.monitor.last_run)} с тому"
            for line in lines:
                say(line)
        elif cmd == "problems":
            bad = [s for s in self.monitor.state.values() if not s.ok]
            if not bad:
                say("\x0303✔ Проблем немає.\x0f")
            for s in bad:
                say(f"\x0304✘\x0f {s.summary}")
        elif cmd == "check":
            if self.monitor._lock.locked():
                say("Перевірка вже виконується, зачекай кілька секунд.")
                return
            say("Запускаю перевірку…")
            results = await self.monitor.run_once()
            bad = [r for r in results if not r.ok]
            say(f"Готово: {len(results)} перевірок, проблем: {len(bad)}"
                + ("" if not bad else " — " + "; ".join(r.summary for r in bad[:5])))
        elif cmd == "feeds":
            for line in self.rss.report():
                say(line)
        elif cmd == "rss":
            if self.rss._lock.locked():
                say("Стрічки вже оновлюються, зачекай.")
                return
            say("Оновлюю стрічки…")
            n = await self.rss.poll_all()
            say(f"Нових записів: {n}")
        elif cmd == "addfeed":
            parts = arg.split(None, 2)
            if len(parts) < 2:
                say("Використання: !addfeed <категорія> <url> [назва], "
                    "напр.: !addfeed Електроніка https://hackaday.com/blog/feed/ Hackaday")
                return
            category, url = parts[0], parts[1]
            name = parts[2] if len(parts) > 2 else ""
            say(f"Перевіряю {url} …")
            say(await self.rss.add_feed(category, url, name, nick))
        elif cmd in ("delfeed", "rmfeed"):
            if not arg:
                say("Використання: !delfeed <номер або назва> (номери видно в !feeds)")
                return
            say(self.rss.remove_feed(arg))
        elif cmd == "news":
            parts = arg.split()
            count = 5
            if len(parts) >= 2 and parts[-1].isdigit():
                count = int(parts.pop())
            if count < 1:
                count = 5
            clipped = count > NEWS_MAX
            count = min(count, NEWS_MAX)
            for line in await self.rss.latest(" ".join(parts), count):
                say(line)
            if clipped:
                say(f"(показую не більше {NEWS_MAX} записів за раз)")
        elif cmd in ("note", "notes", "tags", "find", "delnote", "tag") and self.notes is None:
            say("Записник вимкнено: додай розділ [notes] з channel = \"#notes\" у конфіг.")
        elif cmd == "note":
            if not arg:
                say("Використання: !note <номер> — показати запис, !note <текст> — зберегти")
            elif arg.isdigit():
                for line in self.notes.show(int(arg)):
                    say(line)
            else:
                await self.notes.save_now(nick, arg, reply_to)
        elif cmd == "notes":
            tags, oldest, page = [], False, 1
            for tok in arg.split():
                if tok.startswith("#") and len(tok) > 1:
                    tags.append(tok[1:].lower())
                elif tok.lower() in ("старі", "старые", "old"):
                    oldest = True
                elif tok.isdigit():
                    page = int(tok)
                else:
                    tags.append(tok.lower())
            for line in self.notes.list_notes(tags, oldest, page):
                say(line)
        elif cmd == "tags":
            for line in self.notes.tags_summary(arg.lower() in ("абетка", "abc", "алфавіт")):
                say(line)
        elif cmd == "find":
            words = arg.split()
            page = 1
            if len(words) > 1 and words[-1].isdigit():
                page = int(words.pop())
            if not words:
                say("Використання: !find <слова> [сторінка]")
                return
            for line in self.notes.find(words, page):
                say(line)
        elif cmd == "delnote":
            if not arg.isdigit():
                say("Використання: !delnote <номер>")
                return
            say(self.notes.delete(int(arg)))
        elif cmd == "tag":
            parts = arg.split()
            if len(parts) < 2 or not parts[0].isdigit():
                say("Використання: !tag <номер> +тег -тег")
                return
            say(self.notes.retag(int(parts[0]), parts[1:]))
        elif cmd == "mute":
            try:
                minutes = int(arg) if arg else 60
            except ValueError:
                say("Використання: !mute [хвилини]")
                return
            self.monitor.muted_until = time.time() + minutes * 60
            say(f"Алерти приглушено на {minutes} хв.")
        elif cmd == "unmute":
            self.monitor.muted_until = 0
            say("Алерти знову увімкнено.")
        elif cmd == "version":
            up = int(time.time() - self.started)
            say(f"vartovyi {__version__}, працює {up // 3600} год {up % 3600 // 60} хв")
        else:
            say(f"Невідома команда «{cmd}». Список команд: {self.prefix}help")

    # ---------- запуск ----------

    async def run(self) -> None:
        tasks = [asyncio.ensure_future(self.irc.run_forever()),
                 asyncio.ensure_future(self.monitor.loop())]
        if self.rss_channel:
            tasks.append(asyncio.ensure_future(self.rss.loop()))
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await stop.wait()
        log.info("Зупинка…")
        if self.irc._writer is not None:
            try:
                await self.irc._raw("QUIT :vartovyi вимикається")
            except Exception:
                pass
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.monitor.close()
        await self.rss.close()
        if self.notes:
            await self.notes.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="IRC-бот моніторингу сервера та RSS")
    ap.add_argument("-c", "--config", default="/etc/vartovyi/config.toml")
    ap.add_argument("-v", "--verbose", action="store_true", help="показувати сирий IRC-трафік")
    ap.add_argument("--check", action="store_true",
                    help="виконати перевірки один раз, вивести результат і вийти")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout)

    with open(args.config, "rb") as f:
        cfg = tomllib.load(f)

    if args.check:
        async def once():
            m = Monitor(cfg.get("monitor", {}), lambda t: asyncio.sleep(0))
            for r in await m.collect():
                print(("OK   " if r.ok else "FAIL ") + r.summary)
            await m.close()
        asyncio.run(once())
        return

    asyncio.run(Bot(cfg).run())
