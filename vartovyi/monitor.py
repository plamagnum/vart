"""Перевірки стану сервера та сайту. Кожна перевірка повертає CheckResult;
Monitor відстежує зміни стану і надсилає алерти лише при переході OK <-> FAIL."""
from __future__ import annotations

import asyncio
import datetime as dt
import logging
import os
import shutil
import socket
import ssl
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional
from urllib.parse import urlparse

import aiohttp

from .netutil import read_body

log = logging.getLogger("vartovyi.monitor")

# IRC-кольори
B = "\x02"
C = "\x03"
R = "\x0f"
RED, GREEN, YELLOW, GREY = "04", "03", "07", "14"


def paint(color: str, text: str) -> str:
    return f"{C}{color}{text}{R}"


@dataclass
class CheckResult:
    key: str          # унікальний ідентифікатор перевірки, напр. "disk:/var"
    ok: bool
    summary: str      # короткий опис поточного стану
    group: str = "server"


# ---------------- перевірки сервера ----------------

def _fmt_bytes(n: float) -> str:
    for unit in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} ПБ"


def check_disks(paths: List[str], warn_pct: float) -> List[CheckResult]:
    res = []
    for p in paths:
        key = f"disk:{p}"
        try:
            u = shutil.disk_usage(p)
        except OSError as e:
            res.append(CheckResult(key, False, f"диск {p}: помилка {e}"))
            continue
        pct = u.used / u.total * 100 if u.total else 0
        res.append(CheckResult(
            key, pct < warn_pct,
            f"диск {p}: {pct:.0f}% зайнято, вільно {_fmt_bytes(u.free)}"))
    return res


def _meminfo() -> Dict[str, int]:
    out = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, _, v = line.partition(":")
            out[k] = int(v.split()[0]) * 1024
    return out


def check_memory(warn_pct: float, swap_warn_pct: float) -> List[CheckResult]:
    try:
        mi = _meminfo()
    except OSError as e:
        return [CheckResult("memory", False, f"пам'ять: помилка {e}")]
    total, avail = mi.get("MemTotal", 1), mi.get("MemAvailable", 0)
    used_pct = (1 - avail / total) * 100
    res = [CheckResult("memory", used_pct < warn_pct,
                       f"RAM: {used_pct:.0f}% зайнято, доступно {_fmt_bytes(avail)}")]
    st = mi.get("SwapTotal", 0)
    if st:
        sp = (1 - mi.get("SwapFree", 0) / st) * 100
        res.append(CheckResult("swap", sp < swap_warn_pct, f"swap: {sp:.0f}% зайнято"))
    return res


def check_load(warn_per_cpu: float) -> List[CheckResult]:
    l1, l5, l15 = os.getloadavg()
    cpus = os.cpu_count() or 1
    # орієнтуємось на 5-хвилинне середнє, щоб не реагувати на короткі сплески
    return [CheckResult("load", l5 / cpus < warn_per_cpu,
                        f"навантаження: {l1:.2f} {l5:.2f} {l15:.2f} ({cpus} CPU)")]


def uptime_text() -> str:
    try:
        with open("/proc/uptime") as f:
            sec = int(float(f.read().split()[0]))
    except OSError:
        return "?"
    d, rem = divmod(sec, 86400)
    h, rem = divmod(rem, 3600)
    return f"{d}д {h}год {rem // 60}хв"


async def check_services(names: List[str]) -> List[CheckResult]:
    if not names:
        return []
    try:
        proc = await asyncio.create_subprocess_exec(
            "systemctl", "is-active", *names,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await asyncio.wait_for(proc.communicate(), 15)
        states = out.decode().split()
    except (OSError, asyncio.TimeoutError) as e:
        return [CheckResult("services", False, f"systemctl недоступний: {e}")]
    res = []
    for i, name in enumerate(names):
        st = states[i] if i < len(states) else "unknown"
        res.append(CheckResult(f"svc:{name}", st == "active", f"служба {name}: {st}"))
    return res


async def check_failed_units() -> List[CheckResult]:
    try:
        proc = await asyncio.create_subprocess_exec(
            "systemctl", "list-units", "--state=failed", "--no-legend", "--plain",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await asyncio.wait_for(proc.communicate(), 15)
    except (OSError, asyncio.TimeoutError):
        return []
    units = [l.split()[0] for l in out.decode().splitlines() if l.strip()]
    if units:
        return [CheckResult("failed-units", False,
                            "аварійні юніти systemd: " + ", ".join(units[:8]))]
    return [CheckResult("failed-units", True, "аварійних юнітів systemd немає")]


# ---------------- перевірки сайту ----------------

async def check_site(session: aiohttp.ClientSession, site: dict) -> List[CheckResult]:
    name = site.get("name", site["url"])
    key = f"site:{name}"
    timeout = aiohttp.ClientTimeout(total=float(site.get("timeout", 15)))
    expect = int(site.get("expect_status", 200))
    t0 = time.monotonic()
    kw = {} if site.get("tls_verify", True) else {"ssl": False}
    try:
        async with session.get(site["url"], timeout=timeout, allow_redirects=True, **kw) as r:
            body = await read_body(r, 5_000_000)
            ms = (time.monotonic() - t0) * 1000
            text = body.decode("utf-8", "replace")
    except asyncio.TimeoutError:
        return [CheckResult(key, False, f"{name}: тайм-аут", "site")]
    except aiohttp.ClientError as e:
        return [CheckResult(key, False, f"{name}: недоступний ({e.__class__.__name__}: {e})", "site")]

    problems = []
    if r.status != expect:
        problems.append(f"HTTP {r.status} (очікувався {expect})")
    for bad in site.get("bad_texts", []):
        if bad.lower() in text.lower():
            problems.append(f"знайдено «{bad}»")
    exp_text = site.get("expect_text")
    if exp_text and exp_text not in text:
        problems.append(f"немає «{exp_text}»")

    res = []
    if problems:
        res.append(CheckResult(key, False, f"{name}: " + "; ".join(problems) + f" [{ms:.0f} мс]", "site"))
    else:
        res.append(CheckResult(key, True, f"{name}: HTTP {r.status}, {ms:.0f} мс", "site"))

    slow = site.get("slow_ms")
    if slow and not problems:
        res.append(CheckResult(f"{key}:speed", ms < float(slow),
                               f"{name}: відповідь за {ms:.0f} мс (поріг {slow} мс)", "site"))
    return res


def _cert_expiry(host: str, port: int) -> dt.datetime:
    ctx = ssl.create_default_context()
    with socket.create_connection((host, port), timeout=10) as s:
        with ctx.wrap_socket(s, server_hostname=host) as ss:
            cert = ss.getpeercert()
    ts = ssl.cert_time_to_seconds(cert["notAfter"])
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc)


async def check_tls(site: dict) -> List[CheckResult]:
    u = urlparse(site["url"])
    if u.scheme != "https":
        return []
    name = site.get("name", site["url"])
    key = f"tls:{name}"
    warn_days = int(site.get("tls_warn_days", 14))
    try:
        exp = await asyncio.wait_for(
            asyncio.get_running_loop().run_in_executor(
                None, _cert_expiry, u.hostname, u.port or 443), 20)
    except ssl.SSLCertVerificationError as e:
        return [CheckResult(key, False, f"{name}: сертифікат TLS недійсний ({e.verify_message})", "site")]
    except Exception as e:
        return [CheckResult(key, False, f"{name}: перевірка TLS не вдалася ({e})", "site")]
    days = (exp - dt.datetime.now(dt.timezone.utc)).days
    return [CheckResult(key, days >= warn_days,
                        f"{name}: TLS-сертифікат дійсний ще {days} дн. (до {exp:%Y-%m-%d})", "site")]


# ---------------- монітор ----------------

AlertFn = Callable[[str], Awaitable[None]]


@dataclass
class _State:
    ok: bool = True
    fails: int = 0
    alerted: bool = False
    summary: str = ""
    since: float = 0.0


class Monitor:
    def __init__(self, cfg: dict, alert: AlertFn):
        self.cfg = cfg
        self.alert = alert
        self.state: Dict[str, _State] = {}
        self.last_run: Optional[float] = None
        self.muted_until = 0.0
        self._lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None

    @property
    def muted(self) -> bool:
        return time.time() < self.muted_until

    async def collect(self) -> List[CheckResult]:
        c = self.cfg
        results: List[CheckResult] = []
        results += check_disks(c.get("disk_paths", ["/"]), float(c.get("disk_warn_percent", 85)))
        results += check_memory(float(c.get("memory_warn_percent", 90)),
                                float(c.get("swap_warn_percent", 50)))
        results += check_load(float(c.get("load_warn_per_cpu", 2.0)))
        results += await check_services(c.get("services", []))
        if c.get("check_failed_units", True):
            results += await check_failed_units()

        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={"User-Agent": "vartovyi-monitor/1.0"})
        site_tasks = [check_site(self._session, s) for s in c.get("sites", [])]
        # TLS перевіряємо рідше — раз на годину достатньо
        now = time.time()
        if now - getattr(self, "_tls_checked", 0) > 3600:
            self._tls_checked = now
            site_tasks += [check_tls(s) for s in c.get("sites", [])]
        for group in await asyncio.gather(*site_tasks, return_exceptions=True):
            if isinstance(group, Exception):
                log.error("Помилка перевірки сайту: %r", group)
                continue
            results += group
        return results

    async def run_once(self) -> List[CheckResult]:
        async with self._lock:
            results = await self.collect()
            self.last_run = time.time()
            threshold = int(self.cfg.get("fail_threshold", 2))
            for r in results:
                st = self.state.get(r.key)
                if st is None:
                    st = self.state[r.key] = _State(since=time.time())
                st.summary = r.summary
                if r.ok:
                    if st.alerted:
                        down = _ago(st.since)
                        await self._send(f"{paint(GREEN, B + '✅ ВІДНОВЛЕНО' + B)} {r.summary} (проблема тривала {down})")
                    if not st.ok:
                        st.since = time.time()
                    st.ok, st.fails, st.alerted = True, 0, False
                else:
                    if st.ok:
                        st.since = time.time()
                    st.ok = False
                    st.fails += 1
                    if st.fails >= threshold and not st.alerted:
                        st.alerted = True
                        await self._send(f"{paint(RED, B + '⚠ ПРОБЛЕМА' + B)} {r.summary}")
            return results

    async def _send(self, text: str) -> None:
        if self.muted:
            log.info("(приглушено) %s", text)
            return
        await self.alert(text)

    async def loop(self) -> None:
        interval = int(self.cfg.get("interval", 60))
        await asyncio.sleep(10)  # дати боту підключитися
        while True:
            try:
                await self.run_once()
            except Exception:
                log.exception("Помилка циклу моніторингу")
            await asyncio.sleep(interval)

    def report(self) -> List[str]:
        if not self.state:
            return ["Перевірки ще не виконувались."]
        bad = [s for s in self.state.values() if not s.ok]
        lines = [f"Сервер {socket.gethostname()}, аптайм {uptime_text()}, "
                 f"перевірок: {len(self.state)}, проблем: {len(bad)}"
                 + (f", алерти приглушено до {time.strftime('%H:%M', time.localtime(self.muted_until))}"
                    if self.muted else "")]
        for key in sorted(self.state, key=lambda k: (self.state[k].ok, k)):
            s = self.state[key]
            mark = paint(GREEN, "✔") if s.ok else paint(RED, "✘")
            lines.append(f"{mark} {s.summary}")
        return lines

    async def close(self) -> None:
        if self._session:
            await self._session.close()


def _ago(ts: float) -> str:
    sec = int(time.time() - ts)
    if sec < 90:
        return f"{sec} с"
    if sec < 5400:
        return f"{sec // 60} хв"
    return f"{sec // 3600} год {sec % 3600 // 60} хв"
