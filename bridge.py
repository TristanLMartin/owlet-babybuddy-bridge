#!/usr/bin/env python3
"""Owlet sleep-state collector and one-way Baby Buddy importer.

No Baby Buddy writes occur until SYNC_ENABLED=true. Unknown or stale Owlet data
never counts as waking. All timestamps stored in SQLite are UTC.
"""

from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import sys
import time
from urllib.parse import urlencode
from zoneinfo import ZoneInfo


def local_zone() -> ZoneInfo:
    """Time zone used to decide whether a sleep is a nap (LOCAL_TIMEZONE, else TZ, else UTC)."""
    return ZoneInfo(os.getenv("LOCAL_TIMEZONE") or os.getenv("TZ") or "UTC")


# A sleep counts as a nap when it starts in [NAP_START_HOUR, NAP_END_HOUR) local time
# and lasts less than NAP_MAX_HOURS.
# (Empty values fall back to the defaults; NAP_MAX_HOURS may be fractional, e.g. 2.5.)
NAP_START_HOUR = int(os.getenv("NAP_START_HOUR") or "9")
NAP_END_HOUR = int(os.getenv("NAP_END_HOUR") or "17")
NAP_MAX_HOURS = float(os.getenv("NAP_MAX_HOURS") or "2.5")

LOG = logging.getLogger("owlet_bridge")
UTC = timezone.utc
ASLEEP = {8, 15}  # Owlet v3: light and deep sleep
AWAKE = 1
CONFIRM_SLEEP = timedelta(minutes=5)
CONFIRM_AWAKE = timedelta(minutes=15)
MAX_SAMPLE_GAP = timedelta(minutes=3)
MAX_STALENESS = timedelta(minutes=3)
UNAVAILABLE_GRACE = timedelta(minutes=5)
HISTORY_PAGE_SIZE = 100
HISTORY_MAX_PAGES = 48


def iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds")


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


@dataclass(frozen=True)
class Reading:
    device: str
    at: datetime
    state: int
    sock_off: bool = False
    connected: bool = True
    docked: bool = False


class Store:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS device_state (
                device TEXT PRIMARY KEY,
                last_at TEXT,
                last_sleep_at TEXT,
                candidate_start TEXT,
                sleep_start TEXT,
                wake_start TEXT,
                unavailable_start TEXT
            );
            CREATE TABLE IF NOT EXISTS readings (
                device TEXT NOT NULL,
                at TEXT NOT NULL,
                state INTEGER NOT NULL,
                PRIMARY KEY (device, at)
            );
            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY,
                device TEXT NOT NULL,
                start TEXT NOT NULL,
                end TEXT,
                status TEXT NOT NULL,
                reason TEXT NOT NULL,
                babybuddy_id INTEGER,
                detail TEXT,
                UNIQUE (device, start)
            );
            CREATE INDEX IF NOT EXISTS sessions_status ON sessions(status);
        """)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(device_state)")}
        if "unavailable_start" not in columns:
            self.db.execute("ALTER TABLE device_state ADD COLUMN unavailable_start TEXT")
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(readings)")}
        for name in ("raw_state", "connected", "sock_off", "docked"):
            if name not in columns:
                self.db.execute(f"ALTER TABLE readings ADD COLUMN {name} INTEGER")
        self.db.commit()

    def _state(self, device: str) -> dict:
        row = self.db.execute("SELECT * FROM device_state WHERE device=?", (device,)).fetchone()
        return dict(row) if row else dict(device=device, last_at=None, last_sleep_at=None,
                                      candidate_start=None, sleep_start=None, wake_start=None,
                                      unavailable_start=None)

    def latest_at(self, device: str) -> datetime | None:
        value = self._state(device)["last_at"]
        return parse_time(value) if value else None

    def _finish_observed(self, state: dict, source: str) -> str:
        """Save confirmed sleep only; never extend a record into missing data."""
        result = "observed"
        if state["sleep_start"]:
            end = state["wake_start"] or state["last_sleep_at"]
            reason = source + ("_after_awake" if state["wake_start"] else "_after_sleep")
            self.db.execute(
                "INSERT OR IGNORE INTO sessions(device,start,end,status,reason) VALUES(?,?,?,?,?)",
                (state["device"], state["sleep_start"], end, "pending", reason),
            )
            result = "sleep_finished"
        state.update(candidate_start=None, sleep_start=None, wake_start=None,
                     last_sleep_at=None, unavailable_start=None)
        return result

    def expire_unavailable(self, now: datetime | None = None) -> int:
        """Finish observed sleep even when removal stops source updates entirely."""
        now = now or datetime.now(UTC)
        count = 0
        with self.db:
            for row in self.db.execute("SELECT * FROM device_state WHERE sleep_start IS NOT NULL").fetchall():
                state = dict(row)
                since = state["unavailable_start"] or state["last_at"]
                if since and now - parse_time(since) > UNAVAILABLE_GRACE:
                    self._finish_observed(state, "monitoring_stopped")
                    self.db.execute("""UPDATE device_state SET candidate_start=NULL,
                        sleep_start=NULL,wake_start=NULL,last_sleep_at=NULL,
                        unavailable_start=NULL WHERE device=?""", (state["device"],))
                    count += 1
        return count

    def ingest(self, reading: Reading, now: datetime | None = None) -> str:
        """Process one observation. Only a new device timestamp changes state."""
        if reading.at.tzinfo is None:
            raise ValueError("Owlet reading has no timezone")
        at = reading.at.astimezone(UTC)
        now = now or datetime.now(UTC)
        if now - at > MAX_STALENESS or at - now > timedelta(minutes=1):
            return "stale"
        state = self._state(reading.device)
        last = parse_time(state["last_at"]) if state["last_at"] else None
        if last and at <= last:
            return "duplicate"
        valid = reading.connected and not reading.sock_off and not reading.docked and reading.state in ASLEEP | {AWAKE}
        gap = last is not None and at - last > MAX_SAMPLE_GAP
        result = "observed"
        with self.db:
            unavailable = parse_time(state["unavailable_start"]) if state["unavailable_start"] else None
            prolonged_unavailable = unavailable is not None and at - unavailable > UNAVAILABLE_GRACE
            if gap or prolonged_unavailable:
                result = self._finish_observed(state, "data_gap" if gap else "monitoring_stopped")
            if reading.docked:
                # Charging is an explicit end of wear, unlike a temporary lost
                # signal. Retain the observed waking time, or conservatively
                # cap the record at the last confirmed asleep observation.
                dock_result = self._finish_observed(state, "docked")
                if dock_result == "sleep_finished":
                    result = dock_result
            elif not valid:
                # A short no-signal spell is neither sleep nor waking. Keep an
                # established sleep open, but do not confirm a new sleep across it.
                state["candidate_start"] = None
                if not state["unavailable_start"]:
                    state["unavailable_start"] = iso(at)
            else:
                state["unavailable_start"] = None
            if valid:
                if reading.state in ASLEEP:
                    if not state["sleep_start"]:
                        if not state["candidate_start"]:
                            state["candidate_start"] = iso(at)
                        elif at - parse_time(state["candidate_start"]) >= CONFIRM_SLEEP:
                            state["sleep_start"] = state["candidate_start"]
                            state["candidate_start"] = None
                            result = "sleep_started"
                    state["wake_start"] = None
                    state["last_sleep_at"] = iso(at)
                elif reading.state == AWAKE:
                    state["candidate_start"] = None
                    if state["sleep_start"]:
                        if not state["wake_start"]:
                            state["wake_start"] = iso(at)
                        elif at - parse_time(state["wake_start"]) >= CONFIRM_AWAKE:
                            self.db.execute(
                                "INSERT OR IGNORE INTO sessions(device,start,end,status,reason) VALUES(?,?,?,?,?)",
                                (reading.device, state["sleep_start"], state["wake_start"], "pending", "awake"),
                            )
                            state.update(sleep_start=None, wake_start=None, last_sleep_at=None)
                            result = "sleep_finished"
            self.db.execute("""INSERT INTO readings
                (device,at,state,raw_state,connected,sock_off,docked) VALUES(?,?,?,?,?,?,?)""",
                (reading.device, iso(at), reading.state if valid else -1, reading.state,
                 int(reading.connected), int(reading.sock_off), int(reading.docked)))
            state["last_at"] = iso(at)
            self.db.execute("""INSERT INTO device_state
                (device,last_at,last_sleep_at,candidate_start,sleep_start,wake_start,unavailable_start)
                VALUES(:device,:last_at,:last_sleep_at,:candidate_start,:sleep_start,:wake_start,:unavailable_start)
                ON CONFLICT(device) DO UPDATE SET
                  last_at=excluded.last_at,last_sleep_at=excluded.last_sleep_at,
                  candidate_start=excluded.candidate_start,sleep_start=excluded.sleep_start,
                  wake_start=excluded.wake_start,unavailable_start=excluded.unavailable_start""", state)
        return result

    def pending(self):
        return self.db.execute("SELECT * FROM sessions WHERE status='pending' ORDER BY start").fetchall()

    def durations(self, row: sqlite3.Row) -> dict[str, int]:
        points = self.db.execute(
            "SELECT at,state FROM readings WHERE device=? AND at>=? AND at<=? ORDER BY at",
            (row["device"], row["start"], row["end"]),
        ).fetchall()
        seconds = {"light": 0, "deep": 0, "awake": 0}
        for before, after in zip(points, points[1:]):
            elapsed = (parse_time(after["at"]) - parse_time(before["at"])).total_seconds()
            if elapsed <= MAX_SAMPLE_GAP.total_seconds():
                if before["state"] == 8:
                    seconds["light"] += round(elapsed)
                elif before["state"] == 15:
                    seconds["deep"] += round(elapsed)
                elif before["state"] == AWAKE:
                    seconds["awake"] += round(elapsed)
        total = round((parse_time(row["end"]) - parse_time(row["start"])).total_seconds())
        seconds["unobserved"] = max(0, total - sum(seconds.values()))
        return seconds

    def mark(self, session_id: int, status: str, babybuddy_id: int | None = None, detail: str | None = None):
        with self.db:
            self.db.execute("UPDATE sessions SET status=?,babybuddy_id=?,detail=? WHERE id=?",
                            (status, babybuddy_id, detail, session_id))


def source_timestamp(properties: dict) -> datetime:
    # pyowletapi converts the source's UTC data_updated_at into this naive format.
    stamp = properties.get("last_updated")
    if not stamp:
        raise ValueError("Owlet payload lacks last_updated; cannot safely timestamp sleep")
    return datetime.strptime(stamp, "%Y/%m/%d %H:%M:%S").replace(tzinfo=UTC)


async def fetch_reading(api, device) -> Reading:
    payload = await device.update_properties()
    properties = payload["properties"]
    if "sleep_state" not in properties:
        raise ValueError("Owlet device has no sleep_state; adapter needs model-specific investigation")
    raw = payload.get("raw_properties", {}).get("REAL_TIME_VITALS", {}).get("value", {})
    vitals = json.loads(raw) if isinstance(raw, str) else raw
    return Reading(
        device=device.serial,
        at=source_timestamp(properties),
        state=int(properties["sleep_state"]),
        sock_off=bool(properties.get("sock_off", False)),
        connected=bool(properties.get("sock_connection", 1)),
        docked=int(vitals.get("chg", 0)) in (1, 2),
    )


def parse_history_datapoint(item: dict, device: str) -> Reading | None:
    """Extract only sleep/connection fields from an Ayla REAL_TIME_VITALS point."""
    try:
        point = item.get("datapoint", item)
        value = point["value"]
        fields = json.loads(value) if isinstance(value, str) else value
        if not isinstance(fields, dict):
            return None
        stamp = point.get("updated_at") or point["created_at"]
        at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if at.tzinfo is None:
            return None
        return Reading(device=device, at=at, state=int(fields["ss"]),
                       connected=bool(int(fields.get("sc", 0))),
                       docked=int(fields.get("chg", 0)) in (1, 2))
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return None


async def recover_history(api, store: Store, device: str, max_pages: int = HISTORY_MAX_PAGES) -> int:
    """Replay recent cloud datapoints newer than our last saved sample.

    The authenticated Ayla endpoint accepts at most 100 points per page.
    Catchup is bounded to six hours and never backfills a new
    installation without a known anchor.
    """
    anchor = store.latest_at(device)
    if anchor is None:
        return 0
    anchor = max(anchor, datetime.now(UTC) - timedelta(hours=6))
    cursor = None
    points: dict[str, Reading] = {}
    for _ in range(max_pages):
        params = {"paginated": "true", "per_page": HISTORY_PAGE_SIZE}
        if cursor:
            params.update(is_forward_page="true", next=cursor)
        path = f"/dsns/{device}/properties/REAL_TIME_VITALS/datapoints.json?{urlencode(params)}"
        response = await api._request("GET", path)
        if not isinstance(response, dict) or not isinstance(response.get("datapoints"), list):
            raise ValueError("Owlet history response has an unexpected shape")
        page = response["datapoints"]
        if not page:
            break
        oldest = None
        for item in page:
            reading = parse_history_datapoint(item, device)
            if reading is None:
                continue
            oldest = min(oldest, reading.at) if oldest else reading.at
            if reading.at > anchor:
                points[iso(reading.at)] = reading
        if oldest is not None and oldest <= anchor:
            break
        cursor = response.get("meta", {}).get("next_page")
        if not cursor:
            break
    count = 0
    for reading in sorted(points.values(), key=lambda item: item.at):
        if store.ingest(reading, now=reading.at) not in ("duplicate", "stale"):
            count += 1
    return count


def forget_owlet_tokens(api) -> None:
    """Drop cached Owlet tokens so the next call logs in again with email/password.

    pyowletapi only falls back to a password login when it holds no access *and*
    no refresh token. A refresh token Owlet has revoked (password change, server
    side expiry) would otherwise fail every poll forever ("Refresh token not valid").
    """
    api._auth_token = None
    api._refresh = None
    api._expiry = None


async def discover_with_retry(api):
    """Keep the service alive through temporary Owlet login or discovery errors."""
    delay = 5
    while True:
        try:
            await api.authenticate()
            return (await api.get_devices())["response"]
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("Owlet login/device discovery failed (%s); retrying in %ss",
                        type(exc).__name__, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 300)


class BabyBuddy:
    def __init__(self, session: aiohttp.ClientSession, base: str, token: str, child: int):
        self.session, self.base, self.token, self.child = session, base.rstrip("/"), token, child

    async def request(self, method: str, path: str, **kwargs):
        headers = {"Authorization": f"Token {self.token}"}
        async with self.session.request(method, self.base + path, headers=headers, **kwargs) as response:
            body = await response.text()
            if response.status not in (200, 201):
                raise RuntimeError(f"Baby Buddy {method} {path.split('?')[0]} returned HTTP {response.status}: {body[:200]}")
            return json.loads(body)

    async def sync(self, store: Store, row: sqlite3.Row):
        start, end = parse_time(row["start"]), parse_time(row["end"])
        key = hashlib.sha256(f'{row["device"]}|{row["start"]}'.encode()).hexdigest()[:16]
        marker = f"owlet-bridge:{key}"
        query = urlencode({"child": self.child, "end_min": iso(start - timedelta(seconds=1)),
                           "start_max": iso(end + timedelta(seconds=1)), "limit": 100})
        existing = await self.request("GET", "/api/sleep/?" + query)
        if existing.get("next"):
            store.mark(row["id"], "review", detail="More than 100 overlapping sleep entries")
            return
        for item in existing["results"]:
            if marker in (item.get("notes") or ""):
                store.mark(row["id"], "sent", item["id"], "found_existing_marker")
                return
            if parse_time(item["start"]) < end and (not item.get("end") or parse_time(item["end"]) > start):
                store.mark(row["id"], "review", detail=f'Overlaps Baby Buddy sleep {item["id"]}')
                return
        durations = store.durations(row)
        local_start = start.astimezone(local_zone())
        nap = (NAP_START_HOUR <= local_start.hour < NAP_END_HOUR
               and end - start < timedelta(hours=NAP_MAX_HOURS))
        ending = {
            "docked_after_awake": " Sock docked before wake confirmation; end is the first observed awake time.",
            "docked_after_sleep": " Sock docked while asleep; end is the last confirmed sleep observation. Actual waking time is unknown.",
            "monitoring_stopped_after_awake": " Monitoring stopped after waking was observed; end is the first observed awake time.",
            "monitoring_stopped_after_sleep": " Monitoring stopped; end is the last confirmed sleep observation. Actual waking time is unknown.",
            "data_gap_after_awake": " Source data gap; end is the first observed awake time before the gap.",
            "data_gap_after_sleep": " Source data gap; only sleep through the last confirmed sleep observation is included. Actual waking time is unknown.",
        }.get(row["reason"], "")
        body = {
            "child": self.child, "start": iso(start), "end": iso(end), "nap": nap,
            "notes": (f"Imported from Owlet ({marker}). Light: {durations['light']//60} min; "
                      f"deep: {durations['deep']//60} min; awake within session: "
                      f"{durations['awake']//60} min; unobserved: "
                      f"{durations['unobserved']//60} min. Sleep stages are sampled estimates.{ending}"),
        }
        created = await self.request("POST", "/api/sleep/", json=body)
        store.mark(row["id"], "sent", created["id"])
        LOG.info("Created Baby Buddy sleep id=%s start=%s end=%s", created["id"], row["start"], row["end"])


async def run():
    import aiohttp
    from pyowletapi.api import OwletAPI
    from pyowletapi.exceptions import OwletAuthenticationError
    from pyowletapi.sock import Sock

    email, password = os.getenv("OWLET_EMAIL"), os.getenv("OWLET_PASSWORD")
    if not email or not password:
        raise SystemExit("OWLET_EMAIL and OWLET_PASSWORD are required")
    region = os.getenv("OWLET_REGION", "world")
    seconds = max(15, int(os.getenv("POLL_SECONDS", "30")))
    enabled = os.getenv("SYNC_ENABLED", "false").lower() == "true"
    store = Store(Path(os.getenv("STATE_DB", "/data/bridge.sqlite3")))
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        api = OwletAPI(region, email, password, session=session)
        devices = await discover_with_retry(api)
        target = os.getenv("OWLET_DSN", "")
        socks = [Sock(api, item["device"]) for item in devices]
        if target:
            socks = [sock for sock in socks if sock.serial == target]
        if len(socks) != 1:
            raise SystemExit(f"Expected one selected Owlet sock, got {len(socks)}; set OWLET_DSN")
        sock = socks[0]
        LOG.info("Owlet device selected: model=%s serial suffix=%s; Baby Buddy sync=%s",
                 sock.model, sock.serial[-4:], enabled)
        bb = None
        if enabled:
            token = os.getenv("BABYBUDDY_TOKEN", "")
            child = os.getenv("BABYBUDDY_CHILD_ID", "")
            if not token or not child:
                raise SystemExit("BABYBUDDY_TOKEN and BABYBUDDY_CHILD_ID required for sync")
            bb = BabyBuddy(session, os.getenv("BABYBUDDY_URL", "http://babybuddy:8000"), token, int(child))
        try:
            recovered = await recover_history(api, store, sock.serial)
            if recovered:
                LOG.info("Recovered %s Owlet sleep-state samples from recent history", recovered)
        except Exception:
            LOG.warning("Owlet history recovery unavailable; continuing with live samples", exc_info=True)
        auth_failures = 0
        while True:
            try:
                reading = await fetch_reading(api, sock)
                latest = store.latest_at(sock.serial)
                if latest and reading.at - latest > MAX_SAMPLE_GAP:
                    try:
                        recovered = await recover_history(api, store, sock.serial)
                        if recovered:
                            LOG.info("Filled live gap with %s Owlet history samples", recovered)
                    except Exception:
                        LOG.warning("Owlet gap recovery unavailable; applying review rule", exc_info=True)
                result = store.ingest(reading)
                if result not in ("observed", "duplicate"):
                    LOG.info("Owlet sample %s at=%s result=%s", reading.state, iso(reading.at), result)
            except asyncio.CancelledError:
                raise
            except OwletAuthenticationError as exc:
                # Revoked/expired login: re-login with the saved credentials, backing off
                # so a wrong password doesn't hammer Owlet (30 s, 1, 2, 4 ... 30 min).
                auth_failures += 1
                LOG.warning("Owlet login rejected (%s); logging in again with saved credentials "
                            "(attempt %s)", exc, auth_failures)
                forget_owlet_tokens(api)
                if auth_failures > 1:
                    await asyncio.sleep(min(30 * 2 ** (auth_failures - 1), 1800) - seconds)
            except Exception:
                LOG.exception("Owlet bridge poll failed")
            else:
                if auth_failures:
                    LOG.info("Owlet login recovered after %s attempt(s)", auth_failures)
                auth_failures = 0
            try:
                finished = store.expire_unavailable()
                if finished:
                    LOG.info("Saved %s observed sleep sessions after monitoring stopped", finished)
                if bb:
                    for row in store.pending():
                        await bb.sync(store, row)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Owlet bridge finish/sync failed")
            await asyncio.sleep(seconds)


async def probe():
    """Read one payload and print its structure without names, vitals, or tokens. Network and login
    failures end with a one-line error (exit status 1) instead of a traceback."""
    import aiohttp
    from pyowletapi.exceptions import OwletError

    email, password = os.getenv("OWLET_EMAIL"), os.getenv("OWLET_PASSWORD")
    if not email or not password:
        raise SystemExit("OWLET_EMAIL and OWLET_PASSWORD are required")
    try:
        await _probe(email, password)
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as ex:
        raise SystemExit(f"probe failed: could not reach the Owlet API ({type(ex).__name__}). "
                         "Check this machine's network/DNS and OWLET_REGION, then try again.") from None
    except OwletError as ex:
        raise SystemExit(f"probe failed: Owlet login or API error ({type(ex).__name__}). "
                         "Check OWLET_EMAIL, OWLET_PASSWORD and OWLET_REGION.") from None


async def _probe(email: str, password: str):
    import aiohttp
    from pyowletapi.api import OwletAPI
    from pyowletapi.sock import Sock

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        api = OwletAPI(os.getenv("OWLET_REGION", "world"), email, password, session=session)
        await api.authenticate()
        devices = (await api.get_devices())["response"]
        target = os.getenv("OWLET_DSN", "")
        socks = [Sock(api, item["device"]) for item in devices]
        for sock in socks:
            if target and sock.serial != target:
                continue
            result = await sock.update_properties()
            properties = result["properties"]
            raw = result["raw_properties"]
            print(json.dumps({
                "model": sock.model,
                "serial_suffix": sock.serial[-4:],
                "version": sock.version,
                "field_names": sorted(properties),
                "raw_field_names": sorted(raw),
                "sleep_state": properties.get("sleep_state"),
                "last_updated": properties.get("last_updated"),
                "sock_off": properties.get("sock_off"),
                "sock_connection": properties.get("sock_connection"),
            }, indent=2))


def report(path: Path):
    store = Store(path)
    collectors = store.db.execute("SELECT last_at,sleep_start,wake_start,unavailable_start FROM device_state").fetchall()
    if not collectors:
        print("no observations yet")
    for row in collectors:
        print({"collector": dict(row)})
    for row in store.db.execute("SELECT id,start,end,status,reason,babybuddy_id,detail FROM sessions ORDER BY start DESC LIMIT 25"):
        print(dict(row))


def health(path: Path) -> bool:
    """Check collection and unresolved imports without account access or writes."""
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            rows = db.execute("SELECT last_at FROM device_state").fetchall()
            review = db.execute("SELECT count(*) FROM sessions WHERE status='review'").fetchone()[0]
            pending = db.execute("SELECT count(*) FROM sessions WHERE status='pending'").fetchone()[0]
        ages = [(datetime.now(UTC) - parse_time(row[0])).total_seconds() for row in rows if row[0]]
        fresh = bool(ages) and all(-60 <= age <= 300 for age in ages)
        enabled = os.getenv("SYNC_ENABLED", "false").lower() == "true"
        healthy = fresh and not review and (not enabled or not pending)
        print(json.dumps({"healthy": healthy, "fresh_observations": fresh,
                          "observation_age_seconds": [round(age) for age in ages],
                          "sessions_needing_review": review, "pending_imports": pending}))
        return healthy
    except (sqlite3.Error, ValueError):
        print('{"fresh_observations": false}')
        return False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if len(sys.argv) > 1 and sys.argv[1] == "report":
        report(Path(os.getenv("STATE_DB", "/data/bridge.sqlite3")))
    elif len(sys.argv) > 1 and sys.argv[1] == "probe":
        asyncio.run(probe())
    elif len(sys.argv) > 1 and sys.argv[1] == "health":
        sys.exit(0 if health(Path(os.getenv("STATE_DB", "/data/bridge.sqlite3"))) else 1)
    else:
        asyncio.run(run())
