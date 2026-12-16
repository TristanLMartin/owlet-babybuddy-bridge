"""Synthetic session and importer tests; no Owlet or Baby Buddy account needed."""

import asyncio
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import importlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import bridge
from bridge import (BabyBuddy, Reading, Store, discover_with_retry, extra_settings, fetch_reading, forget_owlet_tokens, health,
                    live_snapshot, parse_history_datapoint, recover_history, write_live)
import set_credentials

# Values a password can hold that Compose would mangle (interpolate, decode or cut) if written carelessly.
TRICKY = ["a$b", "aéb", '"', "\\", "#", "`", " ", "p$ss wörd #1 `x` \"q\"", "it's", "${HOME}", "$$", "a\\b",
          "\\u00e9", " lead and trail ", "tab\there", "\\\\x",
          # Compose can't read these from single quotes; they are double-quoted instead
          "a\\", "it's\\", "a\\'b", "$x\\'\"\\"]


NOW_2024 = datetime(2024, 1, 1, 4, 0, tzinfo=timezone.utc)   # "now" for synthetic Baby Buddy timers


class TimersOnly(BabyBuddy):
    """Fake Baby Buddy holding a list of timers; records every request. Like a server that ignores the
    ?child= filter, GET returns every timer of every child."""

    def __init__(self, timers, child=1):
        self.child, self.timers, self.calls = child, [dict(t) for t in timers], []

    async def request(self, method, path, **kwargs):
        self.calls.append((method, path.split("?")[0]))
        if method == "GET":
            return {"results": [dict(t) for t in self.timers]}
        if method == "DELETE":
            self.timers = [t for t in self.timers if f'/{t["id"]}/' not in path]
            return None
        if method == "POST":
            self.timers.append({"id": 100 + len(self.timers), **kwargs["json"]})
            return {"id": 100}
        return {}


def iso_z(value):
    return value.isoformat().replace("+00:00", "Z")


def quiet(fn, *args):
    """Call fn with stdout captured (health() prints its JSON for the Docker health log)."""
    with redirect_stdout(io.StringIO()):
        return fn(*args)


def compose_command():
    if shutil.which("docker"):
        probe = subprocess.run(["docker", "compose", "version"], capture_output=True)
        if probe.returncode == 0:
            return ["docker", "compose"]
    return ["docker-compose"] if shutil.which("docker-compose") else None


def read_single_quoted(text: str) -> str:
    """Reference for how Compose's .env parser reads a single-quoted value (checked against docker compose):
    verbatim, except that \\' is a quote and a backslash before any other character stays as it is."""
    assert text[0] == "'"
    out, escaped = [], False
    for c in text[1:]:
        if c == "'" and not escaped:
            return "".join(out)
        if c == "\\" and not escaped:
            escaped = True
            continue
        if escaped and c != "'":
            out.append("\\")
        escaped = False
        out.append(c)
    raise ValueError("unterminated")


class BridgeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "state.sqlite3")
        self.addCleanup(self.store.db.close)
        self.base = datetime(2024, 1, 1, 3, 0, tzinfo=timezone.utc)

    def sample(self, minute, state=8, connected=True):
        at = self.base + timedelta(minutes=minute)
        return self.store.ingest(Reading("sock-test", at, state, connected=connected), now=at)

    def test_short_wake_is_part_of_one_sleep_and_replay_is_ignored(self):
        for minute in range(7):
            self.sample(minute, 8 if minute < 3 else 15)
        for minute in range(7, 10):
            self.sample(minute, 1)
        for minute in range(10, 13):
            self.sample(minute, 8)
        for minute in range(13, 29):
            self.sample(minute, 1)
        rows = self.store.pending()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["start"], self.base.isoformat(timespec="seconds"))
        self.assertEqual(rows[0]["end"], (self.base + timedelta(minutes=13)).isoformat(timespec="seconds"))
        self.assertEqual(self.sample(28, 1), "duplicate")
        self.assertEqual(len(self.store.pending()), 1)
        self.assertGreater(self.store.durations(rows[0])["deep"], 0)

    def test_gap_saves_only_the_confirmed_sleep(self):
        for minute in range(7):
            self.sample(minute)
        self.sample(12, 1)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))
        self.assertEqual(row["reason"], "data_gap_after_sleep")

    def test_brief_unavailable_sock_resumes_one_sleep(self):
        for minute in range(7):
            self.sample(minute)
        self.sample(7, 1, connected=False)
        self.sample(8, 0)
        for minute in range(9, 13):
            self.sample(minute, 8)
        for minute in range(13, 29):
            self.sample(minute, 1)
        rows = self.store.pending()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["start"], self.base.isoformat(timespec="seconds"))
        self.assertEqual(rows[0]["end"], (self.base + timedelta(minutes=13)).isoformat(timespec="seconds"))

    def test_brief_unavailable_then_awake_uses_first_observed_awake(self):
        for minute in range(7):
            self.sample(minute)
        self.sample(7, 0)
        self.sample(8, 0)
        for minute in range(9, 25):
            self.sample(minute, 1)
        self.assertEqual(self.store.pending()[0]["end"],
                         (self.base + timedelta(minutes=9)).isoformat(timespec="seconds"))

    def test_prolonged_unavailable_sock_saves_observed_sleep(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 14):
            self.sample(minute, 0)
        row = self.store.pending()[0]
        self.assertEqual(row["reason"], "monitoring_stopped_after_sleep")
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))

    def test_removal_without_docking_uses_observed_wake_and_finishes_once(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 12):
            self.sample(minute, 1)
        for minute in range(12, 30):
            self.sample(minute, 0)
        self.assertEqual(len(self.store.pending()), 1)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=7)).isoformat(timespec="seconds"))
        self.assertEqual(row["reason"], "monitoring_stopped_after_awake")
        self.assertIsNone(self.store._state("sock-test")["sleep_start"])

    def test_removal_with_frozen_source_still_saves_observed_sleep(self):
        for minute in range(7):
            self.sample(minute)
        now = self.base + timedelta(minutes=12)
        self.assertEqual(self.store.expire_unavailable(now), 1)
        self.assertEqual(self.store.expire_unavailable(now + timedelta(hours=8)), 0)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))
        self.assertEqual(self.store.durations(row)["light"], 6*60)

    def test_explicit_sock_off_does_not_extend_sleep_from_raw_asleep_state(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 14):
            at = self.base + timedelta(minutes=minute)
            self.store.ingest(Reading("sock-test", at, 8, sock_off=True), now=at)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))
        self.assertEqual(row["reason"], "monitoring_stopped_after_sleep")

    def test_history_replays_recent_datapoints_in_order(self):
        base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=30)
        self.store.ingest(Reading("history-test", base, 8), now=base)
        points = []
        for minute in range(23):
            at = base + timedelta(minutes=minute)
            state = 8 if minute < 7 else 1
            points.append({"datapoint": {"updated_at": at.isoformat(),
                                          "value": f'{{"ss":{state},"sc":2,"chg":0}}'}})

        class FakeAPI:
            async def _request(self, method, path):
                self.method, self.path = method, path
                return {"datapoints": list(reversed(points)), "meta": {"next_page": None}}

        api = FakeAPI()
        self.assertEqual(asyncio.run(recover_history(api, self.store, "history-test")), 22)
        self.assertEqual(len(self.store.pending()), 1)
        self.assertEqual(asyncio.run(recover_history(api, self.store, "history-test")), 0)
        self.assertIn("paginated=true", api.path)
        self.assertIsNone(parse_history_datapoint({"datapoint": {"value": "invalid"}}, "history-test"))

    def test_history_follows_cursor_and_rejects_docked_readings(self):
        base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=10)
        self.store.ingest(Reading("history-pages", base, 8), now=base)

        def point(minute, state=8, charging=0):
            return {"datapoint": {"updated_at": (base + timedelta(minutes=minute)).isoformat(),
                                  "value": f'{{"ss":{state},"sc":2,"chg":{charging}}}'}}

        class FakeAPI:
            paths = []

            async def _request(self, method, path):
                self.paths.append(path)
                if "next=" in path:
                    return {"datapoints": [point(1), point(0)],
                            "meta": {"next_page": None}}
                return {"datapoints": [point(3), point(2)],
                        "meta": {"next_page": "opaque-cursor"}}

        api = FakeAPI()
        self.assertEqual(asyncio.run(recover_history(api, self.store, "history-pages")), 3)
        self.assertEqual(len(api.paths), 2)
        self.assertIn("next=opaque-cursor", api.paths[1])
        self.assertTrue(parse_history_datapoint(point(4, charging=1), "history-pages").docked)

    def test_docking_after_short_unavailable_and_waking_finishes_sleep(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 13):
            self.sample(minute, 1)
        for minute in range(13, 16):
            self.sample(minute, 0)
        for minute in range(16, 20):
            self.sample(minute, 1)
        at = self.base + timedelta(minutes=20)
        self.store.ingest(Reading("sock-test", at, 1, docked=True), now=at)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=7)).isoformat(timespec="seconds"))
        self.assertEqual(row["reason"], "docked_after_awake")
        at += timedelta(minutes=1)
        self.store.ingest(Reading("sock-test", at, 0, docked=True), now=at)
        self.assertEqual(len(self.store.pending()), 1)

    def test_docking_while_asleep_caps_at_last_confirmed_sleep(self):
        for minute in range(7):
            self.sample(minute)
        at = self.base + timedelta(minutes=7)
        self.store.ingest(Reading("sock-test", at, 8, docked=True), now=at)
        row = self.store.pending()[0]
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))
        self.assertEqual(row["reason"], "docked_after_sleep")
        saved = self.store.db.execute("SELECT state,raw_state,docked FROM readings ORDER BY at DESC LIMIT 1").fetchone()
        self.assertEqual(tuple(saved), (-1, 8, 1))

    def test_docking_after_unknown_gap_saves_only_confirmed_sleep(self):
        for minute in range(7):
            self.sample(minute)
        at = self.base + timedelta(minutes=12)
        self.store.ingest(Reading("sock-test", at, 0, docked=True), now=at)
        row = self.store.pending()[0]
        self.assertEqual(row["reason"], "data_gap_after_sleep")
        self.assertEqual(row["end"], (self.base + timedelta(minutes=6)).isoformat(timespec="seconds"))

    def test_live_adapter_reads_charging_when_sock_off_is_false(self):
        class Device:
            serial = "synthetic-device"

            async def update_properties(self):
                return {"properties": {"sleep_state": 1, "last_updated": "2024/01/01 12:00:00",
                                       "sock_off": False, "sock_connection": 2},
                        "raw_properties": {"REAL_TIME_VITALS": {"value": '{"ss":1,"sc":2,"chg":1}'}}}

        reading = asyncio.run(fetch_reading(None, Device()))
        self.assertTrue(reading.docked)
        self.assertFalse(reading.sock_off)

    def test_health_detects_stalled_collection_even_when_database_exists(self):
        path = Path(self.tmp.name) / "state.sqlite3"
        at = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.ingest(Reading("health-test", at, 0, docked=True), now=at)
        self.assertTrue(quiet(health, path))
        with self.store.db:
            self.store.db.execute("UPDATE device_state SET last_at=?", ((at-timedelta(minutes=6)).isoformat(),))
        self.assertFalse(quiet(health, path))

    def test_health_reports_missing_imports_despite_fresh_collection(self):
        path = Path(self.tmp.name) / "state.sqlite3"
        at = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.ingest(Reading("health-test", at, 0, docked=True), now=at)
        with self.store.db:
            self.store.db.execute("INSERT INTO sessions(device,start,status,reason) VALUES(?,?,?,?)",
                                  ("health-test", at.isoformat(), "review", "sock_unavailable"))
        self.assertFalse(quiet(health, path))
        with self.store.db:
            self.store.db.execute("UPDATE sessions SET status='pending'")
        with patch.dict("os.environ", {"SYNC_ENABLED": "true"}):
            self.assertFalse(quiet(health, path))
        with self.store.db:
            self.store.db.execute("UPDATE sessions SET status='sent'")
        self.assertTrue(quiet(health, path))

    def test_existing_database_gets_unavailable_column(self):
        path = Path(self.tmp.name) / "old.sqlite3"
        with sqlite3.connect(path) as db:
            db.execute("""CREATE TABLE device_state (
                device TEXT PRIMARY KEY,last_at TEXT,last_sleep_at TEXT,
                candidate_start TEXT,sleep_start TEXT,wake_start TEXT)""")
        db.close()
        migrated = Store(path)
        self.addCleanup(migrated.db.close)
        columns = {row[1] for row in migrated.db.execute("PRAGMA table_info(device_state)")}
        self.assertIn("unavailable_start", columns)

    def test_temporary_login_failure_retries_without_exiting(self):
        class FakeAPI:
            attempts = 0

            async def authenticate(self):
                self.attempts += 1
                if self.attempts < 3:
                    raise ConnectionError("temporary failure")

            async def get_devices(self):
                return {"response": ["synthetic-device"]}

        delays = []

        async def fake_sleep(seconds):
            delays.append(seconds)

        api = FakeAPI()
        with patch("bridge.asyncio.sleep", fake_sleep), self.assertLogs("owlet_bridge", "WARNING") as logs:
            self.assertEqual(asyncio.run(discover_with_retry(api)), ["synthetic-device"])
        self.assertEqual(delays, [5, 10])
        self.assertEqual(len(logs.output), 2)

    def test_import_posts_once_after_overlap_check(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 23):
            self.sample(minute, 1)
        row = self.store.pending()[0]

        class FakeBabyBuddy(BabyBuddy):
            def __init__(self):
                self.child = 1
                self.calls = []

            async def request(self, method, path, **kwargs):
                self.calls.append(method)
                if method == "GET":
                    return {"next": None, "results": []}
                return {"id": 42}

        bb = FakeBabyBuddy()
        asyncio.run(bb.sync(self.store, row))
        self.assertEqual(bb.calls, ["GET", "POST"])
        self.assertEqual(tuple(self.store.db.execute("SELECT status,babybuddy_id FROM sessions").fetchone()), ("sent", 42))

    def test_live_snapshot_shows_vitals_only_while_worn(self):
        payload = {"properties": {"sleep_state": 15, "last_updated": "2024/01/01 03:10:00", "low_oxygen_alert": True},
                   "raw_properties": {"REAL_TIME_VITALS": {"value": json.dumps(
                       {"ox": 98, "oxta": 97, "hr": 121, "bat": 64, "btt": 500, "chg": 0, "sc": 2, "bso": 1, "ss": 15, "mv": 72, "mvb": 58})}}}
        at = self.base + timedelta(minutes=10)
        worn = live_snapshot(payload, Reading("s", at, 15), {"sleep_start": "2024-01-01T03:00:00+00:00"}, now=at)
        self.assertEqual((worn["stage"], worn["o2"], worn["o2_avg"], worn["hr"], worn["battery"], worn["battery_min"]),
                         ("deep", 98, 97, 121, 64, 500))
        self.assertEqual(worn["asleep_since"], int(self.base.timestamp()))
        self.assertEqual((worn["movement"], worn["movement_raw"]), (58, 72))
        self.assertEqual(worn["alerts"], ["low oxygen"])
        docked = live_snapshot(payload, Reading("s", at, 15, docked=True), {}, now=at)
        self.assertEqual((docked["worn"], docked["charging"], docked["o2"], docked["hr"], docked["stage"], docked["battery"]),
                         (False, True, None, None, None, 64))
        self.assertIsNone(docked["movement"])
        payload["raw_properties"]["REAL_TIME_VITALS"]["value"] = json.dumps({"ox": 255, "hr": 0, "bat": 64})
        self.assertEqual(live_snapshot(payload, Reading("s", at, 8), {}, now=at)["o2"], None)
        live_dir = Path(self.tmp.name) / "live"
        live_dir.mkdir()
        path = live_dir / "owlet.json"
        write_live(path, worn)
        self.assertEqual(json.loads(path.read_text())["hr"], 121)
        self.assertEqual(path.stat().st_mode & 0o777, 0o644)
        self.assertEqual(os.listdir(live_dir), ["owlet.json"])   # no temporary file left behind

    def test_live_snapshot_has_no_identifiers(self):
        payload = {"properties": {"sleep_state": 8, "last_updated": "2024/01/01 03:10:00"},
                   "raw_properties": {"REAL_TIME_VITALS": {"value": json.dumps({"ox": 97, "hr": 120, "sc": 2})}}}
        at = self.base + timedelta(minutes=10)
        text = json.dumps(live_snapshot(payload, Reading("synthetic-serial-1234", at, 8), {}, now=at))
        self.assertNotIn("synthetic-serial", text)
        self.assertNotIn("1234", text)

    def test_extra_features_are_off_by_default(self):
        empty = {k: "" for k in ("LIVE_FILE", "LIVE_SECONDS", "LIVE_TIMER", "LIVE_TIMER_NAME",
                                 "FEEDING_ENDS_SLEEP", "FEEDING_TIMER_PATTERN")}
        with patch.dict("os.environ", empty):
            got = extra_settings(30)
        self.assertEqual((got["live_file"], got["live_seconds"], got["live_timer"], got["feeding_ends_sleep"]),
                         (None, 30, False, False))
        self.assertEqual(got["live_timer_name"], "Monitor sleep (auto)")
        self.assertTrue(got["feeding_pattern"].search("Bottle feed"))
        on = {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "2", "LIVE_TIMER": "true", "LIVE_TIMER_NAME": "Sock sleep",
              "FEEDING_ENDS_SLEEP": "TRUE", "FEEDING_TIMER_PATTERN": "^milk"}
        with patch.dict("os.environ", on):
            got = extra_settings(30)
        self.assertEqual((got["live_file"], got["live_seconds"], got["live_timer"], got["live_timer_name"], got["feeding_ends_sleep"]),
                         (Path("/live/owlet.json"), 15, True, "Sock sleep", True))   # never below 15 s (each tick polls Owlet)
        self.assertIsNone(got["feeding_pattern"].search("Bottle"))
        with patch.dict("os.environ", {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "600"}):
            self.assertEqual(extra_settings(30)["live_seconds"], 30)                # never slower than POLL_SECONDS

    def test_live_timer_follows_open_sleep_and_only_calls_on_change(self):
        class FakeBabyBuddy(BabyBuddy):
            def __init__(self):
                self.child = 1
                self.calls = []
                self.timers = [{"id": 5, "child": 1, "name": "Monitor sleep (auto)", "start": "2024-01-01T01:00:00Z"},
                               {"id": 6, "child": 1, "name": "Feeding", "start": "2024-01-01T02:00:00Z"}]

            async def request(self, method, path, **kwargs):
                self.calls.append((method, path.split("?")[0]))
                if method == "GET":
                    return {"results": list(self.timers)}
                if method == "DELETE":
                    self.timers = [t for t in self.timers if f'/{t["id"]}/' not in path]
                    return None
                if method == "POST":
                    self.timers.append({"id": 7, **kwargs["json"]})
                    return {"id": 7}
                if method == "PATCH":
                    timer = next(t for t in self.timers if f'/{t["id"]}/' in path)
                    timer.update(kwargs["json"])
                return {}

        bb = FakeBabyBuddy()
        name = "Monitor sleep (auto)"
        asyncio.run(bb.live_timer(None, name))          # startup: stale timer from a crash is removed
        self.assertEqual([t["id"] for t in bb.timers], [6])
        start = "2024-01-01T03:00:00+00:00"
        asyncio.run(bb.live_timer(start, name))
        self.assertEqual(bb.timers[-1]["start"], start)
        self.assertEqual(bb.timers[-1]["child"], 1)
        calls = len(bb.calls)
        asyncio.run(bb.live_timer(start, name))         # unchanged: no requests
        self.assertEqual(len(bb.calls), calls)
        asyncio.run(bb.live_timer(None, name))          # woke: timer deleted, feeding timer untouched
        self.assertEqual([t["id"] for t in bb.timers], [6])
        self.assertEqual(bb.calls.count(("POST", "/api/timers/")), 1)   # only one timer was ever created

        # Two timers with the bridge's name (e.g. after a crash): one is kept and moved to the sleep start
        bb = FakeBabyBuddy()
        bb.timers.append({"id": 8, "child": 1, "name": name, "start": "2024-01-01T01:30:00Z"})
        asyncio.run(bb.live_timer(start, name))
        mine = [t for t in bb.timers if t["name"] == name]
        self.assertEqual(len(mine), 1)
        self.assertEqual(bb.calls.count(("POST", "/api/timers/")), 0)
        self.assertEqual(mine[0]["start"], start)

    def test_live_timer_retries_after_a_failure(self):
        class Flaky(BabyBuddy):
            def __init__(self):
                self.child, self.fail, self.posts = 1, True, 0

            async def request(self, method, path, **kwargs):
                if self.fail:
                    raise RuntimeError("synthetic: Baby Buddy unreachable")
                if method == "GET":
                    return {"results": []}
                self.posts += 1
                return {"id": 1}

        bb = Flaky()
        start = "2024-01-01T03:00:00+00:00"
        with self.assertRaises(RuntimeError):
            asyncio.run(bb.live_timer(start, "Monitor sleep (auto)"))
        bb.fail = False
        asyncio.run(bb.live_timer(start, "Monitor sleep (auto)"))   # not remembered as done: tried again
        self.assertEqual(bb.posts, 1)

    def test_babybuddy_delete_of_missing_timer_is_not_an_error(self):
        class Response:
            def __init__(self, status):
                self.status = status

            async def text(self):
                return ""

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        class Session:
            def __init__(self, status):
                self.status = status

            def request(self, method, url, **kwargs):
                return Response(self.status)

        for status in (204, 404):
            self.assertIsNone(asyncio.run(BabyBuddy(Session(status), "http://bb", "t", 1).request("DELETE", "/api/timers/1/")))
        with self.assertRaises(RuntimeError):
            asyncio.run(BabyBuddy(Session(404), "http://bb", "t", 1).request("GET", "/api/timers/"))

    def test_feeding_ends_open_sleep_at_first_awake(self):
        for minute in range(7):
            self.sample(minute)              # asleep, confirmed at minute 5 (start = minute 0)
        for minute in range(7, 10):
            self.sample(minute, 1)           # awake from minute 7, not yet 15 min
        feed = self.base + timedelta(minutes=9)
        self.assertTrue(self.store.finish_for_feeding("sock-test", feed))
        row = self.store.pending()[0]
        self.assertEqual((row["reason"], row["end"]), ("feeding_after_awake", (self.base + timedelta(minutes=7)).isoformat(timespec="seconds")))
        self.assertIsNone(self.store._state("sock-test")["sleep_start"])
        self.assertFalse(self.store.finish_for_feeding("sock-test", feed))   # nothing open any more
        self.assertEqual(len(self.store.pending()), 1)

    def test_feeding_while_sock_reads_sleep_ends_at_feed_start(self):
        for minute in range(12):
            self.sample(minute)
        feed = self.base + timedelta(minutes=10)
        self.assertTrue(self.store.finish_for_feeding("sock-test", feed))
        row = self.store.pending()[0]
        self.assertEqual((row["reason"], row["end"]), ("feeding", feed.isoformat(timespec="seconds")))

    def test_feeding_before_this_sleep_does_not_end_it(self):
        for minute in range(7):
            self.sample(minute)
        self.assertFalse(self.store.finish_for_feeding("sock-test", self.base - timedelta(minutes=30)))
        self.assertIsNotNone(self.store._state("sock-test")["sleep_start"])
        self.assertEqual(self.store.pending(), [])

    def test_feeding_before_sleep_is_confirmed_writes_nothing(self):
        for minute in range(3):
            self.sample(minute)              # settling only (needs 5 min to confirm)
        self.assertFalse(self.store.finish_for_feeding("sock-test", self.base + timedelta(minutes=2)))
        self.assertEqual(self.store.pending(), [])

    def test_no_new_sleep_is_confirmed_during_a_feeding(self):
        for minute in range(12):
            at = self.base + timedelta(minutes=minute)
            self.store.ingest(Reading("sock-test", at, 8), now=at, hold=True)
        st = self.store._state("sock-test")
        self.assertIsNone(st["sleep_start"])
        self.assertIsNone(st["candidate_start"])
        for minute in range(12, 18):      # the feed is over: the baby can fall asleep again
            self.sample(minute)
        self.assertEqual(self.store._state("sock-test")["sleep_start"],
                         (self.base + timedelta(minutes=12)).isoformat(timespec="seconds"))

    def test_hold_does_not_change_an_open_sleep(self):
        for minute in range(7):
            self.sample(minute)
        at = self.base + timedelta(minutes=7)
        self.store.ingest(Reading("sock-test", at, 8), now=at, hold=True)
        self.assertEqual(self.store._state("sock-test")["sleep_start"], self.base.isoformat(timespec="seconds"))

    def test_feeding_since_reads_running_feed_timers_only(self):
        class FakeBabyBuddy(BabyBuddy):
            def __init__(self):
                self.child = 1

            async def request(self, method, path, **kwargs):
                self.path = path
                return {"results": [{"child": 1, "name": "Monitor sleep (auto)", "start": "2024-01-01T01:00:00Z"},
                                    {"child": 1, "name": "Feeding", "start": "2024-01-01T03:10:00Z"},
                                    {"child": 1, "name": "Bottle", "start": "2024-01-01T03:20:00Z"},
                                    {"child": 1, "name": "Tummy time", "start": "2024-01-01T02:00:00Z"},
                                    {"child": 1, "name": None, "start": "2024-01-01T02:30:00Z"}]}
        bb = FakeBabyBuddy()
        got = asyncio.run(bb.feeding_since(now=NOW_2024))
        self.assertEqual(got, datetime(2024, 1, 1, 3, 10, tzinfo=timezone.utc))
        self.assertIn("child=1", bb.path)

        class NoFeed(FakeBabyBuddy):
            async def request(self, method, path, **kwargs):
                return {"results": [{"child": 1, "name": "Monitor sleep (auto)", "start": "2024-01-01T01:00:00Z"}]}
        self.assertIsNone(asyncio.run(NoFeed().feeding_since(now=NOW_2024)))

    def test_feeding_since_never_counts_the_bridges_own_timer(self):
        class FakeBabyBuddy(BabyBuddy):
            def __init__(self):
                self.child = 1

            async def request(self, method, path, **kwargs):
                return {"results": [{"child": 1, "name": "Sleep before feed", "start": "2024-01-01T01:00:00Z"},
                                    {"child": 1, "name": "Milk", "start": "2024-01-01T03:00:00Z"}]}
        bb = FakeBabyBuddy()
        self.assertIsNone(asyncio.run(bb.feeding_since(ignore="Sleep before feed", now=NOW_2024)))
        self.assertEqual(asyncio.run(bb.feeding_since(re.compile("milk", re.I), "Sleep before feed", NOW_2024)),
                         datetime(2024, 1, 1, 3, 0, tzinfo=timezone.utc))

    def test_feeding_ended_sleep_is_imported_once_with_its_reason(self):
        for minute in range(12):
            self.sample(minute)
        self.store.finish_for_feeding("sock-test", self.base + timedelta(minutes=10))
        row = self.store.pending()[0]

        class FakeBabyBuddy(BabyBuddy):
            def __init__(self):
                self.child = 1
                self.created = []

            async def request(self, method, path, **kwargs):
                if method == "GET":
                    return {"next": None, "results": list(self.created)}
                self.created.append({"id": 42, **kwargs["json"]})
                return {"id": 42}

        bb = FakeBabyBuddy()
        asyncio.run(bb.sync(self.store, row))
        self.assertEqual(len(bb.created), 1)
        body = bb.created[0]
        self.assertEqual((body["start"], body["end"]), (self.base.isoformat(timespec="seconds"),
                                                         (self.base + timedelta(minutes=10)).isoformat(timespec="seconds")))
        self.assertIn("Ended when a feeding started", body["notes"])
        # the POST's response was lost: a retry finds the marker instead of writing a second entry
        asyncio.run(bb.sync(self.store, row))
        self.assertEqual(len(bb.created), 1)
        self.assertEqual(tuple(self.store.db.execute("SELECT status,babybuddy_id FROM sessions").fetchone()), ("sent", 42))

    def test_credential_prompt_preserves_babybuddy_fields(self):
        config = Path(self.tmp.name) / ".env"
        config.write_text("BABYBUDDY_TOKEN=test-token\nSYNC_ENABLED=false\nOWLET_EMAIL=\nOWLET_PASSWORD=\n")
        with patch.object(set_credentials, "__file__", str(Path(self.tmp.name) / "set_credentials.py")), \
             patch("builtins.input", return_value="parent@example.com"), \
             patch.object(set_credentials, "getpass", return_value="synthetic password #1"), \
             redirect_stdout(io.StringIO()) as out:
            set_credentials.main()
        self.assertIn("Saved Owlet credentials", out.getvalue())
        text = config.read_text()
        self.assertIn("OWLET_PASSWORD='synthetic password #1'", text)
        self.assertIn("OWLET_EMAIL='parent@example.com'", text)
        self.assertIn("BABYBUDDY_TOKEN=test-token", text)
        self.assertIn("SYNC_ENABLED=false", text)
        self.assertEqual(config.stat().st_mode & 0o777, 0o600)

    def test_credential_prompt_refuses_multiline_or_control_characters(self):
        config = Path(self.tmp.name) / ".env"
        config.write_text("OWLET_EMAIL=\nOWLET_PASSWORD=\n")
        for bad in ("two\nlines", "cr\rhere", "nul\x00", "esc\x1b"):
            with patch.object(set_credentials, "__file__", str(Path(self.tmp.name) / "set_credentials.py")), \
                 patch("builtins.input", return_value="parent@example.com"), \
                 patch.object(set_credentials, "getpass", return_value=bad), \
                 self.assertRaises(SystemExit) as caught:
                set_credentials.main()
            self.assertIn("Not saved", str(caught.exception))
            self.assertNotIn(bad, str(caught.exception))   # never echo the password
        self.assertEqual(config.read_text(), "OWLET_EMAIL=\nOWLET_PASSWORD=\n")

    def test_env_value_is_single_quoted_and_literal(self):
        self.assertEqual(set_credentials.env_value("a$b"), "'a$b'")
        self.assertEqual(set_credentials.env_value("aéb"), "'aéb'")
        self.assertEqual(set_credentials.env_value("it's"), "'it\\'s'")
        self.assertEqual(set_credentials.env_value("a\\b"), "'a\\b'")
        for value in TRICKY:
            quoted = set_credentials.env_value(value)
            if quoted.startswith("'"):
                self.assertEqual(read_single_quoted(quoted), value, value)
            else:   # only values single quotes can't carry
                self.assertTrue("\\'" in value or value.endswith("\\"), value)
        self.assertEqual(set_credentials.env_value("\\"), '"\\\\"')
        self.assertEqual(set_credentials.env_value("$a\\'\"\\"), r'''"\$a\\'\"\\"''')
        for bad in ("a\nb", "a\rb", "a\x1bb", "a\x7fb"):
            with self.assertRaises(ValueError):
                set_credentials.env_value(bad)

    @unittest.skipUnless(compose_command(), "docker compose not installed")
    def test_compose_reads_values_back_exactly(self):
        """The real check: Compose's own parser returns every value unchanged."""
        d = Path(self.tmp.name)
        (d / "compose.yaml").write_text("services:\n  t:\n    image: scratch\n    env_file: .env\n")
        (d / ".env").write_text("".join(f"V{i}={set_credentials.env_value(v)}\n" for i, v in enumerate(TRICKY)),
                                encoding="utf-8")
        out = subprocess.run(compose_command() + ["config", "--format", "json"], cwd=d,
                             capture_output=True, text=True, check=True, env=dict(os.environ, HOME="/nonexistent"))
        env = json.loads(out.stdout)["services"]["t"]["environment"]
        # `config` prints a literal $ as $$ (its own escaping, so the output stays a valid compose file)
        got = {k: v.replace("$$", "$") for k, v in env.items() if k.startswith("V")}
        self.assertEqual(got, {f"V{i}": v for i, v in enumerate(TRICKY)})

    def test_report_on_fresh_database(self):
        out = io.StringIO()
        with redirect_stdout(out):
            bridge.report(Path(self.tmp.name) / "fresh.sqlite3")
        self.assertEqual(out.getvalue(), "no observations yet\n")

    def test_probe_without_network_exits_with_a_message(self):
        import aiohttp
        from pyowletapi.api import OwletAPI

        async def offline(self):
            raise aiohttp.ClientConnectionError("synthetic: name resolution failed")

        with patch.dict("os.environ", {"OWLET_EMAIL": "parent@example.com", "OWLET_PASSWORD": "synthetic"}), \
             patch.object(OwletAPI, "authenticate", offline), self.assertRaises(SystemExit) as caught:
            asyncio.run(bridge.probe())
        self.assertIsInstance(caught.exception.code, str)   # a message, which also means exit status 1
        self.assertIn("could not reach the Owlet API", caught.exception.code)

    def test_nap_settings(self):
        try:
            with patch.dict("os.environ", {"NAP_START_HOUR": "", "NAP_END_HOUR": "", "NAP_MAX_HOURS": ""}):
                importlib.reload(bridge)
                self.assertEqual((bridge.NAP_START_HOUR, bridge.NAP_END_HOUR, bridge.NAP_MAX_HOURS), (9, 17, 2.5))
            with patch.dict("os.environ", {"NAP_START_HOUR": "10", "NAP_END_HOUR": "16", "NAP_MAX_HOURS": "1.75"}):
                importlib.reload(bridge)
                self.assertEqual((bridge.NAP_START_HOUR, bridge.NAP_END_HOUR, bridge.NAP_MAX_HOURS), (10, 16, 1.75))
        finally:
            importlib.reload(bridge)


    def test_forget_tokens_forces_password_login(self):
        """A revoked refresh token must lead to a fresh email/password login, not endless refreshes."""
        from pyowletapi.api import OwletAPI

        async def scenario():
            api = OwletAPI("world", "user@example.com", "pw", token="old", expiry=0, refresh="revoked")
            calls = []

            async def password_verification():
                calls.append("password")
                api._auth_token, api._refresh, api._expiry = "new", "fresh", 9e12

            async def refresh_authentication():
                calls.append("refresh")
                raise AssertionError("must not reuse the revoked refresh token")

            api.password_verification = password_verification
            api.refresh_authentication = refresh_authentication
            forget_owlet_tokens(api)
            await api.authenticate()
            await api.session.close()
            return calls, (api._auth_token, api._refresh)

        calls, tokens = asyncio.run(scenario())
        self.assertEqual(calls, ["password"])
        self.assertEqual(tokens, ("new", "fresh"))

    # ---------------------------------------------------------------- audit fixes

    def test_future_feeding_start_is_clamped_to_now(self):
        for minute in range(12):
            self.sample(minute)              # sock still reads sleep; open sleep from minute 0
        now = self.base + timedelta(minutes=12)
        self.assertTrue(self.store.finish_for_feeding("sock-test", now + timedelta(minutes=3), now=now))
        row = self.store.pending()[0]
        self.assertEqual((row["reason"], row["end"]), ("feeding", now.isoformat(timespec="seconds")))

    def test_future_feeding_start_never_moves_end_past_first_awake(self):
        for minute in range(7):
            self.sample(minute)
        for minute in range(7, 10):
            self.sample(minute, 1)
        now = self.base + timedelta(minutes=10)
        self.assertTrue(self.store.finish_for_feeding("sock-test", now + timedelta(hours=2), now=now))
        row = self.store.pending()[0]
        self.assertEqual((row["reason"], row["end"]),
                         ("feeding_after_awake", (self.base + timedelta(minutes=7)).isoformat(timespec="seconds")))

    def test_feeding_timer_far_in_the_future_is_ignored_with_a_warning(self):
        timers = [{"id": 1, "child": 1, "name": "Feeding", "start": iso_z(NOW_2024 + timedelta(minutes=30))}]
        with self.assertLogs("owlet_bridge", "WARNING") as logs:
            self.assertIsNone(asyncio.run(TimersOnly(timers).feeding_since(now=NOW_2024)))
        self.assertIn("future", logs.output[0])
        # within the allowed clock skew it still counts (finish_for_feeding then clamps it to now)
        near = NOW_2024 + timedelta(minutes=2)
        timers = [{"id": 1, "child": 1, "name": "Feeding", "start": iso_z(near)}]
        self.assertEqual(asyncio.run(TimersOnly(timers).feeding_since(now=NOW_2024)), near)

    def test_live_timer_never_touches_another_childs_timer(self):
        name = "Monitor sleep (auto)"
        other = [{"id": 9, "child": 2, "name": name, "start": "2024-01-01T01:00:00Z"},
                 {"id": 10, "child": None, "name": name, "start": "2024-01-01T01:00:00Z"},
                 {"id": 11, "name": name, "start": "2024-01-01T01:00:00Z"}]
        bb = TimersOnly(other)
        asyncio.run(bb.live_timer(None, name))                    # startup clean-up
        self.assertEqual([t["id"] for t in bb.timers], [9, 10, 11])
        self.assertNotIn("DELETE", [m for m, _ in bb.calls])
        start = "2024-01-01T03:00:00+00:00"
        asyncio.run(bb.live_timer(start, name))                   # sleep opens: our own timer is created
        self.assertEqual(bb.calls.count(("POST", "/api/timers/")), 1)
        self.assertNotIn("PATCH", [m for m, _ in bb.calls])       # the other child's timer was not moved
        asyncio.run(bb.live_timer(None, name))                    # sleep ends: only our timer is deleted
        self.assertEqual([t["id"] for t in bb.timers], [9, 10, 11])
        self.assertEqual([m for m, _ in bb.calls].count("DELETE"), 1)

    def test_feeding_since_ignores_other_and_childless_timers(self):
        timers = [{"id": 1, "child": 2, "name": "Feeding", "start": "2024-01-01T03:00:00Z"},
                  {"id": 2, "child": None, "name": "Bottle", "start": "2024-01-01T03:05:00Z"},
                  {"id": 3, "name": "Nursing", "start": "2024-01-01T03:06:00Z"}]
        self.assertIsNone(asyncio.run(TimersOnly(timers).feeding_since(now=NOW_2024)))
        timers.append({"id": 4, "child": 1, "name": "Feeding", "start": "2024-01-01T03:30:00Z"})
        self.assertEqual(asyncio.run(TimersOnly(timers).feeding_since(now=NOW_2024)),
                         datetime(2024, 1, 1, 3, 30, tzinfo=timezone.utc))

    def test_write_live_replaces_a_symlink_instead_of_following_it(self):
        d = Path(self.tmp.name)
        live = d / "live"
        live.mkdir()
        victim = d / "victim.txt"
        victim.write_text("keep me")
        path = live / "owlet.json"
        path.symlink_to(victim)
        (live / "owlet.json.tmp").symlink_to(victim)              # the old fixed temporary name
        write_live(path, {"hr": 120})
        self.assertEqual(victim.read_text(), "keep me")
        self.assertFalse(path.is_symlink())
        self.assertEqual(json.loads(path.read_text()), {"hr": 120})
        self.assertEqual(sorted(os.listdir(live)), ["owlet.json", "owlet.json.tmp"])

    def test_write_live_failure_leaves_no_temporary_file(self):
        live = Path(self.tmp.name) / "live"
        live.mkdir()
        with self.assertRaises(TypeError):
            write_live(live / "owlet.json", {"bad": object()})    # not JSON-serialisable
        self.assertEqual(os.listdir(live), [])

    def test_live_seconds_below_fifteen_is_raised_to_fifteen(self):
        with patch.dict("os.environ", {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "5"}):
            self.assertEqual(extra_settings(30)["live_seconds"], 15)
        with patch.dict("os.environ", {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "20"}):
            self.assertEqual(extra_settings(30)["live_seconds"], 20)
        with patch.dict("os.environ", {"LIVE_FILE": "", "LIVE_SECONDS": "20"}):
            self.assertEqual(extra_settings(30)["live_seconds"], 30)   # no live file: no extra polling

    def test_bad_extra_settings_warn_and_use_defaults(self):
        bad = {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "ten", "FEEDING_TIMER_PATTERN": "feed("}
        with patch.dict("os.environ", bad), self.assertLogs("owlet_bridge", "WARNING") as logs:
            got = extra_settings(30)
        self.assertEqual(got["live_seconds"], 30)
        self.assertEqual(got["feeding_pattern"].pattern, bridge.DEFAULT_FEEDING_TIMER_PATTERN)
        self.assertTrue(got["feeding_pattern"].search("Bottle"))
        self.assertEqual(len(logs.output), 2)
        self.assertTrue(any("LIVE_SECONDS" in line for line in logs.output))
        self.assertTrue(any("FEEDING_TIMER_PATTERN" in line for line in logs.output))
        with patch.dict("os.environ", {"LIVE_FILE": "/live/owlet.json", "LIVE_SECONDS": "2.5"}), \
             self.assertLogs("owlet_bridge", "WARNING"):
            self.assertEqual(extra_settings(30)["live_seconds"], 30)

    def test_env_example_comments_are_on_their_own_lines(self):
        """Compose reads `KEY= # note` as the value "# note", so no setting line may carry a comment."""
        for line in (Path(__file__).parent / ".env.example").read_text().splitlines():
            if line and not line.startswith("#"):
                self.assertRegex(line, r"^[A-Z_]+=[^#\s]*$", line)


if __name__ == "__main__":
    unittest.main()
