"""Synthetic session and importer tests; no Owlet or Baby Buddy account needed."""

import asyncio
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import importlib
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import bridge
from bridge import (BabyBuddy, Reading, Store, discover_with_retry, fetch_reading, forget_owlet_tokens, health, parse_history_datapoint, recover_history)
import set_credentials

# Values a password can hold that Compose would mangle (interpolate, decode or cut) if written carelessly.
TRICKY = ["a$b", "aéb", '"', "\\", "#", "`", " ", "p$ss wörd #1 `x` \"q\"", "it's", "${HOME}", "$$", "a\\b",
          "\\u00e9", " lead and trail ", "tab\there", "\\\\x",
          # Compose can't read these from single quotes; they are double-quoted instead
          "a\\", "it's\\", "a\\'b", "$x\\'\"\\"]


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


if __name__ == "__main__":
    unittest.main()
