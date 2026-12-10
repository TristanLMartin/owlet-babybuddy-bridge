# Owlet → Baby Buddy sleep bridge

Collects live sleep states from an Owlet **Dream Sock** (v3 sock) (through the unofficial
[`pyowletapi`](https://pypi.org/project/pyowletapi/)) and records each completed
sleep as an entry in [Baby Buddy](https://github.com/babybuddy/babybuddy) (tested
with Baby Buddy 2.x). Light, deep, brief-awake and unobserved durations are written into
the entry's notes as sampled estimates.

It does **not** copy pulse or oxygen values, never sends commands to the sock, and
does not replace the Owlet app's alerts. It is retrospective tracking only.

> The Owlet API is unofficial and may change. The Owlet adapter is isolated in
> `fetch_reading()`, and `bridge.py probe` prints a sanitized view of the fields
> the API returns so a breaking change is quick to diagnose.

## Quick start (Docker Compose)

1. `cp .env.example .env && chmod 600 .env`
2. Fill in the Owlet login without putting it in shell history:
   `python3 set_credentials.py` (prompts for email and a hidden password and
   writes them into `.env`, single-quoted so Compose reads them literally: `$`, `#`,
   quotes, backticks, spaces and non-ASCII characters are kept exactly. Only a value with
   a backslash right before a `'` or at the very end, which Compose can't read from single
   quotes, is double-quoted instead with `\`, `"` and `$` escaped. Multi-line values are
   refused).
3. Set `BABYBUDDY_URL` and `TZ` in `.env` (see [Configuration](#configuration)).
4. `mkdir -p data && sudo chown 1000:1000 data`, then `docker compose build`.
5. Check the sock is visible: `docker compose run --rm bridge python bridge.py probe`.
   It prints field names, sleep state, timestamp, model and only the last four
   characters of the serial. With several socks, set `OWLET_DSN`.
6. Start in dry-run mode (`SYNC_ENABLED=false`): `docker compose up -d`.
   After at least one completed sleep, compare
   `docker compose exec bridge python bridge.py report` with the Owlet app.
7. Create an API token in Baby Buddy (your user → Settings), put it in
   `BABYBUDDY_TOKEN`, set `BABYBUDDY_CHILD_ID` (see `/api/children/`), set
   `SYNC_ENABLED=true` and `docker compose up -d` again.

If Baby Buddy runs in a different Compose project, either attach the bridge to
that project's network or point `BABYBUDDY_URL` at an address the container can
reach (e.g. `http://host.docker.internal:8000` with an `extra_hosts` entry).

## Configuration

All settings are environment variables, read from `.env`.

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `OWLET_EMAIL` / `OWLET_PASSWORD` | yes | – | Owlet account login (use `set_credentials.py`) |
| `OWLET_REGION` | no | `world` | `world` (US and most accounts) or `europe` |
| `OWLET_DSN` | if >1 sock | – | Serial of the sock to follow |
| `BABYBUDDY_URL` | yes | `http://babybuddy:8000` | Base URL of Baby Buddy |
| `BABYBUDDY_TOKEN` | when syncing | – | Baby Buddy API token |
| `BABYBUDDY_CHILD_ID` | when syncing | – | Numeric child id |
| `SYNC_ENABLED` | no | `false` | `true` writes to Baby Buddy; `false` only collects |
| `POLL_SECONDS` | no | `30` | Poll interval (minimum 15) |
| `LOCAL_TIMEZONE` (else `TZ`) | no | `UTC` | Local zone used to decide what counts as a nap |
| `NAP_START_HOUR` / `NAP_END_HOUR` | no | `9` / `17` | Sleeps starting in this local window (whole hours)... |
| `NAP_MAX_HOURS` | no | `2.5` | ...and shorter than this many hours (decimals allowed) are marked as naps |
| `STATE_DB` | no | `/data/bridge.sqlite3` | Local SQLite state |

## How sessions are built

The bridge waits five minutes to confirm sleep and 15 minutes to confirm waking,
using the original transition times. A no-signal period of up to five minutes
does not end an established sleep or count as waking; its duration is labeled
unobserved in Baby Buddy. If it lasts longer, the observed session is saved at
the first preceding awake time, or the last confirmed asleep reading if waking
was not observed. Notes explain the uncertain ending. This supports normal sock
removal without immediately charging it. If source updates stop entirely, a
five-minute timeout also saves the observed session; unknown time is excluded.
Unrecovered gaps over three minutes similarly save only the observed portion.

On startup and after a live gap, the bridge queries authenticated, paginated
`REAL_TIME_VITALS` history, replaying at most six hours and 48 pages newer than
its last saved sample. New installations do not backfill old app history.
History repair is read-only.

Charging/docking ends an established sleep without waiting for 15 minutes of
waking. If waking was already observed, the entry ends at that first awake time;
otherwise it ends at the last confirmed asleep observation and the notes say the
actual waking time is unknown. Raw sleep, connection, sock-off and docking flags
are saved for each reading so these cases can be diagnosed separately.

### Safe imports

Before each write the importer checks Baby Buddy for an overlapping sleep and
puts a unique marker in the notes, so a lost HTTP response can be retried without
creating duplicates. An overlap with a manually entered sleep is held for review
instead of being written. Uploads keep retrying even while Owlet polling fails.

### Login recovery

If Owlet rejects the stored refresh token (for example after a password change),
the bridge clears its cached tokens and logs in again with the email and
password, backing off from 30 s to 30 min. After changing the Owlet password,
update `.env` and recreate the container.

## Operations

- `bridge.py report` – latest observation, active sleep, uploaded and held sessions
  ("no observations yet" before the first reading).
- `bridge.py health` – used by the Docker health check. Unhealthy when saved
  readings are over five minutes old, a session needs review, or imports are
  outstanding while sync is enabled.
- `bridge.py probe` – one-shot sanitized dump of the Owlet API fields. Network or
  login failures end with a one-line error and a non-zero exit status.

`data/` holds a SQLite file with timestamps and sleep states. Back it up with a
SQLite-consistent copy (`sqlite3 data/bridge.sqlite3 ".backup out.sqlite3"`), not
by copying the live file.

## Tests

```sh
pip install -r requirements.txt
python -m unittest test_bridge
```

## License

MIT, see [LICENSE](LICENSE).
