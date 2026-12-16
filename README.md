# Owlet → Baby Buddy sleep bridge

Collects live sleep states from an Owlet **Dream Sock** (v3 sock) (through the unofficial
[`pyowletapi`](https://pypi.org/project/pyowletapi/)) and records each completed
sleep as an entry in [Baby Buddy](https://github.com/babybuddy/babybuddy) (tested
with Baby Buddy 2.x). Light, deep, brief-awake and unobserved durations are written into
the entry's notes as sampled estimates.

It does **not** copy pulse or oxygen values into Baby Buddy, never sends commands to
the sock, and does not replace the Owlet app's alerts. Baby Buddy gets retrospective
sleep tracking only.

Optional extras, all off by default (see [Live file, timer and feedings](#live-file-timer-and-feedings)):
a small live JSON file a dashboard can read, a running Baby Buddy timer while the
baby is asleep, and ending a sleep as soon as a Baby Buddy feeding timer starts.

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
4. `mkdir -p data live && sudo chown 1000:1000 data live`, then `docker compose build`.
   (`live/` is only written when `LIVE_FILE` is set.)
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

### Upgrading

Existing installs need the new `live/` folder before enabling `LIVE_FILE`: otherwise
Docker creates it owned by root and the bridge (user 1000) can't write to it. Run
`mkdir -p live && sudo chown 1000:1000 live`, then `docker compose build && docker compose up -d`.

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
| `LIVE_FILE` | no | empty (off) | Path of the live JSON snapshot, e.g. `/live/owlet.json` (existing installs: `mkdir -p live && sudo chown 1000:1000 live` first, see [Upgrading](#upgrading)) |
| `LIVE_SECONDS` | no | `POLL_SECONDS` | Live file refresh interval (15 s minimum, `POLL_SECONDS` maximum). Below `POLL_SECONDS` the bridge polls Owlet's cloud this often |
| `LIVE_TIMER` | no | `false` | `true` keeps a running Baby Buddy timer during an open sleep (needs `SYNC_ENABLED=true`) |
| `LIVE_TIMER_NAME` | no | `Monitor sleep (auto)` | Name of that timer; the bridge owns every timer of the child with this name |
| `FEEDING_ENDS_SLEEP` | no | `false` | `true` lets a running Baby Buddy feeding timer end an open sleep (needs `SYNC_ENABLED=true`) |
| `FEEDING_TIMER_PATTERN` | no | `feed\|nurs\|breast\|bottle` | Case-insensitive regular expression for feeding timer names |

Empty values fall back to the defaults. The `true`/`false` settings accept only `true` as on.
A `LIVE_SECONDS` that isn't a whole number or a `FEEDING_TIMER_PATTERN` that isn't a valid
regular expression logs a warning and uses the default.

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

## Live file, timer and feedings

These are independent and all off by default. The live file reuses the Owlet payload of
each poll, so at the default `LIVE_SECONDS` (= `POLL_SECONDS`) it adds no Owlet requests.
`LIVE_SECONDS` below `POLL_SECONDS` polls Owlet's cloud that often instead (see below).
The timer and feeding rule only make Baby Buddy requests.

### Live file (`LIVE_FILE`)

Each poll replaces the file atomically (write a temporary file, then rename; mode 644),
so a reader never sees a half-written file. It is a single JSON object of a few hundred
bytes, with Unix timestamps in seconds and `null` for anything unknown:

```json
{"polled_at": 1704078600, "at": 1704078598, "worn": true, "charging": false, "base_on": true,
 "stage": "deep", "o2": 98, "o2_avg": 97, "hr": 121, "battery": 64, "battery_min": 500,
 "movement": 58, "movement_raw": 72,
 "asleep_since": 1704078000, "waking_since": null, "settling_since": null, "alerts": []}
```

| Field | Meaning |
|---|---|
| `polled_at` / `at` | When the bridge polled / the sock's own timestamp for the reading |
| `worn` / `charging` / `base_on` | Sock on the baby and reading / sock on the charger / base station on |
| `stage` | `awake`, `light` or `deep` (`null` unless worn) |
| `o2`, `o2_avg`, `hr` | Oxygen %, Owlet's 10-minute oxygen average, heart rate (`null` unless worn or out of range) |
| `battery` / `battery_min` | Sock battery % and Owlet's estimate of minutes left |
| `movement` / `movement_raw` | Owlet's 0–100 movement meter / its raw movement level |
| `asleep_since` | Start of the bridge's confirmed open sleep (what Baby Buddy will get) |
| `waking_since` | First awake reading of an open sleep, before the 15 minutes that confirm waking |
| `settling_since` | First asleep reading before the 5 minutes that confirm a sleep |
| `alerts` | Active Owlet alert flags, e.g. `"low oxygen"`, `"sock disconnected"` |

It holds no names, account details or serial numbers. A dashboard or script can read it
from a read-only mount of `./live`; treat a `polled_at` more than a few minutes old as
"not reporting". The live file is a convenience display only: it is **not** a monitor and
does not replace the Owlet app's alerts.

`LIVE_SECONDS` sets how often the file is refreshed. Each refresh is a request to Owlet's
cloud, so `LIVE_SECONDS` below `POLL_SECONDS` polls Owlet's cloud that often (minimum 15 s,
the same as `POLL_SECONDS`). Owlet's API is unofficial and may rate-limit or block accounts
that poll too often, so keep it at `POLL_SECONDS` unless you need a faster display. The
sleep pipeline, SQLite and Baby Buddy stay on `POLL_SECONDS` whatever it is; after a poll
error the bridge waits `POLL_SECONDS`.

### Baby Buddy sleep timer (`LIVE_TIMER`)

Baby Buddy has no open-ended sleep entry, so with `LIVE_TIMER=true` (and
`SYNC_ENABLED=true`) the bridge mirrors its open sleep as a running Baby Buddy timer named
`LIVE_TIMER_NAME`, started at the sleep's confirmed start. When the sleep ends the timer is
**deleted** (never saved as an entry) and the finished sleep is imported as usual. Baby
Buddy is only called when the open sleep starts, moves or ends, and a failed call is
retried on the next poll. On startup a leftover timer from a crash is removed.

- Do not "stop and save" this timer as a sleep in the Baby Buddy app: the bridge's own
  import would then overlap it and be held for review instead of written.
- The bridge treats every timer of this child with exactly `LIVE_TIMER_NAME` as its own
  (it may move or delete it), so use a name you don't use for anything else. Timers of
  other children, or with no child set, are never touched.
- If you turn `LIVE_TIMER` off while a timer is running, delete that timer by hand.

### A feeding ends an open sleep (`FEEDING_ENDS_SLEEP`)

Normally an open sleep ends after 15 minutes of awake readings. With
`FEEDING_ENDS_SLEEP=true` (and `SYNC_ENABLED=true`), while a sleep is open or settling the
bridge also checks Baby Buddy (read-only) for a running timer of this child whose name
matches `FEEDING_TIMER_PATTERN` (default: anything containing feed, nurs, breast or
bottle; the bridge's own sleep timer never counts). A timer with no child set is ignored,
and so is one that starts more than 5 minutes in the future (a clock problem; the bridge
logs a warning). If one is running:

- An open sleep ends at once: at the first observed awake reading if there was one,
  otherwise at the feeding timer's start, or now if that is slightly in the future (the
  sock often still reads light sleep while the baby feeds). The entry's notes say which.
  This is the same end the 15-minute rule would have saved, only sooner, and the live
  timer stops with it.
- A feeding timer that started before the sleep did never ends that sleep.
- While the feeding timer runs, asleep readings do not start or confirm a new sleep; once
  it is stopped, a new sleep is confirmed after the usual 5 minutes.

Stop feeding timers when the feed ends: a feeding timer left running stops new sleeps
from being recorded while the setting is on.

The resulting entry goes through the same safe import as any other (overlap check and
duplicate marker below).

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
