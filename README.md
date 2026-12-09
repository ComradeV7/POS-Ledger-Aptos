# Offline POS Ledger

A central ledger for a retail chain whose stores keep selling when the network goes down. Events can
arrive twice, out of order, or a day and a half late, and the books still come out exact. Every total
can be traced back line by line, a closed day never changes, and a gift card can only be overspent by
an amount you can prove in advance.

Built for 300 stores and 2,400 terminals. Python 3.12, FastAPI, PostgreSQL 16, nginx, two API replicas,
all started by Docker Compose.

> The reasoning behind the design, with a diagram, the data model and a table of what can fail, is in
> **[DESIGN.md](DESIGN.md)**.

## What it does

- **Counts every event exactly once**, however many times it is sent and to whichever server.
- **Handles late and out-of-order events.** A return that arrives before its sale waits for it. Late
  money for a closed day is booked as a linked adjustment on the next day, so the closed day never moves.
- **Explains every total.** One call lists each event behind a day's figure and checks that they add up.
- **Caps gift-card risk.** Offline, a card can be overspent by at most K x L (two stores x $25 = $50 by
  default). Online redemption is exact. Anything overspent is flagged.
- **Keeps loyalty points consistent** in any arrival order, and flags accounts that go negative.
- **Rebuilds from the event log** and proves it with a SHA-256 of the state. Snapshots make that fast.
- **Shows it live** on a web page that updates as events commit.

## Quick start

You only need Docker.

```bash
docker compose up --build
```

Then open **http://localhost:8080/live**. The API docs are at http://localhost:8080/docs and a health
check is `curl http://localhost:8080/health`.

To stop and wipe everything: `docker compose down -v`.

## See it work in a minute

With the stack running, start some traffic in a second terminal:

```bash
make demo
```
No `make` (on Windows, for example)? Run what it runs:
```bash
docker compose --profile harness run --rm --entrypoint python chaos -m harness.demo
```

Keep the live page open and follow four beats:

1. **Live ledger.** Sales and returns stream in and totals flash green or red. Within seconds the flag
   boxes light up: over return, loyalty negative, card overspend.
2. **Day close.** After about 10 seconds store 101 closes its day. Its closed total stays frozen, and
   the next sale lands on the following day with a **late adjustment** chip.
3. **Auditability.** Click **why?** on that row. The explain view shows every line behind the total and
   says whether it reconciles.
4. **Resilience.** Run `docker compose kill api2`. The status pill turns amber, then green when the page
   reconnects to the other replica. Bring it back with `docker compose start api2`, then press
   **Verify values**: it re-reads every row and flag count from the API and compares them. (That no event
   is ever dropped or repeated is proven by the tests, not by this button.)

## Tests and checks

| What | Command | Takes |
|---|---|---|
| Automated tests | `make test` | about 4 minutes |
| Chaos run | `make chaos` | about 10 minutes |
| Snapshot benchmark | `make bench ARGS="--n 1000000 --tail 50000"` | about 35 minutes |

Without `make`, in PowerShell (tests and the chaos run need the nightly day-closer switched off):

```powershell
docker compose down -v
$env:AUTO_CLOSE="0"; docker compose up -d --build
docker compose --profile test run --rm tests            # automated tests
docker compose --profile harness run --rm chaos         # chaos run
docker compose --profile test run --rm --build --entrypoint python tests -m harness.bench --n 1000000 --tail 50000
```

**The tests** go after the hard cases, not just the easy ones: duplicates and conflicts, out-of-order
events, closed days, the gift-card cap (checked by deliberately breaking the rule and watching the test
fail), loyalty in every order, deterministic rebuilds, explain, and the live stream. Many compare the app
against an independent model, `harness/oracle.py`, which imports nothing from the app.

**The chaos run** is the stress test. It sends 100,000 messy events from 300 stores (duplicates, early
returns, outages, very late events) while a probe store is read about 50 times a second, 40 gift cards
are spent at several offline stores, and one API replica is killed half way. It then rebuilds the ledger
twice and from a snapshot, and prints a PASS or FAIL for each check. The last runs passed all of them.

**Measured results**

| | Result |
|---|---|
| Chaos run | All 17 checks pass; totals match the independent model to the cent |
| Gift cards | Worst overspend $37.52 against the $50 cap; about 73% of offline attempts were declined, which is the price of that cap |
| Rebuild of about 100k events | 97 s from the log, 6 s from a snapshot; identical hash |
| Replay of 1,000,000 events | about 17.5 minutes |
| Snapshot + 50,000-event tail | 71 s vs 958 s for a full replay (13.5x faster); identical hash |
| 10,000,000 events | about 3 hours to replay in full. This is a projection, not a measurement |

## API at a glance

| Endpoint | Purpose |
|---|---|
| `POST /v1/stores/{id}/batches` | Upload up to 500 events; one status back per event |
| `POST /v1/stores/{id}/close` | Close a business date |
| `GET /v1/stores/{id}/days/{date}` | A day's total, split into regular and adjustments |
| `GET /v1/stores/{id}/days/{date}/explain` | Every line behind that total |
| `GET /v1/flags`, `GET /v1/stores/{id}/flags` | Flags, with filters and paging |
| `POST /v1/giftcards`, `GET /v1/giftcards/{id}`, `POST /v1/giftcards/{id}/redeem` | Issue, read, redeem online |
| `GET /v1/loyalty/{id}`, `POST /v1/loyalty/{id}/burn` | Points balance, burn online |
| `POST /v1/admin/rebuild`, `POST /v1/admin/snapshot`, `GET /v1/admin/hashes` | Rebuild, snapshot, state hashes |
| `GET /v1/stream` | Live events (server-sent, resumable) |

Money is whole minor units (cents); decimals are rejected. Full details are in the API docs.

## Configuration

Settings are environment variables, set in `docker-compose.yml` (defaults in `app/ledger/config.py`).

| Setting | Default | Meaning |
|---|---|---|
| `GIFT_MAX_OFFLINE_STORES` | 2 | K: stores that may accept a card offline |
| `GIFT_OFFLINE_LIMIT_MINOR` | 2500 | L: limit per store, in cents |
| `STORE_TZ` | Asia/Kolkata | Time zone for business dates (the day starts at 02:00) |
| `AUTO_CLOSE` | 1 | Close each day automatically at 02:00. Tests turn this off |
| `CLOSE_GRACE_MIN` | 0 | Extra minutes after 02:00 before a day closes |

## Project layout

```
app/ledger/   the service: ingest, booking, day close, gift cards, loyalty, rebuild, reports, live stream
hub/          the store-side rules for offline gift cards (counter kept on disk, fails closed)
harness/      independent model, workload generator, chaos run, benchmark, demo traffic
tests/        unit and integration tests
DESIGN.md     design, data model, trade-offs, failure modes
```

## How it was built

Simple first, then better, one working step at a time, with tests passing before the next step began:

1. A stack that starts with one command, and idempotent ingest (the simplest version that never double counts).
2. An independent model and a seeded workload generator, so there was always something to check against.
3. Sales, voids, returns and returns that arrive early.
4. Day close and linked adjustments.
5. Gift cards: exact online, capped offline.
6. Rebuild with hashes, then snapshots.
7. Loyalty, then explain and flags.
8. The chaos run and the benchmark.
9. The live page.

A clean copy of the project (no history, no caches) was started with a single `docker compose up`, and the
full test suite was run from it, to make sure nothing depends on files that only exist on one machine.

## Known limits

- **A hub that loses its counter file can cost extra.** It refuses every card until it looks
  the card up online again, but spend it had approved and not yet uploaded is forgotten. One loss can
  therefore cost up to L that the ledger never sees, plus up to L more: about 2L for that store. A crash
  halfway through writing the file is safe, because the file is replaced atomically.
- **Loyalty points are not clawed back** when a sale is returned or voided.
- **A rebuild pauses writes** (ingest and online redemption) while it runs. Reading is never blocked.
- **One PostgreSQL.** It is the single point of failure.
- **No authentication.** Terminals are trusted, and `ALLOW_CLOCK_OVERRIDE` exists for tests only.
- **Some offline purchases are declined**, because only K stores accept a card offline.
- **Live page:** the feed pauses while a long transaction such as a rebuild is open, then catches up.
- **Not handled:** returns across stores, card top-ups and multiple currencies.
- **No migrations.** After a schema change, recreate the database with `docker compose down -v`.
- **Scale.** Measured up to a million events; beyond that is a projection.
