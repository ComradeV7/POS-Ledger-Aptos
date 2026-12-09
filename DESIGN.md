# Offline POS Ledger: design

Stores keep selling when the network is down, and the numbers still have to add up afterwards. This
ledger takes in events that arrive twice, out of order, or a day and a half late, and keeps the books
exact and explainable anyway.

## Assumptions
- A store can be offline for up to 6 hours, and an event can reach the ledger up to 48 hours after it happened.
- All terminals in a store share one hub, which is the thing that remembers offline gift-card spend.
- One chain, one time zone (Asia/Kolkata). The business day starts at 02:00, so a 1 a.m. sale belongs to yesterday.
- Terminals give every event a unique id and resend until the server acknowledges it.
- Money is whole minor units (cents). Floats are rejected, never rounded.
- Terminals are trusted. There is no authentication or tamper protection.

## Shape

```mermaid
flowchart LR
  T[Terminals] --> H["Store hub<br/>(offline gift-card counter on disk)"]
  H -->|batches, resent until acknowledged| N[nginx]
  N --> A1[api replica 1]
  N --> A2[api replica 2]
  A1 & A2 --> P[("PostgreSQL<br/>events log = the truth<br/>read models = derived")]
  P -. NOTIFY .-> A1 & A2
  A1 & A2 -->|SSE, resumable| L[Live page]
  A1 & A2 -.-> C[closer loop, 02:00]
```

One idea carries the whole design: **the append-only `events` table is the truth, and every other table
is derived from it by a single function, `apply()`.** Live ingest and rebuild both call that same
function, so a rebuild can't quietly disagree with what the system did live.

## Data model

| Table | What it holds | Key that keeps it honest |
|---|---|---|
| `events` | Every accepted event, in arrival order (`seq`) | `(store_id, event_id)` unique; only one `SALE` per `sale_id` |
| `ingest_log` | Duplicates, conflicts and rejected events | History only; not rebuilt |
| `sale_booked` | What each sale currently contributes | `sale_id` |
| `day_totals`, `store_state` | Per store-day totals and its open/closed status; how far each store is closed | `(store_id, business_date)` |
| `adjustments` | Late money for a closed day, posted on the next open day and linked back | `(store_id, trigger_event_id, original_date)` |
| `event_audit` | One line per event per date it moved money: the "why" behind a total | |
| `flags` | Anything finance or fraud should look at | `(flag, subject_type, subject_id)` |
| `gift_cards`, `card_offline_stores` | Balance, per-store limit, and which stores may spend offline | `card_id` |
| `loyalty_accounts` | Points balance | `account_id` |
| `snapshots` | Copies of the read models at a point in the log | |

Everything except `events` and `ingest_log` can be thrown away and rebuilt.

## How it stays consistent

**Each event counts once.** A resend with identical content is recognised as a duplicate and
acknowledged. The same id with different content is a conflict, logged and refused. A batch is one
transaction and every event runs in its own savepoint, so a bad event is rejected on its own without
losing its neighbours. The rejection is logged outside the savepoint, since the rollback would
otherwise erase the record of it.

**Arrival order doesn't matter.** For each sale the ledger works out what the books should say given
everything seen so far, and posts only the difference from what it booked before. A return that beats
its sale is parked and applied when the sale shows up. A void cancels the sale. A return bigger than
the sale is still applied but flagged, never silently dropped.

**Closed days stay closed.** Closing a day is itself an event, and a database trigger refuses to touch
a closed day's totals afterwards. Late money lands as an adjustment on the next open day with a link
to the day it belongs to, so Monday's number never moves and Tuesday's shows exactly why it changed.
The explain endpoint lists every line behind a total and checks, independently in SQL, that they add up.

**Gift cards have a provable ceiling.** A card can be spent offline only at K assigned stores (2 by
default), up to L each ($25). A hub refuses a spend if its not-yet-acknowledged total plus this one
would pass the limit, keeps that counter on disk, and only lowers it when the server acknowledges
those exact events. So the worst overspend is K x L, $50 by default. Offline spend is always recorded,
because the goods are already gone, and a negative balance raises `CARD_OVERSPEND`. Online
redemption is exact: lock the card, decide once, and store the decision on the event so a retry or a
rebuild replays it rather than deciding again.

**Loyalty converges.** A balance is the sum of unique earns and burns, so any order gives the same
answer. Offline burns are always recorded and may push an account below zero; it is flagged, online
burns are declined meanwhile, and later earns clear it.

**Rebuilds are deterministic.** A rebuild takes an exclusive lock, clears the read models and replays
the log in order, never reading the clock and reusing saved online decisions. State is hashed table by
table, so "same state" is a comparison of SHA-256 values. A snapshot plus a replay of the tail
reaches the same hash as replaying everything, only faster.

**The live view never skips an event.** Sequence numbers are handed out when an event is inserted, not
when it commits, so a later event can commit first. The stream only sends events older than every
transaction still running, so a slow commit can't be passed over, and a viewer that reconnects, even to
the other replica, resumes from its last id.

**Locks are always taken in one order:** rebuild lock, store, cards, loyalty accounts (sorted), so
batches can't deadlock. Stores ingest in parallel; a rebuild waits for running batches and holds new ones.

## Trade-offs
- **Friction for safety.** Only K stores accept a card offline, with a per-spend limit, so some
  legitimate offline purchases are declined. That is the price of a hard ceiling.
- **Closing at 02:00** gives final, auditable totals, at the cost of late events becoming adjustments
  on the next day rather than editing the day they belong to.
- **Rebuild pauses ingest** instead of building alongside it: simpler and provably consistent, but not
  zero-downtime. Readers are never blocked.
- **Why Postgres only, not Kafka or Redis.** One ACID boundary gives exactly-once and locking without
  the failure modes of a transaction spanning a queue and a database. The cost is one database to protect.
- **Why K assigned stores, not just a limit per store.** Offline, stores can't see each other's spend,
  so a limit L with no assignment allows 300 x L across 300 stores. Assigning K stores bounds it at K x L.

## What can fail

| Failure | What happens |
|---|---|
| Replica dies mid-batch | Either the transaction rolled back (the resend applies it) or it committed before the reply was lost (the resend comes back `DUPLICATE` and is acknowledged). |
| Same batch sent to both replicas | The second copy is all duplicates; totals don't change. |
| Event arrives after its day closed | Posted as a linked adjustment; the closed day doesn't move. |
| Return or void arrives before its sale | Parked, then applied when the sale arrives. |
| Event more than 48 h late | Applied and flagged `LATE_OVER_48H`, judged from the stored receive time. |
| Hub loses its counter file, or a stale copy is restored | It declines the card until it looks it up online again. Spend it had authorised but not uploaded is forgotten, so one loss can cost up to L unreported plus up to L more. A crash mid-write is safe: the file is replaced atomically. |
| Card overspent offline | Capped at K x L; balance goes negative and is flagged. |
| A read model is damaged, or a bug is fixed | Rebuild from the log; the hashes show whether anything changed. |
| Viewer disconnects | Resumes from its last id and misses nothing; if it is far behind it is told to reload. |
| Database is down | Ingest stops and terminals keep retrying. Nothing is lost on the store side. |

## Left out on purpose
Authentication and terminal tamper protection. Cross-store returns, card top-ups and multiple
currencies. Taking loyalty points back when a sale is returned or voided. High availability for
PostgreSQL. Partitioning the event log, which this scale doesn't need.

## Evidence
The automated tests cover each hard case above, and a chaos run throws 100,000 messy events, a killed
replica and offline gift cards at the system, then checks every total against an independent model
written without importing the app. A full replay of a million events takes about 17 minutes; restoring
a snapshot and replaying a 50,000-event tail takes about 70 seconds and ends in the same hash. Anything
beyond a million events is a projection, not a measurement. The README has the full numbers.
