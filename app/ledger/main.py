import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path as FilePath

from fastapi import FastAPI, HTTPException, Path, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel, StrictInt

from . import config, db, dayclose, giftcards, loyalty, rebuild, reports, stream
from .errors import ClientError
from .ingest import ingest_batch

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.open_pool()
    db.apply_schema()
    closer = asyncio.create_task(dayclose.closer_loop()) if config.AUTO_CLOSE else None
    listener = asyncio.create_task(stream.listen_loop())
    yield
    listener.cancel()
    if closer:
        closer.cancel()
    db.pool.close()


app = FastAPI(title="POS Ledger", lifespan=lifespan)

StoreId = Path(ge=1)      # store 0 is internal (online redemptions, card issues)


class Batch(BaseModel):
    # events stay raw dicts here so one malformed event can't fail the whole batch
    events: list[dict]
    received_at: datetime | None = None     # honoured only when ALLOW_CLOCK_OVERRIDE=1 (tests)


class CloseRequest(BaseModel):
    date: date


class IssueRequest(BaseModel):
    card_id: str
    balance_minor: StrictInt
    offline_stores: list[StrictInt]
    offline_limit_minor: StrictInt | None = None


class RedeemRequest(BaseModel):
    event_id: str            # the terminal's idempotency key: reuse it on every retry
    amount: StrictInt
    occurred_at: datetime


class BurnRequest(BaseModel):
    event_id: str            # idempotency key, reuse on retry
    points: StrictInt
    occurred_at: datetime


def _client_call(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except ClientError as e:
        raise HTTPException(e.status, e.message)


@app.get("/health")
def health():
    with db.pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok", "auto_close": config.AUTO_CLOSE}


@app.post("/v1/stores/{store_id}/batches")
def post_batch(batch: Batch, store_id: int = StoreId):
    if len(batch.events) > config.MAX_BATCH:
        raise HTTPException(413, f"batch is limited to {config.MAX_BATCH} events")
    received_at = batch.received_at if config.ALLOW_CLOCK_OVERRIDE else None
    return ingest_batch(store_id, batch.events, received_at)


@app.post("/v1/stores/{store_id}/close")
def close_day(req: CloseRequest, store_id: int = StoreId):
    """Close a business date (and every earlier one). Same event the closer loop emits."""
    result = ingest_batch(store_id, [dayclose.close_event(store_id, req.date)], internal=True)
    return result["results"][0]


@app.get("/v1/stores/{store_id}/days/{business_date}")
def get_day(business_date: date, store_id: int = StoreId):
    return reports.day_total(store_id, business_date)


@app.get("/v1/stores/{store_id}/days/{business_date}/explain")
def explain_day(business_date: date, store_id: int = StoreId, limit: int = 500, offset: int = 0):
    """Every event line behind a day's total, plus money posted later that belongs to it."""
    return _client_call(reports.explain_day, store_id, business_date, limit, offset)


@app.get("/v1/stores/{store_id}/flags")
def store_flags(store_id: int = StoreId, flag: str | None = None, date_from: date | None = None,
                date_to: date | None = None, limit: int = 200, offset: int = 0):
    return _client_call(reports.list_flags, store_id, flag, date_from, date_to, limit, offset)


@app.get("/v1/flags")
def all_flags(store_id: int | None = None, flag: str | None = None, date_from: date | None = None,
              date_to: date | None = None, limit: int = 200, offset: int = 0):
    return _client_call(reports.list_flags, store_id, flag, date_from, date_to, limit, offset)


@app.get("/v1/loyalty/{account_id}")
def get_account(account_id: str):
    return loyalty.get_account(account_id)


@app.post("/v1/loyalty/{account_id}/burn")
def burn(account_id: str, req: BurnRequest):
    return _client_call(loyalty.burn_online, account_id, req.event_id, req.points, req.occurred_at)


class RebuildRequest(BaseModel):
    mode: str = "scratch"        # "scratch" replays everything, "snapshot" restores + replays the tail
    verify: bool = True          # hash the state before and after and report whether they match


def _admin_call(fn, *args):
    try:
        return fn(*args)
    except rebuild.RebuildError as e:
        raise HTTPException(e.status, e.message)


@app.post("/v1/admin/rebuild")
def admin_rebuild(req: RebuildRequest = RebuildRequest()):
    """Rebuild every read model from the event log. Pauses ingest and online redemption."""
    return _admin_call(rebuild.rebuild, req.mode, req.verify)


@app.post("/v1/admin/snapshot")
def admin_snapshot():
    return _admin_call(rebuild.take_snapshot)


@app.get("/v1/admin/hashes")
def admin_hashes():
    return rebuild.current_hashes()


_card_call = _client_call


@app.post("/v1/giftcards")
def issue_card(req: IssueRequest):
    return _card_call(giftcards.issue_card, req.card_id, req.balance_minor, req.offline_stores,
                      req.offline_limit_minor)


@app.get("/v1/giftcards/{card_id}")
def get_card(card_id: str):
    return _card_call(giftcards.get_card, card_id)


@app.post("/v1/giftcards/{card_id}/redeem")
def redeem(card_id: str, req: RedeemRequest):
    return _card_call(giftcards.redeem_online, card_id, req.event_id, req.amount, req.occurred_at)


# ---- live view ----

LIVE_PAGE = FilePath(__file__).parent / "static" / "live.html"


@app.get("/", include_in_schema=False)
def home():
    return RedirectResponse("/live")


@app.get("/live", response_class=HTMLResponse, include_in_schema=False)
def live_page():
    return LIVE_PAGE.read_text(encoding="utf-8")


@app.get("/v1/stream")
async def event_stream(request: Request, store_id: int | None = None, backfill: int = 30, since: str | None = None):
    """Server-sent events: every committed event with its effect on the books.

    A browser resends the last id it saw (Last-Event-ID) when it reconnects, to either replica, and
    continues from there. `since` does the same for other clients."""
    if store_id is not None and store_id < 1:
        raise HTTPException(422, "store_id must be 1 or more")
    if not 0 <= backfill <= 200:
        raise HTTPException(422, "backfill must be 0..200")
    resume = request.headers.get("last-event-id") or since
    return StreamingResponse(stream.event_stream(request, store_id, resume, backfill),
                             media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
