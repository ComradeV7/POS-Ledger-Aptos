"""The probe store: proves readers never see half of a batch.

Every probe batch is four $25 sales, so $100. If the store's day total is ever not a multiple of
$100, a reader saw part of a batch. The total must also never go backwards. Readers run at about
50 requests a second for the whole chaos run: through the replica kill and through the rebuild.
"""
import threading
import time
from datetime import datetime, timezone

from harness.net import Gateway
from harness.oracle import business_date

BATCH_MINOR = 10_000            # $100
SALES_PER_BATCH = 4
READERS, READER_HZ = 5, 10      # 5 x 10/s = 50 reads/s


def _today() -> str:
    return business_date(datetime.now(timezone.utc).isoformat())


class Probe:
    def __init__(self, gw: Gateway, store_id: int):
        self.gw, self.store = gw, store_id
        self.stop_readers, self.stop_writer = threading.Event(), threading.Event()
        self.latencies: list[float] = []
        self.reads = 0
        self.violations: list[str] = []
        self.errors = 0
        self.acked: dict[str, int] = {}              # business date -> batches the server acknowledged
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()

    def start(self) -> None:
        self._writer = threading.Thread(target=self._write)
        self._threads += [threading.Thread(target=self._read, args=(i,)) for i in range(READERS)]
        for t in self._threads + [self._writer]:
            t.start()

    def stop_writing(self) -> None:
        """Wait for the last batch to be acknowledged, so the expected total is exact."""
        self.stop_writer.set()
        self._writer.join()

    def stop(self) -> None:
        self.stop_readers.set()
        for t in self._threads:
            t.join()

    # ---- the writer: a $100 batch every ~100 ms ----

    def _write(self) -> None:
        k = 0
        while not self.stop_writer.is_set():
            now = datetime.now(timezone.utc)
            day = business_date(now.isoformat())
            events = [{"event_id": f"probe:{k}:{i}", "type": "SALE", "sale_id": f"probe-{self.store}-{k}-{i}",
                       "amount": BATCH_MINOR // SALES_PER_BATCH, "occurred_at": now.isoformat()}
                      for i in range(SALES_PER_BATCH)]       # one timestamp: the batch can't straddle two days
            try:
                r = self.gw.post(f"/v1/stores/{self.store}/batches", json={"events": events})
                if r.status_code == 200:
                    with self._lock:
                        self.acked[day] = self.acked.get(day, 0) + 1
                    k += 1
                else:
                    self._violation(f"write rejected: {r.status_code} {r.text[:100]}")
                    break
            except RuntimeError as e:
                self._violation(f"write gave up: {e}")
                break
            time.sleep(0.1)

    # ---- the readers ----

    def _read(self, n: int) -> None:
        last: dict[str, int] = {}
        period = 1 / READER_HZ
        next_at = time.monotonic() + n * period / READERS         # stagger so reads spread evenly
        while not self.stop_readers.is_set():
            time.sleep(max(0.0, next_at - time.monotonic()))
            next_at += period
            day = _today()
            started = time.monotonic()
            try:
                r = self.gw.get(f"/v1/stores/{self.store}/days/{day}", tries=4)
                total = r.json()["total_minor"]
            except (RuntimeError, ValueError, KeyError):
                with self._lock:
                    self.errors += 1
                continue
            with self._lock:
                self.reads += 1
                self.latencies.append(time.monotonic() - started)
            if total % BATCH_MINOR:
                self._violation(f"partial batch visible: {day} total {total}")
            if total < last.get(day, 0):
                self._violation(f"total went backwards on {day}: {last[day]} -> {total}")
            last[day] = max(last.get(day, 0), total)

    def _violation(self, msg: str) -> None:
        with self._lock:
            self.violations.append(msg)

    # ---- numbers for the report ----

    def percentile(self, p: float) -> float:
        xs = sorted(self.latencies)
        return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else 0.0

    def expected_by_day(self) -> dict:
        return {day: n * BATCH_MINOR for day, n in self.acked.items()}

    def expected_total(self) -> int:
        return sum(self.expected_by_day().values())
