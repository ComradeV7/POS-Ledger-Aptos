"""One PASS / FAIL / SKIP line per check, and an exit code that means something."""
class Report:
    def __init__(self):
        self.rows: list[tuple[str, str, str]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self._add("PASS" if ok else "FAIL", name, detail)
        return ok

    def skip(self, name: str, why: str) -> None:
        self._add("SKIP", name, why)

    def info(self, name: str, detail: str) -> None:
        self._add("INFO", name, detail)

    def _add(self, status: str, name: str, detail: str) -> None:
        self.rows.append((status, name, detail))
        print(f"{status:<5} {name}" + (f"  -  {detail}" if detail else ""), flush=True)

    def finish(self) -> int:
        count = lambda s: sum(1 for r in self.rows if r[0] == s)
        passed, failed, skipped = count("PASS"), count("FAIL"), count("SKIP")
        print(f"\n{passed} passed, {failed} failed, {skipped} skipped", flush=True)
        return 1 if failed else 0
