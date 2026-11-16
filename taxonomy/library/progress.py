"""Optional progress for synchronous library scans."""

import time
from collections.abc import Callable, Iterable, Iterator


def progress_iter[T](
    items: Iterable[T], label: str, report: Callable[[str], None] | None
) -> Iterator[T]:
    if report is None:
        yield from items
        return
    started = last_report = time.monotonic()
    report(f"{label}...")
    count = 0
    for item in items:
        yield item
        count += 1
        now = time.monotonic()
        if count % 5000 == 0 or now - last_report >= 5:
            report(f"{label}: {count:,} processed ({now - started:.0f}s)")
            last_report = now
    report(f"{label}: done, {count:,} processed ({time.monotonic() - started:.0f}s)")
