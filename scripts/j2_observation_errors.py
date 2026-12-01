"""Command attribution for concurrent J2 reads and their hosted callers."""

import re
import threading
import time


def error_record(error: BaseException, source: str) -> dict[str, str | int | None]:
    match = re.search(r"\bcommand-(\d+)-", str(error))
    return {
        "source": source,
        "thread": threading.current_thread().name,
        "unix_ns": time.time_ns(),
        "mono_ns": time.monotonic_ns(),
        "command_sequence": int(match[1]) if match else None,
        "type": type(error).__name__,
        "error": str(error),
    }


def report_error(driver: object, error: BaseException, source: str) -> None:
    recorder = getattr(driver, "record_observation_error", None)
    if recorder is not None:
        recorder(error, source)
