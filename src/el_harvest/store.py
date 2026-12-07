"""Incremental, source-keyed SQLite storage for harvested JSON records."""

from __future__ import annotations

from contextlib import AbstractContextManager
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Literal

RecordResult = Literal["inserted", "updated", "unchanged"]
WindowStatus = Literal["running", "complete", "failed"]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _canonical_json(record: Any) -> str:
    return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class SQLiteStore(AbstractContextManager["SQLiteStore"]):
    """SQLite store keyed by a provider name and that provider's stable record ID.

    Each record is committed independently so an interruption does not discard
    earlier work.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path, timeout=30.0)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA foreign_keys=ON")
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS harvested_record (
                source TEXT NOT NULL,
                source_id TEXT NOT NULL,
                payload TEXT NOT NULL CHECK (json_valid(payload)),
                payload_sha256 TEXT NOT NULL,
                first_seen_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (source, source_id)
            );
            CREATE TABLE IF NOT EXISTS harvest_window (
                source TEXT NOT NULL,
                window_key TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('running', 'complete', 'failed')),
                updated_at TEXT NOT NULL,
                PRIMARY KEY (source, window_key)
            );
            """
        )
        self.connection.commit()

    def __enter__(self) -> "SQLiteStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if exc_type is None:
            self.connection.commit()
        else:
            self.connection.rollback()
        self.close()

    def close(self) -> None:
        self.connection.close()

    def upsert_record(self, source: str, source_id: str, record: Any) -> RecordResult:
        source, source_id = source.strip(), str(source_id).strip()
        if not source or not source_id:
            raise ValueError("source and stable source_id must be non-empty")
        payload = _canonical_json(record)
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        now = _now()
        row = self.connection.execute(
            "SELECT payload_sha256 FROM harvested_record WHERE source=? AND source_id=?",
            (source, source_id),
        ).fetchone()
        if row is None:
            self.connection.execute(
                "INSERT INTO harvested_record VALUES (?, ?, ?, ?, ?, ?)",
                (source, source_id, payload, digest, now, now),
            )
            self.connection.commit()
            return "inserted"
        if row["payload_sha256"] == digest:
            return "unchanged"
        self.connection.execute(
            "UPDATE harvested_record SET payload=?, payload_sha256=?, updated_at=? "
            "WHERE source=? AND source_id=?",
            (payload, digest, now, source, source_id),
        )
        self.connection.commit()
        return "updated"

    def get_record(self, source: str, source_id: str) -> Any | None:
        row = self.connection.execute(
            "SELECT payload FROM harvested_record WHERE source=? AND source_id=?",
            (source, str(source_id)),
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    def count_records(self, source: str | None = None) -> int:
        if source is None:
            row = self.connection.execute("SELECT COUNT(*) FROM harvested_record").fetchone()
        else:
            row = self.connection.execute(
                "SELECT COUNT(*) FROM harvested_record WHERE source=?", (source,)
            ).fetchone()
        return int(row[0])

    def window_status(self, source: str, window_key: str) -> str | None:
        row = self.connection.execute(
            "SELECT status FROM harvest_window WHERE source=? AND window_key=?",
            (source, window_key),
        ).fetchone()
        return row["status"] if row else None

    def mark_window(self, source: str, window_key: str, status: WindowStatus) -> None:
        if status not in ("running", "complete", "failed"):
            raise ValueError(f"unsupported window status: {status}")
        self.connection.execute(
            "INSERT INTO harvest_window VALUES (?, ?, ?, ?) "
            "ON CONFLICT(source, window_key) DO UPDATE SET "
            "status=excluded.status, updated_at=excluded.updated_at",
            (source.strip(), window_key, status, _now()),
        )
        self.connection.commit()

    def completed_windows(self, source: str) -> set[str]:
        rows = self.connection.execute(
            "SELECT window_key FROM harvest_window WHERE source=? AND status='complete'",
            (source,),
        )
        return {row[0] for row in rows}
