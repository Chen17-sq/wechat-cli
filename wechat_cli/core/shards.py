"""Discover numbered message files separately from the reader's available paths."""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import stat
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

_NAME = re.compile(r"message_(0|[1-9][0-9]{0,17})\.db")
_MARKER = re.compile(r"0|[1-9][0-9]{0,17}")
_MESSAGE_TABLE = re.compile(r"Msg_[0-9a-f]{32}")
_COLUMNS = {
    "local_id",
    "local_type",
    "create_time",
    "real_sender_id",
    "message_content",
    "WCDB_CT_message_content",
}


def _has_history_schema(db: sqlite3.Connection) -> bool:
    for (table,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'"):
        if _MESSAGE_TABLE.fullmatch(table):
            columns = {row[1] for row in db.execute(f"PRAGMA table_info([{table}])")}
            if _COLUMNS <= columns:
                return True
    return False


def _private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise OSError("Invalid registry directory")
    if os.name == "posix" and (info.st_uid != os.getuid() or info.st_mode & 0o077):
        raise OSError("Registry is not private")


def _register(root: Path, folder: Path, present: set[int]) -> tuple[set[int], set[int]]:
    """One empty, create-only marker per ID. Concurrent commands cannot lose IDs."""
    scope = hashlib.sha256(os.fsencode(folder.resolve())).hexdigest()
    _private_dir(root)
    account = root / scope
    _private_dir(account)
    added = set()
    for number in sorted(present):
        marker = account / str(number)
        try:
            fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            if not stat.S_ISREG(marker.lstat().st_mode):
                raise OSError("Invalid marker")
        else:
            os.close(fd)
            added.add(number)
    with os.scandir(account) as entries:
        known = {
            int(f.name)
            for f in entries
            if _MARKER.fullmatch(f.name) and f.is_file(follow_symlinks=False)
        }
    return known, added


@dataclass
class MessageShards:
    report: dict
    query_paths: list[str]
    selected: dict[int, str]

    def check(self, cache) -> dict:
        """Validate the selected reader snapshots using schema metadata only."""
        if self.report["state"] == "unknown":
            return dict(self.report)
        readable, unavailable = [], []
        for number, name in sorted(self.selected.items()):
            try:
                snapshot = cache.get(name)
                if snapshot:
                    uri = Path(snapshot).resolve().as_uri() + "?mode=ro"
                    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                        db.execute("PRAGMA query_only=ON")
                        db.execute("PRAGMA trusted_schema=OFF")
                        if _has_history_schema(db):
                            readable.append(number)
                            continue
            except (OSError, sqlite3.Error, ValueError, RuntimeError):
                pass
            unavailable.append(number)
        state = (
            "gap" if unavailable or self.report["state"] == "gap" else "verified_schema"
        )
        return {
            **self.report,
            "state": state,
            "readable": readable,
            "unverified": unavailable,
        }


def discover(db_dir, reader_paths, *, state_root=None) -> MessageShards:
    """Refresh from one configured account only. Markers never grant read access."""
    folder = Path(db_dir) / "message"
    paths = list(reader_paths)
    try:
        if folder.is_symlink():
            return MessageShards({"state": "unknown", "persisted": False}, [], {})
        with os.scandir(folder) as entries:
            present = {
                int(m[1])
                for f in entries
                if (m := _NAME.fullmatch(f.name)) and f.is_file(follow_symlinks=False)
            }
    except OSError:
        # Discovery is supplementary. Keep the existing reader working even
        # if directory enumeration is unavailable. Do not infer any new IDs.
        return MessageShards({"state": "unknown", "persisted": False}, paths, {})

    root = state_root or Path.home() / ".local" / "state" / "wechat-cli-shards"
    try:
        known, added = _register(Path(root), folder, present)
        persisted = True
    except OSError:
        # A read-only state directory must not break history or conceal new files.
        known, added, persisted = set(present), set(), False

    selected, query_paths = {}, []
    for name in paths:
        relative = name.replace("\\", "/")
        match = _NAME.fullmatch(relative.removeprefix("message/"))
        if not relative.startswith("message/") or not match:
            # Keep the existing routing of business and other non-numbered sources.
            query_paths.append(name)
            continue
        number = int(match[1])
        if number in present and number not in selected:
            selected[number] = name
            query_paths.append(name)

    unlisted = present - selected.keys()
    absent = known - present
    state = "gap" if unlisted or absent else ("listed" if present else "unknown")
    report = {
        "state": state,
        "persisted": persisted,
        "registered": sorted(known),
        "new": sorted(added),
        "present": sorted(present),
        "listed": sorted(selected),
        "unlisted": sorted(unlisted),
        "absent": sorted(absent),
    }
    return MessageShards(report, query_paths, selected)
