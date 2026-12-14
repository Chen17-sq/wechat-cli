"""Synthetic shard discovery and history. No WeChat installation required."""

import hashlib
import inspect
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from click.testing import CliRunner

from wechat_cli.core.shards import discover
from wechat_cli.main import cli

CONTACT = "synthetic-contact"
TABLE = "Msg_" + hashlib.md5(CONTACT.encode()).hexdigest()


def name(n):
    return f"message/message_{n}.db"


def make_snapshot(path, n):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE Name2Id (user_name TEXT)")
        db.execute("INSERT INTO Name2Id VALUES (?)", (CONTACT,))
        db.execute(f"""CREATE TABLE [{TABLE}] (
            local_id INTEGER, local_type INTEGER, create_time INTEGER,
            real_sender_id INTEGER, message_content TEXT, WCDB_CT_message_content INTEGER
        )""")
        db.execute(
            f"INSERT INTO [{TABLE}] VALUES (?,1,?,1,?,0)", (n + 1, 100 + n, f"body-{n}")
        )


class ShardTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.storage = self.base / "sensitive-account" / "db_storage"
        self.folder = self.storage / "message"
        self.folder.mkdir(parents=True)
        self.registry = self.base / "registry"
        self.sources = {}
        # Click 8.1 needs explicit separation. Click 8.2 always splits streams.
        opts = (
            {"mix_stderr": False}
            if "mix_stderr" in inspect.signature(CliRunner).parameters
            else {}
        )
        self.runner = CliRunner(**opts)

    def scan(self):
        return discover(self.storage, self.sources, state_root=self.registry)

    def add(self, n, *, available=False):
        (self.storage / name(n)).touch()
        if available:
            snapshot = self.base / f"snapshot-{n}.sqlite"
            make_snapshot(snapshot, n)
            self.sources[name(n)] = snapshot

    def invoke(self, *args, expected_exit=0):
        def context(_config_path):
            inventory = self.scan()
            return SimpleNamespace(
                message_shards=inventory,
                msg_db_keys=inventory.query_paths,
                cache=self.sources,
                decrypted_dir=None,
                db_dir=self.storage,
                display_name_fn=lambda key, names: names.get(key, key),
            )

        with (
            patch("wechat_cli.main.AppContext", side_effect=context),
            patch("wechat_cli.core.contacts.resolve_username", return_value=CONTACT),
            patch(
                "wechat_cli.core.contacts.get_contact_names",
                return_value={CONTACT: CONTACT},
            ),
            patch(
                "wechat_cli.commands.history.get_contact_names",
                return_value={CONTACT: CONTACT},
            ),
            patch("wechat_cli.commands.search.get_contact_names", return_value={CONTACT: CONTACT}),
            patch("wechat_cli.commands.export.get_contact_names", return_value={CONTACT: CONTACT}),
            patch("wechat_cli.commands.stats.get_contact_names", return_value={CONTACT: CONTACT}),
        ):
            result = self.runner.invoke(cli, list(args))
        self.assertEqual(
            result.exit_code, expected_exit, (result.stdout, result.stderr, result.exception)
        )
        return result

    def test_rotation_and_disappearance_across_commands(self):
        self.add(0, available=True)
        self.add(6)
        before = json.loads(self.invoke("shards", "--check").stdout)
        self.assertEqual(before["new"], [0, 6])
        self.assertEqual(before["registered"], [0, 6])
        self.assertEqual(before["readable"], [0])
        self.assertEqual(before["unlisted"], [6])
        self.assertEqual(before["state"], "gap")
        self.assertNotIn("sensitive-account", str(before))
        self.assertNotIn(CONTACT, str(before))
        self.assertNotIn("body-", str(before))
        for n in (7, 8, 12):
            self.add(n)
        self.assertEqual(self.scan().report["new"], [7, 8, 12])
        (self.storage / name(6)).unlink()
        after = self.scan().report
        self.assertEqual(after["new"], [])
        self.assertEqual(after["registered"], [0, 6, 7, 8, 12])
        self.assertEqual(after["absent"], [6])
        self.assertEqual(after["unlisted"], [7, 8, 12])
        self.add(6, available=True)
        self.assertEqual(self.scan().report["listed"], [0, 6])
        self.assertEqual(self.scan().report["absent"], [])
        markers = list(self.registry.glob("*/*"))
        self.assertEqual(len(markers), 5)
        self.assertTrue(all(p.read_bytes() == b"" for p in markers))

    def test_history_auto_registers_and_merges_newly_selected_shards(self):
        self.add(0, available=True)
        self.add(6)
        args = ("history", CONTACT, "--format", "jsonl")
        initial = self.invoke(*args)
        self.assertEqual(json.loads(initial.stdout)["text"], "body-0")
        self.assertIn("[6]", initial.stderr)
        self.assertNotIn("failure:", initial.stderr)
        self.assertEqual(self.scan().report["new"], [])
        empty = self.invoke(*args, "--start-time", "2025-01-01")
        self.assertEqual(empty.stdout, "")
        self.assertIn("warning:", empty.stderr)
        self.add(6, available=True)
        self.add(7, available=True)
        self.add(8, available=True)
        merged = self.invoke(*args)
        self.assertEqual(merged.stderr, "")
        self.assertEqual(
            [json.loads(line)["text"] for line in merged.stdout.splitlines()],
            ["body-0", "body-6", "body-7", "body-8"],
        )
        data = json.loads(self.invoke("shards", "--check").stdout)
        self.assertEqual(data["state"], "verified_schema")
        self.assertEqual(data["readable"], [0, 6, 7, 8])
        self.assertEqual(data["new"], [])
        del self.sources[name(7)]
        self.assertEqual(self.scan().report["unlisted"], [7])

    def test_selected_but_unreadable_is_not_a_clean_empty_history(self):
        self.add(0, available=True)
        for n in (6, 7, 8):
            self.add(n)
        self.sources[name(6)] = None
        missing = self.base / "missing.sqlite"
        self.sources[name(7)] = missing
        broken = self.base / "broken.sqlite"
        broken.write_bytes(b"not sqlite")
        self.sources[name(8)] = broken
        args = ("history", CONTACT, "--format", "jsonl")
        mixed = self.invoke(*args)
        self.assertEqual(json.loads(mixed.stdout)["text"], "body-0")
        self.assertFalse(missing.exists())
        self.assertIn("failure:", mixed.stderr)
        self.assertNotIn(str(self.base), mixed.stderr)
        self.assertNotIn(CONTACT, mixed.stderr)
        empty = self.invoke(*args, "--start-time", "2025-01-01")
        self.assertEqual(empty.stdout, "")
        self.assertIn("failure:", empty.stderr)
        report = json.loads(self.invoke("history", CONTACT, "--format", "json").stdout)
        self.assertEqual(len(report["failures"]), 3)
        self.assertNotIn(str(self.base), str(report["failures"]))
        for n in (6, 7, 8):
            self.add(n, available=True)
        self.assertEqual(self.invoke(*args).stderr, "")

    def test_wrong_schema_or_invalid_time_never_hides_healthy_data(self):
        self.add(0, available=True)
        self.add(6, available=True)
        self.add(7, available=True)
        with closing(sqlite3.connect(self.sources[name(6)])) as db, db:
            db.execute(f"DROP TABLE [{TABLE}]")  # Name2Id alone is not a valid shard.
        with closing(sqlite3.connect(self.sources[name(7)])) as db, db:
            db.execute(f"UPDATE [{TABLE}] SET create_time='invalid'")
        result = self.invoke("history", CONTACT, "--format", "jsonl")
        self.assertEqual(json.loads(result.stdout)["text"], "body-0")
        self.assertEqual(result.stderr.count("failure:"), 2)
        text = self.invoke("history", CONTACT, "--format", "text", "--start-time", "2025-01-01")
        self.assertIn("查询失败", text.stdout)
        self.assertNotIn("无消息记录", text.stdout)

    def test_partial_export_stats_and_search(self):
        self.add(0, available=True)
        self.add(6)
        self.sources[name(6)] = self.base / "gone.sqlite"
        for args in (("export", CONTACT), ("stats", CONTACT), ("search", "body"),
                     ("search", "body", "--chat", CONTACT)):
            with self.subTest(command=args):
                result = self.invoke(*args)
                self.assertIn("failure:", result.stderr)
                self.assertNotIn(str(self.base), result.stderr)
                if args[0] == "export":
                    self.assertIn("body-0", result.stdout)
                else:
                    result_json = json.loads(result.stdout)
                    self.assertTrue(result_json["failures"])
                    self.assertEqual(result_json.get("total", result_json.get("count")), 1)
        self.assertFalse(self.sources[name(6)].exists())

    def test_no_success_when_all_selected_snapshots_are_unavailable(self):
        self.add(6)
        self.sources[name(6)] = None
        for args in (("history", CONTACT, "--format", "jsonl"), ("stats", CONTACT),
                     ("export", CONTACT), ("search", "body", "--chat", CONTACT)):
            with self.subTest(command=args):
                result = self.invoke(*args, expected_exit=1)
                self.assertEqual(result.stdout, "")
                self.assertIn("failure:", result.stderr)
                self.assertNotIn(CONTACT, result.stderr)

    def test_other_conversation_and_wal_only_update(self):
        self.add(0, available=True)
        self.add(6, available=True)
        args = ("history", CONTACT, "--format", "jsonl")
        path = self.sources[name(6)]
        with closing(sqlite3.connect(path)) as db:
            db.execute(f"ALTER TABLE [{TABLE}] RENAME TO [Msg_{'a' * 32}]")
            db.commit()
            self.assertEqual(db.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            db.execute("PRAGMA wal_autocheckpoint=0").fetchall()
            main = path.read_bytes()
            before = self.invoke(*args)
            self.assertEqual(json.loads(before.stdout)["text"], "body-0")
            self.assertEqual(before.stderr, "")
            db.execute(f"ALTER TABLE [Msg_{'a' * 32}] RENAME TO [{TABLE}]")
            db.commit()
            self.assertEqual(path.read_bytes(), main)
            self.assertGreater(Path(str(path) + "-wal").stat().st_size, 0)
            after = self.invoke(*args)
            self.assertEqual(after.stderr, "")
            self.assertEqual(
                [json.loads(line)["text"] for line in after.stdout.splitlines()],
                ["body-0", "body-6"],
            )

    def test_no_probe_of_unselected_and_schema_must_match(self):
        for n in (0, 6, 7, 8):
            self.add(n)
        self.sources[name(0)] = self.base / "missing.sqlite"
        self.sources[name(7)] = self.base / "empty.sqlite"
        with closing(sqlite3.connect(self.sources[name(7)])) as db:
            db.execute(f"CREATE TABLE [{TABLE}] (unrelated TEXT)")
        self.sources[name(8)] = self.base / "invalid.sqlite"
        self.sources[name(8)].write_text("invalid")
        inventory = self.scan()
        calls = []

        def get(path):
            calls.append(path)
            return self.sources[path]

        check = inventory.check(SimpleNamespace(get=get))
        self.assertEqual(check["state"], "gap")
        self.assertEqual(check["unlisted"], [6])
        self.assertEqual(check["unverified"], [0, 7, 8])
        self.assertEqual(check["readable"], [])
        self.assertEqual(calls, [name(0), name(7), name(8)])
        self.assertFalse(self.sources[name(0)].exists())

    def test_business_files_auxiliary_files_duplicates_and_links(self):
        self.add(0)
        for filename in (
            "biz_message_4.db",
            "message_5.db-wal",
            "message_5.db-shm",
            "message_1.db.bak",
            "message_fts.db",
            "message_-3.db",
        ):
            (self.folder / filename).touch()
        (self.folder / "message_2.db").mkdir()
        try:
            (self.folder / "message_3.db").symlink_to(self.storage / name(0))
        except OSError:
            pass
        biz = "message/biz_message_4.db"
        paths = [name(0), name(0).replace("/", "\\"), name(3), biz]
        inv = discover(self.storage, paths, state_root=self.registry)
        self.assertEqual(inv.report["present"], [0])
        self.assertEqual(inv.query_paths, [name(0), biz])
        self.assertEqual(inv.report["listed"], [0])

    def test_isolate_accounts_and_never_reuse_a_stale_registry(self):
        self.add(6)
        self.scan()
        other = self.base / "other" / "db_storage"
        (other / "message").mkdir(parents=True)
        (other / name(1)).touch()
        found = discover(other, [], state_root=self.registry)
        self.assertEqual(found.report["registered"], [1])
        self.assertEqual(found.report["absent"], [])
        self.folder.rename(self.storage / "unavailable")
        self.assertEqual(self.scan().report["state"], "unknown")

    def test_discovery_error_preserves_only_existing_reader_routes(self):
        self.add(6)
        self.scan()
        with patch("wechat_cli.core.shards.os.scandir", side_effect=PermissionError):
            inv = discover(self.storage, [name(0)], state_root=self.registry)
        self.assertEqual(inv.report, {"state": "unknown", "persisted": False})
        self.assertEqual(inv.query_paths, [name(0)])

    def test_unwritable_registry_falls_back_to_live_discovery(self):
        self.add(6)
        self.registry.write_text("leave this file alone")
        inv = self.scan()
        self.assertFalse(inv.report["persisted"])
        self.assertEqual(inv.report["unlisted"], [6])
        self.assertEqual(self.registry.read_text(), "leave this file alone")

    def test_simultaneous_commands_do_not_lose_or_duplicate_markers(self):
        for n in (0, 6, 7, 8, 12):
            self.add(n)
        with ThreadPoolExecutor(max_workers=6) as pool:
            scans = list(pool.map(lambda _: self.scan().report, range(12)))
        self.assertTrue(all(r["persisted"] for r in scans))
        self.assertEqual(sorted(n for r in scans for n in r["new"]), [0, 6, 7, 8, 12])
        self.assertEqual(self.scan().report["registered"], [0, 6, 7, 8, 12])


if __name__ == "__main__":
    unittest.main()
