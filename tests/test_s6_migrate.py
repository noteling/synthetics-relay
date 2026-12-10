"""Relay P0 r1 S6: `relay migrate-legacy` copies the pre-r1 layout (DIR/control.sqlite3 + DIR/tenants/<id>.sqlite3,
relay main 7aef028) into the r1 database, SQLite or Postgres (P0 r1 §8), and e7 (purge drops the rate buckets of
revoked tokens; deleting a tenant drops its tokens' buckets) and e11 (a non-terminal row keeps done_at NULL).

The legacy fixture is written here with the 7aef028 schema text (copied, not imported: the new code reads the old
layout only through relay/legacy.py). StorageMigrateTest is a RelayCase, so test_http_postgres runs it on Postgres
too; the CLI tests run on SQLite."""
import hashlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import timedelta
from unittest import mock

from relay import cli, legacy
from relay.core import canonical
from relay.storage import LegacyLayout
from relay.storage.sqlite import SqliteStorage
from relay.tenancy import format_ts
from tests.helpers import A1, A2, A3, T0, RelayCase, bearer, call, env, msg_id, q_id

CONTROL_SCHEMA = """
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL, disabled_at TEXT);
CREATE TABLE IF NOT EXISTS tokens (
  id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL REFERENCES tenants(id), kind TEXT NOT NULL,
  source_label TEXT NOT NULL, host TEXT NOT NULL, sha256 TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL,
  revoked_at TEXT, last_used_at TEXT);
"""
TENANT_SCHEMA = """
CREATE TABLE IF NOT EXISTS routes (
  sender TEXT NOT NULL, recipient TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (sender, recipient));
CREATE TABLE IF NOT EXISTS envelopes (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, sender TEXT NOT NULL, recipient TEXT NOT NULL,
  kind TEXT NOT NULL, payload_sha256 TEXT NOT NULL, meta TEXT NOT NULL, body TEXT, answers TEXT, correlated INTEGER,
  answers_envelope TEXT,
  state TEXT NOT NULL, created_at TEXT NOT NULL, fetched_at TEXT, done_at TEXT, event_id TEXT, error TEXT,
  late_reply INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS envelopes_inbox ON envelopes(recipient, state, seq);
CREATE INDEX IF NOT EXISTS envelopes_state ON envelopes(state, created_at);
CREATE TABLE IF NOT EXISTS questions (
  envelope_id TEXT PRIMARY KEY, asker TEXT NOT NULL, recipient TEXT NOT NULL, question_id TEXT NOT NULL,
  state TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS counters (
  employee TEXT NOT NULL, name TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (employee, name));
"""

T_ONE = "t_" + "1" * 16
T_TWO = "t_" + "2" * 16
TOKENS = {A1: "rly_relay_legacy-one", A2: "rly_relay_legacy-two", A3: "rly_relay_legacy-three-revoked"}


def ts(**delta):
    return format_ts(T0 - timedelta(**delta))


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def write_legacy(folder):
    """T_ONE: tokens for A1, A2 and a revoked one for A3; routes A1<->A2; envelopes in every legacy state, a
    question (open) and an answered one; counters. T_TWO: a tenant with one token and no tenant file."""
    os.makedirs(os.path.join(folder, "tenants"))
    control = sqlite3.connect(os.path.join(folder, "control.sqlite3"))
    control.execute("PRAGMA journal_mode=WAL")          # as the legacy relay opened every file (7aef028 _connect)
    control.executescript(CONTROL_SCHEMA)
    control.execute("INSERT INTO tenants VALUES (?, ?, ?, NULL)", (T_ONE, "One", ts(days=3)))
    control.execute("INSERT INTO tenants VALUES (?, ?, ?, NULL)", (T_TWO, "Two", ts(days=2)))
    for n, (emp, token) in enumerate(sorted(TOKENS.items())):
        control.execute("INSERT INTO tokens VALUES (?, ?, 'relay', ?, ?, ?, ?, ?, NULL)",
                        ("k_%016x" % n, T_ONE, emp, "host-%d" % n, sha(token), ts(days=3),
                         ts(days=1) if emp == A3 else None))
    control.execute("INSERT INTO tokens VALUES ('k_ffffffffffffffff', ?, 'relay', ?, 'host-two', ?, ?, NULL, NULL)",
                    (T_TWO, A1, sha("rly_relay_tenant-two"), ts(days=2)))
    control.commit()
    control.close()
    conn = sqlite3.connect(os.path.join(folder, "tenants", T_ONE + ".sqlite3"))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(TENANT_SCHEMA)
    for a, b in ((A1, A2), (A2, A1)):
        conn.execute("INSERT INTO routes VALUES (?, ?, ?)", (a, b, ts(days=3)))
    rows = [
        # n, kind, state, body, fetched, done, event_id, error
        (1, "message", "stored", "first, still waiting", None, None, None, None),
        (2, "message", "fetched", "fetched, not acked", ts(hours=1), None, None, None),
        (3, "message", "acked", None, ts(hours=2), ts(hours=2), "event-acked3", None),
        (4, "message", "rejected", None, ts(hours=2), ts(hours=2), None, "wrong_recipient"),
        (5, "message", "expired", None, None, ts(hours=1), None, None),
        (6, "question", "stored", "where is the key?", None, None, None, None),
    ]
    for n, kind, state, body, fetched, done, event_id, error in rows:
        e = env(n, A1, A2, kind=kind, body=body or "gone")
        meta = {k: v for k, v in e.items() if k not in ("body", "answers")}
        conn.execute("INSERT INTO envelopes (id, sender, recipient, kind, payload_sha256, meta, body, state, "
                     "created_at, fetched_at, done_at, event_id, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (e["id"], A1, A2, kind, sha(canonical(e)), canonical(meta), body, state, ts(hours=5 - n / 10.0),
                      fetched, done, event_id, error))
    conn.execute("INSERT INTO questions VALUES (?, ?, ?, ?, 'open', ?)", (msg_id(6), A1, A2, q_id(6), ts(hours=4)))
    conn.execute("INSERT INTO counters VALUES (?, 'id_conflict', 2)", (A1,))
    conn.commit()
    conn.close()


def tree(folder):
    """{relative path: sha256} of every file under folder."""
    out = {}
    for root, _dirs, files in os.walk(folder):
        for name in files:
            path = os.path.join(root, name)
            with open(path, "rb") as fh:
                out[os.path.relpath(path, folder)] = hashlib.sha256(fh.read()).hexdigest()
    return out


class LegacyReaderTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-legacy-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))
        self.legacy = os.path.join(self.dir, "legacy")
        write_legacy(self.legacy)

    def test_reads_every_tenant_and_maps_states(self):
        one, two = legacy.read(self.legacy)
        self.assertEqual((one["tenant"]["id"], two["tenant"]["id"]), (T_ONE, T_TWO))
        self.assertEqual(legacy.counts(one), {"tokens": 3, "routes": 2, "envelopes": 6, "questions": 1,
                                              "counters": 1})
        self.assertEqual(legacy.counts(two), {"tokens": 1, "routes": 0, "envelopes": 0, "questions": 0,
                                              "counters": 0})
        self.assertEqual([e["state"] for e in one["envelopes"]],
                         ["stored", "leased", "delivered", "rejected", "expired", "stored"])
        self.assertEqual([e["id"] for e in one["envelopes"]], [msg_id(n) for n in range(1, 7)])

    def test_non_terminal_rows_never_carry_done_at(self):
        # e11: even a damaged legacy row with done_at on a live state arrives with done_at NULL.
        conn = sqlite3.connect(os.path.join(self.legacy, "tenants", T_ONE + ".sqlite3"))
        conn.execute("UPDATE envelopes SET done_at = ? WHERE id IN (?, ?)", (ts(hours=1), msg_id(1), msg_id(2)))
        conn.commit()
        conn.close()
        one = legacy.read(self.legacy)[0]
        self.assertEqual([e["done_at"] for e in one["envelopes"][:2]], [None, None])
        self.assertIsNotNone(one["envelopes"][2]["done_at"])

    def test_only_one_tenant(self):
        self.assertEqual([b["tenant"]["id"] for b in legacy.read(self.legacy, only=T_TWO)], [T_TWO])
        with self.assertRaises(legacy.LegacyError):
            legacy.read(self.legacy, only="t_" + "9" * 16)

    def test_reading_leaves_the_directory_byte_identical(self):
        before = tree(self.legacy)
        legacy.read(self.legacy)
        self.assertEqual(tree(self.legacy), before)

    def test_reads_a_read_only_volume(self):
        # An operator may mount the old volume read-only: WAL files are read without creating -shm or -wal.
        paths = [os.path.join(self.legacy, "control.sqlite3"), os.path.join(self.legacy, "tenants", T_ONE + ".sqlite3")]
        dirs = [self.legacy, os.path.join(self.legacy, "tenants")]
        for path in paths:
            os.chmod(path, 0o400)
        for path in dirs:
            os.chmod(path, 0o500)
        self.addCleanup(lambda: [os.chmod(d, 0o700) for d in dirs])
        before = tree(self.legacy)
        self.assertEqual(len(legacy.read(self.legacy)), 2)
        self.assertEqual(tree(self.legacy), before)

    def test_unflushed_wal_is_refused(self):
        with open(os.path.join(self.legacy, "control.sqlite3-wal"), "wb") as fh:
            fh.write(b"\0" * 32)
        with self.assertRaises(legacy.LegacyError) as cm:
            legacy.read(self.legacy)
        self.assertIn("stop the legacy relay", str(cm.exception))

    def test_empty_wal_is_fine(self):
        open(os.path.join(self.legacy, "control.sqlite3-wal"), "wb").close()
        self.assertEqual(len(legacy.read(self.legacy)), 2)

    def test_missing_control_is_refused(self):
        os.unlink(os.path.join(self.legacy, "control.sqlite3"))
        with self.assertRaises(legacy.LegacyError):
            legacy.read(self.legacy)

    def test_unknown_state_is_refused(self):
        conn = sqlite3.connect(os.path.join(self.legacy, "tenants", T_ONE + ".sqlite3"))
        conn.execute("UPDATE envelopes SET state = 'odd' WHERE id = ?", (msg_id(1),))
        conn.commit()
        conn.close()
        with self.assertRaises(legacy.LegacyError):
            legacy.read(self.legacy)


class StorageMigrateTest(RelayCase):
    """import_tenant + table_counts on the backend under test (SQLite here, Postgres via test_http_postgres)."""

    def setUp(self):
        super(StorageMigrateTest, self).setUp()
        self.legacy = os.path.join(self.data_dir, "legacy-src")
        write_legacy(self.legacy)
        self.bundles = legacy.read(self.legacy)
        for bundle in self.bundles:
            self.control.import_tenant(bundle)

    def test_counts_match(self):
        for bundle in self.bundles:
            self.assertEqual(self.control.table_counts(bundle["tenant"]["id"]), legacy.counts(bundle))

    def test_issued_tokens_keep_working_and_revoked_stay_revoked(self):
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(TOKENS[A2])).code, 200)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(TOKENS[A3])).code, 401)

    def test_waiting_mail_is_delivered_in_legacy_order(self):
        got = self.inbox(TOKENS[A2])["envelopes"]
        self.assertEqual([e["id"] for e in got], [msg_id(1), msg_id(2), msg_id(6)])
        self.assertEqual(got[0]["body"], "first, still waiting")
        self.assertEqual(got[2]["question_id"], q_id(6))

    def test_states_and_receipts_survive(self):
        found = {s["id"]: s for s in self.status(TOKENS[A1], [msg_id(n) for n in range(1, 7)])["statuses"]}
        self.assertEqual([found[msg_id(n)]["state"] for n in range(1, 7)],
                         ["stored", "fetched", "acked", "rejected", "expired", "stored"])
        self.assertEqual(found[msg_id(3)]["event_id"], "event-acked3")

    def test_non_terminal_rows_keep_done_at_null(self):
        # e11: the purge relies on done_at being written only with a terminal state.
        rows = {r["id"]: r for r in self.open_store(T_ONE).export_metadata() if r["type"] == "envelope"}
        self.assertEqual([rows[msg_id(n)]["done_at"] is None for n in range(1, 7)],
                         [True, True, False, False, False, True])

    def test_question_correlation_survives(self):
        self.inbox(TOKENS[A2])
        self.send_ok(TOKENS[A2], [env(7, A2, A1, body="in the keychain", answers=msg_id(6))])
        got = self.inbox(TOKENS[A1])["envelopes"]
        self.assertEqual([(e["id"], e.get("answers")) for e in got], [(msg_id(7), q_id(6))])

    def test_a_resent_legacy_id_is_a_duplicate(self):
        e = env(1, A1, A2, body="first, still waiting")
        self.assertEqual(self.send_ok(TOKENS[A1], [e])["results"][0]["result"], "duplicate")

    def test_second_import_refused_resume_is_harmless(self):
        with self.assertRaises(ValueError) as cm:
            self.control.import_tenant(self.bundles[0])
        self.assertIn("--resume", str(cm.exception))
        self.control.import_tenant(self.bundles[0], resume=True)
        self.assertEqual(self.control.table_counts(T_ONE), legacy.counts(self.bundles[0]))

    def test_resume_completes_a_partial_copy(self):
        self.control.delete_tenant(T_ONE)
        partial = dict(self.bundles[0], envelopes=self.bundles[0]["envelopes"][:2], questions=[], counters=[])
        self.control.import_tenant(partial)
        self.control.import_tenant(self.bundles[0], resume=True)
        self.assertEqual(self.control.table_counts(T_ONE), legacy.counts(self.bundles[0]))
        self.assertEqual([e["id"] for e in self.inbox(TOKENS[A2])["envelopes"]], [msg_id(1), msg_id(2), msg_id(6)])

    def test_failed_import_leaves_nothing(self):
        self.control.delete_tenant(T_ONE)
        broken = dict(self.bundles[0], counters=[{"employee": A1, "name": "x", "n": None}])  # n NOT NULL
        with self.assertRaises(Exception):
            self.control.import_tenant(broken)
        self.assertNotIn(T_ONE, [t["id"] for t in self.control.tenants()])

    # -- e7 ---------------------------------------------------------------------------------------------

    def buckets(self):
        return {r[0] for r in self.control.conn.execute("SELECT token_id FROM rate_buckets")}

    def test_purge_drops_revoked_tokens_buckets_only(self):
        t = self.tenant("Gamma", employees=(A1, A2), routes=())
        self.inbox(t[A1])
        self.inbox(t[A2])
        ids = {row["label"]: row["id"] for row in self.control.tokens(t["tenant"])}
        self.assertLessEqual({ids[A1], ids[A2]}, self.buckets())
        self.control.revoke_token(t[A2])
        self.open_store(t["tenant"]).sweep(self.now, purge=True)
        left = self.buckets()
        self.assertIn(ids[A1], left)
        self.assertNotIn(ids[A2], left)

    def test_plain_sweep_keeps_buckets(self):
        t = self.tenant("Gamma", employees=(A1,), routes=())
        self.inbox(t[A1])
        token_id = self.control.tokens(t["tenant"])[0]["id"]
        self.control.revoke_token(t[A1])
        self.open_store(t["tenant"]).sweep(self.now)
        self.assertIn(token_id, self.buckets())

    def test_purge_leaves_other_tenants_buckets(self):
        t = self.tenant("Gamma", employees=(A1,), routes=())
        u = self.tenant("Delta", employees=(A1,), routes=())
        self.inbox(t[A1])
        self.inbox(u[A1])
        other = self.control.tokens(u["tenant"])[0]["id"]
        self.control.revoke_token(u[A1])
        self.open_store(t["tenant"]).sweep(self.now, purge=True)
        self.assertIn(other, self.buckets())

    def test_delete_tenant_drops_its_buckets(self):
        t = self.tenant("Gamma", employees=(A1,), routes=())
        u = self.tenant("Delta", employees=(A2,), routes=())
        self.inbox(t[A1])
        self.inbox(u[A2])
        gone = self.control.tokens(t["tenant"])[0]["id"]
        kept = self.control.tokens(u["tenant"])[0]["id"]
        self.control.delete_tenant(t["tenant"])
        self.assertNotIn(gone, self.buckets())
        self.assertIn(kept, self.buckets())


class CliMigrateTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="relay-s6-cli-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.dir, ignore_errors=True))
        self.legacy = os.path.join(self.dir, "legacy")
        self.new = os.path.join(self.dir, "new")
        write_legacy(self.legacy)

    def run_cli(self, *argv):
        out = io.StringIO()
        cli.main(list(argv), out=out)
        return out.getvalue()

    def test_migrates_and_prints_counts(self):
        before = tree(self.legacy)
        text = self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy)
        self.assertIn("%s\tenvelopes\tlegacy 6\tnew 6" % T_ONE, text)
        self.assertIn("%s\ttokens\tlegacy 1\tnew 1" % T_TWO, text)
        self.assertTrue(text.rstrip().endswith("migrated 2 tenant(s)"))
        self.assertEqual(tree(self.legacy), before)
        storage = SqliteStorage(self.new)
        self.addCleanup(storage.close)
        self.assertEqual(sorted(t["id"] for t in storage.tenants()), [T_ONE, T_TWO])

    def test_rerun_refused_resume_ok(self):
        self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy)
        with self.assertRaises(SystemExit) as cm:
            self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy)
        self.assertIn("--resume", str(cm.exception))
        self.assertIn("migrated 2", self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy,
                                                 "--resume"))

    def test_one_tenant(self):
        text = self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy, "--tenant", T_TWO)
        self.assertNotIn(T_ONE, text)
        self.assertIn("migrated 1 tenant(s)", text)

    def test_legacy_dir_as_target_refused(self):
        before = tree(self.legacy)
        with self.assertRaises(SystemExit) as cm:
            self.run_cli("--data", self.legacy, "migrate-legacy", "--from", self.legacy)
        self.assertIn("not the legacy one", str(cm.exception))
        self.assertEqual(tree(self.legacy), before)

    def test_data_nested_in_legacy_dir_refused(self):
        # Codex 12-10 (event-10bf88ae): a --data directory inside the --from tree would write relay.sqlite3 into the
        # legacy layout, which is only read.
        before = tree(self.legacy)
        for nested in (os.path.join(self.legacy, "new"), os.path.join(self.legacy, "tenants", "new")):
            with self.subTest(nested=nested):
                with self.assertRaises(SystemExit) as cm:
                    self.run_cli("--data", nested, "migrate-legacy", "--from", self.legacy)
                self.assertIn("not inside the legacy one", str(cm.exception))
                self.assertFalse(os.path.exists(nested))
        self.assertEqual(tree(self.legacy), before)

    def test_data_nested_through_a_symlink_refused(self):
        before = tree(self.legacy)
        link = os.path.join(self.dir, "link")
        os.symlink(self.legacy, link)
        with self.assertRaises(SystemExit) as cm:
            self.run_cli("--data", os.path.join(link, "new"), "migrate-legacy", "--from", self.legacy)
        self.assertIn("not inside the legacy one", str(cm.exception))
        self.assertEqual(tree(self.legacy), before)

    def test_sibling_sharing_a_name_prefix_is_accepted(self):
        text = self.run_cli("--data", self.legacy + "-new", "migrate-legacy", "--from", self.legacy)
        self.assertTrue(text.rstrip().endswith("migrated 2 tenant(s)"))

    def test_bad_source_refused(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_cli("--data", self.new, "migrate-legacy", "--from", os.path.join(self.dir, "nothing"))
        self.assertIn("migrate-legacy", str(cm.exception))

    def test_count_difference_exits_nonzero(self):
        real = SqliteStorage.table_counts

        def short(storage, tenant_id):
            out = real(storage, tenant_id)
            out["envelopes"] -= 1
            return out
        with mock.patch.object(SqliteStorage, "table_counts", short):
            with self.assertRaises(SystemExit) as cm:
                self.run_cli("--data", self.new, "migrate-legacy", "--from", self.legacy)
        self.assertIn("counts differ for %s envelopes" % T_ONE, str(cm.exception))

    def test_the_new_relay_still_refuses_the_legacy_dir(self):
        with self.assertRaises(LegacyLayout):
            SqliteStorage(self.legacy)


if __name__ == "__main__":
    unittest.main()
