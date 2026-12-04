"""Vesper M1 (PR #4): a tenant file written before #4 has no envelopes.answers_envelope column. Opening it with this
code must add the column (no OperationalError on send) and backfill it for correlated replies still waiting, so that
acking such a reply still closes its question."""
import sqlite3
import os
import unittest

from relay.store import TenantStore
from tests.helpers import A1, A2, A3, RelayCase, env, msg_id, q_id

# envelopes as created by main 4a910d15 (PR #3), before answers_envelope.
PRE4_ENVELOPES = """
CREATE TABLE envelopes (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, sender TEXT NOT NULL, recipient TEXT NOT NULL,
  kind TEXT NOT NULL, payload_sha256 TEXT NOT NULL, meta TEXT NOT NULL, body TEXT, answers TEXT, correlated INTEGER,
  state TEXT NOT NULL, created_at TEXT NOT NULL, fetched_at TEXT, done_at TEXT, event_id TEXT, error TEXT,
  late_reply INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS envelopes_inbox ON envelopes(recipient, state, seq);
CREATE INDEX IF NOT EXISTS envelopes_state ON envelopes(state, created_at);
"""
PRE4_COLUMNS = ("seq, id, sender, recipient, kind, payload_sha256, meta, body, answers, correlated, state, created_at, "
                "fetched_at, done_at, event_id, error, late_reply")


def columns(path):
    conn = sqlite3.connect(path)
    try:
        return [r[1] for r in conn.execute("PRAGMA table_info(envelopes)")]
    finally:
        conn.close()


class UpgradeTest(RelayCase):
    def setUp(self):
        super(UpgradeTest, self).setUp()
        self.t = self.tenant("Alpha")
        self.path = os.path.join(self.data_dir, "tenants", self.t["tenant"] + ".sqlite3")

    def downgrade(self):
        """Rewrite envelopes in the pre-#4 shape, keeping every row (answers_envelope dropped, as #1-#3 never had it)."""
        conn = sqlite3.connect(self.path, isolation_level=None)
        try:
            conn.executescript(
                "BEGIN; ALTER TABLE envelopes RENAME TO envelopes_new; DROP INDEX envelopes_inbox; "
                "DROP INDEX envelopes_state;" + PRE4_ENVELOPES +
                "INSERT INTO envelopes (%s) SELECT %s FROM envelopes_new; DROP TABLE envelopes_new; COMMIT;"
                % (PRE4_COLUMNS, PRE4_COLUMNS))
        finally:
            conn.close()
        self.assertNotIn("answers_envelope", columns(self.path))

    def ask_and_reply(self, ask, reply, question_id):
        self.send_ok(self.t[A1], [env(ask, A1, A2, kind="question", question_id=question_id)])
        self.send_ok(self.t[A2], [env(reply, A2, A1, answers=msg_id(ask))])

    def test_send_works_on_a_pre4_file(self):
        self.downgrade()
        res = self.send_ok(self.t[A1], [env(1, A1, A2, body="after upgrade")])
        self.assertEqual(res["results"][0]["result"], "accepted")
        self.assertIn("answers_envelope", columns(self.path))

    def test_open_adds_the_column_once(self):
        self.downgrade()
        for _ in range(2):
            self.open_store(self.t["tenant"])
        self.assertEqual(columns(self.path).count("answers_envelope"), 1)

    def test_ack_of_a_pre4_reply_still_closes_its_question(self):
        self.ask_and_reply(1, 2, q_id(1))
        self.downgrade()
        self.inbox(self.t[A1])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "accepted", "event_id": "event-ans"}])
        self.send_ok(self.t[A2], [env(3, A2, A1, answers=msg_id(1), body="again")])
        got = [e for e in self.inbox(self.t[A1])["envelopes"] if e["id"] == msg_id(3)]
        self.assertNotIn("answers", got[0])

    def test_backfill_names_the_matching_question_envelope_only(self):
        """Backfill is by (question_id, asker = reply's recipient, recipient = reply's sender), open questions only,
        oldest first; replies already acked and uncorrelated envelopes are left NULL."""
        self.ask_and_reply(1, 2, q_id(1))
        self.ask_and_reply(4, 5, q_id(4))
        self.send_ok(self.t[A2], [env(6, A2, A1, body="plain")])
        self.ack(self.t[A1], [{"id": msg_id(5), "result": "accepted", "event_id": "event-five"}])
        self.downgrade()
        store = self.open_store(self.t["tenant"])
        got = dict(store.conn.execute("SELECT id, answers_envelope FROM envelopes"))
        self.assertEqual(got[msg_id(2)], msg_id(1))
        self.assertIsNone(got[msg_id(5)])
        self.assertIsNone(got[msg_id(6)])
        self.assertIsNone(got[msg_id(1)])

    # Each decoy is an older question envelope that matches the reply on all clauses but one. The backfill orders
    # oldest first, so dropping that one clause would pick the decoy instead of msg_id(1).
    def backfill_with_decoy(self, sender, to, question_id, answer=None, routes=()):
        for frm, dest in routes:
            self.control.add_route(self.t["tenant"], frm, dest)
        self.send_ok(self.t[sender], [env(20, sender, to, kind="question", question_id=question_id)])
        if answer is not None:
            self.send_ok(self.t[to], [env(21, to, sender, answers=msg_id(20))])
            self.ack(self.t[sender], [dict(answer, id=msg_id(21))])
        self.advance(seconds=1)
        self.ask_and_reply(1, 2, q_id(1))
        self.downgrade()
        store = self.open_store(self.t["tenant"])
        return dict(store.conn.execute("SELECT id, answers_envelope FROM envelopes"))

    def test_backfill_needs_the_same_question_id(self):
        self.assertEqual(self.backfill_with_decoy(A1, A2, q_id(20))[msg_id(2)], msg_id(1))

    def test_backfill_needs_the_reply_recipient_as_asker(self):
        got = self.backfill_with_decoy(A3, A2, q_id(1), routes=((A3, A2),))
        self.assertEqual(got[msg_id(2)], msg_id(1))

    def test_backfill_needs_the_reply_sender_as_question_recipient(self):
        got = self.backfill_with_decoy(A1, A3, q_id(1), routes=((A1, A3),))
        self.assertEqual(got[msg_id(2)], msg_id(1))

    def test_backfill_needs_an_open_question(self):
        got = self.backfill_with_decoy(A1, A2, q_id(1), answer={"result": "accepted", "event_id": "event-old"})
        self.assertEqual(got[msg_id(2)], msg_id(1))

    def test_backfill_skips_replies_no_longer_waiting(self):
        """A reply rejected without late_reply left its question open; it is done, so it gets no backfill."""
        got = self.backfill_with_decoy(A1, A2, q_id(20),
                                       answer={"result": "rejected", "error": "invalid_state"})
        self.assertIsNone(got[msg_id(21)])
        self.assertEqual(got[msg_id(2)], msg_id(1))

    def test_backfill_picks_the_oldest_of_two_exact_matches(self):
        """Vesper R1 L1: two open question envelopes match the reply on every clause (same question_id, asker and
        recipient). The backfill can't tell which one the reply named, so it takes the oldest (created_at, then
        envelope id), as the docstring says; mutant u6 (ORDER BY ... DESC) picked the newer one and survived."""
        self.send_ok(self.t[A1], [env(1, A1, A2, kind="question", question_id=q_id(1))])
        self.advance(seconds=1)
        self.send_ok(self.t[A1], [env(7, A1, A2, kind="question", question_id=q_id(1))])
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(7))])
        self.downgrade()
        store = self.open_store(self.t["tenant"])
        got = dict(store.conn.execute("SELECT id, answers_envelope FROM envelopes"))
        self.assertEqual(got[msg_id(2)], msg_id(1))


    def test_a_new_file_is_left_alone(self):
        TenantStore(self.data_dir, self.t["tenant"]).close()
        self.assertEqual(columns(self.path).count("answers_envelope"), 1)


class OpenFailureTest(RelayCase):
    def test_connection_closed_when_upgrade_raises(self):
        """Vesper R1 n5: if _upgrade raises inside __init__, the caller gets no object to close, so __init__ must
        close the connection it opened."""
        from unittest import mock
        import relay.store as store_module
        t = self.tenant("Alpha")
        opened = []

        class Tracked(object):
            def __init__(self, conn):
                self._conn, self.closed = conn, False

            def __getattr__(self, name):
                return getattr(self._conn, name)

            def close(self):
                self.closed = True
                self._conn.close()

        def tracked_connect(path):
            conn = Tracked(store_module.tenancy._connect(path))
            opened.append(conn)
            return conn

        with mock.patch.object(store_module, "_connect", tracked_connect), \
                mock.patch.object(TenantStore, "_upgrade", side_effect=RuntimeError("upgrade failed")):
            with self.assertRaises(RuntimeError):
                TenantStore(self.data_dir, t["tenant"])
        self.assertEqual(len(opened), 1)
        self.assertTrue(opened[0].closed)


if __name__ == "__main__":
    unittest.main()
