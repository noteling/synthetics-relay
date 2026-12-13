"""A2 durable transport below HTTP; exercise the request login, not the owner."""
import tempfile
import unittest

from relay.storage import open_storage
from tests.helpers import A1, A2
from tests.pgcluster import PgDatabase


class QueueCases:
    def prepare(self):
        self.t = self.owner_db.add_tenant("one")
        self.other = self.owner_db.add_tenant("two")
        self.q = self.views.tenant(self.t).pennant()
        self.q2 = self.views.tenant(self.other).pennant()

    def test_scopes_and_replay(self):
        q = self.q
        self.assertEqual(q.put("in", A1, "x", "a"), "pending")
        self.assertEqual(q.put("in", A1, "x", "a"), "pending")
        with self.assertRaises(ValueError):
            q.put("in", A1, "x", "changed")
        self.assertEqual(q.poll("in", A2), [])
        self.assertEqual(q.poll("out"), [])
        self.assertEqual(self.q2.poll("in", A1), [])
        self.assertIsNone(self.q2.status("in", A1, "x"))
        self.q2.put("in", A1, "x", "b")
        q.put("in", A2, "x", "c")
        self.assertEqual(q.poll("in", A1), [(A1, "x", "a")])
        self.assertEqual(self.q2.poll("in", A1), [(A1, "x", "b")])
        self.owner_db.delete_tenant(self.t)
        self.assertEqual(self.q2.status("in", A1, "x"), "pending")

    def test_receive_until_ack_then_tombstone(self):
        q = self.q
        q.put("in", A1, "z", "first")
        q.put("in", A1, "a", "second")
        for _ in range(2):
            self.assertEqual(q.poll("in", A1, limit=1), [(A1, "z", "first")])
        self.assertFalse(q.finish("in", A2, "z", "delivered"))
        for _ in range(2):
            self.assertTrue(q.finish("in", A1, "z", "delivered"))
        self.assertFalse(q.finish("in", A1, "z", "rejected"))
        self.assertEqual(q.put("in", A1, "z", "first"), "delivered")
        self.assertEqual(q.poll("in", A1), [(A1, "a", "second")])

    def test_only_one_post_permit_even_on_lost_response(self):
        q = self.q
        q.put("out", A1, "x", "a")
        self.assertFalse(q.finish("out", A1, "x", "delivered"))
        self.assertFalse(q.claim(A2, "x"))
        self.assertTrue(q.claim(A1, "x"))
        again = self.views.tenant(self.t).pennant()
        self.assertFalse(again.claim(A1, "x"))
        self.assertEqual(again.put("out", A1, "x", "a"), "uncertain")
        self.assertEqual(again.poll("out"), [])
        self.assertTrue(q.finish("out", A1, "x", "delivered"))
        self.assertFalse(again.claim(A1, "x"))
        self.assertEqual(again.status("out", A1, "x"), "delivered")

    def test_matching_ids_independent(self):
        q = self.q
        q.put("in", A1, "x", "a")
        q.put("out", A1, "x", "b")
        q.put("out", A2, "x", "c")
        self.assertEqual(q.poll("out"), [(A1, "x", "b"), (A2, "x", "c")])
        self.assertTrue(q.claim(A1, "x"))
        self.assertTrue(q.finish("out", A1, "x", "rejected"))
        self.assertEqual(q.status("in", A1, "x"), "pending")
        self.assertEqual(q.status("out", A2, "x"), "pending")
        with self.assertRaises(ValueError):
            q.poll("in")


class SQLite(QueueCases, unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.views = self.owner_db = open_storage(tmp.name)
        self.addCleanup(self.views.close)
        self.prepare()


class Postgres(QueueCases, PgDatabase):
    def setUp(self):
        super().setUp()
        self.owner_db = self.owner()
        self.views = self.app()
        self.prepare()
