"""P0 r1 S3 below the HTTP layer, on both backends: leased pickup (§3.1), ack and expiry keep the body (§3.2, §3.3,
Q3), retention purge by the operator only (§6, Q9), the rate limit in the database (§4) and the clock check (§5).
StorageS3Cases runs on SQLite here and on Postgres (operator = owner login, request path = relay_app login) in
PostgresS3Test; the Postgres-only cases (SKIP LOCKED, the per-recipient lock that makes the mailbox cap exact
across copies, the app login's refused purge) are at the end."""
import shutil
import tempfile
import threading
import time
import unittest
from datetime import timedelta

from relay import core
from relay.storage import sqlite as sqlite_backend

from tests.helpers import A1, A2, A3, T0, env, msg_id
from tests.pgcluster import PgDatabase
from tests.test_storage_contract import lines


def ids(page):
    return [e["id"] for e in page["envelopes"]]


class StorageS3Cases(object):
    """A backend's class sets self.storage (operator), self.views (request path) and defines raw(tenant, id) ->
    (state, body text or None, attempts, lease_holder), then calls self.prepare()."""

    def prepare(self):
        self.t = self.storage.add_tenant("Alpha")
        self.storage.add_route(self.t, A1, A2, both=True)
        self.storage.add_route(self.t, A3, A2)
        self.v = self.views.tenant(self.t)
        self.op = self.storage.tenant(self.t)

    def send(self, *envelopes, **kw):
        sender = kw.pop("sender", A1)
        return self.v.send(lines(*envelopes), sender, kw.pop("now", T0), **kw)

    def accept(self, n, now=T0):
        return self.v.ack([{"id": msg_id(n), "result": "accepted", "event_id": "event-%d" % n}], A2, now)

    # ---- leased pickup ------------------------------------------------------------------------------
    def test_lease_default_is_sixty_seconds(self):
        self.assertEqual(core.LEASE_S, 60)

    def test_a_live_lease_is_not_handed_out_again(self):
        self.send(env(1, A1, A2))
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0, lease_s=60, holder="c1")), [msg_id(1)])
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=59), lease_s=60, holder="c2")), [])
        self.assertEqual(self.raw(self.t, msg_id(1))[2:], (1, "c1"))

    def test_an_expired_lease_comes_back_to_any_copy_with_one_more_attempt(self):
        self.send(env(1, A1, A2))
        self.v.inbox(A2, 50, 0, T0, lease_s=60, holder="c1")
        again = self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=60), lease_s=60, holder="c3")
        self.assertEqual(ids(again), [msg_id(1)])
        self.assertEqual(self.raw(self.t, msg_id(1)), ("leased", "hello", 2, "c3"))

    def test_the_default_lease_is_core_lease_s(self):
        self.send(env(1, A1, A2))
        self.v.inbox(A2, 50, 0, T0)
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=core.LEASE_S - 1))), [])
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=core.LEASE_S))), [msg_id(1)])

    def test_two_pickups_in_a_row_get_different_rows(self):
        self.send(env(1, A1, A2), env(2, A1, A2), env(3, A1, A2))
        first = self.v.inbox(A2, 1, 0, T0, holder="c1")
        second = self.v.inbox(A2, 1, 0, T0, holder="c2")
        self.assertEqual((ids(first), ids(second)), ([msg_id(1)], [msg_id(2)]))
        self.assertEqual(first["next_page"], "p%d" % self.seq(msg_id(1)))

    def test_paging_skips_leased_rows_and_ends(self):
        self.send(env(1, A1, A2), env(2, A1, A2), env(3, A1, A2))
        self.v.inbox(A2, 1, 0, T0)                       # m1 leased
        page = self.v.inbox(A2, 1, 0, T0)
        self.assertEqual(ids(page), [msg_id(2)])
        rest = self.v.inbox(A2, 50, int(page["next_page"][1:]), T0)
        self.assertEqual((ids(rest), rest["next_page"]), ([msg_id(3)], None))

    def test_pickup_is_per_recipient(self):
        self.send(env(1, A1, A2))
        self.v.send(lines(env(2, A2, A1)), A2, T0)
        self.v.inbox(A2, 50, 0, T0)
        self.assertEqual(ids(self.v.inbox(A1, 50, 0, T0)), [msg_id(2)])

    def test_a_bad_lease_is_refused(self):
        for bad in (0, -1, 3601):
            with self.assertRaises(ValueError):
                self.v.inbox(A2, 50, 0, T0, lease_s=bad)

    # ---- ack keeps the body --------------------------------------------------------------------------
    def test_ack_keeps_the_body(self):
        self.send(env(1, A1, A2, body="kept"))
        self.v.inbox(A2, 50, 0, T0)
        self.assertEqual(self.accept(1)["results"], [{"id": msg_id(1), "result": "ok"}])
        self.assertEqual(self.raw(self.t, msg_id(1))[:2], ("delivered", "kept"))

    def test_reject_keeps_the_body(self):
        self.send(env(1, A1, A2, body="kept"))
        self.v.ack([{"id": msg_id(1), "result": "rejected", "error": "bad"}], A2, T0)
        self.assertEqual(self.raw(self.t, msg_id(1))[:2], ("rejected", "kept"))

    def test_a_late_ack_after_a_re_lease_is_still_the_truth(self):
        self.send(env(1, A1, A2))
        self.v.inbox(A2, 50, 0, T0, holder="c1")
        self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=90), holder="c2")
        self.assertEqual(self.accept(1, T0 + timedelta(seconds=91))["results"][0]["result"], "ok")
        self.assertEqual(self.v.status([msg_id(1)], A1)["statuses"][0]["state"], "acked")
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0 + timedelta(seconds=300))), [])
        self.assertEqual(self.accept(1)["results"][0]["result"], "ok")         # twice stays ok

    def test_an_acked_message_is_never_picked_up_again(self):
        self.send(env(1, A1, A2))
        self.accept(1)
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, T0 + timedelta(days=1))), [])

    # ---- expiry once, body kept ----------------------------------------------------------------------
    def test_expiry_happens_once_and_keeps_the_body(self):
        self.send(env(1, A1, A2, body="kept"))
        self.v.inbox(A2, 50, 0, T0)
        later = T0 + core.EXPIRE_AFTER
        self.assertEqual(self.v.sweep(later), {"expired": 1, "purged": 0})
        self.assertEqual(self.v.sweep(later + timedelta(hours=1)), {"expired": 0, "purged": 0})
        self.assertEqual(self.raw(self.t, msg_id(1))[:2], ("expired", "kept"))
        self.assertEqual(self.v.status([msg_id(1)], A1)["statuses"][0]["state"], "expired")
        self.assertEqual(ids(self.v.inbox(A2, 50, 0, later)), [])

    # ---- retention and purge -------------------------------------------------------------------------
    def test_the_request_path_sweep_never_purges(self):
        self.send(env(1, A1, A2))
        self.accept(1)
        self.storage.set_retention(self.t, 1)
        self.assertEqual(self.v.sweep(T0 + timedelta(days=400))["purged"], 0)
        self.assertEqual(self.raw(self.t, msg_id(1))[0], "delivered")

    def test_without_retention_the_operator_purge_keeps_everything(self):
        self.send(env(1, A1, A2))
        self.accept(1)
        self.assertEqual(self.op.sweep(T0 + timedelta(days=4000), purge=True)["purged"], 0)
        self.assertEqual(self.raw(self.t, msg_id(1))[0], "delivered")

    def test_the_operator_purge_removes_done_rows_past_retention(self):
        self.send(env(1, A1, A2, kind="question"), env(2, A1, A2), env(3, A1, A2))
        self.accept(1, T0)
        self.v.ack([{"id": msg_id(2), "result": "rejected", "error": "no"}], A2, T0 + timedelta(days=5))
        self.storage.set_retention(self.t, 10)
        self.assertEqual(self.op.sweep(T0 + timedelta(days=9), purge=True)["purged"], 0)
        res = self.op.sweep(T0 + timedelta(days=10), purge=True)
        self.assertEqual(res["purged"], 1)
        self.assertIsNone(self.raw(self.t, msg_id(1)))
        self.assertEqual(self.raw(self.t, msg_id(2))[0], "rejected")
        # m3 was expired by the day-9 sweep (done_at day 9), so it goes 10 days after that, with m2 (done day 5)
        self.assertEqual(self.raw(self.t, msg_id(3))[0], "expired")
        self.assertEqual(self.op.sweep(T0 + timedelta(days=19), purge=True)["purged"], 2)
        self.assertEqual([self.raw(self.t, msg_id(n)) for n in (2, 3)], [None, None])
        self.assertEqual(self.questions(self.t), [])
        self.assertEqual(self.v.status([msg_id(1)], A1)["statuses"][0]["state"], "unknown")
        # the id is free again once purged (P0 §6: message_ids goes with the row)
        self.assertEqual(self.send(env(1, A1, A2, body="new"), now=T0 + timedelta(days=20))["results"][0]["result"],
                         "accepted")

    def test_purge_never_touches_undelivered_mail(self):
        self.send(env(1, A1, A2))
        self.v.inbox(A2, 50, 0, T0)
        self.storage.set_retention(self.t, 1)
        self.assertEqual(self.op.sweep(T0 + timedelta(days=2), purge=True), {"expired": 0, "purged": 0})
        self.assertEqual(self.raw(self.t, msg_id(1))[0], "leased")

    def test_retention_is_shown_and_can_be_cleared(self):
        self.assertIsNone(self.tenant_row()["retention_days"])
        self.storage.set_retention(self.t, 30)
        self.assertEqual(self.tenant_row()["retention_days"], 30)
        self.storage.set_retention(self.t, None)
        self.assertIsNone(self.tenant_row()["retention_days"])

    def test_bad_retention_is_refused(self):
        for bad in (0, -3, 1.5, "7", True):
            with self.assertRaises(ValueError):
                self.storage.set_retention(self.t, bad)
        with self.assertRaises(ValueError):
            self.storage.set_retention("t_0000000000000000", 5)

    def test_retention_is_per_tenant(self):
        other = self.storage.add_tenant("Beta")
        self.storage.add_route(other, A1, A2)
        w = self.views.tenant(other)
        for view in (self.v, w):
            view.send(lines(env(1, A1, A2)), A1, T0)
            view.ack([{"id": msg_id(1), "result": "accepted", "event_id": "event-1"}], A2, T0)
        self.storage.set_retention(self.t, 1)
        self.assertEqual(self.storage.tenant(other).sweep(T0 + timedelta(days=3), purge=True)["purged"], 0)
        self.assertEqual(self.op.sweep(T0 + timedelta(days=3), purge=True)["purged"], 1)
        self.assertEqual(self.raw(other, msg_id(1))[0], "delivered")

    # ---- rate limit in the database ------------------------------------------------------------------
    def test_rate_take_is_a_token_bucket(self):
        take = self.views.rate_take
        self.assertEqual([take("tok_a", T0, 1.0, 2.0) for _ in range(2)], [0, 0])
        self.assertEqual(take("tok_a", T0, 1.0, 2.0), 1)
        self.assertEqual(take("tok_b", T0, 1.0, 2.0), 0)                   # per token
        self.assertEqual(take("tok_a", T0 + timedelta(seconds=1), 1.0, 2.0), 0)
        self.assertEqual(take("tok_a", T0 + timedelta(seconds=1), 1.0, 2.0), 1)

    def test_rate_take_is_shared_by_every_copy(self):
        self.assertEqual(self.views.rate_take("tok_a", T0, 1.0, 1.0), 0)
        self.assertEqual(self.other_copy().rate_take("tok_a", T0, 1.0, 1.0), 1)

    def test_rate_take_refills_no_higher_than_the_burst(self):
        take = self.views.rate_take
        take("tok_a", T0, 1.0, 2.0)
        later = T0 + timedelta(hours=1)
        self.assertEqual([take("tok_a", later, 1.0, 2.0) for _ in range(3)], [0, 0, 1])

    def test_rate_take_waits_whole_seconds(self):
        take = self.views.rate_take
        take("tok_a", T0, 0.25, 1.0)
        self.assertEqual(take("tok_a", T0, 0.25, 1.0), 4)

    # ---- clock ---------------------------------------------------------------------------------------
    def test_check_clock_returns_seconds(self):
        self.assertIsInstance(self.views.check_clock(self.real_now()), float)


class SqliteS3Test(StorageS3Cases, unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-s3-")
        self.addCleanup(shutil.rmtree, self.data, True)
        self.storage = self.views = self.open()
        self.prepare()

    def open(self):
        storage = sqlite_backend.SqliteStorage(self.data)
        self.addCleanup(storage.close)
        return storage

    def other_copy(self):
        return self.open()

    def real_now(self):
        from relay import tenancy
        return tenancy._now()

    def raw(self, tenant_id, env_id):
        row = self.storage.conn.execute("SELECT state, body, attempts, lease_holder FROM envelopes "
                                        "WHERE tenant_id = ? AND id = ?", (tenant_id, env_id)).fetchone()
        return tuple(row) if row else None

    def seq(self, env_id):
        return self.storage.conn.execute("SELECT seq FROM envelopes WHERE tenant_id = ? AND id = ?",
                                         (self.t, env_id)).fetchone()[0]

    def questions(self, tenant_id):
        return [r[0] for r in self.storage.conn.execute("SELECT envelope_id FROM questions WHERE tenant_id = ?",
                                                        (tenant_id,))]

    def tenant_row(self):
        return [t for t in self.storage.tenants() if t["id"] == self.t][0]

    def test_migration_2_renames_the_states_and_the_wire_keeps_v1_names(self):
        data = tempfile.mkdtemp(prefix="relay-s3-v1-")
        self.addCleanup(shutil.rmtree, data, True)

        class V1(sqlite_backend.SqliteStorage):
            migrations = sqlite_backend.MIGRATIONS[:1]
        old = V1(data)
        t = old.add_tenant("Old")
        old.add_route(t, A1, A2)
        view = old.tenant(t)
        view.send(lines(env(1, A1, A2), env(2, A1, A2), env(3, A1, A2)), A1, T0)
        old.conn.execute("UPDATE envelopes SET state = 'fetched' WHERE id = ?", (msg_id(1),))
        old.conn.execute("UPDATE envelopes SET state = 'acked' WHERE id = ?", (msg_id(2),))
        old.close()
        new = sqlite_backend.SqliteStorage(data)
        self.addCleanup(new.close)
        self.assertEqual(new.schema_version(), 3)
        self.assertEqual(new.tenant(t).pennant().poll("out"), [])
        states = dict(new.conn.execute("SELECT id, state FROM envelopes"))
        self.assertEqual([states[msg_id(n)] for n in (1, 2, 3)], ["leased", "delivered", "stored"])
        wire = [s["state"] for s in new.tenant(t).status([msg_id(n) for n in (1, 2, 3)], A1)["statuses"]]
        self.assertEqual(wire, ["fetched", "acked", "stored"])
        # a row leased before the upgrade has no lease_until: the next pickup may hand it out again
        self.assertEqual(ids(new.tenant(t).inbox(A2, 50, 0, T0)), [msg_id(1), msg_id(3)])

    def test_check_clock_on_one_box_is_zero(self):
        self.assertEqual(self.storage.check_clock(self.real_now() + timedelta(seconds=30)), 0.0)


class PostgresMigration2Test(PgDatabase):
    migrate = False

    def test_migration_2_renames_the_states_and_the_wire_keeps_v1_names(self):
        from relay.storage import postgres as pg
        owner = self.owner(migrating=True)
        self.assertEqual(owner.migrate(target=1), [1])
        t = owner.add_tenant("Old")
        owner.add_route(t, A1, A2)
        owner.tenant(t).send(lines(env(1, A1, A2), env(2, A1, A2), env(3, A1, A2)), A1, T0)
        admin = self.admin()
        admin.execute("UPDATE relay.messages SET state = 'fetched' WHERE id = %s", (msg_id(1),))
        admin.execute("UPDATE relay.messages SET state = 'acked' WHERE id = %s", (msg_id(2),))
        self.assertEqual(owner.migrate(), [2, 3])
        self.assertEqual(owner.tenant(t).pennant().poll("out"), [])
        states = dict(admin.execute("SELECT id, state FROM relay.messages").fetchall())
        self.assertEqual([states[msg_id(n)] for n in (1, 2, 3)], ["leased", "delivered", "stored"])
        app = self.app()
        wire = [s["state"] for s in app.tenant(t).status([msg_id(n) for n in (1, 2, 3)], A1)["statuses"]]
        self.assertEqual(wire, ["fetched", "acked", "stored"])
        with self.assertRaises(Exception):     # the new CHECK refuses the old names
            admin.execute("UPDATE relay.messages SET state = 'acked' WHERE id = %s", (msg_id(3),))
        self.assertEqual(ids(app.tenant(t).inbox(A2, 50, 0, T0)), [msg_id(1), msg_id(3)])
        self.assertEqual(pg.APP_ROLE, "relay_app")


class PostgresS3Test(StorageS3Cases, PgDatabase):
    def setUp(self):
        PgDatabase.setUp(self)
        self.storage = self.owner()
        self.views = self.app()
        self.prepare()

    def other_copy(self):
        return self.app()

    def real_now(self):
        from relay import tenancy
        return tenancy._now()

    def raw(self, tenant_id, env_id):
        row = self.admin().execute("SELECT state, body, attempts, lease_holder FROM relay.messages "
                                   "WHERE tenant_id = %s AND id = %s", (tenant_id, env_id)).fetchone()
        if row is None:
            return None
        return (row[0], None if row[1] is None else bytes(row[1]).decode("utf-8"), row[2], row[3])

    def seq(self, env_id):
        return self.admin().execute("SELECT seq FROM relay.messages WHERE tenant_id = %s AND id = %s",
                                    (self.t, env_id)).fetchone()[0]

    def questions(self, tenant_id):
        return [r[0] for r in self.admin().execute("SELECT envelope_id FROM relay.questions WHERE tenant_id = %s",
                                                   (tenant_id,))]

    def tenant_row(self):
        return [t for t in self.storage.tenants() if t["id"] == self.t][0]

    def test_check_clock_measures_against_the_database(self):
        skew = self.views.check_clock(self.real_now() + timedelta(seconds=30))
        self.assertTrue(25 <= skew <= 35, skew)
        self.assertLess(abs(self.views.check_clock(self.real_now())), 5)

    def test_the_app_login_may_not_purge(self):
        self.send(env(1, A1, A2))
        self.accept(1)
        self.storage.set_retention(self.t, 1)
        with self.assertRaises(PermissionError):
            self.v.sweep(T0 + timedelta(days=5), purge=True)
        self.assertEqual(self.raw(self.t, msg_id(1))[0], "delivered")

    def test_the_app_login_may_not_set_retention(self):
        with self.assertRaises(Exception):
            self.views.set_retention(self.t, 5)

    def test_a_row_locked_by_another_copy_is_skipped_not_waited_for(self):
        """P4: copy 1 holds m1 in an open pickup transaction; copy 2's pickup returns m2 at once."""
        self.send(env(1, A1, A2), env(2, A1, A2))
        other = self.app()
        conn = other.conn
        with conn.transaction():
            conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.t,))
            conn.execute("SELECT 1 FROM messages WHERE tenant_id = %s AND id = %s FOR UPDATE", (self.t, msg_id(1)))
            started = time.monotonic()
            got = self.v.inbox(A2, 50, 0, T0, holder="c2")
            took = time.monotonic() - started
        self.assertEqual(ids(got), [msg_id(2)])
        self.assertLess(took, 2.0)

    def test_the_mailbox_cap_is_exact_across_copies(self):
        """d7: copy 1 is inside a send to A2 (its recipient lock taken, m1 inserted, not committed); copy 2's send to
        A2 waits for it and then sees the mailbox full, instead of both passing a cap of 1."""
        other = self.app()
        conn = other.conn
        tx = conn.transaction()
        tx.__enter__()
        conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.t,))
        view = other.tenant(self.t)
        view._lock_recipients(conn, [A2])
        self.assertEqual(view._send_one(conn, env(1, A1, A2), A1, T0, 1)["result"], "accepted")
        out = []

        def second():
            out.append(self.v.send(lines(env(2, A3, A2)), A3, T0, mailbox_cap=1))
            self.v.storage.close()
        thread = threading.Thread(target=second)
        thread.start()
        time.sleep(0.3)
        waited = thread.is_alive()
        tx.__exit__(None, None, None)
        thread.join(10)
        self.assertTrue(waited, "the second send did not wait for the recipient lock")
        self.assertEqual(out[0]["results"][0].get("error"), "mailbox_full")

    def test_recipient_locks_are_taken_in_order(self):
        """Two batches naming the same recipients in opposite orders cannot deadlock: both are sorted first."""
        taken = []
        view = self.v
        real = view._lock_recipients

        class Recorder(object):
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, params=None):
                if "advisory" in sql:
                    taken.append(params[1])
                return self.conn.execute(sql, params)

        view._lock_recipients = lambda conn, recipients: real(Recorder(conn), recipients)
        self.storage.add_route(self.t, A1, A3)
        res = view.send(lines(env(1, A1, A3), env(2, A1, A2), env(3, A1, A3)), A1, T0)
        self.assertEqual([r["result"] for r in res["results"]], ["accepted"] * 3)
        self.assertEqual(taken, [self.t + "/" + A2, self.t + "/" + A3])


if __name__ == "__main__":
    unittest.main()
