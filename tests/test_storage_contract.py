"""P0 r1 S1: the storage interface on the single-file SQLite backend. Versioned migrations, the pre-r1 layout
refusal, the file's mode, and two tenants in one file (T-ISO) method by method, below the HTTP layer that
test_isolation.py covers. tests/test_storage_postgres.py runs TwoTenantsCases against Postgres as well."""
import io
import json
import os
import shutil
import sqlite3
import stat
import tempfile
import threading
import unittest
from datetime import timedelta
from unittest import mock

from relay import cli
from relay.storage import LegacyLayout, SchemaError, Storage, TenantView, open_storage
from relay.storage import sqlite as backend

from tests.helpers import A1, A2, A3, T0, env, msg_id, q_id


def lines(*envelopes):
    return [json.dumps(e) for e in envelopes]


class Dir(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.mkdtemp(prefix="relay-contract-")
        self.addCleanup(shutil.rmtree, self.data, True)

    def open(self, data=None, cls=backend.SqliteStorage):
        storage = cls(data or self.data)
        self.addCleanup(storage.close)
        return storage


class InterfaceTest(unittest.TestCase):
    def test_sqlite_backend_implements_every_interface_method(self):
        for base, impl in ((Storage, backend.SqliteStorage), (TenantView, backend.SqliteTenant)):
            for name, obj in vars(base).items():
                if callable(obj) and not name.startswith("_"):
                    self.assertIsNot(getattr(impl, name), obj, "%s.%s" % (impl.__name__, name))

    def test_open_storage_is_the_sqlite_backend(self):
        data = tempfile.mkdtemp(prefix="relay-contract-")
        self.addCleanup(shutil.rmtree, data, True)
        storage = open_storage(data)
        self.addCleanup(storage.close)
        self.assertIsInstance(storage, backend.SqliteStorage)
        self.assertEqual(storage.backend, "sqlite")


class MigrationTest(Dir):
    def rows(self):
        conn = sqlite3.connect(os.path.join(self.data, "relay.sqlite3"))
        try:
            return conn.execute("SELECT version, name, sha256 FROM schema_migrations ORDER BY version").fetchall()
        finally:
            conn.close()

    def test_fresh_file_records_each_migration_with_its_hash(self):
        storage = self.open()
        self.assertEqual(storage.schema_version(), len(backend.MIGRATIONS))
        self.assertEqual(self.rows(), [(v, n, backend.migration_sha(s)) for v, n, s in backend.MIGRATIONS])

    def test_reopen_applies_nothing(self):
        self.open().close()
        storage = self.open()
        self.assertEqual(storage.migrate(), [])
        self.assertEqual(len(self.rows()), len(backend.MIGRATIONS))

    def test_a_later_migration_is_applied_once_and_target_stops_before_it(self):
        self.open().close()
        extra = (len(backend.MIGRATIONS) + 1, "probe column", ("ALTER TABLE tenants ADD COLUMN probe TEXT",))

        class Later(backend.SqliteStorage):
            migrations = backend.MIGRATIONS + (extra,)
            def _prepare(self):          # open without migrating, so migrate() is the call under test
                pass
        storage = self.open(cls=Later)
        self.assertEqual(storage.migrate(target=extra[0] - 1), [])
        self.assertEqual(storage.migrate(), [extra[0]])
        self.assertEqual(storage.migrate(), [])
        self.assertEqual(storage.schema_version(), extra[0])
        cols = [r[1] for r in storage.conn.execute("PRAGMA table_info(tenants)")]
        self.assertIn("probe", cols)

    def test_a_failing_migration_leaves_no_trace(self):
        self.open().close()
        bad = (len(backend.MIGRATIONS) + 1, "half", ("ALTER TABLE tenants ADD COLUMN half TEXT", "NOT SQL"))

        class Broken(backend.SqliteStorage):
            migrations = backend.MIGRATIONS + (bad,)
        with self.assertRaises(sqlite3.Error):
            Broken(self.data)
        storage = self.open()
        self.assertNotIn("half", [r[1] for r in storage.conn.execute("PRAGMA table_info(tenants)")])
        self.assertEqual(storage.schema_version(), len(backend.MIGRATIONS))

    def test_newer_database_is_refused(self):
        self.open().close()
        conn = sqlite3.connect(os.path.join(self.data, "relay.sqlite3"))
        conn.execute("INSERT INTO schema_migrations VALUES (99, 'from a newer relay', 'x', 'now')")
        conn.commit()
        conn.close()
        with self.assertRaises(SchemaError):
            backend.SqliteStorage(self.data)
        with self.assertRaises(SystemExit):
            cli.main(["--data", self.data, "tenant", "list"], out=io.StringIO(), stdin=io.StringIO())

    def test_changed_migration_is_refused(self):
        self.open().close()
        conn = sqlite3.connect(os.path.join(self.data, "relay.sqlite3"))
        conn.execute("UPDATE schema_migrations SET sha256 = 'edited' WHERE version = 1")
        conn.commit()
        conn.close()
        with self.assertRaises(SchemaError):
            backend.SqliteStorage(self.data)

    def test_several_openers_of_a_fresh_file_all_succeed_and_apply_it_once(self):
        """Opening a brand-new file switches it to WAL, which takes a lock without SQLite's busy wait; openers that
        lose that race must wait, not fail. One fresh file per round; without the wait most rounds of 6 fail."""
        for round_no in range(10):
            data = os.path.join(self.data, "r%d" % round_no)
            errors = []
            barrier = threading.Barrier(6)

            def opener():
                try:
                    barrier.wait()
                    backend.SqliteStorage(data).close()
                except Exception as exc:   # reported below
                    errors.append(exc)
            threads = [threading.Thread(target=opener) for _ in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [], round_no)
            conn = sqlite3.connect(os.path.join(data, "relay.sqlite3"))
            try:
                versions = [r[0] for r in conn.execute("SELECT version FROM schema_migrations ORDER BY version")]
            finally:
                conn.close()
            self.assertEqual(versions, [v for v, _n, _s in backend.MIGRATIONS], round_no)

    def flaky_connect(self, errors):
        """The vendored _connect, failing first with each of `errors` (as a racing WAL switch does)."""
        real = backend._connect
        calls = []

        def connect(path):
            calls.append(path)
            if len(calls) <= len(errors):
                raise sqlite3.OperationalError(errors[len(calls) - 1])
            return real(path)
        return calls, connect

    def test_open_waits_out_a_locked_wal_switch(self):
        calls, connect = self.flaky_connect(["database is locked", "database is locked"])
        with mock.patch.object(backend, "_connect", connect):
            self.open()
        self.assertEqual(len(calls), 3)

    def test_open_does_not_retry_other_errors_or_past_the_wait(self):
        calls, connect = self.flaky_connect(["disk I/O error"])
        with mock.patch.object(backend, "_connect", connect), self.assertRaises(sqlite3.OperationalError):
            backend.SqliteStorage(self.data)
        self.assertEqual(len(calls), 1)
        calls, connect = self.flaky_connect(["database is locked"] * 3)
        with mock.patch.object(backend, "_connect", connect), mock.patch.object(backend, "OPEN_WAIT_S", 0.0), \
                self.assertRaises(sqlite3.OperationalError):
            backend.SqliteStorage(self.data)
        self.assertEqual(len(calls), 1)

    def test_migration_applied_by_another_process_meanwhile_is_skipped_under_the_lock(self):
        """Two processes see version 1 missing; the second must re-read under BEGIN IMMEDIATE and skip it."""
        self.open().close()

        class NoPrepare(backend.SqliteStorage):
            def _prepare(self):
                pass
        storage = self.open(cls=NoPrepare)
        real = storage._applied
        calls = []

        def stale():
            calls.append(1)
            return {} if len(calls) <= 2 else real()   # the two reads before the lock miss the other's commit
        storage._applied = stale
        self.assertEqual(storage.migrate(), [])
        # one read for the check, then per migration one read before the lock (only the first is stale), and for
        # the first one more under the lock
        self.assertEqual(len(calls), 2 + len(backend.MIGRATIONS))

    def test_migrate_command_prints_the_version(self):
        out = io.StringIO()
        cli.main(["--data", self.data, "migrate"], out=out, stdin=io.StringIO())
        self.assertEqual(out.getvalue(), "schema version %d\n" % len(backend.MIGRATIONS))


class FileTest(Dir):
    def test_pre_r1_layout_is_refused_and_left_alone(self):
        for name in ("control.sqlite3", "tenants"):
            data = os.path.join(self.data, name.split(".")[0])
            os.makedirs(data)
            legacy = os.path.join(data, name)
            if name == "tenants":
                os.makedirs(legacy)
            else:
                open(legacy, "wb").close()
            with self.assertRaises(LegacyLayout):
                backend.SqliteStorage(data)
            with self.assertRaises(SystemExit):
                cli.main(["--data", data, "tenant", "list"], out=io.StringIO(), stdin=io.StringIO())
            with self.assertRaises(SystemExit):
                cli.main(["--data", data, "serve", "--insecure-dev"], out=io.StringIO(), stdin=io.StringIO())
            self.assertEqual(os.listdir(data), [name], name)

    def test_legacy_names_next_to_an_existing_database_do_not_block(self):
        self.open().close()
        os.makedirs(os.path.join(self.data, "tenants"))
        self.open().close()

    def test_symlinked_database_is_refused(self):
        real = os.path.join(self.data, "elsewhere")
        self.open(real).close()           # a valid relay database, which would open if followed
        link = os.path.join(self.data, "linked")
        os.makedirs(link)
        os.symlink(os.path.join(real, "relay.sqlite3"), os.path.join(link, "relay.sqlite3"))
        with self.assertRaises(OSError):
            backend.SqliteStorage(link)

    def test_existing_file_is_made_owner_only(self):
        self.open().close()
        path = os.path.join(self.data, "relay.sqlite3")
        os.chmod(path, 0o644)
        self.open().close()
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)

    def test_view_from_a_data_dir_closes_its_storage_when_the_tenant_is_unknown(self):
        self.open().close()
        closed = []
        real_close = backend.SqliteStorage.close
        with mock.patch.object(backend.SqliteStorage, "close", lambda s: (closed.append(s), real_close(s))):
            with self.assertRaises(LookupError):
                backend.SqliteTenant(self.data, "t_0000000000000000")
        self.assertEqual(len(closed), 1)

    def test_bad_tenant_id_is_refused_before_anything_opens(self):
        with self.assertRaises(ValueError):
            backend.SqliteTenant(self.data, "t_00000000000000001")
        self.assertEqual(os.listdir(self.data), [])


class TwoTenantsCases(object):
    """T-ISO: the same employee IDs and the same message ids in two tenants of one database, on every backend.
    A backend's test class sets self.storage (the operator's storage) and self.views (the storage the request path
    uses; on Postgres the relay_app login), then calls self.two_tenants(); it also gives q_states."""

    def two_tenants(self):
        self.ta = self.storage.add_tenant("Alpha")
        self.tb = self.storage.add_tenant("Beta")
        for t in (self.ta, self.tb):
            self.storage.add_route(t, A1, A2, both=True)
        self.a = self.views.tenant(self.ta)
        self.b = self.views.tenant(self.tb)

    def test_same_message_id_is_accepted_in_each_tenant(self):
        for view, body in ((self.a, "BODY-A"), (self.b, "BODY-B")):
            res = view.send(lines(env(1, A1, A2, body=body)), A1, T0)
            self.assertEqual(res["results"][0]["result"], "accepted")
        self.assertEqual([e["body"] for e in self.a.inbox(A2, 50, 0, T0)["envelopes"]], ["BODY-A"])
        self.assertEqual([e["body"] for e in self.b.inbox(A2, 50, 0, T0)["envelopes"]], ["BODY-B"])

    def test_duplicate_and_conflict_are_per_tenant(self):
        self.a.send(lines(env(1, A1, A2, body="same")), A1, T0)
        self.assertEqual(self.b.send(lines(env(1, A1, A2, body="other")), A1, T0)["results"][0]["result"],
                         "accepted")
        self.assertEqual(self.a.send(lines(env(1, A1, A2, body="other")), A1, T0)["results"][0]["error"],
                         "id_conflict")
        self.assertEqual((self.a.counter(A1, "id_conflict"), self.b.counter(A1, "id_conflict")), (1, 0))

    def test_routes_are_per_tenant(self):
        self.storage.add_route(self.ta, A1, A3)
        self.assertIn((A1, A3), self.storage.routes(self.ta))
        self.assertNotIn((A1, A3), self.storage.routes(self.tb))
        self.assertEqual(self.b.send(lines(env(1, A1, A3)), A1, T0)["results"][0]["error"], "not_routed")
        self.storage.remove_route(self.tb, A1, A2)
        self.assertIn((A1, A2), self.storage.routes(self.ta))

    def test_ack_and_status_see_only_their_tenant(self):
        self.a.send(lines(env(1, A1, A2, body="A")), A1, T0)
        self.b.send(lines(env(1, A1, A2, body="B")), A1, T0)
        self.b.ack([{"id": msg_id(1), "result": "accepted", "event_id": "event-b"}], A2, T0)
        self.assertEqual(self.a.status([msg_id(1)], A1)["statuses"][0]["state"], "stored")
        self.assertEqual(self.b.status([msg_id(1)], A1)["statuses"][0]["state"], "acked")
        self.assertEqual(len(self.a.inbox(A2, 50, 0, T0)["envelopes"]), 1)

    def test_ack_of_an_id_only_in_the_other_tenant_is_unknown(self):
        self.a.send(lines(env(5, A1, A2)), A1, T0)
        res = self.b.ack([{"id": msg_id(5), "result": "accepted", "event_id": "event-x"}], A2, T0)
        self.assertEqual(res["results"], [{"id": msg_id(5), "result": "unknown"}])
        self.assertEqual(self.b.status([msg_id(5)], A1)["statuses"], [{"id": msg_id(5), "state": "unknown"}])

    def test_correlation_does_not_cross_tenants(self):
        self.a.send(lines(env(1, A1, A2, kind="question")), A1, T0)
        self.b.send(lines(env(2, A2, A1, answers=msg_id(1))), A2, T0)
        self.a.send(lines(env(3, A2, A1, answers=msg_id(1))), A2, T0)
        got_b = self.b.inbox(A1, 50, 0, T0)["envelopes"]
        got_a = self.a.inbox(A1, 50, 0, T0)["envelopes"]
        self.assertNotIn("answers", got_b[0])
        self.assertEqual(got_a[0]["answers"], q_id(1))

    def test_mailbox_cap_counts_one_tenant(self):
        self.a.send(lines(env(1, A1, A2), env(2, A1, A2)), A1, T0)
        res = self.b.send(lines(env(3, A1, A2), env(4, A1, A2), env(5, A1, A2)), A1, T0, mailbox_cap=2)
        self.assertEqual([r["result"] for r in res["results"]], ["accepted", "accepted", "rejected"])

    def test_sweep_and_export_are_per_tenant(self):
        self.a.send(lines(env(1, A1, A2)), A1, T0)
        self.b.send(lines(env(2, A1, A2)), A1, T0 + timedelta(days=5))
        later = T0 + timedelta(days=8)
        self.assertEqual(self.b.sweep(later)["expired"], 0)
        self.assertEqual(self.a.sweep(later)["expired"], 1)
        exported = [i for i in self.b.export_metadata() if i["type"] == "envelope"]
        self.assertEqual([i["id"] for i in exported], [msg_id(2)])

    def test_exported_questions_are_the_tenants_own(self):
        self.a.send(lines(env(1, A1, A2, kind="question")), A1, T0)
        self.b.send(lines(env(2, A1, A2, kind="question")), A1, T0)
        exported = [i for i in self.storage.tenant(self.tb).export_metadata() if i["type"] == "question"]
        self.assertEqual([(i["envelope_id"], i["question_id"]) for i in exported], [(msg_id(2), q_id(2))])

    def test_paging_stays_inside_the_tenant(self):
        for n in range(1, 4):
            self.a.send(lines(env(n, A1, A2)), A1, T0)
            self.b.send(lines(env(n, A1, A2)), A1, T0)
        page = self.a.inbox(A2, 2, 0, T0)
        self.assertEqual([e["id"] for e in page["envelopes"]], [msg_id(1), msg_id(2)])
        rest = self.a.inbox(A2, 2, int(page["next_page"][1:]), T0)
        self.assertEqual([e["id"] for e in rest["envelopes"]], [msg_id(3)])
        self.assertIsNone(rest["next_page"])

    def test_delete_tenant_leaves_the_other(self):
        self.a.send(lines(env(1, A1, A2)), A1, T0)
        self.b.send(lines(env(1, A1, A2)), A1, T0)
        self.storage.delete_tenant(self.ta)
        with self.assertRaises(LookupError):
            self.storage.tenant(self.ta)
        self.assertEqual(len(self.b.inbox(A2, 50, 0, T0)["envelopes"]), 1)
        with self.assertRaises(ValueError):
            self.storage.routes(self.ta)

    def test_route_to_an_unknown_tenant_is_refused(self):
        with self.assertRaises(ValueError):
            self.storage.add_route("t_0000000000000000", A1, A2)
        with self.assertRaises(ValueError):
            self.storage.remove_route("t_0000000000000000", A1, A2)

    def test_fetch_marks_only_its_tenant(self):
        self.a.send(lines(env(1, A1, A2)), A1, T0)
        self.b.send(lines(env(1, A1, A2)), A1, T0)
        self.a.inbox(A2, 50, 0, T0)
        self.assertEqual(self.a.status([msg_id(1)], A1)["statuses"][0]["state"], "fetched")
        self.assertEqual(self.b.status([msg_id(1)], A1)["statuses"][0]["state"], "stored")

    def test_answer_ack_closes_the_question_in_its_tenant_only(self):
        for view in (self.a, self.b):
            view.send(lines(env(1, A1, A2, kind="question")), A1, T0)
        self.b.send(lines(env(2, A2, A1, answers=msg_id(1))), A2, T0)
        self.b.ack([{"id": msg_id(2), "result": "accepted", "event_id": "event-r"}], A1, T0)
        self.assertEqual((self.q_states(self.ta), self.q_states(self.tb)), (["open"], ["answered"]))

    def test_question_purge_ignores_the_other_tenants_envelopes(self):
        """A done question's envelope purged in A is gone even if B holds an envelope with the same id."""
        self.a.send(lines(env(1, A1, A2, kind="question")), A1, T0)
        self.b.send(lines(env(1, A1, A2)), A1, T0)
        self.a.ack([{"id": msg_id(1), "result": "accepted", "event_id": "event-q"}], A2, T0)
        later = T0 + timedelta(days=31)
        self.storage.set_retention(self.ta, 30)
        self.storage.set_retention(self.tb, 30)
        self.assertEqual(self.storage.tenant(self.ta).sweep(later, purge=True)["purged"], 1)   # the operator purges
        self.assertEqual(self.q_states(self.ta), [])

    def test_unknown_tenant_view_is_refused(self):
        for storage in (self.storage, self.views):
            with self.assertRaises(LookupError):
                storage.tenant("t_0000000000000000")
            with self.assertRaises(ValueError):
                storage.tenant("t_x")


class TwoTenantsTest(TwoTenantsCases, Dir):
    """The two-tenant cases on the single-file SQLite backend."""

    def setUp(self):
        Dir.setUp(self)
        self.storage = self.views = self.open()
        self.two_tenants()

    def q_states(self, tenant_id):
        return [r[0] for r in self.storage.conn.execute(
            "SELECT state FROM questions WHERE tenant_id = ? ORDER BY envelope_id", (tenant_id,))]

    def test_deleted_bodies_leave_the_wal_while_another_connection_is_open(self):
        held = self.open()
        held.conn.execute("SELECT 1").fetchone()
        self.a.send(lines(env(1, A1, A2, body="DELETE-CANARY-WAL")), A1, T0)
        with open(held.path + "-wal", "rb") as fh:
            self.assertIn(b"DELETE-CANARY-WAL", fh.read())
        self.storage.delete_tenant(self.ta)
        for path in (held.path, held.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(b"DELETE-CANARY-WAL", fh.read(), path)


if __name__ == "__main__":
    unittest.main()
