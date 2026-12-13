"""P0 r1 S2: the Postgres backend on a throwaway private cluster (tests/pgcluster.py; RELAY_TEST_PG_BIN).

Versioned migrations run by the owner only; the two roles (relay_app has no DELETE anywhere and cannot read a
partition directly); Row Level Security per tenant table; month partitions and the DEFAULT one; the same-id send
race between copies; the two-tenant cases of test_storage_contract.py; and one scripted session whose results must
be the same on SQLite and on Postgres."""
import json
import os
import re
import shutil
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from relay.storage import SchemaError, Storage, TenantView
from relay.storage import postgres as backend
from relay.storage import sqlite as sqlite_backend

from tests.helpers import A1, A2, A3, T0, env, msg_id, q_id
from tests.pgcluster import PgDatabase
from tests.test_storage_contract import TwoTenantsCases, lines


class InterfaceTest(unittest.TestCase):
    def test_postgres_backend_implements_every_interface_method(self):
        for base, impl in ((Storage, backend.PostgresStorage), (TenantView, backend.PostgresTenant)):
            for name, obj in vars(base).items():
                if callable(obj) and not name.startswith("_"):
                    self.assertIsNot(getattr(impl, name), obj, "%s.%s" % (impl.__name__, name))

    def test_without_the_driver_opening_says_what_to_install(self):
        with mock.patch.object(backend, "psycopg", None), self.assertRaises(RuntimeError) as cm:
            backend.PostgresStorage("host=/nonexistent dbname=relay")
        self.assertIn("requirements-postgres.txt", str(cm.exception))

    def test_requirements_pin_the_driver_with_hashes(self):
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "requirements-postgres.txt")
        with open(path) as fh:
            text = fh.read()
        entries = [e for e in re.split(r"\n(?=\S)", text) if e.strip() and not e.startswith("#")]
        pins = {}
        for entry in entries:
            m = re.match(r"([A-Za-z0-9_.-]+)==([0-9.]+)", entry)
            self.assertIsNotNone(m, entry)
            self.assertRegex(entry, r"--hash=sha256:[0-9a-f]{64}", entry)
            pins[m.group(1)] = m.group(2)
        self.assertEqual(sorted(pins), ["psycopg", "psycopg-binary", "typing-extensions"])
        self.assertEqual(pins["psycopg"], pins["psycopg-binary"])
        if backend.psycopg is not None:
            self.assertEqual(pins["psycopg"], backend.psycopg.__version__)

    def test_month_helpers(self):
        dec = datetime(2026, 12, 31, 23, 59, tzinfo=timezone.utc)
        self.assertEqual(backend.month_start(dec), datetime(2026, 12, 1, tzinfo=timezone.utc))
        self.assertEqual(backend.next_month(backend.month_start(dec)), datetime(2027, 1, 1, tzinfo=timezone.utc))
        self.assertEqual(backend.next_month(datetime(2027, 1, 1, tzinfo=timezone.utc)),
                         datetime(2027, 2, 1, tzinfo=timezone.utc))
        # a time just after midnight UTC on the 1st, written in a zone west of UTC, is in the new month
        west = timezone(timedelta(hours=-5))
        self.assertEqual(backend.month_start(datetime(2026, 12, 31, 19, 30, tzinfo=west)),
                         datetime(2027, 1, 1, tzinfo=timezone.utc))
        self.assertEqual(backend.partition_name(datetime(2027, 3, 1, tzinfo=timezone.utc)), "messages_2027_03")


class MigrationTest(PgDatabase):
    migrate = False

    def rows(self):
        return self.admin().execute("SELECT version, name, sha256 FROM relay.schema_migrations "
                                    "ORDER BY version").fetchall()

    def test_owner_migrates_a_fresh_database_and_records_each_hash(self):
        owner = self.owner(migrating=True)
        self.assertEqual(owner.migrate(now=T0), [v for v, _n, _s in backend.MIGRATIONS])
        self.assertEqual(self.rows(), [(v, n, sqlite_backend.migration_sha(s)) for v, n, s in backend.MIGRATIONS])
        self.assertEqual(owner.schema_version(), len(backend.MIGRATIONS))
        self.assertEqual(owner.migrate(now=T0), [])
        self.assertEqual(self.app().schema_version(), len(backend.MIGRATIONS))

    def test_opening_never_migrates_and_refuses_a_database_that_is_behind(self):
        for open_ in (self.owner, self.app):
            with self.assertRaises(SchemaError) as cm:
                open_()
            self.assertIn("relay migrate", str(cm.exception))
        self.assertIsNone(self.admin().execute("SELECT to_regclass('relay.tenants')").fetchone()[0])

    def test_only_the_owner_migrates_or_makes_partitions(self):
        app = self.app(migrating=True)
        with self.assertRaises(SchemaError):
            app.migrate()
        self.assertIsNone(self.admin().execute("SELECT to_regclass('relay.schema_migrations')").fetchone()[0])
        self.owner(migrating=True).migrate(now=T0)
        with self.assertRaises(SchemaError):
            self.app().ensure_partitions(T0 + timedelta(days=400))
        self.assertNotIn("messages_2028_01", self.owner().partitions())

    def test_a_later_migration_is_applied_once_and_target_stops_before_it(self):
        self.owner(migrating=True).migrate(now=T0)
        extra = (len(backend.MIGRATIONS) + 1, "probe column", ("ALTER TABLE tenants ADD COLUMN probe text",))

        class Later(backend.PostgresStorage):
            migrations = backend.MIGRATIONS + (extra,)
        later = Later(self.owner_dsn, migrating=True)
        self.addCleanup(later.close)
        with self.assertRaises(SchemaError):
            Later(self.owner_dsn)          # behind for this code
        self.assertEqual(later.migrate(target=extra[0] - 1), [])
        self.assertEqual(later.migrate(), [extra[0]])
        self.assertEqual(later.migrate(), [])
        cols = [r[0] for r in self.admin().execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'relay' "
            "AND table_name = 'tenants'")]
        self.assertIn("probe", cols)
        with self.assertRaises(SchemaError):
            self.owner()                   # the older code meets a newer database

    def test_a_failing_migration_leaves_no_trace(self):
        self.owner(migrating=True).migrate(now=T0)
        bad = (len(backend.MIGRATIONS) + 1, "half", ("ALTER TABLE tenants ADD COLUMN half text", "NOT SQL"))

        class Broken(backend.PostgresStorage):
            migrations = backend.MIGRATIONS + (bad,)
        broken = Broken(self.owner_dsn, migrating=True)
        self.addCleanup(broken.close)
        with self.assertRaises(backend.psycopg.Error):
            broken.migrate()
        cols = [r[0] for r in self.admin().execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'relay' "
            "AND table_name = 'tenants'")]
        self.assertNotIn("half", cols)
        self.assertEqual(self.owner().schema_version(), len(backend.MIGRATIONS))

    def test_a_refused_open_closes_its_connection(self):
        closed = []
        real = backend.PostgresStorage.close
        with mock.patch.object(backend.PostgresStorage, "close", lambda s: (closed.append(s), real(s))):
            with self.assertRaises(SchemaError):
                backend.PostgresStorage(self.app_dsn)
        self.assertEqual(len(closed), 1)
        self.assertIsNone(getattr(closed[0]._local, "conn", None))

    def test_newer_or_changed_database_is_refused(self):
        self.owner(migrating=True).migrate(now=T0)
        admin = self.admin()
        admin.execute("INSERT INTO relay.schema_migrations VALUES (99, 'from a newer relay', 'x', now())")
        for open_ in (self.owner, self.app):
            with self.assertRaises(SchemaError):
                open_(migrating=True)
        admin.execute("DELETE FROM relay.schema_migrations WHERE version = 99")
        admin.execute("UPDATE relay.schema_migrations SET sha256 = 'edited' WHERE version = 1")
        with self.assertRaises(SchemaError):
            self.owner(migrating=True)

    def test_owners_migrating_at_once_apply_each_migration_once(self):
        storages = [backend.PostgresStorage(self.owner_dsn, migrating=True) for _ in range(4)]
        for s in storages:
            self.addCleanup(s.close)
        barrier = threading.Barrier(len(storages))
        results, errors = [], []

        def run(storage):
            try:
                barrier.wait()
                results.append(storage.migrate(now=T0))
                storage.close()
            except Exception as exc:   # reported below
                errors.append(exc)
        threads = [threading.Thread(target=run, args=(s,)) for s in storages]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        # Each migration is its own transaction under the lock, so owners may split the list between them
        # (one run saw [[], [], [1], [2]]); what must hold is that every migration is applied exactly once.
        self.assertEqual(sorted(v for done in results for v in done), [v for v, _n, _s in backend.MIGRATIONS])
        self.assertEqual(len(self.rows()), len(backend.MIGRATIONS))

    def test_an_owner_that_migrates_between_another_owners_migrations_applies_only_the_rest(self):
        first, second = (backend.PostgresStorage(self.owner_dsn, migrating=True) for _ in range(2))
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        all_versions = [v for v, _n, _s in backend.MIGRATIONS]
        self.assertGreater(len(all_versions), 1)
        seconds = []

        real_transaction = first.conn.transaction
        opened = []

        def transaction(*args, **kwargs):
            # migrate opens one transaction for the bookkeeping table, then one per migration. Before the first
            # owner opens the one for migration 2 (migration 1 committed, lock free), the second owner migrates.
            opened.append(1)
            if len(opened) == 3:
                seconds.append(second.migrate(now=T0))
            return real_transaction(*args, **kwargs)
        with mock.patch.object(first.conn, "transaction", side_effect=transaction):
            firsts = first.migrate(now=T0)
        self.assertEqual(firsts, all_versions[:1])
        self.assertEqual(seconds, [all_versions[1:]])
        self.assertEqual(len(self.rows()), len(all_versions))


class RolesTest(PgDatabase):
    """P1-P3 and Q9: what relay_app may do."""

    def setUp(self):
        PgDatabase.setUp(self)
        self.owner_s = self.owner()
        self.ta = self.owner_s.add_tenant("Alpha")
        self.tb = self.owner_s.add_tenant("Beta")
        for t in (self.ta, self.tb):
            self.owner_s.add_route(t, A1, A2, both=True)
        self.app_s = self.app()
        self.a = self.app_s.tenant(self.ta)
        self.a.send(lines(env(1, A1, A2, kind="question")), A1, T0)
        self.a.send(lines(env(2, A1, A2)), A1, T0 + timedelta(days=40))   # another month's partition
        self.a.send(lines(env(2, A1, A2, body="other")), A1, T0)          # a counter row (id_conflict)
        self.a.ack([{"id": msg_id(9), "result": "accepted", "event_id": "event-0"}], A2, T0)
        self.a.inbox(A2, 50, 0, T0)

    def tables(self):
        """Every table in the schema relay, partitions included."""
        return [r[0] for r in self.admin().execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'relay' AND c.relkind IN ('r', 'p') ORDER BY 1")]

    def test_app_has_no_delete_or_truncate_on_any_table(self):
        tables = self.tables()
        self.assertIn("messages_default", tables)
        self.assertIn("messages_2027_01", tables)
        conn = self.app_s.conn
        for table in tables:
            for right in ("DELETE", "TRUNCATE"):
                self.assertFalse(conn.execute("SELECT has_table_privilege('relay.' || %s, %s)",
                                              (table, right)).fetchone()[0], (table, right))
        with self.assertRaises(backend.psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM messages")

    def test_app_rights_are_the_listed_ones(self):
        conn = self.app_s.conn

        def has(table, right):
            return conn.execute("SELECT has_table_privilege('relay.' || %s, %s)", (table, right)).fetchone()[0]
        for table in ("message_ids", "messages", "questions", "counters"):
            self.assertEqual([has(table, r) for r in ("SELECT", "INSERT", "UPDATE")], [True] * 3, table)
        self.assertEqual([has("pennant", r) for r in ("SELECT", "INSERT", "UPDATE")], [True, True, False])
        for col in ("body", "state", "employee", "item", "tenant_id", "digest", "direction", "seq"):
            self.assertEqual(conn.execute("SELECT has_column_privilege('relay.pennant', %s, 'UPDATE')",
                                          (col,)).fetchone()[0], col in ("body", "state"), col)
        for table in ("tenants", "tokens", "routes", "schema_migrations"):
            self.assertEqual([has(table, r) for r in ("SELECT", "INSERT", "UPDATE")], [True, False, False], table)
        self.assertTrue(conn.execute("SELECT has_column_privilege('relay.tokens', 'last_used_at', 'UPDATE')")
                        .fetchone()[0])
        self.assertFalse(conn.execute("SELECT has_column_privilege('relay.tokens', 'revoked_at', 'UPDATE')")
                         .fetchone()[0])
        self.assertFalse(conn.execute("SELECT has_schema_privilege('relay', 'CREATE')").fetchone()[0])

    def test_app_cannot_read_a_partition_directly(self):
        for part in ("messages_default", "messages_2026_12"):
            with self.assertRaises(backend.psycopg.errors.InsufficientPrivilege):
                self.app_s.conn.execute("SELECT count(*) FROM %s" % part)

    def test_rls_hides_other_tenants_rows_in_every_tenant_table(self):
        conn = self.app_s.conn
        self.a.pennant().put("out", A1, "x", "hello")
        for table in backend.RLS_TABLES + ("pennant",):
            with conn.transaction():
                conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.ta,))
                mine = conn.execute("SELECT count(*) FROM %s WHERE tenant_id = %%s" % table, (self.ta,)).fetchone()[0]
            with conn.transaction():
                conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.tb,))
                theirs = conn.execute("SELECT count(*) FROM %s WHERE tenant_id = %%s" % table,
                                      (self.ta,)).fetchone()[0]
            unset = conn.execute("SELECT count(*) FROM %s" % table).fetchone()[0]
            self.assertGreater(mine, 0, table)
            self.assertEqual((theirs, unset), (0, 0), table)

    def test_rls_refuses_writing_another_tenants_rows(self):
        conn = self.app_s.conn
        with self.assertRaises(backend.psycopg.errors.InsufficientPrivilege):
            with conn.transaction():
                conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.tb,))
                conn.execute("INSERT INTO counters (tenant_id, employee, name, n) VALUES (%s, %s, 'x', 1)",
                             (self.ta, A1))
        with conn.transaction():
            conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.tb,))
            moved = conn.execute("UPDATE messages SET state = 'expired' WHERE tenant_id = %s", (self.ta,)).rowcount
        self.assertEqual(moved, 0)
        self.assertEqual(self.a.status([msg_id(1)], A1)["statuses"][0]["state"], "fetched")

    def test_app_sweep_expires_but_only_the_owner_purges(self):
        self.a.ack([{"id": msg_id(1), "result": "accepted", "event_id": "event-1"}], A2, T0)
        later = T0 + timedelta(days=31)
        self.owner_s.set_retention(self.ta, 30)
        self.assertEqual(self.a.sweep(later), {"expired": 0, "purged": 0})
        with self.assertRaises(PermissionError):
            self.a.sweep(later, purge=True)
        self.assertEqual(self.a.status([msg_id(1)], A1)["statuses"][0]["state"], "acked")
        self.assertEqual(self.owner_s.tenant(self.ta).sweep(later, purge=True), {"expired": 0, "purged": 1})
        self.assertEqual(self.a.status([msg_id(1)], A1)["statuses"][0]["state"], "unknown")
        # the purge also frees the id, as on SQLite where the row was the id
        self.assertEqual(self.a.send(lines(env(1, A1, A2, body="again")), A1, later)["results"][0]["result"],
                         "accepted")

    def test_app_expires_old_mail_and_keeps_the_body(self):
        res = self.a.sweep(T0 + timedelta(days=7, seconds=1))
        self.assertEqual(res["expired"], 1)
        body = self.admin().execute("SELECT body FROM relay.messages WHERE tenant_id = %s AND id = %s",
                                    (self.ta, msg_id(1))).fetchone()[0]
        self.assertIsNotNone(body)                       # S3 (Q3): kept under the tenant's retention

    def test_token_path_through_the_app_login(self):
        token = self.owner_s.issue_token(self.ta, "relay", A1, host="mac-1")
        info = self.app_s.lookup(token)
        self.assertEqual((info["tenant_id"], info["label"], info["host"]), (self.ta, A1, "mac-1"))
        self.app_s.touch(info["token_id"], T0)
        self.assertEqual(self.owner_s.tokens(self.ta)[0]["last_used_at"], "2026-12-03T12:00:00.000000Z")
        self.owner_s.disable_tenant(self.ta)
        self.assertIsNone(self.app_s.lookup(token))
        token_b = self.owner_s.issue_token(self.tb, "relay", A1, host="mac-1")
        self.owner_s.revoke_token(token_b)
        self.assertIsNone(self.app_s.lookup(token_b))
        self.assertIsNone(self.app_s.lookup("rly_relay_unknown"))
        self.assertEqual([t["disabled_at"] is not None for t in self.owner_s.tenants()], [True, False])

    def test_repr_never_shows_the_connection_string(self):
        self.assertNotIn("relay_app", repr(self.app_s))
        self.assertNotIn("host=", repr(self.app_s))

    def test_delete_tenant_removes_its_rows_from_every_table(self):
        self.owner_s.issue_token(self.ta, "relay", A1, host="mac-1")
        self.owner_s.delete_tenant(self.ta)
        admin = self.admin()
        for table in backend.TENANT_TABLES + ("tokens",):
            self.assertEqual(admin.execute("SELECT count(*) FROM relay.%s WHERE tenant_id = %%s" % table,
                                           (self.ta,)).fetchone()[0], 0, table)
        self.assertEqual([t["id"] for t in self.owner_s.tenants()], [self.tb])
        with self.assertRaises(ValueError):
            self.owner_s.delete_tenant(self.ta)
        with self.assertRaises(ValueError):
            self.owner_s.delete_tenant("t_x")


class PartitionTest(PgDatabase):
    migrate = False

    def setUp(self):
        PgDatabase.setUp(self)
        self.owner_s = self.owner(migrating=True)
        self.owner_s.migrate(now=T0)
        self.t = self.owner_s.add_tenant("Alpha")
        self.owner_s.add_route(self.t, A1, A2, both=True)
        self.view = self.app().tenant(self.t)

    def where(self, n):
        return self.admin().execute("SELECT tableoid::regclass::text, seq FROM relay.messages WHERE id = %s",
                                    (msg_id(n),)).fetchone()

    def test_migrate_makes_this_month_and_three_more_and_is_idempotent(self):
        self.assertEqual(self.owner_s.partitions(), ["messages_2026_12", "messages_2027_01", "messages_2027_02",
                                                     "messages_2027_03"])
        self.assertEqual(self.owner_s.ensure_partitions(T0), [])
        self.assertEqual(self.owner_s.ensure_partitions(T0 + timedelta(days=31)), ["messages_2027_04"])

    def test_rows_go_to_their_month_or_to_default(self):
        self.view.send(lines(env(1, A1, A2)), A1, T0)
        self.view.send(lines(env(2, A1, A2)), A1, T0 + timedelta(days=60))
        self.view.send(lines(env(3, A1, A2)), A1, T0 + timedelta(days=200))
        self.assertEqual([self.where(n)[0] for n in (1, 2, 3)],
                         ["relay.messages_2026_12", "relay.messages_2027_02", "relay.messages_default"])

    def test_a_new_month_takes_its_rows_out_of_default_and_keeps_them_whole(self):
        later = datetime(2027, 6, 15, tzinfo=timezone.utc)
        self.view.send(lines(env(1, A1, A2)), A1, T0)
        self.view.send(lines(env(2, A1, A2, body="june")), A1, later)
        self.view.send(lines(env(3, A1, A2)), A1, datetime(2027, 8, 2, tzinfo=timezone.utc))
        seq2 = self.where(2)[1]
        self.assertIn("messages_2027_06", self.owner_s.ensure_partitions(later))
        self.assertEqual(self.where(2), ("relay.messages_2027_06", seq2))
        self.assertEqual(self.where(3)[0], "relay.messages_2027_08")   # its month was made in the same call
        got = self.view.inbox(A2, 50, 0, later)["envelopes"]
        self.assertEqual([e["id"] for e in got], [msg_id(1), msg_id(2), msg_id(3)])
        self.assertEqual(got[1]["body"], "june")
        self.assertEqual(self.view.send(lines(env(2, A1, A2, body="june")), A1, later)["results"][0]["result"],
                         "duplicate")
        self.view.send(lines(env(4, A1, A2)), A1, later)
        self.assertEqual(self.where(4)[0], "relay.messages_2027_06")
        self.assertGreater(self.where(4)[1], self.where(3)[1])
        self.assertEqual(self.admin().execute("SELECT count(*) FROM relay.messages_default").fetchone()[0], 0)

    def test_seq_follows_arrival_across_months(self):
        self.view.send(lines(env(1, A1, A2)), A1, T0 + timedelta(days=60))
        self.view.send(lines(env(2, A1, A2)), A1, T0)
        self.view.send(lines(env(3, A1, A2)), A1, T0 + timedelta(days=30))
        page = self.view.inbox(A2, 2, 0, T0)
        self.assertEqual([e["id"] for e in page["envelopes"]], [msg_id(1), msg_id(2)])
        rest = self.view.inbox(A2, 2, int(page["next_page"][1:]), T0)
        self.assertEqual([e["id"] for e in rest["envelopes"]], [msg_id(3)])


class BodyTest(PgDatabase):
    def setUp(self):
        PgDatabase.setUp(self)
        owner = self.owner()
        self.t = owner.add_tenant("Alpha")
        owner.add_route(self.t, A1, A2, both=True)
        self.view = self.app().tenant(self.t)

    def test_body_is_stored_as_bytes_with_its_encoding(self):
        text = "café ☃ \U0001F600"
        self.view.send(lines(env(1, A1, A2, body=text)), A1, T0)
        body, encoding = self.admin().execute("SELECT body, body_encoding FROM relay.messages").fetchone()
        self.assertEqual((bytes(body), encoding), (text.encode("utf-8"), "utf8-v1"))
        self.assertEqual(self.view.inbox(A2, 50, 0, T0)["envelopes"][0]["body"], text)

    def test_body_limit_counts_utf8_bytes(self):
        res = self.view.send(lines(env(1, A1, A2, body="é" * (32 * 1024 + 1))), A1, T0)
        self.assertEqual(res["results"][0]["error"], "body_too_large")
        res = self.view.send(lines(env(2, A1, A2, body="é" * (32 * 1024))), A1, T0)
        self.assertEqual(res["results"][0]["result"], "accepted")

    def test_unknown_body_encoding_is_refused_not_misread(self):
        self.view.send(lines(env(1, A1, A2, body="x")), A1, T0)
        self.admin().execute("UPDATE relay.messages SET body_encoding = 'e2e-v1'")
        with self.assertRaises(SchemaError):
            self.view.inbox(A2, 50, 0, T0)
        self.assertEqual(self.view.status([msg_id(1)], A1)["statuses"][0]["state"], "stored")


class SendRaceTest(PgDatabase):
    """Two copies sending the same message id at once: one message, and the other send is a duplicate or a
    conflict, never an error."""

    def setUp(self):
        PgDatabase.setUp(self)
        owner = self.owner()
        self.t = owner.add_tenant("Alpha")
        owner.add_route(self.t, A1, A2, both=True)
        self.view = self.app().tenant(self.t)

    def race(self, first_body, second_body):
        """The first copy claims the id and holds its transaction open while the second one sends."""
        other = self.app()
        conn = other.conn
        tx = conn.transaction()
        tx.__enter__()
        conn.execute("SELECT set_config('relay.tenant', %s, true)", (self.t,))
        res = other.tenant(self.t)._send_one(conn, env(1, A1, A2, body=first_body), A1, T0, 1000)
        self.assertEqual(res["result"], "accepted")
        out = []
        def second():
            out.append(self.view.send(lines(env(1, A1, A2, body=second_body)), A1, T0))
            self.view.storage.close()      # this thread's connection
        thread = threading.Thread(target=second)
        thread.start()
        time.sleep(0.3)
        waited = thread.is_alive()
        tx.__exit__(None, None, None)
        thread.join(10)
        self.assertTrue(waited, "the second send did not wait for the first claim")
        rows = self.admin().execute("SELECT count(*) FROM relay.messages").fetchone()[0]
        return out[0]["results"][0], rows

    def test_same_payload_is_a_duplicate(self):
        res, rows = self.race("same", "same")
        self.assertEqual((res["result"], rows), ("duplicate", 1))

    def test_other_payload_is_a_conflict_and_counted(self):
        res, rows = self.race("first", "second")
        self.assertEqual((res.get("error"), rows), ("id_conflict", 1))
        self.assertEqual(self.view.counter(A1, "id_conflict"), 1)


class PostgresTwoTenantsTest(TwoTenantsCases, PgDatabase):
    """The two-tenant cases of test_storage_contract.py; the views use the relay_app login, as the relay copies do."""

    def setUp(self):
        PgDatabase.setUp(self)
        self.storage = self.owner()
        self.views = self.app()
        self.two_tenants()

    def q_states(self, tenant_id):
        return [r[0] for r in self.admin().execute(
            "SELECT state FROM relay.questions WHERE tenant_id = %s ORDER BY envelope_id", (tenant_id,))]


class PostgresOwnerTwoTenantsTest(PostgresTwoTenantsTest):
    """The same cases with views on the owner login, which Row Level Security does not hold (the table owner
    bypasses it): here only each query's own tenant_id filter keeps the tenants apart, so a filter lost from a query
    fails here even though RLS would cover it for relay_app."""

    def setUp(self):
        PgDatabase.setUp(self)
        self.storage = self.views = self.owner()
        self.two_tenants()


class SameOnBothTest(PgDatabase):
    """One scripted session (questions, answers, hops, duplicates, conflicts, rejects, paging, acks of every kind,
    expiry, purge, export) gives the same results on SQLite and on Postgres."""

    def session(self, operator, views):
        t = operator.add_tenant("Alpha")
        operator.add_route(t, A1, A2, both=True)
        operator.add_route(t, A1, A3)
        v = views.tenant(t)
        out = []
        say = out.append
        say(v.send(lines(env(1, A1, A2, kind="question"), env(2, A1, A2, body="b2"), env(3, A1, A3)), A1, T0))
        say(v.send(lines(env(2, A1, A2, body="b2"), env(2, A1, A2, body="other"), env(4, A3, A1)) + ["{bad"], A1, T0))
        say(v.send(lines(env(5, A2, A1, answers=msg_id(1)), env(6, A2, A1, answers=msg_id(77))), A2, T0))
        say(v.send(lines(env(7, A2, A1, kind="hop", hop={"question_id": q_id(1), "hop": "with-person",
                                                         "person": "david", "since": "2026-12-03T11:00:00.000000Z",
                                                         "via": q_id(70)})), A2, T0))
        say(v.send(lines(env(11, A3, A2)), A3, T0))
        say(v.send(lines(env(8, A1, A2, body="x" * (64 * 1024 + 1))), A1, T0))
        say(v.send(lines(env(9, A1, A2), env(10, A1, A2)), A1, T0, mailbox_cap=3))
        say(v.inbox(A2, 2, 0, T0))
        say(v.inbox(A2, 50, 0, T0))
        say(v.inbox(A1, 50, 0, T0))
        say(v.ack([{"id": msg_id(5), "result": "accepted", "event_id": "event-5", "plain": True},
                   {"id": msg_id(7), "result": "accepted"},
                   {"id": msg_id(6), "result": "rejected", "error": "nope", "late_reply": True},
                   {"id": msg_id(2), "result": "accepted", "event_id": "event-2"},
                   {"id": msg_id(99), "result": "accepted", "event_id": "event-99"},
                   {"id": msg_id(2), "result": "duplicate", "event_id": "event-2"},
                   {"bad": 1}], A1, T0))
        say(v.ack([{"id": msg_id(2), "result": "accepted", "event_id": "event-2"}], A2, T0))
        say(v.status([msg_id(n) for n in range(1, 11)] + [msg_id(99)], A1))
        say(v.status([msg_id(5), msg_id(6)], A2))
        say([v.counter(A1, "id_conflict"), v.counter(A2, "id_conflict")])
        say(operator.tenant(t).sweep(T0 + timedelta(days=8)))
        say(v.status([msg_id(1), msg_id(3)], A1))
        say(operator.tenant(t).sweep(T0 + timedelta(days=39)))
        say(v.status([msg_id(n) for n in range(1, 8)], A1))
        say([dict(i, created_at=None) if i["type"] == "route" else i for i in operator.tenant(t).export_metadata()])
        say(operator.routes(t))
        return json.loads(json.dumps(out))

    def test_same_results(self):
        data = tempfile.mkdtemp(prefix="relay-both-")
        self.addCleanup(shutil.rmtree, data, True)
        lite = sqlite_backend.SqliteStorage(data)
        self.addCleanup(lite.close)
        on_sqlite = self.session(lite, lite)
        on_postgres = self.session(self.owner(), self.app())
        self.assertEqual(len(on_sqlite), len(on_postgres))
        for n, (a, b) in enumerate(zip(on_sqlite, on_postgres)):
            self.assertEqual(a, b, "step %d" % n)
        # the session really covered the states and paths it claims
        flat = json.dumps(on_postgres)
        for word in ("duplicate", "from_mismatch", "\"hop\": {", "id_conflict", "bad_json", "not_routed", "body_too_large", "mailbox_full",
                     "\"acked\"", "\"rejected\"", "\"expired\"", "\"invalid\"", "\"unknown\"", "next_page\": \"p"):
            self.assertIn(word, flat)


if __name__ == "__main__":
    unittest.main()
