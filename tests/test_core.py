"""R1 server core: send / inbox / ack / status, routes, caps, idempotency, expiry (P0-r3.1 §1-§2, §5 R1)."""
import json
import os
import stat
import unittest

from relay.app import make_app

from relay.storage.sqlite import SqliteStorage
from tests.helpers import A1, A2, A3, RelayCase, bearer, call, env, msg_id


class SendTest(RelayCase):
    def setUp(self):
        super(SendTest, self).setUp()
        self.t = self.tenant("Alpha")

    def test_accepted_message_reaches_only_the_recipient(self):
        res = self.send_ok(self.t[A1], [env(1, A1, A2, body="hi two", thread="th-1", level="background")])
        self.assertEqual(res["results"], [{"id": msg_id(1), "result": "accepted"}])
        got = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["id"], msg_id(1))
        self.assertEqual(got[0]["from"], A1)
        self.assertEqual(got[0]["body"], "hi two")
        self.assertEqual(got[0]["thread"], "th-1")
        self.assertEqual(got[0]["level"], "background")
        self.assertNotIn("answers", got[0])
        self.assertEqual(self.inbox(self.t[A1])["envelopes"], [])
        self.assertEqual(self.inbox(self.t[A3])["envelopes"], [])

    def test_from_must_equal_token_label(self):
        res = self.send_ok(self.t[A1], [env(1, A2, A1)])
        self.assertEqual(res["results"][0]["result"], "rejected")
        self.assertEqual(res["results"][0]["error"], "from_mismatch")
        self.assertEqual(self.inbox(self.t[A1])["envelopes"], [])

    def test_unrouted_pair_fails_closed(self):
        res = self.send_ok(self.t[A1], [env(1, A1, A3)])
        self.assertEqual((res["results"][0]["result"], res["results"][0]["error"]), ("rejected", "not_routed"))
        self.assertEqual(self.inbox(self.t[A3])["envelopes"], [])

    def test_human_address_refused(self):
        res = self.send_ok(self.t[A1], [env(1, A1, "david")])
        self.assertEqual(res["results"][0]["result"], "rejected")
        self.assertEqual(res["results"][0]["error"], "bad_address")

    def test_route_add_both_and_one_way(self):
        self.control.add_route(self.t["tenant"], A1, A3, both=True)
        self.assertEqual(self.send_ok(self.t[A1], [env(1, A1, A3)])["results"][0]["result"], "accepted")
        self.assertEqual(self.send_ok(self.t[A3], [env(2, A3, A1)])["results"][0]["result"], "accepted")
        self.control.remove_route(self.t["tenant"], A3, A1)
        res = self.send_ok(self.t[A3], [env(3, A3, A1)])
        self.assertEqual(res["results"][0]["error"], "not_routed")

    def test_same_id_same_payload_is_duplicate_and_stored_once(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        res = self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertEqual(res["results"], [{"id": msg_id(1), "result": "duplicate"}])
        self.assertEqual(len(self.inbox(self.t[A2])["envelopes"]), 1)

    def test_same_id_other_payload_is_id_conflict_and_counted(self):
        self.send_ok(self.t[A1], [env(1, A1, A2, body="one")])
        res = self.send_ok(self.t[A1], [env(1, A1, A2, body="two")])
        self.assertEqual((res["results"][0]["result"], res["results"][0]["error"]), ("rejected", "id_conflict"))
        got = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual([e["body"] for e in got], ["one"])
        store = self.open_store(self.t["tenant"])
        self.assertEqual(store.counter(A1, "id_conflict"), 1)

    def test_closed_schema(self):
        bad = [
            dict(env(1, A1, A2), extra="x"),
            dict(env(2, A1, A2), v=2),
            dict(env(3, A1, A2), id="msg-1"),
            dict(env(4, A1, A2), kind="file"),
            dict(env(5, A1, A2), level="loud"),
            dict(env(6, A1, A2), body=7),
            {k: v for k, v in env(7, A1, A2).items() if k != "body"},
            env(8, A1, A2, kind="question", question_id="nope"),
        ]
        res = self.send_ok(self.t[A1], bad)["results"]
        self.assertEqual([r["result"] for r in res], ["rejected"] * len(bad))
        self.assertEqual(res[3]["error"], "unsupported_kind")
        self.assertTrue(all(r["retry"] is False for r in res))
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])

    def test_bad_json_line_rejected_others_kept(self):
        raw = json.dumps(env(1, A1, A2)) + "\n{not json\n" + json.dumps(env(2, A1, A2)) + "\n"
        res = self.send(self.t[A1], None, raw=raw).json()["results"]
        self.assertEqual([r["result"] for r in res], ["accepted", "rejected", "accepted"])

    def test_body_cap(self):
        res = self.send_ok(self.t[A1], [env(1, A1, A2, body="x" * (64 * 1024 + 1))])
        self.assertEqual((res["results"][0]["result"], res["results"][0]["error"]), ("rejected", "body_too_large"))
        res = self.send_ok(self.t[A1], [env(2, A1, A2, body="x" * (64 * 1024))])
        self.assertEqual(res["results"][0]["result"], "accepted")

    def test_batch_caps(self):
        resp = self.send(self.t[A1], [env(n, A1, A2) for n in range(51)])
        self.assertEqual(resp.code, 413)
        big = [env(n, A1, A2, body="y" * 60000) for n in range(9)]
        self.assertEqual(self.send(self.t[A1], big).code, 413)
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])

    def test_mailbox_cap(self):
        self.app.mailbox_cap = 3
        res = self.send_ok(self.t[A1], [env(n, A1, A2) for n in range(4)])["results"]
        self.assertEqual([r["result"] for r in res], ["accepted"] * 3 + ["rejected"])
        self.assertEqual((res[3]["error"], res[3]["retry"]), ("mailbox_full", True))
        got = self.inbox(self.t[A2])["envelopes"]
        self.ack(self.t[A2], [{"id": got[0]["id"], "result": "accepted", "event_id": "event-1"}])
        res = self.send_ok(self.t[A1], [env(9, A1, A2)])["results"]
        self.assertEqual(res[0]["result"], "accepted")


class InboxAckStatusTest(RelayCase):
    def setUp(self):
        super(InboxAckStatusTest, self).setUp()
        self.t = self.tenant("Alpha")

    def purge(self):
        """S3: bodies leave only with the operator's purge, past the tenant's retention (one day here)."""
        self.control.set_retention(self.t["tenant"], 1)
        self.advance(days=2)
        store = self.open_store(self.t["tenant"])
        return store.sweep(self.now, purge=True)

    def test_ack_accepted_keeps_body_and_status_names_recipient_event(self):
        self.send_ok(self.t[A1], [env(1, A1, A2, body="secret-body")])
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "stored")
        self.inbox(self.t[A2])
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "fetched")
        res = self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-abc"}])
        self.assertEqual(res["results"], [{"id": msg_id(1), "result": "ok"}])
        st = self.status(self.t[A1], [msg_id(1)])["statuses"][0]
        self.assertEqual((st["state"], st["event_id"]), ("acked", "event-abc"))
        self.assertEqual(st["recipient"], A2)   # relay #9 L1: the sender's own envelope names who it went to
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])
        self.assertEqual(self.body_of(msg_id(1)), "secret-body")   # S3 (P0 r1 §3.2): kept under the retention
        self.assertEqual(self.purge()["purged"], 1)
        self.assertIsNone(self.body_of(msg_id(1)))
        if self.backend != "sqlite":
            return                                       # zeroing in the file: SQLite only (operating.md)
        store = self.open_store(self.t["tenant"])
        for path in (store.path, store.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(b"secret-body", fh.read(), path)

    def test_purged_body_leaves_the_wal_while_another_connection_is_open(self):
        """Under waitress another request may hold the tenant file open, so closing ours does not clear the WAL."""
        held = self.open_store(self.t["tenant"])
        held.conn.execute("SELECT 1").fetchone()
        self.send_ok(self.t[A1], [env(1, A1, A2, body="wal-secret-body")])
        with open(held.path + "-wal", "rb") as fh:
            self.assertIn(b"wal-secret-body", fh.read())
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-w"}])
        self.assertEqual(self.purge()["purged"], 1)
        for path in (held.path, held.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(b"wal-secret-body", fh.read(), path)

    def test_purged_body_is_zeroed_in_a_shared_page(self):
        """Bodies of neighbours stay on the same page; the acked one's bytes must not linger in its free space."""
        self.send_ok(self.t[A1], [env(n, A1, A2, body="keep-%d-" % n + "k" * 300) for n in (1, 3)] +
                     [env(2, A1, A2, body="gone-body-" + "g" * 300)])
        self.ack(self.t[A2], [{"id": msg_id(2), "result": "accepted", "event_id": "event-g"}])
        self.assertEqual(self.purge()["purged"], 1)
        store = self.open_store(self.t["tenant"])
        store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        for path in (store.path, store.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    data = fh.read()
                self.assertNotIn(b"gone-body-", data, path)
        with open(store.path, "rb") as fh:
            self.assertIn(b"keep-1-", fh.read())

    def test_purged_body_is_zeroed_in_its_overflow_pages(self):
        """A body larger than a page spills into overflow pages; freeing them must not leave its bytes behind.
        The canary sits mid-body so it lands in an overflow page, and the file is checkpointed before the ack so
        the body is in the main file, not only the WAL (Vesper's M27 probe, test_d)."""
        self.send_ok(self.t[A1], [env(1, A1, A2, body="z" * 9000 + "MID-CANARY" + "z" * 9000)])
        store = self.open_store(self.t["tenant"])
        store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        with open(store.path, "rb") as fh:
            self.assertIn(b"MID-CANARY", fh.read())
        store.close()
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-o"}])
        self.assertEqual(self.purge()["purged"], 1)
        store = self.open_store(self.t["tenant"])
        store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        for path in (store.path, store.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(b"MID-CANARY", fh.read(), path)

    def test_database_file_is_owner_only_whatever_the_umask(self):
        """The open mode, not the caller's umask, makes relay.sqlite3 0o600; umask 0 would otherwise give 0o644."""
        fresh = os.path.join(self.data_dir, "fresh")
        old = os.umask(0)
        try:
            control = SqliteStorage(fresh)
            control.add_tenant("Umask")
            control.close()
        finally:
            os.umask(old)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.join(fresh, "relay.sqlite3")).st_mode), 0o600)

    def test_purged_expired_body_leaves_the_wal_too(self):
        held = self.open_store(self.t["tenant"])
        held.conn.execute("SELECT 1").fetchone()
        self.send_ok(self.t[A1], [env(1, A1, A2, body="exp-secret-body")])
        self.advance(days=8)
        self.status(self.t[A1], [msg_id(1)])            # the request path expires it; the body stays (Q3)
        self.assertEqual(held.conn.execute("SELECT state, body FROM envelopes").fetchone(),
                         ("expired", "exp-secret-body"))
        self.assertEqual(self.purge()["purged"], 1)
        for path in (held.path, held.path + "-wal"):
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    self.assertNotIn(b"exp-secret-body", fh.read(), path)

    def test_ack_duplicate_is_acked_too(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "duplicate", "event_id": "event-old"}])
        st = self.status(self.t[A1], [msg_id(1)])["statuses"][0]
        self.assertEqual((st["state"], st["event_id"]), ("acked", "event-old"))

    def test_ack_rejected_records_error_and_keeps_body(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "rejected", "error": "wrong_recipient"}])
        st = self.status(self.t[A1], [msg_id(1)])["statuses"][0]
        self.assertEqual((st["state"], st["error"]), ("rejected", "wrong_recipient"))
        self.assertEqual(self.body_of(msg_id(1)), "hello")

    def test_only_the_recipient_can_ack(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        res = self.ack(self.t[A1], [{"id": msg_id(1), "result": "accepted", "event_id": "event-x"}])
        self.assertEqual(res["results"], [{"id": msg_id(1), "result": "unknown"}])
        res = self.ack(self.t[A3], [{"id": msg_id(1), "result": "accepted", "event_id": "event-x"}])
        self.assertEqual(res["results"][0]["result"], "unknown")
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "stored")

    def test_ack_schema(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        for item in ({"id": msg_id(1), "result": "maybe"}, {"id": msg_id(1), "result": "accepted"},
                     {"id": msg_id(1), "result": "accepted", "event_id": "event-1", "x": 1}):
            res = self.ack(self.t[A2], [item])
            self.assertEqual(res["results"][0]["result"], "invalid", item)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "stored")

    def test_status_only_for_own_sent_ids(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertEqual(self.status(self.t[A2], [msg_id(1)])["statuses"][0]["state"], "unknown")
        self.assertEqual(self.status(self.t[A1], [msg_id(7)])["statuses"][0]["state"], "unknown")
        self.assertNotIn("recipient", self.status(self.t[A2], [msg_id(1)])["statuses"][0])   # not A2's envelope

    def test_status_ids_capped(self):
        resp = call(self.app, "GET", "/v1/status", headers=bearer(self.t[A1]),
                    query="ids=" + ",".join(msg_id(n) for n in range(51)))
        self.assertEqual(resp.code, 400)

    def test_unacked_mail_is_listed_again_after_a_crash(self):
        """L1: fetching is never an ack. S3 (P0 r1 §3.1, §3.4): a pickup leases what it returns for 60 s; once the
        lease has run out the next poll lists the unacked envelopes again, oldest first."""
        self.send_ok(self.t[A1], [env(n, A1, A2) for n in range(3)])
        first = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual(len(first), 3)
        # client crashes between inbound and ack; within the lease nothing is handed out twice
        self.advance(seconds=59)
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])
        self.advance(seconds=1)
        again = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual([e["id"] for e in again], [e["id"] for e in first])
        self.ack(self.t[A2], [{"id": first[0]["id"], "result": "accepted", "event_id": "event-1"}])
        self.advance(seconds=60)
        self.assertEqual([e["id"] for e in self.inbox(self.t[A2])["envelopes"]], [msg_id(1), msg_id(2)])

    def test_inbox_paging_oldest_first(self):
        for n in range(5):
            self.send_ok(self.t[A1], [env(n, A1, A2)])
            self.advance(seconds=1)
        page1 = self.inbox(self.t[A2], "limit=2")
        self.assertEqual([e["id"] for e in page1["envelopes"]], [msg_id(0), msg_id(1)])
        page2 = self.inbox(self.t[A2], "limit=2&page=" + page1["next_page"])
        self.assertEqual([e["id"] for e in page2["envelopes"]], [msg_id(2), msg_id(3)])
        page3 = self.inbox(self.t[A2], "limit=2&page=" + page2["next_page"])
        self.assertEqual([e["id"] for e in page3["envelopes"]], [msg_id(4)])
        self.assertIsNone(page3["next_page"])
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A2]), query="limit=51")
        self.assertEqual(resp.code, 400)
        resp = call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A2]), query="page=garbage")
        self.assertEqual(resp.code, 400)


class ExpiryTest(RelayCase):
    def setUp(self):
        super(ExpiryTest, self).setUp()
        self.t = self.tenant("Alpha")

    def test_unfetched_mail_expires_after_7_days_and_body_is_kept(self):
        self.send_ok(self.t[A1], [env(1, A1, A2, body="old-body")])
        self.advance(days=7, seconds=-1)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "stored")
        self.advance(seconds=2)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "expired")
        self.assertEqual(self.inbox(self.t[A2])["envelopes"], [])
        # S3 (Q3): the undelivered body is part of the record and stays under the tenant's retention
        self.assertEqual(self.body_of(msg_id(1)), "old-body")
        res = self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-late"}])
        self.assertEqual(res["results"][0]["result"], "unknown")

    def test_fetched_but_unacked_also_expires(self):
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.inbox(self.t[A2])
        self.advance(days=7, seconds=1)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "expired")

    def test_requests_never_purge_only_the_operator_does_past_retention(self):
        """S3 (§6, Q9): the request path no longer purges after 30 days; `sweep --purge` deletes done mail once
        the tenant's retention has passed, and keeps it when none is set."""
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-1"}])
        self.advance(days=400)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "acked")
        store = self.open_store(self.t["tenant"])
        self.assertEqual(store.sweep(self.now, purge=True)["purged"], 0)
        self.control.set_retention(self.t["tenant"], 30)
        self.assertEqual(store.sweep(self.now, purge=True)["purged"], 1)
        self.assertEqual(self.status(self.t[A1], [msg_id(1)])["statuses"][0]["state"], "unknown")


class AuthTest(RelayCase):
    def setUp(self):
        super(AuthTest, self).setUp()
        self.t = self.tenant("Alpha")

    def test_missing_bad_revoked_token_and_disabled_tenant(self):
        self.assertEqual(call(self.app, "GET", "/v1/inbox").code, 401)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer("rly_relay_nope")).code, 401)
        self.control.revoke_token(self.t[A3])
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A3])).code, 401)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A2])).code, 200)
        self.control.disable_tenant(self.t["tenant"])
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A2])).code, 401)

    def test_second_host_token_revoked_alone(self):
        other = self.control.issue_token(self.t["tenant"], "relay", A2, host="laptop")
        self.send_ok(self.t[A1], [env(1, A1, A2)])
        self.assertEqual(len(self.inbox(other)["envelopes"]), 1)
        self.control.revoke_token(other)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(other)).code, 401)
        self.advance(seconds=60)                         # the revoked host's lease runs out
        self.assertEqual(len(self.inbox(self.t[A2])["envelopes"]), 1)

    def test_token_shape_and_only_hash_stored(self):
        token = self.t[A1]
        self.assertTrue(token.startswith("rly_relay_"), token)
        with open(self.control.path, "rb") as fh:
            self.assertNotIn(token.encode(), fh.read())

    def test_only_relay_tokens_and_employee_labels(self):
        with self.assertRaises(ValueError):
            self.control.issue_token(self.t["tenant"], "ingest", A1, host="h")
        with self.assertRaises(ValueError):
            self.control.issue_token(self.t["tenant"], "relay", "david", host="h")
        with self.assertRaises(ValueError):
            self.control.add_route(self.t["tenant"], A1, "david")

    def test_rate_limit(self):
        app = self.another_app(clock=lambda: self.now, rate_per_s=1.0, burst=2.0)
        codes = [call(app, "GET", "/v1/inbox", headers=bearer(self.t[A1])).code for _ in range(3)]
        self.assertEqual(codes, [200, 200, 429])
        # S3 (P0 r1 §4): the bucket is in the database, so a second copy on it sees the same token's level
        other = self.another_app(clock=lambda: self.now, rate_per_s=1.0, burst=2.0)
        self.assertEqual(call(other, "GET", "/v1/inbox", headers=bearer(self.t[A1])).code, 429)
        self.assertEqual(call(other, "GET", "/v1/inbox", headers=bearer(self.t[A2])).code, 200)

    def test_unknown_path_and_method(self):
        self.assertEqual(call(self.app, "GET", "/v1/nothing", headers=bearer(self.t[A1])).code, 404)
        self.assertEqual(call(self.app, "GET", "/v1/send", headers=bearer(self.t[A1])).code, 405)

    def test_last_used_is_touched(self):
        self.inbox(self.t[A1])
        used = [t["last_used_at"] for t in self.control.tokens(self.t["tenant"]) if t["label"] == A1]
        self.assertEqual(len(used), 1)
        self.assertIsNotNone(used[0])


if __name__ == "__main__":
    unittest.main()
