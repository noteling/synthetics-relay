"""A2: each direction has one writer and one reader; no ambient mail grants."""
import json
import threading

from tests.helpers import A1, A2, RelayCase, bearer, call
from tests.test_cli import run

HUB = "/v1/pennant/hub"
EDGE = "/v1/pennant/employee"


class API(RelayCase):
    def setUp(self):
        super().setUp()
        self.mail = self.tenant("Alpha")
        self.t = self.mail["tenant"]
        self.h = self.control.issue_token(self.t, "pennant-hub", "hub", "mac")
        self.a, self.b = [self.control.issue_token(self.t, "pennant", e, "mac") for e in (A1, A2)]

    def req(self, token, op, code=200, **fields):
        res = call(self.app, "POST", HUB if token == self.h else EDGE,
                   json.dumps(dict(fields, op=op)), bearer(token))
        self.assertEqual(res.code, code, res.body)
        return res.json()

    def test_roles(self):
        self.assertEqual({t["kind"] for t in self.control.tokens(self.t)}, {"relay", "pennant", "pennant-hub"})
        for kind, label in (("pennant-hub", A1), ("pennant", "hub"), ("relay", "hub")):
            with self.assertRaises(ValueError):
                self.control.issue_token(self.t, kind, label, "mac")
        for path, wrong in ((EDGE, self.h), (HUB, self.a)):
            for token in (wrong, self.mail[A1]):
                self.assertEqual(call(self.app, "POST", path, headers=bearer(token)).code, 403)
        for token in (self.h, self.a):
            for path in ("/v1/inbox", "/v1/project", "/v1/company"):
                self.assertEqual(call(self.app, "GET", path, headers=bearer(token)).code, 403)
        self.control.revoke_token(self.a)
        self.req(self.a, "poll", 401)
        self.control.disable_tenant(self.t)
        self.req(self.h, "poll", 401)

    def test_in(self):
        key = dict(employee=A1, item="Ev_1")
        self.req(self.h, "put", body="one", **key)
        self.req(self.h, "put", 409, body="two", **key)
        self.assertEqual(self.req(self.b, "poll"), {"items": []})
        self.req(self.b, "finish", 409, item="Ev_1", result="delivered")
        self.req(self.b, "finish", 400, result="delivered", **key)
        self.assertEqual(self.req(self.a, "poll"), {"items": [dict(key, body="one")]})
        self.req(self.a, "finish", item="Ev_1", result="delivered")
        self.assertEqual(self.req(self.h, "status", **key), {"state": "delivered"})

    def test_out(self):
        key = dict(item="message-1", employee=A1)
        self.req(self.a, "put", 400, body="hello", **key)
        self.req(self.a, "put", item=key["item"], body="hello")
        self.assertEqual(self.req(self.h, "poll"), {"items": [dict(key, body="hello")]})
        self.req(self.a, "claim", 400, item=key["item"])
        self.req(self.h, "claim", **key)
        self.req(self.h, "claim", 409, **key)
        self.assertEqual(self.req(self.a, "status", item=key["item"]), {"state": "uncertain"})
        self.assertEqual(self.req(self.b, "status", item=key["item"]), {"state": None})
        self.req(self.h, "finish", result="rejected", **key)
        self.assertEqual(self.req(self.a, "put", item=key["item"], body="hello"), {"state": "rejected"})

    def test_capacity_and_racing_claim(self):
        self.app.mailbox_cap = 1
        copy = self.another_app(mailbox_cap=1)
        self.req(self.a, "put", item="one", body="hi")
        self.req(self.a, "put", item="one", body="hi")
        self.req(self.a, "put", 429, item="two", body="hi")
        self.req(self.b, "put", item="two", body="hi")
        self.req(self.h, "put", employee=A1, item="two", body="hi")
        barrier = threading.Barrier(2, timeout=5)
        results = []

        def claim(app):
            try:
                barrier.wait()
                res = call(app, "POST", HUB, json.dumps(dict(op="claim", employee=A1, item="one")), bearer(self.h))
                results.append((res.code, res.json().get("permit")))
            finally:
                app.close()

        threads = [threading.Thread(target=claim, args=(app,), daemon=True) for app in (self.app, copy)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
            self.assertFalse(thread.is_alive())
        self.assertEqual(sorted(results), [(200, True), (409, None)])
        self.req(self.a, "put", item="two", body="hi")

    def test_invalid(self):
        for body in ("[]", "{", '{"op":"poll","op":"poll"}', '{"op":"poll","tenant":"x"}'):
            self.assertEqual(call(self.app, "POST", EDGE, body, bearer(self.a)).code, 400)
        for bad in ("", None, [], "bad\n"):
            self.req(self.a, "put", 400, body="hi", item=bad)
        for bad in ("", None, [], "a\x00", "\ud800"):
            self.req(self.a, "put", 400, item="x", body=bad)
        self.req(self.a, "put", 413, item="x", body="x"*65537)
        self.req(self.h, "put", 400, item="x", body="x", employee=A1+"\n")
        self.req(self.a, "finish", 400, item="x", result="pending")


class PG(API):
    backend = "postgres"


class CLI(RelayCase):
    def test_listing(self):
        t = self.control.add_tenant("t")
        for kind, label in (("pennant", A1), ("pennant-hub", "hub")):
            token = run(self.data_dir, "token", "issue", t, kind, label, "--host", "mac").strip()
            listing = run(self.data_dir, "token", "list", t)
            self.assertNotIn(token, listing)
            self.assertIn("\t" + kind + "\n", listing)
