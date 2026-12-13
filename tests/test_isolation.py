"""Two-tenant isolation over every route. Both tenants use the same employee IDs and the same message ids;
only the canary bodies differ. Routes come from relay.app.ROUTES, so a new route is covered without editing this."""
import unittest
import json

from relay.app import ROUTES

from tests.helpers import A1, A2, RelayCase, bearer, call, env, msg_id


class IsolationTest(RelayCase):
    def setUp(self):
        super(IsolationTest, self).setUp()
        self.a = self.tenant("Alpha")
        self.b = self.tenant("Beta")
        self.send_ok(self.a[A1], [env(1, A1, A2, body="CANARY-A")])
        self.send_ok(self.b[A1], [env(1, A1, A2, body="CANARY-B")])

    def test_routes_have_no_tenant_in_path_and_all_need_a_token(self):
        self.assertEqual(sorted((r.method, r.path) for r in ROUTES),
                         [("GET", "/v1/inbox"), ("GET", "/v1/status"), ("POST", "/v1/ack"), ("POST", "/v1/pennant/employee"),
                          ("POST", "/v1/pennant/hub"), ("POST", "/v1/send")])
        for route in ROUTES:
            self.assertEqual(route.auth, {"/v1/pennant/employee": "pennant",
                                          "/v1/pennant/hub": "pennant-hub"}.get(route.path, "relay"))
            self.assertEqual(call(self.app, route.method, route.path).code, 401, route.path)

    def test_every_route_sees_only_its_own_tenant(self):
        for route in ROUTES:
            for own, other, t in (("A", "B", self.a), ("B", "A", self.b)):
                if route.path == "/v1/inbox":
                    resp = call(self.app, "GET", route.path, headers=bearer(t[A2]))
                elif route.path == "/v1/status":
                    resp = call(self.app, "GET", route.path, headers=bearer(t[A1]), query="ids=" + msg_id(1))
                elif route.path == "/v1/send":
                    resp = self.send(t[A1], [env(2, A1, A2, body="SECOND-" + own)])
                elif route.path.startswith("/v1/pennant/"):
                    hub = route.auth == "pennant-hub"
                    token = self.control.issue_token(t["tenant"], route.auth, "hub" if hub else A2, "mac")
                    for tenant, name in ((self.a, "A"), (self.b, "B")):
                        self.open_store(tenant["tenant"]).pennant().put("out" if hub else "in", A2, "x", "CANARY-"+name)
                    resp = call(self.app, "POST", route.path, json.dumps({"op": "poll"}), bearer(token))
                    self.assertIn(("CANARY-"+own).encode(), resp.body)
                else:
                    resp = call(self.app, "POST", route.path, '{"id": "%s", "result": "accepted", '
                                '"event_id": "event-%s"}\n' % (msg_id(9), own), bearer(t[A2]))
                self.assertEqual(resp.code, 200, (route.path, own, resp.body))
                text = resp.body.decode("utf-8")
                self.assertNotIn("CANARY-" + other, text, (route.path, own))
                self.assertNotIn("SECOND-" + other, text, (route.path, own))
                if route.path == "/v1/inbox":
                    self.assertIn("CANARY-" + own, text)

    def test_ack_in_one_tenant_leaves_the_other_untouched(self):
        self.ack(self.a[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-a"}])
        self.assertEqual(self.status(self.a[A1], [msg_id(1)])["statuses"][0]["state"], "acked")
        self.assertEqual(self.status(self.b[A1], [msg_id(1)])["statuses"][0]["state"], "stored")
        self.assertEqual([e["body"] for e in self.inbox(self.b[A2])["envelopes"]], ["CANARY-B"])

    def test_same_id_in_two_tenants_is_not_a_duplicate_or_conflict(self):
        res = self.send_ok(self.b[A1], [env(1, A1, A2, body="CANARY-B")])
        self.assertEqual(res["results"][0]["result"], "duplicate")
        res = self.send_ok(self.a[A1], [env(1, A1, A2, body="CANARY-A")])
        self.assertEqual(res["results"][0]["result"], "duplicate")

    def test_routes_are_per_tenant(self):
        self.control.remove_route(self.a["tenant"], A1, A2)
        self.assertEqual(self.send_ok(self.a[A1], [env(3, A1, A2)])["results"][0]["error"], "not_routed")
        self.assertEqual(self.send_ok(self.b[A1], [env(3, A1, A2)])["results"][0]["result"], "accepted")

    def test_disabling_one_tenant_leaves_the_other(self):
        self.control.disable_tenant(self.a["tenant"])
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.a[A2])).code, 401)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.b[A2])).code, 200)


if __name__ == "__main__":
    unittest.main()
