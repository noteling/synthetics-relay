"""Relay #8: every ^...$ pattern is checked with fullmatch. re.match with `$` accepts one trailing "\n", so an ID,
label, host, timestamp, error code or page cursor ending in a newline was taken as valid (server twin of the client
EMPLOYEE_RE fix in PR #7, Vesper's review)."""
import unittest

from relay.core import valid_ack
from relay.storage.sqlite import SqliteTenant

from tests.helpers import A1, A2, RelayCase, bearer, call, env, msg_id, q_id

NL = "\n"


class StrictIdsTest(RelayCase):
    def setUp(self):
        super(StrictIdsTest, self).setUp()
        self.t = self.tenant("Alpha")

    def error_of(self, envelope):
        res = self.send_ok(self.t[A1], [envelope])["results"][0]
        return res["result"], res.get("error")

    # -- send: envelope fields -------------------------------------------------------------------------------

    def test_to_with_a_trailing_newline_is_bad_address(self):
        self.assertEqual(self.error_of(env(1, A1, A2 + NL)), ("rejected", "bad_address"))
        self.assertEqual(self.error_of(env(2, A1, A2)), ("accepted", None))    # control: the same pair routes

    def test_id_question_id_and_sent_at_with_a_trailing_newline_are_refused(self):
        self.assertEqual(self.error_of(dict(env(1, A1, A2), id=msg_id(1) + NL)), ("rejected", "bad_id"))
        self.assertEqual(self.error_of(env(2, A1, A2, kind="question", question_id=q_id(2) + NL)),
                         ("rejected", "bad_question_id"))
        self.assertEqual(self.error_of(dict(env(3, A1, A2), sent_at="2026-12-03T11:59:00.000000Z" + NL)),
                         ("rejected", "bad_field"))

    def test_hop_ids_and_since_with_a_trailing_newline_are_bad_hop(self):
        good = {"question_id": q_id(9), "hop": "with-manager", "person": None,
                "since": "2026-12-03T12:00:00.000000Z", "via": q_id(11)}
        self.assertEqual(self.error_of(env(1, A1, A2, kind="hop", hop=dict(good))), ("accepted", None))
        for n, (key, value) in enumerate((("question_id", q_id(9) + NL), ("via", q_id(11) + NL),
                                          ("since", good["since"] + NL)), start=2):
            self.assertEqual(self.error_of(env(n, A1, A2, kind="hop", hop=dict(good, **{key: value}))),
                             ("rejected", "bad_hop"), key)

    # -- ack shape -------------------------------------------------------------------------------------------

    def test_ack_items_with_a_trailing_newline_are_invalid(self):
        self.assertTrue(valid_ack({"id": msg_id(1), "result": "accepted", "event_id": "event-abc"}))
        self.assertFalse(valid_ack({"id": msg_id(1) + NL, "result": "accepted", "event_id": "event-abc"}))
        self.assertFalse(valid_ack({"id": msg_id(1), "result": "accepted", "event_id": "event-abc" + NL}))
        self.assertTrue(valid_ack({"id": msg_id(1), "result": "rejected", "error": "invalid_state"}))
        self.assertFalse(valid_ack({"id": msg_id(1), "result": "rejected", "error": "invalid_state" + NL}))

    # -- query parameters ------------------------------------------------------------------------------------

    def test_status_ids_and_inbox_page_with_a_trailing_newline_are_400(self):
        self.assertEqual(call(self.app, "GET", "/v1/status", headers=bearer(self.t[A1]),
                              query="ids=" + msg_id(1)).code, 200)
        self.assertEqual(call(self.app, "GET", "/v1/status", headers=bearer(self.t[A1]),
                              query="ids=" + msg_id(1) + "%0A").code, 400)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A1]), query="page=p1").code, 200)
        self.assertEqual(call(self.app, "GET", "/v1/inbox", headers=bearer(self.t[A1]), query="page=p1%0A").code,
                         400)

    # -- operator input (tenancy.py) -------------------------------------------------------------------------

    def test_token_label_and_host_with_a_trailing_newline_are_refused(self):
        tid = self.t["tenant"]
        self.control.issue_token(tid, "relay", A1, host="h1")   # control
        with self.assertRaises(ValueError):
            self.control.issue_token(tid, "relay", A1 + NL, host="h1")
        with self.assertRaises(ValueError):
            self.control.issue_token(tid, "relay", A1, host="h1" + NL)

    def test_route_ends_with_a_trailing_newline_are_refused(self):
        with self.assertRaises(ValueError):
            self.control.add_route(self.t["tenant"], A1 + NL, A2)
        with self.assertRaises(ValueError):
            self.control.add_route(self.t["tenant"], A1, A2 + NL)

    def test_tenant_id_with_a_trailing_newline_is_refused(self):
        tid = self.t["tenant"]
        self.control.tenant(tid)                   # control
        with self.assertRaises(ValueError):
            self.control.tenant(tid + NL)
        if self.backend == "sqlite":
            SqliteTenant(self.data_dir, tid).close()
            with self.assertRaises(ValueError):
                SqliteTenant(self.data_dir, tid + NL)
        with self.assertRaisesRegex(ValueError, "bad tenant id"):
            self.control.delete_tenant(tid + NL)   # refused by the pattern, not by the lookup (mutant F14)


if __name__ == "__main__":
    unittest.main()
