"""N2: a `kind: hop` envelope carries one structured notice, the one Synthetics' _queue_hop builds:
{question_id, hop, person, since, via}. The server checks its shape and size before storing it, so the asker's
adapter never receives an arbitrary object under `hop`."""
import unittest

from tests.helpers import A1, A2, RelayCase, env, msg_id, q_id

GOOD = {"question_id": q_id(1), "hop": "with-manager", "person": None,
        "since": "2026-12-03T21:40:00.123456Z", "via": q_id(2)}


def notice(**changes):
    out = dict(GOOD)
    for key, value in changes.items():
        if value is KeyError:
            out.pop(key, None)
        else:
            out[key] = value
    return out


class HopShapeTest(RelayCase):
    def setUp(self):
        super(HopShapeTest, self).setUp()
        self.t = self.tenant("Alpha")

    def result(self, n, hop=KeyError):
        extra = {} if hop is KeyError else {"hop": hop}
        return self.send_ok(self.t[A2], [env(n, A2, A1, kind="hop", body="hop: notice", **extra)])["results"][0]

    def test_the_synthetics_notice_is_accepted_and_delivered_unchanged(self):
        self.assertEqual(self.result(1, GOOD)["result"], "accepted")
        with_person = notice(hop="with-person", person="david")
        self.assertEqual(self.result(2, with_person)["result"], "accepted")
        got = {e["id"]: e for e in self.inbox(self.t[A1])["envelopes"]}
        self.assertEqual(got[msg_id(1)]["hop"], GOOD)
        self.assertEqual(got[msg_id(2)]["hop"], with_person)

    def test_person_may_be_left_out_unless_with_person(self):
        self.assertEqual(self.result(3, notice(person=KeyError))["result"], "accepted")

    def test_bad_notices_are_rejected_not_stored(self):
        bad = [
            KeyError,                                    # kind hop with no notice
            {},                                          # empty
            notice(extra="x"),                           # unknown key
            notice(question_id=KeyError),                # missing required
            notice(since=KeyError),
            notice(via=KeyError),
            notice(hop=KeyError),
            notice(hop="with-everyone"),                 # not a Synthetics hop
            notice(question_id="question-1"),            # not a question id
            notice(via="x" * 5000),                      # oversized
            notice(since="yesterday"),
            notice(since=12),
            notice(hop="with-person"),                   # with-person needs a person
            notice(hop="with-person", person=""),
            notice(hop="with-person", person="p" * 201),
            notice(person="david"),                      # person only for with-person
            notice(person=["david"]),
            notice(question_id={"nested": "x" * 1000}),
        ]
        for i, hop in enumerate(bad):
            res = self.result(100 + i, hop)
            self.assertEqual((res["result"], res["error"], res["retry"]), ("rejected", "bad_hop", False), (i, hop))
        self.assertEqual(self.inbox(self.t[A1])["envelopes"], [])

    def test_hop_field_still_belongs_only_to_kind_hop(self):
        res = self.send_ok(self.t[A2], [env(200, A2, A1, hop=GOOD)])["results"][0]
        self.assertEqual((res["result"], res["error"]), ("rejected", "bad_field"))

    # -- R4b: a hop is no inbox event, so its ack carries no event_id; status says acked ----------------------

    def test_hop_is_acked_without_an_event_id(self):
        self.assertEqual(self.result(300, GOOD)["result"], "accepted")
        res = self.ack(self.t[A1], [{"id": msg_id(300), "result": "accepted"}])
        self.assertEqual(res["results"][0]["result"], "ok")
        status = self.status(self.t[A2], [msg_id(300)])["statuses"][0]
        self.assertEqual(status["state"], "acked")
        self.assertNotIn("event_id", status)

    def test_hop_ack_with_an_event_id_and_message_ack_without_one_are_invalid(self):
        self.result(301, GOOD)
        self.send_ok(self.t[A2], [env(302, A2, A1)])
        res = self.ack(self.t[A1], [{"id": msg_id(301), "result": "accepted", "event_id": "event-x"},
                                    {"id": msg_id(302), "result": "accepted"}])
        self.assertEqual([r["result"] for r in res["results"]], ["invalid", "invalid"])
        self.assertEqual(len(self.inbox(self.t[A1])["envelopes"]), 2)


if __name__ == "__main__":
    unittest.main()
