"""F1: question/answer correlation is held by the server (P0-r3.1 §3). A client's `answers` is only a hint (the
question envelope's id); the server sets the recorded question_id when (1) from == question's recipient, (2) to ==
asker, (3) a route recipient -> asker exists, (4) the question is open; otherwise it strips it."""
import unittest

from tests.helpers import A1, A2, A3, RelayCase, env, msg_id, q_id


class CorrelationTest(RelayCase):
    def setUp(self):
        super(CorrelationTest, self).setUp()
        self.t = self.tenant("Alpha", routes=((A1, A2), (A2, A1), (A3, A1), (A2, A3)))
        # A1 asks A2 question q_id(1) in envelope msg_id(1)
        self.send_ok(self.t[A1], [env(1, A1, A2, kind="question", question_id=q_id(1), body="which?")])
        got = self.inbox(self.t[A2])["envelopes"]
        self.assertEqual((got[0]["kind"], got[0]["question_id"]), ("question", q_id(1)))
        self.ack(self.t[A2], [{"id": msg_id(1), "result": "accepted", "event_id": "event-q"}])

    def reply_seen_by_asker(self, n):
        got = [e for e in self.inbox(self.t[A1])["envelopes"] if e["id"] == msg_id(n)]
        self.assertEqual(len(got), 1)
        return got[0]

    def test_addressee_reply_is_correlated_with_the_server_value(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1), body="this one")])
        self.assertEqual(self.reply_seen_by_asker(2)["answers"], q_id(1))
        self.assertIs(self.status(self.t[A2], [msg_id(2)])["statuses"][0]["correlated"], True)

    def test_in_reply_to_alone_is_a_hint_too(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, in_reply_to=msg_id(1))])
        self.assertEqual(self.reply_seen_by_asker(2)["answers"], q_id(1))

    def test_forged_answers_from_a_non_addressee_is_stripped(self):
        self.send_ok(self.t[A3], [env(3, A3, A1, answers=msg_id(1), body="forged")])
        seen = self.reply_seen_by_asker(3)
        self.assertNotIn("answers", seen)
        self.assertEqual(seen["body"], "forged")
        self.assertIs(self.status(self.t[A3], [msg_id(3)])["statuses"][0]["correlated"], False)

    def test_answer_to_a_non_asker_is_stripped(self):
        self.send_ok(self.t[A2], [env(4, A2, A3, answers=msg_id(1))])
        got = self.inbox(self.t[A3])["envelopes"]
        self.assertEqual(len(got), 1)
        self.assertNotIn("answers", got[0])

    def test_answer_without_reverse_route_is_not_delivered_at_all(self):
        self.control.remove_route(self.t["tenant"], A2, A1)
        res = self.send_ok(self.t[A2], [env(5, A2, A1, answers=msg_id(1))])
        self.assertEqual(res["results"][0]["error"], "not_routed")
        self.assertEqual(self.inbox(self.t[A1])["envelopes"], [])

    def test_answered_question_gives_plain_message_for_a_second_reply(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "accepted", "event_id": "event-ans"}])
        self.send_ok(self.t[A2], [env(6, A2, A1, answers=msg_id(1), body="again")])
        self.assertNotIn("answers", self.reply_seen_by_asker(6))

    def test_late_reply_closes_the_row(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "rejected", "error": "invalid_state",
                               "late_reply": True}])
        self.send_ok(self.t[A2], [env(6, A2, A1, answers=msg_id(1))])
        self.assertNotIn("answers", self.reply_seen_by_asker(6))

    def test_client_hint_cannot_choose_the_question_id(self):
        self.send_ok(self.t[A2], [env(7, A2, A1, answers=q_id(1))])
        self.assertNotIn("answers", self.reply_seen_by_asker(7))
        self.send_ok(self.t[A2], [env(8, A2, A1, answers=msg_id(999))])
        self.assertNotIn("answers", self.reply_seen_by_asker(8))

    def test_a_question_envelope_cannot_itself_answer(self):
        self.send_ok(self.t[A2], [env(9, A2, A1, kind="question", question_id=q_id(9), answers=msg_id(1))])
        seen = self.reply_seen_by_asker(9)
        self.assertNotIn("answers", seen)
        self.assertEqual(seen["question_id"], q_id(9))

    def test_duplicate_question_send_does_not_reopen(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "accepted", "event_id": "event-ans"}])
        res = self.send_ok(self.t[A1], [env(1, A1, A2, kind="question", question_id=q_id(1), body="which?")])
        self.assertEqual(res["results"][0]["result"], "duplicate")
        self.send_ok(self.t[A2], [env(10, A2, A1, answers=msg_id(1))])
        self.assertNotIn("answers", self.reply_seen_by_asker(10))

    def test_answer_closes_only_the_question_envelope_it_answers(self):
        """N1: two question envelopes from one asker reuse question_id q_id(1). Answering the first must not close the
        second: the server closes by question envelope, not by (question_id, asker)."""
        self.send_ok(self.t[A1], [env(11, A1, A2, kind="question", question_id=q_id(1), body="and this?")])
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "accepted", "event_id": "event-ans"}])
        self.send_ok(self.t[A2], [env(12, A2, A1, answers=msg_id(11), body="second")])
        self.assertEqual(self.reply_seen_by_asker(12)["answers"], q_id(1))
        self.assertIs(self.status(self.t[A2], [msg_id(12)])["statuses"][0]["correlated"], True)

    def test_late_reply_closes_only_its_question_envelope(self):
        """N1, reject path: a late_reply reject closes the envelope it answered, not a sibling with the same id."""
        self.send_ok(self.t[A1], [env(11, A1, A2, kind="question", question_id=q_id(1), body="and this?")])
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "rejected", "error": "invalid_state", "late_reply": True}])
        self.send_ok(self.t[A2], [env(12, A2, A1, answers=msg_id(11))])
        self.assertEqual(self.reply_seen_by_asker(12)["answers"], q_id(1))
        self.send_ok(self.t[A2], [env(13, A2, A1, answers=msg_id(1))])
        self.assertNotIn("answers", self.reply_seen_by_asker(13))

    def test_answers_hint_wins_over_in_reply_to(self):
        """N3 (documented, not changed): when `answers` is present it is the only hint tried. An unknown `answers`
        with a real question in in_reply_to is stripped; in_reply_to is used only when `answers` is absent."""
        self.send_ok(self.t[A2], [env(14, A2, A1, answers=msg_id(999), in_reply_to=msg_id(1))])
        self.assertNotIn("answers", self.reply_seen_by_asker(14))
        self.assertIs(self.status(self.t[A2], [msg_id(14)])["statuses"][0]["correlated"], False)
        self.send_ok(self.t[A2], [env(15, A2, A1, in_reply_to=msg_id(1))])
        self.assertEqual(self.reply_seen_by_asker(15)["answers"], q_id(1))


    # -- R4b (Vesper R4a L2): a reply the asker's home fed plain is reported uncorrelated -----------------------

    def test_plain_ack_makes_status_uncorrelated_and_closes_the_row(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        self.ack(self.t[A1], [{"id": msg_id(2), "result": "accepted", "event_id": "event-p", "plain": True,
                               "late_reply": True}])
        status = self.status(self.t[A2], [msg_id(2)])["statuses"][0]
        self.assertEqual((status["state"], status["correlated"]), ("acked", False))
        self.send_ok(self.t[A2], [env(6, A2, A1, answers=msg_id(1), body="again")])
        self.assertNotIn("answers", self.reply_seen_by_asker(6))

    def test_plain_must_be_true_and_late_reply_needs_plain(self):
        self.send_ok(self.t[A2], [env(2, A2, A1, answers=msg_id(1))])
        bad = [{"id": msg_id(2), "result": "accepted", "event_id": "event-p", "plain": False},
               {"id": msg_id(2), "result": "accepted", "event_id": "event-p", "late_reply": True},
               {"id": msg_id(2), "result": "rejected", "error": "x", "plain": True}]
        for item in bad:
            self.assertEqual(self.ack(self.t[A1], [item])["results"][0]["result"], "invalid", item)
        self.assertIs(self.status(self.t[A2], [msg_id(2)])["statuses"][0]["correlated"], True)


if __name__ == "__main__":
    unittest.main()
