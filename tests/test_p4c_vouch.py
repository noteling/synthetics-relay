"""Storage P4c: the owner's vouch, through the relay (engine PR #250, merge b2b51f6).

With SYNTHETIC_SRC (the engine at the PROJECTS_PIN commit) and the private cluster (RELAY_TEST_PG_BIN): the owner
vouches for an employee in a project with `company vouch`, lists vouches with `company vouches` and takes one back
with `company unvouch`; each writes an audit row beside its company-log entry. An authenticated capture claiming role
human that the vouched employee's token sends through the ingest route is then a human source and can ground an
intent. Nothing else is: another employee, another project, an unauthenticated capture, a client's own vouched_by.
Unvouching stops future stamps only. No token vouches, and relay_app cannot write an owner entry (engine migration 2).
"""
import json
import unittest

from tests.helpers import A1, A2
from tests.test_p3b_projects import jcall
from tests.test_p4b1_company import Company


def capture(home, event, auth=True, vouched_by=None):
    cap = {"mode": "tag", "binding_id": None}
    if vouched_by is not None:
        cap["vouched_by"] = vouched_by
    return {"kind": "source", "bytes": "please build it (%s)" % event,
            "body": {"origin": {"home": home, "event_id": event, "source": "telegram", "role": "human",
                                "sender": "david", "auth": {"channel": "telegram"} if auth else None},
                     "capture": cap, "quote_source": "event"}}


def claim(src_id):
    return {"kind": "intent", "body": {"title": "Build it", "claims": [{"cid": "c1", "text": "build it"}],
                                       "sources": [src_id]}}


class Vouch(Company):
    def setUp(self):
        Company.setUp(self)
        if not hasattr(self.E["service"], "active_vouch"):
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit (P4c)")
        self.seeded()
        for name in ("p", "q"):
            self.cli("project", "add", self.t, name)
            self.cli("project", "grant", self.t, name, A1, "write")
            self.cli("project", "grant", self.t, name, A2, "write")

    def vouch(self, project="p", employee=A1):
        out = self.cli("company", "vouch", self.t, project, employee, "--by", "david")
        self.assertRegex(out, r"^company\tvouch\tco-\S+\t%s\t%s\n$" % (project, employee))
        return out.split("\t")[2]

    def ingest(self, who, project, item):
        event = item["body"]["origin"]["event_id"]
        body = {"batch": [item], "ingest": True, "key": "capture:%s:%s" % (who, event)}
        status, out = self.req("POST", "/v1/project/%s/append" % project, who=who, body=body)
        self.assertEqual(status, 200, out)
        (sid,) = out["ids"]
        return sid

    def source(self, project, sid):
        return self.req("GET", "/v1/project/%s/state" % project)[1]["sources"][sid]

    def stored_capture(self, project, sid):
        # The entry as stored (the export a host mirror rebuilds from), not the folded view: the fold also checks
        # origin.auth, so only the stored body shows whether ingest stamped a capture it should not have.
        status, page = self.req("GET", "/v1/project/%s/entries" % project, query="after=0")
        self.assertEqual(status, 200, page)
        (entry,) = [e for e in page["entries"] if e["id"] == sid]
        return entry["body"]["capture"]

    def intent(self, who, project, sid):
        return self.req("POST", "/v1/project/%s/append" % project, who=who, body={"batch": [claim(sid)]})

    def audit(self):
        with self.cluster.connect(self.db) as conn:
            rows = conn.execute("SELECT action, detail FROM projects.audit WHERE tenant_id = %s AND project = "
                                "'company' AND action LIKE 'vouch%%' ORDER BY at", (self.t,)).fetchall()
        return [(a, json.loads(d)) for a, d in rows]


class OwnerCommands(Vouch):
    def test_vouch_list_unvouch_with_audit(self):
        self.assertEqual(self.cli("company", "vouches", self.t), "company\tno vouches\n")
        out = self.cli("company", "vouch", self.t, "p", A1, "--by", "david", "--note", "his telegram")
        vid = out.split("\t")[2]
        self.assertEqual(out, "company\tvouch\t%s\tp\t%s\n" % (vid, A1))
        listing = self.cli("company", "vouches", self.t)
        self.assertRegex(listing, r"^vouch\t%s\tp\t%s\toperator:david\t\d{4}-\d\d-\d\dT\S+Z\this telegram\n$"
                         % (vid, A1))
        status, st = self.req("GET", "/v1/company/state", who=A2)
        self.assertEqual(status, 200)
        v = st["vouches"][vid]
        self.assertEqual((v["project"], v["employee"], v["by"], v["note"]), ("p", A1, "operator:david", "his telegram"))
        self.assertEqual(self.cli("company", "unvouch", self.t, "p", A1, "--by", "david"),
                         "company\tunvouched\t%s\tp\t%s\n" % (vid, A1))
        self.assertEqual(self.cli("company", "vouches", self.t), "company\tno vouches\n")
        self.assertEqual(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"], {})
        again = self.vouch()
        self.assertNotEqual(again, vid)
        self.assertEqual(self.audit(), [
            ("vouch_on", {"by": "operator:david", "project": "p", "employee": A1}),
            ("vouch_off", {"by": "operator:david", "project": "p", "employee": A1, "vouch": vid}),
            ("vouch_on", {"by": "operator:david", "project": "p", "employee": A1})])

    def test_unvouch_takes_back_only_that_pair(self):
        vp, vq = self.vouch("p", A1), self.vouch("q", A1)
        v2 = self.vouch("p", A2)
        self.assertEqual(self.cli("company", "unvouch", self.t, "q", A1, "--by", "david"),
                         "company\tunvouched\t%s\tq\t%s\n" % (vq, A1))
        self.assertEqual(sorted(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"]), sorted([vp, v2]))

    def test_refusals(self):
        self.vouch("p", A1)
        cases = [
            (("company", "unvouch", self.t, "q", A1, "--by", "david"), "no active vouch for %s in q" % A1),
            (("company", "unvouch", self.t, "p", A2, "--by", "david"), "no active vouch for %s in p" % A2),
            (("company", "vouch", self.t, "p", A1, "--by", "david"), "already_vouched"),
            (("company", "vouch", self.t, "nope", A1, "--by", "david"), "unknown_project"),
            (("company", "vouch", self.t, "company", A1, "--by", "david"), "reserved_project"),
            (("company", "vouch", self.t, "p", "david", "--by", "david"), "unknown_person"),
            (("company", "vouch", self.t, "p", A2, "--by", " "), "--by"),
            (("company", "unvouch", self.t, "p", A1, "--by", ""), "--by"),
            (("company", "vouches", "t_nosuchtenant00"), "no such tenant"),
        ]
        for argv, text in cases:
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv)
            self.assertIn(text, str(cm.exception), argv)
            self.assertTrue(str(cm.exception).startswith("company %s: " % argv[1]), (argv, str(cm.exception)))
        self.assertEqual(len(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"]), 1)
        self.assertEqual([a for a, _d in self.audit()], ["vouch_on"])

    def test_the_relay_copies_login_cannot_vouch_or_unvouch(self):
        # Engine migration 2: relay_app may not insert an operator:* entry, so a stolen copy login can't vouch.
        vid = self.vouch("p", A1)
        for argv in (("company", "vouch", self.t, "p", A2, "--by", "david"),
                     ("company", "unvouch", self.t, "p", A1, "--by", "david")):
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv, login="app")
            self.assertTrue(str(cm.exception).startswith("company %s: " % argv[1]), str(cm.exception))
        self.assertEqual(list(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"]), [vid])
        self.assertEqual([a for a, _d in self.audit()], ["vouch_on"])

    def test_project_migrate_reaches_the_pinned_schema(self):
        # Engine migration 3 (P5c, #255) narrows relay_app; the pinned engine is at schema version 3.
        self.assertEqual(self.cli("project", "migrate"), "project schema version 3\n")


class Captures(Vouch):
    def test_a_vouched_capture_grounds_an_intent(self):
        vid = self.vouch("p", A1)
        sid = self.ingest(A1, "p", capture(A1, "event-1"))
        src = self.source("p", sid)
        self.assertEqual((src["role"], src["via"], src["vouched_by"]), ("human", A1, vid))
        status, out = self.intent(A1, "p", sid)
        self.assertEqual(status, 200, out)

    def test_nothing_else_is_vouched(self):
        vid = self.vouch("p", A1)
        cases = [
            ("another employee", A2, "p", capture(A2, "event-2")),
            ("another project", A1, "q", capture(A1, "event-3")),
            ("an unauthenticated capture", A1, "p", capture(A1, "event-4", auth=False)),
            ("a client's vouched_by, unvouched employee", A2, "p", capture(A2, "event-5", vouched_by=vid)),
            ("a client's vouched_by, other project", A1, "q", capture(A1, "event-6", vouched_by=vid)),
        ]
        for what, who, project, item in cases:
            sid = self.ingest(who, project, item)
            src = self.source(project, sid)
            self.assertEqual((src["role"], src.get("vouched_by"), src["via"]), ("other", None, who), what)
            self.assertNotIn("vouched_by", self.stored_capture(project, sid), what)
            status, out = self.intent(who, project, sid)
            self.assertEqual((status, out.get("error")), (400, "not_human_source"), what)

    def test_a_plain_append_is_never_vouched(self):
        vid = self.vouch("p", A1)
        item = capture(A1, "event-7", vouched_by=vid)
        status, out = self.req("POST", "/v1/project/p/append", body={"batch": [item]})
        self.assertEqual(status, 200, out)
        src = self.source("p", out["ids"][0])
        self.assertEqual((src["role"], src.get("vouched_by"), src["via"]), ("other", None, A1))

    def test_unvouch_stops_future_stamps_only(self):
        vid = self.vouch("p", A1)
        before = self.ingest(A1, "p", capture(A1, "event-8"))
        self.cli("company", "unvouch", self.t, "p", A1, "--by", "david")
        after = self.ingest(A1, "p", capture(A1, "event-9"))
        self.assertEqual((self.source("p", before)["role"], self.source("p", before)["vouched_by"]), ("human", vid))
        self.assertEqual((self.source("p", after)["role"], self.source("p", after).get("vouched_by")), ("other", None))
        self.assertEqual(self.intent(A1, "p", before)[0], 200)
        self.assertEqual(self.intent(A1, "p", after)[1].get("error"), "not_human_source")

    def test_no_token_vouches_or_unvouches(self):
        # A1 holds the company write grant (seeded) and a live run: a session still can't write or retract a vouch.
        vid = self.vouch("p", A2)
        self.assertEqual(self.req("POST", "/v1/runs/start", body={"run": "run-1", "host": "h1"})[0], 200)
        body = {"project": "p", "employee": A1, "source": "s", "certainty": "stated"}
        for item in ({"kind": "vouch", "body": body},
                     {"kind": "retract", "body": {"target": vid}}):
            status, out = self.req("POST", "/v1/company/append",
                                   body={"batch": [item], "run": "run-1", "fenced": True})
            self.assertEqual((status, out.get("error")), (403, "owner_only"), item)
        self.assertEqual(list(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"]), [vid])

    def test_no_token_no_vouch_list(self):
        status, _out, _h = jcall(self.app, "GET", "/v1/company/state")
        self.assertEqual(status, 401)


if __name__ == "__main__":
    unittest.main()
