"""Relay hardening n1: `company vouch` / `company unvouch` turn only database errors into a refusal.

_vouch_write used to catch every Exception and print "refused by the database". A programming error in the write
path (the audit guard, the append) was then reported as a database refusal, which is the worst kind of bug to debug
on a corp IT server. Now: the engine's ProjectError and the driver's psycopg.Error are refusals, and anything else
propagates with its own traceback. Either way nothing is written (the audit row and the entry share a transaction).
"""
import unittest
from unittest import mock

from tests.helpers import A1, A2
from tests.test_p4c_vouch import Vouch


class VouchErrors(Vouch):
    def backend_cls(self):
        return self.E["service"].pg.PostgresProjectBackend

    def nothing_written(self, vouches=0):
        self.assertEqual(len(self.req("GET", "/v1/company/state", who=A2)[1]["vouches"]), vouches)
        self.assertEqual([a for a, _d in self.audit()], ["vouch_on"] * vouches)

    def test_an_unexpected_error_in_vouch_propagates(self):
        with mock.patch.object(self.backend_cls(), "audit", side_effect=KeyError("n1-bug")):
            with self.assertRaises(KeyError) as cm:
                self.cli("company", "vouch", self.t, "p", A1, "--by", "david")
        self.assertEqual(cm.exception.args, ("n1-bug",))
        self.nothing_written()

    def test_an_unexpected_error_in_unvouch_propagates(self):
        self.vouch("p", A1)
        with mock.patch.object(self.backend_cls(), "audit", side_effect=TypeError("n1-bug")):
            with self.assertRaises(TypeError):
                self.cli("company", "unvouch", self.t, "p", A1, "--by", "david")
        self.nothing_written(vouches=1)

    def test_a_database_error_is_still_a_refusal(self):
        psycopg = self.E["service"].pg.psycopg
        err = psycopg.errors.InsufficientPrivilege("permission denied for table entries")
        with mock.patch.object(self.backend_cls(), "audit", side_effect=err):
            with self.assertRaises(SystemExit) as cm:
                self.cli("company", "vouch", self.t, "p", A1, "--by", "david")
        self.assertEqual(str(cm.exception), "company vouch: refused by the database "
                                             "(InsufficientPrivilege: permission denied for table entries)")
        self.nothing_written()

    def test_the_copies_login_is_refused_by_the_database(self):
        # The real psycopg error (engine migration 2: relay_app may not insert operator:*), not a mock.
        for argv in (("company", "vouch", self.t, "p", A2, "--by", "david"),):
            with self.assertRaises(SystemExit) as cm:
                self.cli(*argv, login="app")
            self.assertTrue(str(cm.exception).startswith("company vouch: refused by the database ("),
                            str(cm.exception))
        self.nothing_written()


if __name__ == "__main__":
    unittest.main()
