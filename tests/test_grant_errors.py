"""Owner grant commands distinguish engine refusals from unexpected failures."""
import io
from types import SimpleNamespace
import unittest
from unittest import mock

from relay import cli


class ProjectError(Exception):
    pass


class DatabaseError(Exception):
    pass


class InsufficientPrivilege(DatabaseError):
    pass


class GrantErrors(unittest.TestCase):
    def check_grant(self, scope, error):
        store = mock.Mock()
        store.grant.side_effect = error
        engine = mock.Mock(ProjectError=ProjectError)
        engine.pg.psycopg.Error = DatabaseError
        engine.pg.psycopg.errors.InsufficientPrivilege = InsufficientPrivilege
        engine.open_company.return_value = engine.open_server_project.return_value = store
        command = getattr(cli, "cmd_%s_grant" % scope)
        args = SimpleNamespace(cmd_name=scope + " grant", project="p", tenant="t",
                               employee="employee-a", mode="read")
        out = io.StringIO()
        expected = SystemExit if isinstance(error, ProjectError) else type(error)
        with mock.patch.object(cli, "_engine", return_value=(engine, "unused")), \
                mock.patch.object(cli, "_with_control", return_value=True):
            try:
                with self.assertRaises(expected) as caught:
                    command(args, out, None)
            finally:
                store.close.assert_called_once_with()
        store.grant.assert_called_once_with(args.employee, args.mode, by="relay-owner")
        self.assertEqual(out.getvalue(), "")
        if expected is SystemExit:
            self.assertEqual(caught.exception.code, scope + " grant: bad mode")
        else:
            self.assertIs(caught.exception, error)

    def test_project_bug(self):
        self.check_grant("project", KeyError("audit"))

    def test_company_bug(self):
        self.check_grant("company", TypeError("audit"))

    def test_project_refusal(self):
        self.check_grant("project", ProjectError("bad mode"))

    def test_company_refusal(self):
        self.check_grant("company", ProjectError("bad mode"))

    def test_project_database_bug(self):
        self.check_grant("project", DatabaseError("unexpected"))

    def test_company_database_bug(self):
        self.check_grant("company", DatabaseError("unexpected"))
