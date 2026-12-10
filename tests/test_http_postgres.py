"""P0 r1 S3 d8: the HTTP test classes (every RelayCase subclass of the modules below) run once more against Postgres,
the relay copy holding the relay_app login and the operator the owner login, on a fresh database of the private
cluster (tests/pgcluster.py). A test that reads SQLite files directly (body zeroing, WAL, file modes, the SQLite
migration paths) is listed in SQLITE_ONLY with its reason and runs on SQLite only."""
import unittest

from tests import (helpers, test_client_e2e, test_core, test_correlation, test_hop, test_isolation, test_s3_app,
                   test_s4_faults, test_s6_migrate, test_strict_ids, test_t2_team_ask)

MODULES = (test_core, test_correlation, test_hop, test_isolation, test_strict_ids, test_client_e2e, test_s3_app,
           test_s4_faults, test_t2_team_ask, test_s6_migrate)

SQLITE_ONLY = {
    "AuthTest.test_token_shape_and_only_hash_stored": "reads the bytes of relay.sqlite3 (Postgres: "
    "test_storage_postgres covers the token path through both logins)",
    "InboxAckStatusTest.test_purged_body_is_zeroed_in_a_shared_page": "secure_delete zeroing in the SQLite file; "
    "Postgres has no equivalent (operating.md, d5)",
    "InboxAckStatusTest.test_purged_body_is_zeroed_in_its_overflow_pages": "secure_delete zeroing (d5)",
    "InboxAckStatusTest.test_purged_body_leaves_the_wal_while_another_connection_is_open": "SQLite WAL file (d5)",
    "InboxAckStatusTest.test_purged_expired_body_leaves_the_wal_too": "SQLite WAL file (d5)",
}


def _postgres_class(base):
    attrs = {"backend": "postgres", "__module__": __name__,
             "__doc__": "%s.%s on Postgres (d8)." % (base.__module__, base.__name__)}
    for name, reason in SQLITE_ONLY.items():
        cls, _, test = name.partition(".")
        if cls == base.__name__:
            attrs[test] = unittest.skip("SQLite only: " + reason)(getattr(base, test))
    return type("Pg" + base.__name__, (base,), attrs)


for _module in MODULES:
    for _name, _obj in sorted(vars(_module).items()):
        if isinstance(_obj, type) and issubclass(_obj, helpers.RelayCase) and _obj is not helpers.RelayCase \
                and _obj.__module__ == _module.__name__:
            _cls = _postgres_class(_obj)
            globals()[_cls.__name__] = _cls
del _module, _name, _obj
