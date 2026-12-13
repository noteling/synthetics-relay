"""Operator CLI: `python -m relay (--data DIR | --pg-conninfo-file FILE) <command>`. The same image runs `serve`.

--data: the single-box SQLite file DIR/relay.sqlite3. --pg-conninfo-file: a file (owner-only, mode 0600) holding one
libpq connection string for Postgres (P0 r1 S3, d1): the owner login for the operator commands, `migrate` and
`sweep --purge`; the relay_app login for `serve`. The connection string is never an argument, so it stays out of
the process list and shell history.

Tokens are printed once at issue and read from stdin at revoke, so they never appear in a process list or shell
history. Routes are per tenant and fail closed.
"""
from __future__ import annotations

import argparse
import json
import os
import stat
import sys
from datetime import datetime, timezone
from urllib.parse import urlsplit

from .tenancy import TOKEN_KINDS
from .storage import SchemaError
from .storage.sqlite import SqliteStorage


def read_conninfo(path):
    """The connection string from an owner-only file; refused if group or others may read it, or if it is a
    symlink."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as exc:
        raise ValueError("cannot open the conninfo file: %s" % exc.strerror)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("the conninfo file is not a regular file")
        if st.st_mode & 0o077:
            raise ValueError("the conninfo file must be mode 0600 (owner only)")
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            fd = None
            text = fh.read(8192).strip()
    finally:
        if fd is not None:
            os.close(fd)
    if not text or "\n" in text:
        raise ValueError("the conninfo file must hold one connection string on one line")
    return text


def open_storage_for(args, migrating=False):
    if getattr(args, "pg_conninfo_file", None):
        from .storage.postgres import PostgresStorage
        return PostgresStorage(read_conninfo(args.pg_conninfo_file), migrating=migrating)
    return SqliteStorage(args.data)


def _control(args, migrating=False):
    try:
        return open_storage_for(args, migrating=migrating)
    except (ValueError, SchemaError, RuntimeError) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))


def _with_control(args, fn):
    control = _control(args)
    try:
        return fn(control)
    except ValueError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        control.close()


def cmd_tenant_add(args, out, stdin):
    print(_with_control(args, lambda c: c.add_tenant(args.name)), file=out)


def cmd_tenant_list(args, out, stdin):
    for t in _with_control(args, lambda c: c.tenants()):
        keep = "keep" if t["retention_days"] is None else "%d days" % t["retention_days"]
        print("%s\t%s\t%s\tretention %s%s" % (t["id"], t["name"], t["created_at"], keep,
                                              "\tdisabled " + t["disabled_at"] if t["disabled_at"] else ""), file=out)


def cmd_tenant_retention(args, out, stdin):
    """Days a done message is kept before `sweep --purge` may delete it, or `keep` (the default: never)."""
    if args.days == "keep":
        days = None
    else:
        try:
            days = int(args.days, 10)
        except ValueError:
            raise SystemExit("tenant retention: give a number of days or keep")
    _with_control(args, lambda c: c.set_retention(args.tenant, days))
    print("%s\tretention %s" % (args.tenant, "keep" if days is None else "%d days" % days), file=out)


def cmd_tenant_disable(args, out, stdin):
    _with_control(args, lambda c: c.disable_tenant(args.tenant))


def cmd_tenant_export(args, out, stdin):
    """Metadata only (routes, envelope states and hashes, questions): never a body. New file, mode 0600."""
    def known(c):
        if not any(t["id"] == args.tenant for t in c.tenants()):
            raise ValueError("no such tenant")
    control = _control(args)
    try:
        known(control)
    except ValueError as exc:
        control.close()
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    store = control.tenant(args.tenant)
    try:
        try:
            fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            raise SystemExit("tenant export-metadata: %s exists; nothing written" % args.out)
        counts = {"route": 0, "envelope": 0, "question": 0}
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                for item in store.export_metadata():
                    fh.write(json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n")
                    counts[item["type"]] += 1
        except BaseException:
            os.unlink(args.out)  # created by this export (O_EXCL): no partial file is left behind
            raise
    finally:
        control.close()
    print("exported %d routes, %d envelopes, %d questions to %s"
          % (counts["route"], counts["envelope"], counts["question"], args.out), file=out)


def cmd_tenant_delete(args, out, stdin):
    if args.confirm != args.tenant:
        raise SystemExit("tenant delete: repeat the tenant id with --confirm; nothing deleted")
    _with_control(args, lambda c: c.delete_tenant(args.tenant))
    print("deleted %s" % args.tenant, file=out)


def cmd_token_issue(args, out, stdin):
    print(_with_control(args, lambda c: c.issue_token(args.tenant, args.kind, args.employee, host=args.host)),
          file=out)


def cmd_token_list(args, out, stdin):
    for t in _with_control(args, lambda c: c.tokens(args.tenant)):
        role = "" if t["kind"] == "relay" else "\t" + t["kind"]
        print("%s\t%s\t%s\t%s%s%s" % (t["id"], t["label"], t["host"], t["created_at"],
                                    "\trevoked " + t["revoked_at"] if t["revoked_at"] else "", role), file=out)


def cmd_token_revoke(args, out, stdin):
    token = stdin.readline().strip()
    if not token:
        raise SystemExit("token revoke: give the token on stdin")
    _with_control(args, lambda c: c.revoke_token(token))


def cmd_token_revoke_id(args, out, stdin):
    """By token id (from `token list`): for a token whose secret is gone, such as one a failed issue-batch left."""
    if args.listed_id.startswith("rly_"):   # the token text itself: refuse without echoing it back
        raise SystemExit("token revoke-id: give the id `token list` shows, not the token; to revoke by the token, "
                         "use `token revoke` with the token on stdin")
    if not _with_control(args, lambda c: c.revoke_token_id(args.tenant, args.listed_id)):
        raise SystemExit("token revoke-id: %s is not a live token of %s" % (args.listed_id, args.tenant))
    print("%s\trevoked" % args.listed_id, file=out)


# ---- IT's batch commands (corp deploy CD4b part A; relay/batch.py) ---------------------------------------------
def cmd_token_issue_batch(args, out, stdin):
    from . import batch
    try:
        rows = batch.read_employees(args.employees)
    except batch.BatchError as exc:
        raise SystemExit("%s: %s\nnothing was issued" % (args.cmd_name, exc))
    control = _control(args)
    try:
        batch.issue_batch(control, args, rows, out)
    except batch.BatchError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        control.close()


def cmd_grant_batch(args, out, stdin):
    from . import batch
    if args.company is None and not args.project:   # CD5c c1: before any file or database is read
        raise SystemExit("%s: usage_error: give --company MODE, --project NAME:MODE, or both; nothing was granted"
                         % args.cmd_name)
    try:
        rows = batch.read_employees(args.employees)
    except batch.BatchError as exc:
        raise SystemExit("%s: %s\nnothing was granted" % (args.cmd_name, exc))
    service, conninfo = _engine(args)
    try:
        targets = batch.parse_targets(args.company, args.project, service.PROJECT_NAME)
    except batch.BatchError as exc:
        raise SystemExit("%s: %s; nothing was granted" % (args.cmd_name, exc))

    def known(c):
        return any(t["id"] == args.tenant for t in c.tenants())
    if not _with_control(args, known):
        raise SystemExit("%s: no such tenant; nothing was granted" % args.cmd_name)
    stores = {}
    try:
        for name, _mode in targets:  # every log is opened (so checked to exist) before any grant (b3)
            try:
                if name == "company":
                    stores[name] = service.open_company(conninfo, args.tenant)
                else:
                    stores[name] = service.open_server_project(conninfo, args.tenant, name)
            except LookupError:
                raise SystemExit("%s: %s; nothing was granted" % (
                    args.cmd_name, "no company log for %s (company add makes it)" % args.tenant if name == "company"
                    else "no project %s (project add makes it)" % name))
            except service.pg.SchemaError as exc:
                raise SystemExit("%s: %s; nothing was granted" % (args.cmd_name, exc))
        try:
            where = "python -m relay %s " % batch.where_argv(args)
            batch.grant_batch(stores, targets, rows, out, lower_hint="%scompany grant %s EMPLOYEE read, or %sproject "
                              "grant %s P EMPLOYEE read (revoke removes one)" % (where, args.tenant, where, args.tenant))
        except batch.BatchError as exc:
            raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        for st in stores.values():
            st.close()


def cmd_route_add(args, out, stdin):
    _with_control(args, lambda c: c.add_route(args.tenant, args.sender, args.recipient, both=args.both))


def cmd_route_remove(args, out, stdin):
    _with_control(args, lambda c: c.remove_route(args.tenant, args.sender, args.recipient))


def cmd_route_list(args, out, stdin):
    for sender, recipient in _with_control(args, lambda c: c.routes(args.tenant)):
        print("%s\t%s" % (sender, recipient), file=out)


def cmd_sweep(args, out, stdin):
    """Expire old undelivered mail on every tenant. --purge (the scheduled owner job, P0 r1 §6, Q9) also deletes done
    messages past each tenant's retention and, on Postgres, creates the coming month partitions."""
    now = datetime.now(timezone.utc)

    def sweep_all(c):
        made = c.ensure_partitions(now) if args.purge else []
        return made, [(t["id"], c.tenant(t["id"]).sweep(now, purge=args.purge)) for t in c.tenants()]
    try:
        made, results = _with_control(args, sweep_all)
    except (PermissionError, SchemaError) as exc:      # the app login may neither purge nor make partitions
        raise SystemExit("sweep: %s" % exc)
    for name in made:
        print("partition %s created" % name, file=out)
    for tenant_id, res in results:
        print("%s\texpired %d\tpurged %d" % (tenant_id, res["expired"], res["purged"]), file=out)


def cmd_migrate(args, out, stdin):
    """SQLite: opening the file applies the missing migrations. Postgres: the owner applies them here, then makes
    the month partitions. Prints the schema version reached."""
    def migrate(c):
        c.migrate()
        c.ensure_partitions(datetime.now(timezone.utc))
        return c.schema_version()
    control = _control(args, migrating=True)
    try:
        version = migrate(control)
    except (ValueError, SchemaError) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        control.close()
    print("schema version %d" % version, file=out)


def cmd_init(args, out, stdin):
    """Corp deploy CD3: a new Postgres relay in one command. --pg-conninfo-file is the superuser's file here; it is
    only read (relay/bootstrap.py)."""
    from . import bootstrap
    if not getattr(args, "pg_conninfo_file", None):
        raise SystemExit("%s: needs Postgres: --pg-conninfo-file with the superuser's connection string" % args.cmd_name)
    try:
        conninfo = read_conninfo(args.pg_conninfo_file)
        bootstrap.run(conninfo, args.owner_out, args.app_out, out)
    except (ValueError, bootstrap.InitError) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))


def cmd_migrate_legacy(args, out, stdin):
    """P0 r1 §8 (S6): copy the pre-r1 layout in --from (control.sqlite3, tenants/<id>.sqlite3) into this relay's
    database (--data or --pg-conninfo-file, at the current schema: run `migrate` first on Postgres). Per tenant, one
    transaction; prints `tenant table legacy new` for every table and exits non-zero on any difference. A tenant
    already here is refused unless --resume. The legacy files are only read."""
    from . import legacy
    source = os.path.realpath(args.source)
    if args.data:
        target = os.path.realpath(args.data)
        if target == source:
            raise SystemExit("%s: --data must be a new directory, not the legacy one (it is only read)"
                             % args.cmd_name)
        if os.path.commonpath([source, target]) == source:
            raise SystemExit("%s: --data must be a new directory, not inside the legacy one (it is only read)"
                             % args.cmd_name)
    try:
        bundles = legacy.read(source, only=args.tenant)
    except (legacy.LegacyError, OSError) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    control = _control(args)
    bad = []
    try:
        for bundle in bundles:
            tenant_id = bundle["tenant"]["id"]
            try:
                control.import_tenant(bundle, resume=args.resume)
            except (ValueError, PermissionError) as exc:
                raise SystemExit("%s: %s" % (args.cmd_name, exc))
            have = control.table_counts(tenant_id)
            for table, n in legacy.counts(bundle).items():
                print("%s\t%s\tlegacy %d\tnew %d" % (tenant_id, table, n, have[table]), file=out)
                if n != have[table]:
                    bad.append("%s %s" % (tenant_id, table))
    finally:
        control.close()
    if bad:
        raise SystemExit("%s: counts differ for %s" % (args.cmd_name, ", ".join(bad)))
    print("migrated %d tenant(s)" % len(bundles), file=out)


def serve_check(public_url, insecure_dev):
    """The deploy rule (as telemetry): bodies travel only over TLS, so a public URL that is not https is refused
    unless --insecure-dev."""
    if insecure_dev:
        return
    try:
        host = urlsplit(public_url).hostname if public_url and public_url.startswith("https://") else None
    except ValueError:
        host = None
    if not host:
        raise SystemExit("serve: --public-url must be an https:// URL (TLS terminated in front of this server); "
                         "use --insecure-dev only for local development")


def cmd_serve(args, out, stdin):
    serve_check(args.public_url or os.environ.get("RELAY_PUBLIC_URL"), args.insecure_dev)
    from .app import FAULT_ENV, MAX_SKEW_S, make_app
    faults = {kind: os.environ[var] for kind, var in FAULT_ENV if os.environ.get(var)}
    if faults and not args.insecure_dev:
        raise SystemExit("serve: %s are acceptance-test fault hooks; they run only with --insecure-dev"
                         % ", ".join(var for kind, var in FAULT_ENV if kind in faults))
    storage = _control(args)
    try:
        app = make_app(args.data, storage=storage, lease_s=args.lease_s)
        app.faults = faults
        skew = app.skew(force=True)
    except (ValueError, SchemaError) as exc:
        storage.close()
        raise SystemExit("serve: %s" % exc)
    if faults:
        print("insecure-dev: fault hooks armed: %s" % ", ".join(sorted(faults)), file=out)
    if abs(skew) > MAX_SKEW_S:
        app.close()
        raise SystemExit("serve: this machine's clock and the database's differ by %.1f seconds (more than %d); "
                         "sync the clock (NTP) first" % (skew, MAX_SKEW_S))
    try:
        try:
            import waitress
        except ImportError:
            if not args.insecure_dev:
                raise SystemExit("serve: waitress is not installed")
            from wsgiref.simple_server import make_server
            print("insecure-dev: wsgiref on %s:%d" % (args.host, args.port), file=out)
            make_server(args.host, args.port, app).serve_forever()
            return
        waitress.serve(app, host=args.host, port=args.port, threads=8, max_request_body_size=1024 * 1024)
    finally:
        app.close()


# ---- project memory, the owner's side (storage P3b, ruling D3) ------------------------------------------------
def _engine(args):
    """The pinned engine and the owner's connection string; Postgres only."""
    from . import projects
    if not getattr(args, "pg_conninfo_file", None):
        raise SystemExit("%s: project memory needs Postgres (--pg-conninfo-file)" % args.cmd_name)
    try:
        conninfo = read_conninfo(args.pg_conninfo_file)
    except ValueError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    service, reason = projects.load_engine(conninfo)
    if service is None:
        raise SystemExit("%s: %s" % (args.cmd_name, reason))
    return service, conninfo


def _owner_project(args, create=False):
    """The project as the owner sees it (relay_owner): the tenant must exist, and so must the project unless
    create. Opened through the engine's public open_server_project (storage OSP)."""
    service, conninfo = _engine(args)
    if not hasattr(service, "open_server_project"):
        raise SystemExit("%s: the engine at PROJECTS_PIN has no open_server_project (storage OSP)" % args.cmd_name)
    name = args.project
    if not service.PROJECT_NAME.fullmatch(name) or name == "company":
        raise SystemExit("%s: a project name is 1-64 of a-z 0-9 _ - (not company)" % args.cmd_name)

    def known(c):
        return any(t["id"] == args.tenant for t in c.tenants())
    if not _with_control(args, known):
        raise SystemExit("%s: no such tenant" % args.cmd_name)
    try:
        return service, service.open_server_project(conninfo, args.tenant, name, create=create)
    except service.pg.SchemaError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except service.ProjectError as exc:  # bad_project: the name check above already refuses it
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except LookupError:
        raise SystemExit("%s: no project %s (project add makes it)" % (args.cmd_name, name))


def cmd_project_migrate(args, out, stdin):
    service, conninfo = _engine(args)
    pg = service.pg
    try:
        be = pg.PostgresProjectBackend(conninfo, "t-owner", "migrate", migrating=True)
    except pg.SchemaError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    try:
        be.migrate()
        version = be.schema_version()
    except pg.SchemaError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        be.close()
    print("project schema version %d" % version, file=out)


def cmd_project_add(args, out, stdin):
    """Makes the project closed: its grants are enforced from the start, so no token of the tenant reads or writes
    it until `project grant` (a single-box project is open until its first grant; a company one never is)."""
    service, ps = _owner_project(args, create=True)
    try:
        if not hasattr(service, "make_closed"):
            raise SystemExit("%s: the engine at PROJECTS_PIN has no make_closed (storage P5a)" % args.cmd_name)
        service.make_closed(ps, by="relay-owner")
    finally:
        ps.close()
    print("%s\t%s\tclosed until project grant" % (args.tenant, args.project), file=out)


# ---- a host's own project log, carried here (storage P5a, engine `project push P`) -------------------------------
# Step 2 of three: the host's owner wrote the bundle with `synthetics project push P --out FILE`; this checks it names
# project P, makes P if it is missing, closed as `project add` does (a host's project still open before its first
# grant arrives closed), then loads it into P's empty log on the owner login, in one transaction with one `import`
# audit row (the bundle sha256, the pushing host). --resume continues after the server's head when every entry already
# here equals the bundle's. Then the host runs `project push P --confirm FILE`.
def cmd_project_preflight(args, out, stdin):
    from . import preflight
    service, conninfo = _engine(args)
    if not service.PROJECT_NAME.fullmatch(args.project) or args.project == "company":
        raise SystemExit("project preflight: invalid project name")

    def check(control):
        if not control.is_owner:
            raise SystemExit("project preflight: owner login required")
        if not any(t["id"] == args.tenant for t in control.tenants()):
            raise SystemExit("project preflight: no such tenant")

    try:
        _with_control(args, check)
        preflight.report(service, conninfo, args, out)
    except (service.pg.SchemaError, service.pg.psycopg.Error, service.ProjectError) as exc:
        raise SystemExit("project preflight: server read failed (%s)" % type(exc).__name__)


def cmd_project_import(args, out, stdin):
    by = _by(args)
    service, _conninfo = _engine(args)
    if not hasattr(service, "import_project_bundle") or not hasattr(service, "make_closed"):
        raise SystemExit("%s: the engine at PROJECTS_PIN has no project import (storage P5a)" % args.cmd_name)
    from synthetics import projectpush
    if not service.PROJECT_NAME.fullmatch(args.project) or args.project == "company":
        raise SystemExit("%s: a project name is 1-64 of a-z 0-9 _ - (not company)" % args.cmd_name)
    try:
        project = projectpush.read_bundle(args.file)["header"].get("project")
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except OSError as exc:
        raise SystemExit("%s: %s is not readable (%s)" % (args.cmd_name, args.file, type(exc).__name__))
    if project != args.project:
        raise SystemExit("%s: bad_bundle: the bundle is project %s's, not %s's; nothing was made or imported"
                         % (args.cmd_name, project, args.project))
    ps = None
    try:  # one handler for making, closing and loading P: the database refuses a login that is not the owner's
        _service, ps = _owner_project(args, create=True)
        service.make_closed(ps, by="operator:%s" % by)
        res = service.import_project_bundle(ps, args.file, by=by, resume=args.resume)
        granted = len(ps.grants())  # the project's grants now, not only those this bundle added (a resume adds none)
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except OSError as exc:
        raise SystemExit("%s: %s is not readable (%s)" % (args.cmd_name, args.file, type(exc).__name__))
    except service.pg.psycopg.Error as exc:
        raise SystemExit("%s: refused by the database (%s: %s); nothing was imported" % (
            args.cmd_name, type(exc).__name__, str(exc).splitlines()[0] if str(exc) else ""))
    finally:
        if ps is not None:
            ps.close()
    print("%s\timported %d\thead %d\tresumed from %d\tgrants %d\tkeys %d\t%s\tfold %s\tbundle %s"
          % (res["project"], res["imported"], res["head"], res["resumed_from"], res["grants"], res["keys"],
             "closed" if res["grants_enforced"] else "OPEN", res["fold_sha256"][:12], res["bundle_sha256"]), file=out)
    if res["grants_enforced"] and not granted:
        # OSP o3(i): closed with no grant, no token reads P, so the host's --confirm can't see the imported head.
        print("next, here: relay project grant %s %s EMPLOYEE write for each employee that works on it (no one can "
              "read it yet); then, on the host: synthetics project push %s --confirm FILE"
              % (args.tenant, res["project"], res["project"]), file=out)
    else:
        print("next, on the host: synthetics project push %s --confirm FILE" % res["project"], file=out)


# ---- back to a single box (storage P5b, engine `project pull` / `roster company pull`) ----------------------------
# The late rollback, Satchel or leaving a server: the owner writes the server's log as a bundle (the format of the
# host's own push, redactions applied, grants with their original by, keys) to a new 0600 file outside any git work
# tree; on the host, with company.json removed from every home, `synthetics project pull P --from FILE` (or `roster
# company pull --from FILE`) loads it into an empty local log. A read: nothing is written on the server.
PULL_NEXT = "next, on the host (every home out of company mode): "


def _export_refused(args, service, exc):
    if isinstance(exc, service.ProjectError):
        return SystemExit("%s: %s" % (args.cmd_name, exc))
    if isinstance(exc, OSError):
        return SystemExit("%s: %s is not writable (%s)" % (args.cmd_name, args.out, type(exc).__name__))
    return SystemExit("%s: refused by the database (%s: %s); no file was written" % (
        args.cmd_name, type(exc).__name__, str(exc).splitlines()[0] if str(exc) else ""))


def cmd_project_export(args, out, stdin):
    service, _conninfo = _engine(args)
    if not hasattr(service, "export_project_bundle"):
        raise SystemExit("%s: the engine at PROJECTS_PIN has no project export (storage P5b)" % args.cmd_name)
    _service, ps = _owner_project(args)
    try:
        res = service.export_project_bundle(ps, args.out)
    except (service.ProjectError, OSError, service.pg.psycopg.Error) as exc:
        raise _export_refused(args, service, exc)
    finally:
        ps.close()
    c = res["counts"]
    print("%s\texported %d\thead %d\tgrants %d\tkeys %d\t%s\tfold %s\tbundle %s"
          % (res["project"], c["entries"], res["head"], c["grants"], c["keys"],
             "closed" if res["grants_enforced"] else "OPEN", res["fold_sha256"][:12], res["bundle_sha256"]), file=out)
    print(PULL_NEXT + "synthetics project pull %s --from FILE" % res["project"], file=out)


def cmd_project_grant(args, out, stdin):
    service, ps = _owner_project(args)
    try:
        ps.grant(args.employee, args.mode, by="relay-owner")
    # relay_app cannot grant; other database errors are not owner refusals.
    except (service.ProjectError, service.pg.psycopg.errors.InsufficientPrivilege) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        ps.close()
    print("%s\t%s\t%s" % (args.project, args.employee, args.mode), file=out)


def cmd_project_revoke(args, out, stdin):
    _service, ps = _owner_project(args)
    try:
        removed = ps.revoke(args.employee, by="relay-owner")
    finally:
        ps.close()
    print("%s\t%s\t%s" % (args.project, args.employee, "revoked" if removed else "had no grant"), file=out)


def cmd_project_redact(args, out, stdin):
    """Storage P4b2 (ruling A): in company mode only the owner redacts. The engine refuses a session's `synthetics
    project redact` on the host and prints this command (authority.COMPANY_OWNER_COMMANDS). A source's bytes or a
    post's body are emptied and a `redact` tombstone {target, sha256, size, reason, by} is appended, author
    operator:relay-owner; the projects row's redact_gen moves, so a host mirror rebuilds without the removed text."""
    reason = (args.reason or "").strip()
    if not reason or any(ord(ch) < 32 for ch in reason):
        raise SystemExit("%s: --reason says why (one line, kept in the tombstone)" % args.cmd_name)
    service, ps = _owner_project(args)
    try:
        res = ps.redact(args.entry, reason=reason, by="relay-owner")
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except service.pg.psycopg.Error as exc:  # the database refusing relay_app (no UPDATE on entries)
        raise SystemExit("%s: refused by the database (%s: %s)" % (
            args.cmd_name, type(exc).__name__, str(exc).splitlines()[0] if str(exc) else ""))
    finally:
        ps.close()
    print("%s\t%s\tredacted %s\tsha256 %s\tsize %d" % (args.project, args.entry, res["kind"], res["sha256"],
                                                       res["size"]), file=out)
    if res.get("copies"):
        print("note\t%s" % res["copies"]["note"], file=out)


def cmd_project_list(args, out, stdin):
    service, conninfo = _engine(args)
    with service.pg.PostgresRunRegister(conninfo, args.tenant) as reg:
        names = [r[0] for r in reg._q("SELECT name FROM projects WHERE tenant_id = %s ORDER BY name",
                                      (args.tenant,))]
    for name in names:
        args.project = name
        _service, ps = _owner_project(args)
        try:
            grants = ",".join("%s=%s" % (g["employee"], g["mode"]) for g in ps.grants())
            print("%s\thead %d\t%s" % (name, ps.head_seq(), grants or "-"), file=out)
        finally:
            ps.close()


# ---- the company log, the owner's side (storage P4b1, rulings b1-b3) -------------------------------------------
# The tenant's reserved project `company` (people, delegations, policies). Every token of the tenant reads it; a token
# writes it only as a session (its run, the company write grant). The owner's writes are these commands, author
# operator:<by>. A root delegation is verified on the host holding its human events (`synthetics authority delegate
# ... --export FILE`) and appended here with `company append-root FILE`; its verified_on is the owner's assertion and
# is not re-verified here.
def _owner_company(args, create=False):
    service, conninfo = _engine(args)

    def known(c):
        return any(t["id"] == args.tenant for t in c.tenants())
    if not _with_control(args, known):
        raise SystemExit("%s: no such tenant" % args.cmd_name)
    try:
        return service, service.open_company(conninfo, args.tenant, create=create)
    except service.pg.SchemaError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except LookupError:
        raise SystemExit("%s: no company log for %s (company add makes it)" % (args.cmd_name, args.tenant))


def _read_json_file(args, path):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as exc:
        raise SystemExit("%s: %s is not a readable JSON file (%s)" % (args.cmd_name, path, type(exc).__name__))


def _by(args):
    by = (args.by or "").strip()
    if not by or len(by) > 120 or any(ord(ch) < 32 for ch in by):
        raise SystemExit("%s: --by names the owner (a short label, recorded as operator:<by>)" % args.cmd_name)
    return by


def cmd_company_add(args, out, stdin):
    _service, cs = _owner_company(args, create=True)
    cs.close()
    print("%s\tcompany\tready (every token of the tenant reads it; company grant to write)" % args.tenant, file=out)


def cmd_company_grant(args, out, stdin):
    service, cs = _owner_company(args)
    try:
        cs.grant(args.employee, args.mode, by="relay-owner")
    # relay_app cannot grant; other database errors are not owner refusals.
    except (service.ProjectError, service.pg.psycopg.errors.InsufficientPrivilege) as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        cs.close()
    print("company\t%s\t%s" % (args.employee, args.mode), file=out)


def cmd_company_revoke(args, out, stdin):
    _service, cs = _owner_company(args)
    try:
        removed = cs.revoke(args.employee, by="relay-owner")
    finally:
        cs.close()
    print("company\t%s\t%s" % (args.employee, "revoked" if removed else "had no grant"), file=out)


def _append(args, out, batch):
    by = _by(args)
    service, cs = _owner_company(args)
    try:
        res = cs.append(batch, author="operator:" + by, operator=True, key=args.key)
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    finally:
        cs.close()
    print("company\tseq %d-%d\t%s" % (res["seq_from"], res["seq_to"], " ".join(res["ids"])), file=out)


def cmd_company_append(args, out, stdin):
    """FILE: a JSON list of company entries [{kind, body}] (person, alias, unalias, retire, retract, policy, and
    delegation children; a root goes through append-root)."""
    batch = _read_json_file(args, args.file)
    if not isinstance(batch, list) or not batch or not all(isinstance(i, dict) for i in batch):
        raise SystemExit("%s: FILE holds a non-empty JSON list of {kind, body}" % args.cmd_name)
    for item in batch:
        body = item.get("body")
        if item.get("kind") == "delegation" and isinstance(body, dict) and body.get("parent") is None:
            raise SystemExit("%s: a root delegation goes through `company append-root` (exported with verified_on)"
                             % args.cmd_name)
    _append(args, out, [{"kind": i.get("kind"), "body": i.get("body", {})} for i in batch])


def cmd_company_append_root(args, out, stdin):
    """FILE: one root written by `synthetics authority delegate ... --export FILE` on the host holding its sources."""
    service, _conninfo = _engine(args)
    body = _read_json_file(args, args.file)
    try:
        body = service.check_exported_root(body)
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    _append(args, out, [{"kind": "delegation", "body": body}])


# ---- a host's own company log, carried here (storage P4d, engine `roster company push`) --------------------------
# Step 2 of three: the host's owner wrote the bundle with `synthetics roster company push --out FILE`; this loads it
# into the tenant's empty company log on the owner login, in one transaction with one `import` audit row (the bundle
# sha256, the pushing host, the roots whose verified_on is that host's assertion). --resume continues after the
# server's head when every entry already here equals the bundle's. Then the host runs `roster company push --confirm`.
def cmd_company_import(args, out, stdin):
    by = _by(args)
    service, cs = _owner_company(args)
    try:
        if not hasattr(service, "import_bundle"):
            raise SystemExit("%s: the engine at PROJECTS_PIN has no company import (storage P4d)" % args.cmd_name)
        res = service.import_bundle(cs, args.file, by=by, resume=args.resume)
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except OSError as exc:
        raise SystemExit("%s: %s is not readable (%s)" % (args.cmd_name, args.file, type(exc).__name__))
    except service.pg.psycopg.Error as exc:  # the database refusing a login that is not the owner's
        raise SystemExit("%s: refused by the database (%s: %s); nothing was imported" % (
            args.cmd_name, type(exc).__name__, str(exc).splitlines()[0] if str(exc) else ""))
    finally:
        cs.close()
    print("company\timported %d\thead %d\tresumed from %d\tgrants %d\tkeys %d\tfold %s\tbundle %s"
          % (res["imported"], res["head"], res["resumed_from"], res["grants"], res["keys"], res["fold_sha256"][:12],
             res["bundle_sha256"]), file=out)
    print("next, on the host: synthetics roster company push --confirm FILE", file=out)


def cmd_company_export(args, out, stdin):
    service, cs = _owner_company(args)
    try:
        if not hasattr(service, "export_company_bundle"):
            raise SystemExit("%s: the engine at PROJECTS_PIN has no company export (storage P5b)" % args.cmd_name)
        res = service.export_company_bundle(cs, args.out)
    except (service.ProjectError, OSError, service.pg.psycopg.Error) as exc:
        raise _export_refused(args, service, exc)
    finally:
        cs.close()
    c = res["counts"]
    print("company\texported %d\thead %d\tgrants %d\tkeys %d\tfold %s\tbundle %s"
          % (c["entries"], res["head"], c["grants"], c["keys"], res["fold_sha256"][:12], res["bundle_sha256"]),
          file=out)
    print(PULL_NEXT + "synthetics roster company pull --from FILE", file=out)


# ---- the owner's vouch (storage P4c, engine PR #250) -------------------------------------------------------------
# `company vouch TENANT P X` lets employee X's authenticated captures claiming role human, sent through X's token's
# ingest route in project P, count as human sources (they can ground intents). It is a company-log entry `vouch`
# written as operator:<by>; `company unvouch` retracts it. The server stamps capture.vouched_by at ingest; a stamp
# is permanent (unvouching stops future stamps; redact is the remedy for past sources). Each writes an audit row in
# the same transaction as its entry. Owner login only: no token route vouches (owner_only), and relay_app may not
# insert an operator:* entry (engine migration 2).
def _vouch_write(args, out, item, action, detail):
    by = _by(args)
    service, cs = _owner_company(args)
    detail = dict(detail, by="operator:" + by)
    at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    def audit(_conn):
        cs.backend.audit(at, action, json.dumps(detail, sort_keys=True))
    try:
        return cs.append([item], author="operator:" + by, operator=True, guard=audit)["ids"][0]
    except service.ProjectError as exc:
        raise SystemExit("%s: %s" % (args.cmd_name, exc))
    except service.pg.psycopg.Error as exc:  # the database refusing relay_app (migration 2: no operator:* entry)
        # Only the driver's errors are a refusal; anything else is a bug and propagates with its traceback.
        raise SystemExit("%s: refused by the database (%s: %s)" % (
            args.cmd_name, type(exc).__name__, str(exc).splitlines()[0] if str(exc) else ""))
    finally:
        cs.close()


def cmd_company_vouch(args, out, stdin):
    body = {"project": args.project, "employee": args.employee, "source": "owner relay CLI (company vouch)",
            "certainty": "stated"}
    if args.note is not None:
        body["note"] = args.note
    vid = _vouch_write(args, out, {"kind": "vouch", "body": body}, "vouch_on",
                       {"project": args.project, "employee": args.employee})
    print("company\tvouch\t%s\t%s\t%s" % (vid, args.project, args.employee), file=out)


def _active_vouches(args):
    _service, cs = _owner_company(args)
    try:
        return cs.state()["vouches"]
    finally:
        cs.close()


def cmd_company_unvouch(args, out, stdin):
    _by(args)
    hit = [vid for vid, v in _active_vouches(args).items()
           if v["project"] == args.project and v["employee"] == args.employee]
    if not hit:
        raise SystemExit("%s: no active vouch for %s in %s" % (args.cmd_name, args.employee, args.project))
    (vid,) = hit  # the engine keeps one active vouch per pair (already_vouched)
    _vouch_write(args, out, {"kind": "retract", "body": {"target": vid}}, "vouch_off",
                 {"project": args.project, "employee": args.employee, "vouch": vid})
    print("company\tunvouched\t%s\t%s\t%s" % (vid, args.project, args.employee), file=out)


def cmd_company_vouches(args, out, stdin):
    vouches = _active_vouches(args)
    if not vouches:
        print("company\tno vouches", file=out)
    for vid, v in sorted(vouches.items(), key=lambda kv: (kv[1]["project"], kv[1]["employee"], kv[0])):
        print("vouch\t%s\t%s\t%s\t%s\t%s\t%s" % (vid, v["project"], v["employee"], v["by"], v["at"],
                                               v.get("note") or "-"), file=out)


def cmd_company_show(args, out, stdin):
    _service, cs = _owner_company(args)
    try:
        grants = ",".join("%s=%s" % (g["employee"], g["mode"]) for g in cs.grants())
        st = cs.state()
        print("company\thead %d\tpeople %d\tdelegations %d\t%s" % (
            cs.head_seq(), len(st["people"]), len(st["delegations"]), grants or "-"), file=out)
    finally:
        cs.close()


def parser():
    p = argparse.ArgumentParser(prog="relay")
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--data", help="data directory (single box: relay.sqlite3)")
    where.add_argument("--pg-conninfo-file", help="Postgres: file (mode 0600) with one libpq connection string")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add(name, func, *args):
        t = sub.add_parser(name)
        for a in args:
            t.add_argument(*a[0], **a[1])
        t.set_defaults(func=func, cmd_name=name)
        return t

    tenant = sub.add_parser("tenant").add_subparsers(dest="sub", required=True)
    t = tenant.add_parser("add"); t.add_argument("name"); t.set_defaults(func=cmd_tenant_add, cmd_name="tenant add")
    t = tenant.add_parser("list"); t.set_defaults(func=cmd_tenant_list, cmd_name="tenant list")
    t = tenant.add_parser("disable"); t.add_argument("tenant")
    t.set_defaults(func=cmd_tenant_disable, cmd_name="tenant disable")
    t = tenant.add_parser("export-metadata", help="routes, envelope metadata and questions as NDJSON; no bodies")
    t.add_argument("tenant"); t.add_argument("out", help="new file (refused if it exists), mode 0600")
    t.set_defaults(func=cmd_tenant_export, cmd_name="tenant export-metadata")
    t = tenant.add_parser("delete", help="removes the tenant's file, tokens and routes; irreversible")
    t.add_argument("tenant"); t.add_argument("--confirm", required=True, help="the tenant id again")
    t.set_defaults(func=cmd_tenant_delete, cmd_name="tenant delete")
    t = tenant.add_parser("retention", help="days a done message is kept before sweep --purge, or keep")
    t.add_argument("tenant"); t.add_argument("days", help="1-36500, or keep (the default)")
    t.set_defaults(func=cmd_tenant_retention, cmd_name="tenant retention")

    token = sub.add_parser("token").add_subparsers(dest="sub", required=True)
    t = token.add_parser("issue"); t.add_argument("tenant"); t.add_argument("kind", choices=TOKEN_KINDS)
    t.add_argument("employee", help="employee ID, or literal hub for pennant-hub")
    t.add_argument("--host", required=True, help="label of the computer")
    t.set_defaults(func=cmd_token_issue, cmd_name="token issue")
    t = token.add_parser("list"); t.add_argument("tenant"); t.set_defaults(func=cmd_token_list, cmd_name="token list")
    t = token.add_parser("revoke", help="reads the token from stdin")
    t.set_defaults(func=cmd_token_revoke, cmd_name="token revoke")

    t = token.add_parser("revoke-id", help="revoke by token id (from token list), when the token itself is gone")
    t.add_argument("tenant"); t.add_argument("listed_id")   # a name without "token": test_no_command_takes_a_token_in_argv
    t.set_defaults(func=cmd_token_revoke_id, cmd_name="token revoke-id")
    t = token.add_parser("issue-batch", help="one token per row of FILE (person,employee-id) into new folder D: "
                         "D/<person>/<employee-id>.token; all or none")
    t.add_argument("tenant"); t.add_argument("--employees", required=True, metavar="FILE")
    t.add_argument("--out-dir", dest="out_dir", required=True, metavar="D")
    t.set_defaults(func=cmd_token_issue_batch, cmd_name="token issue-batch")
    t = sub.add_parser("grant-batch", help="grant the company log and/or projects to every employee in FILE; never "
                       "lowers a grant; stops at the first error, rerun completes it")
    t.add_argument("tenant"); t.add_argument("--employees", required=True, metavar="FILE")
    t.add_argument("--company", choices=["read", "write"], help="mode on the company log (omit to leave it untouched; "
                   "give --company, --project or both)")
    t.add_argument("--project", action="append", default=[], metavar="NAME:MODE", help="repeat for each project")
    t.set_defaults(func=cmd_grant_batch, cmd_name="grant-batch")

    route = sub.add_parser("route").add_subparsers(dest="sub", required=True)
    t = route.add_parser("add"); t.add_argument("tenant"); t.add_argument("sender"); t.add_argument("recipient")
    t.add_argument("--both", action="store_true"); t.set_defaults(func=cmd_route_add, cmd_name="route add")
    t = route.add_parser("remove"); t.add_argument("tenant"); t.add_argument("sender"); t.add_argument("recipient")
    t.set_defaults(func=cmd_route_remove, cmd_name="route remove")
    t = route.add_parser("list"); t.add_argument("tenant"); t.set_defaults(func=cmd_route_list, cmd_name="route list")

    project = sub.add_parser("project", help="project memory (Postgres, engine at PROJECTS_PIN), owner login"
                             ).add_subparsers(dest="sub", required=True)
    t = project.add_parser("migrate", help="create or upgrade the projects schema (after migrate)")
    t.set_defaults(func=cmd_project_migrate, cmd_name="project migrate")
    t = project.add_parser("add"); t.add_argument("tenant"); t.add_argument("project")
    t.set_defaults(func=cmd_project_add, cmd_name="project add")
    t = project.add_parser("preflight", help="compare laptop bundles and the server before importing (read only)")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("files", nargs="+", metavar="FILE")
    t.add_argument("--reuse", action="store_true", help="require equal logs and all laptop grants and keys on server")
    t.set_defaults(func=cmd_project_preflight, cmd_name="project preflight")
    t = project.add_parser("import", help="FILE: a bundle from `synthetics project push P --out` (storage P5a); "
                                          "makes P closed if missing, into an empty log or --resume over an equal "
                                          "prefix")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("file"); t.add_argument("--by", required=True)
    t.add_argument("--resume", action="store_true")
    t.set_defaults(func=cmd_project_import, cmd_name="project import")
    t = project.add_parser("export", help="write P's log as a bundle for `synthetics project pull P --from FILE` "
                                          "(storage P5b); a new 0600 file outside any git work tree")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("--out", required=True, metavar="FILE")
    t.set_defaults(func=cmd_project_export, cmd_name="project export")
    t = project.add_parser("grant"); t.add_argument("tenant"); t.add_argument("project"); t.add_argument("employee")
    t.add_argument("mode", choices=["read", "write"]); t.set_defaults(func=cmd_project_grant, cmd_name="project grant")
    t = project.add_parser("revoke"); t.add_argument("tenant"); t.add_argument("project"); t.add_argument("employee")
    t.set_defaults(func=cmd_project_revoke, cmd_name="project revoke")
    t = project.add_parser("redact", help="empty a source's bytes or a post's body; leaves a hash tombstone")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("entry")
    t.add_argument("--reason", required=True); t.set_defaults(func=cmd_project_redact, cmd_name="project redact")
    t = project.add_parser("list"); t.add_argument("tenant")
    t.set_defaults(func=cmd_project_list, cmd_name="project list")

    company = sub.add_parser("company", help="the company log (Postgres, engine at PROJECTS_PIN), owner login"
                             ).add_subparsers(dest="sub", required=True)
    t = company.add_parser("add"); t.add_argument("tenant")
    t.set_defaults(func=cmd_company_add, cmd_name="company add")
    t = company.add_parser("grant"); t.add_argument("tenant"); t.add_argument("employee")
    t.add_argument("mode", choices=["read", "write"]); t.set_defaults(func=cmd_company_grant, cmd_name="company grant")
    t = company.add_parser("revoke"); t.add_argument("tenant"); t.add_argument("employee")
    t.set_defaults(func=cmd_company_revoke, cmd_name="company revoke")
    t = company.add_parser("append", help="FILE: a JSON list of entries [{kind, body}]; not a root")
    t.add_argument("tenant"); t.add_argument("file"); t.add_argument("--by", required=True); t.add_argument("--key")
    t.set_defaults(func=cmd_company_append, cmd_name="company append")
    t = company.add_parser("append-root", help="FILE: a root from `synthetics authority delegate ... --export`")
    t.add_argument("tenant"); t.add_argument("file"); t.add_argument("--by", required=True); t.add_argument("--key")
    t.set_defaults(func=cmd_company_append_root, cmd_name="company append-root")
    t = company.add_parser("import", help="FILE: a bundle from `synthetics roster company push --out` (storage "
                                          "P4d); into an empty company log, or --resume over an equal prefix")
    t.add_argument("tenant"); t.add_argument("file"); t.add_argument("--by", required=True)
    t.add_argument("--resume", action="store_true")
    t.set_defaults(func=cmd_company_import, cmd_name="company import")
    t = company.add_parser("export", help="write the company log as a bundle for `synthetics roster company pull "
                                          "--from FILE` (storage P5b); a new 0600 file outside any git work tree")
    t.add_argument("tenant"); t.add_argument("--out", required=True, metavar="FILE")
    t.set_defaults(func=cmd_company_export, cmd_name="company export")
    t = company.add_parser("show"); t.add_argument("tenant")
    t.set_defaults(func=cmd_company_show, cmd_name="company show")
    t = company.add_parser("vouch", help="employee X's authenticated human captures in project P count as human "
                                         "(owner grant, storage P4c)")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("employee")
    t.add_argument("--by", required=True); t.add_argument("--note")
    t.set_defaults(func=cmd_company_vouch, cmd_name="company vouch")
    t = company.add_parser("unvouch", help="retract the active vouch for X in P (future captures only)")
    t.add_argument("tenant"); t.add_argument("project"); t.add_argument("employee")
    t.add_argument("--by", required=True)
    t.set_defaults(func=cmd_company_unvouch, cmd_name="company unvouch")
    t = company.add_parser("vouches", help="list the active vouches")
    t.add_argument("tenant")
    t.set_defaults(func=cmd_company_vouches, cmd_name="company vouches")

    t = sub.add_parser("sweep", help="expire old undelivered mail; --purge: the owner's scheduled job")
    t.add_argument("--purge", action="store_true", help="also delete done messages past each tenant's retention")
    t.set_defaults(func=cmd_sweep, cmd_name="sweep")
    t = sub.add_parser("migrate", help="create or upgrade the database schema (versioned migrations)")
    t.set_defaults(func=cmd_migrate, cmd_name="migrate")
    t = sub.add_parser("init", help="Postgres: a new relay in one command, with --pg-conninfo-file the superuser's "
                       "file (read only, never stored): roles, database, both schemas, migrations, two new 0600 files")
    t.add_argument("--owner-conninfo-out", dest="owner_out", required=True, help="new file: the relay_owner login")
    t.add_argument("--app-conninfo-out", dest="app_out", required=True, help="new file: the relay_app login")
    t.set_defaults(func=cmd_init, cmd_name="init")
    t = sub.add_parser("migrate-legacy", help="copy a pre-r1 data directory (control.sqlite3, tenants/) into this "
                       "relay's database; the legacy files are only read")
    t.add_argument("--from", dest="source", required=True, help="the legacy data directory")
    t.add_argument("--tenant", help="copy only this tenant")
    t.add_argument("--resume", action="store_true", help="complete a tenant already (partly) copied")
    t.set_defaults(func=cmd_migrate_legacy, cmd_name="migrate-legacy")
    t = sub.add_parser("serve"); t.add_argument("--host", default="127.0.0.1"); t.add_argument("--port", type=int,
                                                                                               default=8080)
    t.add_argument("--public-url", help="https URL clients use (or RELAY_PUBLIC_URL)")
    t.add_argument("--insecure-dev", action="store_true", help="plain HTTP; local only")
    t.add_argument("--lease-s", type=int, default=60, help="seconds a picked-up message stays leased (default 60)")
    t.set_defaults(func=cmd_serve, cmd_name="serve")
    return p


def main(argv=None, out=None, stdin=None):
    args = parser().parse_args(argv)
    args.func(args, out or sys.stdout, stdin or sys.stdin)
    return 0
