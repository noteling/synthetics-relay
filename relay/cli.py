"""Operator CLI: `python -m relay --data DIR <command>`. The same image runs `serve`.

Tokens are printed once at issue and read from stdin at revoke, so they never appear in a process list or shell
history. Routes are per tenant and fail closed.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from urllib.parse import urlsplit

from .storage import SchemaError
from .store import Control, TenantStore


def _control(args):
    try:
        return Control(args.data)
    except (ValueError, SchemaError) as exc:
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
        print("%s\t%s\t%s%s" % (t["id"], t["name"], t["created_at"],
                                "\tdisabled " + t["disabled_at"] if t["disabled_at"] else ""), file=out)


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
    store = TenantStore(control, args.tenant)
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
        print("%s\t%s\t%s\t%s%s" % (t["id"], t["label"], t["host"], t["created_at"],
                                    "\trevoked " + t["revoked_at"] if t["revoked_at"] else ""), file=out)


def cmd_token_revoke(args, out, stdin):
    token = stdin.readline().strip()
    if not token:
        raise SystemExit("token revoke: give the token on stdin")
    _with_control(args, lambda c: c.revoke_token(token))


def cmd_route_add(args, out, stdin):
    _with_control(args, lambda c: c.add_route(args.tenant, args.sender, args.recipient, both=args.both))


def cmd_route_remove(args, out, stdin):
    _with_control(args, lambda c: c.remove_route(args.tenant, args.sender, args.recipient))


def cmd_route_list(args, out, stdin):
    for sender, recipient in _with_control(args, lambda c: c.routes(args.tenant)):
        print("%s\t%s" % (sender, recipient), file=out)


def cmd_sweep(args, out, stdin):
    now = datetime.now(timezone.utc)

    def sweep_all(c):
        return [(t["id"], c.tenant(t["id"]).sweep(now)) for t in c.tenants()]
    for tenant_id, res in _with_control(args, sweep_all):
        print("%s\texpired %d\tpurged %d" % (tenant_id, res["expired"], res["purged"]), file=out)


def cmd_migrate(args, out, stdin):
    """Opening the single-box file applies the missing migrations; this prints the schema version reached."""
    print("schema version %d" % _with_control(args, lambda c: c.schema_version()), file=out)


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
    from .app import make_app
    try:
        app = make_app(args.data)
    except (ValueError, SchemaError) as exc:
        raise SystemExit("serve: %s" % exc)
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


def parser():
    p = argparse.ArgumentParser(prog="relay")
    p.add_argument("--data", required=True, help="data directory (relay.sqlite3)")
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

    token = sub.add_parser("token").add_subparsers(dest="sub", required=True)
    t = token.add_parser("issue"); t.add_argument("tenant"); t.add_argument("kind", choices=["relay"])
    t.add_argument("employee"); t.add_argument("--host", required=True, help="label of the computer")
    t.set_defaults(func=cmd_token_issue, cmd_name="token issue")
    t = token.add_parser("list"); t.add_argument("tenant"); t.set_defaults(func=cmd_token_list, cmd_name="token list")
    t = token.add_parser("revoke", help="reads the token from stdin")
    t.set_defaults(func=cmd_token_revoke, cmd_name="token revoke")

    route = sub.add_parser("route").add_subparsers(dest="sub", required=True)
    t = route.add_parser("add"); t.add_argument("tenant"); t.add_argument("sender"); t.add_argument("recipient")
    t.add_argument("--both", action="store_true"); t.set_defaults(func=cmd_route_add, cmd_name="route add")
    t = route.add_parser("remove"); t.add_argument("tenant"); t.add_argument("sender"); t.add_argument("recipient")
    t.set_defaults(func=cmd_route_remove, cmd_name="route remove")
    t = route.add_parser("list"); t.add_argument("tenant"); t.set_defaults(func=cmd_route_list, cmd_name="route list")

    t = sub.add_parser("sweep"); t.set_defaults(func=cmd_sweep, cmd_name="sweep")
    t = sub.add_parser("migrate", help="create or upgrade the database schema (versioned migrations)")
    t.set_defaults(func=cmd_migrate, cmd_name="migrate")
    t = sub.add_parser("serve"); t.add_argument("--host", default="127.0.0.1"); t.add_argument("--port", type=int,
                                                                                               default=8080)
    t.add_argument("--public-url", help="https URL clients use (or RELAY_PUBLIC_URL)")
    t.add_argument("--insecure-dev", action="store_true", help="plain HTTP; local only")
    t.set_defaults(func=cmd_serve, cmd_name="serve")
    return p


def main(argv=None, out=None, stdin=None):
    args = parser().parse_args(argv)
    args.func(args, out or sys.stdout, stdin or sys.stdin)
    return 0
