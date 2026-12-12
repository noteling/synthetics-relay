#!/usr/bin/env python3
"""Corp deploy CD1: the checks a company's IT (and the CD7 proof kit) runs around a Postgres relay. Stdlib only.

    python3 scripts/deploy-check.py archive SYNTHETIC_CHECKOUT OUT
        Writes the engine at the PROJECTS_PIN commit into OUT (a new directory) with `git archive`, then checks it as
        `engine` does. OUT is the build context's engine/ for Dockerfile.postgres, or the systemd layout's engine/.
    python3 scripts/deploy-check.py engine ROOT
        ROOT holds the synthetics package. Every file PROJECTS_PIN lists must hash as listed there; the relay itself
        serves project memory only then (relay/projects.py). Dockerfile.postgres runs this at build time and the
        systemd unit before every start, so a wrong engine stops the deploy instead of answering projects_disabled.
    python3 scripts/deploy-check.py health URL [--cafile F] [--no-projects]
        GET URL/v1/health (no token): passes only on 200 with ok true, the pin of this checkout, and project memory
        on (unless --no-projects). Prints the answer either way.

Exit 0 when the check passes, 1 when it fails, 2 on a usage error. Nothing here reads a connection file or a token.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import ssl
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from relay import projects  # noqa: E402

HEALTH_TIMEOUT_S = 10


def check_engine(root, pin=projects.PIN):
    """(ok, text): the engine under root against PROJECTS_PIN."""
    commit, files = projects.read_pin(pin)
    if not os.path.isfile(os.path.join(root, "synthetics", "__init__.py")):
        return False, "no synthetics package under %s" % root
    bad = projects.check_engine(root, files)
    if bad:
        return False, "the engine under %s does not match PROJECTS_PIN %s: %s" % (root, commit, bad)
    return True, "engine ok: %s matches PROJECTS_PIN %s (%d files)" % (root, commit, len(files))


def archive(checkout, out, pin=projects.PIN):
    """(ok, text): `git archive` of the pin commit's synthetics/, LICENSE and NOTICE into the new directory out."""
    commit, _files = projects.read_pin(pin)
    if os.path.lexists(out):
        return False, "%s exists; give a new directory" % out
    git = ["git", "-C", checkout]
    have = subprocess.run(git + ["cat-file", "-e", commit + "^{commit}"], stdin=subprocess.DEVNULL,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if have.returncode != 0:
        return False, "%s has no commit %s (fetch noteling/synthetic first)" % (checkout, commit)
    os.makedirs(out, mode=0o755)
    try:
        arch = subprocess.Popen(git + ["archive", "--format=tar", commit, "synthetics", "LICENSE", "NOTICE"],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        untar = subprocess.run(["tar", "-x", "-f", "-", "-C", out], stdin=arch.stdout)
        arch.stdout.close()
        if arch.wait() != 0 or untar.returncode != 0:
            raise OSError("git archive | tar failed (%s, %s)" % (arch.returncode, untar.returncode))
    except OSError as exc:
        shutil.rmtree(out, ignore_errors=True)
        return False, str(exc)
    ok, text = check_engine(out, pin)
    if not ok:
        shutil.rmtree(out, ignore_errors=True)
        return False, text
    return True, "wrote %s from %s at %s; %s" % (out, checkout, commit, text)


def health(url, cafile=None, projects_on=True, pin=projects.PIN):
    """(ok, text): the relay's GET /v1/health against this checkout's pin."""
    commit, _files = projects.read_pin(pin)
    ctx = ssl.create_default_context(cafile=cafile) if url.startswith("https://") else None
    req = urllib.request.Request(url.rstrip("/") + "/v1/health", method="GET")
    try:
        with urllib.request.urlopen(req, timeout=HEALTH_TIMEOUT_S, context=ctx) as resp:
            status, raw = resp.status, resp.read(65536)
    except urllib.error.HTTPError as exc:
        try:
            status, raw = exc.code, exc.read(65536)
        finally:
            exc.close()
    except (urllib.error.URLError, OSError) as exc:
        return False, "health: cannot reach %s (%s)" % (url, type(exc).__name__)
    try:
        body = json.loads(raw.decode("utf-8"))
    except ValueError:
        return False, "health: HTTP %d, not JSON" % status
    shown = "health: HTTP %d %s" % (status, json.dumps(body, sort_keys=True))
    if status != 200 or body.get("ok") is not True:
        return False, shown
    if body.get("pin") != commit:
        return False, shown + "; pin is not this checkout's PROJECTS_PIN %s" % commit
    if projects_on and body.get("projects") != "on":
        return False, shown + "; project memory is not on"
    return True, shown


def main(argv=None, out=sys.stdout):
    p = argparse.ArgumentParser(prog="deploy-check.py", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("archive")
    a.add_argument("checkout")
    a.add_argument("out")
    e = sub.add_parser("engine")
    e.add_argument("root")
    h = sub.add_parser("health")
    h.add_argument("url")
    h.add_argument("--cafile")
    h.add_argument("--no-projects", action="store_true")
    args = p.parse_args(argv)
    if args.cmd == "archive":
        ok, text = archive(args.checkout, args.out)
    elif args.cmd == "engine":
        ok, text = check_engine(args.root)
    else:
        ok, text = health(args.url, args.cafile, not args.no_projects)
    out.write(("" if ok else "FAIL ") + text + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
