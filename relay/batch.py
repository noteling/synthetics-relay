"""Corp deploy CD4b part A: IT's two commands per batch of people (Codex GO 12-12, rulings b1-b3); CD5c (ruling B).

    relay token issue-batch T --employees FILE --out-dir D
    relay grant-batch T --employees FILE [--company MODE] [--project NAME:MODE ...]   # at least one of the two

FILE is a CSV with the header ``person,employee-id``: one row per employee, a person may have several rows. A bad
row (a wrong header, an employee-id that is not employee-<32 hex>, a person that is not a safe folder name, the same
employee-id twice, two persons that differ only in case) refuses the whole file before anything is issued or granted,
and the message lists every bad row.

issue-batch writes D/<person>/<employee-id>.token (0600, one line) in 0700 folders: the layout `synthetics company
join --token-dir D/<person>` reads. The token's host label is the person (b1). It is all or none: when anything
fails part way, every token this run issued is revoked and D is removed. A revoke that fails is listed by token id
(never the token) with the exact `token revoke-id` command, and the command exits non-zero.

grant-batch grants the company log (with --company) and each named project to every employee in FILE (b2: one mode
per target; rows that need other modes go in another file and a second run). Without --company the company log is not
opened or touched; with neither option it is a usage error and nothing is written (CD5c c1). It checks every named log
exists before any grant. It never lowers a grant (CD5c c2): a write it finds stays write and is shown as `kept write
(asked read)`; read is raised to write (`changed from read`). Lowering is the per-grant path (`company grant`, `project
grant`, or `revoke`). Grants are idempotent (`unchanged`, `kept`), so it stops at the first error, lists the rows
already done, and a rerun of the same command completes it (b3).
"""
from __future__ import annotations

import csv
import os
import shlex
import shutil

from .tenancy import EMPLOYEE_RE, HOST_RE

HEADER = ["person", "employee-id"]
PERSON_RE = HOST_RE   # the person is the token's host label (b1) and a folder name: starts with a letter or digit
TOKEN_SUFFIX = ".token"
MODES = ("read", "write")
RANK = {"read": 1, "write": 2}   # a batch never moves a grant down this order (CD5c c2)

# Tests only: called as hook(stage, index) at "write" (before row index's token file is written) and "revoke"
# (before the rollback revokes the index-th issued token). A hook raises to inject a fault.
FAULT_HOOK = None


def _fault(stage, index):
    if FAULT_HOOK is not None:
        FAULT_HOOK(stage, index)


class BatchError(Exception):
    pass


def read_employees(path):
    """[(line, person, employee_id)] from FILE, or BatchError naming every bad row."""
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
    except (OSError, UnicodeDecodeError, csv.Error) as exc:
        raise BatchError("%s is not a readable CSV file (%s)" % (path, type(exc).__name__))
    numbered = [(n, r) for n, r in enumerate(rows, 1) if r and any(c.strip() for c in r)]
    if not numbered:
        raise BatchError("%s is empty; the first line is the header person,employee-id" % path)
    n0, head = numbered[0]
    if [c.strip() for c in head] != HEADER:
        raise BatchError("%s line %d: the header must be person,employee-id (found %s)" % (path, n0, ",".join(head)))
    bad, out, seen, folders = [], [], {}, {}
    for n, r in numbered[1:]:
        if len(r) != 2:
            bad.append("line %d: %d fields; give person,employee-id" % (n, len(r)))
            continue
        person, emp = r[0].strip(), r[1].strip()
        problems = []
        if not PERSON_RE.fullmatch(person):
            problems.append("person %r is not a folder name (letters, digits and . _ -, at most 64, starting with a "
                            "letter or digit)" % person)
        elif person.lower() in folders and folders[person.lower()] != person:
            problems.append("person %s differs from %s only in case (one folder on a Mac)"
                            % (person, folders[person.lower()]))
        if not EMPLOYEE_RE.fullmatch(emp):
            problems.append("employee-id %r is not employee-<32 hex>" % emp)
        elif emp in seen:
            problems.append("employee-id %s is also on line %d" % (emp, seen[emp]))
        if problems:
            bad.append("line %d: %s" % (n, "; ".join(problems)))
            continue
        seen[emp] = n
        folders.setdefault(person.lower(), person)
        out.append((n, person, emp))
    if bad:
        raise BatchError("%s has %d bad row%s:\n  %s" % (path, len(bad), "" if len(bad) == 1 else "s",
                                                         "\n  ".join(bad)))
    if not out:
        raise BatchError("%s has a header and no rows" % path)
    return out


def where_argv(args):
    """The global options that name this relay's database, for a command IT can paste."""
    if getattr(args, "pg_conninfo_file", None):
        return "--pg-conninfo-file %s" % shlex.quote(args.pg_conninfo_file)
    return "--data %s" % shlex.quote(args.data)


def _mkdir_private(path):
    os.mkdir(path, 0o700)
    os.chmod(path, 0o700)   # the umask may have narrowed it; never widened


def _write_token(path, token):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, (token + "\n").encode("ascii"))
    finally:
        os.close(fd)


def issue_batch(control, args, rows, out):
    """All or none. ``control`` is the opened storage; ``rows`` from read_employees."""
    tenant = args.tenant
    d = os.path.abspath(args.out_dir)
    if os.path.lexists(d):
        raise BatchError("%s exists; give a new folder (nothing was issued)" % d)
    t = [x for x in control.tenants() if x["id"] == tenant]
    if not t:
        raise BatchError("no such tenant %s (nothing was issued)" % tenant)
    if t[0].get("disabled_at"):
        raise BatchError("tenant %s is disabled (nothing was issued)" % tenant)
    try:
        _mkdir_private(d)
    except OSError as exc:
        raise BatchError("cannot make %s (%s); nothing was issued" % (d, exc.strerror or type(exc).__name__))
    issued = []   # (token, token_id, person, employee)
    done = []
    current = None
    try:
        for i, (n, person, emp) in enumerate(rows):
            current = (n, person, emp)
            folder = os.path.join(d, person)
            if not os.path.isdir(folder):
                _mkdir_private(folder)
            token = control.issue_token(tenant, "relay", emp, host=person)
            info = control.lookup(token)
            issued.append((token, info["token_id"] if info else None, person, emp))
            if info is None:
                raise BatchError("the token just issued for %s is not live" % emp)
            path = os.path.join(folder, emp + TOKEN_SUFFIX)
            _fault("write", i)
            _write_token(path, token)
            done.append((person, emp, path))
    except BaseException as exc:
        still_live = _rollback(control, issued)
        removed = _remove(d)
        n, person, emp = current
        what = str(exc) if isinstance(exc, (BatchError, ValueError)) else "%s: %s" % (
            type(exc).__name__, getattr(exc, "strerror", None) or exc)
        lines = ["stopped at line %d (%s, %s): %s" % (n, person, emp, what)]
        lines.append("revoked %d of %d tokens this run issued; %s" % (
            len(issued) - len(still_live), len(issued),
            "removed %s" % d if removed else "could NOT remove %s: delete it yourself" % d))
        if still_live:
            lines.append("STILL LIVE (revoke each now; the token files are gone):")
            for tid in still_live:
                if tid is None:
                    lines.append("  a token with no id on record: run `python -m relay %s token list %s` and "
                                 "revoke-id every row of this batch" % (where_argv(args), tenant))
                else:
                    lines.append("  %s: python -m relay %s token revoke-id %s %s" % (tid, where_argv(args),
                                                                                    tenant, tid))
        else:
            lines.append("nothing was left behind; fix that (%s), then rerun the same command" % what)
        raise BatchError("\n".join(lines))
    for person, emp, path in done:
        print("%s\t%s\t%s" % (person, emp, path), file=out)
    people = sorted({p for p, _e, _path in done})
    print("issued %d tokens for %d people in %s" % (len(done), len(people), d), file=out)
    print("next: hand each %s/<person> folder to that person privately (it holds their tokens; do not keep a "
          "copy), then each person runs on their laptop: synthetics --home H company join --server URL --tenant "
          "%s --token-dir <their folder> --all-homes --confirm" % (d, tenant), file=out)


def _rollback(control, issued):
    """Revoke every issued token; the ids still live afterwards."""
    still = []
    for i, (token, tid, _person, _emp) in enumerate(issued):
        try:
            _fault("revoke", i)
            control.revoke_token(token)
            if control.lookup(token) is not None:
                still.append(tid)
        except Exception:
            still.append(tid)
    return still


def _remove(d):
    try:
        shutil.rmtree(d)
    except OSError:
        pass
    return not os.path.lexists(d)


# ---- grant-batch ----------------------------------------------------------------------------------------------
def parse_targets(company_mode, projects, project_name_re):
    """[(name, mode)], the company log first when --company is given; BatchError on a bad or repeated project. The CLI
    refuses neither option before this (CD5c c1)."""
    if company_mode is not None and company_mode not in MODES:
        raise BatchError("--company is read or write")
    targets, seen = ([("company", company_mode)] if company_mode is not None else []), set()
    for spec in projects or ():
        name, sep, mode = spec.rpartition(":")
        if not sep or mode not in MODES:
            raise BatchError("--project %s: give NAME:read or NAME:write" % spec)
        if not project_name_re.fullmatch(name) or name == "company":
            raise BatchError("--project %s: a project name is 1-64 of a-z 0-9 _ - (not company; --company sets "
                             "the company log)" % spec)
        if name in seen:
            raise BatchError("--project %s is given twice" % name)
        seen.add(name)
        targets.append((name, mode))
    return targets


def grant_batch(stores, targets, rows, out, lower_hint=None):
    """``stores`` {name: opened log}, every target already checked to exist. Stops at the first error. Never lowers a
    grant (CD5c c2). ``lower_hint`` is the command prefix IT pastes to lower one grant on purpose."""
    current = {name: {g["employee"]: g["mode"] for g in stores[name].grants()} for name, _m in targets}
    done = []
    counts = {"added": 0, "raised": 0, "kept": 0, "unchanged": 0}
    for n, person, emp in rows:
        for name, mode in targets:
            had = current[name].get(emp)
            try:
                if had == mode:
                    status, count = "unchanged", "unchanged"
                elif had is not None and RANK.get(had, 0) > RANK[mode]:
                    status, count = "kept %s (asked %s)" % (had, mode), "kept"
                else:
                    _fault("grant", len(done))
                    stores[name].grant(emp, mode, by="relay-owner")
                    if had is None:
                        status, count = "granted", "added"
                    else:
                        status, count = "changed from %s" % had, "raised"
            except Exception as exc:
                rows_done = ", ".join("line %d %s" % (dn, de) for dn, _dp, de in done) or "none"
                raise BatchError("stopped at line %d (%s, %s) on %s: %s\nrows done: %s\nfix that (%s), then rerun "
                                 "the same command; rows already done show as unchanged"
                                 % (n, person, emp, name, exc, rows_done, exc))
            if count != "kept":
                current[name][emp] = mode
            counts[count] += 1
            print("%s\t%s\t%s\t%s\t%s" % (person, emp, name, mode, status), file=out)
        done.append((n, person, emp))
    print("granted %d employees on %s" % (len(done), ", ".join("%s=%s" % t for t in targets)), file=out)
    print("added %(added)d, raised %(raised)d, kept %(kept)d, unchanged %(unchanged)d" % counts, file=out)
    if counts["kept"]:
        print("kept grants are higher than asked and were left as they are; to lower one on purpose: %s"
              % (lower_hint or "company grant T EMPLOYEE read, or project grant T P EMPLOYEE read"), file=out)
