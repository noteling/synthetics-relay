"""Owner-only project comparison. Never stage an export or invoke import."""
from itertools import combinations


def _unique(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate")
        result[key] = value
    return result


def _file(service, projectpush, project, name, path):
    try:
        bundle = projectpush.read_bundle(path)
        if bundle["header"]["project"] != project:
            raise SystemExit("project preflight: %s project mismatch" % name)
        # Match PROJECTS_PIN import_project_bundle, including canonical body and source bytes.
        rows = []
        for e in bundle["entries"]:
            data = e["bytes"] if e["kind"] == "source" else b""
            data.decode("utf-8")
            rows.append((service._row(e), data))
        grants = _unique((g["employee"], g["mode"]) for g in bundle["grants"])
        keys = _unique((k["key"], (k["payload"], k["ids"])) for k in bundle["keys"])
        if not rows:
            raise ValueError("empty")
        return rows, grants, keys
    except OSError:
        raise SystemExit("project preflight: %s not readable" % name)
    except (service.ProjectError, ValueError, KeyError, AttributeError, TypeError, IndexError, RecursionError):
        raise SystemExit("project preflight: %s invalid bundle" % name)


def _server(service, conninfo, tenant, project, *, reuse):
    try:
        ps = service.open_server_project(conninfo, tenant, project, create=False)
    except LookupError as exc:
        if not str(exc).startswith("unknown_project:"):
            raise
        return None
    try:
        # Same consistent, rolled-back read as engine export, before export transforms redactions.
        snapshot = service._server_rows(ps.backend)
    finally:
        ps.close()
    if reuse and not snapshot["grants_on"]:
        raise SystemExit("project preflight: stop; server grants not enforced")
    return ([(r, snapshot["sources"].get(r[1], b"")) for r in snapshot["rows"]],
            {employee: mode for employee, mode, *_ in snapshot["grants"]},
            {k: (payload, ids) for k, payload, ids in snapshot["keys"]})


def _compare(left, right):
    a, b = left[0], right[0]
    shared = 0
    for one, two in zip(a, b):
        if one != two:
            break
        shared += 1
    conflict = shared < min(len(a), len(b))
    if conflict:
        relation = "divergent at seq %d" % (shared + 1)
    elif len(a) == len(b):
        relation = "equal"
    else:
        relation = "%s is prefix" % ("left" if len(a) < len(b) else "right")
    parts = ["%s (%d shared)" % (relation, shared)]
    for kind, x, y in zip(("grant", "key"), left[1:], right[1:]):
        different = sum(x[k] != y[k] for k in x.keys() & y.keys())
        conflict |= bool(different)
        parts.append("%s conflicts %d, left-only %d, right-only %d" %
                     (kind, different, len(x.keys() - y.keys()), len(y.keys() - x.keys())))
    return "; ".join(parts), conflict


def report(service, conninfo, args, out):
    from synthetics import projectpush
    if not all(hasattr(service, attr) for attr in ("_row", "_server_rows", "open_server_project")):
        raise SystemExit("project preflight: use the engine at PROJECTS_PIN")
    histories = {}
    server = _server(service, conninfo, args.tenant, args.project, reuse=args.reuse)
    if server is not None:
        histories["server"] = server
    for i, path in enumerate(args.files, 1):
        name = "file%d" % i
        histories[name] = _file(service, projectpush, args.project, name, path)
    if server is None:
        print("server missing", file=out)
    for name, (rows, grants, keys) in histories.items():
        print("%s head %d grants %d keys %d" % (name, len(rows), len(grants), len(keys)), file=out)
    failures = []
    for left, right in combinations(histories, 2):
        result, conflict = _compare(histories[left], histories[right])
        line = "%s vs %s: %s" % (left, right, result)
        print(line, file=out)
        if conflict:
            failures.append(line)
    if failures:
        raise SystemExit("project preflight: stop; first conflict: " + failures[0])
    if args.reuse:
        # Pairwise comparison already excluded forks and mismatched values.
        if server is None:
            raise SystemExit("project preflight: stop; server missing")
        rows, grants, keys = server
        for name, (log, modes, retries) in histories.items():
            if len(log) != len(rows):
                raise SystemExit("project preflight: stop; %s log length differs from server" % name)
            if modes.keys() - grants.keys():
                raise SystemExit("project preflight: stop; server missing grant from %s" % name)
            if retries.keys() - keys.keys():
                raise SystemExit("project preflight: stop; server missing key from %s" % name)
        print("Read only. Review server-only grants and keys. For these files skip import; "
              "confirm each unchanged laptop with its own file.", file=out)
        return
    print("Read only. Review grants and keys before selecting one history. No merge or import performed.", file=out)
