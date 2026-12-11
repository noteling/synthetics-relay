"""Acceptance PA1 (storage P0 r0 §8, P6): project memory on one relay database through 2 relay copies, 2 hosts.

    RELAY_TEST_PG_BIN=/Applications/Postgres.app/Contents/Versions/18/bin SYNTHETIC_SRC=/path/to/synthetic-checkout \
        python3 scripts/acceptance_projects.py [--appends 200] [--company-appends 5] [--report FILE]

Run from the repository root with psycopg installed (requirements-postgres.txt). SYNTHETIC_SRC must be a clean git
checkout of noteling/synthetic at the PROJECTS_PIN commit: the report records its commit and tree and the relay's
HEAD (c4), and fails if the engine is not the pinned commit. The cluster is a throwaway private one
(tests/pgcluster.py: initdb under /tmp, unix socket only); it never connects to any other Postgres.

Scratch only (c3): everything else lives under one new mkdtemp: two host roots A and B with two real Synthetics homes
each (Store.initialize, company.json and a relay token file, both 0600). The harness refuses to start unless both
roots and all four homes resolve under that directory and outside any `.synthetics` directory; it removes every
SYNTHETICS_* variable from its environment first (the names go in the report), so no live home is ever opened.

The owner sets up with the relay CLI (`migrate`, `project migrate`, `tenant add`, `token issue --host A|B`,
`project add` + `project grant ... write`, `company add` + `company append`). Two copies `serve --insecure-dev`,
both plain at first. Twice, once the log is past a third (then two thirds) of the expected appends, the harness
holds new calls off copy 2 for a second, restarts it with RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND armed and sends
every call to it until the hook fires: right after a project append commits, copy 2 writes the marker (the
committed entry ids, its pid) and holds the answer, and the harness SIGKILLs it there and restarts it plain. So both
kills land mid-load. Otherwise each call goes to a random copy.

Load: 4 employee processes at once (2 per host), each on the engine's real tool path inside a real session run and
RunLease: projecttools.call for board_post, project_memory_append (lessons), team_ask and team_answer, and the
team-ask claim exactly as asks.claim writes it (an `ask_claim` through capture.open_project, with no key). Each
employee's asks are claimed and answered by the next employee (on the other host for two of them). A call that gets
no answer (project_unreachable) is sent again with the same key through the other copy; an unkeyed claim is sent
again as a new append, and never goes to the armed copy (c1 is proved on keyed appends). The
owner appends people to the company log with `company append --key` during the load.

Pass (P0 §8 and the P6 GO conditions c1-c5):
1. no seq gap 1..head, no duplicate entry id (project and company log);
2. every key is stored once with the ids its final answer carried; every keyed operation is in the log exactly
   once (stored rows); a retried key answered with the first answer (replayed, same ids); every ask has at least one
   ask_claim row, all by its named member, and ends answered by that member with exactly one ask_answer row (the
   report counts asks with more than one claim row; that is not a failure);
3. server fold == a fresh re-fold of the server's entries == each host's mirror fold after one drain, for the
   project and the company log;
4. a post from host A that mentions an employee on host B wakes that employee after one drain and board scan on B:
   exactly one board event;
5. after the run ends, an append with it is refused run_inactive, on both hosts;
6. a revoked token gets 401 on its next call, and that home's next drain reads nothing;
c1 both kills caught an append in flight, mid-load: each kill's marker ids are committed rows past its arming point
   and before the head, and at least one key whose first attempt died with the kill was answered through the other
   copy with those same ids (its attempt to copy 2 died with the kill);
c2 appends per copy, per host, per employee and per kind (post, lesson, ask/answer, claim) are all above zero.

Prints one JSON report and `PA1 PASS` or `PA1 FAIL`; the exit code is 0 only on pass.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import acceptance as a1  # noqa: E402  (Copy, the A1 harness's relay copy)
from relay.app import FAULT_ENV  # noqa: E402
from relay.projects import read_pin  # noqa: E402

PROJECT = "pa1"
KINDS = ("post", "lesson", "ask", "claim")      # "ask" counts team_ask and team_answer appends
HOSTS = ("A", "B")
EMPLOYEES = 4                                    # employee i lives on host HOSTS[i // 2]
FAULT = "project_append"
KILLS = 2
CHECKS = ("provenance", "scratch_only", "no_errors", "faults_fired", "kills_mid_load", "inflight_per_kill", "coverage",
          "project_seq_no_gap", "project_ids_unique", "company_seq_no_gap", "company_ids_unique",
          "keys_once_with_final_ids", "ops_once_in_log", "claims_final_state", "retries_replayed_first_answer",
          "fold_project", "fold_company", "mention_wakes_once", "run_end_refused_on_both_hosts",
          "revoked_401", "revoked_drain_reads_nothing")


class ScratchError(Exception):
    """A root or home outside the harness's own scratch directory (c3)."""


def check_scratch(scratch, roots, homes):
    """c3: refuse unless scratch is a real directory outside any `.synthetics` directory and every root and home
    resolves strictly under it."""
    base = os.path.realpath(scratch)
    if not os.path.isdir(base):
        raise ScratchError("scratch %s is not a directory" % scratch)
    if ".synthetics" in base.split(os.sep):
        raise ScratchError("scratch %s is inside a .synthetics directory" % scratch)
    for path in list(roots) + list(homes):
        real = os.path.realpath(path)
        if not real.startswith(base + os.sep):
            raise ScratchError("%s is not under the harness scratch %s" % (path, scratch))
        if ".synthetics" in real.split(os.sep):
            raise ScratchError("%s is inside a .synthetics directory" % path)
    return True


def scrub_environment(environ=None):
    """Remove every SYNTHETICS_* variable (c3); returns the removed names, sorted."""
    environ = os.environ if environ is None else environ
    names = sorted(k for k in environ if k.startswith("SYNTHETICS_"))
    for k in names:
        del environ[k]
    return names


def seq_ok(seqs, head):
    """Check 1: the seqs are exactly 1..head, each once."""
    return sorted(seqs) == list(range(1, head + 1))


def ids_unique(ids):
    return len(ids) == len(set(ids))


def use_engine(src):
    """Import the engine from src and nowhere else (not a PYTHONPATH that names another checkout): src goes right
    after the relay root, whose tests package stays the relay's."""
    while src in sys.path:
        sys.path.remove(src)
    sys.path.insert(sys.path.index(ROOT) + 1, src)


def engine_root():
    import synthetics
    return os.path.dirname(os.path.dirname(os.path.abspath(synthetics.__file__)))


def _git(path, *args):
    res = subprocess.run(["git", "-C", path] + list(args), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, universal_newlines=True)
    return res.stdout.strip() if res.returncode == 0 else None


def provenance(src):
    """c4: the engine commit and tree SYNTHETIC_SRC is, the relay HEAD, and the PROJECTS_PIN commit."""
    pin_commit, _files = read_pin()
    out = {"synthetic_src": src, "engine_commit": _git(src, "rev-parse", "HEAD"),
           "engine_tree": _git(src, "rev-parse", "HEAD^{tree}"),
           "engine_dirty": bool(_git(src, "status", "--porcelain", "--untracked-files=no")),
           "relay_head": _git(ROOT, "rev-parse", "HEAD"), "relay_tree": _git(ROOT, "rev-parse", "HEAD^{tree}"),
           "relay_dirty": bool(_git(ROOT, "status", "--porcelain", "--untracked-files=no")),
           "projects_pin_commit": pin_commit, "engine_imported_from": engine_root()}
    out["ok"] = (out["engine_commit"] == pin_commit and out["engine_tree"] is not None
                 and os.path.realpath(out["engine_imported_from"]) == os.path.realpath(src)
                 and not out["engine_dirty"])
    if out["relay_head"] is None:
        out["relay_head"] = "unknown: %s is not a git checkout (run from one for the evidence run)" % ROOT
    return out


# ---- one employee process ---------------------------------------------------------------------------------------
# Runs with PYTHONPATH=SYNTHETIC_SRC only. argv[1] is its config file (JSON); it writes its result file at the end.
DRIVER = r'''
import json, os, random, sys, time
cfg = json.load(open(sys.argv[1], encoding="utf-8"))
from synthetics.store import Store
from synthetics import capture, projecttools, runlease
from synthetics.projects import ProjectError

home, me, project, urls, ctl = cfg["home"], cfg["me"], cfg["project"], cfg["urls"], cfg["ctl"]
rand = random.Random(cfg["seed"])
out = {"me": me, "ops": [], "errors": [], "end_check": None}


def set_server(i):
    path = os.path.join(home, "company.json")
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump({"server": urls[i], "tenant": cfg["tenant"], "token_file": "relay.token"}, fh)
    os.replace(tmp, path)


def pick(keyed=True):
    if cfg.get("pin_copy1") or os.path.exists(os.path.join(ctl, "hold2")):
        return 0
    if os.path.exists(os.path.join(ctl, "armed")):
        # c1 is proved on keyed appends: an unkeyed claim never goes to the armed copy (its retry cannot replay)
        return 1 if keyed else 0
    return rand.randrange(len(urls))


def attempt(tag, kind, key, fn):
    """One operation; a lost answer is sent again with the same key through the other copy (key None: an unkeyed
    claim, sent again as a new append)."""
    rec = {"op": tag, "kind": kind, "key": key, "attempts": []}
    i = pick(key is not None)
    for _ in range(200):
        set_server(i)
        try:
            res = fn(key)
        except ProjectError as exc:
            if exc.code != "project_unreachable":
                rec["attempts"].append({"copy": i, "error": exc.code})
                rec["final"] = {"error": exc.code, "message": str(exc)[:300]}
                out["ops"].append(rec)
                return None
            rec["attempts"].append({"copy": i, "lost": True,
                                    "why": "429" if "answered 429" in str(exc) else "no answer"})
            if cfg.get("new_key_retry"):
                key = key + "-r"
                rec["key"] = key
            i = (i + 1) % len(urls)
            time.sleep(0.05)
            continue
        ids = list(res.get("ids") or [])
        got = {"copy": i, "ids": ids, "replayed": bool(res.get("replayed"))}
        got.update((k, res[k]) for k in ("batch", "seq_from", "seq_to") if k in res)
        rec["attempts"].append(dict(got))
        rec["final"] = got
        out["ops"].append(rec)
        return res
    rec["final"] = {"error": "gave_up"}
    out["ops"].append(rec)
    return None


def mcp(name, args):
    return lambda key: projecttools.call(store, name, dict(args, key=key))


def claim(ask):
    """Exactly as asks.claim appends it: through the real opener, no key (Codex ruling B, 12-11)."""
    def fn(_key):
        with capture.open_project(store, project) as ps:
            return ps.append([{"kind": "ask_claim", "body": {"ask": ask}}], author=me)
    return fn


seen = {}


def handle_asks(final=False):
    """Claim and answer every ask of the employee whose asks this one handles."""
    path = os.path.join(ctl, "asks-%s.jsonl" % cfg["handles"])
    try:
        with open(path, encoding="utf-8") as fh:
            lines = [l for l in fh.read().split("\n") if l.strip()]
    except FileNotFoundError:
        lines = []
    for line in lines:
        ask = json.loads(line)["ask"]
        if ask in seen:
            continue
        seen[ask] = True
        tag = "%s:claim:%s" % (me, ask)
        attempt(tag, "claim", None, claim(ask))
        tag = "%s:answer:%s" % (me, ask)
        attempt(tag, "ask", "answer-%s" % ask,
                mcp("team_answer", {"project": project, "ask": ask, "body": "pa1 op %s" % tag}))


with Store(home) as st:
    run = st.run_begin()["id"]
set_server(0)
lease = runlease.begin(home, run, renew_seconds=20)
out["lease_active"] = bool(getattr(lease, "active", False))
store = Store(home, run_id=run)
asked = 0
for k in range(cfg["n"]):
    tag = "%s:%d" % (me, k)
    kind = ("post", "lesson", "ask")[k % 3]
    if kind == "post":
        attempt(tag, kind, "post-%d" % k, mcp("board_post", {"project": project, "topic": "pa1 op %s" % tag,
                                                              "body": "pa1 op %s" % tag}))
    elif kind == "lesson":
        attempt(tag, kind, "lesson-%d" % k, mcp("project_memory_append", {"project": project, "entries": [
            {"kind": "lesson", "body": {"statement": "pa1 op %s" % tag, "applies_when": "pa1",
                                        "uncertainty": "none known"}}]}))
    else:
        holder = {}

        def ask_fn(key, holder=holder):
            res = projecttools.call(store, "team_ask", {"project": project, "body": "pa1 op %s" % tag, "key": key})
            holder["ask"] = res["ask"]
            return {"ids": [res["ask"]], "replayed": res.get("replayed")}
        if attempt(tag, kind, "ask-%d" % k, ask_fn) is not None:
            with open(os.path.join(ctl, "asks-%s.jsonl" % me), "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"ask": holder["ask"]}) + "\n")
            asked += 1
    handle_asks()
    time.sleep(rand.uniform(0.0, 2 * cfg["pace"]))
with open(os.path.join(ctl, "done-%s.tmp" % me), "w") as fh:
    json.dump({"asks": asked}, fh)
os.replace(os.path.join(ctl, "done-%s.tmp" % me), os.path.join(ctl, "done-%s" % me))
deadline = time.monotonic() + cfg["timeout"]
while time.monotonic() < deadline:
    handle_asks()
    done = os.path.join(ctl, "done-%s" % cfg["handles"])
    if os.path.exists(done) and len(seen) >= json.load(open(done))["asks"]:
        handle_asks()
        break
    time.sleep(0.1)
else:
    out["errors"].append("asks of %s not all handled by the deadline" % cfg["handles"])
# Check 5: the run ends (the server's lease first, as the engine's finally does), then an append with it.
lease.end()
store.close()
with Store(home) as st:
    st.run_finish(run, "pa1 load done")
if cfg.get("end_check"):
    set_server(0)
    stale = Store(home, run_id=run)
    try:
        for n in range(60):           # a 429 or a lost answer is not the refusal: same key again
            try:
                projecttools.call(stale, "board_post", {"project": project, "topic": "after end", "body": "x",
                                                        "key": "after-end"})
                out["end_check"] = {"refused": None, "tries": n + 1}
                break
            except ProjectError as exc:
                out["end_check"] = {"refused": exc.code, "tries": n + 1}
                if exc.code != "project_unreachable":
                    break
                time.sleep(1.0)
    finally:
        stale.close()
with open(cfg["out"] + ".tmp", "w", encoding="utf-8") as fh:
    json.dump(out, fh)
os.replace(cfg["out"] + ".tmp", cfg["out"])
'''


class PA1(object):
    def __init__(self, cluster, src, appends, company_appends, seed, timeout, logdir, scratch, mutant=None,
                 pace=0.25):
        self.cluster, self.src, self.n, self.k = cluster, src, appends, company_appends
        self.pace = pace
        self.seed, self.timeout, self.logdir, self.scratch = seed, timeout, logdir, scratch
        self.mutant = mutant or {}
        self.rand = random.Random(seed)
        self.errors = []
        self.faults = []
        self.company_keys = []
        self.roots = {h: os.path.join(scratch, "host" + h) for h in HOSTS}
        self.homes = [os.path.join(self.roots[HOSTS[i // 2]], "emp%d" % (i + 1)) for i in range(EMPLOYEES)]
        check_scratch(scratch, self.roots.values(), self.homes)     # c3: before anything is made
        self.ctl = os.path.join(scratch, "ctl")
        os.mkdir(self.ctl, 0o700)

    # ---- the owner -----------------------------------------------------------------------------------------
    def _conninfo(self, name, dsn):
        path = os.path.join(self.scratch, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(dsn + "\n")
        return path

    def env(self):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith("SYNTHETICS_") and k not in dict(FAULT_ENV).values()}
        env["PYTHONPATH"] = os.pathsep.join([ROOT, self.src])
        return env

    def cli(self, *argv, stdin=None):
        res = subprocess.run([sys.executable, "-m", "relay", "--pg-conninfo-file", self.owner_file] + list(argv),
                             cwd=ROOT, env=self.env(), input=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             universal_newlines=True, timeout=120)
        if res.returncode != 0:
            raise RuntimeError("relay %s: %s" % (" ".join(argv[:2]), res.stderr[-400:]))
        return res.stdout

    def json_file(self, name, data):
        path = os.path.join(self.scratch, name)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(data, fh)
        return path

    def setup(self):
        from synthetics.projectstore import postgres as epg
        from synthetics.store import Store
        from relay.storage import postgres as pg
        self.db = self.cluster.new_database()
        with self.cluster.connect(self.db) as conn:
            for statement in epg.BOOTSTRAP_SQL:
                conn.execute(statement)
        self.owner_file = self._conninfo("owner.conninfo", self.cluster.dsn(self.db, pg.OWNER_ROLE))
        self.app_file = self._conninfo("app.conninfo", self.cluster.dsn(self.db, pg.APP_ROLE))
        self.cli("migrate")
        self.cli("project", "migrate")
        self.tenant = self.cli("tenant", "add", "pa1").strip()
        self.ids, self.tokens = [], []
        for i, home in enumerate(self.homes):
            os.makedirs(os.path.dirname(home), 0o700, exist_ok=True)
            with Store(home) as store:
                store.initialize("PA1 employee %d" % (i + 1), "tester")
                self.ids.append(store.identity()["id"])
            token = self.cli("token", "issue", self.tenant, "relay", self.ids[i], "--host", HOSTS[i // 2]).strip()
            self.tokens.append(token)
            fd = os.open(os.path.join(home, "relay.token"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as fh:
                fh.write(token + "\n")
        self.cli("project", "add", self.tenant, PROJECT)
        for emp in self.ids:
            self.cli("project", "grant", self.tenant, PROJECT, emp, "write")
        self.cli("company", "add", self.tenant)
        people = [{"kind": "person", "body": {"id": emp, "name": "PA1 employee %d" % (i + 1), "kind": "employee",
                                              "source": "pa1", "certainty": "stated"}}
                  for i, emp in enumerate(self.ids)]
        self.cli("company", "append", self.tenant, self.json_file("people.json", people), "--by", "pa1-owner",
                 "--key", "pa1-people")
        self.copies = [a1.Copy(i + 1, self.app_file, 10, self.logdir) for i in range(2)]
        self.victim = self.copies[1]
        self.markers = [os.path.join(self.scratch, "fault-%d.json" % (n + 1)) for n in range(KILLS)]
        for i, home in enumerate(self.homes):
            self.set_server(i, 0)

    def set_server(self, i, copy):
        path = os.path.join(self.homes[i], "company.json")
        tmp = path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            json.dump({"server": self.copies[copy].url, "tenant": self.tenant, "token_file": "relay.token"}, fh)
        os.replace(tmp, path)

    def start_copy(self, copy, marker=None):
        copy.pythonpath = (self.src,)          # the copies serve project memory: the engine at PROJECTS_PIN
        copy.start(FAULT if marker else None, marker)

    @staticmethod
    def retrying(fn, tries=60):
        """The harness's own engine calls: a lost answer or a 429 (both project_unreachable) is sent again, with
        the same key where the call has one."""
        from synthetics.projects import ProjectError
        for n in range(tries):
            try:
                return fn()
            except ProjectError as exc:
                if exc.code != "project_unreachable" or n == tries - 1:
                    raise
                time.sleep(1.0)

    # ---- host side, in this process -------------------------------------------------------------------------
    def drain_and_scan(self, i, scan=True):
        from synthetics import board, projectmirror
        from synthetics.store import Store
        with Store(self.homes[i]) as store:
            for _ in range(60):          # one drain; a 429 or a copy being restarted is not a drain
                mirror = projectmirror.drain(store, force=True)
                if not mirror.get("error") and not mirror.get("failed"):
                    break
                time.sleep(1.0)
            created = board.scan(store, heads=mirror.get("heads")) if scan and "heads" in mirror else []
        return mirror, created

    def board_events(self, i):
        from synthetics.store import Store
        with Store(self.homes[i]) as store:
            rows = [json.loads(r[0]) for r in store.db.execute("SELECT data FROM events ORDER BY seq")]
        return [e for e in rows if str(e.get("source") or "").startswith("board:")]

    # ---- the load -------------------------------------------------------------------------------------------
    def head(self):
        with self.cluster.connect(self.db) as conn:
            row = conn.execute("SELECT head_seq FROM projects.projects WHERE tenant_id = %s AND name = %s",
                               (self.tenant, PROJECT)).fetchone()
        return int(row[0]) if row else 0

    def arm_at(self, n):
        """Kill n+1 is armed once the log is past (n+1)/(KILLS+1) of the expected appends, so both land mid-load
        with every employee appending (each employee makes n operations and claims and answers a third as many)."""
        expected = EMPLOYEES * (self.n + 2 * (self.n // 3))
        return (n + 1) * expected // (KILLS + 1)

    def controller(self, deadline, drivers_done):
        for n in range(KILLS):
            marker = self.markers[n]
            threshold = self.arm_at(n)
            while self.head() < threshold:
                if time.monotonic() > deadline or drivers_done.is_set():
                    self.faults.append({"kill": n + 1, "fired": False, "armed": False, "threshold": threshold})
                    return
                time.sleep(0.05)
            # Copy 2 serves plain until here: hold new calls off it, let its last answers leave, restart it armed.
            open(os.path.join(self.ctl, "hold2"), "w").close()
            time.sleep(0.5)
            self.victim.stop()
            self.start_copy(self.victim, marker)
            armed_head = self.head()
            open(os.path.join(self.ctl, "armed"), "w").close()
            os.unlink(os.path.join(self.ctl, "hold2"))
            while not os.path.exists(marker):
                if time.monotonic() > deadline or drivers_done.is_set():
                    self._disarm()
                    self.faults.append({"kill": n + 1, "fired": False, "threshold": threshold})
                    return
                time.sleep(0.02)
            self._disarm()
            with open(marker, encoding="utf-8") as fh:
                info = json.load(fh)
            pid = self.victim.proc.pid
            if info["pid"] != pid:
                raise RuntimeError("marker pid %s is not the victim %s" % (info["pid"], pid))
            self.victim.kill()
            self.faults.append({"kill": n + 1, "fired": True, "pid": pid, "ids": info["ids"], "threshold": threshold,
                                "armed_at_head": armed_head})
            self.start_copy(self.victim)

    def _disarm(self, *names):
        for name in names or ("armed",):
            try:
                os.unlink(os.path.join(self.ctl, name))
            except FileNotFoundError:
                pass

    def owner_appends(self, drivers_done):
        for n in range(self.k):
            if drivers_done.is_set():
                break
            key = "pa1-company-%d" % n
            body = [{"kind": "person", "body": {"id": "pa1-person-%d" % n, "name": "PA1 person %d" % n,
                                                "kind": "human", "source": "pa1", "certainty": "stated"}}]
            try:
                self.cli("company", "append", self.tenant, self.json_file("company-%d.json" % n, body), "--by",
                         "pa1-owner", "--key", key)
                self.company_keys.append(key)
            except Exception as exc:  # noqa: BLE001 - reported
                self.errors.append("company append %d: %s" % (n, exc))
            time.sleep(0.3)

    def run_load(self):
        for c in self.copies:
            self.start_copy(c)
        for i in range(EMPLOYEES):                       # board scan cursors start before the load
            self.drain_and_scan(i)
        procs, outs = [], []
        for i, home in enumerate(self.homes):
            out = os.path.join(self.ctl, "out-%d.json" % (i + 1))
            cfg = {"home": home, "me": self.ids[i], "project": PROJECT, "tenant": self.tenant, "ctl": self.ctl,
                   "urls": [c.url for c in self.copies], "n": self.n, "seed": self.seed * 10 + i,
                   "handles": self.ids[(i - 1) % EMPLOYEES], "timeout": self.timeout, "out": out,
                   "pace": self.pace,
                   "end_check": True,
                   "new_key_retry": bool(self.mutant.get("new_key_retry")),
                   "pin_copy1": bool(self.mutant.get("pin_copy1"))}
            path = self.json_file("driver-%d.json" % (i + 1), cfg)
            log = open(os.path.join(self.logdir, "driver-%d.log" % (i + 1)), "w")
            procs.append(subprocess.Popen([sys.executable, "-c", DRIVER, path], cwd=self.scratch, env=dict(
                self.env(), PYTHONPATH=self.src), stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT))
            log.close()
            outs.append(out)
        deadline = time.monotonic() + self.timeout
        drivers_done = threading.Event()
        ctl_errors = []

        def ctl_body():
            try:
                self.controller(deadline, drivers_done)
            except Exception as exc:  # noqa: BLE001 - reported
                ctl_errors.append("controller: %s: %s" % (type(exc).__name__, exc))
        ctl = threading.Thread(target=ctl_body, daemon=True)
        owner = threading.Thread(target=self.owner_appends, args=(drivers_done,), daemon=True)
        started = time.monotonic()
        ctl.start()
        owner.start()
        for p in procs:
            try:
                p.wait(max(1.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                self.errors.append("employee process %d timed out" % p.pid)
        drivers_done.set()
        ctl.join(30)
        owner.join(120)
        self._disarm("armed", "hold2")
        self.errors.extend(ctl_errors)
        self.results = []
        for i, out in enumerate(outs):
            try:
                with open(out, encoding="utf-8") as fh:
                    self.results.append(json.load(fh))
            except (OSError, ValueError) as exc:
                self.errors.append("employee %d wrote no result (%s); see driver-%d.log" % (i + 1, exc, i + 1))
                self.results.append({"me": self.ids[i], "ops": [], "errors": [], "end_check": None})
            self.errors.extend("employee %d: %s" % (i + 1, e) for e in self.results[-1].get("errors") or [])
            for op in self.results[-1]["ops"]:
                if "error" in op.get("final", {}):
                    self.errors.append("employee %d op %s: %s" % (i + 1, op["op"], op["final"]))
        return time.monotonic() - started

    # ---- after the load -------------------------------------------------------------------------------------
    def rows(self, project):
        with self.cluster.connect(self.db) as conn:
            entries = conn.execute("SELECT seq, id, kind, author, body FROM projects.entries WHERE tenant_id = %s "
                                   "AND project = %s ORDER BY seq", (self.tenant, project)).fetchall()
            keys = conn.execute("SELECT key, ids FROM projects.keys WHERE tenant_id = %s AND project = %s",
                                (self.tenant, project)).fetchall()
            head = conn.execute("SELECT head_seq FROM projects.projects WHERE tenant_id = %s AND name = %s",
                                (self.tenant, project)).fetchone()
        return entries, {k: json.loads(v) for k, v in keys}, int(head[0]) if head else 0

    @staticmethod
    def same_answer(stored, final):
        """The stored first answer (keys.ids: {batch, ids, seq_from, seq_to}) and an answer a call got: the same
        ids, and the same batch and seqs where the tool returns them (team_ask returns only the ask id)."""
        if not isinstance(stored, dict) or stored.get("ids") != final.get("ids"):
            return False
        return all(stored.get(k) == final[k] for k in ("batch", "seq_from", "seq_to") if k in final)

    def folds(self):
        """Check 3: server fold, fresh re-fold of the server's entries, each host's mirror fold after one drain."""
        from synthetics import projectmirror, remoteproject
        from synthetics.projectmirror import CompanyMirrorStore, MirrorStore
        out = {}
        self.server_state = {}
        for i in range(EMPLOYEES):
            if not (self.mutant.get("skip_last_drain_b") and HOSTS[i // 2] == "B"):
                self.drain_and_scan(i, scan=False)
        cfg = remoteproject.load_config(self.homes[0])
        rp = remoteproject.RemoteProject(cfg, PROJECT, me=self.ids[0])
        rc = remoteproject.RemoteCompany(cfg, me=self.ids[0])
        fresh = tempfile.mkdtemp(prefix="fresh-", dir=self.scratch)
        for name, remote, store_cls in ((PROJECT, rp, MirrorStore), ("company", rc, CompanyMirrorStore)):
            server = self.retrying(remote.state)
            rows = self.retrying(lambda: remote.entries_after(0, with_bytes=True))
            path = os.path.join(fresh, name + ".sqlite3")
            with (store_cls(path) if store_cls is CompanyMirrorStore else store_cls(path, name)) as ms:
                ms.apply(rows, 0)
                refold = ms.state()
            hosts = {}
            for h in HOSTS:
                if name == PROJECT:
                    mpath = os.path.join(self.roots[h], "projects", PROJECT, projectmirror.MIRROR_FILE)
                    with MirrorStore(mpath, PROJECT) as ms:
                        hosts[h] = ms.state()
                else:
                    st = projectmirror.company_state(self.homes[HOSTS.index(h) * 2])
                    st.pop("mirror", None)
                    hosts[h] = st
            canon = lambda x: json.dumps(x, sort_keys=True, default=str)  # noqa: E731
            self.server_state[name] = server
            out[name] = {"server_eq_refold": canon(server) == canon(refold),
                         "hosts_eq_server": {h: canon(hosts[h]) == canon(server) for h in HOSTS},
                         "entries": len(rows)}
            if canon(server) != canon(refold) or any(canon(hosts[h]) != canon(server) for h in HOSTS):
                out[name]["diff_keys"] = sorted(k for k in set(server) | set(refold) | set(hosts["A"]) |
                                                set(hosts["B"]) if len({canon(server.get(k)), canon(refold.get(k)),
                                                                        canon(hosts["A"].get(k)),
                                                                        canon(hosts["B"].get(k))}) > 1)
        shutil.rmtree(fresh, True)
        return out

    def mention(self):
        """Check 4: employee 1 (host A) posts mentioning employee 3 (host B); one drain and board scan on B."""
        from synthetics import projecttools, runlease
        from synthetics.store import Store
        poster, target = 0, 2
        before = len(self.board_events(target))
        with Store(self.homes[poster]) as st:
            run = st.run_begin()["id"]
        lease = runlease.begin(self.homes[poster], run, renew_seconds=3600)
        try:
            with Store(self.homes[poster], run_id=run) as store:
                res = self.retrying(lambda: projecttools.call(store, "board_post", {
                    "project": PROJECT, "topic": "pa1 mention", "body": "for host B",
                    "mentions": [self.ids[target]], "key": "mention"}))
        finally:
            lease.end()
            with Store(self.homes[poster]) as st:
                st.run_finish(run, "pa1 mention")
        created = []
        if not self.mutant.get("skip_scan_b"):
            _mirror, created = self.drain_and_scan(target)
        events = self.board_events(target)[before:]
        return {"post": res["ids"], "created": created, "board_events": len(events),
                "event_external_ids": [e.get("external_id") for e in events],
                "ok": len(events) == 1 and len(created) == 1 and events[0].get("external_id") == res["ids"][0]}

    def revoke(self):
        """Check 6: revoke employee 4's token (host B); its next call is 401, its next drain reads nothing."""
        from synthetics import projectmirror, remoteproject
        from synthetics.projects import ProjectError
        from synthetics.store import Store
        i = 3
        if not self.mutant.get("skip_revoke"):
            self.cli("token", "revoke", stdin=self.tokens[i] + "\n")
        cfg = remoteproject.load_config(self.homes[i])
        try:
            remoteproject.call(cfg, "GET", "/v1/project")
            call = "answered"
        except ProjectError as exc:
            call = exc.code
        with Store(self.homes[i]) as store:
            drained = projectmirror.drain(store, force=True)
            names = projectmirror.mirror_names(store)
        nothing = (drained.get("updated") == [] and not drained.get("failed") and names == []
                   and drained.get("company") == "absent")
        return {"call": call, "status_401": call == "project_unauthorized", "drain": drained,
                "mirror_names": names, "reads_nothing": nothing}

    def check(self, seconds):
        fold = self.folds()  # first: the claims check reads the server's fold (self.server_state)
        entries, keys, head = self.rows(PROJECT)
        centries, ckeys, chead = self.rows("company")
        by_id = {e[1]: e for e in entries}
        ops = [op for r in self.results for op in r["ops"]]
        me_of = {emp: i for i, emp in enumerate(self.ids)}
        # c2 coverage: the copy that answered, per host, employee and kind
        cells = {"copy": {"1": 0, "2": 0}, "host": {h: 0 for h in HOSTS},
                 "employee": {str(i + 1): 0 for i in range(EMPLOYEES)}, "kind": {k: 0 for k in KINDS}}
        for r in self.results:
            i = me_of.get(r["me"])
            for op in r["ops"]:
                f = op.get("final") or {}
                if "ids" not in f:
                    continue
                cells["copy"][str(f["copy"] + 1)] += 1
                cells["host"][HOSTS[i // 2]] += 1
                cells["employee"][str(i + 1)] += 1
                cells["kind"][op["kind"]] += 1
        # check 2, on the stored rows: every key once with the ids its final answer carried; every operation in
        # exactly one entry; every replayed answer is the first answer (the stored one)
        def full(op):
            return None if op["kind"] == "claim" else "mcp:%s:%s" % (op["op"].split(":")[0], op["key"])
        done = [op for op in ops if "ids" in (op.get("final") or {})]
        keys_ok = bool(done) and all(self.same_answer(keys.get(full(op)), op["final"]) for op in done
                                     if op["kind"] != "claim")
        retried = [op for op in ops if len(op["attempts"]) > 1]
        replayed = [op for op in done if op["final"].get("replayed")]
        tagged = {}
        for e in entries:
            try:
                body = json.loads(e[4])
            except ValueError:
                continue
            words = set(" ".join(str(body.get(f) or "") for f in ("topic", "statement", "body")).split())
            for word in words:
                if word.startswith("employee-") and ":" in word:
                    tagged[word] = tagged.get(word, 0) + 1
        ops_once = bool(done) and all(tagged.get(op["op"], 0) == 1 for op in done if op["kind"] != "claim")
        # claims (Codex ruling B): unkeyed, so judged by each ask's final state, not counted once
        claim_rows, answer_rows = {}, {}
        for e in entries:
            if e[2] in ("ask_claim", "ask_answer"):
                body = json.loads(e[4])
                rows = claim_rows if e[2] == "ask_claim" else answer_rows
                rows.setdefault(body.get("ask"), []).append(body.get("member") or e[3])
        claim_ops = [op for op in ops if op["kind"] == "claim"]
        server_asks = (self.server_state.get(PROJECT) or {}).get("asks") or {}
        claim_final = {}
        for op in claim_ops:
            member, ask = op["op"].split(":claim:")
            state = server_asks.get(ask) or {}
            claim_final[ask] = {
                "member": member, "claim_rows": len(claim_rows.get(ask, [])),
                "claimed_by": sorted(set(claim_rows.get(ask, []))), "answered_by": answer_rows.get(ask, []),
                "final": {k: state.get(k) for k in ("state", "holder")},
                "answer_by": (state.get("answer") or {}).get("by"),
                "ok": ("ids" in (op.get("final") or {}) and member in claim_rows.get(ask, [])
                       and set(claim_rows.get(ask, [])) == {member}
                       and answer_rows.get(ask) == [member]
                       and state.get("state") == "answered" and state.get("holder") == member
                       and (state.get("answer") or {}).get("by") == member)}
        claims_final = bool(claim_ops) and all(v["ok"] for v in claim_final.values())
        multi_claim = sorted(a for a, v in claim_final.items() if v["claim_rows"] > 1)
        claim_ids = {e[1] for e in entries if e[2] == "ask_claim"}
        keyed_claim_rows = sum(1 for v in keys.values() if isinstance(v, dict) and set(v.get("ids") or []) & claim_ids)
        # c1: in-flight proof per kill
        inflight = []
        for f in self.faults:
            if not f.get("fired"):
                continue
            hit = [op for op in ops if set((op.get("final") or {}).get("ids") or []) & set(f["ids"])
                   and any(a.get("copy") == 1 and a.get("why") == "no answer" for a in op["attempts"])]
            for op in hit:
                stored = keys.get(full(op))
                died = [a for a in op["attempts"] if a.get("copy") == 1 and a.get("why") == "no answer"][0]
                inflight.append({"kill": f["kill"], "op": op["op"], "kind": op["kind"], "key": full(op),
                                 "attempts": op["attempts"], "first": died, "answer": op["final"],
                                 "marker_ids": f["ids"],
                                 "stored_ids": stored,
                                 "committed": bool(f["ids"]) and all(x in by_id for x in f["ids"]),
                                 "same": (op["final"].get("replayed") is True and self.same_answer(stored, op["final"])
                                          and op["final"]["ids"] == f["ids"]
                                          and op["final"]["copy"] != died["copy"])})
        for f in self.faults:
            f["marker_seqs"] = [by_id[x][0] for x in f.get("ids") or [] if x in by_id]
        # mid-load, judged on the final log, not on the arming point: kill k's append lies past k/(2(KILLS+1)) of
        # the head (half way to where it is armed) and before the head, and the kills are in order
        mid_load = len(self.faults) == KILLS and all(
            f.get("fired") and f["marker_seqs"] and min(f["marker_seqs"]) * 2 * (KILLS + 1) >= f["kill"] * head
            and max(f["marker_seqs"]) < head for f in self.faults) and \
            [f["marker_seqs"] for f in self.faults] == sorted(f["marker_seqs"] for f in self.faults)
        per_kill = {n + 1: [x for x in inflight if x["kill"] == n + 1 and x["committed"] and x["same"]]
                    for n in range(KILLS)}
        end = {}
        for r in self.results:
            i = me_of.get(r["me"])
            if r.get("end_check") is not None:
                end.setdefault(HOSTS[i // 2], []).append((r.get("end_check") or {}).get("refused"))
        mention = self.mention()
        revoke = self.revoke()
        checks = {
            "provenance": self.prov["ok"],
            "scratch_only": True,
            "no_errors": not self.errors,
            "faults_fired": len(self.faults) == KILLS and all(f.get("fired") for f in self.faults),
            "kills_mid_load": mid_load,
            "inflight_per_kill": all(len(v) >= 1 for v in per_kill.values()) and sum(map(len, per_kill.values()))
            >= KILLS,
            "coverage": all(n > 0 for cell in cells.values() for n in cell.values()),
            "project_seq_no_gap": seq_ok([e[0] for e in entries], head),
            "project_ids_unique": ids_unique([e[1] for e in entries]),
            "company_seq_no_gap": seq_ok([e[0] for e in centries], chead),
            "company_ids_unique": ids_unique([e[1] for e in centries]),
            "keys_once_with_final_ids": keys_ok,
            "ops_once_in_log": ops_once,
            "claims_final_state": claims_final,
            "retries_replayed_first_answer": len(replayed) >= KILLS and all(
                self.same_answer(keys.get(full(op)), op["final"]) for op in replayed),
            "fold_project": fold[PROJECT]["server_eq_refold"] and all(fold[PROJECT]["hosts_eq_server"].values()),
            "fold_company": fold["company"]["server_eq_refold"] and all(fold["company"]["hosts_eq_server"].values()),
            "mention_wakes_once": mention["ok"],
            "run_end_refused_on_both_hosts": set(end) == set(HOSTS) and all(
                v and all(x == "run_inactive" for x in v) for v in end.values()),
            "revoked_401": revoke["status_401"],
            "revoked_drain_reads_nothing": revoke["reads_nothing"],
        }
        report = {"appends_per_employee": self.n, "company_appends": len(self.company_keys), "seconds":
                  round(seconds, 1), "provenance": self.prov, "env_removed": self.env_removed,
                  "project_head": head, "company_head": chead, "operations": len(ops),
                  "lost_attempts": sum(1 for op in ops for a in op["attempts"] if a.get("lost")),
                  "pace_s": self.pace,
                  "lost_429": sum(1 for op in ops for a in op["attempts"] if a.get("why") == "429"),
                  "retried_ops": len(retried), "replayed_ops": len(replayed), "coverage": cells, "faults": self.faults,
                  "inflight": inflight,
                  "claims": {"note": "each ask_claim is sent as the engine's asks.claim sends it: no key, through "
                             "capture.open_project; a retry after a lost answer appends a second claim row (it "
                             "renews the claim). Never sent to the armed copy.", "asks": len(claim_ops),
                             "asks_with_more_than_one_claim_row": len(multi_claim),
                             "claim_rows": len(claim_ids), "claim_rows_stored_under_a_key": keyed_claim_rows,
                             "multi_claim_asks": multi_claim[:50],
                             "failed": sorted(a for a, v in claim_final.items() if not v["ok"])[:50],
                             "failed_detail": [dict(v, ask=a) for a, v in sorted(claim_final.items())
                                               if not v["ok"]][:5]}, "fold": fold, "mention": mention,
                  "run_end": end, "revoke": revoke, "errors": self.errors[:20], "checks": checks}
        return all(checks.values()), report

    def stop(self):
        for c in getattr(self, "copies", []):
            c.stop()


def run(cluster, src, appends=200, company_appends=5, seed=1211, timeout=1800, logdir=None, mutant=None,
        scratch_parent=None, keep=False, pace=0.25):
    """One PA1 run: (ok, report). The scratch directory is removed at the end unless keep; logdir (the copies' and
    employees' logs) defaults to a directory inside it."""
    removed = scrub_environment()
    use_engine(os.path.abspath(src))
    scratch = tempfile.mkdtemp(prefix="pa1-", dir=scratch_parent)
    if logdir is None:
        logdir = os.path.join(scratch, "logs")
        os.mkdir(logdir, 0o700)
    h = PA1(cluster, os.path.abspath(src), appends, company_appends, seed, timeout, logdir, scratch, mutant, pace)
    h.env_removed = removed
    h.prov = provenance(h.src)
    try:
        h.setup()
        seconds = h.run_load()
        ok, report = h.check(seconds)
    finally:
        h.stop()
        if getattr(h, "db", None):
            cluster.drop_database(h.db)
        if not keep:
            shutil.rmtree(scratch, True)
    report["scratch"] = scratch if keep else "removed"
    return ok, report


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--appends", type=int, default=200, help="operations per employee (4 employees)")
    p.add_argument("--company-appends", type=int, default=5)
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--seed", type=int, default=1211)
    p.add_argument("--logdir", help="copy and employee logs (default: the scratch directory, removed at the end)")
    p.add_argument("--report", help="also write the JSON report here")
    p.add_argument("--pace", type=float, default=0.25, help="mean pause in seconds between one employee's "
                   "operations (default 0.25)")
    p.add_argument("--keep", action="store_true", help="keep the scratch directory (homes, roots) for inspection")
    p.add_argument("--synthetic-src", default=os.environ.get("SYNTHETIC_SRC"),
                   help="clean git checkout of noteling/synthetic at the PROJECTS_PIN commit (default $SYNTHETIC_SRC)")
    args = p.parse_args(argv)
    if not args.synthetic_src:
        raise SystemExit("acceptance_projects: needs --synthetic-src or SYNTHETIC_SRC")
    src = os.path.abspath(args.synthetic_src)
    top = _git(src, "rev-parse", "--show-toplevel")
    if not top or os.path.realpath(top) != os.path.realpath(src):  # an archive export has no .git (c4 would fail)
        raise SystemExit("acceptance_projects: SYNTHETIC_SRC %s is not a git checkout of noteling/synthetic (an "
                         "archive export has no .git): give a clean clone at the PROJECTS_PIN commit, which the "
                         "provenance check (c4) needs" % src)
    use_engine(src)
    from tests import pgcluster
    reason = pgcluster.skip_reason()
    if reason:
        raise SystemExit("acceptance_projects: " + reason)
    ok, report = run(pgcluster.cluster(), src, args.appends, args.company_appends, args.seed, args.timeout,
                     logdir=args.logdir, keep=args.keep, pace=args.pace)
    text = json.dumps(report, indent=2, sort_keys=True, default=str)
    print(text)
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    print("PA1 %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
