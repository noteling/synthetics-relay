"""Acceptance A1/A2 (P0 r1 §7, slice S4): several relay copies on one Postgres, one copy killed twice.

    RELAY_TEST_PG_BIN=/Applications/Postgres.app/Contents/Versions/18/bin \
        python3 scripts/acceptance.py [--pairs 20] [--messages 2000] [--copies 3] [--lease-s 10] [--report FILE]

Run from the repository root with psycopg installed (requirements-postgres.txt). It starts its own throwaway
private cluster (tests/pgcluster.py: initdb under /tmp, unix socket only) and never connects to any other
Postgres. The copies are `serve --insecure-dev` on 127.0.0.1 with the relay_app login.

A1: `pairs` sender/receiver employee pairs send `messages` messages in all through random copies, in batches of
1-10; receivers poll random copies and keep a fake home that dedups by message id (a second copy of an id is acked
`duplicate` with the first event id). Copy 2 starts with RELAY_TEST_PAUSE_AFTER_PICKUP: right after a pickup
commits it pauses, and the harness SIGKILLs it there (the response never leaves), restarts it with
RELAY_TEST_PAUSE_AFTER_SEND, SIGKILLs it again right after a send batch commits, and restarts it plain. A sender
that gets no answer sends the same batch again through another copy. So that both faults fire at any size, while
a fault is armed and not yet fired every request of that kind (pickups, then sends) goes to copy 2, and each sender
holds its last batch until the send fault is armed (or the controller is done).

Pass: every sent id ends `delivered` exactly once in the database and nothing is left stored or leased; each home
holds each of its ids exactly once and acked exactly one of them `accepted`; both faults fired; redeliveries
(attempts above 1) happened and every redelivered id was leased by a killed copy when it died; and no id whose
pickup answer died with copy 2 reached its home before that lease ran out (a live lease is never handed out again).

A2: a recipient that never polls. Its message expires once (a sweep 8 days on expires 1, the next expires 0), the
sender's status says `expired`, the recipient's inbox no longer hands it out, and a late ack is `unknown`.
A2 sender side (S5, issue #12; needs SYNTHETIC_SRC, a noteling/synthetic checkout with `reconcile.final`): a real
scratch Synthetics home sends to that recipient through relay-client over HTTP. The client's clock moves 541 s on
(the row turns `uncertain`), a sweep 9 days on expires it, and the next pass ends the outbox row final `failed`
with exactly one `delivery_failed` notice in the sender's home; two more passes send nothing and add no notice.
Without SYNTHETIC_SRC the report says the sender side was skipped (the command line refuses to run without it).

Prints one JSON report and `ACCEPTANCE PASS` or `ACCEPTANCE FAIL`; the exit code is 0 only on pass.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from relay.app import FAULT_ENV  # noqa: E402
from relay.client import Channel, Home, HttpTransport, RelayClient, State  # noqa: E402
from relay.storage import postgres as pg  # noqa: E402

FAULT_VARS = dict(FAULT_ENV)
HTTP_TIMEOUT = 15.0
LEASE_SLACK_S = 0.25            # same host, same clock: a redelivery may not come earlier than this before the lease ends


def employee(n):
    return "employee-%032x" % n


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Copy(object):
    """One `serve --insecure-dev` process; generation counts restarts. pythonpath: more import roots after the
    relay's (PA1, scripts/acceptance_projects.py: the engine, so the copy serves project memory)."""

    pythonpath = ()

    def __init__(self, n, conninfo_file, lease_s, logdir):
        self.n, self.conninfo_file, self.lease_s, self.logdir = n, conninfo_file, lease_s, logdir
        self.port = free_port()
        self.proc = None
        self.generation = 0
        self.lock = threading.Lock()

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.port

    def start(self, fault=None, marker=None):
        env = {k: v for k, v in os.environ.items() if k not in FAULT_VARS.values()}
        env["PYTHONPATH"] = os.pathsep.join((ROOT,) + tuple(self.pythonpath))
        if fault:
            env[FAULT_VARS[fault]] = marker
        self.generation += 1
        log = open(os.path.join(self.logdir, "copy%d-gen%d.log" % (self.n, self.generation)), "w")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "relay", "--pg-conninfo-file", self.conninfo_file, "serve", "--insecure-dev",
             "--host", "127.0.0.1", "--port", str(self.port), "--lease-s", str(self.lease_s)],
            cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError("copy %d exited with %s at start" % (self.n, self.proc.returncode))
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.5).close()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("copy %d did not listen within 30 s" % self.n)

    def kill(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.kill()


class Lost(Exception):
    """No HTTP answer (connection refused or reset, timeout, 5xx): the request may or may not have taken effect."""


def http(copy, method, path, token, body=None, query=""):
    url = copy.url + path + ("?" + query if query else "")
    data = body.encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", "Bearer " + token)
    if data is not None:
        req.add_header("Content-Type", "application/x-ndjson")
    while True:
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 429:
                time.sleep(float(exc.headers.get("Retry-After") or 1))
                continue
            if exc.code >= 500:
                raise Lost("%s %s" % (exc.code, exc.read()[:200]))
            raise RuntimeError("%s %s -> %s %s" % (method, path, exc.code, exc.read()[:300]))
        except (urllib.error.URLError, OSError) as exc:
            raise Lost(str(exc))


class Harness(object):
    def __init__(self, cluster, pairs, messages, copies, lease_s, logdir, seed, synthetic_src=None):
        self.cluster, self.pairs, self.messages, self.lease_s = cluster, pairs, messages, lease_s
        self.synthetic_src = synthetic_src
        self.logdir = logdir
        self.rand = random.Random(seed)
        self.db = cluster.new_database()
        owner = pg.PostgresStorage(cluster.dsn(self.db, pg.OWNER_ROLE), migrating=True)
        try:
            owner.migrate()
            self.tenant = owner.add_tenant("acceptance")
            self.senders = [employee(2 * i + 1) for i in range(pairs + 1)]
            self.receivers = [employee(2 * i + 2) for i in range(pairs + 1)]   # the last pair is A2's
            self.tokens = {}
            for emp in self.senders + self.receivers:
                self.tokens[emp] = owner.issue_token(self.tenant, "relay", emp, host="acceptance")
            for s, r in zip(self.senders, self.receivers):
                owner.add_route(self.tenant, s, r)
        finally:
            owner.close()
        self.conninfo_file = os.path.join(cluster.root, "app-%s.conninfo" % self.db)
        fd = os.open(self.conninfo_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(cluster.dsn(self.db, pg.APP_ROLE) + "\n")
        self.copies = [Copy(i + 1, self.conninfo_file, lease_s, logdir) for i in range(copies)]
        self.victim = self.copies[1]
        self.markers = {k: os.path.join(cluster.root, "fault-%s-%s.json" % (self.db, k)) for k in FAULT_VARS}
        self.faults = []                 # what each kill did
        self.killed_leased = set()       # ids leased by a copy at the moment it was killed
        self.lost_pickup = {}            # id -> lease_until of the ids in the pickup answer that died with copy 2
        self.got_at = {}                 # id -> when a receiver first got it (UTC)
        self.home = [dict() for _ in range(pairs)]           # receiver i: id -> event id
        self.accepted_acks = [dict() for _ in range(pairs)]  # id -> number of `accepted` acks
        self.raw = 0
        self.lost = {"send": 0, "inbox": 0, "ack": 0}
        self.sent_ok = [set() for _ in range(pairs)]
        self.errors = []
        self.lock = threading.Lock()
        self.done_sending = threading.Event()
        self.armed = None                # the fault kind copy 2 is waiting to hit: requests of it go there
        self.send_armed = threading.Event()
        self.ctl_done = threading.Event()

    def copy(self, kind=None):
        if kind is not None and self.armed == kind:
            return self.victim
        return self.rand.choice(self.copies)

    # ---- senders -------------------------------------------------------------------------------
    def expected(self, i):
        per = self.messages // self.pairs + (1 if i < self.messages % self.pairs else 0)
        base = (i + 1) * 10 ** 6
        return ["message-%032x" % (base + k) for k in range(per)]

    def envelope(self, i, mid):
        return json.dumps({"v": 1, "id": mid, "from": self.senders[i], "to": self.receivers[i], "kind": "message",
                           "sent_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                           "body": "a1 %s" % mid})

    def sender(self, i, deadline):
        ids = self.expected(i)
        rand = random.Random(i)
        k = 0
        while k < len(ids):
            n = rand.randint(1, 10)
            batch = ids[k:k + n]
            if k + n >= len(ids):
                # The last batch waits for the send fault, so there is always a send for copy 2 to die after.
                while not (self.send_armed.is_set() or self.ctl_done.is_set()) and time.monotonic() < deadline:
                    time.sleep(0.02)
            lines = "\n".join(self.envelope(i, mid) for mid in batch) + "\n"
            # The same lines go again after a lost answer, so the payload hash (and the dedup) matches.
            tries = 0
            while True:
                tries += 1
                try:
                    res = http(self.copy("send"), "POST", "/v1/send", self.tokens[self.senders[i]], lines)
                    break
                except Lost:
                    with self.lock:
                        self.lost["send"] += 1
                    if tries > 50:
                        raise
                    time.sleep(0.2)
            for r in res["results"]:
                if r.get("result") not in ("accepted", "duplicate"):
                    raise RuntimeError("send %s: %r" % (r.get("id"), r))
            with self.lock:
                self.sent_ok[i].update(r["id"] for r in res["results"])
            k += n
            time.sleep(rand.uniform(0.0, 0.05))

    # ---- receivers -----------------------------------------------------------------------------
    def receiver(self, i, deadline):
        want = set(self.expected(i))
        token = self.tokens[self.receivers[i]]
        while time.monotonic() < deadline:
            if self.done_sending.is_set() and want <= set(self.home[i]):
                return
            try:
                res = http(self.copy("pickup"), "GET", "/v1/inbox", token, query="limit=50")
            except Lost:
                with self.lock:
                    self.lost["inbox"] += 1
                time.sleep(0.2)
                continue
            acks = []
            now = datetime.now(timezone.utc)
            for env in res["envelopes"]:
                mid = env["id"]
                with self.lock:
                    self.raw += 1
                    self.got_at.setdefault(mid, now)
                if env["to"] != self.receivers[i] or mid not in want:
                    raise RuntimeError("receiver %d got a foreign envelope %s" % (i, mid))
                if mid in self.home[i]:
                    acks.append({"id": mid, "result": "duplicate", "event_id": self.home[i][mid]})
                else:
                    event = "event-" + secrets.token_hex(16)
                    self.home[i][mid] = event
                    acks.append({"id": mid, "result": "accepted", "event_id": event})
                    self.accepted_acks[i][mid] = self.accepted_acks[i].get(mid, 0) + 1
            if acks:
                self._ack(i, token, acks)
            elif not res["envelopes"]:
                time.sleep(0.2)
        raise RuntimeError("receiver %d: deadline with %d of %d ids home" % (i, len(self.home[i]), len(want)))

    def _ack(self, i, token, acks):
        body = "\n".join(json.dumps(a) for a in acks) + "\n"
        for _ in range(50):
            try:
                res = http(self.copy(), "POST", "/v1/ack", token, body)
            except Lost:
                with self.lock:
                    self.lost["ack"] += 1
                time.sleep(0.2)
                continue
            bad = [r for r in res["results"] if r.get("result") != "ok"]
            if bad:
                raise RuntimeError("ack: %r" % bad)
            return
        raise RuntimeError("ack never answered")

    # ---- the fault controller ------------------------------------------------------------------
    def leased_by(self, pid):
        """Ids leased by the copy with this pid (copy_id host:pid:rand), read right after the kill, with each
        lease's end."""
        with self.cluster.connect(self.db) as conn:
            rows = conn.execute("SELECT id, lease_until FROM relay.messages WHERE state = 'leased' AND lease_holder "
                                "LIKE %s", ("%%:%d:%%" % pid,)).fetchall()
        return {r[0]: r[1] for r in rows}

    def controller(self, deadline):
        try:
            self._controller(deadline)
        finally:
            self.armed = None
            self.ctl_done.set()

    def _controller(self, deadline):
        plan = [("pickup", "send"), ("send", None)]
        for fault, then in plan:
            marker = self.markers[fault]
            self.armed = fault
            if fault == "send":
                self.send_armed.set()
            while not os.path.exists(marker):
                if time.monotonic() > deadline or (self.done_sending.is_set() and fault == "send"):
                    self.faults.append({"fault": fault, "fired": False})
                    return
                time.sleep(0.02)
            self.armed = None            # retries of the request it holds go to the other copies
            with open(marker, encoding="utf-8") as fh:
                info = json.load(fh)
            pid = self.victim.proc.pid
            if info["pid"] != pid:
                raise RuntimeError("marker pid %s is not the victim %s" % (info["pid"], pid))
            self.victim.kill()
            leased = self.leased_by(pid)
            self.killed_leased |= set(leased)
            if fault == "pickup":
                self.lost_pickup.update((m, leased[m]) for m in info["ids"] if m in leased)
            self.faults.append({"fault": fault, "fired": True, "pid": pid, "ids": len(info["ids"]),
                                "leased_at_kill": len(leased),
                                "marker_ids_leased": fault != "pickup" or set(info["ids"]) <= set(leased)})
            if then:
                self.victim.start(then, self.markers[then])
            else:
                self.victim.start()

    # ---- run -----------------------------------------------------------------------------------
    def run_a1(self, timeout):
        for c in self.copies:
            if c is self.victim:
                c.start("pickup", self.markers["pickup"])
            else:
                c.start()
        deadline = time.monotonic() + timeout
        errors = []

        def guard(fn, *a):
            def body():
                try:
                    fn(*a)
                except Exception as exc:  # noqa: BLE001 - reported, the run fails
                    errors.append("%s%r: %s: %s" % (fn.__name__, a[:1], type(exc).__name__, exc))
            return threading.Thread(target=body, daemon=True)
        ctl = guard(self.controller, deadline)
        recv = [guard(self.receiver, i, deadline) for i in range(self.pairs)]
        send = [guard(self.sender, i, deadline) for i in range(self.pairs)]
        started = time.monotonic()
        for t in [ctl] + recv + send:
            t.start()
        for t in send:
            t.join(max(0.1, deadline - time.monotonic()))
        self.done_sending.set()
        for t in recv + [ctl]:
            t.join(max(0.1, deadline - time.monotonic()))
        self.errors.extend(errors)
        return time.monotonic() - started

    def check_a1(self, seconds):
        with self.cluster.connect(self.db) as conn:
            rows = conn.execute("SELECT id, recipient, state, attempts FROM relay.messages WHERE tenant_id = %s",
                                (self.tenant,)).fetchall()
        states, per_id, attempts = {}, {}, {}
        for mid, recipient, state, n in rows:
            states[state] = states.get(state, 0) + 1
            per_id[mid] = per_id.get(mid, 0) + 1
            attempts[mid] = n
        expected = set()
        for i in range(self.pairs):
            expected |= set(self.expected(i))
        redelivered = {m for m, n in attempts.items() if n > 1}
        home_ok = all(set(self.home[i]) == set(self.expected(i)) for i in range(self.pairs))
        once_ok = all(all(n == 1 for n in self.accepted_acks[i].values()) and
                      set(self.accepted_acks[i]) == set(self.expected(i)) for i in range(self.pairs))
        checks = {
            "sent_all": all(self.sent_ok[i] == set(self.expected(i)) for i in range(self.pairs)),
            "one_row_per_id": set(per_id) == expected and all(n == 1 for n in per_id.values()),
            "all_delivered": states == {"delivered": len(expected)},
            "home_each_id_once": home_ok,
            "one_accepted_ack_per_id": once_ok,
            "pickup_fault_fired": any(f["fault"] == "pickup" and f["fired"] for f in self.faults),
            "send_fault_fired": any(f["fault"] == "send" and f["fired"] for f in self.faults),
            "pickup_marker_ids_were_leased": all(f.get("marker_ids_leased", True) for f in self.faults),
            "redeliveries_happened": len(redelivered) > 0,
            "redeliveries_only_of_killed_leases": redelivered <= self.killed_leased,
            "lost_pickup_ids_waited_for_the_lease": bool(self.lost_pickup) and all(
                m in self.got_at and self.got_at[m] >= until - timedelta(seconds=LEASE_SLACK_S)
                for m, until in self.lost_pickup.items()),
            "no_errors": not self.errors,
        }
        report = {"messages": len(expected), "pairs": self.pairs, "copies": len(self.copies),
                  "lease_s": self.lease_s, "seconds": round(seconds, 1), "states": states,
                  "raw_receipts": self.raw, "redelivered_ids": len(redelivered),
                  "redeliveries": sum(n - 1 for n in attempts.values() if n > 1),
                  "killed_leased": len(self.killed_leased), "lost_pickup_ids": len(self.lost_pickup),
                  "lost_pickup_early_s": max([0.0] + [round((u - self.got_at[m]).total_seconds(), 2)
                                                      for m, u in self.lost_pickup.items() if m in self.got_at]),
                  "lost_answers": self.lost, "faults": self.faults,
                  "errors": self.errors[:10], "checks": checks}
        return all(checks.values()), report

    def run_a2(self):
        sender, recipient = self.senders[-1], self.receivers[-1]
        mid = "message-%032x" % (999 * 10 ** 6)
        line = json.dumps({"v": 1, "id": mid, "from": sender, "to": recipient, "kind": "message",
                           "sent_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                           "body": "a2 never polled"}) + "\n"
        c = self.copies[0]
        sent = http(c, "POST", "/v1/send", self.tokens[sender], line)["results"][0]["result"]
        owner = pg.PostgresStorage(self.cluster.dsn(self.db, pg.OWNER_ROLE))
        try:
            later = datetime.now(timezone.utc) + timedelta(days=8)
            self.a2_later = later
            first = owner.tenant(self.tenant).sweep(later)["expired"]
            second = owner.tenant(self.tenant).sweep(later + timedelta(minutes=1))["expired"]
        finally:
            owner.close()
        status = http(c, "GET", "/v1/status", self.tokens[sender], query="ids=" + mid)
        inbox = http(c, "GET", "/v1/inbox", self.tokens[recipient], query="limit=50")
        ack = http(c, "POST", "/v1/ack", self.tokens[recipient],
                   json.dumps({"id": mid, "result": "accepted", "event_id": "event-" + "0" * 32}) + "\n")
        state = [s.get("state") for s in status["statuses"]]
        checks = {"sent": sent == "accepted", "expired_once": (first, second) == (1, 0),
                  "status_expired": state == ["expired"], "inbox_empty": inbox["envelopes"] == [],
                  "late_ack_unknown": [r.get("result") for r in ack["results"]] == ["unknown"]}
        return all(checks.values()), {"first_sweep_expired": first, "second_sweep_expired": second,
                                      "status": status, "checks": checks}

    SYN = (
        "import json, sys\n"
        "from synthetics.store import Store\n"
        "op, home, arg = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        "with Store(home) as s:\n"
        "    if op == 'init':\n"
        "        s.initialize('A2 sender', 'tester'); out = s.identity()['id']\n"
        "    elif op == 'send':\n"
        "        out = s.message_send(arg, 'a2 sender side', key='a2-sender')\n"
        "    elif op == 'message':\n"
        "        out = s._get('messages', arg)\n"
        "    elif op == 'notices':\n"
        "        out = [e for e in (json.loads(r[0]) for r in s.db.execute('SELECT data FROM events ORDER BY seq'))\n"
        "               if e.get('kind') == 'delivery_failed']\n"
        "print(json.dumps(out, default=str))\n")

    def run_a2_sender(self, base):
        """S5: the sender's side of A2 with a real home and relay-client; base is the sweep time A2 already used."""
        src = self.synthetic_src
        if not src:
            return True, {"skipped": "no SYNTHETIC_SRC"}
        folder = tempfile.mkdtemp(prefix="a2-sender-", dir=self.cluster.root)
        home, key = os.path.join(folder, "home"), os.path.join(folder, "relay.key")
        env = {k: v for k, v in os.environ.items() if k not in ("SYNTHETICS_SESSION_RUN", "SYNTHETICS_HOME")}
        env["PYTHONPATH"] = src

        def syn(op, arg=""):
            out = subprocess.run([sys.executable, "-c", self.SYN, op, home, arg], capture_output=True, text=True,
                                 env=env, timeout=120, stdin=subprocess.DEVNULL)
            if out.returncode != 0:
                raise RuntimeError("synthetics %s: %s" % (op, out.stderr[-500:]))
            return json.loads(out.stdout)

        emp = syn("init")
        recipient = self.receivers[-1]
        fd = os.open(key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(secrets.token_hex(24) + "\n")
        owner = pg.PostgresStorage(self.cluster.dsn(self.db, pg.OWNER_ROLE))
        try:
            token = owner.issue_token(self.tenant, "relay", emp, host="a2-sender")
            owner.add_route(self.tenant, emp, recipient)
        finally:
            owner.close()
        reg = subprocess.run([sys.executable, "-m", "synthetics", "--home", home, "channel", "register", "relay",
                              "--source-prefix", "relay:", "--key-file", key, "--route", recipient],
                             capture_output=True, text=True, env=env, timeout=120, stdin=subprocess.DEVNULL)
        if reg.returncode != 0:
            raise RuntimeError("channel register: " + reg.stderr[-500:])
        mid = syn("send", recipient)["id"]
        channel = Channel(home, key, pythonpath=src)
        channel.env = dict(env)
        clock = [datetime.now(timezone.utc)]
        client = RelayClient(self.tenant, [Home(emp, channel, token)], HttpTransport(self.copies[0].url),
                             State(os.path.join(folder, "state.json")))
        client.clock = lambda: clock[0]
        pinned = len(client.pin()) == 1
        passes = [client.run_once()]                            # sent
        clock[0] += timedelta(seconds=541)
        passes.append(client.run_once())                        # the claim turns uncertain (relay_stored)
        owner = pg.PostgresStorage(self.cluster.dsn(self.db, pg.OWNER_ROLE))
        try:
            later = base + timedelta(days=9)
            first = owner.tenant(self.tenant).sweep(later)["expired"]
            second = owner.tenant(self.tenant).sweep(later + timedelta(minutes=1))["expired"]
        finally:
            owner.close()
        clock[0] += timedelta(days=9)
        passes.append(client.run_once())                        # reconcile: expired -> failed --final
        settled_notices = syn("notices")
        passes.append(client.run_once())
        passes.append(client.run_once())
        whats = [[r["what"] for r in p] for p in passes]
        state = syn("message", mid)["channel_states"]["relay"]
        notices = syn("notices")
        final = [r for r in passes[2] if r["what"] == "reconciled_failed" and r.get("message_id") == mid]
        checks = {"pinned": pinned, "sent": "sent" in whats[0], "uncertain": "uncertain_stored" in whats[1],
                  "expired_once": (first, second) == (1, 0),
                  "reconciled_final": [(r.get("relay_state"), r.get("final")) for r in final] == [("expired", True)],
                  "outbox_failed_final": (state.get("state"), (state.get("reconciled") or {}).get("final"))
                  == ("failed", True),
                  "one_notice": [n.get("message_id") for n in notices] == [mid] and len(settled_notices) == 1,
                  "never_resent": all("sent" not in w for w in whats[2:])}
        return all(checks.values()), {"message_id": mid, "passes": whats, "sweeps": [first, second],
                                      "outbox_state": state.get("state"), "notices": len(notices), "checks": checks}

    def stop(self):
        for c in self.copies:
            c.stop()


def run(cluster, pairs=20, messages=2000, copies=3, lease_s=10, timeout=600, logdir=None, seed=1209,
        synthetic_src=None):
    if copies < 2:
        raise ValueError("A1 needs at least 2 copies")
    logdir = logdir or cluster.root
    h = Harness(cluster, pairs, messages, copies, lease_s, logdir, seed, synthetic_src)
    try:
        seconds = h.run_a1(timeout)
        ok1, a1 = h.check_a1(seconds)
        try:
            ok2, a2 = h.run_a2()
        except Exception as exc:  # noqa: BLE001 - reported
            ok2, a2 = False, {"error": "%s: %s" % (type(exc).__name__, exc)}
        try:
            ok3, a2["sender"] = h.run_a2_sender(getattr(h, "a2_later", datetime.now(timezone.utc) + timedelta(days=8)))
        except Exception as exc:  # noqa: BLE001 - reported
            ok3, a2["sender"] = False, {"error": "%s: %s" % (type(exc).__name__, exc)}
        ok2 = ok2 and ok3
    finally:
        h.stop()
        cluster.drop_database(h.db)
    return ok1 and ok2, {"A1": a1, "A2": a2, "server": _server_kind()}


def _server_kind():
    try:
        import waitress  # noqa: F401
        return "waitress"
    except ImportError:
        return "wsgiref (single-threaded: --insecure-dev fallback, waitress not installed)"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--pairs", type=int, default=20)
    p.add_argument("--messages", type=int, default=2000)
    p.add_argument("--copies", type=int, default=3)
    p.add_argument("--lease-s", type=int, default=10)
    p.add_argument("--timeout", type=int, default=600)
    p.add_argument("--seed", type=int, default=1209)
    p.add_argument("--report", help="also write the JSON report here")
    p.add_argument("--synthetic-src", default=os.environ.get("SYNTHETIC_SRC"),
                   help="noteling/synthetic checkout with reconcile.final, for A2's sender side (default $SYNTHETIC_SRC)")
    args = p.parse_args(argv)
    if not args.synthetic_src:
        raise SystemExit("acceptance: A2's sender side needs --synthetic-src or SYNTHETIC_SRC (S5)")
    from tests import pgcluster
    reason = pgcluster.skip_reason()
    if reason:
        raise SystemExit("acceptance: " + reason)
    cluster = pgcluster.cluster()
    ok, report = run(cluster, args.pairs, args.messages, args.copies, args.lease_s, args.timeout, seed=args.seed,
                     synthetic_src=os.path.abspath(args.synthetic_src))
    text = json.dumps(report, indent=2, sort_keys=True)
    print(text)
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    print("ACCEPTANCE %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
