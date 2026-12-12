"""Corp deploy CD1: a company's IT runs the relay on its own server and Postgres (plan r0 d1, ruling e1).

Two ways ship: Dockerfile.postgres (the driver and the engine at PROJECTS_PIN in the image; the app login's file
mounted at /run/secrets/app.conninfo) and deploy/synthetics-relay@.service (systemd, no containers, one copy per
port). No container runtime is on the test host, so the image is checked by its text; the systemd unit's own command
line is run for real against a cluster `relay init` set up, with the engine written by scripts/deploy-check.py
archive (not SYNTHETIC_SRC), and must answer /v1/health 200 with project memory on.

scripts/deploy-check.py: `archive` writes the engine at the pin with git archive and checks it; `engine` checks an
installed engine against PROJECTS_PIN (the image build and the unit's ExecStartPre run it); `health` passes only on
200, ok, this checkout's pin and project memory on.
"""
import hashlib
import http.server
import importlib.util
import io
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from relay import cli, projects

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
UNIT = os.path.join(ROOT, "deploy", "synthetics-relay@.service")
DOCKERFILE = os.path.join(ROOT, "Dockerfile.postgres")
SCRIPT = os.path.join(ROOT, "scripts", "deploy-check.py")
SRC = os.environ.get("SYNTHETIC_SRC")


def read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def load_check():
    spec = importlib.util.spec_from_file_location("deploy_check_cd1", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def unit_service():
    """{key: [values]} of the unit's [Service] section."""
    section, out = None, {}
    for raw in read(UNIT).splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("["):
            section = line
            continue
        if section == "[Service]":
            key, _, value = line.partition("=")
            out.setdefault(key, []).append(value)
    return out


def relay_argv(command, interpreter_suffix):
    """The arguments after `-m relay` in a command line; fails unless it runs `<python> -m relay`."""
    words = shlex.split(command)
    assert words[0].endswith(interpreter_suffix), words[0]
    assert words[1:3] == ["-m", "relay"], words
    return words[3:]


def dockerfile_json(df, word):
    m = re.search(r'(?m)^%s (\[.*\])$' % word, df)
    assert m, word
    return json.loads(m.group(1))


class DockerfilePostgres(unittest.TestCase):
    def setUp(self):
        self.df = read(DOCKERFILE)

    def test_installs_the_driver_with_hashes(self):
        self.assertIn("--require-hashes --only-binary=:all: -r /app/requirements.txt -r /app/requirements-postgres.txt",
                      self.df)
        self.assertIn("COPY requirements.txt requirements-postgres.txt /app/", self.df)
        # requirements-postgres.txt carries wheels for the container's Python (its header names 3.12).
        self.assertRegex(self.df, r"(?m)^FROM python:3\.12-slim$")
        self.assertIn("3.12 (the container)", read(os.path.join(ROOT, "requirements-postgres.txt")))

    def test_engine_from_the_archive_checked_at_build(self):
        lines = self.df.splitlines()
        copy = lines.index("COPY engine/synthetics /opt/synthetic/synthetics")
        script = lines.index("COPY scripts/deploy-check.py /app/scripts/deploy-check.py")
        check = lines.index("RUN python /app/scripts/deploy-check.py engine /opt/synthetic")
        user = lines.index("USER 10001")
        self.assertLess(max(copy, script), check)
        self.assertLess(check, user)
        self.assertRegex(self.df, r"(?m)^ENV .*PYTHONPATH=/opt/synthetic( |$)")

    def test_runs_a_copy_with_the_app_file_only(self):
        self.assertEqual(dockerfile_json(self.df, "ENTRYPOINT"), ["python", "-m", "relay"])
        cmd = dockerfile_json(self.df, "CMD")
        self.assertEqual(cmd[:2], ["--pg-conninfo-file", "/run/secrets/app.conninfo"])
        args = cli.parser().parse_args(cmd)
        self.assertEqual((args.pg_conninfo_file, args.cmd_name, args.host, args.port),
                         ("/run/secrets/app.conninfo", "serve", "0.0.0.0", 8080))
        self.assertFalse(args.insecure_dev)
        self.assertRegex(self.df, r"(?m)^EXPOSE 8080$")

    def test_non_root_no_volume_no_secret(self):
        self.assertRegex(self.df, r"(?m)^USER 10001$")
        self.assertNotIn("VOLUME", self.df)
        self.assertNotIn("--data", self.df)
        code = "\n".join(l for l in self.df.splitlines() if not l.startswith("#"))
        self.assertNotRegex(code, r"(?i)insecure-dev|RELAY_PUBLIC_URL=http:|password|user=|owner\.conninfo")

    def test_every_copied_source_exists(self):
        for m in re.finditer(r"(?m)^COPY (.+) \S+$", self.df):
            for src in m.group(1).split():
                if src.startswith("engine/"):
                    continue        # made by deploy-check.py archive in the build context
                with self.subTest(src=src):
                    self.assertTrue(os.path.exists(os.path.join(ROOT, src)), src)


class SystemdUnit(unittest.TestCase):
    def setUp(self):
        self.svc = unit_service()

    def one(self, key):
        self.assertEqual(len(self.svc.get(key, [])), 1, key)
        return self.svc[key][0]

    def test_exec_start_is_a_real_serve_with_the_app_file(self):
        argv = relay_argv(self.one("ExecStart"), "/opt/synthetics-relay/venv/bin/python")
        args = cli.parser().parse_args([a.replace("%i", "8080") for a in argv])
        self.assertEqual((args.pg_conninfo_file, args.cmd_name, args.host, args.port),
                         ("/etc/synthetics-relay/app.conninfo", "serve", "127.0.0.1", 8080))
        self.assertFalse(args.insecure_dev)
        self.assertIn("--port %i", self.one("ExecStart"))

    def test_engine_checked_before_start_where_python_finds_it(self):
        pre = shlex.split(self.one("ExecStartPre"))
        self.assertEqual(pre, ["/opt/synthetics-relay/venv/bin/python",
                               "/opt/synthetics-relay/app/scripts/deploy-check.py", "engine",
                               "/opt/synthetics-relay/engine"])
        env = dict(kv.split("=", 1) for kv in shlex.split(self.one("Environment")))
        self.assertEqual(env["PYTHONPATH"].split(":"), ["/opt/synthetics-relay/app", "/opt/synthetics-relay/engine"])
        self.assertEqual(self.one("WorkingDirectory"), "/opt/synthetics-relay/app")

    def test_runs_unprivileged_and_confined(self):
        self.assertEqual(self.one("User"), "synthetics-relay")
        self.assertEqual(self.one("Group"), "synthetics-relay")
        for key, value in (("NoNewPrivileges", "yes"), ("ProtectSystem", "strict"), ("ProtectHome", "yes"),
                           ("PrivateTmp", "yes"), ("UMask", "0077"), ("Restart", "on-failure")):
            with self.subTest(key=key):
                self.assertEqual(self.one(key), value)
        self.assertEqual(self.one("EnvironmentFile"), "/etc/synthetics-relay/relay.env")

    def test_no_secret_or_plain_public_url(self):
        text = "\n".join(l for l in read(UNIT).splitlines() if not l.startswith("#"))
        self.assertNotRegex(text, r"(?i)insecure-dev|RELAY_PUBLIC_URL=http:|password|owner\.conninfo")

    def test_docs_name_both_ways(self):
        doc = read(os.path.join(ROOT, "docs", "operating.md"))
        for word in ("deploy/synthetics-relay@.service", "Dockerfile.postgres", "deploy-check.py archive",
                     "deploy-check.py health", "systemctl enable --now synthetics-relay@8080",
                     "we have not\n  built or run it on our side"):
            with self.subTest(word=word):
                self.assertIn(word, doc)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


class FakeEngineCase(unittest.TestCase):
    """A git repo with a small synthetics package, and a PROJECTS_PIN for its commit."""
    FILES = {"synthetics/__init__.py": b"", "synthetics/projectservice.py": b"X = 1\n",
             "synthetics/projectstore/postgres.py": b"Y = 2\n"}

    def setUp(self):
        self.check = load_check()
        self.dir = tempfile.mkdtemp(prefix="relay-cd1-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.repo = os.path.join(self.dir, "synthetic")
        for name, data in dict(self.FILES, **{"LICENSE": b"L\n", "NOTICE": b"N\n", "tests/t.py": b"",
                                              "README.md": b"r\n"}).items():
            path = os.path.join(self.repo, *name.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as fh:
                fh.write(data)
        git = ["git", "-C", self.repo, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
        for cmd in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "e"]):
            subprocess.run(git + cmd, check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        self.commit = subprocess.run(["git", "-C", self.repo, "rev-parse", "HEAD"], check=True,
                                     stdout=subprocess.PIPE, stdin=subprocess.DEVNULL).stdout.decode().strip()
        self.pin = self.write_pin(self.commit, {n: _sha(d) for n, d in self.FILES.items()})

    def write_pin(self, commit, files, name="PIN"):
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("# test pin\ncommit %s\n" % commit)
            for n in sorted(files):
                fh.write("file %s %s\n" % (n, files[n]))
        return path


class EngineCheck(FakeEngineCase):
    def test_matching_engine_passes(self):
        ok, text = self.check.check_engine(self.repo, self.pin)
        self.assertTrue(ok, text)
        self.assertIn(self.commit, text)

    def test_a_changed_file_fails_and_is_named(self):
        with open(os.path.join(self.repo, "synthetics", "projectservice.py"), "ab") as fh:
            fh.write(b"# changed\n")
        ok, text = self.check.check_engine(self.repo, self.pin)
        self.assertFalse(ok)
        self.assertIn("synthetics/projectservice.py", text)

    def test_no_package_fails(self):
        ok, text = self.check.check_engine(self.dir, self.pin)
        self.assertFalse(ok)
        self.assertIn("no synthetics package", text)

    def test_cli_exit_codes(self):
        out = io.StringIO()
        self.assertEqual(self.check.main(["engine", self.dir], out=out), 1)
        self.assertTrue(out.getvalue().startswith("FAIL "), out.getvalue())


class Archive(FakeEngineCase):
    def test_writes_only_the_package_and_licence_at_the_pin(self):
        out = os.path.join(self.dir, "engine")
        ok, text = self.check.archive(self.repo, out, self.pin)
        self.assertTrue(ok, text)
        self.assertEqual(sorted(os.listdir(out)), ["LICENSE", "NOTICE", "synthetics"])
        ok2, _ = self.check.check_engine(out, self.pin)
        self.assertTrue(ok2)

    def test_reads_the_pin_commit_not_head_or_the_work_tree(self):
        # A later commit (the checkout moved past the pin) and an uncommitted edit never reach the archive.
        path = os.path.join(self.repo, "synthetics", "projectservice.py")
        with open(path, "wb") as fh:
            fh.write(b"X = 'later commit'\n")
        subprocess.run(["git", "-C", self.repo, "-c", "user.name=t", "-c", "user.email=t@t", "-c",
                        "commit.gpgsign=false", "commit", "-q", "-am", "later"], check=True,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        with open(path, "wb") as fh:
            fh.write(b"X = 'edited'\n")
        out = os.path.join(self.dir, "engine")
        ok, text = self.check.archive(self.repo, out, self.pin)
        self.assertTrue(ok, text)
        with open(os.path.join(out, "synthetics", "projectservice.py"), "rb") as fh:
            self.assertEqual(fh.read(), b"X = 1\n")

    def test_existing_out_refused_and_untouched(self):
        out = os.path.join(self.dir, "engine")
        os.mkdir(out)
        with open(os.path.join(out, "keep"), "w") as fh:
            fh.write("k")
        ok, text = self.check.archive(self.repo, out, self.pin)
        self.assertFalse(ok)
        self.assertIn("exists", text)
        self.assertEqual(os.listdir(out), ["keep"])

    def test_missing_commit_refused_before_writing(self):
        pin = self.write_pin("0" * 40, {n: _sha(d) for n, d in self.FILES.items()}, "PIN2")
        out = os.path.join(self.dir, "engine")
        ok, text = self.check.archive(self.repo, out, pin)
        self.assertFalse(ok)
        self.assertIn("has no commit", text)
        self.assertFalse(os.path.lexists(out))

    def test_hash_mismatch_removes_what_it_wrote(self):
        files = {n: _sha(d) for n, d in self.FILES.items()}
        files["synthetics/projectservice.py"] = "0" * 64
        pin = self.write_pin(self.commit, files, "PIN3")
        out = os.path.join(self.dir, "engine")
        ok, text = self.check.archive(self.repo, out, pin)
        self.assertFalse(ok)
        self.assertIn("synthetics/projectservice.py", text)
        self.assertFalse(os.path.lexists(out))


class _Answer(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        status, body = self.server.answer
        data = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
        self.server.paths.append(self.path)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


class Health(unittest.TestCase):
    def setUp(self):
        self.check = load_check()
        self.pin = projects.read_pin()[0]
        self.server = http.server.HTTPServer(("127.0.0.1", 0), _Answer)
        self.server.paths = []
        t = threading.Thread(target=self.server.serve_forever, daemon=True)
        t.start()
        self.addCleanup(t.join, 5)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]

    def answer(self, status=200, **kw):
        body = {"ok": True, "error": None, "schema": 4, "projects": "on", "project_schema": 3, "pin": self.pin}
        body.update(kw)
        self.server.answer = (status, body)

    def test_ok_passes(self):
        self.answer()
        ok, text = self.check.health(self.url + "/")
        self.assertTrue(ok, text)
        self.assertEqual(self.server.paths, ["/v1/health"])

    def test_other_pin_fails(self):
        self.answer(pin="f" * 40)
        ok, text = self.check.health(self.url)
        self.assertFalse(ok)
        self.assertIn("pin is not this checkout's", text)

    def test_projects_off_fails_unless_asked(self):
        self.answer(projects="disabled", project_schema=None)
        ok, text = self.check.health(self.url)
        self.assertFalse(ok)
        self.assertIn("project memory is not on", text)
        ok, text = self.check.health(self.url, projects_on=False)
        self.assertTrue(ok, text)

    def test_503_fails_and_shows_the_code(self):
        self.answer(503, ok=False, error="schema_behind")
        ok, text = self.check.health(self.url)
        self.assertFalse(ok)
        self.assertIn("HTTP 503", text)
        self.assertIn("schema_behind", text)

    def test_not_200_fails_even_if_the_body_says_ok(self):
        self.answer(502)
        ok, text = self.check.health(self.url)
        self.assertFalse(ok)
        self.assertIn("HTTP 502", text)

    def test_200_not_ok_fails(self):
        self.answer(ok=False)
        ok, _ = self.check.health(self.url)
        self.assertFalse(ok)

    def test_not_json_fails(self):
        self.server.answer = (200, b"<html>proxy</html>")
        ok, text = self.check.health(self.url)
        self.assertFalse(ok)
        self.assertIn("not JSON", text)

    def test_unreachable_fails(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        ok, text = self.check.health("http://127.0.0.1:%d" % port)
        self.assertFalse(ok)
        self.assertIn("cannot reach", text)

    def test_cli(self):
        self.answer(projects="disabled")
        out = io.StringIO()
        self.assertEqual(self.check.main(["health", self.url], out=out), 1)
        self.assertEqual(self.check.main(["health", self.url, "--no-projects"], out=out), 0)


def _waitress():
    try:
        import waitress  # noqa: F401
        return True
    except ImportError:
        return False


class UnitRunsForReal(unittest.TestCase):
    """The unit's ExecStartPre and ExecStart, with only the paths swapped for this test's, on a cluster set up by
    `relay init`, the engine written by `deploy-check.py archive` from SYNTHETIC_SRC (a checkout at the pin)."""

    def setUp(self):
        from tests.test_cd3_init import InitCase
        from tests.test_p3b_projects import engine
        if engine() is None:      # init runs `project migrate` only when the engine is importable here
            self.skipTest("set SYNTHETIC_SRC to a noteling/synthetic checkout at the PROJECTS_PIN commit")
        if not _waitress():
            self.skipTest("serve needs waitress (requirements.txt)")
        self.case = InitCase("run")
        self.case.setUp()                 # skips without Postgres; makes self.case.dir and the superuser file
        self.addCleanup(self.case.doCleanups)
        self.case.init()
        self.dir = self.case.dir
        self.engine = os.path.join(self.dir, "engine")
        self.check = load_check()

    def run_unit_line(self, command, path_map, env, **kw):
        words = shlex.split(command)
        words = [path_map.get(w, w) for w in words]
        words[0] = sys.executable
        return subprocess.Popen(words, env=env, stdin=subprocess.DEVNULL, **kw)

    def test_the_units_command_line_serves_health_with_the_archived_engine(self):
        ok, text = self.check.archive(SRC, self.engine)
        self.assertTrue(ok, text)
        svc = unit_service()
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        path_map = {"/opt/synthetics-relay/app/scripts/deploy-check.py": SCRIPT,
                    "/opt/synthetics-relay/engine": self.engine,
                    "/etc/synthetics-relay/app.conninfo": self.case.app_file}
        path_map["/opt/synthetics-relay/app"] = ROOT
        unit_env = dict(kv.split("=", 1) for kv in shlex.split(svc["Environment"][0]))
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONDONTWRITEBYTECODE": "1",
               "RELAY_PUBLIC_URL": "https://relay.example.test",     # relay.env
               "PYTHONPATH": os.pathsep.join(path_map.get(d, d) for d in unit_env["PYTHONPATH"].split(":"))}
        pre = self.run_unit_line(svc["ExecStartPre"][0], path_map, env, stdout=subprocess.PIPE)
        out, _ = pre.communicate(timeout=60)
        self.assertEqual(pre.returncode, 0, out)
        self.assertIn(b"engine ok", out)
        start = svc["ExecStart"][0].replace("%i", str(port))
        self.assertIn(" --host 127.0.0.1 ", start)     # never listen beyond this computer in a test
        log = open(os.path.join(self.dir, "serve.log"), "wb")
        self.addCleanup(log.close)
        proc = self.run_unit_line(start, path_map, env, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)

        def stop():
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(10)
        self.addCleanup(stop)
        deadline, ok, text = time.monotonic() + 30, False, ""
        while time.monotonic() < deadline and proc.poll() is None:
            ok, text = self.check.health("http://127.0.0.1:%d" % port)
            if ok:
                break
            time.sleep(0.3)
        if not ok:
            stop()
            log.flush()
            self.fail("%s\n%s" % (text, read(os.path.join(self.dir, "serve.log"))))
        self.assertIn('"projects": "on"', text)
        self.assertIn('"pin": "%s"' % projects.read_pin()[0], text)


if __name__ == "__main__":
    unittest.main()
