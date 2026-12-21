"""Tests for server/ingest.py, and for the collector working with it.  Run:  python -m unittest discover tests"""

import argparse
import collections
import contextlib
import copy
import gzip
import hashlib
import http.client
import io
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.error
import urllib.request
import warnings

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "server"))
sys.path.insert(0, os.path.join(ROOT, "tests"))

import collector  # noqa: E402
import ingest  # noqa: E402
from fake_lcu import Clock, FakeClient, FakeSgp, PretendFlights  # noqa: E402
from test_collector import CollectorCase, PlainSgp, history  # noqa: E402
from werkzeug.serving import make_server  # noqa: E402


def utc_date(seconds):
    return time.strftime("%Y-%m-%d", time.gmtime(seconds))


class ServerCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        os.environ["INGEST_DB"] = os.path.join(self.tmp.name, "ingest.db")
        self.addCleanup(os.environ.pop, "INGEST_DB", None)
        ingest.recent.clear()
        ingest.seen_written.clear()
        self.now = time.time()                       # the server's clock, moved by hand in these tests
        ingest.clock = lambda: self.now
        self.addCleanup(setattr, ingest, "clock", time.time)
        self.db = ingest.connect()
        self.addCleanup(self.db.close)
        self.key = self.add_key("alice")
        self.client = ingest.app.test_client()
        self.world = FakeClient(players=20, arena=12, other=0)
        self.addCleanup(self.world.close)
        self.games = [self.world.games[i] for i in sorted(self.world.arena_ids())]
        self.season = ingest.get_policy(self.db)["season_start"]

    def add_key(self, name):
        return self.admin("add-key", name).split()[-1]

    def relay(self, *request, stdin=None):
        """The rankings server's relay command, as its SSH key runs it."""
        output = io.StringIO()
        with contextlib.redirect_stdout(output), unittest.mock.patch.object(sys, "stdin", io.StringIO(stdin or "")):
            ingest.main(["relay", *request])
        return output.getvalue()

    def admin(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            ingest.main(list(args))
        return output.getvalue()

    def send(self, path, body, key=None, compress=True, raw=None):
        data = raw if raw is not None else json.dumps(body).encode()
        headers = {"Authorization": "Bearer " + (key or self.key), "Content-Type": "application/json"}
        if compress:
            data = gzip.compress(data)
            headers["Content-Encoding"] = "gzip"
        return self.client.post(path, data=data, headers=headers)

    def post(self, games, **kwargs):
        return self.send("/v1/games", {"games": games}, **kwargs)

    def work(self, reports=(), key=None, **extra):
        return self.send("/v1/work", dict({"platform": "WT1", "reports": list(reports)}, **extra), key=key).get_json()

    def report(self, item, ids, complete=True, read_to=None, following=0):
        """A collector's report on a stretch of a list it was handed (`item`), or on any list (a player id)."""
        puuid, job = (item, None) if isinstance(item, str) else (item["puuid"], item["job"])
        return {"puuid": puuid, "job": job, "ids": ids, "failed": not complete, "next": following,
                "newest": int(self.now * 1000) if read_to is None else read_to}

    def handed(self, puuid, key=None, **extra):
        """Ask for work with only `puuid`'s list waiting (the others are held back for this one request), and
        return its hand-out."""
        self.db.execute("INSERT OR IGNORE INTO players(platform, puuid, due_at) VALUES('WT1', ?, 0)", (puuid,))
        self.db.execute("UPDATE players SET due_at = 0, leased_until = 0 WHERE puuid = ?", (puuid,))
        others = self.db.execute("SELECT puuid FROM players WHERE puuid != ? AND leased_until < ?",
                                 (puuid, int(self.now))).fetchall()
        self.db.executemany("UPDATE players SET leased_until = ? WHERE puuid = ?",
                            [(int(self.now) + 5, other) for other, in others])
        self.db.commit()
        item = self.item(self.work(key=key, **extra), puuid)
        self.db.executemany("UPDATE players SET leased_until = 0 WHERE puuid = ?", others)
        self.db.commit()
        return item

    @staticmethod
    def item(answer, puuid):
        found = [item for item in answer["players"] if item["puuid"] == puuid]
        return found[0] if found else None

    @staticmethod
    def shape(item):
        return {name: item[name] for name in ("since", "begin", "pages")} if item else None

    def count(self, table):
        return self.db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0]

    def player(self, puuid):
        return self.db.execute("SELECT games, read_to, checked_at, due_at, fails FROM players WHERE puuid = ?",
                               (puuid,)).fetchone()

    def played(self, game_id, seconds_ago):
        """An Arena match with this id, played that long ago."""
        game = copy.deepcopy(self.games[0])
        game.update(gameId=game_id, gameCreation=int((self.now - seconds_ago) * 1000))
        return game


class Keys(ServerCase):
    def test_the_client_check_is_served_without_a_key(self):
        answer = self.client.get("/check")
        self.assertEqual(answer.status_code, 200)
        self.assertIn(b"ArenaSweats login check", answer.data)
        self.assertFalse(answer.data.startswith(b"\xef\xbb\xbf"))        # no byte-order mark: it is piped into iex

    def test_last_seen_and_state_are_kept(self):
        headers = {"Authorization": "Bearer " + self.key, "X-Collector-State": "paused",
                   "User-Agent": "arenasweats-collector/0.3.2"}
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200)
        self.assertEqual(self.db.execute("SELECT state, version FROM contributor_seen").fetchone(), ("paused", "0.3.2"))
        self.assertIn("paused", self.admin("keys"))
        headers["X-Collector-State"] = "<script>"
        self.now += 120
        self.client.get("/v1/policy", headers=headers)
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen").fetchone()[0], "unknown")
        self.assertEqual(ingest.relay_status(self.db, self.now)["installs_seen"]["last_hour"], {"unknown": 1})

    def test_a_collectors_numbers_about_its_own_pace_are_kept_and_nothing_else(self):
        # These numbers decide how fast collectors may go; junk in them must neither be stored nor break a request.
        headers = {"Authorization": "Bearer " + self.key, "User-Agent": "arenasweats-collector/0.3.8"}
        report = {"seconds": 300, "requests": 700, "failed": 1, "refused": 0,
                  "lists": [[20, 3, 1700, 1900, 60, 1], [100, 30, 9000, 12000, 2950, 2]],
                  "match": [270, 60, 80], "calls": [60, 950, 1400], "paused": 0, "rested": 0,
                  "idle": 4, "expired": 0, "fast": 1, "flight": 3, "most": 4, "nomem": [2, 1],
                  "memory": [45, 2310, 812], "client": [95, 118, 21340, 2310], "pc": [88, 16300, 18900, 512],
                  "new": 20100, "peak": [47, 2400], "ended": [1, 312, 9480, 210, 27359, 20512], "cpu": [2100, 30500]}
        sent = dict(report, name="Somebody#123", calls=[60, 950, "x"], extra={"a": 1})      # only numbers we know stay
        headers["X-Collector-Pace"] = json.dumps(sent)
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200)
        kept = dict(report)
        del kept["calls"]
        row = self.db.execute("SELECT version, report FROM contributor_pace").fetchone()
        self.assertEqual((row[0], json.loads(row[1])), ("0.3.8", kept))
        for junk in ("x" * 900, "{", "[1, 2]", '"text"', json.dumps({"requests": "many"}), json.dumps({"requests": -1}),
                     json.dumps({"requests": 1.5}), json.dumps({"requests": True}), "[" * 500,
                     json.dumps({"lists": [[100, 30, 9000, 12000, 2950]]}), json.dumps({"lists": [[1, 2, 3, 4, 5, "6"]]}),
                     json.dumps({"lists": [[1] * 6] * 9}), json.dumps({"lists": {"100": 1}}),
                     json.dumps({"memory": [45, 2310]}), json.dumps({"pc": [88, "C:\\Users", 18900, 512]}),
                     json.dumps({"client": {"name": 1}}), json.dumps({"nomem": [1, -1]}),
                     json.dumps({"new": "20100"}), json.dumps({"new": [1]}), json.dumps({"peak": [47]}),
                     json.dumps({"ended": [1, 312, 9480, 210, 27359]}), json.dumps({"ended": [1, 312, 9480, -1, 0, 0]}),
                     json.dumps({"ended": [1, 312, 9480, 210, 27359, "LeagueClient.exe"]}),
                     json.dumps({"cpu": [2100, 10 ** 9 + 1]}), json.dumps({"cpu": [2100, 0.5]}),
                     json.dumps(dict(report, extra="x" * 1000)), "\x00\xff", "9" * 1000):
            headers["X-Collector-Pace"] = junk
            self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200, junk[:20])
        self.assertEqual(self.count("contributor_pace"), 1)
        headers["Authorization"] = "Bearer wrong"                          # and never without a key
        headers["X-Collector-Pace"] = json.dumps(report)
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 401)
        self.assertEqual(self.count("contributor_pace"), 1)
        shown = self.admin("pace")
        self.assertIn("alice", shown)
        self.assertIn("300 s: 700 requests (1 failed, 0 refused), 3 at once (most 4)", shown)
        self.assertIn("matches 270 x 60 ms (slow 80)", shown)
        self.assertIn("lists of 100: 30 x 9000 ms (slow 12000), 0.092 s a match listed, 2 more from the saved copy", shown)
        self.assertIn("private MB: collector 45, LeagueClient 2310, its windows 812; at most since the report before: "
                      "collector 47, LeagueClient 2400; LeagueClient up 95 min, and since "
                      "this collector connected to it 118 lists (21340 matches listed) and 2310 matches; 20100 of the "
                      "matches listed were new; processor time: collector 2.1 s, LeagueClient 30.5 s; PC: 88% of "
                      "16300 MB RAM in use, at least 512 MB left of the 18900 MB all programs may take; LeagueClient "
                      "ENDED 1 times (an ending can be a normal close); the look before the latest showed: up 312 min, "
                      "9480 MB, 210 MB left to the PC, 27359 matches listed, 20512 of them new; NO MEMORY for the program list: 2 times for the log, 1 to find the client", shown)
        self.assertIn("No pace numbers received from bob.", self.admin("pace", "bob"))
        self.now += (ingest.KEEP_PACE_DAYS + 1) * 86400                    # old ones go when a new one arrives
        headers["Authorization"] = "Bearer " + self.key
        self.client.get("/v1/policy", headers=headers)
        self.assertEqual(self.count("contributor_pace"), 1)

    def test_why_an_install_is_not_collecting_is_kept(self):
        # Why: this code is the only way to learn why an install sends nothing; lost or mangled, we are blind again.
        headers = {"Authorization": "Bearer " + self.key, "X-Collector-State": "client_unreachable",
                   "X-Collector-Detail": "path_hidden.lock_badfile.cmd_none",
                   "User-Agent": "arenasweats-collector/0.3.8"}
        self.client.get("/v1/policy", headers=headers)
        self.assertEqual(self.db.execute("SELECT state, detail FROM contributor_seen").fetchone(),
                         ("client_unreachable", "path_hidden.lock_badfile.cmd_none"))
        self.assertIn("client_unreachable 0.3.8   why: path_hidden.lock_badfile.cmd_none", self.admin("keys"))
        headers.update({"X-Collector-State": "paused", "X-Collector-Detail": "phase_endofgame"})     # a new reason
        self.client.get("/v1/policy", headers=headers)                                         # is kept at once
        self.assertEqual(self.db.execute("SELECT state, detail FROM contributor_seen").fetchone(),
                         ("paused", "phase_endofgame"))
        for odd in ("C:\\Users\\张三\\英雄联盟", "x" * 65):                                       # never a path
            headers["X-Collector-Detail"] = odd
            self.now += 120
            self.client.get("/v1/policy", headers=headers)
            self.assertEqual(self.db.execute("SELECT detail FROM contributor_seen").fetchone()[0], "unknown")
        del headers["X-Collector-Detail"]                                                      # older collectors
        self.now += 120
        self.client.get("/v1/policy", headers=headers)
        self.assertEqual(self.db.execute("SELECT detail FROM contributor_seen").fetchone()[0], "")

    def say(self, key, state, detail="", version="0.3.8"):
        """A check-in by the install holding `key`, saying what it is doing."""
        headers = {"Authorization": "Bearer " + key, "X-Collector-State": state, "X-Collector-Detail": detail,
                   "User-Agent": "arenasweats-collector/" + version}
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200)

    def history(self, name="alice"):
        return self.db.execute("SELECT h.state, h.detail, h.version FROM contributor_history h JOIN contributors c "
                               "ON c.id = h.contributor_id WHERE c.name = ? ORDER BY h.at, h.rowid", (name,)).fetchall()

    def test_each_change_of_what_an_install_says_is_kept_and_stays_small(self):
        # Why: only the latest state was kept, so nobody could tell where new installs gave up; and kept without a limit,
        # a collector flapping between two states could fill the website's disk.
        self.say(self.key, "starting", "admin_no")
        self.say(self.key, "waiting_for_client", "no_client.launcher.admin_no")
        self.now += 5
        self.say(self.key, "waiting_for_client", "no_client.launcher.admin_no")        # the same again: no new row
        self.now += 300
        self.say(self.key, "waiting_for_client", "no_client.launcher.admin_no")
        self.say(self.key, "starting", "admin_no")                                      # back and forth: each kept
        self.say(self.key, "collecting", "found_cmdline")
        self.say(self.key, "collecting", "found_cmdline", version="0.3.9")              # a new version too
        self.assertEqual(self.history(), [("starting", "admin_no", "0.3.8"),
                                          ("waiting_for_client", "no_client.launcher.admin_no", "0.3.8"),
                                          ("starting", "admin_no", "0.3.8"), ("collecting", "found_cmdline", "0.3.8"),
                                          ("collecting", "found_cmdline", "0.3.9")])
        shown = self.admin("keys", "--history", "alice")
        self.assertRegex(shown.splitlines()[1], r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d  waiting_for_client +0\.3\.8 +"
                                                r"no_client\.launcher\.admin_no$")
        self.assertIn("nobody: no such contributor", self.admin("keys", "--history", "nobody"))
        self.addCleanup(setattr, ingest, "HISTORY_PER_INSTALL", ingest.HISTORY_PER_INSTALL)
        ingest.HISTORY_PER_INSTALL = 3
        for number in range(6):
            self.now += 1
            self.say(self.key, "paused", "phase_%d" % number)
        self.assertEqual([detail for _, detail, _ in self.history()], ["phase_3", "phase_4", "phase_5"])
        bob = self.add_key("bob")
        self.now += ingest.HISTORY_DAYS * 86400 + 1                                     # old changes go
        self.say(bob, "collecting", "found_running")
        self.assertEqual((self.history(), self.history("bob")), ([], [("collecting", "found_running", "0.3.8")]))
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen WHERE contributor_id = 1").fetchone()[0],
                         "paused")                                                      # (the latest stays in keys)

    def test_how_far_new_installs_got_is_shown(self):
        # Why: volunteers who give up say nothing; this is where admin sees which step loses them, to fix that step.
        keys = {name: self.add_key(name) for name in ("gave-up", "collects", "declined", "old-one")}
        self.db.execute("UPDATE contributors SET created_at = ? WHERE name = 'old-one'", (int(self.now) - 9 * 86400,))
        self.db.commit()
        self.say(keys["gave-up"], "starting", "admin_no")
        self.say(keys["gave-up"], "waiting_for_client", "no_client.launcher.admin_no")
        self.say(keys["gave-up"], "closed", "window")
        self.say(keys["collects"], "starting", "admin")
        self.say(keys["collects"], "collecting_fast", "found_cmdline")
        self.post(self.games[:2], key=keys["collects"])
        self.now += 2 * 3600
        self.say(keys["collects"], "collecting_fast", "found_cmdline")                  # two hours on, still at it
        self.say(keys["declined"], "starting", "admin_declined")
        self.say(keys["declined"], "client_unreachable", "path_hidden.lock_none.cmd_none.admin_declined")
        self.say(keys["declined"], "collecting", "found_usual")                         # found it, but went quiet
        self.say(keys["old-one"], "collecting", "found_running")
        counts = json.loads(self.relay("status"))["newcomers"]
        self.assertEqual(counts, {"days": 7, "signed_up": 4, "admin": {"admin": 1, "admin_no": 1, "admin_declined": 1},
                                  "found_client": 2, "first_match": 1, "collecting_an_hour": 1,
                                  "gave_up_at": {"collecting found_usual": 1, "never seen": 1,
                                                 "waiting_for_client no_client.launcher.admin_no": 1}})
        shown = self.admin("newcomers")
        self.assertIn("Installs that signed up in the last 7 days: 4", shown)
        self.assertIn("answered the administrator question: yes 1, no or no answer 1, yes but the Windows box was "
                      "declined 1; no answer told 1", shown)
        self.assertIn("still collecting 1 hour after they began: 1", shown)
        self.assertIn("  1  waiting_for_client no_client.launcher.admin_no", shown)
        self.assertRegex(shown, r"collects +signed up .* admin: admin +found_cmdline +first match: \S+ \S+ \(2\) +"
                                r"collecting from .* \(an hour and more\)")
        self.assertRegex(shown, r"gave-up .* last: closed window after waiting_for_client no_client\.launcher\.admin_no")
        self.assertIn("Installs that signed up in the last 10 days: 5", self.admin("newcomers", "--days", "10"))

    def test_a_database_from_before_the_detail_column_still_takes_check_ins(self):
        # Why: every collector request records a check-in first; if that write failed, every collector would stop.
        path = os.path.join(self.tmp.name, "old.db")
        old = ingest.sqlite3.connect(path)
        old.executescript(ingest.SCHEMA.replace(",\n    detail TEXT NOT NULL DEFAULT ''", ""))
        old.execute("INSERT INTO contributor_seen VALUES(99, 100, 'collecting', '0.3.7')")
        old.commit()
        old.close()
        os.environ["INGEST_DB"] = path
        self.key = self.add_key("bob")
        headers = {"Authorization": "Bearer " + self.key, "X-Collector-State": "paused",
                   "X-Collector-Detail": "phase_inprogress"}
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200)
        db = ingest.connect()
        self.addCleanup(db.close)
        self.assertEqual(db.execute("SELECT contributor_id, state, detail FROM contributor_seen ORDER BY 1").fetchall(),
                         [(1, "paused", "phase_inprogress"), (99, "collecting", "")])
        self.assertIn("why: phase_inprogress", self.admin("keys"))

    def test_no_key_or_wrong_key_is_refused(self):
        self.assertEqual(self.client.post("/v1/games", data=b"{}").status_code, 401)
        self.assertEqual(self.client.post("/v1/work", data=b"{}").status_code, 401)
        self.assertEqual(self.client.get("/v1/policy").status_code, 401)
        self.assertEqual(self.post(self.games, key="as_wrong").status_code, 401)
        self.assertEqual(self.count("games"), 0)

    def test_key_is_stored_only_as_a_hash(self):
        with open(os.environ["INGEST_DB"], "rb") as handle:
            self.assertNotIn(self.key.encode(), handle.read())

    def test_disabled_key_is_refused_and_can_be_restored(self):
        self.admin("disable-key", "alice")
        self.assertEqual(self.post(self.games).status_code, 403)
        self.admin("enable-key", "alice")
        self.assertEqual(self.post(self.games).status_code, 200)

    def test_health_check_needs_no_key(self):
        self.assertEqual(self.client.get("/healthz").status_code, 200)


class Pcs(ServerCase):
    """`ingest.py pcs`: what the reports say about helpers' PCs. Admin sets memory limits by it."""

    def send_report(self, key=None, version="0.3.12", minutes_later=5, **numbers):
        """One report, sent with a check-in, `minutes_later` after the last one."""
        self.now += 60 * minutes_later
        report = {"seconds": 300, "requests": 100, "match": [90, 60, 190], "nomem": [0, 0]}
        headers = {"Authorization": "Bearer " + (key or self.key), "User-Agent": "arenasweats-collector/" + version,
                   "X-Collector-Pace": json.dumps(dict(report, **numbers))}
        self.assertEqual(self.client.get("/v1/policy", headers=headers).status_code, 200)

    def client_report(self, up, client, new, lists=1, ended=None, left=9000, **numbers):
        """A report about a LeagueClient that has run `up` minutes, uses `client` MB and gave `new` new matches."""
        self.send_report(memory=[31, client, 800], peak=[33, client], client=[up, lists, new + 900, 50], new=new,
                         pc=[70, 16300, 24500, left], cpu=[3000, 30000], ended=ended or [0] * 6, **numbers)

    def shown(self, name, *args):
        """The line and the warnings `pcs` prints about one install."""
        lines = self.admin("pcs", *args).splitlines()
        (row,) = [line.split() for line in lines if line.startswith(name + " ")]
        return row, [line.strip() for line in lines if line.startswith("  " + name + ":")]

    def test_memory_for_each_new_match_never_mixes_two_runs_of_the_client(self):
        # Why: a limit on reading follows from this number, and memory compared over a restart of League, or counted
        # from a collector started again, would make it many times too small or too big.
        self.client_report(up=10, client=1500, new=300)
        self.client_report(up=15, client=1590, new=500)
        self.assertEqual(self.shown("alice")[0][7], "-")                  # too few new matches to tell
        for step in range(1, 6):
            self.client_report(up=15 + 5 * step, client=1590 + 90 * step, new=500 + 200 * step)
        self.assertEqual(self.shown("alice")[0][2:8], ["31/33", "2040/2040", "16300", "9000", "1500", "0.45"])
        self.client_report(up=45, client=2040, new=90)                    # the collector was started again, on the
        self.client_report(up=50, client=2130, new=290)                   # same client; then
        self.client_report(up=2, client=600, new=3000, ended=[1, 52, 2150, 8000, 1300, 310])      # another client,
        self.client_report(up=7, client=5000, new=3000, minutes_later=60 * 9)    # one more, whose ending was not told,
        self.client_report(up=4, client=1000, new=4000)                   # (and once more, 3 minutes later),
        self.client_report(up=2, client=9000, new=5000, minutes_later=60)      # then one that was started again
        self.client_report(up=4, client=1000, new=7000, ended=[1, 2, 9000, 8000, 5900, 5000])     # after 3 minutes, as
        self.client_report(up=9, client=0, new=0)                         # only its ending shows, and League closed
        self.assertEqual(self.shown("alice")[0][6:8], ["-", "0.45"])      # (900 MB for 2,000)

    def test_what_to_look_at_is_listed_and_nothing_is_changed(self):
        # Why: these warnings are how admin hears that a volunteer's PC is in trouble: one missed leaves it so, and one
        # for nothing leads to a limit nobody needs. It is run on the live database, so it must not change a byte of it.
        self.add_key("bob")
        bob = self.add_key("carol")
        self.send_report(key=bob, version="0.3.11", memory="no", minutes_later=0)         # an older version
        self.client_report(up=90, client=6144, new=9000, left=3072)                       # at the limits: no warnings,
        ending = [1, 300, 9480, 210, 27359, 20512]
        self.client_report(up=2, client=700, new=10, left=3072, ended=ending)             # nor for one ending,
        sent = self.db.execute("SELECT * FROM contributor_pace ORDER BY rowid DESC LIMIT 1").fetchone()
        self.db.execute("INSERT INTO contributor_pace VALUES(?, ?, ?, ?)", (sent[0], sent[1] + 60) + sent[2:])
        self.db.commit()                                                                  # which came twice
        row, warnings = self.shown("alice")
        self.assertEqual(warnings, [])
        self.assertEqual(row[:14], ["alice", "0.3.12", "31/33", "700/6144", "16300", "3072", "10", "-", "1", "0",
                                    "-", "1.0/10.0", "60/190", time.strftime("%m-%d", time.localtime(sent[1]))])
        self.assertEqual(" ".join(row[15:]), "had run 300 min, 9480 MB, 210 MB of PC memory left, 27359 matches "
                                             "listed, 20512 new")
        row, warnings = self.shown("carol")
        self.assertEqual((row, warnings), (["carol", "0.3.11"] + ["-/-"] * 2 + ["-"] * 5 + ["0", "-", "-/-", "60/190"], []))
        shown = self.admin("pcs")
        self.assertIn("Installs heard from in the last 2 days: 2.", shown)                # (not bob)
        self.assertIn("An ending can be a normal close", shown)
        self.assertIn("Warnings: none", shown)
        self.client_report(up=5, client=6145, new=10, left=3071, nomem=[0, 1],
                           ended=ending, minutes_later=60 * 25)
        self.assertEqual(self.shown("alice")[1], [                                        # (two, but over a day apart)
            "alice: only 3071 MB of PC memory left (under 3072)", "alice: LeagueClient used 6145 MB (over 6144)",
            "alice: no memory to read the list of programs, 1 times"])
        self.client_report(up=5, client=700, new=10, ended=[1, 600] + ending[2:], minutes_later=60 * 23)
        self.send_report(memory=[201, 0, 0])
        self.assertEqual(self.shown("alice", "--days", "7")[1][2:], [
            "alice: the collector used 201 MB (over 200)", "alice: no memory to read the list of programs, 1 times",
            "alice: LeagueClient ended 2 times within 24 hours (an ending can be a normal close)"])
        for private in (self.key, bob, "as_"):                            # nor does it show keys
            self.assertNotIn(private, self.admin("pcs"))
        # It reads a database as an earlier version left it, as it is.
        path = os.path.join(self.tmp.name, "old.db")
        self.db.execute("VACUUM INTO ?", (path,))
        old = ingest.sqlite3.connect(path)
        self.addCleanup(old.close)
        old.execute("DROP TABLE deep_days")
        old.commit()
        with open(path, "rb") as handle:
            before = handle.read()
        os.environ["INGEST_DB"] = path
        self.assertIn("alice", self.admin("pcs", "--days", "7"))
        with open(path, "rb") as handle:
            self.assertEqual(handle.read(), before)
        db = ingest.connect_read_only()
        self.addCleanup(db.close)
        with self.assertRaises(ingest.sqlite3.OperationalError):
            db.execute("DELETE FROM contributor_pace")

    def test_reading_the_reports_uses_their_index(self):
        # Why: it is run on the live server; a pass over every report held would compete with the collectors' requests.
        plan = " ".join(row[3] for row in self.db.execute(
            "EXPLAIN QUERY PLAN SELECT contributor_id, at, report FROM contributor_pace INDEXED BY "
            "contributor_pace_by_time WHERE at > 0 ORDER BY at, rowid"))
        self.assertIn("SEARCH contributor_pace USING INDEX contributor_pace_by_time (at>?)", plan)
        self.assertNotIn("B-TREE", plan)


class Relay(ServerCase):
    # The relay empties records on this server: a bug here would lose collected matches for good.
    def exported(self, limit=100):
        return [json.loads(line) for line in self.relay("export", str(limit)).splitlines()]

    def test_matches_held_before_the_outbox_existed_are_queued_once(self):
        self.post(self.games[:5])
        self.db.execute("DROP TRIGGER games_to_outbox")
        self.db.execute("DELETE FROM outbox")
        self.db.commit()
        self.post(self.games[5:8])                  # received while an older version ran: no trigger
        ingest.prepared.clear()
        ingest.connect().close()                     # the new version starts
        ingest.connect().close()
        self.post(self.games[8:])
        self.assertEqual(sorted(row["game_id"] for row in self.exported()), sorted(g["gameId"] for g in self.games))

    def test_only_confirmed_matches_leave_the_queue_and_are_emptied_days_later(self):
        self.post(self.games)
        first = self.exported(5)
        self.assertEqual(len(first), 5)
        self.assertEqual(ingest.zlib.decompress(ingest.base64.b64decode(first[0]["payload"])),
                         json.dumps(self.games[0], separators=(",", ":"), sort_keys=True).encode())
        self.assertEqual(len(self.exported()), 12)  # nothing leaves the queue before it is confirmed
        self.assertEqual(json.loads(self.relay("ack", stdin=json.dumps({"seqs": [row["seq"] for row in first]}))),
                         {"taken": 5, "emptied": 0})
        self.assertEqual([row["seq"] for row in self.exported()], [row["seq"] for row in self.exported()][:7])
        self.assertEqual(len(self.exported()), 7)
        self.now += ingest.KEEP_SHIPPED_DAYS * 86400 + 1
        self.assertEqual(json.loads(self.relay("ack", stdin='{"seqs": []}')), {"taken": 0, "emptied": 5})
        empty = {row[0] for row in self.db.execute("SELECT game_id FROM games WHERE payload = x''")}
        self.assertEqual(empty, {row["game_id"] for row in first})
        self.assertEqual(self.count("games"), 12)
        again = self.post(self.games, key=self.add_key("bob")).get_json()   # still known: never kept twice
        self.assertEqual((again["accepted"], again["duplicates"]), (0, 12))
        self.assertIn("Wrote 7 matches", self.admin("export", os.path.join(self.tmp.name, "out.jsonl.gz")))

    def test_uploads_wait_while_the_queue_is_full(self):
        self.post(self.games[:6])
        with unittest.mock.patch.object(ingest, "MAX_BACKLOG", 5):
            refused = self.post(self.games[6:])
        self.assertEqual(refused.status_code, 503)
        self.assertEqual(self.count("games"), 6)
        self.assertEqual(self.post(self.games[6:]).get_json()["accepted"], 6)

    def test_status_counts_what_arrived(self):
        self.post(self.games)
        status = json.loads(self.relay("status"))
        self.assertEqual((status["waiting"], status["platforms"]["WT1"]["held"]), (12, 12))
        self.assertEqual(status["season_start"], self.season)
        self.assertEqual(status["platforms"]["WT1"]["hourly_newest_first"][0], 12)

    def test_unknown_requests_are_refused(self):
        with unittest.mock.patch.dict(os.environ, {"SSH_ORIGINAL_COMMAND": "rm -rf /"}):
            self.assertIn("Not understood", self.relay())


class Uploads(ServerCase):
    def test_accepts_matches_and_keeps_the_first_copy(self):
        first = self.post(self.games).get_json()
        self.assertEqual((first["accepted"], first["duplicates"], first["rejected"]), (12, 0, []))
        changed = copy.deepcopy(self.games[0])
        changed["participants"][0]["stats"]["kills"] = 99
        again = self.post([changed] + self.games[1:], key=self.add_key("bob")).get_json()
        self.assertEqual((again["accepted"], again["duplicates"]), (0, 12))
        self.assertEqual(self.count("games"), 12)
        kept = self.db.execute("SELECT payload FROM games WHERE game_id = ?", (changed["gameId"],)).fetchone()[0]
        self.assertEqual(json.loads(ingest.zlib.decompress(kept)), self.games[0])    # trusted once, never rechecked

    def test_uncompressed_upload_also_works(self):
        self.assertEqual(self.post(self.games, compress=False).get_json()["accepted"], 12)

    def test_matches_from_before_the_season_are_not_kept(self):
        self.admin("policy", "--season-start", utc_date(self.now - 9 * 86400))
        cutoff = ingest.get_policy(self.db)["season_start"]
        recent = {game["gameId"] for game in self.games if game["gameCreation"] >= cutoff}
        self.assertTrue(0 < len(recent) < 12)                             # the made-up world straddles the date
        result = self.post(self.games).get_json()
        self.assertEqual((result["accepted"], result["skipped"], result["rejected"]), (len(recent), 12 - len(recent), []))
        self.assertEqual({row[0] for row in self.db.execute("SELECT game_id FROM games")}, recent)

    def test_everyone_in_an_uploaded_match_becomes_a_player_to_read(self):
        self.post(self.games)
        seen = {}
        for game in self.games:
            for identity in game["participantIdentities"]:
                seen[identity["player"]["puuid"]] = seen.get(identity["player"]["puuid"], 0) + 1
        self.assertEqual(dict(self.db.execute("SELECT puuid, games FROM players")), seen)

    def test_purge_removes_a_contributors_matches_and_asks_for_them_again(self):
        self.post(self.games[:6])
        self.post(self.games[6:], key=self.add_key("bob"))
        self.assertIn("Removed 6 matches", self.admin("purge", "bob"))
        self.assertEqual(self.count("games"), 6)
        self.assertEqual(sorted(self.work()["games"]), sorted(game["gameId"] for game in self.games[6:]))

    def test_export_writes_the_held_matches(self):
        self.post(self.games)
        target = os.path.join(self.tmp.name, "out.jsonl.gz")
        self.assertIn("Wrote 12 matches", self.admin("export", target, "--platform", "WT1"))
        with gzip.open(target, "rt") as handle:
            self.assertEqual(sorted(json.loads(line)["gameId"] for line in handle),
                             [game["gameId"] for game in self.games])
        self.assertIn("Wrote 0 matches", self.admin("export", target, "--platform", "HN1"))

    def test_odd_characters_cannot_break_export(self):
        odd = dict(self.games[0], note="\ud800 half a character")
        raw = json.dumps({"games": [odd] + self.games[1:]}).encode()
        self.assertEqual(self.send("/v1/games", None, raw=raw).get_json()["accepted"], 12)
        self.assertIn("Wrote 12 matches", self.admin("export", os.path.join(self.tmp.name, "out.jsonl.gz")))

    def test_computer_players_do_not_count_as_repeats(self):
        game = copy.deepcopy(self.games[0])
        for identity in game["participantIdentities"][:2]:
            identity["player"]["puuid"] = "00000000-0000-0000-0000-000000000000"
        self.assertEqual(self.post([game]).get_json()["accepted"], 1)
        self.assertEqual(self.count("players"), 14)                       # the two computer players are not listed

    def test_bad_matches_are_refused_one_by_one(self):
        now = int(self.now * 1000)

        def broken(**changes):
            game = copy.deepcopy(self.games[0])
            game.update(changes)
            return game

        no_identity = copy.deepcopy(self.games[0])
        no_identity["participantIdentities"].pop()
        bad_player = copy.deepcopy(self.games[0])
        bad_player["participantIdentities"][0]["player"]["puuid"] = "../../etc/passwd"
        repeated = copy.deepcopy(self.games[0])
        repeated["participantIdentities"][1]["player"]["puuid"] = repeated["participantIdentities"][0]["player"]["puuid"]
        same_seat = copy.deepcopy(self.games[0])
        same_seat["participants"][1]["participantId"] = same_seat["participants"][0]["participantId"]
        bad = [same_seat, broken(gameMode="CLASSIC"), broken(gameId="12"), broken(gameId=True),
               broken(platformId="oc1; drop"), broken(gameCreation=now + 3 * 86400000),
               broken(gameDuration=-5), broken(participants=[]), broken(participants="x"), broken(gameMode=["CHERRY"]),
               no_identity, bad_player, repeated, "a string", None, 17, [], {"gameId": {}}]
        result = self.post(bad + [self.games[1]]).get_json()
        self.assertEqual(result["accepted"], 1)
        self.assertEqual(len(result["rejected"]), len(bad))
        self.assertEqual(self.count("games"), 1)

    def test_junk_never_causes_a_server_error(self):
        junk = [b"", b"{", b"[]", b"null", b'{"games": 5}', b'{"games": {"a": 1}}', b"\xff\xfe", b"[" * 100000,
                b'{"platform": 5}', b'{"platform": "WT1", "reports": 7}', b'{"platform": "WT1", "reports": [1, null, {}]}',
                b'{"platform": "WT1", "reports": [{"puuid": "' + b"a" * 36 + b'", "ids": ["x", 1e400, -1]}]}',
                b'{"platform": "WT1", "reports": [{"puuid": "' + b"a" * 36 + b'", "ids": [1], "newest": "soon", "next": -4}]}',
                json.dumps({"games": [{"participants": [{"participantId": []}], "participantIdentities": [[]]}]}).encode(),
                json.dumps({"games": [dict(self.games[0], participants=[{"participantId": {}, "stats": 1}] * 16)]}).encode()]
        for path in ("/v1/games", "/v1/work"):
            for body in junk:
                for compress in (True, False):
                    self.now += 5                                         # (stay under the request-rate cap)
                    status = self.send(path, None, raw=body, compress=compress).status_code
                    self.assertIn(status, (200, 400), (path, body[:40]))
        self.now += 61
        bad_gzip = self.client.post("/v1/games", data=b"not gzip", headers={
            "Authorization": "Bearer " + self.key, "Content-Encoding": "gzip"})
        self.assertEqual(bad_gzip.status_code, 400)
        self.assertEqual(self.count("games"), 0)


class Work(ServerCase):
    """Handing out what to read: no match fetched twice, the most promising players first, nothing lost."""

    PLAYER = "11111111-2222-3333-4444-555555555555"

    def test_matches_seen_in_a_list_are_handed_out_once(self):
        ids = [game["gameId"] for game in self.games[:3]]
        self.assertEqual(sorted(self.work([self.report(self.PLAYER, ids)])["games"]), ids)
        bob = self.add_key("bob")
        self.assertEqual(self.work(key=bob)["games"], [])                 # alice is fetching them
        self.post(self.games[:1])                                         # she sends one, then disappears
        self.now += ingest.LEASE_SECONDS + 1
        self.assertEqual(sorted(self.work(key=bob)["games"]), ids[1:])    # the other two go to someone else
        self.assertEqual(self.count("wanted"), 2)

    def test_matches_already_held_are_never_asked_for(self):
        self.post(self.games)
        answer = self.work([self.report(self.PLAYER, [game["gameId"] for game in self.games])])
        self.assertEqual(answer["games"], [])
        self.assertEqual(self.count("wanted"), 0)

    def test_a_match_nobody_can_fetch_is_given_up_and_never_asked_for_again(self):
        handed = 0
        answer = self.work([self.report(self.PLAYER, [424242])])
        for _ in range(ingest.GAME_TRIES + 3):
            handed += answer["games"].count(424242)
            self.now += ingest.LEASE_SECONDS + 1
            answer = self.work()
        self.assertEqual(handed, ingest.GAME_TRIES)
        self.assertEqual((self.count("wanted"), self.count("given_up")), (0, 1))   # no longer scanned
        self.work([self.report(self.PLAYER, [424242])], more=False)       # seen in a list again
        self.assertEqual(self.count("wanted"), 0)
        self.assertIn("1 given up on", self.admin("stats"))

    def test_players_seen_in_the_most_matches_are_read_first(self):
        self.post(self.games)
        counts = dict(self.db.execute("SELECT puuid, games FROM players"))
        answer = self.work()
        order = [counts[item["puuid"]] for item in answer["players"]]
        self.assertEqual(len(order), ingest.PLAYERS_PER_ROUND)
        self.assertEqual(order, sorted(counts.values(), reverse=True)[:len(order)])
        self.assertTrue(all(self.shape(item) == {"since": self.season, "begin": 0, "pages": 1}
                            for item in answer["players"]))

    def test_a_player_is_not_handed_to_two_collectors(self):
        self.post(self.games)
        first = {item["puuid"] for item in self.work()["players"]}
        second = {item["puuid"] for item in self.work(key=self.add_key("bob"))["players"]}
        self.assertEqual(len(first), ingest.PLAYERS_PER_ROUND)
        self.assertFalse(first & second)
        self.now += ingest.LEASE_SECONDS + 1                              # nobody reported back: they go out again
        self.assertEqual({item["puuid"] for item in self.work()["players"]}, first)

    def test_of_players_in_equally_many_matches_the_latest_found_is_read_first(self):
        for name in "abc":
            self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, 2, 0)", (name * 36,))
        self.db.commit()
        self.assertEqual([item["puuid"][0] for item in self.work()["players"]], ["c", "b", "a"])

    def test_lists_due_again_go_first_and_one_place_is_kept_for_a_list_not_read_back_yet(self):
        self.post(self.games)                                             # 20 players, none read yet
        counts = dict(self.db.execute("SELECT puuid, games FROM players"))
        rest = ingest.PLAYERS_PER_ROUND - 1
        regulars = ["regular-%028d" % n for n in range(rest + 3)]         # lists read before, all due again
        self.db.executemany("INSERT INTO players(platform, puuid, checked_at, due_at) VALUES('WT1', ?, 1, ?)",
                            [(puuid, 100 + n) for n, puuid in enumerate(regulars)])
        self.db.commit()
        first = [item["puuid"] for item in self.work()["players"]]
        self.assertEqual(first[:rest], regulars[:rest])                   # the most overdue lists ...
        self.assertEqual([counts[puuid] for puuid in first[rest:]], [max(counts.values())])   # ... and the never-read
        second = [item["puuid"] for item in self.work()["players"]]                           # player in the most matches
        self.assertEqual(second[:3], regulars[rest:])                     # with fewer lists due again than places,
        self.assertEqual(len(second), ingest.PLAYERS_PER_ROUND)           # players never read take the others
        self.assertEqual(len(self.work(lists=3)["players"]), 3)           # a collector may ask for fewer or more lists
        self.assertEqual(len(self.work(lists=99)["players"]), 9)          # (20 at most; only 9 are left here)
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        full = self.work([self.report("f" * 36, list(range(5000, 5300)))])    # a full load of matches to fetch:
        self.assertEqual(len(full["games"]), ingest.GAMES_PER_ROUND)
        self.assertEqual([item["puuid"] for item in full["players"]], regulars[:ingest.PLAYERS_PER_ROUND])   # only lists
                                                                                                             # due again
    def test_a_list_is_due_again_when_about_ten_more_matches_are_expected(self):
        day = 86400
        wait = lambda puuid: self.player(puuid)[3] - int(self.now)
        self.post([self.played(900 + n, 2 * day - n) for n in range(5)])  # five matches played two days ago
        busy, quiet = "b" * 36, "q" * 36
        jobs = [self.handed(busy), self.handed(quiet)]
        top = int(self.now * 1000) - 5000
        self.work([self.report(jobs[0], list(range(900, 905)), read_to=top, following=20), self.report(jobs[1], [])],
                  more=False)
        # A first read: its 5 matches came in 2 days, so 10 more are expected in 4 days.
        self.assertAlmostEqual(wait(busy), 2 * day * ingest.TARGET_SEEN / 5, delta=60)
        self.assertEqual(wait(quiet), ingest.MAX_INTERVAL)                # no Arena match at all: seldom
        self.assertEqual(self.player(busy)[1], top)
        self.db.execute("DELETE FROM wanted")
        self.db.commit()
        self.now += day                                                   # read a day later: 2 more matches
        again = self.handed(busy)
        self.assertEqual(self.shape(again), {"since": top, "begin": 0, "pages": 1})   # only what is newer is asked for
        self.work([self.report(again, [905, 906])], more=False)
        self.assertAlmostEqual(wait(busy), day * ingest.TARGET_SEEN / 2, delta=60)
        self.now += 5 * day                                               # read too late: all 20 places are new,
        self.post([self.played(1000 + n, day - n) for n in range(20)])    # and the oldest was played a day ago
        self.work([self.report(self.handed(busy), list(range(1000, 1020)), following=20)], more=False)
        self.assertAlmostEqual(wait(busy), day * ingest.TARGET_SEEN / 20, delta=60)
        self.now += 60                                                    # twenty matches within the hour:
        self.post([self.played(2000 + n, 3000 - n) for n in range(20)])
        self.work([self.report(self.handed(busy), list(range(2000, 2020)), following=20)], more=False)
        self.assertEqual(wait(busy), ingest.MIN_INTERVAL)                 # never more often than this
        other = self.send("/v1/work", {"platform": "HN1", "start": busy}).get_json()["players"][0]
        self.send("/v1/work", {"platform": "HN1", "more": False, "reports": [self.report(other, list(range(1, 6)))]})
        due = self.db.execute("SELECT due_at FROM players WHERE platform = 'HN1'").fetchone()[0]
        self.assertEqual(due - int(self.now), ingest.UNKNOWN_SPAN * ingest.TARGET_SEEN // 5)   # no held match to judge by

    def test_a_list_is_read_one_page_and_never_further_back(self):
        # The League client answers a request for a player's older places with the same latest 20 matches. Asking
        # for them was a third of all client requests until this was measured (25 Nov 2026).
        self.post(self.games[:6])
        lacking = [game["gameId"] for game in self.games[6:9]]
        top = int(self.now * 1000) - 1000
        job = self.handed(self.PLAYER)
        self.assertEqual(self.shape(job), {"since": self.season, "begin": 0, "pages": 1})
        answer = self.work([self.report(job, lacking, read_to=top, following=20)])
        self.assertEqual(sorted(answer["games"]), lacking)
        self.assertIsNone(self.item(answer, self.PLAYER))                 # the list goes on, but is not read on
        self.assertEqual(self.player(self.PLAYER)[1:3], (top, int(self.now)))   # it counts as read, up to its newest
        for _ in range(8):                                                # and no request ever names an older place
            answer = self.work()
            self.assertTrue(all((item["begin"], item["pages"]) == (0, 1) for item in answer["players"]))

    def test_an_interrupted_read_loses_nothing(self):
        job = self.handed(self.PLAYER)                                    # ... and that collector is never heard of again
        bob = self.add_key("bob")
        self.assertIsNone(self.item(self.work(key=bob), self.PLAYER))
        self.now += ingest.LEASE_SECONDS + 1
        again = self.handed(self.PLAYER, key=bob)
        self.assertEqual(self.shape(again), self.shape(job))              # handed out again, the same read
        self.assertEqual(self.player(self.PLAYER)[2], 0)                  # not marked as read meanwhile
        self.work([self.report(again, [1, 2, 3])], key=bob, more=False)
        self.assertEqual(self.count("wanted"), 3)

    def test_a_late_report_cannot_undo_newer_progress(self):
        # The review's sequences: a report that arrives after its read was handed to someone else.
        alice = self.handed(self.PLAYER)                                  # alice is handed the list ...
        self.now += ingest.LEASE_SECONDS + 1                              # ... and goes into a game
        bob = self.add_key("bob")
        redo = self.handed(self.PLAYER, key=bob)
        self.work([self.report(redo, [9001], read_to=50)], key=bob, more=False)
        state = self.player(self.PLAYER)
        self.work([self.report(alice, [9002], read_to=5)], more=False)    # alice's report, much later
        self.assertEqual(self.player(self.PLAYER), state)                 # changes nothing about the list ...
        self.assertEqual(self.count("wanted"), 2)                         # ... though its match is still wanted
        failed = self.handed(self.PLAYER)                                 # a failed report from an old read, too
        self.now += ingest.LEASE_SECONDS + 1
        self.handed(self.PLAYER, key=bob)
        before = self.player(self.PLAYER)
        self.work([self.report(failed, [], complete=False)], more=False)
        self.assertEqual(self.player(self.PLAYER), before)

    def test_one_report_twice_in_a_request_counts_once(self):
        job = self.handed(self.PLAYER)
        self.work([self.report(job, [7], complete=False)] * 2, more=False)
        self.assertEqual((self.player(self.PLAYER)[4], self.count("wanted")), (1, 1))     # one failure, one match

    def test_a_failed_read_is_retried_with_growing_waits(self):
        self.work([self.report(self.handed(self.PLAYER), [], read_to=1)], more=False)
        before = self.player(self.PLAYER)[1]
        waits = []
        for _ in range(3):
            job = self.handed(self.PLAYER)
            self.work([self.report(job, [], complete=False, read_to=int(self.now * 1000))], more=False)
            waits.append(self.player(self.PLAYER)[3] - int(self.now))
        self.assertEqual(waits, [ingest.RETRY_SECONDS, ingest.RETRY_SECONDS * 2, ingest.RETRY_SECONDS * 4])
        self.assertEqual(self.player(self.PLAYER)[1], before)             # a failed read does not move the mark

    def test_a_failing_list_backs_off_and_does_not_crowd_out_others(self):
        self.post(self.games)
        everyone = [row[0] for row in self.db.execute("SELECT puuid FROM players ORDER BY games DESC, rowid DESC")]
        failing, others = everyone[:5], everyone[5:]                      # the five that would be read first
        handed = {puuid: 0 for puuid in everyone}
        for _ in range(200):                                              # 200 requests over about 33 hours
            self.now += 600
            answer = self.work()
            reports = []
            for item in answer["players"]:
                handed[item["puuid"]] += 1
                reports.append(self.report(item, [], complete=item["puuid"] not in failing))
            self.work(reports, more=False)
        self.assertTrue(all(handed[puuid] <= 12 for puuid in failing), handed)    # backed off: not 200 times
        self.assertTrue(all(handed[puuid] >= 1 for puuid in others), handed)      # and everyone else had a turn
        self.assertTrue(all(self.player(puuid)[2] > 0 for puuid in others))
        self.assertTrue(all(self.player(puuid)[2] == 0 for puuid in failing))     # never marked as read

    def test_being_seen_in_another_match_does_not_undo_a_failures_wait(self):
        job = self.handed(self.PLAYER)
        self.work([self.report(job, [], complete=False)], more=False)
        due = self.player(self.PLAYER)[3]
        game = copy.deepcopy(self.games[0])
        game["participantIdentities"][0]["player"]["puuid"] = self.PLAYER
        self.post([game])
        self.assertEqual(self.player(self.PLAYER)[3], due)
        self.assertEqual(self.work()["players"] and self.item(self.work(), self.PLAYER), None)

    def test_moving_the_season_later_ends_the_windows_before_it(self):
        """A silent bug here would waste helpers' League memory on matches the rankings cannot use, or end lists that
        still hold some they can."""
        new = ingest.date_ms(utc_date(self.now - 5 * 86400))
        lists = {"before": (new - 1, 0), "at the date": (new, 0), "after": (new + 1, 0), "not known": (0, 0),
                 "handed out now": (new - 1, int(self.now) + 600)}
        with self.db:
            for puuid, (deep_to, leased) in lists.items():
                self.db.execute("INSERT INTO players(platform, puuid, games, checked_at, due_at, back, deep, deep_to, "
                                "deep_pace, deep_key, deep_due, deep_fails, leased_until) "
                                "VALUES('HN1', ?, 9, 1, 0, 2, 200, ?, 4320, 7, 0, 1, ?)", (puuid, deep_to, leased))
        self.assertIn("2 match lists have already been read back",
                      self.admin("policy", "--season-start", utc_date(self.now - 5 * 86400)))
        after = dict((row[0], row[1:]) for row in self.db.execute(
            "SELECT puuid, back, deep, deep_key, deep_fails FROM players WHERE platform = 'HN1'"))
        for puuid in lists:
            ended = puuid in ("before", "at the date")
            self.assertEqual(after[puuid], (1, 0, 0, 0) if ended else (2, 200, 7, 1), puuid)
        self.assertNotIn("already been read back", self.admin("policy", "--delay", "2"))     # only when the date moves

    def test_moving_the_season_earlier_reads_the_lists_again(self):
        self.post(self.games)
        self.work([self.report(self.handed(self.PLAYER), [], read_to=int(self.now * 1000))], more=False)
        self.assertGreater(self.player(self.PLAYER)[3], self.now)         # not due for a long time
        earlier = utc_date(self.now - 60 * 86400)
        self.assertIn("1 match lists will be read again", self.admin("policy", "--season-start", earlier))
        again = self.item(self.work(), self.PLAYER)                       # due at once, ahead of players never read,
        self.assertEqual(self.shape(again), {"since": ingest.date_ms(earlier), "begin": 0, "pages": 1})   # back to the new date
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM players WHERE back").fetchone()[0], 0)

    def test_what_list_reads_found_is_counted_by_day(self):
        # The site's figure for how complete a day is comes from these counts.
        day = 86400
        self.post([self.played(1001, 5 * day), self.played(1003, 3 * day), self.played(1005, 3600)])
        # 1002 is not held and, by its neighbour, five days old; 1006 is not held either but was only just played.
        self.work([self.report(self.handed(self.PLAYER), [1001, 1002, 1003, 1005, 1006])], more=False)
        self.work([self.report("o" * 36, [1002]), self.report("f" * 36, [], complete=False)], more=False)
        today = utc_date(self.now)
        self.assertEqual(self.db.execute("SELECT pages, places, lists, failed, seen, held, new FROM read_days").fetchall(),
                         [(1, 20, 3, 1, 6, 3, 2)])
        self.assertEqual(self.db.execute("SELECT played, seen, held FROM seen_days ORDER BY played").fetchall(),
                         [(utc_date(self.now - 5 * day), 3, 1), (utc_date(self.now - 3 * day), 1, 1)])
        reads = json.loads(self.relay("status"))["reads"]["WT1"]
        self.assertEqual({name: reads["days"][0][name] for name in ("day", "pages", "lists", "failed", "seen", "held", "new")},
                         {"day": today, "pages": 1, "lists": 3, "failed": 1, "seen": 6, "held": 3, "new": 2})
        self.assertEqual(reads["played"][0], {"day": utc_date(self.now - 5 * day), "seen": 3, "held": 1})
        self.assertIn("lists read %s: 3 (1 failed, 0 answered from a saved copy) for 1 asked with 20 places; 1 reached "
                      "the season's start; Arena matches they showed: 6, 3 held already, 2 not seen before" % today,
                      self.admin("stats"))

    def test_choosing_lists_never_looks_through_every_player(self):
        # Work is handed out while holding the database's only write lock, with 300,000 players on one server:
        # a search or a sort through all of them would stall every upload.
        for sql in (ingest.DUE_AGAIN, ingest.NEVER_READ, ingest.DUE_TOP, ingest.FIRST_READS, ingest.FIRST_READS_OF):
            plan = " | ".join(row[3] for row in self.db.execute("EXPLAIN QUERY PLAN " + sql, ("WT1",) + (0,) * (sql.count("?") - 1)))
            self.assertRegex(plan, r"^SEARCH players USING INDEX players_(again|never|top|back) \(platform=\?")
            self.assertNotIn("B-TREE", plan)                              # nothing is sorted
        self.assertIn("(platform=? AND games=?)", " ".join(row[3] for row in self.db.execute(
            "EXPLAIN QUERY PLAN " + ingest.FIRST_READS_OF, ("WT1",) + (0,) * 6)))     # (one number of held matches)
        for sql in ("SELECT platform, games, pace FROM players INDEXED BY players_paced WHERE pace > 0",
                    "SELECT games, COUNT(*) FROM players INDEXED BY players_back WHERE platform = 'WT1' AND back = 0 "
                    "GROUP BY games",
                    "SELECT deep_key, COUNT(*), AVG(deep_pace), AVG(games) FROM players INDEXED BY players_deep "
                    "WHERE platform = 'WT1' AND deep > 0 GROUP BY deep_key"):
            plan = " ".join(row[3] for row in self.db.execute("EXPLAIN QUERY PLAN " + sql))
            self.assertRegex(plan, "COVERING INDEX players_(paced|back|deep)")    # (judging which lists are worth most
            self.assertNotIn("B-TREE", plan)                              # reads only an index, outside the write lock)
        # A deeper window: one window key's players, each checked against the installs holding a copy of its list.
        plan = " | ".join(row[3] for row in self.db.execute("EXPLAIN QUERY PLAN " + ingest.DEEPER_OF,
                                                             ("WT1",) + (0,) * (ingest.DEEPER_OF.count("?") - 1)))
        self.assertRegex(plan, r"^SEARCH players USING INDEX players_deep \(platform=\? AND deep_key=\?\)")
        self.assertIn("SEARCH c USING INDEX sqlite_autoindex_copies_1 (platform=? AND puuid=? AND contributor_id=?)", plan)
        self.assertNotIn("SCAN", plan)
        self.assertNotIn("B-TREE", plan)

    def test_a_database_from_the_version_before_carries_on(self):
        # The live database holds 300,000 players and 200,000 lists waiting: the change-over must lose none of that
        # work, ask for nothing twice and still let the version before run on the same file.
        self.post(self.games)
        counts = dict(self.db.execute("SELECT puuid, games FROM players"))
        reader = max(counts, key=counts.get)
        self.db.executescript("""
            DROP INDEX players_again; DROP INDEX players_never; DROP INDEX players_back;
            DROP INDEX players_top; DROP INDEX players_deeper; DROP INDEX players_paced;
            DROP TABLE read_days; DROP TABLE seen_days; DROP TABLE size_days;
            ALTER TABLE players DROP COLUMN back; ALTER TABLE players DROP COLUMN depth; ALTER TABLE players DROP COLUMN pace;
            ALTER TABLE players DROP COLUMN want; ALTER TABLE players DROP COLUMN reader;
            ALTER TABLE players DROP COLUMN reader_at;
            CREATE INDEX players_due ON players(platform, due_at);
            CREATE INDEX players_older_part ON players(platform, games) WHERE resume IS NOT NULL;
            CREATE INDEX players_unread ON players(platform) WHERE checked_at = 0;""")
        # As the version before left them: players never read, due long ago; one read with an older part set aside
        # and overdue; one read and not due yet; one in the middle of a read.
        self.db.execute("UPDATE players SET due_at = ? - games * 21600", (int(self.now) - 9 * 86400,))
        self.db.execute("INSERT INTO players(platform, puuid, checked_at, due_at, resume, resume_floor) "
                        "VALUES('WT1', 'overdue-000000000000000000', 5, 10, 80, 1)")
        self.db.execute("INSERT INTO players(platform, puuid, checked_at, due_at, resume) "
                        "VALUES('WT1', 'not-due-000000000000000000', 5, ?, 20)", (int(self.now) + 86400,))
        self.db.execute("UPDATE players SET leased_until = ?, job = 'old-token', walk_new = 3 WHERE puuid = ?",
                        (int(self.now) + 600, reader))
        self.db.commit()
        ingest.prepared.clear()
        ingest.connect().close()                                          # the new version starts on that file
        indexes = {row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type = 'index'")}
        self.assertTrue({"players_again", "players_never", "players_back", "players_top", "players_deeper",
                         "players_paced"} <= indexes)
        self.assertFalse({"players_due", "players_older_part", "players_unread"} & indexes)
        answer = self.work([{"puuid": reader, "job": "old-token", "ids": [77], "newest": 5, "next": 20, "failed": False}])
        self.assertEqual(answer["games"], [77])                           # the read under way is taken, and ends there
        self.assertGreater(self.player(reader)[2], 0)
        handed = [item["puuid"] for item in answer["players"]]
        self.assertEqual(handed[0], "overdue-000000000000000000")         # the overdue list first, from its top ...
        self.assertTrue(all((item["begin"], item["pages"]) == (0, 1) for item in answer["players"]))
        self.assertNotIn("not-due-000000000000000000", handed)            # ... then never-read players, most matches first
        self.assertEqual([counts[puuid] for puuid in handed[1:]],
                         sorted((n for puuid, n in counts.items() if puuid != reader), reverse=True)[:len(handed) - 1])
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        deep = self.work(key=self.add_key("bob"), block=200)["players"]   # a collector that reads in one request gets
        again = self.item({"players": deep}, reader)                      # the list just read as a page of 20 (its player
        self.assertEqual((again["count"], again["since"]), (200, self.season))   # is in the most held matches), further
        self.assertEqual([counts[item["puuid"]] for item in deep],        # back, with the others never read in one, the
                         sorted(counts.values(), reverse=True)[:len(deep)])   # ones in the most held matches first

    def test_a_collector_that_is_stopping_is_handed_nothing(self):
        self.post(self.games)
        answer = self.work([self.report(self.PLAYER, [777])], more=False)
        self.assertEqual((answer["games"], answer["players"]), ([], []))
        self.assertEqual(self.count("wanted"), 1)                         # but its report was taken

    def test_nothing_is_handed_out_while_collection_is_switched_off(self):
        self.post(self.games)
        self.admin("policy", "--off")
        answer = self.work([self.report(self.PLAYER, [777])])
        self.assertEqual((answer["games"], answer["players"], answer["policy"]["enabled"]), ([], [], False))
        self.assertEqual(self.count("wanted"), 1)

    def test_a_match_given_up_on_does_not_send_the_others_twice(self):
        self.work([self.report(self.PLAYER, [100, 200])], more=False)
        self.db.execute("UPDATE wanted SET tries = ? WHERE game_id = 200", (ingest.GAME_TRIES,))
        self.db.commit()
        self.assertEqual(self.work()["games"], [100])
        self.assertEqual(self.db.execute("SELECT tries FROM wanted WHERE game_id = 100").fetchone()[0], 1)

    def test_a_full_load_of_matches_means_no_more_lists(self):
        self.post(self.games)
        answer = self.work([self.report(self.PLAYER, list(range(5000, 5300)))])
        self.assertEqual(len(answer["games"]), ingest.GAMES_PER_ROUND)
        self.assertEqual(answer["players"], [])

    def test_a_new_server_starts_from_the_collectors_own_account(self):
        answer = self.work(start=self.PLAYER)
        self.assertEqual(self.shape(self.item(answer, self.PLAYER)), {"since": self.season, "begin": 0, "pages": 1})
        self.work([self.report(self.item(answer, self.PLAYER), [])], more=False)
        before = self.player(self.PLAYER)
        self.work(start=self.PLAYER, more=False)                          # naming it again changes nothing
        self.assertEqual(self.player(self.PLAYER), before)

    def test_work_is_kept_apart_by_server(self):
        self.post(self.games)
        answer = self.send("/v1/work", {"platform": "HN1", "reports": []}).get_json()
        self.assertEqual((answer["games"], answer["players"], answer["wait"]), ([], [], 60))
        self.assertEqual(self.send("/v1/work", {"platform": "oc1"}).status_code, 400)

    def test_reading_cannot_be_marked_beyond_the_present(self):
        self.work([self.report(self.handed(self.PLAYER), [], read_to=2 ** 52)], more=False)
        self.assertLessEqual(self.player(self.PLAYER)[1], int(self.now * 1000))


class ListsInOneRequest(ServerCase):
    """Collectors that read a list in one request (0.3.8 on). A League client gives as many of a player's latest
    matches as the first request for that player asked for, keeps a copy, and answers every later request from the
    copy. So the endpoint says how many to ask for, and never takes a failed, short or saved-copy answer for a full read."""

    PLAYER = "22222222-3333-4444-5555-666666666666"
    DAY = 86400

    def setUp(self):
        super().setUp()
        self.days = (self.now - self.season / 1000) / self.DAY           # since the season began
        self.addCleanup(setattr, ingest, "DEFAULT_RATE", ingest.DEFAULT_RATE)

    @staticmethod
    def pages(places, most=200):
        """`places` as whole pages of 20, at most `most`."""
        return min(most, 20 * -int(-places // 20))

    def read(self, item, ids=(), listed=None, oldest_days=1.0, took=3.0, complete=True, following=0, key=None, block=200):
        """Report a read of the list handed out as `item`: `listed` matches going back `oldest_days`."""
        listed = item["count"] if listed is None else listed
        report = {"puuid": item["puuid"], "job": item["job"], "ids": list(ids), "failed": not complete, "next": following,
                  "begin": 0, "newest": int(self.now * 1000) - 5000, "asked": item["count"], "listed": listed,
                  "oldest": int((self.now - oldest_days * self.DAY) * 1000) if listed else 0, "took": took}
        return self.work([report], more=False, block=block, key=key)

    def state(self, puuid=None):
        return self.db.execute("SELECT checked_at, back, depth, pace, fails FROM players WHERE puuid = ?",
                               (puuid or self.PLAYER,)).fetchone()

    def first(self, puuid=None, games=10, block=200):
        """The hand-out of a first read to a collector that reads a list in one request, for a player in `games`
        held matches."""
        self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, ?, 0)",
                        (puuid or self.PLAYER, games))
        self.db.commit()
        return self.handed(puuid or self.PLAYER, block=block)

    def test_a_collector_is_told_how_many_matches_to_ask_for(self):
        self.post(self.games)                                             # 20 players never read
        again = lambda *reports, **said: (self.db.execute("UPDATE players SET leased_until = 0"), self.db.commit(),
                                          self.work(*reports, **said))[2]
        self.assertTrue(all("count" not in item and item["pages"] == 1 for item in again()["players"]))   # up to 0.3.7
        new = again(block=200)["players"]                                 # a first read: all one request gives
        self.assertEqual({item["count"] for item in new}, {200})
        self.assertTrue(all((item["begin"], item["pages"], item["since"]) == (0, 1, self.season) for item in new))
        self.assertEqual({item["count"] for item in again(block=1000)["players"]}, {200})   # no client lists more
        many = again(block=200, lists=20)["players"]                      # an answer holds 20 lists at most, and of places
        self.assertLess(len(many), 20)                                    # no more than a collector gets through in time
        self.assertLessEqual(sum(item["count"] for item in many), ingest.PLACES_PER_ROUND)
        self.assertEqual({item["count"] for item in again(block=60)["players"]}, {60})      # never more than it can ask for
        self.assertEqual(len(again(block=200, lists=3)["players"]), 3)                      # as many lists as it has room for
        full = again([self.report("f" * 36, list(range(7000, 7005)))], block=200, lists=0)
        self.assertEqual((len(full["games"]), full["players"]), (5, []))                    # (which may be none)
        self.assertIn("up to 100 matches", self.admin("policy", "--block", "100"))          # turned down, and at once
        self.assertEqual({item["count"] for item in again(block=200)["players"]}, {100})
        self.admin("policy", "--block", "20")                                               # ... or off: a page for all
        self.assertEqual({item["count"] for item in again(block=200)["players"]}, {20})
        self.assertIn("Not understood", self.admin("policy", "--block", "5"))
        self.assertIn("Not understood", self.admin("policy", "--block", "300"))             # more than any client lists
        self.db.execute("UPDATE settings SET value = '1000' WHERE name = 'block'")          # (as set before 27 Nov)
        self.db.commit()
        self.assertEqual({item["count"] for item in again(block=1000)["players"]}, {200})

    def test_the_lists_of_players_in_a_match_played_lately_are_read_before_the_overdue_ones(self):
        # Why: if hot re-reads silently stop, China's matches go back to turning up a day late (HN1, Dec 2026).
        hot, recent, *_ = ingest.human_players(self.played(1, 0))
        old, bob = "o" * 36, self.add_key("bob")
        alice = self.db.execute("SELECT id FROM contributors WHERE name = 'alice'").fetchone()[0]
        now, day = int(self.now), self.DAY
        for puuid, read, due in ((hot, now - day // 2, now + 5 * day),     # read by alice 12 h ago, not due for days
                                 (recent, now - 3600, now + 5 * day),      # read an hour ago
                                 (old, now - 40 * day, now - 30 * day)):   # a month overdue
            self.db.execute("INSERT INTO players(platform, puuid, games, due_at, checked_at, read_to, back, pace, reader, "
                            "reader_at) VALUES('WT1', ?, 3, ?, ?, ?, 2, 3600, ?, ?)", (puuid, due, read, read * 1000, alice, read))
        self.db.commit()
        hot_at = lambda puuid: self.db.execute("SELECT hot_at FROM players WHERE puuid = ?", (puuid,)).fetchone()[0]
        self.post([self.played(9000, ingest.HOT_SECONDS + 60)])                 # played too long ago: nothing hot
        self.assertEqual(hot_at(hot), 0)
        self.post([self.played(9001, 3600)])                                    # played an hour ago
        self.assertEqual((hot_at(hot), hot_at(recent)), (now - 3600, 0))        # (a list read lately is not hot)
        # Never to the install that read it last within a day (its client may answer from its copy): alice gets the
        # overdue list; bob gets the hot one first, read from the top for what came since (12 h at an hour a match).
        alices = [item["puuid"] for item in self.work(block=200, lists=2)["players"]]
        self.assertIn(old, alices)
        self.assertNotIn(hot, alices)
        item = self.work(key=bob, block=200, lists=2)["players"][0]
        self.assertEqual((item["puuid"], item["count"], item["since"]), (hot, 40, (now - day // 2) * 1000))
        self.read(item, ids=[9001, 9002, 9003], listed=13, oldest_days=0.5, key=bob)
        self.assertEqual(hot_at(hot), 0)                                        # read: hot no more
        self.assertEqual(self.db.execute("SELECT hot, hot_new FROM read_days").fetchone(), (1, 2))

    def test_only_a_read_that_got_there_counts_as_back_to_the_seasons_start(self):
        cases = {"reached the season's start": (dict(listed=200, oldest_days=60), 1),
                 "fewer than asked (the list's end? all the client gives?)": (dict(listed=137, oldest_days=9), 2),
                 "all that may be asked for, and it goes on": (dict(listed=200, oldest_days=9), 2),
                 "the client gave fewer than asked, whole pages": (dict(listed=100, oldest_days=9), 2),
                 "the client gave one page": (dict(listed=20, oldest_days=2), 2),
                 "the client listed nothing": (dict(listed=0), 0),
                 "failed": (dict(listed=0, complete=False), 0)}
        for number, (name, (answer, back)) in enumerate(cases.items()):
            puuid = "p%035d" % number
            item = self.first(puuid)
            self.assertEqual((item["count"], item["since"]), (200, self.season))
            self.read(item, ids=[5], **answer)
            self.assertEqual(self.state(puuid)[1:3], (back, answer["listed"]), name)
            self.assertEqual(self.state(puuid)[0] > 0, back > 0, name)    # (a failed read is no read at all)
        failed = self.handed("p%035d" % 6, block=200)
        self.assertEqual(failed["count"], 200)                            # the failed one is asked for in full again
        self.assertIsNone(self.item(self.work(block=200), "p%035d" % 1))  # none of the others: read, and not due
        # Less allowed, then more again: the ones that listed less than is allowed now are read in one request again,
        # by another install (its client has a copy of what it listed).
        self.admin("policy", "--block", "100")
        self.assertIn("3 match lists will be read again", self.admin("policy", "--block", "200"))
        self.assertEqual([puuid for puuid, in self.db.execute("SELECT puuid FROM players WHERE back = 0 AND checked_at > 0 "
                                                              "ORDER BY puuid")], ["p%035d" % number for number in (1, 3, 4)])
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        self.assertFalse({item["puuid"] for item in self.work(block=200)["players"]} & {"p%035d" % n for n in range(1, 5)})
        again = self.work(key=self.add_key("bob"), block=200)["players"]
        self.assertEqual(sorted((item["puuid"][-1], item["count"]) for item in again if item["puuid"] != "p%035d" % 6),
                         [("1", 200), ("3", 200), ("4", 200)])

    def test_a_read_in_one_request_is_as_far_back_as_a_list_can_be_seen(self):
        # A Tencent client lists 200 at most whatever is asked for, and its first request fixes its copy (measured 27
        # Nov 2026): handing such a list out again to be read further back cost volunteers a read for nothing new.
        item = self.first(games=12)
        self.assertEqual(item["count"], 200)
        self.read(item, ids=list(range(5, 30)), listed=200, oldest_days=10)   # it goes back 10 days only
        self.assertEqual(self.state()[1:4], (2, 200, 10 * self.DAY // 200))
        bob = self.add_key("bob")
        self.assertIsNone(self.item(self.work(key=bob, block=200), self.PLAYER))   # nobody reads it back further,
        self.db.execute("UPDATE players SET due_at = 0")
        self.db.commit()
        top = self.handed(self.PLAYER, key=bob, block=200)                # only for what is new at its top
        self.assertEqual((top["count"], top["since"]), (20, self.db.execute(
            "SELECT read_to FROM players WHERE puuid = ?", (self.PLAYER,)).fetchone()[0]))
        self.now += 30 * self.DAY                                         # and when even 200 come back all newer than
        late = self.handed(self.PLAYER, key=bob, block=200)               # the last read, the ones in between are out of
        self.assertEqual(late["count"], 200)                              # every request's reach: it stays as it is
        self.read(late, listed=200, oldest_days=2, key=bob)
        self.assertEqual(self.state()[1:3], (2, 200))

    def test_a_database_from_the_version_of_26_nov_carries_on(self):
        # The live database (480,000 players) is changed over when the service starts: the lists that version left to
        # be read further back can go no further, unless their read listed fewer than a client gives.
        checked = int(self.now) - 3600
        alice = self.db.execute("SELECT id FROM contributors WHERE name = 'alice'").fetchone()[0]
        self.db.executemany("INSERT INTO players(platform, puuid, back, depth, pace, games, checked_at, due_at, want, "
                            "reader, reader_at) VALUES('WT1', ?, 3, ?, 4320, 80, ?, ?, 40, ?, ?)",
                            [(puuid, depth, checked, checked + 86400, alice, checked)
                             for puuid, depth in (("a" * 36, 200), ("b" * 36, 120))])
        self.db.execute("INSERT INTO players(platform, puuid, back, depth, pace, games, checked_at, due_at) "
                        "VALUES('WT1', ?, 2, 200, 4320, 90, ?, ?)", ("c" * 36, checked, checked + 86400))
        self.db.commit()
        ingest.prepared.clear()
        ingest.connect().close()
        self.assertEqual(self.db.execute("SELECT puuid, back FROM players ORDER BY puuid").fetchall(),
                         [("a" * 36, 2), ("b" * 36, 0), ("c" * 36, 2)])
        self.assertIsNone(self.item(self.work(block=200), "b" * 36))      # not by the install that read it,
        again = self.item(self.work(key=self.add_key("bob"), block=200), "b" * 36)
        self.assertEqual((again["count"], again["since"]), (200, self.season))   # by another, in full

    def test_a_database_from_the_version_of_25_nov_carries_on(self):
        # The live database (370,000 players) is changed over when the service starts: the lists that version left cut
        # short below what collectors may ask for must be read again in one request, and nothing else may change.
        self.db.executescript("""
            DROP INDEX players_top; DROP INDEX players_deeper; DROP INDEX players_paced;
            ALTER TABLE players DROP COLUMN want; ALTER TABLE players DROP COLUMN reader;
            ALTER TABLE players DROP COLUMN reader_at; ALTER TABLE size_days DROP COLUMN took_ms;""")
        # As it left them: one read back to the season's start, one at the most a collector may ask for (200), one asked
        # for 60 that went on 4 days back, and one never read.
        checked = int(self.now) - 3600
        self.db.executemany("INSERT INTO players(platform, puuid, back, depth, pace, games, checked_at, due_at) "
                            "VALUES('WT1', ?, ?, ?, ?, ?, ?, ?)",
                            [("a" * 36, 1, 200, 8640, 50, checked, checked), ("b" * 36, 2, 200, 4320, 80, checked, checked),
                             ("c" * 36, 2, 60, 5760, 6, checked, checked + 86400), ("d" * 36, 0, 0, 0, 3, 0, 0)])
        self.db.commit()
        ingest.prepared.clear()
        ingest.connect().close()
        self.assertEqual(self.db.execute("SELECT puuid, back FROM players ORDER BY puuid").fetchall(),
                         [("a" * 36, 1), ("b" * 36, 2), ("c" * 36, 0), ("d" * 36, 0)])     # c: read in one request again
        self.assertIn("took_ms", {row[1] for row in self.db.execute("PRAGMA table_info(size_days)")})
        handed = {item["puuid"][0]: item for item in self.work(block=200)["players"]}
        self.assertEqual(sorted(handed), ["a", "b", "c", "d"])             # due again at their top, and read back
        self.assertEqual((handed["c"]["count"], handed["c"]["since"]), (200, self.season))
        self.assertEqual(handed["a"]["since"], self.db.execute("SELECT read_to FROM players WHERE puuid = ?",
                                                               ("a" * 36,)).fetchone()[0] or self.season)

    def test_progress_back_to_the_season_start_is_shown_per_server(self):
        # Admin decides from these lines whether the season's matches can be had in time and what to change: wrong
        # numbers here would send volunteers' time the wrong way for days.
        ingest.DEFAULT_RATE = 4.0
        players = [(1, 200, 0, 50), (1, 200, 0, 40), (2, 200, 8640, 30), (0, 0, 0, 25), (0, 0, 0, 3)]
        self.db.executemany("INSERT INTO players(platform, puuid, back, depth, pace, games, checked_at, due_at) "
                            "VALUES('WT1', ?, ?, ?, ?, ?, ?, ?)", [("p%035d" % n, back, depth, pace, games, 1 if back else 0,
                                                                     int(self.now) + 86400)
                                                                    for n, (back, depth, pace, games) in enumerate(players)])
        today = utc_date(self.now)
        self.db.execute("INSERT INTO size_days(day, platform, asked, fresh, listed, took_ms) VALUES(?, 'WT1', 200, 5, 1000, "
                        "80000)", (today,))
        self.db.execute("INSERT INTO read_days(platform, day, lists) VALUES('WT1', ?, 5)", (today,))
        self.db.execute("INSERT INTO seen_days(day, platform, played, seen, held) VALUES(?, 'WT1', '2026-10-10', 100, 53)",
                        (today,))
        self.db.commit()
        state = ingest.progress(self.db, "WT1", int(self.now))
        self.assertEqual({name: state[name] for name in ("reached", "as_far", "not_back", "not_back_regulars")},
                         {"reached": 2, "as_far": 1, "not_back": 2, "not_back_regulars": 1})
        self.assertEqual((state["places_left"], state["places_left_regulars"]), (400, 200))   # one read of 200 each
        self.assertEqual(state["seconds_a_place"], 0.08)
        self.assertAlmostEqual(state["hours_left"], 400 * 0.08 / 3600, delta=0.1)
        self.assertIsNone(state["season_held"])             # (OC1 is not one of China's servers: see SeasonHeld)
        # Every day 53% held (the one day judged), 4 matches a day (no list's pace judged): 200 reach back 50 days, and
        # a player's Arena matches a day are their held ones over the days held, at most 80% of their 4.
        worth = lambda games: min(games / (0.53 * self.days), 0.8 * 4) * 0.47 * min(50, self.days)
        self.assertAlmostEqual(state["worth_next"], (worth(25) + worth(3)) / 2, delta=0.1)
        self.assertAlmostEqual(state["worth_left"], worth(25) + worth(3), delta=1)
        self.assertEqual(json.loads(self.relay("status"))["reads"]["WT1"]["progress"], state)
        stats = self.admin("stats")
        self.assertIn("lists read in one request: 2 back to the season's start, 1 as far back as one request goes (a "
                      "client lists 200 at most); 2 not read in one request yet (1 of them of players in 20 or more held "
                      "matches)", stats)
        self.assertIn("to read those once each: about 0 client hours at 0.080 s a listed match;", stats)
        self.assertIn("what they should show (an estimate): about %.1f Arena matches not held yet a list for the next "
                      "1000 handed out" % state["worth_next"], stats)
        self.assertIn("the season held: not known (too few matches, or not one of China's servers)", stats)

    def test_the_lists_worth_the_most_matches_not_held_are_read_first(self):
        # Client time is the volunteers' own. A read shows a list's latest 200 matches at most, so the players in the
        # most held matches (who play the most) were the worst first reads on 27 Nov: 200 matches back to days held
        # already. The lists whose 200 reach back into days not held yet must go first.
        self.addCleanup(setattr, ingest, "FIT_MIN", ingest.FIT_MIN)
        ingest.FIT_MIN = 3
        today = utc_date(self.now)
        days = int(self.days)
        self.db.executemany("INSERT INTO seen_days(day, platform, played, seen, held) VALUES(?, 'WT1', ?, 100, ?)",
                            [(today, utc_date(self.now - back * self.DAY), 100 if back <= 20 else 10)
                             for back in range(2, days)])         # the last 20 days held, the ones before 10%
        # Lists read before (not due): of players in 256-511 held matches, 20 matches a day; in 32-63, 4 a day.
        self.db.executemany("INSERT INTO players(platform, puuid, games, pace, checked_at, back, depth, due_at) "
                            "VALUES('WT1', ?, ?, ?, 1, 2, 200, ?)",
                            [("%s%035d" % (name, n), games, 86400 // rate, int(self.now) + 86400)
                             for name, games, rate in (("x", 300, 20), ("y", 40, 4)) for n in range(3)])
        for puuid, games in (("h" * 36, 300), ("m" * 36, 40), ("l" * 36, 2), ("z" * 36, 0)):
            self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, ?, 0)", (puuid, games))
        self.db.commit()
        # The heavy player's 200 reach back 10 days, all held: nothing to find. The one in 40 reaches back 50 days, 30
        # of them 90% not held; the one in 2 as far (the nearest band judged), with fewer Arena matches.
        order = ingest.worths(self.db, "WT1", int(self.now))["order"]
        self.assertEqual([games for _, games, _ in order], [40, 2, 300, 0])
        held = 20 + self.days % 1                                         # (today, as far as it has gone, is held too)
        self.assertAlmostEqual(order[0][0], min(40 / (held + 0.1 * (self.days - held)), 3.2) * 0.9 * (min(50, self.days) - held),
                               delta=0.1)
        self.assertEqual(order[2][0], 0)
        self.assertEqual([item["puuid"][0] for item in self.work(block=200)["players"]], ["m", "l", "h", "z"])
        # A player in a number of held matches not judged yet (that is judged every 10 minutes) is still read, after.
        self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, 41, 0)", ("n" * 36,))
        self.db.commit()
        self.assertEqual([item["puuid"][0] for item in self.work(key=self.add_key("bob"), block=200)["players"]], ["n"])

    def test_how_fast_lists_fill_is_judged_by_band(self):
        # How far back a player's 200 matches reach decides which lists are read first (see the test above).
        self.addCleanup(setattr, ingest, "FIT_MIN", ingest.FIT_MIN)
        ingest.FIT_MIN = 3
        rows = [("WT1", "h%035d" % n, 100, 86400 // rate) for n, rate in enumerate((2, 4, 6, 8, 10))]   # 64-127 held
        rows += [("WT1", "l%035d" % n, 5, 86400 // rate) for n, rate in enumerate((1, 2, 3))]            # 4-7 held
        rows += [("KR", "k%035d" % n, 5, 86400 // rate) for n, rate in enumerate((20, 20, 20))]
        self.db.executemany("INSERT INTO players(platform, puuid, games, pace, checked_at, back, depth, due_at) "
                            "VALUES(?, ?, ?, ?, 1, 1, 200, ?)", [row + (int(self.now) + 86400,) for row in rows])
        self.db.commit()
        rates = ingest.list_rates(self.db, "WT1", int(self.now))
        self.assertEqual((rates[7], rates[3]), (6, 2))                    # its band's middle,
        self.assertEqual((rates[1], rates[5], rates[6], rates[10]), (2, 2, 6, 6))    # else the nearest band's (the lighter)
        self.assertEqual(ingest.list_rates(self.db, "NJ100", int(self.now))[7], 6)    # a server with none: all servers'
        ingest.FIT_MIN = 30
        ingest.fits.clear()
        ingest.DEFAULT_RATE = 3.0
        self.assertEqual(ingest.list_rates(self.db, "WT1", int(self.now))[7], 3.0)    # too few anywhere: DEFAULT_RATE

    def test_a_list_seen_back_to_the_start_is_read_again_only_for_what_is_new(self):
        self.read(self.first(), ids=[900, 901], listed=200, oldest_days=100)   # 200 matches in 100 days
        checked, back, depth, pace, _ = self.state()
        self.assertEqual((back, depth, pace), (1, 200, 100 * self.DAY // 200))
        top = self.db.execute("SELECT read_to FROM players WHERE puuid = ?", (self.PLAYER,)).fetchone()[0]
        self.now += 10 * self.DAY                                         # ten days on, about 20 more:
        again = self.handed(self.PLAYER, block=200)
        self.assertEqual((again["since"], again["count"]), (top, 40))     # asked for with places to spare
        self.read(again, ids=[902], listed=40, oldest_days=20)
        self.assertEqual(self.state()[1], 1)
        self.now += 10 * self.DAY
        late = self.handed(self.PLAYER, block=200)
        self.read(late, listed=late["count"], oldest_days=1, following=late["count"])   # every place newer than last time:
        self.assertEqual(self.state()[1], 0)                              # matches were missed, so back it goes,
        self.assertIsNone(self.handed(self.PLAYER, block=200))            # by another install (this client has a copy)
        back_again = self.handed(self.PLAYER, key=self.add_key("bob"), block=200)
        self.assertEqual(back_again["since"], self.season)                # everything since the season began,
        self.assertEqual(back_again["count"], 200)                        # which at one match in 36 minutes is over 200

    def test_a_saved_copy_is_not_a_read(self):
        self.read(self.first(), ids=[900], listed=200, oldest_days=100)
        before = self.state()
        self.now += 3 * self.DAY
        self.read(self.handed(self.PLAYER, block=200), ids=[900, 901], listed=200, took=0.05)   # the client's copy
        self.assertEqual(self.state()[:4], before[:4])                    # nothing about the list has changed,
        self.assertEqual(self.count("wanted"), 2)                         # though what it shows is still wanted
        self.assertIsNone(self.item(self.work(block=200), self.PLAYER))   # and it is tried again later, like a failure
        self.now += ingest.RETRY_SECONDS + 1
        self.read(self.item(self.work(block=200), self.PLAYER), ids=[902], listed=40, oldest_days=5, took=4.2)
        self.assertEqual(self.state()[0], int(self.now))
        self.read(self.first("q" * 36), listed=3, oldest_days=400, took=0.2)   # a list of three matches, quickly answered,
        self.assertEqual(self.state("q" * 36)[1], 1)                      # is no copy: it goes back before the season
        own = self.first("o" * 36, games=0)                               # A list nobody has read, from a client's copy
        self.assertEqual(own["count"], 200)                               # (a collector looks at its own when it starts):
        self.read(own, ids=[903, 904], listed=20, oldest_days=3, took=0.02)
        self.assertEqual(self.state("o" * 36)[:3], (int(self.now), 0, 20))    # that is a read of what it shows,
        self.assertEqual(self.db.execute("SELECT SUM(saved), SUM(lists) FROM read_days").fetchone(), (2, 5))
        # Why: but not of all that one request gives. Taken for that, a helper's own list, the only one there is on a
        # server with no data, was never read past its latest 20 matches, and nothing showed it.
        self.assertIsNone(self.item(self.work(block=200), "o" * 36))      # this client would answer from its copy again
        another = self.add_key("another")
        other = self.item(self.work(block=200, key=another), "o" * 36)
        self.assertEqual((other["count"], other["since"]), (200, self.season))
        self.read(other, ids=list(range(903, 950)), listed=200, oldest_days=40, took=15, key=another)
        self.assertEqual(self.state("o" * 36)[:3], (int(self.now), 2, 200))

    def test_players_read_as_a_page_of_20_are_read_back_first_the_ones_in_the_most_matches(self):
        self.post(self.games)                                             # 20 players in 5 to 12 held matches
        counts = dict(self.db.execute("SELECT puuid, games FROM players"))
        seen = sorted(counts, key=counts.get)[-6:]                        # the six in the most were read by a 0.3.7
        self.db.executemany("UPDATE players SET checked_at = ?, read_to = ?, due_at = ? WHERE puuid = ?",
                            [(int(self.now) - 600, int(self.now * 1000) - 900000, int(self.now) + 86400, p) for p in seen])
        self.db.commit()
        old = [item["puuid"] for item in self.work()["players"]]
        self.assertFalse(set(old) & set(seen))                            # a 0.3.7 is not handed them: not due again
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        new = self.work(block=200)["players"]                             # one that reads in one request is,
        self.assertEqual([counts[item["puuid"]] for item in new], sorted(counts.values(), reverse=True)[:len(new)])
        self.assertTrue(set(seen) <= {item["puuid"] for item in new})     # before anybody in fewer matches,
        self.assertTrue(all(item["since"] == self.season for item in new))   # and for everything since the season began
        self.assertEqual({item["count"] for item in new}, {200})

    def test_reads_are_counted_by_the_number_of_matches_asked_for(self):
        # These counts are how we learn, on the first day, whether a server's clients give more than 20.
        answers = [dict(ids=[5], listed=200, oldest_days=30, took=14.0), dict(listed=200, oldest_days=70, took=17.5),
                   dict(listed=20, oldest_days=2, took=1.6), dict(listed=200, took=0.04), dict(listed=0, complete=False, took=30.0)]
        for number, answer in enumerate(answers):
            self.read(self.first("p%035d" % number), **answer)
        self.admin("policy", "--block", "60")
        self.read(self.first("s" * 36), listed=60, oldest_days=6, took=4.0)
        today = utc_date(self.now)
        rows = self.db.execute("SELECT asked, handed, failed, saved, fresh, short, listed, reached, days_back, took_2, "
                               "took_20 FROM size_days WHERE day = ? ORDER BY asked", (today,)).fetchall()
        self.assertEqual(rows, [(60, 1, 0, 0, 1, 0, 60, 0, 6, 0, 0), (200, 5, 1, 1, 3, 1, 420, 1, 102, 1, 2)])
        sizes = json.loads(self.relay("status"))["reads"]["WT1"]["sizes"]
        self.assertEqual(sizes[1], {"asked": 200, "handed": 5, "failed": 1, "saved": 1, "fresh": 3, "new": 1, "short": 1,
                                    "listed": 420, "reached": 1, "days_back": 102, "seconds": 20})
        self.assertIn("lists of 200 places (3 days): 5 handed out, 1 failed, 1 from the client's saved copy, 3 fetched "
                      "afresh; those listed 140 matches each (1 fewer than asked), back 34 days (1 to the season's "
                      "start), with 0.3 new Arena matches each; the middle answer took up to 20 s", self.admin("stats"))
        self.assertEqual(self.db.execute("SELECT SUM(took_ms) FROM size_days WHERE asked = 200").fetchone()[0], 33100)
        self.admin("policy", "--block", "100")                            # lists are asked for by the page, so stats
        self.read(self.first("t" * 36), listed=100, oldest_days=9, took=8.0)    # shows sizes together
        self.assertIn("lists of 60-100 places (3 days): 2 handed out, 0 failed, 0 from the client's saved copy, 2 fetched "
                      "afresh; those listed 80 matches each", self.admin("stats"))
        self.assertEqual([size["asked"] for size in json.loads(self.relay("status"))["reads"]["WT1"]["sizes"]],
                         [60, 100, 200])

    def test_a_collector_of_one_page_cannot_mark_a_list_read_with_nothing_new(self):
        job = self.handed(self.PLAYER)
        self.work([self.report(job, [7], read_to=int(self.now * 1000))], more=False)
        checked = self.player(self.PLAYER)[2]
        self.now += 3 * self.DAY
        again = self.handed(self.PLAYER)
        self.work([self.report(again, [], read_to=0)], more=False)        # nothing newer: fresh, or its client's copy?
        self.assertEqual(self.player(self.PLAYER)[2], checked)            # not counted as a read,
        self.assertEqual(self.player(self.PLAYER)[3], int(self.now) + 3 * self.DAY)   # and tried again as long after
        again = self.handed(self.PLAYER)
        self.work([self.report(again, [], read_to=int(self.now * 1000) - 5)], more=False)   # a newer match: afresh
        self.assertEqual(self.player(self.PLAYER)[2], int(self.now))


class Sessions(ServerCase):
    """HN1 and HN10 follow players through a session of matches (ingest.Session): a list hot from a match started in the
    last 2 hours goes out an hour after that match began and again every half hour or more while that lasts, one list a
    team; hot lists may fill two thirds of an answer; quiet lists wait as long as they have been quiet. Elsewhere the
    rules of before (Work's test of hot lists)."""

    DAY, HOUR, MINUTE = 86400, 3600, 60
    SERVER = "HN1"

    def setUp(self):
        super().setUp()
        self.now = float(int(self.now))
        self.bob = self.add_key("bob")
        self.alice = self.db.execute("SELECT id FROM contributors WHERE name = 'alice'").fetchone()[0]

    def lists(self, read_ago, *puuids, back=2, newest_ago=None, server=None):
        """Lists read in one request `read_ago` seconds ago (by alice), not due for days."""
        now = int(self.now)
        newest = now - (read_ago if newest_ago is None else newest_ago)
        self.db.executemany(
            "INSERT INTO players(platform, puuid, games, due_at, checked_at, read_to, back, pace, reader, reader_at) "
            "VALUES(?, ?, 3, ?, ?, ?, ?, 3600, ?, ?)",
            [(server or self.SERVER, puuid, now + 5 * self.DAY, now - read_ago, newest * 1000, back, self.alice,
              now - read_ago) for puuid in puuids])
        self.db.commit()

    def match(self, game_id, ago, *sides, server=None, also=()):
        """Send an Arena match on the server, started `ago` seconds ago, of these teams (with the matches `also`)."""
        answer = self.post([self.game(game_id, ago, *sides, server=server), *also]).get_json()
        self.assertEqual((answer["accepted"], answer["policy"]["season_start"]), (1 + len(also), self.season))
        return int(self.now) - ago

    def game(self, game_id, ago, *sides, server=None):
        """An Arena match on the server, started `ago` seconds ago, of these teams."""
        game = copy.deepcopy(self.games[0])
        game.update(gameId=game_id, gameCreation=int((self.now - ago) * 1000), platformId=server or self.SERVER)
        seats = [(number, puuid) for number, side in enumerate(sides, start=1) for puuid in side]
        game["participantIdentities"] = [{"participantId": seat, "player": dict(game["participantIdentities"][0]["player"],
                                                                                 puuid=puuid)}
                                         for seat, (_, puuid) in enumerate(seats, start=1)]
        game["participants"] = [dict(game["participants"][0], participantId=seat,
                                     stats=dict(game["participants"][0]["stats"], playerSubteamId=team))
                                for seat, (team, _) in enumerate(seats, start=1)]
        return game

    def hot_at(self, puuid):
        return self.db.execute("SELECT hot_at FROM players WHERE puuid = ?", (puuid,)).fetchone()[0]

    def ask(self, key=None, lists=10, server=None):
        """The lists an install is handed now, released again unread."""
        answer = self.work(platform=server or self.SERVER, block=200, lists=lists, key=key or self.bob)
        self.assertEqual(answer["policy"]["season_start"], self.season)          # (the policy, as everywhere)
        handed = [item["puuid"] for item in answer["players"]]
        self.db.executemany("UPDATE players SET leased_until = 0, job = NULL WHERE puuid = ?", [(p,) for p in handed])
        self.db.commit()
        return handed

    def take(self, puuid, key=None, server=None):
        """Hand out `puuid`'s list alone (due now, the others held back for this one request)."""
        now = int(self.now)
        self.db.execute("UPDATE players SET due_at = 0, leased_until = 0 WHERE puuid = ?", (puuid,))
        others = [other for other, in self.db.execute("SELECT puuid FROM players WHERE puuid != ? AND leased_until < ?",
                                                      (puuid, now))]
        self.db.executemany("UPDATE players SET leased_until = ? WHERE puuid = ?", [(now + 5, other) for other in others])
        self.db.commit()
        item = self.item(self.work(platform=server or self.SERVER, block=200, key=key), puuid)
        self.db.executemany("UPDATE players SET leased_until = 0 WHERE puuid = ?", [(other,) for other in others])
        self.db.commit()
        return item

    def read(self, puuid, key=None, ids=(), server=None):
        """Hand out `puuid`'s list alone and report a read of it, fetched afresh: 5 matches listed, `ids` new."""
        server = server or self.SERVER
        item = self.take(puuid, key=key, server=server)
        report = {"puuid": puuid, "job": item["job"], "ids": list(ids), "failed": False, "next": 0, "begin": 0,
                  "newest": int(self.now * 1000) - 60000 if ids else 0, "asked": item["count"], "listed": 5,
                  "oldest": int((self.now - 3 * self.DAY) * 1000), "took": 3.0}
        self.work([report], platform=server, more=False, block=200, key=key)
        self.db.execute("UPDATE players SET due_at = ? WHERE puuid = ?", (int(self.now) + 5 * self.DAY, puuid))
        self.db.commit()

    def test_a_player_in_a_match_of_the_last_two_hours_is_read_again_while_the_session_lasts(self):
        # Why: matches were found 2-3 hours after they began (HN10, Dec 2026); most of a match's players go straight on
        # to another, which a read an hour after the first began shows. One list a team: three who play together show
        # the same matches.
        a1, a2, b1, b2, c1 = ("%s%035d" % (letter, n) for letter, n in (("a", 1), ("a", 2), ("b", 1), ("b", 2), ("c", 1)))
        self.lists(3 * self.DAY, a1, a2, c1)                      # read days ago
        self.lists(60, b1)                                          # read a minute ago (its read found the match)
        self.lists(0, b2, back=0)                                   # not read in one request yet: left to first reads
        self.db.execute("UPDATE players SET checked_at = 0, fails = 1 WHERE puuid = ?", (b2,))   # (none here)
        self.db.commit()
        started = self.match(9001, 40 * self.MINUTE, [a1, a2], [b1, b2], [c1])
        self.assertEqual([self.hot_at(p) for p in (a1, a2, b1, b2, c1)], [started, 0, started, 0, started])
        self.assertEqual(self.ask(), [])                            # 40 min in: the match and the next have not ended
        self.now += 25 * self.MINUTE                                # 65 min in: the ones not read for half an hour
        self.assertEqual(sorted(self.ask()), [a1, c1])
        self.read(a1)
        self.read(c1, ids=[7001])
        self.assertEqual((self.hot_at(a1), self.hot_at(c1)), (started, started))   # read, and still hot
        self.now += 5 * self.MINUTE
        self.assertEqual(self.ask(), [b1])                          # b1 half an hour after its read
        self.now += 30 * self.MINUTE                                # 100 min in: a1 and c1 half an hour after theirs,
        self.assertEqual(sorted(self.ask(key=self.key)), [a1, b1, c1])     # to alice too, who read them last
        self.read(a1, key=self.key)
        self.now += 30 * self.MINUTE                                # 130 min in: the window is over, and they were read
        self.assertEqual(self.ask(), [])                            # since the match began
        later = self.match(9002, 30 * self.MINUTE, [a2, a1])        # the team again: a1's list, as before
        self.assertEqual((self.hot_at(a1), self.hot_at(a2)), (later, 0))
        self.assertEqual(self.ask(), [])
        self.now += 30 * self.MINUTE
        self.assertEqual(self.ask(), [a1])
        self.read(a1)
        self.now += 3 * self.HOUR                                   # its last read is past the window: hot no more
        self.read(a1)
        self.assertEqual(self.hot_at(a1), 0)

    def test_a_list_hot_from_an_older_match_keeps_the_six_hours_and_is_read_once(self):
        old, recent, read_since = "o" * 36, "r" * 36, "s" * 36
        self.lists(7 * self.HOUR, old)
        self.lists(4 * self.HOUR, recent)
        self.lists(7 * self.HOUR, read_since)
        earlier = self.game(9000, 9 * self.DAY, [recent], [old])    # (one of several matches sent together)
        started = self.match(9001, 5 * self.HOUR, [old], [recent], also=[earlier])
        self.assertEqual((self.hot_at(old), self.hot_at(recent)), (started, 0))      # read in the last HOT_GAP: not hot
        self.match(9002, 10 * self.HOUR, [read_since], [recent])    # hot, but read since that match began
        self.assertEqual(self.ask(), [old])
        self.read(old)
        self.assertEqual(self.hot_at(old), 0)

    def test_hot_lists_may_fill_two_thirds_of_an_answer_there_and_half_elsewhere(self):
        for server, most in (("HN10", 4), ("WT1", 3)):
            players = ["%s%032d" % (server, n) for n in range(8)]
            self.lists(3 * self.DAY, *players, server=server)
            self.match(9100 + most, 70 * self.MINUTE, *([puuid] for puuid in players), server=server)
            self.assertEqual(len(self.ask(lists=6, server=server)), most, server)

    def test_a_quiet_player_is_read_again_no_sooner_than_they_have_been_quiet(self):
        # Why: most lists due again belong to players whose newest match is days old (HN1, Dec 2026).
        for server, due in (("HN1", 4 * self.DAY), ("WT1", 20 * 2 * self.HOUR)):
            puuid = "%s%032d" % (server, 1)
            self.lists(2 * self.HOUR, puuid, newest_ago=4 * self.DAY, server=server)
            item = self.take(puuid, server=server)
            report = {"puuid": puuid, "job": item["job"], "ids": [], "failed": False, "next": 0, "begin": 0,
                      "newest": 0, "asked": item["count"], "listed": 5, "oldest": int((self.now - 6 * self.DAY) * 1000),
                      "took": 3.0}
            self.work([report], platform=server, more=False, block=200)
            self.assertEqual(self.player(puuid)[3] - int(self.now), due, server)     # (20 x the 2 h since its last read)


class DeeperWindows(ServerCase):
    """Deeper windows (collectors from 0.3.11 on): the places of a list after what its first read in one request
    listed. A client lists 200 at most, but its first request for a player may start at any place, and every later
    request for that player gets the copy it made (measured on OC1, 27 Nov 2026). So another install than the ones that
    read the list is asked for places 200-399, then 400-599 ..., until a window reaches the season's start."""

    PLAYER = "33333333-4444-5555-6666-777777777777"
    DAY = 86400

    def setUp(self):
        super().setUp()
        self.keys = {"alice": self.key, "bob": self.add_key("bob"), "carol": self.add_key("carol")}
        self.days = (self.now - self.season / 1000) / self.DAY           # since the season began

    def ms(self, days_ago):
        return int((self.now - days_ago * self.DAY) * 1000)

    def ask(self, who, puuid=None, windows=1):
        """Hand `who` (from 0.3.11 on, unless `windows` is None) work with only this player's list waiting (the others
        are held back for this one request); return the hand-out of it or None. (Which windows are worth most is
        judged again first.)"""
        ingest.fits.clear()
        others = self.db.execute("SELECT puuid FROM players WHERE puuid != ? AND leased_until < ?",
                                 (puuid or self.PLAYER, int(self.now))).fetchall()
        self.db.executemany("UPDATE players SET leased_until = ? WHERE puuid = ?", [(int(self.now) + 5, p) for p, in others])
        self.db.commit()
        extra = {"windows": windows} if windows else {}
        answer = self.work(key=self.keys[who], block=1000, **extra)
        self.db.executemany("UPDATE players SET leased_until = 0 WHERE puuid = ?", others)
        self.db.commit()
        return self.item(answer, puuid or self.PLAYER)

    def read(self, who, item, ids=(), listed=None, oldest_days=1.0, took=17.0, cached=False, complete=True, window=None):
        """`who` reports the read of `item`: `listed` matches going back `oldest_days`; `cached`: the client's copy of
        other places (`window`; by default 0-199)."""
        listed = item["count"] if listed is None else listed
        asked = [item["begin"], item["begin"] + item["count"] - 1]
        report = {"puuid": item["puuid"], "job": item["job"], "ids": list(ids), "failed": not complete, "next": 0,
                  "begin": item["begin"], "newest": self.ms(1), "asked": item["count"], "listed": listed,
                  "oldest": self.ms(oldest_days) if listed else 0, "took": took, "cached": cached,
                  "window": window or ([0, 199] if cached else asked)}
        return self.work([report], more=False, key=self.keys[who], block=1000, windows=1)

    def first(self, who="alice", puuid=None, games=10, **answer):
        """A first read in one request of a player's list by `who`, reported with `answer`."""
        self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, ?, 0)",
                        (puuid or self.PLAYER, games))
        self.db.commit()
        item = self.ask(who, puuid)
        self.assertEqual((item["begin"], item["count"]), (0, 200))
        self.read(who, item, **answer)
        return item

    def deep(self, puuid=None):
        return self.db.execute("SELECT deep, deep_to, deep_pace, deep_fails, deep_due, back FROM players WHERE puuid = ?",
                               (puuid or self.PLAYER,)).fetchone()

    def counts(self, begin=200):
        return self.db.execute("SELECT handed, failed, copied, ignored, fresh, new, short, listed, reached FROM deep_days "
                               "WHERE begin = ?", (begin,)).fetchone()

    def test_a_list_is_read_down_window_by_window_to_the_seasons_start(self):
        # Why: the matches of early October are mostly in places 200 and further down heavy players' lists; a window
        # handed to the wrong install, or moved on wrongly, would skip them for good or cost volunteers reads for nothing.
        self.first(listed=200, oldest_days=10)                            # 200 matches in 10 days, not to the start
        self.assertEqual(self.deep(), (200, self.ms(10), 10 * self.DAY // 200, 0, int(self.now), 2))
        self.assertIsNone(self.ask("bob", windows=None))                  # not to a collector up to 0.3.10,
        self.assertIsNone(self.ask("alice"))                              # nor to the install that read it
        window = self.ask("bob")
        self.assertEqual({name: window[name] for name in ("begin", "count", "since")},
                         {"begin": 200, "count": 200, "since": self.season})
        self.read("bob", window, ids=[801, 802], oldest_days=25)          # places 200-399: 15 days further back
        self.assertEqual(self.deep(), (400, self.ms(25), 15 * self.DAY // 200, 0, int(self.now), 2))
        self.assertEqual(self.count("wanted"), 2)
        self.assertIsNone(self.ask("bob"))                                # both clients hold a copy now: the next one
        self.assertIsNone(self.ask("alice"))                              # goes to a third
        window = self.ask("carol")
        self.assertEqual((window["begin"], window["count"]), (400, 200))
        self.read("carol", window, ids=[803], oldest_days=self.days + 2)  # it reaches the season's start
        self.assertEqual(self.deep()[0::5], (0, 1))                       # seen back to it: no more windows
        self.assertEqual(self.counts(200), (1, 0, 0, 0, 1, 2, 0, 200, 0))
        self.assertEqual(self.counts(400), (1, 0, 0, 0, 1, 1, 0, 200, 1))
        self.assertEqual(self.db.execute("SELECT SUM(pages) FROM read_days").fetchone()[0], 1)   # (only the first read
        self.assertEqual(self.db.execute("SELECT SUM(handed) FROM size_days").fetchone()[0], 1)  # counts as a list)

    def test_windows_follow_only_full_first_reads_and_end_at_the_lists_end(self):
        # Why: a window after a list's end or past the season's start costs a volunteer's client a read for nothing.
        self.first(puuid="a" * 36, listed=137, oldest_days=10)            # fewer than asked: the list ends there
        self.first(puuid="b" * 36, listed=200, oldest_days=self.days + 1)   # to the season's start already
        self.first(puuid="c" * 36, listed=200, oldest_days=8)
        self.first(puuid="d" * 36, listed=200, oldest_days=8)
        self.assertEqual([self.deep(p * 36)[0] for p in "abcd"], [0, 0, 200, 200])
        self.read("bob", self.ask("bob", "c" * 36), listed=80, oldest_days=20)    # 80 of 200: the end
        self.read("bob", self.ask("bob", "d" * 36), listed=0)            # nothing there at all: the end too
        self.assertEqual([self.deep(p * 36)[0::5] for p in "cd"], [(0, 2), (0, 2)])
        self.assertEqual(self.counts(200)[4:7], (2, 0, 2))                # both read; both short of what was asked
        self.first(puuid="e" * 36, listed=200, oldest_days=8)
        self.db.execute("UPDATE players SET deep = ? WHERE puuid = ?", (ingest.MAX_DEPTH, "e" * 36))
        self.db.commit()
        self.read("bob", self.ask("bob", "e" * 36), listed=200, oldest_days=30)   # as deep as windows go
        self.assertEqual(self.deep("e" * 36)[0], 0)
        self.assertIsNone(self.ask("carol", "e" * 36))

    def test_a_window_answered_from_a_copy_goes_to_another_install_and_costs_the_list_nothing(self):
        # Why: the client answers from its copy whenever it read the player before (how long it keeps one is not
        # known); taken for a read, that window would be skipped, and held against the list it would wait for days.
        self.first(listed=200, oldest_days=10)
        window = self.ask("bob")
        self.read("bob", window, ids=[811, 812], listed=200, oldest_days=10, took=0.05, cached=True)   # places 0-199
        self.assertEqual(self.deep()[0], 200)                             # no read,
        self.assertEqual(self.deep()[3:5], (0, int(self.now)))            # nothing held against it,
        self.assertEqual(self.count("wanted"), 2)                         # what it showed is wanted all the same,
        self.assertIsNone(self.ask("bob"))                                # not to bob again,
        again = self.ask("carol")                                         # to another at once
        self.assertEqual(again["begin"], 200)
        self.assertEqual(self.counts(200)[:5], (2, 0, 1, 0, 0))
        # A copy of other places than those asked for is no read of a list's top either (0.3.11 says so).
        self.db.execute("UPDATE players SET due_at = 0, leased_until = 0")
        self.db.commit()
        before = self.db.execute("SELECT checked_at, read_to FROM players WHERE puuid = ?", (self.PLAYER,)).fetchone()
        top = self.handed(self.PLAYER, key=self.keys["alice"], block=1000, windows=1)
        self.assertEqual(top["begin"], 0)
        self.read("alice", top, listed=200, oldest_days=20, took=0.04, cached=True, window=[200, 399])
        self.assertEqual(self.db.execute("SELECT checked_at, read_to FROM players WHERE puuid = ?", (self.PLAYER,))
                         .fetchone(), before)
        self.assertEqual(self.db.execute("SELECT SUM(saved) FROM read_days").fetchone()[0], 1)
        # A slow answer is fetched afresh whatever places it names (how a Tencent client names them is not measured).
        self.now += ingest.RETRY_SECONDS + 1
        self.db.execute("UPDATE players SET due_at = 0, leased_until = 0")
        self.db.commit()
        top = self.handed(self.PLAYER, key=self.keys["alice"], block=1000, windows=1)
        self.read("alice", top, listed=top["count"], oldest_days=2, took=4.0, cached=True, window=[0, 199])
        self.assertEqual(self.db.execute("SELECT checked_at FROM players WHERE puuid = ?", (self.PLAYER,)).fetchone(),
                         (int(self.now),))

    def test_a_window_the_client_did_not_start_where_asked_waits_like_a_failure(self):
        # Why: whether Tencent's client starts where it is asked is not measured; if it does not, each such answer cost
        # a full read, so it must not come straight back, and must never be taken for the places asked for.
        self.first(listed=200, oldest_days=10)
        reached = self.deep()[1]
        self.read("bob", self.ask("bob"), ids=[821], listed=200, oldest_days=10, took=17.0, cached=True)  # fetched,
        self.assertEqual(self.deep()[0], 200)                             # but places 0-199
        self.assertEqual(self.deep()[3:5], (1, int(self.now) + ingest.RETRY_SECONDS))
        self.assertIsNone(self.ask("carol"))                              # not before its wait
        self.now += ingest.RETRY_SECONDS + 1
        window = self.ask("carol")
        self.read("carol", window, listed=200, oldest_days=6)             # the places asked for, but newer than the
        self.assertEqual(self.deep()[:4], (200, reached, 10 * self.DAY // 200, 2))      # first read reached
        self.assertEqual(self.deep()[4], int(self.now) + 2 * ingest.RETRY_SECONDS)
        self.assertEqual(self.counts(200)[1:5], (0, 0, 2, 0))
        self.assertEqual(self.db.execute("SELECT same_first FROM deep_days").fetchone()[0], 0)
        self.now += 2 * ingest.RETRY_SECONDS + 1
        self.keys["dave"] = self.add_key("dave")                          # (the other three hold copies now)
        self.read("dave", self.ask("dave"), complete=False)               # a failure waits the same way
        self.assertEqual(self.deep()[3:5], (3, int(self.now) + 4 * ingest.RETRY_SECONDS))
        self.now += 4 * ingest.RETRY_SECONDS + 1
        self.read("dave", self.ask("dave"), cached=True, window=[200, 400])   # its first place right, its last not:
        self.assertEqual(self.deep()[3], 4)                               # counted apart, as that may be how a client
        self.assertEqual(self.db.execute("SELECT same_first FROM deep_days").fetchone()[0], 1)    # names its places
        self.db.execute("DELETE FROM copies")
        self.now += 8 * ingest.RETRY_SECONDS + 1
        self.read("dave", self.ask("dave"), listed=200, oldest_days=20)   # (a failed read leaves no copy); a good read
        self.assertEqual(self.deep()[0::3], (400, 0))                     # starts the count afresh

    def test_windows_stop_on_a_server_where_most_answers_are_not_the_places_asked_for(self):
        # Why: if Tencent's client does not start where it is asked, or keeps copies long, every window would cost
        # volunteers' clients a read for nothing until someone noticed; this stops it by itself and says so.
        self.first(listed=200, oldest_days=10)
        today = utc_date(self.now)
        for platform, fresh, copied, ignored in (("WT1", 9, 6, 6), ("HN1", 1, 10, 8)):
            self.db.execute("INSERT INTO deep_days(day, platform, begin, fresh, copied, ignored) VALUES(?, ?, 200, ?, ?, ?)",
                            (today, platform, fresh, copied, ignored))
        self.db.commit()
        self.assertEqual(ingest.deeper_state(self.db, "WT1", int(self.now)), "stopped")    # 12 of 21: more than half
        self.assertEqual(ingest.deeper_state(self.db, "HN1", int(self.now)), "on")         # 18 of 19: too few to tell
        self.assertIsNone(self.ask("bob"))
        self.assertIn("deeper windows (the places of a list after what its first read listed): STOPPED on this server",
                      self.admin("stats"))
        self.assertEqual(json.loads(self.relay("status"))["reads"]["WT1"]["deeper"]["state"], "stopped")
        self.now += 2 * self.DAY                                          # once those days have passed, they go out
        self.assertEqual(self.ask("bob")["begin"], 200)                   # again
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        self.assertIn("deeper windows off", self.admin("policy", "--deeper", "off"))     # or off for every server,
        self.assertIsNone(self.ask("bob"))                                # with no release
        self.assertIn("off for every server (policy --deeper off)", self.admin("stats"))
        self.admin("policy", "--deeper", "on")
        self.assertEqual(self.ask("bob")["begin"], 200)

    def test_windows_go_out_by_what_they_should_show_among_first_reads(self):
        # Why: client time is the volunteers' own; a window into days held already must not go before a first read
        # into days not held, nor the other way round.
        self.addCleanup(setattr, ingest, "FIT_MIN", ingest.FIT_MIN)
        ingest.FIT_MIN = 3
        today = utc_date(self.now)
        self.db.executemany("INSERT INTO seen_days(day, platform, played, seen, held) VALUES(?, 'WT1', ?, 100, ?)",
                            [(today, utc_date(self.now - back * self.DAY), 100 if back <= 20 else 10)
                             for back in range(2, int(self.days))])         # the last 20 days held, the ones before 10%
        # Lists read before (not due): of players in 256-511 held matches 20 matches a day, in 32-63 4 a day.
        self.db.executemany("INSERT INTO players(platform, puuid, games, pace, checked_at, back, depth, due_at) "
                            "VALUES('WT1', ?, ?, ?, 1, 2, 200, ?)",
                            [("%s%035d" % (name, n), games, 86400 // rate, int(self.now) + self.DAY)
                             for name, games, rate in (("x", 300, 20), ("y", 40, 4)) for n in range(3)])
        for puuid, games in (("h" * 36, 300), ("m" * 36, 40)):          # first reads: 10 days back (held); 50 days
            self.db.execute("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', ?, ?, 0)", (puuid, games))
        # Windows of players in 300 held matches, 20 matches a day: from 25 days back (days not held), and from 12
        # days back (mostly held).
        for puuid, days_ago in (("d" * 36, 25), ("e" * 36, 12)):
            self.db.execute("INSERT INTO players(platform, puuid, games, pace, checked_at, back, depth, due_at, deep, "
                            "deep_to, deep_pace, deep_key) VALUES('WT1', ?, 300, 4320, 1, 2, 200, ?, 200, ?, 4320, ?)",
                            (puuid, int(self.now) + self.DAY, self.ms(days_ago), ingest.deep_key(self.ms(days_ago), 4320, 300)))
        self.db.commit()
        judged = ingest.worths(self.db, "WT1", int(self.now))
        held = 20 + self.days % 1 + 0.1 * (int(self.days) - 21)           # the days held, as the model counts them
        self.assertAlmostEqual(judged["deeper"][0][0], min(300 / held, 16) * 0.9 * 10, delta=0.5)   # 10 days not held
        handed = self.work(key=self.keys["bob"], block=1000, windows=1, lists=4)["players"]
        self.assertEqual([(item["puuid"][0], item["begin"]) for item in handed], [("d", 200), ("m", 0), ("e", 200), ("h", 0)])
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        older = self.work(key=self.keys["carol"], block=1000, lists=4)["players"]     # (no windows up to 0.3.10)
        self.assertEqual([item["puuid"][0] for item in older], ["m", "h"])

    def test_a_database_from_the_version_of_27_nov_carries_on(self):
        # Why: the live database (550,000 players) is changed over when the service starts; the lists read in full
        # so far must get their next window, and nothing else may change.
        self.db.executescript("""
            DROP INDEX players_deep; DROP TABLE deep_days; DROP TABLE copies;
            ALTER TABLE players DROP COLUMN deep; ALTER TABLE players DROP COLUMN deep_to;
            ALTER TABLE players DROP COLUMN deep_pace; ALTER TABLE players DROP COLUMN deep_key;
            ALTER TABLE players DROP COLUMN deep_due; ALTER TABLE players DROP COLUMN deep_fails;""")
        checked = int(self.now) - 3600
        alice = self.db.execute("SELECT id FROM contributors WHERE name = 'alice'").fetchone()[0]
        self.db.executemany("INSERT INTO players(platform, puuid, back, depth, pace, games, checked_at, due_at, reader, "
                            "reader_at) VALUES('WT1', ?, ?, ?, ?, 80, ?, ?, ?, ?)",
                            [(p * 36, back, depth, pace, checked, checked + self.DAY, alice, checked)
                             for p, back, depth, pace in (("a", 2, 200, 4320), ("b", 2, 137, 4320), ("c", 1, 200, 4320),
                                                          ("d", 0, 0, 0), ("e", 2, 200, 86400))])
        self.db.commit()
        ingest.prepared.clear()
        ingest.connect().close()
        rows = self.db.execute("SELECT puuid, back, deep, deep_to, deep_pace, deep_key / 256 FROM players "
                               "ORDER BY puuid").fetchall()
        season_day = self.season // 86400000
        self.assertEqual([row[:5] for row in rows], [("a" * 36, 2, 200, 0, 4320), ("b" * 36, 2, 0, 0, 0),
                                                     ("c" * 36, 1, 0, 0, 0), ("d" * 36, 0, 0, 0, 0),
                                                     ("e" * 36, 2, 200, 0, 86400)])
        self.assertEqual(rows[0][5], (checked - 4320 * 200) // 86400)     # judged from its pace,
        self.assertEqual(rows[4][5], season_day)                          # never before the season's start
        self.assertIsNone(self.ask("alice", "a" * 36))                    # (alice read it)
        window = self.ask("bob", "a" * 36)
        self.assertEqual(window["begin"], 200)
        self.read("bob", window, listed=200, oldest_days=30)              # how far back the read before went is not
        self.assertEqual(self.deep("a" * 36)[:2], (400, self.ms(30)))     # known: its pace is judged over all 400
        self.assertAlmostEqual(self.deep("a" * 36)[2], 30 * self.DAY / 400, delta=1)

    def test_stats_and_status_show_how_deeper_windows_did(self):
        # Why: whether Tencent's clients start where they are asked is first seen here; admin turns windows off or
        # leaves them on by these numbers.
        self.first(listed=200, oldest_days=10)
        self.read("bob", self.ask("bob"), took=0.05, cached=True)
        self.read("carol", self.ask("carol"), ids=[831, 832], listed=200, oldest_days=25, took=17.5)
        stats = self.admin("stats")
        self.assertRegex(stats, r"deeper windows \(the places of a list after what its first read listed\): on; 1 "
                                r"waiting; what they should show \(an estimate\): about [0-9.]+ Arena matches not held "
                                r"yet a window for the next 1000 handed out")
        self.assertIn("windows from place 200 (3 days): 2 handed out, 0 failed, 1 the client's copy of other places, 0 "
                      "not the places asked for (0 of those two said they began there), 1 read; those listed 200 matches "
                      "each (0 fewer than asked: the list's end), back 25 days (0 to the season's start), with 2.0 new "
                      "Arena matches each, 17.5 s each", stats)
        deeper = json.loads(self.relay("status"))["reads"]["WT1"]["deeper"]
        self.assertEqual((deeper["state"], deeper["waiting"]), ("on", 1))
        self.assertEqual(deeper["windows"], [{"begin": 200, "handed": 2, "failed": 0, "copied": 1, "ignored": 0,
                                              "same_first": 0, "fresh": 1, "new": 2, "short": 0, "listed": 200,
                                              "reached": 0, "days_back": 25, "took_ms": 17500}])
        self.assertIn("deeper windows are on (policy --deeper)", stats)


class RepeatTrial(ServerCase):
    """The log of lists an install reads again, and the trial that hands an install a list's next window a few minutes
    after it read the one before, in place of an ordinary window (policy --repeat-trial on)."""

    DAY = 86400
    ms, deep = DeeperWindows.ms, DeeperWindows.deep

    def setUp(self):
        super().setUp()
        self.keys = {"alice": self.key, "bob": self.add_key("bob"), "carol": self.add_key("carol")}
        self.ids = dict(self.db.execute("SELECT name, id FROM contributors"))
        self.made = 0

    def sql(self, statement, *values):
        self.db.execute(statement, values)
        self.db.commit()

    def named(self, wait):
        """A new player whose list has this wait."""
        while True:
            self.made += 1
            puuid = "trial-player-%023d" % self.made
            if ingest.TRIAL_WAITS[int(ingest.list_hash("WT1", puuid)[:8], 16) % 3] == wait:
                return puuid

    def ordinary(self, count=8, days_ago=20):
        """Deeper windows waiting (from `days_ago` back) that nobody's client holds a copy of."""
        key = ingest.deep_key(self.ms(days_ago), 4320, 40)
        self.db.executemany("INSERT INTO players(platform, puuid, games, pace, checked_at, back, depth, due_at, deep, "
                            "deep_to, deep_pace, deep_key) VALUES('WT1', ?, 40, 4320, 1, 2, 200, ?, 200, ?, 4320, ?)",
                            [("ordinary-%027d" % (self.made + n), int(self.now) + self.DAY, self.ms(days_ago), key)
                             for n in range(count)])
        self.made += count
        self.db.commit()

    def read_first(self, puuid, who="alice", **changes):
        """`who` reads the latest 200 matches of a player nobody has read; the next 200 are waiting after it."""
        self.db.execute("INSERT INTO players(platform, puuid, games, due_at, job, leased_until) "
                        "VALUES('WT1', ?, 40, 0, ?, ?)", (puuid, "first-" + puuid, int(self.now) + 900))
        self.db.commit()
        self.send_report(who, self.answer(puuid, "first-" + puuid, 0, 200, 10, **changes))

    def answer(self, puuid, job, begin, count, oldest_days, ids=(), **changes):
        """A report of a read of `count` places from `begin` on, fetched afresh, but for `changes`."""
        report = {"puuid": puuid, "job": job, "ids": list(ids), "failed": False, "next": 0, "begin": begin,
                  "newest": self.ms(1), "asked": count, "listed": count, "oldest": self.ms(oldest_days), "took": 15.0,
                  "cached": False, "window": [begin, begin + count - 1]}
        report.update(changes)
        return report

    def send_report(self, who, report):
        return self.work([report], more=False, key=self.keys[who], block=1000, windows=1)

    def ask(self, who="alice", **extra):
        """The lists `who` is handed (from 0.3.11 on). Nothing it is handed stays out."""
        ingest.fits.clear()
        handed = self.work(key=self.keys[who], **dict({"block": 1000, "windows": 1, "lists": 6}, **extra))["players"]
        self.db.execute("UPDATE players SET leased_until = 0")
        self.db.commit()
        return handed

    def tried(self, handed):
        return [item for item in handed if item["puuid"].startswith("trial-")]

    def trial_rows(self):
        return self.db.execute("SELECT wait, contributor_id, outcome FROM repeat_trial ORDER BY rowid").fetchall()

    def fill(self, wait, outcome, count, who="bob", handed_ago=60):
        """Put reads of the trial that were handed out before in the database."""
        self.db.executemany("INSERT INTO repeat_trial(list, job, platform, contributor_id, wait, instead, earlier, "
                            "earlier_at, older_than, begin, handed_at, answered_at, outcome) "
                            "VALUES(?, ?, 'WT1', ?, ?, '', 0, 0, 1, 200, ?, ?, ?)", [("%s-%d" % (outcome, self.made + n), "job-%d" % (self.made + n), self.ids[who],
                                          wait, int(self.now) - handed_ago, int(self.now) if outcome else None, outcome)
                                         for n in range(count)])
        self.made += count
        self.db.commit()

    def test_a_trial_read_takes_the_place_of_an_ordinary_window_and_is_never_one_more(self):
        # Why: every window costs a volunteer's League client about 90 MB that is not freed, so a trial read handed out
        # on top of the others, or twice in an answer, could crash the very clients that collect the most.
        self.ordinary()
        for wait in (6, 6, 10, 15):
            self.read_first(self.named(wait))
        shape = lambda handed: sorted((item["begin"], item["count"], item["since"]) for item in handed)
        for minutes, wait in ((5, None), (6, 6), (9, 6), (10, 10), (13, 10), (14, None), (15, 15), (18, 15), (19, None)):
            with self.subTest(minutes=minutes):
                start, self.now = self.now, self.now + minutes * 60
                self.admin("policy", "--repeat-trial", "off")
                off = self.ask()
                self.assertEqual((len(off), self.tried(off)), (6, []))    # off: no list alice's client has read
                counted = self.db.execute("SELECT SUM(handed) FROM deep_days").fetchone()[0]
                self.admin("policy", "--repeat-trial", "on")
                on = self.ask()
                self.assertEqual(shape(on), shape(off))                   # on: as many lists, with the same places,
                self.assertEqual([row[:2] for row in self.trial_rows()],  # and one of them is the trial's
                                 [(wait, self.ids["alice"])] if wait else [])
                self.assertEqual(len(self.tried(on)), 1 if wait else 0)
                self.assertEqual(self.db.execute("SELECT SUM(handed) FROM deep_days").fetchone()[0] - counted,
                                 6 - len(self.tried(on)))                 # (and only the others are in deep_days)
                self.sql("DELETE FROM repeat_trial")
                self.now = start
        # With no ordinary window to take the place of, there is no trial read, whatever else is handed out.
        self.admin("policy", "--repeat-trial", "on")
        self.now += 6 * 60
        self.sql("DELETE FROM players WHERE puuid LIKE 'ordinary-%'")
        self.sql("INSERT INTO players(platform, puuid, games, due_at) VALUES('WT1', 'never-read-0000000000000', 9, 0)")
        self.assertEqual([item["puuid"] for item in self.ask()], ["never-read-0000000000000"])
        self.assertEqual(self.trial_rows(), [])

    def windows_handed(self, on, ends, days=6, lists=24):
        """The deeper windows one lone helper has been handed by each request of `days` days, on a server of `lists`
        lists that nobody else reads: it asks every 3 minutes, for 2 at a time, and reads all it is handed at once,
        afresh. `ends`: the place the n-th list ends after."""
        self.sql("DELETE FROM players")
        for table in ("copies", "copy_reads", "repeats", "repeat_trial", "deep_days", "seen_days", "wanted"):
            self.sql("DELETE FROM " + table)
        self.admin("policy", "--repeat-trial", "on" if on else "off")
        ingest.recent.clear()                                             # (the clock goes back for the second run)
        self.made, start, counts, total, length = 5000, self.now, [], 0, {}
        for number in range(lists):                                       # (their first reads are spread over 2 hours)
            self.now, puuid = start + number * 300, self.named(ingest.TRIAL_WAITS[number % 3])
            length[puuid] = ends(number)
            self.read_first(puuid)
        for step in range(days * 480):
            self.now = start + 7200 + step * 180
            self.sql("UPDATE players SET leased_until = 0, due_at = ?", int(self.now) + 10 ** 6)    # (no re-reads)
            ingest.fits.clear() if step % 4 == 0 else None
            reports = []
            for item in self.work(key=self.key, block=1000, windows=1, lists=2)["players"]:
                total += bool(item["begin"])
                places = item["count"] if item["begin"] < length[item["puuid"]] else 40
                reports.append(self.answer(item["puuid"], item["job"], item["begin"], item["count"],
                                           10 + 5 * item["begin"] / 200, listed=places))      # (5 days for 200 places)
            if reports:
                self.work(reports, more=False, key=self.key, block=1000, windows=1)
            counts.append(total)
        tried = self.count("repeat_trial")
        self.now = start
        return counts, tried

    def test_a_helper_on_a_server_with_few_windows_is_never_handed_more_of_them_for_the_trial(self):
        # Why: each window takes a volunteer's League client memory that it does not free, so one read more for each
        # trial read would add up to a crash for the lone helper of a small server, whose client may stay open for days.
        for name, ends in (("all as long", lambda number: 1000),          # (with lists that end while others go on, the
                           ("every other one short", lambda number: 200 if number % 2 else 1200),    # one read instead
                           ("two in three short", lambda number: 200 if number % 3 else 1600)):      # could get ahead)
            with self.subTest(name):
                off, none = self.windows_handed(False, ends)
                on, tried = self.windows_handed(True, ends)
                self.assertEqual(none, 0)
                self.assertGreater(tried, 5)                              # (the trial did run,
                self.assertGreater(off[-1], 60)                           # and there were windows to run out of)
                self.assertEqual([step for step, (one, other) in enumerate(zip(on, off)) if one > other], [])

    def test_the_window_a_trial_read_took_the_place_of_waits_a_day_for_that_install_and_its_own_list_two(self):
        # Why: this is what keeps the trial from adding reads, however long a client runs; if either list came back to the
        # same install sooner, it would read one more.
        self.ordinary(3)
        mine = self.named(6)
        self.read_first(mine)
        self.admin("policy", "--repeat-trial", "on")
        self.now += 7 * 60
        off = {item["puuid"] for item in self.ask("bob", lists=20)}       # (bob could have them all)
        handed = {item["puuid"] for item in self.ask(lists=2)}
        self.assertIn(mine, handed)
        (instead,) = {puuid for puuid in off if ingest.list_hash("WT1", puuid) ==
                      self.db.execute("SELECT instead FROM repeat_trial").fetchone()[0]}
        self.assertTrue(instead.startswith("ordinary-") and instead not in handed)
        job = self.db.execute("SELECT job FROM repeat_trial").fetchone()[0]
        self.sql("UPDATE players SET job = ? WHERE puuid = ?", job, mine)
        self.send_report("alice", self.answer(mine, job, 200, 200, 25))   # read afresh: its next window waits
        self.assertEqual(self.deep(mine)[0], 400)
        self.admin("policy", "--repeat-trial", "off")                     # (it holds with the trial off, too)
        start = self.now
        for hours, alices, bobs in ((0.1, set(), {instead, mine}), (23, set(), {instead, mine}),
                                    (25, {instead}, {instead, mine}), (47, {instead}, {instead, mine}),
                                    (49, {instead, mine}, {instead, mine})):
            with self.subTest(hours=hours):
                self.now = start + hours * 3600
                self.sql("DELETE FROM copies WHERE at < ?", int(self.now) - ingest.COPY_SECONDS)
                self.assertEqual({i["puuid"] for i in self.ask(lists=20)} & {instead, mine}, alices)
                self.assertEqual({i["puuid"] for i in self.ask("bob", lists=20)} & {instead, mine}, bobs)
        self.assertNotIn(mine, json.dumps(self.db.execute("SELECT * FROM repeat_trial").fetchall()))    # (only hashes)
        self.assertNotIn(instead, json.dumps(self.db.execute("SELECT * FROM repeat_trial").fetchall()))

    def test_a_trial_read_goes_only_to_the_install_and_the_list_it_is_meant_for(self):
        # Why: a trial read for another install, another server or a list in trouble would tell us nothing, or the wrong
        # thing, about Tencent's copies, and break the limits every other window keeps to.
        self.ordinary()
        puuid = self.named(6)
        self.read_first(puuid)
        self.admin("policy", "--repeat-trial", "on")
        self.now += 7 * 60
        wants = lambda: bool(self.tried(self.ask()))
        before = {table: self.db.execute("SELECT * FROM %s" % table).fetchall() for table in
                  ("players", "copies", "copy_reads", "repeat_trial", "contributor_history", "deep_days", "settings")}

        def back():
            for table, rows in before.items():
                self.db.execute("DELETE FROM %s" % table)
                self.db.executemany("INSERT INTO %s VALUES(%s)" % (table, ", ".join("?" * len(rows[0]))), rows) if rows else 0
            self.db.commit()

        sql, now, alice, bob = self.sql, int(self.now), self.ids["alice"], self.ids["bob"]
        late = lambda seconds: "UPDATE players SET %s = %d WHERE puuid = '%s'" % (seconds, now + 60, puuid)
        for name, change in (
                ("as it is", lambda: None),
                ("its window is not due yet", lambda: sql(late("deep_due"))),
                ("its window failed before", lambda: sql("UPDATE players SET deep_fails = 1 WHERE puuid = ?", puuid)),
                ("reads of its top failed", lambda: sql("UPDATE players SET fails = 1 WHERE puuid = ?", puuid)),
                ("deeper than windows go", lambda: setattr(ingest, "MAX_DEPTH", 199)),
                ("another place is waiting than the one after", lambda: sql("UPDATE players SET deep = 400 WHERE puuid = ?", puuid)),
                ("somebody's read moved the list on", lambda: sql("UPDATE players SET deep_to = 5 WHERE puuid = ?", puuid)),
                ("it was read by another install", lambda: sql("UPDATE copy_reads SET contributor_id = ?", bob)),
                ("it was read on another server", lambda: [sql("UPDATE %s SET platform = 'HN1' WHERE puuid = ?" % table, puuid)
                                                           for table in ("players", "copies", "copy_reads")]),
                ("the version before has taken a report since", lambda: sql("UPDATE copies SET at = at + 1 WHERE puuid = ?", puuid)),
                ("League may have restarted since", lambda: sql(
                    "INSERT INTO contributor_history VALUES(?, ?, 'waiting_for_client_fast', '', '')", alice, now - 60)),
                ("it was tried before", lambda: sql(
                    "INSERT INTO repeat_trial(list, job, platform, contributor_id, wait, instead, earlier, earlier_at, "
                    "older_than, begin, handed_at) VALUES(?, 'x', 'WT1', ?, 6, '', 0, 0, 0, 200, 0)",
                    ingest.list_hash("WT1", puuid), bob)),
                ("windows have stopped on this server", lambda: sql(
                    "INSERT INTO deep_days(day, platform, begin, copied) VALUES(?, 'WT1', 800, 30)", utc_date(self.now)))):
            with self.subTest(name):
                depth = ingest.MAX_DEPTH
                change()
                self.assertEqual(wants(), name == "as it is")
                ingest.MAX_DEPTH = depth
                back()
        sql("UPDATE players SET leased_until = ? WHERE puuid = ?", now + 60, puuid)      # being read by somebody
        ingest.fits.clear()
        self.assertEqual(self.tried(self.work(key=self.key, block=1000, windows=1)["players"]), [])
        back()
        self.assertEqual(self.tried(self.ask(windows=0)), [])             # nor to a collector up to 0.3.10,
        self.assertEqual(self.ask("bob", lists=1)[0]["begin"], 200)       # nor to one that did not read it
        self.assertEqual(self.trial_rows(), [])
        self.assertEqual(self.tried(self.ask())[0]["begin"], 200)         # (and now it goes to alice)

    def test_only_a_clear_fresh_answer_to_a_trial_read_moves_its_list(self):
        # Why: a copied, empty or unclear answer taken for a read would end the list, skip 200 matches for good or hold
        # them back for days; and counted with the ordinary windows it could stop those for a whole server, or hide that
        # they should stop.
        self.ordinary()
        self.admin("policy", "--repeat-trial", "on")
        today = "SELECT * FROM deep_days ORDER BY begin"
        state = ("SELECT read_to, checked_at, due_at, fails, back, depth, pace, reader, reader_at, deep, deep_to, deep_pace, "
                 "deep_key, deep_due, deep_fails, leased_until, job FROM players WHERE puuid = ?")
        for outcome, name, changes in (
                ("copy", "the copy of the block before", {"cached": True, "window": [0, 199], "took": 0.1, "oldest": None}),
                ("other", "other places fetched afresh", {"cached": True, "window": [0, 199], "oldest": None}),
                ("other", "the right places at once, so from a copy", {"took": 0.1}),
                ("other", "the right places faster than a client can list them", {"took": 1.0}),
                ("other", "no places named", {"window": None}),
                ("other", "other places named, though not said to be a copy", {"window": [0, 199]}),
                ("other", "nothing older than the block before", {"oldest": None}),
                ("other", "nothing listed", {"listed": 0, "oldest": 0}),
                ("other", "nothing listed, at once, under other places", {"listed": 0, "oldest": 0, "took": 0.1,
                                                                      "cached": True, "window": [0, 0]}),
                ("other", "failed", {"failed": True}),
                ("other", "a report for the list's top", {"begin": 0, "window": [0, 199]}),
                ("other", "a report for the list's top that names the window's places", {"begin": 0}),
                ("other", "a report that does not say what was asked", {"asked": None}),
                ("fresh", "the places asked for", {}),
                ("fresh", "the places asked for, which end the list", {"listed": 80, "took": 7.0})):
            with self.subTest(name):
                self.sql("DELETE FROM repeat_trial")                      # (the stops are tried below)
                self.sql("DELETE FROM wanted")
                self.admin("policy", "--repeat-trial", "on")
                puuid = self.named(6)
                self.read_first(puuid)
                self.now += 7 * 60
                (item,) = self.tried(self.ask())
                self.assertEqual(item["puuid"], puuid)
                self.sql("UPDATE players SET job = ? WHERE puuid = ?", item["job"], puuid)
                before, counted = self.db.execute(state, (puuid,)).fetchone(), self.db.execute(today).fetchall()
                report = dict(self.answer(puuid, item["job"], 200, 200, 25, ids=[901, 902]), **changes)
                if report["oldest"] is None:                              # (no further back than the block before)
                    report["oldest"] = self.deep(puuid)[1]
                said = "SELECT answered_at, new FROM repeat_trial"
                self.send_report("alice", report)
                first, played = self.db.execute(said).fetchall(), self.db.execute("SELECT * FROM seen_days").fetchall()
                self.assertEqual(first, [(int(self.now), 2)])
                self.now += 30                                            # (our answer was lost: it is sent again)
                self.send_report("alice", report)
                self.assertEqual(self.db.execute(said).fetchall(), first)
                self.assertEqual(self.db.execute("SELECT * FROM seen_days").fetchall(), played)
                self.assertEqual(self.trial_rows(), [(6, self.ids["alice"], outcome)])
                self.assertEqual(self.db.execute(today).fetchall(), counted)    # never among the ordinary windows
                self.assertEqual(self.count("wanted"), 2)                 # what it showed is wanted all the same
                if outcome == "fresh":
                    self.assertEqual(self.deep(puuid)[:2], (0 if "listed" in changes else 400, report["oldest"]))
                else:
                    self.assertEqual(self.db.execute(state, (puuid,)).fetchone(), before[:-1] + (None,))    # as it was,
                    bobs = self.ask("bob", lists=20)                      # and another install has it at once
                    self.assertEqual([i["begin"] for i in bobs if i["puuid"] == puuid], [200])
                self.assertFalse([i for i in self.ask(lists=20) if i["puuid"] == puuid])    # (not alice again)
                self.sql("DELETE FROM players WHERE puuid = ?", puuid)

    def test_the_trial_stops_by_itself_and_never_hands_out_more_than_its_limits(self):
        # Why: these limits are all that keeps an unattended trial small if Tencent's clients behave otherwise than
        # expected; one that does not hold costs volunteers' clients reads for nothing until someone notices.
        self.ordinary()
        self.admin("policy", "--repeat-trial", "on")
        late = ingest.LEASE_SECONDS + 1                                   # these never got an answer

        def open_waits():
            return [wait for wait, count in ingest.trial_counts(self.db, int(self.now)).items() if ingest.wait_open(count)]
        for name, reads, waits in (
                ("29 of the 30 answers", [("fresh", 29, 60)], [6, 10, 15]),
                ("30 answers", [("fresh", 28, 60), ("copy", 2, 60)], [10, 15]),
                ("30 answered or still out", [("fresh", 20, 60), (None, 10, 60)], [10, 15]),
                ("29 handed out, 5 of them never answered", [("fresh", 24, 60), (None, 5, late)], [6, 10, 15]),
                ("30 handed out: one never answered is not replaced", [("fresh", 25, 60), (None, 5, late)], [10, 15]),
                ("2 answers from the copy", [("copy", 2, 60)], [6, 10, 15]),
                ("3 answers from the copy", [("copy", 3, 60)], [10, 15])):
            with self.subTest(name):
                self.sql("DELETE FROM repeat_trial")
                for outcome, count, ago in reads:
                    self.fill(6, outcome, count, handed_ago=ago)
                self.assertEqual(open_waits(), waits)
                puuid = self.named(6)
                self.read_first(puuid)
                self.now += 7 * 60
                # (those still out when alice asks, 7 minutes later, still are)
                self.assertEqual(len(self.tried(self.ask())), int(6 in waits))
                self.sql("UPDATE players SET deep = 0 WHERE puuid = ?", puuid)
        # No install gets more than 30, over all waits, with the ones that got no answer.
        for handed, gets in ((29, 1), (30, 0)):
            self.sql("DELETE FROM repeat_trial")
            self.fill(10, None, handed - 10, "alice", late)
            self.fill(15, "fresh", 10, "alice")
            puuid = self.named(6)
            self.read_first(puuid)
            self.now += 7 * 60
            self.assertEqual(len(self.tried(self.ask())), gets)
            self.sql("UPDATE players SET deep = 0 WHERE puuid = ?", puuid)
        # More than a quarter of at least 12 answers unclear: the whole trial stops, and stays so.
        self.sql("DELETE FROM repeat_trial")
        self.fill(10, "fresh", 8)
        self.fill(15, "other", 2)
        for others, setting in ((3, "1"), (4, "stopped")):                # 3 of 11 (too few to tell), then 4 of 12
            puuid = self.named(6)
            self.read_first(puuid)
            self.now += 7 * 60
            (item,) = self.tried(self.ask())
            self.sql("UPDATE players SET job = ? WHERE puuid = ?", item["job"], puuid)
            self.send_report("alice", self.answer(puuid, item["job"], 200, 200, 25, failed=True))
            self.assertEqual(sum(outcome == "other" for *_, outcome in self.trial_rows()), others)
            self.assertEqual(ingest.trial_setting(self.db), setting)
        self.assertIn("repeat reads is STOPPED by itself", self.admin("policy"))
        self.assertIn("repeat reads is STOPPED by itself", self.admin("policy", "--repeat-trial", "on"))    # (they still are)
        self.fill(10, "fresh", 8)                                         # answers that came late change nothing
        self.assertEqual(ingest.trial_setting(self.db), "stopped")
        self.read_first(self.named(6))
        self.now += 7 * 60
        self.assertEqual(self.tried(self.ask()), [])
        self.assertIn("repeat reads is on", self.admin("policy", "--repeat-trial", "on"))    # (4 of 20: admin may go on)
        self.assertEqual(len(self.tried(self.ask())), 1)

    def test_off_means_off_from_the_next_request_and_with_the_deeper_windows(self):
        # Why: switching it off is how admin ends the trial the moment anything looks wrong on volunteers' PCs; it must
        # work at once, not come back by itself, and never lose or misread a read that is still out.
        self.ordinary()
        first, second = self.named(6), self.named(6)
        self.read_first(first)
        self.read_first(second)
        self.now += 7 * 60
        self.assertEqual(self.tried(self.ask()), [])                      # off until it is switched on
        self.admin("policy", "--repeat-trial", "on")
        (item,) = self.tried(self.ask())
        self.sql("UPDATE players SET job = ? WHERE puuid = ?", item["job"], item["puuid"])
        self.assertIn("repeat reads is off", self.admin("policy", "--repeat-trial", "off"))
        self.assertEqual(self.tried(self.ask()), [])                      # off: from the next request
        counted = self.db.execute("SELECT * FROM deep_days").fetchall()
        self.send_report("alice", self.answer(item["puuid"], item["job"], 200, 200, 10, cached=True, took=0.1,
                                              window=[0, 199]))
        self.assertEqual(self.trial_rows()[0][2], "copy")                 # (one still out is taken for what it is,
        self.assertEqual(self.db.execute("SELECT * FROM deep_days").fetchall(), counted)    # not an ordinary window)
        self.admin("policy", "--repeat-trial", "on")
        self.assertIn("repeat reads is off", self.admin("policy", "--deeper", "off"))
        self.assertIn("needs deeper windows", self.admin("policy", "--repeat-trial", "on"))
        self.assertIn("needs deeper windows", self.admin("policy", "--deeper", "off", "--repeat-trial", "on"))
        self.assertIn("repeat reads is off", self.admin("policy", "--deeper", "on"))      # it does not come back by itself,
        self.assertEqual(self.tried(self.ask()), [])
        self.assertEqual(len(self.trial_rows()), 1)                       # and what it found is kept
        self.assertIn("6 minutes: 1 handed out: 0 fresh, 1 from the copy", self.admin("repeats"))

    def test_the_limits_hold_for_several_workers_at_once(self):
        # Why: gunicorn runs four separate workers on one database; limits counted in a worker's own memory, or outside
        # its write lock, would let each of them hand out the whole trial.
        installs = ["worker-%d" % n for n in range(6)]
        for name in installs:
            self.keys[name] = self.add_key(name)
        self.ids = dict(self.db.execute("SELECT name, id FROM contributors"))
        self.ordinary(500, days_ago=5)                                    # (these go before the others' lists)
        for name in installs:
            for wait in ingest.TRIAL_WAITS:
                for _ in range(14):
                    self.read_first(self.named(wait), name)
        self.sql("UPDATE copy_reads SET at = at - 600")                   # (the lists of every wait are due at once)
        self.admin("policy", "--repeat-trial", "on")
        script = ("import json, sys; sys.path.insert(0, %r); import ingest\n"
                  "ingest.clock = lambda: %d\n"
                  "ingest.TRIAL_SPREAD, ingest.REQUESTS_PER_MINUTE = 3600, 10 ** 6\n"
                  "handed = []\n"
                  "keys = %r\n"
                  "for key in keys[:1] * 12 + keys[1:] * 8:\n"           # (the first asks for far more than the others)
                  "    answer = ingest.app.test_client().post('/v1/work', json={'platform': 'WT1', 'reports': [], "
                  "'block': 200, 'windows': 1, 'lists': 2}, headers={'Authorization': 'Bearer ' + key}).get_json()\n"
                  "    handed.append([item['job'] for item in answer['players']])\n"
                  "print(json.dumps(handed))\n") % (os.path.join(ROOT, "server"), int(self.now) + 400,
                                                    [self.keys[name] for name in installs])
        workers = [subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE, text=True) for _ in range(4)]
        answers = [answer for worker in workers for answer in json.loads(worker.communicate(timeout=120)[0])]
        self.assertEqual([worker.returncode for worker in workers], [0] * 4)
        kept = [job for job, in self.db.execute("SELECT job FROM repeat_trial")]
        each_answer = [[job for job in answer if job in kept] for answer in answers]
        self.assertEqual({len(jobs) for jobs in each_answer}, {0, 1})     # at most one in any answer, and what
        self.assertEqual(sorted(job for jobs in each_answer for job in jobs), sorted(kept))     # went out is kept
        self.assertEqual({len(answer) for answer in answers}, {2})        # (never one more than there was room for)
        rows = self.trial_rows()
        waits = collections.Counter(wait for wait, *_ in rows)
        each = collections.Counter(install for _, install, _ in rows)
        self.assertEqual(waits, {wait: 30 for wait in ingest.TRIAL_WAITS})    # 30 for each wait, none over,
        self.assertEqual(each.pop(self.ids[installs[0]]), 30)             # 30 for the install that asked for most,
        self.assertLessEqual(max(each.values()), 30)                      # and no more for the others

    def test_the_version_before_still_runs_on_this_database(self):
        # Why: if this version has to be taken back, the one before must go on taking reports on the live database: it
        # writes `copies` rows without naming the columns, so one more column there would fail every report.
        self.assertEqual([row[1] for row in self.db.execute("PRAGMA table_info(copies)")],
                         ["platform", "puuid", "contributor_id", "at"])
        self.sql("INSERT OR REPLACE INTO copies VALUES(?, ?, ?, ?)", "WT1", "x" * 36, 1, int(self.now))
        self.db.executescript("DROP TABLE copy_reads; DROP TABLE repeats; DROP TABLE repeat_trial;")    # its own database,
        before = self.db.execute("SELECT * FROM copies").fetchall()
        ingest.prepared.clear()
        ingest.connect().close()                                          # opened by this version:
        self.assertEqual(self.db.execute("SELECT * FROM copies").fetchall(), before)
        puuid = self.named(6)                                             # a copy it left says nothing of the read it
        self.sql("INSERT INTO copies VALUES('WT1', ?, ?, ?)", puuid, self.ids["alice"], int(self.now) - 420)
        self.ordinary()
        self.sql("INSERT INTO players(platform, puuid, due_at, deep, deep_to, back, checked_at) "
                 "VALUES('WT1', ?, ?, 200, 7, 2, 5)", puuid, int(self.now) + self.DAY)
        self.admin("policy", "--repeat-trial", "on")                      # came from, so the trial leaves it alone
        self.assertEqual(self.tried(self.ask()), [])
        self.send_report("alice", self.answer(puuid, None, 0, 200, 3))
        self.assertEqual(self.db.execute("SELECT gap, earlier, earlier_saved, outcome FROM repeats").fetchall(),
                         [(420, None, None, "fresh")])

    def test_a_trial_table_made_by_the_version_before_gets_the_safeguard_and_that_version_still_fits(self):
        # Why: 767a027 is live with the trial off, so its table is there without `instead`: without the migration the first
        # swap would fail every request for work, and without its default that version could not run again.
        columns = [row[1] for row in self.db.execute("PRAGMA table_info(repeat_trial)")]
        self.sql("DROP TABLE repeat_trial")
        self.sql("CREATE TABLE repeat_trial(list TEXT PRIMARY KEY, job TEXT NOT NULL, platform TEXT NOT NULL, contributor_id "
                 "INTEGER NOT NULL, wait INTEGER NOT NULL, earlier INTEGER NOT NULL, earlier_at INTEGER NOT NULL, older_than "
                 "INTEGER NOT NULL, begin INTEGER NOT NULL, handed_at INTEGER NOT NULL, answered_at INTEGER, outcome TEXT, "
                 "first INTEGER, last INTEGER, cached INTEGER, took_ms INTEGER, listed INTEGER, failed INTEGER, new INTEGER, "
                 "restarted INTEGER)")
        before = ("INSERT INTO repeat_trial(list, job, platform, contributor_id, wait, earlier, earlier_at, older_than, begin, "
                  "handed_at) VALUES(?, 'j', 'WT1', 1, 6, 0, 0, 0, 200, ?)")       # (as 767a027 writes it)
        self.sql(before, "a", int(self.now))
        for _ in range(2):                                                # (the second start finds the column there)
            ingest.prepared.clear()
            ingest.connect().close()
            self.assertEqual(sorted(row[1] for row in self.db.execute("PRAGMA table_info(repeat_trial)")), sorted(columns))
        self.sql(before, "b", int(self.now))                              # that version can still write its rows,
        self.assertEqual(self.db.execute("SELECT list, instead FROM repeat_trial ORDER BY list").fetchall(),
                         [("a", ""), ("b", "")])
        self.sql("DELETE FROM repeat_trial")                              # and this one swaps a window
        self.ordinary()
        self.read_first(self.named(6))
        self.admin("policy", "--repeat-trial", "on")
        self.now += 7 * 60
        self.assertEqual(len(self.tried(self.ask())), 1)
        self.assertEqual(len(self.db.execute("SELECT instead FROM repeat_trial").fetchone()[0]), 32)

    def test_repeats_are_kept_without_players_and_a_report_sent_twice_is_one_read(self):
        # Why: how long Tencent's clients keep a copy is decided from these rows; a resent report, a copy's age or a
        # restart mistaken for a fresh read would make the wait too short, and whose list it was is nobody's business.
        puuid, alice = self.named(6), self.ids["alice"]
        self.read_first(puuid)
        self.send_report("alice", self.answer(puuid, "first-" + puuid, 0, 200, 10))      # the same report again
        self.send_report("bob", self.answer(puuid, "b", 0, 200, 10))      # another install's client
        self.assertEqual(self.count("repeats"), 0)
        self.now += 200
        self.send_report("alice", self.answer(puuid, "c", 200, 200, 10, cached=True, window=[0, 199], took=0.12, ids=[5, 6]))
        self.now += 500
        self.send_report("alice", self.answer(puuid, "d", 0, 40, 2, failed=True))
        self.send_report("alice", self.answer(puuid, "d", 0, 40, 2, failed=True))
        self.now += 100
        self.sql("INSERT INTO contributor_history VALUES(?, ?, 'client_failing', '', '')", alice, int(self.now) - 9)
        self.send_report("alice", self.answer(puuid, "e", 0, 40, 2))
        self.assertEqual(self.db.execute("SELECT gap, earlier, earlier_saved, begin, first, last, cached, took_ms, listed, "
                                         "failed, new, restarted, outcome FROM repeats WHERE contributor_id = ?",
                                         (alice,)).fetchall(), [
            (200, 0, 0, 200, 0, 199, 1, 120, 200, 0, 2, 0, "copy"),
            (500, 200, 1, 0, 0, 39, 0, 15000, 40, 1, 0, 0, "other"),      # (the one before was the copy: older than 500 s)
            (600, 200, 1, 0, 0, 39, 0, 15000, 40, 0, 0, 1, "fresh")])
        self.assertNotIn(puuid, json.dumps(self.db.execute("SELECT * FROM repeats").fetchall()))
        self.assertEqual(self.db.execute("SELECT following FROM copy_reads WHERE contributor_id = ?", (alice,)).fetchone(),
                         (40,))                                           # (a read the trial may follow on from,)
        self.send_report("bob", self.answer(puuid, "g", 0, 200, 9, took=1.5))     # (but 200 matches in 1.5 s may be a
        self.assertEqual(self.db.execute("SELECT following FROM copy_reads WHERE contributor_id = ?",      # copy, older
                                         (self.ids["bob"],)).fetchone(), (0,))    # than its report says)
        self.sql("DELETE FROM repeats WHERE contributor_id = ?", self.ids["bob"])
        shown = self.admin("repeats")
        self.assertIn("Other repeats in the last 14 days: 1, and 2 not shown", shown)
        self.assertIn("gaps of 0-5 minutes: 1", shown)
        self.assertRegex(shown, r"from the copy +1: gaps 3\.3-3\.3 \(middle 3\.3\) min, answers 0\.1-0\.1")
        self.assertNotIn(puuid, shown)
        self.now += 14 * self.DAY + 1                                     # kept for 14 days
        puuid = self.named(6)
        self.read_first(puuid, "bob")
        self.send_report("bob", self.answer(puuid, "f", 0, 40, 2))
        self.assertEqual(self.db.execute("SELECT contributor_id, gap FROM repeats").fetchall(), [(self.ids["bob"], 0)])

    def test_looking_at_the_repeats_changes_nothing(self):
        # Why: admin runs this on the live database while it is in use, also before the service restarts on this
        # version: it must not add tables to it or hold a lock uploads wait for.
        self.db.executescript("DROP TABLE copy_reads; DROP TABLE repeats; DROP TABLE repeat_trial;")
        before = self.db.execute("SELECT name FROM sqlite_master ORDER BY name").fetchall()
        ingest.prepared.clear()
        self.assertIn("not been restarted on this version", self.admin("repeats"))
        self.assertEqual(self.db.execute("SELECT name FROM sqlite_master ORDER BY name").fetchall(), before)
        with contextlib.closing(ingest.connect_read_only()) as look:
            with self.assertRaisesRegex(Exception, "readonly"):
                look.execute("DELETE FROM settings")

    def test_choosing_a_trial_read_never_looks_through_every_player(self):
        # Why: this runs inside the database's only write lock, with 650,000 players: a search through all of them would
        # stall every upload and every request for work.
        for sql, uses in ((ingest.TRIAL_NEXT, ("copy_reads_by_time", "autoindex_copies", "autoindex_players")),):
            plan = " | ".join(row[3] for row in self.db.execute("EXPLAIN QUERY PLAN " + sql, (0,) * sql.count("?")))
            self.assertEqual([name for name in uses if name not in plan], [], plan)
            self.assertNotRegex(plan, r"SCAN (?!\(subquery|CONSTANT)")
            self.assertNotIn("B-TREE", plan)


class MeasuredClient(unittest.TestCase):
    def test_a_copy_lasts_five_minutes_from_its_fetch_and_only_new_entries_take_memory(self):
        # Why: how long installs should wait, and what it costs volunteers' clients, is worked out with this fake; a copy
        # kept too short or entries not counted would make a wait look safe that is not.
        clock = Clock()
        fake = FakeClient(players=20, arena=300, other=0, clock=clock)
        self.addCleanup(fake.close)
        puuid, listed = fake.players[0], lambda begin: fake.listed(fake.players[0], begin, begin + 99)
        fake.listed(puuid, 0, 99)
        clock.sleep(3600)                                                 # (until told otherwise, for 6 hours, as before)
        self.assertEqual((listed(100)[:2], listed(100)[3], fake.memory), ((0, 99), True, 0.0))
        fake.forget()
        fake.as_measured()
        self.assertEqual((listed(0)[3], len(fake.entries)), (False, 100))
        for seconds in (100, 100, 99):                                    # asking again does not keep it longer,
            clock.sleep(seconds)
            self.assertEqual((listed(100)[0], listed(100)[3]), (0, True))
        self.assertEqual(round(fake.memory, 1), 45.0)                     # (and a copy takes no more memory)
        clock.sleep(1)
        self.assertEqual((listed(100)[0], listed(100)[3]), (100, True))   # so 5 minutes after the fetch it is fetched
        self.assertEqual((len(fake.entries), fake.new_entries, round(fake.memory)), (200, 300, 90))    # afresh
        clock.sleep(300)
        listed(0)
        self.assertEqual((len(fake.entries), fake.new_entries), (200, 300))     # (the first 100 again: none is new)
        fake.forget()                                                     # a restart frees it all
        self.assertEqual((fake.memory, listed(0)[3], fake.new_entries), (0.0, False, 400))


sys.path.insert(0, os.path.join(ROOT, "server", "tools"))
import simulate  # noqa: E402


class MadeUpWorld(unittest.TestCase):
    """The rules for handing out work, played through the real endpoint on a small made-up world: players whose
    clients give as many matches of a list as the first request asks for, and answer from a saved copy after that
    (server/tools/simulate.py)."""

    def test_a_season_is_caught_up_on_and_kept_up_with_without_waste(self):
        # These rules decide what every volunteer's collector does all day. A slip (a match asked for twice, a list
        # read over and over, a short read taken for the whole list) would cost days of requests before anyone saw it.
        ingest.recent.clear()
        world = simulate.World(40, 40, seed=5)
        start = next(p for p in range(world.players) if sum(1 for when in world.ptimes[p] if 28 < when < 30) > 5)
        results = {}
        for name, block in (("pages", None), ("blocks", 200)):            # collectors up to 0.3.7, then ones of 0.3.8
            installs = [simulate.Install("%s-%d" % (name, number), simulate.NORMAL, 0.006, block) for number in range(2)]
            rules, counts = simulate.Endpoint(world, installs, start=start), collections.defaultdict(collections.Counter)
            self.addCleanup(rules.close)
            simulate.collect(rules, installs, 30.0, 40.0, counts)         # ten days, from the season's 30th day on
            fetches = sum(day["fetches"] for day in counts.values())
            self.assertEqual(fetches, len(rules.held_at))                 # no match was fetched twice
            share = lambda first, last: (sum(rules.held[m] for m, when in enumerate(world.mtime) if first <= when < last)
                                         / sum(1 for when in world.mtime if first <= when < last))
            results[name] = share(0, 15), share(32, 38), sum(day["requests"] for day in counts.values()) / fetches
            if block:
                asked, saved, fresh, listed, short = rules.db.execute(
                    "SELECT SUM(handed), SUM(saved), SUM(fresh), SUM(listed), SUM(short) FROM size_days").fetchone()
                self.assertEqual(asked, saved + fresh)                    # every list handed out came back,
                self.assertEqual(short, 0)                                # this client gives what is asked for,
                self.assertEqual(saved, sum(day["copies"] for day in counts.values()))    # its copies were told apart,
                self.assertEqual(listed, sum(day["places"] for day in counts.values()))   # and the counts are right
        early, meanwhile, requests = results["blocks"]
        self.assertGreater(early, 0.9)                                    # the season's first half is held,
        self.assertGreater(meanwhile, 0.97)                               # and so is what was played meanwhile,
        self.assertLess(requests, 4.0)                                    # for under 4 client requests a match
        self.assertGreater(results["pages"][1], 0.97)                     # (pages of 20 keep up as well,
        self.assertGreater(results["pages"][2], requests)                 # with more requests a match)


class Urgent(ServerCase):
    """ArenaSweats Events games the rankings server is waiting for (relay `urgent`): they and their players' lists go
    out before anything else until the match is held. Only the rankings server's relay key can name them."""

    PLAYERS = ["11111111-2222-3333-4444-55555555555%d" % n for n in range(3)]

    def setUp(self):
        super().setUp()
        # A full load of other matches to fetch, so no ordinary list goes out: only the urgent ones.
        self.work([self.report("f" * 36, list(range(5000, 5300)))], more=False)

    def urgent(self, *games, platform="WT1"):
        """Send the rankings server's list: (game_id, players) pairs."""
        body = {"games": [{"platform": platform, "game_id": game_id, "players": list(players)}
                          for game_id, players in games]}
        return self.relay("urgent", stdin=json.dumps(body))

    def test_event_games_and_their_players_lists_go_out_first(self):
        self.assertEqual(json.loads(self.urgent((424242, self.PLAYERS[:2]), (424243, []))), {"games": 2, "players": 2})
        answer = self.work()
        self.assertEqual(answer["games"][:2], [424242, 424243])
        self.assertEqual(len(answer["games"]), ingest.GAMES_PER_ROUND)
        self.assertEqual(len(set(answer["games"])), len(answer["games"]))
        self.assertEqual(sorted(item["puuid"] for item in answer["players"]), self.PLAYERS[:2])
        self.assertTrue(all(self.shape(item) == {"since": self.season, "begin": 0, "pages": 1}
                            for item in answer["players"]))

    def test_an_event_game_is_asked_for_again_until_it_arrives(self):
        game_id = self.games[0]["gameId"]
        self.urgent((game_id, self.PLAYERS[:1]))
        handed = 0
        for _ in range(ingest.GAME_TRIES + 3):                            # never given up on, unlike other matches
            answer = self.work()
            handed += answer["games"].count(game_id)
            self.assertNotIn(game_id, self.work(key=self.add_key("bob%d" % handed))["games"])  # not twice at once
            self.now += ingest.URGENT_GAME_SECONDS
            self.urgent((game_id, self.PLAYERS[:1]))
        self.assertEqual(handed, ingest.GAME_TRIES + 3)
        self.post(self.games[:1])
        self.now += ingest.URGENT_LIST_SECONDS
        self.db.execute("UPDATE players SET due_at = ?", (int(self.now) + 86400,))   # no list is due otherwise
        self.db.commit()
        answer = self.work()
        self.assertNotIn(game_id, answer["games"])                        # held: no longer urgent ...
        self.assertIsNone(self.item(answer, self.PLAYERS[0]))             # ... nor its players' lists
        self.assertEqual(json.loads(self.relay("status"))["urgent_not_held"], 0)

    def test_players_lists_are_read_again_every_few_minutes_even_when_their_reads_fail(self):
        self.urgent((424242, self.PLAYERS[:2]))
        first = self.work()
        self.work([self.report(self.item(first, self.PLAYERS[0]), [], complete=False),
                   self.report(self.item(first, self.PLAYERS[1]), [])], more=False)
        self.assertEqual(self.work()["players"], [])                      # read a moment ago
        self.now += ingest.URGENT_LIST_SECONDS
        again = self.work()
        self.assertEqual(sorted(item["puuid"] for item in again["players"]), self.PLAYERS[:2])
        self.work([self.report(self.item(again, self.PLAYERS[1]), [424242])], more=False)
        self.assertIn(424242, [row[0] for row in self.db.execute("SELECT game_id FROM wanted")])

    def test_each_list_replaces_the_last_and_one_not_sent_again_lapses(self):
        self.urgent((424242, self.PLAYERS[:1]))
        self.urgent((424243, self.PLAYERS[1:2]))
        answer = self.work()
        self.assertEqual((answer["games"][0], [item["puuid"] for item in answer["players"]]), (424243, self.PLAYERS[1:2]))
        self.assertNotIn(424242, answer["games"])
        self.urgent((424243, self.PLAYERS[1:2]))                          # sent again: not handed out again yet
        self.assertNotIn(424243, self.work()["games"])
        self.now += ingest.URGENT_KEEP_SECONDS
        self.assertNotIn(424243, self.work()["games"])                    # not sent for an hour
        self.urgent()
        self.assertEqual(self.count("urgent_games") + self.count("urgent_players"), 0)

    def test_a_wanted_or_given_up_event_game_goes_out_once_without_counting_tries(self):
        self.work([self.report("p" * 36, [424242])], more=False)
        self.db.execute("INSERT INTO given_up VALUES('WT1', 424243)")
        self.db.commit()
        tries = self.db.execute("SELECT tries FROM wanted WHERE game_id = 424242").fetchone()[0]
        self.urgent((424242, []), (424243, []))
        answer = self.work()
        self.assertEqual((answer["games"].count(424242), answer["games"].count(424243)), (1, 1))
        self.assertEqual(self.db.execute("SELECT tries FROM wanted WHERE game_id = 424242").fetchone()[0], tries)
        self.assertNotIn(424242, self.work(key=self.add_key("bob"))["games"])   # nor from the wanted list meanwhile

    def test_event_games_are_kept_apart_by_server(self):
        self.urgent((424242, self.PLAYERS[:1]), platform="HN1")
        self.assertNotIn(424242, self.work()["games"])
        answer = self.send("/v1/work", {"platform": "HN1", "reports": []}).get_json()
        self.assertEqual((answer["games"], [item["puuid"] for item in answer["players"]]), ([424242], self.PLAYERS[:1]))

    def test_collectors_cannot_name_event_games(self):
        games = [{"platform": "WT1", "game_id": 424242, "players": self.PLAYERS}]
        self.work(urgent=games, games=games)
        self.assertEqual(self.send("/v1/urgent", {"games": games}).status_code, 404)
        self.assertEqual(self.count("urgent_games"), 0)

    def test_bad_lists_are_refused_and_change_nothing(self):
        self.urgent((424242, self.PLAYERS[:1]))
        good = {"platform": "WT1", "game_id": 1, "players": []}
        for body in ("not json", "[]", {"games": None}, {"games": [dict(good, game_id="1")]},
                     {"games": [dict(good, platform="oc1")]}, {"games": [dict(good, game_id=0)]},
                     {"games": [dict(good, players=["x"])]}, {"games": [dict(good, players=["0" * 36])]},
                     {"games": [dict(good, players=self.PLAYERS * 7)]}, {"games": [good] * (ingest.MAX_URGENT + 1)}):
            self.assertIn("Not understood", self.relay("urgent", stdin=body if isinstance(body, str) else json.dumps(body)))
        self.assertEqual([row[0] for row in self.db.execute("SELECT game_id FROM urgent_games")], [424242])

    def test_status_shows_the_list(self):
        self.assertIsNone(json.loads(self.relay("status"))["last_urgent_at"])
        self.urgent((424242, []))
        status = json.loads(self.relay("status"))
        self.assertEqual((status["last_urgent_at"], status["urgent_not_held"]), (int(self.now), 1))
        self.assertIn("Event games asked for first: 1 not received yet", self.admin("stats"))


class Me(ServerCase):
    """GET /v1/me: what one install has done, for the collector's own window."""

    def setUp(self):
        super().setUp()
        ingest.server_numbers.clear()

    def me(self, key=None):
        answer = self.client.get("/v1/me", headers={"Authorization": "Bearer " + (key or self.key)})
        self.assertEqual(answer.status_code, 200)
        return answer.get_json()

    def on(self, platform, *ids):
        """Matches with these ids on another server, played an hour before now."""
        return [dict(self.played(game_id, 3600), platformId=platform) for game_id in ids]

    def test_an_install_sees_its_own_matches_and_its_servers_progress(self):
        # Why: this is what volunteers see of their own help; a wrong count or another install's data in it would be
        # worse than no window at all.
        bob = self.add_key("bob")
        self.now -= 40 * 86400                                            # matches sent 40 days ago: in the total only
        self.post(self.on("HN1", 1, 2))
        self.now += 38 * 86400
        self.post(self.on("HN1", 3, 4, 5))                        # 3 the day before yesterday
        self.now += 2 * 86400
        self.post(self.on("HN1", 6))                        # 1 today
        self.post(self.on("HN1", 7, 8), key=bob)
        self.post(self.on("HN10", 9), key=bob)
        self.send("/v1/work", {"platform": "HN1", "more": False, "reports": []})   # (its server: where it asks for work)
        mine = self.me()
        self.assertEqual(len(mine["days"]), ingest.ME_DAYS)
        self.assertEqual(mine["days"][-1], {"day": utc_date(self.now), "matches": 1})
        self.assertEqual(mine["days"][-3], {"day": utc_date(self.now - 2 * 86400), "matches": 3})
        self.assertEqual(mine["days"][0]["day"], utc_date(self.now - (ingest.ME_DAYS - 1) * 86400))
        self.assertEqual(sum(day["matches"] for day in mine["days"]), 4)
        self.assertEqual({name: mine[name] for name in ("total", "best_day", "server", "server_held", "server_helpers",
                                                        "season_start")},
                         {"total": 6, "best_day": 3, "server": "HN1", "server_held": 8, "server_helpers": 2,
                          "season_start": ingest.DEFAULT_SEASON_START})
        self.assertEqual(mine["servers"][-2:], [{"server": "HN10", "helpers": 1}, {"server": "HN1", "helpers": 2}])
        self.assertEqual(mine["servers"][0], {"server": "NJ100", "helpers": 0})   # the fewest helpers first
        self.assertEqual({entry["server"] for entry in mine["servers"]}, set(ingest.CHINA_SERVERS))
        self.assertNotIn("bob", json.dumps(mine))                         # nobody else's identity
        self.assertEqual(self.me(bob)["total"], 3)
        carol = self.me(self.add_key("carol"))
        self.assertEqual((carol["server"], carol["best_day"]), (None, 0))  # (not asked for work yet: no server)
        self.now += 40 * 86400                                            # the best day of all, not of the last 30
        self.assertEqual((self.me()["best_day"], sum(day["matches"] for day in self.me()["days"])), (3, 0))
        self.now -= 40 * 86400
        self.assertEqual(self.client.get("/v1/me").status_code, 401)
        self.admin("purge", "alice")
        self.assertEqual(self.me()["total"], 0)

    def test_matches_from_before_the_season_are_not_counted_for_the_server(self):
        # Why: when a new season begins, the old one's matches stay held; counting them would tell volunteers their
        # server is further along than it is.
        later = self.season + 30 * 86400 * 1000
        rows = [("WT1", 100 + n, later - (5 - n) * 3600000, int(self.now), 1, b"") for n in range(5)]
        rows += [("WT1", 200 + n, later + n * 3600000, int(self.now), 1, b"") for n in range(3)]
        self.db.executemany("INSERT INTO games VALUES(?, ?, ?, ?, ?, ?)", rows)
        self.db.commit()
        self.assertEqual([ingest.held_since(self.db, "WT1", season) for season in (self.season, later, later + 86400000)],
                         [8, 3, 0])
        self.assertEqual(ingest.held_since(self.db, "HN1", self.season), 0)

    def test_counts_held_before_this_version_are_carried_over(self):
        # Why: the live database holds 360,000 matches from before these counts existed; volunteers' totals must not
        # start from nothing.
        self.post(self.games[:3])
        self.db.executescript("DROP TRIGGER games_to_contributor_days; DROP TABLE contributor_days;")
        self.post(self.games[3:5])                                        # (sent while this version was not running)
        ingest.prepared.clear()
        ingest.connect().close()
        self.assertEqual(self.me()["total"], 5)
        self.post(self.games[5:6])
        self.assertEqual(self.me()["total"], 6)


class SeasonHeld(ServerCase):
    """How much of a server's season is held (season_held), in /v1/me and in `stats`."""

    def setUp(self):
        super().setUp()
        ingest.server_numbers.clear()
        self.admin("policy", "--season-start", "2026-10-09")
        self.season = ingest.date_ms("2026-10-09")
        self.day = 86400000

    def hold(self, platform, first_day, days, step):
        """A match every hour for `days` days (UTC), with the ids `step` apart."""
        first = ingest.date_ms(first_day)
        self.db.executemany("INSERT INTO games VALUES(?, ?, ?, 0, 1, x'')",
                            [(platform, 10 ** 9 + step * hour, first + 3600000 * hour) for hour in range(24 * days)])
        self.db.commit()

    def held(self, platform, day):
        now = ingest.date_ms(day) // 1000
        return ingest.season_held(self.db, platform, now, self.season, ingest.held_since(self.db, platform, self.season))

    def test_each_day_counts_with_the_share_of_its_own_patch(self):
        # Why: with another patch's share, or with matches from before the season, every volunteer would be told that
        # their server is fuller or emptier than it is.
        for platform in ("HN1", "TJ100", "WT1"):
            self.hold(platform, "2026-10-07", 18, 1000)             # to 24 Oct; the ids go up by 24,000 a day
        self.db.execute("INSERT INTO games VALUES('GZ100', 5, ?, 0, 1, x'')", (self.season + self.day,))
        held, a_day = 16 * 24, 24_000                                # 13 days of 16.20 and 3 of the next patch
        hn1 = self.held("HN1", "2026-10-25")
        for name, first, then in (("best", 0.529, 0.347), ("low", 0.585, 0.375), ("high", 0.487, 0.333)):
            self.assertAlmostEqual(hn1[name], held / (a_day * (13 * first + 3 * then) / 100), places=4)
        self.assertEqual((hn1["measured"], hn1["provisional"]), (True, False))
        rough = self.held("TJ100", "2026-10-25")
        self.assertAlmostEqual(rough["best"], held / (a_day * (13 * 0.417 + 3 * 0.287) / 100), places=4)
        self.assertFalse(rough["measured"])
        # Half a day after the last match: the ids went on as before, for half a day.
        later = ingest.season_held(self.db, "HN1", ingest.date_ms("2026-10-25") // 1000 + 43200, self.season, held)
        self.assertAlmostEqual(later["best"], held / (a_day * (13 * 0.529 + 3.5 * 0.347) / 100), places=4)
        for platform in ("GZ100", "CQ100", "WT1"):                   # one match; none; not in China
            self.assertIsNone(self.held(platform, "2026-10-25"))

    def test_a_new_patch_is_provisional_with_a_wider_range(self):
        # Why: a new patch can change Arena's share a lot, so its first days must not pass for measured ones.
        self.hold("HN1", "2026-10-09", 60, 1000)
        before, after = self.held("HN1", ingest.NEXT_PATCH), self.held("HN1", "2026-12-08")
        self.assertEqual((before["provisional"], after["provisional"]), (False, True))
        self.assertLess(before["high"] - before["low"], after["high"] - after["low"])
        best, low, high = ingest.MEASURED_SHARES["HN1"][-1]
        for share, wanted in zip(ingest.arena_share("HN1", ingest.NEXT_PATCH), (best, low * 0.65, high * 1.35)):
            self.assertAlmostEqual(share, wanted / 100)

    def test_a_volunteer_gets_the_best_estimate_and_never_more_than_all_of_it(self):
        # Why: a wrong share tells volunteers that their server is done, and they stop. (The window shows the number as
        # it is: admin, 30 November 2026. Ours, below, says "over 90%".)
        self.hold("HN1", "2026-10-07", 25, 100)                      # far more held than any share allows
        self.hold("TJ100", "2026-10-07", 25, 1000)
        self.now = ingest.date_ms("2026-11-01") / 1000
        for platform, wanted in (("HN1", 1.0), ("TJ100", 0.2774), ("GZ100", None)):
            self.send("/v1/work", {"platform": platform, "more": False, "reports": []})
            mine = self.client.get("/v1/me", headers={"Authorization": "Bearer " + self.key}).get_json()
            self.assertEqual(mine["server_held_share_estimate"], wanted)
        self.assertEqual([ingest.held_text(self.held(platform, "2026-11-01")) for platform in ("HN1", "TJ100")],
                         ["over 90%, an estimate with shares-2026-11-30",
                          "28% (22% to 37%), an estimate with shares-2026-11-30: a rough one, Arena's share of games is "
                          "only assumed here"])

    def test_only_arenas_own_queue_counts_as_held_but_every_match_reads_the_ids(self):
        # Why: Arena's shares were measured with queue 1750 alone (as the website counts since 0d80baed), so counting Arena
        # Bravery's matches as held would tell volunteers, and the health page, that a server is fuller than it is.
        self.hold("HN1", "2026-10-09", 1, 1000)                     # a day of Arena matches: too short a span alone
        self.assertIsNone(self.held("HN1", "2026-10-13"))
        first, hour = ingest.date_ms("2026-10-09"), 3600000
        bravery = []
        for hours in (72, 80):                                       # 12 Oct, the ids on the same line
            game = copy.deepcopy(self.games[0])
            game.update(gameId=10 ** 9 + 1000 * hours, gameCreation=first + hour * hours, platformId="HN1", queueId=1740)
            bravery.append(game)
        bravery[1].pop("queueId")                                    # (a record that names no queue counts as another)
        self.assertEqual(self.post(bravery).get_json()["accepted"], 2)
        self.assertEqual(ingest.held_since(self.db, "HN1", self.season), 24)
        estimate = self.held("HN1", "2026-10-13")                    # 4 days of 24,000 ids at 0.529% Arena
        self.assertEqual(estimate["best"], round(24 / (4 * 24000 * 0.529 / 100), 4))
        # Matches that arrived before this version are found in the records still held here.
        self.db.execute("DELETE FROM other_queues")
        self.db.execute("UPDATE games SET payload = x'' WHERE game_id = ?", (10 ** 9 + 80000,))     # (emptied already)
        self.db.commit()
        self.assertEqual(ingest.held_since(self.db, "HN1", self.season), 26)
        self.assertIn("HN1 queue 1740: 1", self.admin("queues"))
        self.assertIn("0 of them added now", self.admin("queues"))
        self.assertEqual(ingest.held_since(self.db, "HN1", self.season), 25)
        self.admin("purge", "alice")
        self.assertEqual(self.count("other_queues"), 0)

    def test_the_table_of_shares_is_the_websites(self):
        # Why: if the website's table changes and this one does not, volunteers and the website are told different
        # figures. The website's test (supports/test_china_season_held.py) holds the same fingerprint: change both.
        self.assertEqual((ingest.SHARES_VERSION, ingest.shares_fingerprint()), ("shares-2026-11-30", "d905fbdc9dfe03ad"))
        self.assertEqual(json.loads(self.relay("status"))["arena_shares"],
                         {"version": "shares-2026-11-30", "fingerprint": "d905fbdc9dfe03ad"})


class Limits(ServerCase):
    def test_oversized_body_is_refused(self):
        big = os.urandom(ingest.MAX_BODY + 1000)
        self.assertEqual(self.send("/v1/games", None, raw=big, compress=False).status_code, 413)

    def test_decompression_bomb_is_refused(self):
        bomb = b'{"games": [' + b" " * (ingest.MAX_RAW + 1000) + b"]}"
        self.assertLess(len(gzip.compress(bomb)), ingest.MAX_BODY)        # small on the wire
        self.assertEqual(self.send("/v1/games", None, raw=bomb).status_code, 413)

    def test_small_body_that_expands_in_memory_is_refused(self):
        bomb = b'{"games": [' + b"{}," * 200000 + b"{}]}"
        self.assertLess(len(gzip.compress(bomb)), 5000)
        self.assertEqual(self.send("/v1/games", None, raw=bomb).status_code, 413)

    def test_too_many_matches_in_one_request(self):
        self.assertEqual(self.post(self.games * 5).status_code, 413)

    def test_oversized_match_is_refused(self):
        fat = dict(self.games[0], padding="x" * (ingest.MAX_GAME_BYTES + 1))
        self.assertEqual(self.post([fat]).get_json()["rejected"][0]["reason"], "record is too large")

    def test_oversized_reports_are_ignored(self):
        self.work([self.report(self.handed("a" * 36), list(range(1, ingest.MAX_REPORT_IDS + 2)))], more=False)
        self.assertEqual((self.count("wanted"), self.player("a" * 36)[2]), (0, 0))
        too_many = [self.report("a" * 36, [])] * (ingest.MAX_REPORTS + 1)
        self.assertEqual(self.send("/v1/work", {"platform": "WT1", "reports": too_many}).status_code, 400)

    def test_request_rate_is_capped_per_key(self):
        statuses = [self.post([]).status_code for _ in range(ingest.REQUESTS_PER_MINUTE + 3)]
        self.assertEqual(statuses.count(200), ingest.REQUESTS_PER_MINUTE)
        self.assertEqual(statuses[-1], 429)
        self.assertEqual(self.post([], key=self.add_key("bob")).status_code, 200)   # others are unaffected
        self.now += 61
        self.assertEqual(self.post([]).status_code, 200)

    def test_daily_match_cap_per_key(self):
        original, ingest.GAMES_PER_DAY = ingest.GAMES_PER_DAY, 8
        self.addCleanup(setattr, ingest, "GAMES_PER_DAY", original)
        self.assertEqual(self.post(self.games[:6]).get_json()["accepted"], 6)
        over = self.post(self.games[6:])                                  # would pass the cap: nothing is taken
        self.assertEqual((over.status_code, over.headers["Retry-After"]), (429, "3600"))
        self.assertEqual(self.count("games"), 6)

    def test_the_limits_never_hold_back_an_honest_fast_collector(self):
        # Fast mode reads at most a match a request, never two requests within FAST_MIN_DELAY; a collector that
        # could not upload for a while holds at most OUTBOX_LIMIT more.
        self.assertGreater(ingest.GAMES_PER_DAY, 86400 / collector.FAST_MIN_DELAY + collector.OUTBOX_LIMIT)
        self.assertEqual(ingest.DEFAULT_FAST_DELAY, collector.FAST_MIN_DELAY)
        self.assertEqual(ingest.DEFAULT_FAST_FLIGHT, collector.FAST_MAX_FLIGHT)
        # At most one work request every FAST_WORK_SECONDS, a full upload every UPLOAD_BATCH matches, and one more
        # upload with each work request.
        most = 60 / collector.FAST_WORK_SECONDS * 2 + 60 / collector.FAST_MIN_DELAY / collector.UPLOAD_BATCH
        self.assertLess(most, ingest.REQUESTS_PER_MINUTE)
        self.assertLessEqual(collector.FAST_WORK_SECONDS, collector.WORK_SECONDS)

    def test_database_path_may_be_a_bare_file_name(self):
        here = os.getcwd()
        os.chdir(self.tmp.name)
        self.addCleanup(os.chdir, here)
        os.environ["INGEST_DB"] = "bare.db"
        ingest.connect().close()
        self.assertTrue(os.path.isfile(os.path.join(self.tmp.name, "bare.db")))


class Policy(ServerCase):
    def test_policy_is_served_and_changeable(self):
        headers = {"Authorization": "Bearer " + self.key}
        self.assertEqual(self.client.get("/v1/policy", headers=headers).get_json(),
                         {"enabled": True, "delay": 2.0, "fast": True, "fast_delay": 0.2, "fast_flight": 4,
                          "direct": True, "message": "", "season_start": ingest.date_ms(ingest.DEFAULT_SEASON_START)})
        self.admin("policy", "--off", "--delay", "5", "--message", "back soon", "--season-start", "2027-01-15",
                   "--fast", "off", "--fast-delay", "1.5", "--fast-flight", "2", "--direct", "off")
        self.assertEqual(self.client.get("/v1/policy", headers=headers).get_json(),
                         {"enabled": False, "delay": 5.0, "fast": False, "fast_delay": 1.5, "fast_flight": 2,
                          "direct": False, "message": "back soon", "season_start": ingest.date_ms("2027-01-15")})
        for wrong in ("-1", "nan", "inf", "61"):
            self.assertIn("Not understood", self.admin("policy", "--fast-delay", wrong))
        for wrong in ("0", "-1", "101"):
            self.assertIn("Not understood", self.admin("policy", "--fast-flight", wrong))
        self.assertEqual(ingest.get_policy(self.db)["fast_delay"], 1.5)
        self.assertEqual(ingest.get_policy(self.db)["fast_flight"], 2)
        self.assertIn("'fast_delay': 1.5, 'fast_flight': 2", self.admin("stats"))
        self.assertEqual(self.post(self.games).get_json()["policy"]["enabled"], False)
        self.assertEqual(self.work()["policy"]["fast"], False)
        self.assertFalse(ingest.relay_status(self.db, self.now)["fast"])
        self.assertIn("Not understood", self.admin("policy", "--season-start", "next week"))
        self.assertIn("season starts 2027-01-15", self.admin("stats"))
        self.assertIn("'fast': False", self.admin("stats"))
        self.admin("policy", "--fast", "on")
        self.assertEqual(self.client.get("/v1/policy", headers=headers).get_json()["fast"], True)


class DirectTests(ServerCase):
    """Collectors' tests of the game's own match-history server (0.3.14 on, in fast mode): kept per install, shown by
    `ingest.py direct`."""

    @staticmethod
    def result(platform="HN1", status=200, stopped=""):
        return {"version": "0.3.14", "platform": platform, "stopped": stopped, "hosts": ["hn1-k8s-sgp.lol.qq.com"],
                "region": {"status": 200, "region": "TENCENT", "locale": "zh_CN"},
                "config": [{"name": "league_edge", "status": 200, "host": "hn1-k8s-sgp.lol.qq.com", "port": 21019,
                            "in_table": True}],
                "token": {"status": 200, "issuer": "hn1-bcs-internal.lol.qq.com", "length": 1110, "minutes_left": 59},
                "requests": [{"host": "hn1-k8s-sgp.lol.qq.com", "request": "own_arena", "status": status, "seconds": 0.4,
                              "wire": 7000, "encoding": "gzip", "unpacked": 90000, "games": 20, "queues": [1700],
                              "platforms": ["HN1"], "players": [16], "fields": [149], "oldest": "2026-11-20",
                              "newest": "2026-12-03"} if status == 200 else
                             {"host": "hn1-k8s-sgp.lol.qq.com", "request": "own", "status": status, "seconds": 1.0,
                              "wire": 90, "encoding": None, "unpacked": 90, "body": '{"x": "UPSTREAM\u001b[2J"}'}]}

    def send_result(self, result, key=None):
        return self.send("/v1/direct", result, key=key)

    def test_tests_are_kept_per_install_and_the_latest_of_each_is_shown(self):
        # Why: these results decide how a later version reads from Tencent's servers; lost or mixed up, they mislead.
        bob = self.add_key("bob")
        self.assertEqual(self.send_result(self.result(status=503)).status_code, 200)
        self.now += 60
        self.assertEqual(self.send_result(self.result()).status_code, 200)
        self.assertEqual(self.send_result(self.result("TJ100", stopped="busy"), key=bob).status_code, 200)
        shown = self.admin("direct")
        lines = shown.splitlines()
        self.assertEqual(len(lines), 4, shown)                   # the latest of each install and server, each request
        self.assertIn("bob", lines[0])
        self.assertIn("TJ100 (1 tests in 7 days)", lines[0])
        self.assertIn("STOPPED: busy", lines[0])
        self.assertIn("alice", lines[2])
        self.assertIn("HN1 (2 tests in 7 days): region TENCENT zh_CN; the client's settings name: league_edge 200 "
                      "hn1-k8s-sgp.lol.qq.com:21019 (in the table); login token 200, issuer hn1-bcs-internal.lol.qq.com, "
                      "1110 characters, 59 min left", lines[2])
        self.assertIn("hn1-k8s-sgp.lol.qq.com own_arena: 200 in 0.4 s, 7000 bytes (90000 unpacked, gzip): 20 games, "
                      "queues [1700], servers [\"HN1\"], [16] players a game, [149] fields a player, 2026-11-20 to "
                      "2026-12-03", lines[3])
        self.send_result(self.result(status=503))
        self.assertIn("UPSTREAM", self.admin("direct"))
        self.assertNotIn("\x1b", self.admin("direct"))                # nothing a collector sent can drive the terminal
        for _ in range(ingest.DIRECT_PER_INSTALL + 5):
            self.send_result(self.result())
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM direct_tests WHERE contributor_id = "
                                         "(SELECT id FROM contributors WHERE name = 'alice')").fetchone()[0],
                         ingest.DIRECT_PER_INSTALL)
        self.assertEqual(self.send_result(dict(self.result(), platform="../x")).status_code, 400)
        self.assertEqual(self.send_result(dict(self.result(), pad="x" * ingest.MAX_DIRECT_BYTES)).status_code, 413)
        self.assertEqual(self.send("/v1/direct", self.result(), key="as_" + "w" * 30).status_code, 401)
        self.now += 8 * 86400
        self.assertIn("No tests", self.admin("direct"))
        self.db.execute("DROP TABLE direct_tests")                      # a database from before (the command only reads)
        self.db.commit()
        self.assertIn("No tests", self.admin("direct"))


class Signups(ServerCase):
    def register(self, address="203.0.113.5"):
        return self.client.post("/v1/register", headers={"X-Real-IP": address})

    def test_a_new_install_gets_its_own_working_key(self):
        answer = self.register()
        self.assertEqual(answer.status_code, 201)
        key, name = answer.get_json()["key"], answer.get_json()["name"]
        self.assertEqual(self.client.get("/v1/policy", headers={"Authorization": "Bearer " + key}).status_code, 200)
        self.assertEqual(self.post(self.games[:1], key=key).get_json()["accepted"], 1)
        listed = self.admin("keys")
        self.assertIn(name, listed)
        self.assertNotIn(key, listed)
        with open(os.environ["INGEST_DB"], "rb") as handle:
            self.assertNotIn(key, handle.read().decode("latin-1"))     # only its hash is kept

    def test_sign_ups_are_limited_per_address_and_per_day(self):
        for _ in range(ingest.SIGNUPS_PER_ADDRESS):
            self.assertEqual(self.register().status_code, 201)
        self.assertEqual(self.register().status_code, 429)
        self.assertEqual(self.register("198.51.100.7").status_code, 201)       # someone else
        self.addCleanup(setattr, ingest, "SIGNUPS_PER_DAY", ingest.SIGNUPS_PER_DAY)
        ingest.SIGNUPS_PER_DAY = ingest.SIGNUPS_PER_ADDRESS + 1
        self.assertEqual(self.register("192.0.2.9").status_code, 429)          # the day's limit is reached
        self.now += 86400 + 1
        self.assertEqual(self.register().status_code, 201)                      # a day later

    def test_sign_ups_can_be_closed_without_affecting_existing_keys(self):
        self.admin("policy", "--signups", "off")
        self.assertEqual(self.register().status_code, 403)
        self.assertEqual(self.post(self.games[:1]).status_code, 200)
        self.admin("policy", "--signups", "on")
        self.assertEqual(self.register().status_code, 201)


class ChinaOnly(ServerCase):
    # Why: the collector is for China's servers only (admin, 9 Dec 2026). If the endpoint quietly took another server's
    # matches, sign-ups or work, players on that server would be read and their matches kept against admin's decision.
    def test_other_servers_are_refused(self):
        elsewhere = [dict(game, platformId="OC1") for game in self.games[:2]]
        answer = self.post(elsewhere).get_json()
        self.assertEqual((answer["accepted"], [item["reason"] for item in answer["rejected"]]),
                         (0, ["not a China server"] * 2))
        self.assertFalse(answer["policy"]["enabled"])
        work = self.send("/v1/work", {"platform": "OC1", "reports": [], "start": self.world.me}).get_json()
        self.assertEqual((work["games"], work["players"], work["policy"]["enabled"]), ([], [], False))
        self.assertIn("China's servers only", work["policy"]["message"])
        self.assertEqual((self.count("games"), self.count("players")), (0, 0))
        policy = self.client.get("/v1/policy", headers={"Authorization": "Bearer " + self.key}).get_json()
        self.assertFalse(policy["enabled"])         # what an install that asked for OC1's work is told from then on
        register = lambda region: self.client.post("/v1/register", json={"version": "0.4.1", "region": region},
                                                   headers={"X-Real-IP": "203.0.113.5"}).status_code
        self.assertEqual((register("OC1"), register("TENCENT")), (403, 201))
        self.assertEqual(self.post(self.games[:1], key=self.add_key("bob")).get_json()["accepted"], 1)  # China's: kept


class WithServer(CollectorCase):
    """The real collector, the fake League client and the real ingest application together."""

    def setUp(self):
        super().setUp()
        os.environ["INGEST_DB"] = os.path.join(self.tmp.name, "ingest.db")
        self.addCleanup(os.environ.pop, "INGEST_DB", None)
        ingest.recent.clear()
        ingest.seen_written.clear()
        ingest.clock = lambda: self.real_start + self.clock.now()         # the server lives in the same pretend time
        self.addCleanup(setattr, ingest, "clock", time.time)
        self.db = ingest.connect()
        self.addCleanup(self.db.close)
        self.http = make_server("127.0.0.1", 0, ingest.app, threaded=True)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.addCleanup(self.http.shutdown)
        self.url = "http://127.0.0.1:%d" % self.http.server_port
        self.key = self.admin("add-key", "alice").split()[-1]
        # In these tests every list is read as one block of `blocks` matches, whoever its player is: the endpoint
        # is told to ask for no more than that, and for as much for any player (not 20 for every held match).
        # None: an endpoint that names no number, as before 0.3.8.
        self.blocks = 100
        self.admin("policy", "--block", "100")
        for name, value in (("DEFAULT_RATE", 10 ** 6), ("FIT_MIN", 10 ** 9)):
            self.addCleanup(setattr, ingest, name, getattr(ingest, name))
            setattr(ingest, name, value)
        handed = ingest.app.view_functions["work"]

        def work():
            response = handed()
            if response.status_code == 200 and self.blocks is None:
                answer = response.get_json()
                for item in answer["players"]:
                    item.pop("count", None)
                response = ingest.jsonify(answer)
            return response
        ingest.app.view_functions["work"] = work
        self.addCleanup(ingest.app.view_functions.__setitem__, "work", handed)

    def admin(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            ingest.main(list(args))
        return output.getvalue()

    def server(self, key=None):
        return collector.Server(self.url, key or self.key)

    def server_ids(self):
        return {row[0] for row in self.db.execute("SELECT game_id FROM games")}

    def fetched(self, *fakes):
        """Every full-match request made to the given fake clients."""
        return [path for fake in fakes or (self.fake,) for _, path, _ in fake.requests if "/v1/games/" in path]


class EndToEnd(WithServer):
    def test_an_account_on_another_server_gets_that_servers_work(self):
        # Why: after a volunteer switched to an account on another server, the collector went on asking its client
        # for the old server's players, and every read failed for 6.5 hours (NJ100 to HN1, 28 Nov 2026).
        other = FakeClient(seed=8, platform="HN1", clock=self.clock)
        self.addCleanup(other.close)
        asked, original = [], ingest.app.view_functions["work"]

        def work():                     # what each request for work said: (server, start, the reports' players)
            sent = json.loads(gzip.decompress(ingest.request.get_data(cache=True)))
            asked.append((sent["platform"], sent.get("start"), {report["puuid"] for report in sent["reports"]}))
            return original()
        ingest.app.view_functions["work"] = work
        self.addCleanup(ingest.app.view_functions.__setitem__, "work", original)

        def switch():                   # the client closes, and opens again with the other account logged in
            self.fake.close()
            other.write_lockfile(self.league_dir)
        self.clock.at(self.clock.now() + 600, switch)
        self.run_collector(minutes=90, server=self.server())
        held = lambda platform: {row[0] for row in self.db.execute("SELECT game_id FROM games WHERE platform = ?", (platform,))}
        self.assertGreater(len(held("WT1")), 5)
        self.assertEqual(held("HN1"), other.arena_ids())
        self.assertEqual([start for platform, start, _ in asked if platform == "HN1" and start], [other.me])
        for platform, _, players in asked:       # and no report counts for the other server
            self.assertLessEqual(players, set(other.players if platform == "HN1" else self.fake.players))
        read = {path.split("/")[5] for _, path, _ in history(other.requests) if "/products/" in path}
        self.assertLessEqual(read, set(other.players))

    def test_a_paused_collector_still_checks_in(self):
        states = []
        original = ingest.note_seen
        def record(db, contributor, now):
            states.append(ingest.request.headers.get("X-Collector-State"))
            return original(db, contributor, now)
        ingest.note_seen = record
        self.addCleanup(setattr, ingest, "note_seen", original)
        self.fake.phase = "InProgress"                     # in a game for the whole run
        self.run_collector(minutes=25, server=self.server())
        self.assertGreaterEqual(states.count("paused"), 2)  # every 10 minutes while paused

    def test_time_without_a_league_client_counts_as_paused(self):
        # Why: in the pace numbers of 28-29 Nov 2026, 12 of 41 hours were ones with League closed that no number showed,
        # so a match seemed to take 0.52 s instead of 0.23 s, and how fast collectors may go is decided on them.
        start = self.clock.now()

        def reopen():
            self.fake2 = FakeClient(clock=self.clock, players=100, arena=400)
            self.addCleanup(self.fake2.close)
            self.fake2.write_lockfile(self.league_dir)
        self.clock.at(start + 400, lambda: setattr(self.fake, "phase", "InProgress"))
        self.clock.at(start + 700, self.fake.close)        # the client closes while collecting is paused,
        self.clock.at(start + 2400, reopen)                # and is opened again half an hour later
        self.run_collector(minutes=60, server=self.server())
        reports = [json.loads(row[0]) for row in self.db.execute("SELECT report FROM contributor_pace ORDER BY at")]
        self.assertGreater(len(reports), 3)
        longest = max(reports, key=lambda report: report["seconds"])
        self.assertTrue(1980 <= longest["paused"] <= 2040, longest)     # the game, and all the time it was closed
        for report in reports:
            self.assertLessEqual(report["seconds"] - report["paused"], 330, report)
            self.assertTrue(report is longest or not report["paused"], report)
        made = self.collector(server=self.server())
        with made.not_collecting():                        # a report made in the middle of a wait (see tell_endings)
            self.clock.sleep(1000)                         # counts the wait up to then, and the next one the rest
            first = made.pace_report()
            self.clock.sleep(500)
        self.assertEqual([(report["seconds"], report["paused"]) for report in (first, made.pace_report())],
                         [(1000, 1000), (500, 500)])

    def test_a_report_is_neither_lost_nor_in_the_way(self):
        # Why: a report written over or lost with its request takes the only word of an ending of League with it; one
        # sent again and again could keep every request of that collector from getting through.
        with contextlib.redirect_stdout(io.StringIO()):
            made = self.collector(server=self.server())
        reach, sent, unanswered = collector.request_url, [], lambda number, ended: number == 1

        def request_url(url, data=None, headers=None, *args, **kwargs):
            sent.append(json.loads(headers.get("X-Collector-Pace", "{}")).get("ended", [None])[0])
            if unanswered(len(sent), sent[-1]):
                raise collector.NoAnswer([("direct", TimeoutError("timed out"), 30.0)])
            return reach(url, data, headers, *args, **kwargs)
        self.addCleanup(setattr, collector, "request_url", reach)
        collector.request_url = request_url
        made.watch.known = {}
        ask = lambda: made.server.call("GET", "/v1/policy")

        def ended(count):
            made.watch.endings = count
            made.tell_endings()
        with self.assertLogs(collector.log, "INFO"), unittest.mock.patch.object(made.watch, "look"):
            ended(1)
            ended(2)                    # two more, before any request could go: they wait for their turn
            ask()                       # no answer: the first report goes again, after a request that is answered
            ask()
            ask()
            ended(2)
            made.tell("retrying", "error.test")     # an error's report cannot wait: the one that waited goes after it
            ask()
            ask()
            self.assertEqual(sent, [1, None, 1, 0, 2, None])
            del sent[:]
            unanswered = lambda number, ended: ended is not None        # as if a report were what stops a request:
            ended(3)
            for _ in range(5):          # it goes twice and no more, and never with two requests in a row
                ask()
            self.assertEqual(sent, [3, None, 3, None, None])
            del sent[:]
            unanswered = lambda number, ended: True
            ended(4)
            ask()
            ask()
            made.tell("closed", "window")           # the last request takes what waits along in any case
            self.assertEqual(sent, [4, None, 4])

    def told(self):
        """Every (state, detail, pretend time) the collector sent with its requests, from the server's side."""
        told = []
        original = ingest.note_seen

        def record(db, contributor, now):
            told.append((ingest.request.headers.get("X-Collector-State"),
                         ingest.request.headers.get("X-Collector-Detail"), self.clock.now()))
            return original(db, contributor, now)
        ingest.note_seen = record
        self.addCleanup(setattr, ingest, "note_seen", original)
        self.addCleanup(setattr, collector, "save_config", collector.save_config)
        collector.save_config = lambda **values: None
        return told

    def test_how_the_client_was_found_reaches_arenasweats(self):
        # Why: without this nobody can tell which steps of the search real installs need, and where it fails.
        self.addCleanup(setattr, collector, "installed_dirs", collector.installed_dirs)
        collector.installed_dirs = lambda: [self.league_dir]
        self.run_collector(minutes=2, server=self.server(), league_dir=None)
        self.assertEqual(self.db.execute("SELECT state, detail FROM contributor_seen").fetchone(),
                         ("collecting", "found_usual"))
        self.assertIn("collecting 0.3.", self.admin("keys"))
        self.assertIn("why: found_usual", self.admin("keys"))

    def test_an_install_that_finds_no_client_says_why_at_once(self):
        # Why: installs that never found a client looked like "collecting" and went quiet, so nobody could tell
        # why they sent nothing; this is what shows it now, even for one that is closed within a minute.
        told = self.told()
        os.remove(os.path.join(self.league_dir, "lockfile"))
        start = self.clock.now()
        self.run_collector(minutes=1, server=collector.Server(self.url, None))
        self.assertEqual(told[0][:2], ("starting", ""))                                # signed up, nothing found yet
        self.assertNotIn("collecting", [state for state, _, _ in told])
        self.assertIn(("waiting_for_client", "no_client"), [(state, detail) for state, detail, _ in told])
        self.assertLess(told[1][2] - start, 30)
        self.assertIn("请打开英雄联盟并登录", self.output.getvalue())

    def test_a_client_that_is_open_but_out_of_reach_says_which_step_failed(self):
        # Why: the Tencent client's lockfile is empty, so a refused command line leaves it unreachable; the code
        # must say so, or the fix (run as administrator) cannot be told apart from other causes.
        told = self.told()
        open(os.path.join(self.league_dir, "lockfile"), "w").close()                  # the Tencent client's: empty
        for name, value in (("running_client_dirs", lambda: [self.league_dir]), ("command_line_logins", lambda: [])):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        self.run_collector(minutes=1, server=self.server())
        self.assertIn(("client_unreachable", "path_seen.lock_empty.cmd_none"),
                      [(state, detail) for state, detail, _ in told])
        self.assertIn("以管理员身份运行", self.output.getvalue())

    def test_an_unexpected_error_is_told_before_the_collector_stops(self):
        # Why: a crash used to end with nothing sent, looking exactly like a window someone closed.
        told = self.told()

        def explode(self):
            raise RuntimeError("boom for the test")
        self.addCleanup(setattr, collector.Collector, "work_round", collector.Collector.work_round)
        collector.Collector.work_round = explode
        made = self.collector(minutes=0, server=self.server())
        with self.assertRaises(collector.Fatal) as raised, self.assertLogs(collector.log, "ERROR"), \
                contextlib.redirect_stdout(io.StringIO()):
            made.run()
        (code,) = {detail for state, detail, _ in told if state == "error"}
        self.assertRegex(code, r"^error\.runtimeerror\.turn\.step\.[0-9]+$")      # with the line, so it can be found
        ends = [(state, when) for state, detail, when in told if detail == code]
        self.assertEqual([state for state, _ in ends], ["retrying"] * len(collector.RETRY_WAITS) + ["error"])
        for wait, (_, before), (_, after) in zip(collector.RETRY_WAITS, ends, ends[1:]):     # a limit, and longer waits
            self.assertAlmostEqual(after - before, wait, delta=5)
        self.assertEqual(told[-1][:2], ("error", code))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM contributor_pace").fetchone()[0], len(ends))  # each with numbers
        self.assertIn("发生意外错误", str(raised.exception))
        sent = len(told)
        self.assertFalse(made.closing(2))               # the window closed afterwards: the error stays what we see
        self.assertEqual(len(told), sent)
        self.collector(server=self.server()).closing(2)            # a window closed while it ran, as such
        self.assertEqual(told[-1][:2], ("closed", "window"))

    def test_after_an_unexpected_error_it_waits_and_goes_on(self):
        # Why: one unexpected error ended collection until somebody was back at the PC, hours later (33 hours in all,
        # 26-29 Nov 2026); starting over must lose nothing, read nothing twice, and not go unseen.
        told, failed = self.told(), []
        original = collector.Collector.take_list

        def take_list(made, read, data):         # out of memory once, on an answer, with other work in hand
            if made.introduced and made.todo and not failed:
                failed.append(self.clock.now())
                raise MemoryError()
            return original(made, read, data)
        self.addCleanup(setattr, collector.Collector, "take_list", original)
        collector.Collector.take_list = take_list
        with self.assertLogs(collector.log, "ERROR") as logs:
            made = self.run_collector(minutes=90, server=self.server())
        self.assertIn("MemoryError", "\n".join(logs.output))
        self.assertEqual(made.retries, 1)
        self.assertIn("Starting over in 2 min (1 of 3 times)", self.output.getvalue())
        self.assertIn("2 分钟后重新开始（第 1 次，最多 3 次）", self.output.getvalue())
        (code,) = {detail for state, detail, _ in told if state == "retrying"}
        self.assertTrue(code.startswith("error.memoryerror."), code)
        self.assertNotIn("error", [state for state, _, _ in told])
        quiet = [when for _, _, when in history(self.fake.requests) if failed[0] < when < failed[0] + 119]
        self.assertEqual(quiet, [])                                              # nothing is asked while it waits
        self.assertEqual(self.server_ids(), self.fake.arena_ids())               # and everything still arrives
        fetched = self.fetched()
        self.assertEqual(len(fetched), len(set(fetched)))

    def test_a_new_install_signs_up_and_uploads(self):
        saved = {}
        self.addCleanup(setattr, collector, "save_config", collector.save_config)
        collector.save_config = lambda **values: saved.update(values)
        self.run_collector(minutes=30, server=collector.Server(self.url, None))
        self.assertIn("Signed up with ArenaSweats.", self.output.getvalue())
        self.assertTrue(collector.KEY_RE.fullmatch(saved["key"]))
        row = self.db.execute("SELECT id, name FROM contributors WHERE key_hash = ?",
                              (ingest.hash_key(saved["key"]),)).fetchone()
        self.assertTrue(row[1].startswith("auto-"))
        self.assertTrue(self.server_ids())
        self.assertEqual({r[0] for r in self.db.execute("SELECT DISTINCT contributor_id FROM games")}, {row[0]})

    def test_a_client_on_another_server_is_left_alone(self):
        # Why: the collector is for China's servers only (admin, 9 Dec 2026): on another server it must not sign up,
        # read a match or send anything, or that server's players would be read and their matches kept.
        self.fake.close()
        other = FakeClient(seed=8, platform="OC1", clock=self.clock)
        self.addCleanup(other.close)
        other.write_lockfile(self.league_dir)
        made = self.run_collector(minutes=5, server=collector.Server(self.url, None))
        self.assertEqual(made.state, "not_china")
        self.assertIn("only works on China's League servers", self.output.getvalue())
        self.assertEqual(self.db.execute("SELECT name FROM contributors").fetchall(), [("alice",)])     # no sign-up
        self.assertEqual([path for _, path, _ in other.requests if "match-history" in path], [])

    def test_nothing_is_read_until_signed_up(self):
        self.run_collector(minutes=3, server=collector.Server("http://127.0.0.1:9", None))   # nothing listens there
        self.assertIn("Cannot reach ArenaSweats yet", self.output.getvalue())
        self.assertEqual([path for _, path, _ in self.fake.requests if "match-history" in path], [])

    def test_everything_reaches_the_server_and_nothing_is_fetched_twice(self):
        made = self.run_collector(server=self.server())
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        fetched = self.fetched()
        self.assertEqual(len(fetched), len(set(fetched)))                 # each match asked for exactly once
        self.assertEqual(len(fetched), len(self.fake.arena_ids()))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM wanted").fetchone()[0], 0)
        self.assertEqual(made.store.count(collector.PENDING), 0)
        self.assertEqual(list(made.store.stored_games()), [])             # nothing left on this computer
        self.assertEqual(made.store.one("SELECT COUNT(*) FROM games"), 0)
        self.assertEqual([n for n in os.listdir(self.data_dir) if n.endswith(".zip")], [])   # not a test run
        stored = self.db.execute("SELECT payload FROM games LIMIT 1").fetchone()[0]
        self.assertEqual(len(json.loads(ingest.zlib.decompress(stored))["participants"]), 16)

    def test_an_event_game_is_fetched_before_anything_else(self):
        game_id = min(game for game in self.fake.arena_ids()
                      if self.fake.me not in collector.player_ids(self.fake.games[game]))
        players = [puuid for puuid in collector.player_ids(self.fake.games[game_id]) if puuid.strip("0-")][:3]
        body = {"games": [{"platform": "WT1", "game_id": game_id, "players": players}]}
        with contextlib.redirect_stdout(io.StringIO()), unittest.mock.patch.object(sys, "stdin", io.StringIO(json.dumps(body))):
            ingest.main(["relay", "urgent"])
        self.run_collector(minutes=5, server=self.server())
        self.assertTrue(self.fetched()[0].endswith("/games/%d" % game_id))
        self.assertIn(game_id, self.server_ids())

    def test_work_is_not_taken_on_while_playing_and_stale_work_is_dropped(self):
        """The review's case: work taken on just before a game must not be done after someone else redid it."""
        ids = sorted(self.fake.arena_ids())
        client = ingest.app.test_client()
        seed = gzip.compress(json.dumps({"platform": "WT1", "more": False, "reports": [
            {"puuid": self.fake.players[3], "ids": ids, "next": 0, "newest": 1}]}).encode())
        start = self.clock.now()
        calls, original = [], collector.Server.call

        def logged(server, method, path, payload=None):
            calls.append((self.clock.now() - start, server.key, path, (payload or {}).get("more"), self.fake.phase))
            return original(server, method, path, payload)
        collector.Server.call = logged
        self.addCleanup(setattr, collector.Server, "call", original)

        self.clock.at(start + 30, lambda: setattr(self.fake, "phase", "InProgress"))     # a 25-minute game
        self.clock.at(start + 40, lambda: client.post("/v1/work", data=seed, headers={
            "Authorization": "Bearer " + self.key, "Content-Encoding": "gzip"}))       # work appears meanwhile
        self.clock.at(start + 30 + 25 * 60, lambda: setattr(self.fake, "phase", "None"))
        other = FakeClient(clock=self.clock)
        self.addCleanup(other.close)
        other.me = other.players[1]
        bob_dir = os.path.join(self.tmp.name, "data2")
        os.makedirs(bob_dir)
        bob_league = other.write_lockfile(os.path.join(self.tmp.name, "League2"))
        bob_key = self.admin("add-key", "bob").split()[-1]

        def bob_runs():                                                   # 16 minutes in, bob collects for 4 minutes
            opts = argparse.Namespace(league_dir=bob_league, delay=2.0, minutes=4,
                                      since=int((self.real_start - 30 * 86400) * 1000))
            bob = collector.Collector(opts, bob_dir, self.server(bob_key), sleep=self.clock.sleep,
                                      now=self.clock.now, wall=lambda: self.real_start + self.clock.now())
            with contextlib.redirect_stdout(io.StringIO()):
                bob.run()
            bob.close()
        self.clock.at(start + 16 * 60, bob_runs)
        self.run_collector(minutes=40, server=self.server())

        taken_while_playing = [c for c in calls if c[1] == self.key and c[2] == "/v1/work" and c[3] is not False
                               and c[4] != "None"]
        self.assertEqual(taken_while_playing, [])                         # no work taken on during the game
        both = set(self.fetched(self.fake)) & set(self.fetched(other))
        self.assertEqual(both, set())                                     # and nothing fetched by both
        self.assertEqual(self.server_ids(), set(ids))

    def test_reports_are_handed_in_when_a_game_starts(self):
        made = self.collector(minutes=3, server=self.server())
        start = self.clock.now()
        self.clock.at(start + 75, lambda: setattr(self.fake, "phase", "ChampSelect"))
        with contextlib.redirect_stdout(io.StringIO()):
            made.run()
        self.assertEqual(made.reports, [])                                # nothing left waiting on this computer
        handed = self.db.execute("SELECT COUNT(*) FROM players WHERE checked_at > 0").fetchone()[0]
        self.assertGreater(handed, 0)

    def test_two_collectors_share_the_work_without_overlap(self):
        other = FakeClient(clock=self.clock)                              # the same world, seen from another account
        self.addCleanup(other.close)
        other.me = other.players[1]
        folders = {self.fake: (self.league_dir, self.data_dir),
                   other: (other.write_lockfile(os.path.join(self.tmp.name, "League2")),
                           os.path.join(self.tmp.name, "data2"))}
        os.makedirs(folders[other][1])
        bob = self.admin("add-key", "bob").split()[-1]
        for fake, minutes in ((self.fake, 0.5), (other, 2), (self.fake, 2), (other, 2), (other, 60), (self.fake, 60)):
            self.league_dir, self.data_dir = folders[fake]
            self.run_collector(minutes=minutes, server=self.server(self.key if fake is self.fake else bob))
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        fetched = self.fetched(self.fake, other)
        self.assertEqual(len(fetched), len(set(fetched)))                 # not one match was fetched by both
        self.assertTrue(self.fetched(self.fake) and self.fetched(other))  # and both did part of the job

    def test_three_installs_read_long_lists_down_to_their_end(self):
        # Why: this is the whole of deeper windows as volunteers' collectors will run them, each with its own client and
        # its copies: a slip anywhere (a window to an install whose client holds a copy, places misreported, a window
        # moved on wrongly) leaves the older matches uncollected or reads lists for nothing.
        self.fake.close()
        worlds = [FakeClient(players=30, arena=400, other=5, clock=self.clock) for _ in range(3)]   # lists of about 260:
        self.fake = worlds[0]                                             # the first 100, then places 100-199, 200-
        for number, fake in enumerate(worlds):                            # (the same world, seen from three accounts)
            self.addCleanup(fake.close)
            fake.me = fake.players[number]
        folders = [(fake.write_lockfile(os.path.join(self.tmp.name, "League%d" % n)), os.path.join(self.tmp.name, "data%d" % n))
                   for n, fake in enumerate(worlds)]
        keys = [self.key] + [self.admin("add-key", name).split()[-1] for name in ("bob", "carol")]
        top = {i for ids in worlds[0].history.values() for i in sorted(ids, key=lambda i: -worlds[0].games[i]["gameCreation"])[:100]}
        self.assertTrue(worlds[0].arena_ids() - top)                      # (some matches are in nobody's first 100)
        for number in (0, 1, 2, "a day later", 0, 1, 2):
            if number == "a day later":                                   # each install's client holds a copy of some
                self.assertTrue(self.db.execute("SELECT COUNT(*) FROM players WHERE deep > 0").fetchone()[0])   # lists
                before = [path for _, path, _ in worlds[0].requests if "/matches?" in path]    # (alice's first run)
                self.clock.sleep(ingest.COPY_SECONDS + 60)                # waiting: a day later (League restarted)
                for fake in worlds:
                    fake.forget()
                continue
            self.league_dir, self.data_dir = folders[number]
            os.makedirs(self.data_dir, exist_ok=True)
            self.run_collector(minutes=60, server=self.server(keys[number]))
        self.assertEqual(self.server_ids(), worlds[0].arena_ids())        # every match, the deepest too,
        fetched = self.fetched(*worlds)
        self.assertEqual(len(fetched), len(set(fetched)))                 # each fetched once
        lists = [[path.split("?")[1] for _, path, _ in fake.requests if "/matches?" in path] for fake in worlds]
        self.assertIn("begIndex=100&endIndex=199", lists[1])              # bob read places 100-199 of the lists alice
        self.assertIn("begIndex=200&endIndex=299", lists[2])              # read, carol 200-299
        self.assertFalse([path for path in before if "begIndex=0&" not in path])     # (never a window to the reader)
        self.assertIn("begIndex=200&endIndex=299", lists[0])              # and the rest a day later
        self.assertTrue(all(200 < len(ids) < 300 for ids in worlds[0].history.values()))
        windows = self.db.execute("SELECT begin, SUM(fresh), SUM(short), SUM(ignored), SUM(failed) FROM deep_days "
                                  "GROUP BY begin").fetchall()
        self.assertEqual(windows, [(100, 29, 0, 0, 0), (200, 29, 29, 0, 0)])    # each read once, to the list's end
        self.assertEqual(self.db.execute("SELECT puuid, depth FROM players WHERE depth < 100").fetchall(),
                         [(worlds[0].me, 20)])            # (all but alice's own: her client's copy from her first look at
        # it, its latest 20, was taken for all of it, as since 0.3.8)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM players WHERE deep > 0").fetchone()[0], 0)

    def test_a_second_pass_fetches_nothing_again(self):
        self.run_collector(server=self.server())
        before = len(self.fake.requests)
        new_game = self.fake.add_game("CHERRY", 1700, self.fake.players[:16], age_seconds=-8 * 3600)
        self.clock.sleep(8 * 86400)                                       # a week later every list is due again
        self.run_collector(minutes=120, server=self.server())
        again = self.fake.requests[before:]
        self.assertEqual([path for _, path, _ in again if "/v1/games/" in path],
                         ["/lol-match-history/v1/games/%d" % new_game])   # only the match that is new
        self.assertTrue(all("begIndex=0&" in path for _, path, _ in again if "/matches?" in path))
        self.assertIn(new_game, self.server_ids())

    def test_nothing_from_before_the_season_is_fetched(self):
        started = self.real_start + self.clock.now() - 9 * 86400
        self.admin("policy", "--season-start", utc_date(started))
        cutoff = ingest.get_policy(self.db)["season_start"]
        in_season = {i for i in self.fake.arena_ids() if self.fake.games[i]["gameCreation"] >= cutoff}
        self.assertTrue(0 < len(in_season) < len(self.fake.arena_ids()))
        self.run_collector(server=self.server())
        self.assertEqual(self.server_ids(), in_season)
        self.assertEqual({int(path.rsplit("/", 1)[1]) for path in self.fetched()}, in_season)

    def test_without_the_server_almost_nothing_is_read(self):
        closed = collector.Server("http://127.0.0.1:9", self.key)        # nothing listens here
        self.run_collector(server=closed)
        self.assertEqual(len(history(self.fake.requests)), 1)             # one look at my own match list
        self.assertEqual(self.fetched(), [])
        self.run_collector(server=self.server())                          # the server is back: all is collected
        self.assertEqual(self.server_ids(), self.fake.arena_ids())

    def test_wrong_key_stops_the_collector_before_it_reads_anything(self):
        with self.assertRaises(collector.Fatal):
            self.run_collector(server=self.server("as_wrong"))
        self.assertEqual(history(self.fake.requests), [])

    def test_server_can_switch_collection_off_and_on(self):
        self.admin("policy", "--off")
        start = self.clock.now()
        self.clock.at(start + 1500, lambda: self.admin("policy", "--on"))
        made = self.run_collector(minutes=90, server=self.server())
        times = [when - start for _, _, when in history(self.fake.requests)]
        self.assertTrue(times)
        self.assertGreater(min(times), 1500)
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        self.assertIn("switched collection off", self.output.getvalue())
        self.assertTrue(made.enabled)

    def test_switching_off_reaches_a_collector_that_is_busy_failing(self):
        self.fake.fail = lambda path: 500 if "/v1/games/" in path else None
        start = self.clock.now()
        self.clock.at(start + 60, lambda: self.admin("policy", "--off"))
        self.run_collector(minutes=8 * 60, server=self.server())
        times = [when - start for _, _, when in history(self.fake.requests)]
        self.assertTrue(times)
        self.assertLessEqual(max(times), 60 + collector.POLICY_SECONDS + 30)

    def test_server_can_slow_collectors_down(self):
        self.admin("policy", "--delay", "6", "--message", "going gently")
        self.run_collector(minutes=20, server=self.server())
        times = [when for _, _, when in history(self.fake.requests)]
        self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), 6 * 0.8 - 0.001)
        self.assertIn("Message from ArenaSweats: going gently", self.output.getvalue())

    def test_server_cannot_speed_collectors_up(self):
        self.admin("policy", "--delay", "0")
        self.run_collector(minutes=20, server=self.server())
        times = [when for _, _, when in history(self.fake.requests)]
        self.assertGreater(len(times), 50)
        self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), 2.0 * 0.8 - 0.001)

    def test_refused_matches_are_kept_not_deleted(self):
        unlucky = sorted(self.fake.arena_ids())[:3]
        original = ingest.validate_game
        ingest.validate_game = lambda game, now: "refused for the test" if game.get("gameId") in unlucky else original(game, now)
        self.addCleanup(setattr, ingest, "validate_game", original)
        made = self.run_collector(server=self.server())
        self.assertEqual(made.store.count(collector.REFUSED), 3)
        self.assertEqual({game["gameId"] for game in made.store.stored_games()}, set(unlucky))
        self.assertIn("3 refused by ArenaSweats", self.output.getvalue())
        ingest.validate_game = original                                   # the server is fixed ...
        made = self.run_collector(minutes=5, server=self.server())
        self.assertEqual(self.server_ids(), self.fake.arena_ids())        # ... and the next run sends them
        self.assertEqual(made.store.count(collector.REFUSED), 0)

    def test_daily_cap_keeps_matches_waiting(self):
        original, ingest.GAMES_PER_DAY = ingest.GAMES_PER_DAY, 25
        self.addCleanup(setattr, ingest, "GAMES_PER_DAY", original)
        made = self.run_collector(server=self.server())
        waiting = made.store.count(collector.PENDING)
        self.assertGreater(waiting, 0)
        self.assertEqual(len(self.server_ids()) + waiting, len(set(self.fetched())))
        self.assertEqual(len(list(made.store.stored_games())), waiting)   # every waiting record is still here

    def test_upload_address_must_be_https(self):
        for url in ("http://example.com", "ftp://example.com", "http://127.0.0.1.evil.com"):
            with self.assertRaises(collector.Fatal):
                collector.Server(url, "k")
        collector.Server("https://arenasweats.lol/collector", "k")
        self.assertIsNone(collector.Server("https://arenasweats.lol/collector", "").key)    # it signs up instead


class DirectWithServer(WithServer):
    """Fast mode's test of the game's match-history server, with the real collector, endpoint and fake League client.
    Here it runs on the spot (collector.in_background), and FakeSgp stands in for the table's host for WT1."""

    def setUp(self):
        super().setUp()
        self.sgp = FakeSgp(self.fake)
        self.addCleanup(self.sgp.close)
        for name, value in (("Sgp", PlainSgp), ("SGP_HOSTS", {"WT1": "127.0.0.1"}), ("SGP_PORT", self.sgp.port),
                            ("SGP_GAP", 0.0), ("BRAVERY_READS", 1), ("in_background", lambda work: work())):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        self.fake.edges = {"league_edge": "https://127.0.0.1:%d" % self.sgp.port}
        self.sent = []                  # every request to ArenaSweats: (address, headers, body)
        original = collector.request_url

        def record(url, data=None, headers=None, *args, **kwargs):
            self.sent.append((url, json.dumps(headers), gzip.decompress(data) if data else b""))
            return original(url, data, headers, *args, **kwargs)
        self.addCleanup(setattr, collector, "request_url", original)
        collector.request_url = record

    def test_fast_mode_tests_it_once_a_run_and_no_login_reaches_arenasweats(self):
        # Why: the login token is the volunteer's account; it may go to the game's own server and nowhere else.
        made = self.run_collector(minutes=10, server=self.server(), fast=True)
        self.assertTrue(self.server_ids())                      # collecting went on as before
        (report,) = [json.loads(row[0]) for row in self.db.execute("SELECT report FROM direct_tests")]
        self.assertTrue(1 <= len(report["requests"]) <= collector.PROBE_REQUESTS)
        self.assertEqual(report["platform"], "WT1")
        self.assertEqual([entry["status"] for entry in report["requests"]], [200] * len(report["requests"]))
        self.assertEqual(report["other_privacy"], "PUBLIC")
        self.assertIn("other_arena", [entry["request"] for entry in report["requests"]])   # a list it was handed
        self.assertIn("Fast mode tested the game's match-history server", self.output.getvalue())
        self.assertIn("WT1 (1 tests in 7 days)", self.admin("direct"))
        for secret in (self.fake.access_token, "entitlements-" + self.fake.token, self.fake.token):
            for url, headers, body in self.sent:
                self.assertNotIn(secret, url + headers)
                self.assertNotIn(secret.encode(), body)
            self.assertNotIn(secret, self.output.getvalue())
            for name in os.listdir(self.data_dir):
                with open(os.path.join(self.data_dir, name), "rb") as handle:
                    self.assertNotIn(secret.encode(), handle.read(), name)
        stored = json.dumps(report)
        for puuid in self.fake.players:
            self.assertNotIn(puuid, stored)
        self.assertGreater(made.probe_at, float("-inf"))

    def test_never_when_switched_off_tested_only_in_fast_mode_and_an_older_endpoint_changes_nothing(self):
        self.admin("policy", "--direct", "off")
        self.run_collector(minutes=10, server=self.server())
        self.run_collector(minutes=10, server=self.server(), fast=True)
        self.assertEqual(self.sgp.requests, [])
        self.admin("policy", "--direct", "on")
        self.run_collector(minutes=10, server=self.server())             # normal mode never tests the server
        self.assertFalse([path for path, _ in self.sgp.requests if "&count=20" in path])
        self.sgp.requests.clear()
        handed = ingest.app.view_functions["direct"]            # an endpoint before 0.3.14 has no /v1/direct
        self.addCleanup(ingest.app.view_functions.__setitem__, "direct", handed)
        ingest.app.view_functions["direct"] = lambda: ingest.fail(404, "not found")
        self.data_dir = os.path.join(self.tmp.name, "data-again")
        os.makedirs(self.data_dir)
        self.run_collector(minutes=15, server=self.server(), fast=True)     # (no list handed out: it waits 10 minutes
        self.assertEqual(len(self.sgp.requests), 2)                         # for one, then asks about this account only)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM direct_tests").fetchone()[0], 0)
        self.assertNotIn("Unexpected error", self.output.getvalue())       # and it went on as before
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen").fetchone()[0], "collecting_fast")


    def asked_for(self):
        """The players whose matches were asked of the match-history server, and of those the ones read as a list
        (pages of 50 Arena matches, as DirectRead asks; fast mode's test asks so once, for one player)."""
        pages = [path for path, _ in self.sgp.requests if "/player/" in path]      # (not the matches asked for by id)
        players = [path.split("/player/")[1].split("/")[0] for path in pages]
        listed = [puuid for path, puuid in zip(pages, players) if "&count=50&tag=q_1750" in path]
        return set(players), listed

    def client_lists(self):
        return [path for _, path, _ in self.fake.requests if "/matches?" in path]

    def test_fast_mode_reads_lists_and_matches_there_but_never_a_hidden_history(self):
        # Why: reading a hidden match history is what Tencent warned tools against; doing it could cost volunteers their
        # accounts, and nothing else would show that it happens. And every match the League client gives fills its memory
        # on China's servers until it crashes.
        hidden = set(self.fake.players[1:6])
        self.fake.hidden.update(hidden)
        for _ in range(8):                                  # Arena Bravery (Wednesdays) is a list of its own there
            self.fake.add_game("CHERRY", 1740, self.fake.random.sample(self.fake.players, 16))
        made = self.run_collector(minutes=30, server=self.server(), fast=True)
        asked, listed = self.asked_for()
        self.assertFalse(asked & hidden)
        bravery = [path for path, _ in self.sgp.requests if "&tag=q_1740" in path]
        self.assertEqual(len(bravery), len(listed) - 1)     # one for each list read (not fast mode's test)
        self.assertGreater(len(set(listed)), 10)
        self.assertEqual(len(self.client_lists()), 1)      # the client listed only its own account (to learn its server)
        self.assertEqual(self.server_ids(), self.fake.arena_ids())     # (the hidden players' matches are in others' lists)
        self.assertEqual(self.fetched(), [])                # every match came from the match-history server, none from League
        self.assertEqual(self.sgp.by_id, len(self.fake.arena_ids()))
        later = ingest.clock() + ingest.HIDDEN_SECONDS - 3600       # a hidden list goes to nobody for a week
        reported = self.db.execute("SELECT puuid, due_at FROM players WHERE fails > 0").fetchall()
        self.assertTrue(reported)
        self.assertEqual({puuid for puuid, due in reported if due > later}, {puuid for puuid, _ in reported} & hidden)
        self.assertIn("Match lists and matches now come from the game's own match-history server", self.output.getvalue())
        for puuid in hidden:                                # each hidden list counted as a failed read, and nothing more
            if self.db.execute("SELECT 1 FROM players WHERE puuid = ?", (puuid,)).fetchone():
                self.assertEqual(self.db.execute("SELECT checked_at FROM players WHERE puuid = ?", (puuid,)).fetchone(),
                                 (0,))
        backs = self.db.execute("SELECT back, deep, COUNT(*) FROM players WHERE checked_at > 0 GROUP BY 1, 2").fetchall()
        self.assertEqual([(back, deep) for back, deep, _ in backs], [(1, 0)])   # each read back to the season's start
        self.assertTrue(made.direct_on)
        pace = json.loads(self.db.execute("SELECT report FROM contributor_pace ORDER BY rowid DESC LIMIT 1").fetchone()[0])
        self.assertEqual(pace["direct"][0], 1)
        self.assertGreaterEqual(sum(json.loads(row[0]).get("direct_matches", 0) for row in self.db.execute(
            "SELECT report FROM contributor_pace")), 1)

    def test_normal_mode_reads_lists_and_matches_there_too(self):
        # Why: at the normal pace through the client, League grew to 17-55 GB on China's servers (0.3.16).
        made = self.run_collector(minutes=30, server=self.server())
        self.assertFalse(made.fast_on)
        self.assertTrue(made.direct_on)
        self.assertEqual(len(self.client_lists()), 1)      # the client listed only its own account (to learn its server)
        self.assertEqual(self.fetched(), [])                # and fetched no match: all came from the match-history server
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        self.assertFalse([path for path, _ in self.sgp.requests if "startIndex=0&count=20" in path])   # (no fast test)
        self.assertIn("Match lists and matches now come from the game's own match-history server", self.output.getvalue())

    def test_normal_pace_for_5_minutes_when_it_does_not_say_whose_history_is_hidden(self):
        # A fast-pace fallback through the client grew League by 8-13 GB on China's servers (0.3.16).
        self.fake.privacy = False
        made = self.run_collector(minutes=12, server=self.server(), fast=True)
        self.assertEqual(self.asked_for()[0], {self.fake.me})       # (fast mode's test asks about this account only)
        self.assertGreater(len(self.client_lists()), 5)
        self.assertIn("(unknown), so for 5 minutes the collector reads through the League client, at the normal pace",
                      self.output.getvalue())
        times = [at for _, path, at in self.fake.requests                 # (not this account's own, at the start)
                 if ("/matches?" in path and self.fake.me not in path) or "/v1/games/" in path]
        self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), collector.MIN_DELAY)
        self.assertTrue(made.direct_on)     # and 5 minutes later, fast mode again (here with no lists left by then)

    def test_normal_pace_for_an_hour_when_the_server_says_too_many_requests(self):
        self.sgp.fail = lambda path: (429, {"status": {"message": "Too Many Requests"}}) if "count=50" in path else None
        made = self.run_collector(minutes=10, server=self.server(), fast=True)
        self.assertEqual(len(self.asked_for()[1]), 2)       # fast mode's test, then one list: both refused
        self.assertGreater(len(self.client_lists()), 5)
        self.assertIn("(refused), so for 60 minutes the collector reads through the League client, at the normal pace",
                      self.output.getvalue())
        self.assertNotIn("Unexpected error", self.output.getvalue())
        self.assertFalse(made.direct_on)
        self.assertEqual(self.server_ids(), self.fake.arena_ids())


class Reaching(WithServer):
    """When ArenaSweats cannot be reached, the collector gets round what it can and says why."""

    def setUp(self):
        super().setUp()
        self.addCleanup(setattr, collector, "_way", collector._way)
        self.addCleanup(setattr, collector, "save_config", collector.save_config)
        collector.save_config = lambda **values: None

    def dead_proxy(self):
        """Windows' settings name a proxy that is not running (nothing listens on port 9)."""
        self.addCleanup(setattr, collector, "system_proxy", collector.system_proxy)
        collector.system_proxy = lambda url: "http://user:secret@127.0.0.1:9"
        collector._way = "proxy"
        patch = unittest.mock.patch.object(urllib.request, "proxy_bypass", lambda host: False)   # even for 127.0.0.1
        patch.start()
        self.addCleanup(patch.stop)

    def windows_store(self, load):
        """Stand in for Windows' certificate store: `load` runs where the collector reads it."""
        patch = unittest.mock.patch.object(ssl.SSLContext, "load_default_certs", load)
        patch.start()
        self.addCleanup(patch.stop)
        self.addCleanup(setattr, collector, "_https", None)
        collector._https = None

    def assert_checks_certificates(self, context):
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)

    def test_every_root_our_certificates_can_lead_to_is_carried_and_trusted_when_windows_has_none(self):
        found = {hashlib.sha256(ssl.PEM_cert_to_DER_cert("-----BEGIN" + block)).hexdigest()
                 for block in collector.EXTRA_ROOTS.split("-----BEGIN")[1:]}
        self.assertEqual(found, set(collector.EXTRA_ROOT_NAMES))
        self.windows_store(lambda context, purpose=None: None)         # a store with nothing in it
        context = collector.https_context()
        trusted = {dict(item[0] for item in cert["subject"])["commonName"]: cert for cert in context.get_ca_certs()}
        self.assertEqual(set(trusted), {"ISRG Root X1", "ISRG Root X2", "Root YE", "Root YR",    # Let's Encrypt's
                                        "GTS Root R1", "GTS Root R4"})                          # Google's
        for name, cert in trusted.items():                                # none runs out for years yet
            self.assertGreater(ssl.cert_time_to_seconds(cert["notAfter"]), time.time() + 8 * 365 * 86400, name)
        self.assert_checks_certificates(context)

    def test_a_windows_store_that_cannot_be_read_leaves_the_carried_roots_and_the_checking(self):
        def broken(context, purpose=None):
            raise OSError(1450, "Insufficient system resources exist to complete the requested service")
        self.windows_store(broken)
        with self.assertLogs("collector", "WARNING") as logged:
            context = collector.https_context()
        self.assertEqual(len(context.get_ca_certs()), len(collector.EXTRA_ROOT_NAMES))
        self.assert_checks_certificates(context)
        self.assertIn("using only the carried ones", "\n".join(logged.output))

    def test_odd_certificates_in_windows_store_go_to_the_log_not_the_screen(self):
        def odd(context, purpose=None):
            warnings.warn("Bad certificate in Windows certificate store: nested asn1 error")
        self.windows_store(odd)
        with contextlib.redirect_stderr(io.StringIO()) as screen, self.assertLogs("collector", "INFO") as logged:
            context = collector.https_context()
        self.assertEqual(screen.getvalue(), "")
        self.assertIn("Bad certificate in Windows certificate store", "\n".join(logged.output))
        self.assertEqual(len(context.get_ca_certs()), len(collector.EXTRA_ROOT_NAMES))

    def test_every_request_to_arenasweats_is_checked_with_the_carried_roots(self):
        used, opened = [], http.client.HTTPSConnection.__init__

        def watched(connection, *args, context=None, **kwargs):
            used.append(context)
            opened(connection, *args, context=context, **kwargs)

        for patch in (unittest.mock.patch.object(http.client.HTTPSConnection, "__init__", watched),
                      unittest.mock.patch.object(ssl, "create_default_context", side_effect=AssertionError("default")),
                      unittest.mock.patch.object(ssl, "_create_default_https_context",
                                                 side_effect=AssertionError("default"))):
            patch.start()
            self.addCleanup(patch.stop)
        nobody = socket.create_server(("127.0.0.1", 0))         # an address where nothing answers
        url = "https://127.0.0.1:%d" % nobody.getsockname()[1]
        nobody.close()
        self.assertEqual(collector.Server(url, None).call("POST", "/v1/register", {"version": "0"})[0], 0)
        with self.assertRaises(collector.NoAnswer):
            collector.latest_release(url)                       # the update check
        with self.assertRaises(collector.NoAnswer):              # the download of an update
            collector.install_update({"url": url + "/download/ArenaSweatsCollector.exe", "sha256": "0" * 64},
                                     os.path.join(self.tmp.name, "ArenaSweatsCollector.exe"))
        self.assertEqual(len(used), 3)
        self.assertTrue(all(context is collector.https_context() for context in used))
        self.assert_checks_certificates(collector.https_context())
        with open(collector.__file__, encoding="utf-8") as handle:
            source = handle.read()
        for unchecked in ("urlopen(", "create_default_context(", "_create_unverified_context"):
            self.assertNotIn(unchecked, source)

    def make_certificates(self):
        """A root of our own and a certificate for 127.0.0.1 from it, made with the openssl program.
        Returns the paths of (root, certificate, key)."""
        path = lambda name: os.path.join(self.tmp.name, name)
        with open(path("leaf.ext"), "w") as handle:
            handle.write("basicConstraints=CA:FALSE\nsubjectAltName=IP:127.0.0.1\n")
        for step in (["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path("root.key"), "-out", path("root.pem"),
                      "-days", "2", "-subj", "/CN=Test Root", "-addext", "basicConstraints=critical,CA:TRUE",
                      "-addext", "keyUsage=critical,keyCertSign,cRLSign"],
                     ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", path("leaf.key"), "-out", path("leaf.csr"),
                      "-subj", "/CN=127.0.0.1"],
                     ["x509", "-req", "-in", path("leaf.csr"), "-CA", path("root.pem"), "-CAkey", path("root.key"),
                      "-CAcreateserial", "-out", path("leaf.pem"), "-days", "2", "-extfile", path("leaf.ext")]):
            if subprocess.run(["openssl"] + step, capture_output=True).returncode:
                self.skipTest("openssl could not make the certificates here")
        return path("root.pem"), path("leaf.pem"), path("leaf.key")

    @unittest.skipUnless(shutil.which("openssl"), "needs the openssl program to make certificates")
    def test_a_certificate_leading_to_a_carried_root_works_for_sign_up_uploads_and_updates_without_windows(self):
        root, cert, key = self.make_certificates()
        with open(root, encoding="ascii") as handle:
            self.addCleanup(setattr, collector, "EXTRA_ROOTS", collector.EXTRA_ROOTS)
            collector.EXTRA_ROOTS = handle.read()
        self.windows_store(lambda context, purpose=None: None)         # Windows holds none of it
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        https = make_server("127.0.0.1", 0, ingest.app, threaded=True, ssl_context=tls)
        threading.Thread(target=https.serve_forever, daemon=True).start()
        self.addCleanup(https.shutdown)
        url = "https://127.0.0.1:%d" % https.server_port
        self.run_collector(minutes=30, server=collector.Server(url, None))
        self.assertIn("Signed up with ArenaSweats.", self.output.getvalue())
        self.assertTrue(self.server_ids())
        downloads = os.path.join(self.tmp.name, "downloads")
        os.makedirs(downloads)
        self.addCleanup(os.environ.pop, "COLLECTOR_DOWNLOADS", None)
        os.environ["COLLECTOR_DOWNLOADS"] = downloads
        with open(os.path.join(downloads, ingest.PROGRAM), "wb") as handle:
            handle.write(b"new program")
        with open(os.path.join(downloads, "latest.json"), "w") as handle:
            json.dump({"version": "99.0.0", "sha256": hashlib.sha256(b"new program").hexdigest()}, handle)
        release = collector.latest_release(url)
        self.assertEqual(release["version"], "99.0.0")
        program = os.path.join(self.tmp.name, "program", "ArenaSweatsCollector.exe")
        os.makedirs(os.path.dirname(program))
        with open(program, "wb") as handle:
            handle.write(b"old program")
        collector.install_update(release, program)
        with open(program, "rb") as handle:
            self.assertEqual(handle.read(), b"new program")

    @unittest.skipUnless(shutil.which("openssl"), "needs the openssl program to make a certificate")
    def test_an_untrusted_certificate_is_named_as_the_reason(self):
        cert, key = os.path.join(self.tmp.name, "cert.pem"), os.path.join(self.tmp.name, "key.pem")
        made = subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key,
                               "-out", cert, "-days", "2", "-subj", "/CN=127.0.0.1"], capture_output=True)
        if made.returncode:
            self.skipTest("openssl could not make a certificate here")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        listener = context.wrap_socket(socket.create_server(("127.0.0.1", 0)), server_side=True)
        self.addCleanup(listener.close)

        def serve():
            while listener.fileno() != -1:          # until it is closed at the end of the test
                try:
                    listener.accept()[0].close()
                except OSError:
                    pass                # the collector refused the certificate, as it should

        threading.Thread(target=serve, daemon=True).start()
        server = collector.Server("https://127.0.0.1:%d" % listener.getsockname()[1], None)
        with self.assertLogs("collector", "WARNING") as logged:
            self.run_collector(minutes=3, server=server)
        output = self.output.getvalue()
        self.assertIn("Cannot reach ArenaSweats yet: certificate check failed. Trying again in 1 min.", output)
        self.assertIn("暂时连不上 ArenaSweats：证书验证失败。1 分钟后重试。", output)
        self.assertIn(os.path.join(self.data_dir, "collector.log"), output)
        self.assertEqual(output.count("Cannot reach"), 1)            # said once, not every minute
        self.assertIn("SSLCertVerificationError", "\n".join(logged.output))

    def test_a_proxy_that_is_not_running_is_gone_round(self):
        self.dead_proxy()
        with self.assertLogs("collector", "INFO") as logged:
            self.run_collector(minutes=30, server=collector.Server(self.url, None))
        self.assertIn("Signed up with ArenaSweats.", self.output.getvalue())
        self.assertTrue(self.server_ids())
        self.assertEqual(collector._way, "direct")                  # tried directly first from then on
        log_text = "\n".join(logged.output)
        self.assertIn("answered directly after: proxy 127.0.0.1:9: ConnectionRefusedError", log_text)
        self.assertNotIn("secret", log_text)

    def test_when_no_way_answers_each_ways_problem_is_named(self):
        self.dead_proxy()
        self.run_collector(minutes=3, server=collector.Server("http://127.0.0.1:9", None))
        output = self.output.getvalue()
        self.assertIn("Cannot reach ArenaSweats yet: proxy 127.0.0.1:9: connection refused; "
                      "direct: connection refused.", output)
        self.assertIn("代理 127.0.0.1:9：连接被拒绝；直连：连接被拒绝。", output)
        self.assertNotIn("secret", output)

    def test_a_busy_server_is_named_and_its_wait_is_kept(self):
        self.addCleanup(setattr, ingest, "SIGNUPS_PER_ADDRESS", ingest.SIGNUPS_PER_ADDRESS)
        ingest.SIGNUPS_PER_ADDRESS = 0
        asked = []
        original = collector.Server.call
        def call(server, method, path, payload=None):
            asked.append(path)
            return original(server, method, path, payload)
        self.addCleanup(setattr, collector.Server, "call", original)
        collector.Server.call = call
        self.run_collector(minutes=90, server=collector.Server(self.url, None))
        output = self.output.getvalue()
        self.assertIn("Cannot reach ArenaSweats yet: ArenaSweats is busy, status 429. Trying again in 60 min.", output)
        self.assertIn("ArenaSweats 繁忙，状态码 429。60 分钟后重试。", output)
        self.assertEqual(asked, ["/v1/register"] * 2)              # at the start and an hour later, as asked

    def test_each_kind_of_problem_has_its_own_words(self):
        expired = ssl.SSLCertVerificationError(1, "certificate verify failed")
        expired.verify_code, expired.verify_message = 10, "certificate has expired"
        cases = [
            (urllib.error.URLError(expired), "check this PC's date and time", "请检查电脑的日期和时间"),
            (urllib.error.URLError(TimeoutError("timed out")), "timed out", "超时"),
            (TimeoutError("The read operation timed out"), "timed out", "超时"),
            (urllib.error.URLError(socket.gaierror(11001, "getaddrinfo failed")), "DNS", "DNS"),
            (urllib.error.URLError(ConnectionResetError(10054, "reset by peer")), "cut off", "中断"),
            (urllib.error.URLError(ssl.SSLEOFError(8, "EOF occurred in violation of protocol")), "TLS", "TLS"),
            (urllib.error.URLError(OSError("Tunnel connection failed: 502 Bad Gateway")), "proxy", "代理"),
            (urllib.error.URLError(OSError(10051, "network is unreachable")), "no network", "网络不通"),
        ]
        for error, english, chinese in cases:
            words = collector.why_unreachable(0, [("direct", error, 1.0)])
            self.assertIn(english, words[0], error)
            self.assertIn(chinese, words[1], error)
        self.assertEqual(collector.why_unreachable(502)[0], "ArenaSweats server error, status 502")
        self.assertEqual(collector.why_unreachable(404)[1], "ArenaSweats 返回状态码 404")

    def test_an_update_check_that_gets_no_answer_is_noted_for_the_log(self):
        self.assertFalse(collector.offer_update("http://127.0.0.1:9"))
        self.assertIn("update check got no answer: direct: ConnectionRefusedError", collector.early_notes[-1])


class FastWithServer(WithServer):
    """Fast mode with the real ingest application: ArenaSweats still has the last word."""

    def setUp(self):
        super().setUp()
        self.fake.close()
        # Enough to keep it reading for a while: a list is read once, one page, so that takes many players.
        self.fake = FakeClient(players=1500, arena=1500, other=0, clock=self.clock)
        self.fake.write_lockfile(self.league_dir)

    def gaps(self, start=0.0):
        """(when, gap to the next one) for every match-history request, `when` counted from `start`."""
        times = [when - start for _, _, when in history(self.fake.requests)]
        return [(a, b - a) for a, b in zip(times, times[1:])]

    @staticmethod
    def median(values):
        return sorted(values)[len(values) // 2]

    def test_fast_mode_is_reported_so_we_can_see_who_uses_it(self):
        self.run_collector(minutes=5, server=self.server(), fast=True)
        self.assertTrue(self.server_ids())
        self.assertLess(self.median([gap for _, gap in self.gaps()]), 0.5)
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen").fetchone()[0], "collecting_fast")
        self.assertEqual(ingest.relay_status(self.db, ingest.clock())["installs_seen"]["last_hour"],
                         {"collecting_fast": 1})
        self.assertIn("collecting_fast", self.admin("keys"))

    def test_the_server_can_switch_fast_mode_off_for_everyone(self):
        start = self.clock.now()
        self.clock.at(start + 300, lambda: self.admin("policy", "--fast", "off"))
        self.clock.at(start + 900, lambda: self.admin("policy", "--fast", "on"))
        self.run_collector(minutes=20, server=self.server(), fast=True)
        gaps = self.gaps(start)
        before = [gap for at, gap in gaps if at < 300]
        off = [gap for at, gap in gaps if 300 + 90 < at < 900]           # its next answer from ArenaSweats says so
        again = [gap for at, gap in gaps if at > 900 + 90]
        self.assertTrue(before and off and again)
        self.assertLess(self.median(before), 0.5)
        self.assertGreaterEqual(min(off), 2.0 * 0.8 - 0.001)             # the normal pace
        self.assertLess(self.median(again), 0.5)
        self.assertIn("ArenaSweats has switched fast mode off for now", self.output.getvalue())
        self.assertIn("ArenaSweats has switched fast mode back on", self.output.getvalue())

    def test_the_server_can_cap_fast_modes_speed(self):
        start = self.clock.now()
        self.clock.at(start + 300, lambda: self.admin("policy", "--fast-delay", "1.5"))
        self.clock.at(start + 900, lambda: self.admin("policy", "--fast-delay", "0"))    # cannot go under the floor
        self.run_collector(minutes=20, server=self.server(), fast=True)
        gaps = self.gaps(start)
        before = [gap for at, gap in gaps if at < 300]
        capped = [gap for at, gap in gaps if 300 + 90 < at < 900]         # its next answer from ArenaSweats says so
        again = [gap for at, gap in gaps if at > 900 + 90]
        self.assertTrue(before and capped and again)
        self.assertLess(self.median(before), 0.5)
        self.assertGreaterEqual(min(capped), 1.5 - 0.001)
        self.assertLess(self.median(capped), 1.7)
        self.assertGreaterEqual(min(again), collector.FAST_MIN_DELAY - 0.001)
        self.assertLess(self.median(again), 0.5)

    def test_our_own_server_never_holds_back_a_fast_collector(self):
        answers, original = [], collector.Server.call

        def call(server, method, path, payload=None):
            answer = original(server, method, path, payload)
            answers.append((self.clock.now(), path, answer[0]))
            return answer
        self.addCleanup(setattr, collector.Server, "call", original)
        collector.Server.call = call
        self.run_collector(minutes=60, server=self.server(), fast=True)
        self.assertGreater(len(self.server_ids()), 500)
        self.assertEqual({status for _, _, status in answers}, {200})
        times = [when for when, _, _ in answers]
        busiest = max(sum(1 for other in times if when <= other < when + 60) for when in times)
        self.assertLess(busiest, ingest.REQUESTS_PER_MINUTE * 2 / 3)          # 23 when this was written

    def test_the_server_can_still_slow_it_down_or_stop_it(self):
        self.admin("policy", "--delay", "6")
        self.run_collector(minutes=10, server=self.server(), fast=True)
        self.assertGreaterEqual(min(gap for _, gap in self.gaps()), 6.0 / collector.FAST_FACTOR * 0.8 - 0.001)
        self.admin("policy", "--off")
        before = len(self.fake.requests)
        self.run_collector(minutes=30, server=self.server(), fast=True, hours_later=7)
        self.assertEqual(history(self.fake.requests[before:]), [])


class SlowAnswers(WithServer):
    """The fake client's answers take pretend time here (PretendFlights), so requests can be on their way together."""

    def world(self, **players_and_matches):
        self.fake.close()
        self.fake = FakeClient(clock=self.clock, **players_and_matches)
        self.fake.write_lockfile(self.league_dir)

    def collector(self, *args, **kwargs):
        made = super().collector(*args, **kwargs)
        made.flights = self.flights = PretendFlights(self.clock, self.fake)
        return made

    def starts(self, since=0.0):
        """When each match-history request was sent, in seconds from `since`, with its address."""
        return [(when - since, path) for _, path, when in history(self.fake.requests) if when >= since]

    def gaps(self, since=0.0):
        times = [when for when, _ in self.starts(since)]
        return [b - a for a, b in zip(times, times[1:])]


class SeveralAtOnce(SlowAnswers):
    """Fast mode sends the next request before the last one is answered. A list takes 1.5 s here, about what
    Chinese clients were measured to take for 20 matches; a match 0.5 s, longer than theirs, so that every answer
    keeps the next request waiting whatever the mix of lists and matches."""

    def setUp(self):
        super().setUp()
        # Every list is short here, and there is enough to read for 40 minutes at fast mode's full pace.
        self.world(players=3000, arena=3000, other=0)
        self.blocks = 100
        self.fake.delay = lambda path: 0.5 if "/games/" in path else 1.5

    def test_the_normal_pace_still_sends_one_request_at_a_time(self):
        # Every volunteer was promised one gentle request at a time; a slip here would break that for all of them.
        made = self.run_collector(minutes=20, server=self.server())
        self.assertEqual((self.flights.most, self.flights.together, made.flight_limit), (1, 0, 1))
        flown = self.flights.flown
        self.assertGreater(len(flown), 150)
        for (_, answered, _), (sent, _, _) in zip(flown, flown[1:]):     # the gap still runs from the answer
            self.assertGreaterEqual(sent - answered, 2.0 * 0.8 - 0.001)
        self.assertTrue(self.server_ids())

    def test_fast_mode_overlaps_requests_within_its_ceiling_and_its_pace(self):
        # Fast mode's two hard limits protect the volunteer's account: never more at once, never closer together.
        start = self.clock.now()
        early = []
        self.clock.at(start + 5, lambda: early.append(self.flights.most))
        made = self.run_collector(minutes=15, server=self.server(), fast=True)
        self.assertEqual(early, [1])                                     # it starts with one at a time
        self.assertEqual(self.flights.most, collector.FAST_MAX_FLIGHT)   # and works up to the ceiling, not beyond
        self.assertEqual(made.flight, collector.FAST_MAX_FLIGHT)
        for kind in ("list", "match"):      # how long each kind of request takes alone was measured first
            self.assertGreaterEqual(len(made.alone[kind]), collector.FLIGHT_ALONE)
        self.assertGreaterEqual(min(self.gaps()), collector.FAST_MIN_DELAY - 0.001)
        late = self.gaps(start + 600)
        self.assertLess(sorted(late)[len(late) // 2], 0.5)               # a request every 0.4 s, whatever answers take
        self.assertEqual(made.stats["failed"], 0)
        fetched = self.fetched()
        self.assertEqual(len(fetched), len(set(fetched)))                # still nothing fetched twice

    def test_fewer_at_once_when_the_client_answers_slower_for_it(self):
        # Sending several at once to a client that cannot take it only loads Tencent's servers: it must back down by itself.
        free = [0.0]

        def one_after_the_other(path):          # the client works on one request at a time: the others wait
            begins = max(self.clock.now(), free[0])
            free[0] = begins + 1.5
            return free[0] - self.clock.now()
        self.fake.delay = one_after_the_other
        with self.assertLogs(collector.log, "INFO") as logs:
            made = self.run_collector(minutes=60, server=self.server(), fast=True)
        self.assertLessEqual(self.flights.most, 2)
        self.assertEqual(made.flight, 1)
        self.assertTrue(any("with others on their way" in line and "down to 1 requests at once" in line
                            for line in logs.output))
        self.assertLess(self.flights.together, len(self.starts()) * 0.1)   # it tried more now and then, and gave up

    def test_a_failure_means_fewer_at_once_and_a_429_the_normal_pace(self):
        # A client that fails or says "too many requests" must be left alone at once, or the account is at risk.
        start = self.clock.now()
        failing = {}
        self.fake.fail = lambda path: failing.pop("status", None) if "match-history" in path else None
        for when, status in ((250, 500), (400, 500), (410, 500), (800, 429)):
            self.clock.at(start + when, lambda status=status: failing.update(status=status))
        self.clock.at(start + 830, lambda: setattr(self.flights, "most", 0))
        with self.assertLogs(collector.log, "INFO") as logs:
            made = self.run_collector(minutes=30, server=self.server(), fast=True)
        down = [line for line in logs.output if "requests failed within 100: down to" in line]
        self.assertEqual(len(down), 1)          # not for the one failure on its own, but for two close together
        self.assertIn("no more for 10m", down[0])
        self.assertEqual(made.stats["failed"], 4)
        self.assertEqual(self.output.getvalue().count("fast mode rests for an hour"), 1)
        self.assertEqual((self.flights.most, made.flight, made.flight_limit), (1, 1, 1))   # one at a time since the 429
        resting = [flight for flight in self.flights.flown if flight[0] >= start + 830]
        self.assertGreater(len(resting), 50)
        for (_, answered, _), (sent, _, _) in zip(resting, resting[1:]):     # at the normal pace
            self.assertGreaterEqual(sent - answered, 2.0 * 0.8 - 0.001)

    def test_arenasweats_can_allow_fewer_at_once_but_never_more(self):
        # ArenaSweats' setting is the brake for every collector at once; it must work, and must not work as a throttle up.
        self.admin("policy", "--fast-flight", "2")
        made = self.run_collector(minutes=10, server=self.server(), fast=True)
        self.assertEqual((self.flights.most, made.flight_limit), (2, 2))
        self.admin("policy", "--fast-flight", "50")
        made = self.run_collector(minutes=15, server=self.server(), fast=True, hours_later=1)
        self.assertEqual((self.flights.most, made.flight_limit), (collector.FAST_MAX_FLIGHT, collector.FAST_MAX_FLIGHT))
        with contextlib.redirect_stdout(io.StringIO()):
            made.apply_policy({"fast": False})
            self.assertEqual(made.flight_limit, 1)
            made.apply_policy({"fast": True})                            # switched back on: one at a time again at first
        self.assertEqual((made.fast_on, made.flight_limit), (True, 1))

    def test_a_game_starting_stops_requests_and_drops_the_ones_on_their_way(self):
        # "Never while you play" is the collector's first promise: nothing may be sent or taken in once a game is queued.
        start = self.clock.now()
        self.fake.delay = lambda path: 1.5                               # so that some are always on their way
        self.clock.at(start + 400, lambda: setattr(self.fake, "phase", "ChampSelect"))
        self.clock.at(start + 1000, lambda: setattr(self.fake, "phase", "None"))
        self.run_collector(minutes=25, server=self.server(), fast=True)
        starts = self.starts(start)
        self.assertFalse([when for when, _ in starts if 400 + 5 <= when < 1000 + collector.RESUME_GRACE - 5])
        self.assertTrue([when for when, _ in starts if when > 1000])
        paths = [path for _, path in starts]
        # The requests that were on their way when the game was noticed: dropped unanswered, and asked again afterwards.
        dropped = [path for when, path in starts if 400 - 1.5 <= when < 400 + 5 and paths.count(path) == 2]
        self.assertTrue(1 <= len(dropped) <= collector.FAST_MAX_FLIGHT, dropped)
        for path in dropped:
            self.assertGreater([when for when, other in starts if other == path][1], 1000)
            if "/games/" in path:       # and what they brought was not kept: the match arrived only after the game
                arrived = self.db.execute("SELECT received_at FROM games WHERE game_id = ?", (int(path.split("/")[-1]),))
                self.assertGreater(arrived.fetchone()[0], self.real_start + start + 1000)
        self.assertIn("Paused: you are in champion select.", self.output.getvalue())

    def test_it_tells_arenasweats_a_few_numbers_about_its_own_pace(self):
        # What leaves the volunteer's PC is a promise too: these reports may hold numbers and nothing else.
        seen, original = [], ingest.note_seen

        def record(db, contributor, now):
            seen.append(ingest.request.headers.get("X-Collector-Pace"))
            return original(db, contributor, now)
        ingest.note_seen = record
        self.addCleanup(setattr, ingest, "note_seen", original)
        self.run_collector(minutes=11, server=self.server(), fast=True)
        reports = [json.loads(text) for text in seen if text]
        self.assertEqual(len(reports), 2)                                # one every 5 minutes, each sent once
        self.assertEqual([json.loads(row[0]) for row in self.db.execute(
            "SELECT report FROM contributor_pace ORDER BY at")], reports)    # and ArenaSweats kept them as sent
        for report in reports:
            self.assertEqual(sorted(report), sorted(["seconds", "requests", "failed", "refused", "lists", "match",
                                                     "calls", "paused", "rested", "idle", "expired", "fast", "flight",
                                                     "most", "off", "nomem", "direct", "direct_matches"]))
            self.assertEqual(report["direct"], [0] * 9)                 # (no match lists from the match-history server)
            for name, value in report.items():
                numbers = [value] if name not in ("lists", "match", "calls", "off", "nomem", "direct") else value
                for number in [n for row in numbers for n in row] if name == "lists" else numbers:
                    self.assertIs(type(number), int, name)
            self.assertTrue(295 <= report["seconds"] <= 310)
            self.assertGreater(report["requests"], 300)
            # lists asked for as blocks of 100: [100, how many, the middle time and a slow one in ms, the matches
            # they listed (about 16 each in this world), how many more came from the client's saved copy]
            (block,) = [row for row in report["lists"] if row[0] == 100]
            self.assertEqual(block[2:4], [1500, 1500])
            self.assertTrue(10 * block[1] < block[4] < 25 * block[1], block)
            self.assertEqual(report["match"][1:], [500, 500])
            self.assertTrue(1 <= report["most"] <= report["flight"] <= collector.FAST_MAX_FLIGHT, report)
        self.assertEqual(reports[0]["lists"][-1][5], 1)                   # my own list: saved by the first look at it
        self.assertGreater(reports[1]["flight"], 1)

    def test_it_tells_arenasweats_about_memory(self):
        # Why: these reports are to settle what uses up the memory on volunteers' PCs: wrong or missing, they mislead.
        started = self.real_start + self.clock.now() - 3600
        table = {pid: collector.Running(pid, name, started, 0, megabytes << 20, 0) for pid, name, megabytes in (
            (os.getpid(), "collector.exe", 45), (4141, "LeagueClient.exe", 2310), (4242, "LeagueClientUx.exe", 300),
            (4243, "LeagueClientUxRender.exe", 512))}
        left = iter([5 << 30, 3500 << 20])                                # (never so little that match lists stop)
        for name, value in (("process_table", lambda: table),
                            ("pc_memory", lambda: (88, 16300 << 20, 18900 << 20, next(left, 4 << 30)))):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        made = self.run_collector(minutes=11, server=self.server())
        first, second = [json.loads(row[0]) for row in self.db.execute("SELECT report FROM contributor_pace ORDER BY at")]
        self.assertEqual((first["memory"], first["nomem"]), ([45, 2310, 812], [0, 0]))
        self.assertEqual((first["peak"], first["ended"], first["cpu"][1]), ([45, 2310], [0] * 6, 0))
        self.assertTrue(0 < first["new"] < second["new"] <= second["client"][2], (first, second))
        self.assertEqual(first["pc"], [88, 16300, 18900, 3500])                 # the least left since the last report
        self.assertEqual(second["pc"], [88, 16300, 18900, 4096])
        self.assertEqual((first["off"], second["off"]), ([0, 0], [0, 0]))
        self.assertIn(first["client"][0], (64, 65))        # as it was at the last look, up to 5 seconds before
        self.assertIn(second["client"][0], (69, 70))
        for name in range(1, 4):                                                 # counted since it connected
            self.assertTrue(0 < first["client"][name] < second["client"][name], (first, second))
        self.assertLessEqual(second["client"][3], made.stats["matches"])
        self.assertLessEqual(len(json.dumps(second, separators=(",", ":"))), ingest.MAX_PACE_BYTES)

    def test_an_ending_of_the_client_is_told_while_league_stays_closed(self):
        # Why: a volunteer whose League ran out of memory may leave it closed for hours, or close the collector too;
        # told only once it collects again, the one sign of it would come late or never.
        start, asked, left = self.clock.now(), [], [9000]
        programs = {}

        def runs(pid, name, size):
            programs[pid] = collector.Running(pid, name, self.real_start + start - 3600, 0, size << 20, 0)
        runs(os.getpid(), "collector.exe", 45)
        runs(4141, "LeagueClient.exe", 2000)
        # Lists are read for over 5 minutes, then memory runs out (which stops them), and then League ends.
        self.clock.at(start + 380, lambda: (runs(4141, "LeagueClient.exe", 9480), left.append(210)))
        for name, value in (("process_table", lambda: dict(programs)),
                            ("pc_memory", lambda: (97, 16300 << 20, 18900 << 20, left[-1] << 20))):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        original = ingest.note_seen

        def record(db, contributor, now):
            asked.append((self.clock.now() - start, ingest.request.path, ingest.request.headers.get("X-Collector-Pace")))
            return original(db, contributor, now)
        ingest.note_seen = record
        self.addCleanup(setattr, ingest, "note_seen", original)

        def close():                    # the program itself is gone a few seconds after it stopped answering
            self.fake.close()
            self.clock.at(self.clock.now() + 7, lambda: programs.pop(4141))
        self.clock.at(start + 400, close)
        self.run_collector(minutes=60, server=self.server())
        closed = [request for request in asked if 420 < request[0] < 3600]      # (the end of the run hands in the rest)
        self.assertEqual({path for _, path, _ in closed}, {"/v1/policy"})               # no request is added for it:
        self.assertTrue(4 <= len(closed) <= 3600 // collector.POLICY_SECONDS, closed)   # the ones every 10 minutes
        (told,) = [(when, json.loads(pace)) for when, _, pace in closed if pace]        # take it, once, the first of them
        self.assertEqual(told[0], closed[0][0])
        self.assertLess(told[0] - 400, collector.POLICY_SECONDS + 10)
        (count, minutes, memory, left, listed, new), report = told[1]["ended"], told[1]
        self.assertEqual((count, memory, left), (1, 9480, 210))
        self.assertIn(minutes, (66, 67))
        self.assertTrue(0 < new <= listed, report)
        self.assertEqual((report["client"], report["new"], report["memory"][1]), ([0, 0, 0, 0], 0, 0))
        self.assertTrue(report["paused"] <= report["seconds"] <= 115, report)   # (since the last one, after 5 minutes)

    def test_the_longest_report_fits(self):
        # Why: the endpoint drops a report over its limit whole, without a word, and its numbers would be lost.
        made = self.collector(server=self.server())
        made.pace_lists = {1000 - number: [[99.999] * 999, 99999, 9999] for number in range(9)}
        made.pace_times = {"match": [99.999] * 9999, "call": [99.999] * 9999, "direct": [99.999] * 9999}
        made.pace.update({name: 99999 for name in ("requests", "failed", "refused", "paused", "rested", "idle",
                                                   "expired", "most", "off", "direct_read", "direct_hidden",
                                                   "direct_failed", "direct_unknown", "direct_pages")})
        made.limits_met = set(collector.MemoryLimit.CODES)
        made.pace_at -= 99999
        made.watch.memory, made.watch.client_minutes = [99999] * 3, 99999
        made.client_gave.update(lists=99999, listed=9999999, matches=999999, new=1 << collector.SEEN_BITS)
        made.watch.known, made.watch.peak, made.watch.client_cpu = {}, [99999] * 2, 999999.0
        made.watch.endings, made.watch.ending = 999, [99999, 99999, 999999, 9999999, 1 << collector.SEEN_BITS]
        made.cpu_at -= 999999
        made.watch.pc = (100, 999999 << 20, 999999 << 20, 0)
        made.watch.least_left = 999999 << 20
        self.addCleanup(collector.tables_without_memory.clear)
        collector.tables_without_memory.update(log=9999, search=9999)
        text = json.dumps(made.pace_report(), separators=(",", ":"))
        self.assertLess(len(text), ingest.MAX_PACE_BYTES)
        self.assertEqual(ingest.clean_pace(text), json.loads(text))
        most = dict({name: 10 ** 9 for name in ingest.PACE_COUNTS},      # nor can any other whose numbers it takes be
                    **{name: [10 ** 9] * length for name, length in ingest.PACE_GROUPS.items()},      # over the limit
                    lists=[[10 ** 9] * 6] * ingest.PACE_LISTS)
        text = json.dumps(most, separators=(",", ":"))
        self.assertLessEqual(len(text), ingest.MAX_PACE_BYTES)
        self.assertEqual(ingest.clean_pace(text), most)
        self.assertIsNone(ingest.clean_pace(text + " " * (ingest.MAX_PACE_BYTES + 1 - len(text))))

    def test_real_requests_overlap_in_fast_mode_only(self):
        # The other tests here use pretend time; this one proves the real threads keep the same two promises.
        ingest.clock = time.time
        self.addCleanup(setattr, collector, "FLIGHT_CLEAN", collector.FLIGHT_CLEAN)
        self.addCleanup(setattr, collector, "FLIGHT_ALONE", collector.FLIGHT_ALONE)
        collector.FLIGHT_CLEAN, collector.FLIGHT_ALONE = 3, 2             # so that a few seconds are enough
        fake = FakeClient(players=60, arena=20)                          # no pretend clock: its answers really take time
        self.addCleanup(fake.close)
        fake.delay = lambda path: 0.02 if "/games/" in path else 0.5
        league_dir = fake.write_lockfile(os.path.join(self.tmp.name, "real", "League"))
        known = [fake.games[game_id] for game_id in sorted(fake.arena_ids())[:8]]       # so there are lists to hand out,
        self.assertEqual(ingest.app.test_client().post("/v1/games", json={"games": known}, headers={
            "Authorization": "Bearer " + self.key}).get_json()["accepted"], 8)          # which show a few matches not held
        for fast, seconds in ((True, 8), (False, 4)):                   # (fast first: it finds lists waiting, not matches)
            time.sleep(0.6)                 # (a request of the run before may still be on its way)
            fake.most_at_once = 0
            before = len(fake.requests)
            data_dir = os.path.join(self.tmp.name, "real", "data-%s" % fast)
            os.makedirs(data_dir)
            opts = argparse.Namespace(league_dir=league_dir, delay=2.0, minutes=seconds / 60, fast=fast,
                                      since=int((time.time() - 30 * 86400) * 1000))
            made = collector.Collector(opts, data_dir, self.server())
            self.addCleanup(made.close)
            with contextlib.redirect_stdout(io.StringIO()):
                made.run()
            times = [when for _, _, when in history(fake.requests[before:])]
            self.assertGreater(len(times), 5 if fast else 1)
            if fast:
                self.assertTrue(2 <= fake.most_at_once <= collector.FAST_MAX_FLIGHT, fake.most_at_once)
                self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), collector.FAST_MIN_DELAY - 0.05)
            else:
                self.assertEqual(fake.most_at_once, 1)
                self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), 2.0 * 0.8 - 0.05)


class ShortOfMemory(SlowAnswers):
    """A PC and a League client whose memory the test sets."""

    def setUp(self):
        super().setUp()
        self.world(players=300, arena=600, other=0)
        self.blocks = 100
        self.fake.delay = lambda path: 0.06 if "/games/" in path else 8.0
        self.began = self.clock.now()
        self.league, self.left = 1045, 9000          # LeagueClient's private memory and what is left to the PC (MB)
        self.client = (4141, "LeagueClient.exe", self.real_start + self.began - 3600)        # (None: League is closed)

        def process_table():
            programs = [(os.getpid(), "collector.exe", self.real_start, 31)]
            programs += [self.client + (self.league,)] if self.client else []
            return {pid: collector.Running(pid, name, start, 0, size << 20, 9) for pid, name, start, size in programs}
        for name, value in (("process_table", process_table),
                            ("pc_memory", lambda: (80, 16300 << 20, 24500 << 20, self.left << 20))):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        # Every request for work, from the endpoint's side: (when, what it said, what it was handed).
        self.asked, original = [], ingest.app.view_functions["work"]

        def work():
            sent, response = json.loads(gzip.decompress(ingest.request.get_data(cache=True))), original()
            self.asked.append((self.clock.now() - self.began, sent, response.get_json()))
            return response
        ingest.app.view_functions["work"] = work
        self.addCleanup(ingest.app.view_functions.__setitem__, "work", original)

    def at(self, seconds, **values):
        """Set these attributes (league, left, client) that long after the start."""
        self.clock.at(self.began + seconds, lambda: [setattr(self, name, value) for name, value in values.items()])

    def want_all(self):
        """Other collectors' lists showed every match of this world."""
        self.db.executemany("INSERT OR IGNORE INTO wanted(platform, game_id) SELECT 'WT1', ? WHERE NOT EXISTS "
                            "(SELECT 1 FROM games WHERE game_id = ?)", [(i, i) for i in self.fake.arena_ids()])
        self.db.commit()

    def lists_asked(self, after=-1.0, before=float("inf")):
        """When the client was asked for a match list."""
        return [when for when, path in self.starts(self.began) if "/products/" in path and after < when < before]


class NoLimits(ShortOfMemory):
    """Since 0.3.13 nothing stops match lists for want of memory (admin, 2 Dec 2026): if League gets big, that is League's
    problem. The memory is still told to ArenaSweats."""

    def test_lists_go_on_however_big_league_is_and_however_little_the_pc_has_left(self):
        # Why: up to 0.3.12 a limit stopped lists at 6 GB, and a volunteer alone on a server then collected nothing for
        # hours; a limit that came back by mistake would do that again without anyone seeing.
        self.at(300, league=9000, left=900)
        self.want_all()
        made = self.run_collector(minutes=60, server=self.server())
        self.assertGreater(len(self.lists_asked(after=320)), 5)
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        self.assertEqual((made.stats["failed"], len(self.fetched())), (0, len(set(self.fetched()))))
        text = self.output.getvalue()
        for words in ("League is using about", "This PC has only", "stopped reading match lists"):
            self.assertNotIn(words, text)
        told = self.db.execute("SELECT DISTINCT state FROM contributor_history WHERE contributor_id = 1").fetchall()
        self.assertNotIn(("lists_paused",), told)
        reports = [json.loads(row[0]) for row in self.db.execute("SELECT report FROM contributor_pace ORDER BY at")]
        self.assertEqual({tuple(report["off"]) for report in reports}, {(0, 0)})
        self.assertEqual(max(report["memory"][1] for report in reports), 9000)       # (and it is still told)

    def test_whatever_arenasweats_policy_says(self):
        # Why: the endpoint can still store limits (for older collectors); they must not stop lists in this one.
        self.admin("policy", "--league-memory", "3072", "--pc-memory", "8192")
        self.league, self.left = 4000, 2048
        made = self.run_collector(minutes=10, server=self.server())
        self.assertEqual(made.limit.stopped, set())
        self.assertGreater(len(self.lists_asked(after=60)), 1)

    def test_a_test_run_reads_lists_too(self):
        # Why: a test run is the first thing a careful volunteer tries, on the same PC with the same memory.
        self.at(200, league=7000, left=1000)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.collector(minutes=30).run()
        self.assertTrue(self.lists_asked(after=206))
        self.assertNotIn("League is using about", output.getvalue())


class Night(ShortOfMemory):
    """A night of 10 hours beside a League client that takes 0.45 MB for each match its lists give for the first time,
    from 1,045 MB on, as on admin's client (OC1, 30 Nov 2026). After 8 hours it is closed, and opened again 5 minutes
    later. (Here there is always another list to read and few matches in each, so lists go on fast.)"""

    def test_lists_go_on_all_night_and_after_league_is_opened_again(self):
        # Why: nobody watches a volunteer's PC at night: if anything stopped lists, or if a League that ended were not
        # waited for and taken up again, collection would stop until morning.
        self.fake.close()
        self.fake = FakeClient(clock=self.clock, players=160, arena=160, other=0)
        for player in self.fake.players:                                  # 25,600 more matches, each in one list
            for number in range(160):
                self.fake.add_game("CLASSIC", 420, [player], age_seconds=3600 + 60 * number)
        self.fake.write_lockfile(self.league_dir)
        self.admin("policy", "--block", "200")
        self.fake.delay, self.fake.entry_seconds = lambda path: 0.06, 0.08        # (as Chinese clients were measured)
        given, night = set(), []

        def listed(player, page):
            given.update(game["gameId"] for game in page)
            self.league = 1045 + round(0.45 * len(given))
            night.append((self.clock.now() - self.began, self.league))
            return page
        self.fake.list_hook = listed

        def more_matches():             # other helpers' lists show five new matches every 10 minutes
            players = self.fake.random.sample(self.fake.players, 16)
            new = [self.fake.add_game("CHERRY", 1700, players, age_seconds=7200) for _ in range(5)]
            self.db.executemany("INSERT INTO wanted(platform, game_id) VALUES('WT1', ?)", [(i,) for i in new])
            self.db.commit()
        for number in range(60):
            self.clock.at(self.began + 600 * number + 300, more_matches)

        def closed():
            self.client, self.fake.drop = None, lambda path: True

        def opened():
            self.client = (5151, "LeagueClient.exe", self.real_start + self.clock.now())
            self.fake.drop, self.fake.token, self.league = (lambda path: False), "second-start", 1045
            self.fake.forget()
            given.clear()
            self.fake.write_lockfile(self.league_dir)
        self.clock.at(self.began + 8 * 3600, closed)
        self.clock.at(self.began + 8 * 3600 + 300, opened)
        made = self.run_collector(minutes=600, server=self.server())

        # Lists go on all night, well past the old 6 GB, and seconds after League is open again.
        closed_at, opened_at, end = 8 * 3600, 8 * 3600 + 300, 10 * 3600
        first, second = ([entry for entry in night if (entry[0] > closed_at) == late] for late in (False, True))
        highest = first[-1][1]
        self.assertGreater(highest, 9000)
        self.assertGreater(first[-1][0], closed_at - 1800)                        # (still reading in the last half hour)
        asked = [when for when, path in self.starts(self.began) if when > opened_at]
        self.assertLess(asked[0] - opened_at, 60)                     # it takes up the new League within a minute,
        self.assertTrue(second)                                       # and reads lists from it too
        self.assertEqual(self.server_ids(), self.fake.arena_ids())
        self.assertEqual((made.stats["failed"], len(self.fetched())), (0, len(set(self.fetched()))))
        for words in ("League is using about", "This PC has only", "stopped reading match lists"):
            self.assertNotIn(words, self.output.getvalue())
        # And the endpoint has it all: no time without lists, the memory, and the ending with its numbers.
        reports = [json.loads(row[0]) for row in self.db.execute("SELECT report FROM contributor_pace ORDER BY at")]
        self.assertEqual({tuple(report["off"]) for report in reports}, {(0, 0)})
        (ended,) = [report["ended"] for report in reports if report["ended"][0]]
        self.assertEqual((ended[0], ended[3]), (1, 9000))
        self.assertGreater(ended[2], 9000)


class Blocks(SlowAnswers):
    """A player's match list is read in ONE request. The real client gives as many matches as its first request
    for a player asks for and afterwards only its saved copy of those (measured on one, 25 Nov 2026); the fake
    client does the same. A fresh list takes it 0.25 s for every match listed, as it took that client."""

    def setUp(self):
        super().setUp()
        self.world(players=300, arena=600, other=12)                     # lists of 150 matches or so
        self.blocks = 100
        self.reports, original = [], collector.Server.call      # the match-list reports sent to ArenaSweats

        def call(server, method, path, payload=None):
            self.reports += payload["reports"] if path == "/v1/work" else []
            return original(server, method, path, payload)
        collector.Server.call = call
        self.addCleanup(setattr, collector.Server, "call", original)

    def world(self, **players_and_matches):
        super().world(**players_and_matches)
        self.fake.delay = lambda path: 0.05
        self.fake.entry_seconds = 0.25

    def listed(self, puuid, count):
        """The matches the client lists for a player when asked for their latest `count`, newest first."""
        return [self.fake.games[i] for i in sorted(self.fake.history[puuid],
                                                    key=lambda i: -self.fake.games[i]["gameCreation"])[:count]]

    def test_a_list_is_one_request_and_its_report_says_what_the_client_gave(self):
        # ArenaSweats plans every later read from these reports: a wrong number here would have it believe lists
        # were read through that were not, and matches would silently never be collected.
        self.run_collector(minutes=20, server=self.server())
        lists = [path for _, path in self.starts() if "/matches?" in path]
        me = self.fake.me
        self.assertEqual(lists[0], "/lol-match-history/v1/products/lol/%s/matches?begIndex=0&endIndex=19" % me)
        others = [path for path in lists if me not in path]
        self.assertGreater(len(others), 5)
        self.assertEqual(len(others), len(set(others)))                  # each player's list is asked for once,
        self.assertTrue(all(path.endswith("?begIndex=0&endIndex=99") for path in others))    # as one block
        read = {report["puuid"]: report for report in self.reports if report["asked"]}
        for puuid, report in read.items():
            listed = self.listed(puuid, 20 if puuid == me else 100)       # (mine: the copy saved by the first look)
            self.assertEqual((report["asked"], report["listed"], report["failed"]), (100, len(listed), False))
            self.assertEqual(report["oldest"], listed[-1]["gameCreation"])
            self.assertEqual(report["newest"], listed[0]["gameCreation"])
            self.assertEqual(sorted(report["ids"]), sorted(g["gameId"] for g in listed if g["gameMode"] == "CHERRY"))
            self.assertEqual(report["took"], 0 if puuid == me else 25.05)  # 100 matches at 0.25 s each
            self.assertEqual(report["next"], 0 if puuid == me else 100)    # the list may go on: only a larger block shows
        self.assertIn(len(others) + 1 - len(read), (0, 1))               # (one may have been on its way at the end)

    def test_asked_for_a_following_page_it_asks_the_client_nothing(self):
        # An endpoint that still pages would get the client's saved first page back as if it were the next one,
        # and would take matches for read that never were: the collector must say instead that the list ends.
        made = self.collector(server=self.server())
        before = len(self.fake.requests)
        made.take_work({"games": [], "lease": 900, "players": [
            {"puuid": self.fake.players[3], "job": "abc", "since": 0, "begin": 20, "pages": 3}]})
        self.assertEqual((list(made.todo), len(self.fake.requests)), ([], before))
        self.assertEqual(made.reports, [{"puuid": self.fake.players[3], "job": "abc", "begin": 20, "asked": 0, "listed": 0,
                                         "ids": [], "newest": 0, "oldest": 0, "took": 0.0, "next": 0, "failed": False}])
        made.take_work({"games": [], "lease": 900, "players": [          # with a number, the block is read from the place
            {"puuid": self.fake.players[4], "job": "def", "since": 0, "begin": 20, "pages": 3, "count": 50},
            {"puuid": self.fake.players[5], "job": "ghi", "since": 0, "begin": 0, "pages": 1, "count": 5000},
            {"puuid": self.fake.players[6], "job": "jkl", "since": 0, "begin": 9500, "pages": 1, "count": 200}]})
        self.assertEqual([read.path.split("?")[1] for read in made.todo],         # (from 0.3.11; up to 0.3.10 from the top)
                         ["begIndex=20&endIndex=69", "begIndex=0&endIndex=%d" % (collector.MAX_BLOCK - 1),
                          "begIndex=0&endIndex=199"])                     # (a place the client cannot be asked for: the top)

    def test_an_endpoint_that_names_no_number_gets_twenty_and_no_following_page(self):
        # Collectors and the endpoint are updated at different times: with today's endpoint the new collector must
        # not ask the client for pages it cannot give, nor leave ArenaSweats waiting for them.
        self.blocks = None
        self.run_collector(minutes=20, server=self.server())
        lists = [path for _, path in self.starts() if "/matches?" in path]
        self.assertGreater(len(lists), 20)
        self.assertTrue(all(path.endswith("?begIndex=0&endIndex=19") for path in lists))
        self.assertEqual(len(lists), len(set(lists)) + 1)                 # only my own list twice: a look, then the read
        self.assertEqual({(report["asked"], report["listed"], report["next"], report["begin"]) for report in self.reports},
                         {(20, 20, 0, 0)})
        self.assertTrue(self.server_ids())

    def test_a_long_list_is_not_taken_for_a_struggling_client(self):
        # A list of 100 takes a real client 25 s: if that looked like trouble, every collector would crawl or rest.
        for count, seconds in ((20, 20), (100, 48), (200, 83), (10000, 360)):
            self.assertEqual(collector.ListRead("p" * 36, 0, min(count, 1000)).timeout if count < 10000 else
                             collector.LCU_SECONDS_MAX, seconds)       # the time a list is given grows with its size
        with self.assertLogs(collector.log, "INFO") as logs:
            made = self.run_collector(minutes=45, server=self.server(), fast=True)
        self.assertEqual((made.stats["failed"], made.failures), (0, 0))
        self.assertFalse([line for line in logs.output if "down to" in line or "rests for an hour" in line])
        self.assertGreaterEqual(made.flight, 2)                          # it was allowed more at once all the same
        self.assertLessEqual(self.flights.most, collector.FAST_MAX_FLIGHT)
        self.assertGreaterEqual(min(self.gaps()), collector.FAST_MIN_DELAY - 0.001)
        lists = [(sent, answered) for sent, answered, path in self.flights.flown if "/matches?" in path]
        matches = [sent for sent, _, path in self.flights.flown if "/games/" in path]
        at_once = max(sum(1 for sent, answered in lists if sent <= when < answered) for when, _ in lists)
        self.assertLessEqual(at_once, made.flight - 1)                   # one place is kept for the matches,
        flown = self.flights.flown
        first = min(sent for place, (sent, _, _) in enumerate(flown)     # when two were first on their way together
                    if any(other < sent < answered for other, answered, _ in flown[:place]))
        late = [when for when in matches if when > first]
        during = [when for when in late if any(sent < when < answered for sent, answered in lists)]
        self.assertGreater(len(late), 50)
        self.assertGreater(len(during), len(late) * 0.8)                 # which go on while lists are being answered

    def test_which_request_goes_next(self):
        # The mix decides both promises of fast mode at once: never more than four on their way, and lists (the
        # requests that weigh on the client) never all of them.
        made = self.collector(server=self.server(), fast=True)
        lists = [collector.ListRead(puuid, 0, 100) for puuid in self.fake.players[:6]]
        matches = [collector.MatchFetch(game_id) for game_id in sorted(self.fake.arena_ids())[:6]]

        def order(flight):
            made.flight, made.todo, made.flying = flight, collector.deque(matches[:3] + lists + matches[3:]), {}
            sent = []
            while made.choose() is not None:
                job = made.choose()
                made.todo.remove(job)
                made.flying[len(sent)] = job
                sent.append("list" if job in lists else "match")
            return sent
        self.assertEqual(order(4), ["list", "list", "list", "match"])    # one place is kept for the matches
        self.assertEqual(order(3), ["list", "list", "match"])
        self.assertEqual(order(2), ["list", "match"])
        self.assertEqual(order(1), ["match"])                            # one at a time: matches before lists
        made.fast = False                                                # the normal pace: always one at a time
        self.assertEqual((made.flight_limit, order(4)), (1, ["match"]))

    def test_at_the_normal_pace_a_long_list_is_waited_for(self):
        # One request at a time is the promise: the next one must wait for a list's answer however long that takes.
        made = self.run_collector(minutes=30, server=self.server())
        self.assertEqual((made.stats["failed"], self.flights.most), (0, 1))
        flown = self.flights.flown
        self.assertGreater(sum(1 for sent, answered, _ in flown if answered - sent >= 20), 5)
        for (_, answered, _), (sent, _, _) in zip(flown, flown[1:]):
            self.assertGreaterEqual(sent - answered, 2.0 * 0.8 - 0.001)


    def test_a_list_dropped_for_a_game_comes_from_the_saved_copy_afterwards(self):
        # Nothing may be sent while a game is on; and what the game interrupted must not cost the client a second
        # long read afterwards, nor be reported as if it had taken no time for the wrong reason.
        asked, game = [], {}

        def queue_up(player, page):             # a game is queued just after the eighth list was asked for
            asked.append(player)
            if len(asked) == 8:
                game.update(began=self.clock.now(), player=player)
                self.fake.phase = "ChampSelect"
                self.clock.at(self.clock.now() + 600, lambda: setattr(self.fake, "phase", "None"))
            return page
        self.fake.list_hook = queue_up
        self.run_collector(minutes=40, server=self.server(), fast=True)
        starts = self.starts(game["began"])
        self.assertFalse([when for when, _ in starts if 5 <= when < 600 + collector.RESUME_GRACE - 5])
        again = [when for when, path in starts if game["player"] in path]
        self.assertEqual(len(again), 2)                                  # on its way when the game was noticed: dropped,
        self.assertGreater(again[1], 600)                                # and asked again afterwards,
        (report,) = [r for r in self.reports if r["puuid"] == game["player"] and r["asked"]]
        self.assertEqual((report["listed"], report["failed"]), (100, False))    # when it came in full
        self.assertLess(report["took"], collector.SAVED_SECONDS)         # and at once: the client had saved its answer
        self.assertEqual(asked.count(game["player"]), 2)


class Updates(WithServer):
    """A collector offers to update itself from the server it talks to."""

    def setUp(self):
        super().setUp()
        self.downloads = os.path.join(self.tmp.name, "downloads")
        os.makedirs(self.downloads)
        os.environ["COLLECTOR_DOWNLOADS"] = self.downloads
        self.addCleanup(os.environ.pop, "COLLECTOR_DOWNLOADS", None)
        self.program = os.path.join(self.tmp.name, "program", "ArenaSweatsCollector.exe")
        os.makedirs(os.path.dirname(self.program))
        with open(self.program, "wb") as handle:
            handle.write(b"old program")

    def publish(self, version, body, digest=None):
        with open(os.path.join(self.downloads, ingest.PROGRAM), "wb") as handle:
            handle.write(body)
        with open(os.path.join(self.downloads, "latest.json"), "w") as handle:
            json.dump({"version": version, "sha256": digest or hashlib.sha256(body).hexdigest(), "size": len(body)}, handle)

    def test_versions_compare_as_numbers(self):
        self.assertGreater(collector.version_tuple("0.3.10"), collector.version_tuple("0.3.9"))
        for bad in (None, "", "v0.3.4", "0.3.4-beta", "1"):
            self.assertIsNone(collector.version_tuple(bad), bad)

    def test_nothing_is_offered_without_a_release_or_a_newer_one(self):
        asked = []
        self.assertFalse(collector.offer_update(self.url, ask=lambda prompt: asked.append(prompt) or "y"))
        self.publish(collector.VERSION, b"same version")
        self.assertFalse(collector.offer_update(self.url, ask=lambda prompt: asked.append(prompt) or "y"))
        self.assertEqual(asked, [])

    def test_yes_installs_the_new_version_and_starts_it(self):
        self.publish("99.0.0", b"new program")
        started = []
        self.addCleanup(setattr, sys, "executable", sys.executable)
        sys.executable = self.program
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(collector.offer_update(self.url, ask=lambda prompt: "y", spawn=started.append))
        with open(self.program, "rb") as handle:
            self.assertEqual(handle.read(), b"new program")
        with open(self.program + ".old", "rb") as handle:
            self.assertEqual(handle.read(), b"old program")
        self.assertEqual(started[0][0], self.program)
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.program))),
                         ["ArenaSweatsCollector.exe", "ArenaSweatsCollector.exe.old"])

    def test_no_keeps_this_version(self):
        self.publish("99.0.0", b"new program")
        self.addCleanup(setattr, sys, "executable", sys.executable)
        sys.executable = self.program
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(collector.offer_update(self.url, ask=lambda prompt: "n", spawn=self.fail))
        with open(self.program, "rb") as handle:
            self.assertEqual(handle.read(), b"old program")

    def test_the_question_is_update_now_y_or_n_with_yes_on_enter(self):
        self.publish("99.0.0", b"new program")
        self.addCleanup(setattr, sys, "executable", sys.executable)
        sys.executable = self.program
        for answer, updates in (("", True), ("Y", True), ("yes", True), ("是", True), ("n", False), ("no", False),
                                ("否", False), (None, True)):       # None: nobody answered in time
            with open(self.program, "wb") as handle:
                handle.write(b"old program")
            asked, started = [], []
            with contextlib.redirect_stdout(io.StringIO()) as output:
                result = collector.offer_update(self.url, ask=lambda prompt: asked.append(prompt) or answer,
                                                spawn=started.append)
            self.assertEqual(result, updates, answer)
            self.assertEqual(asked, ["Update now? 现在更新？ [Y/n]  No answer = update / 不回答即更新: "])
            self.assertEqual("No answer: updating. 无人回答：自动更新。" in output.getvalue(), answer is None)
            self.assertIn("A new version of the collector is available: 99.0.0 (you have %s).\n"
                          "有新版本的采集器：99.0.0（当前 %s）。" % (collector.VERSION, collector.VERSION), output.getvalue())
            with open(self.program, "rb") as handle:
                self.assertEqual(handle.read(), b"new program" if updates else b"old program")
            self.assertEqual(started, [[self.program] + sys.argv[1:]] if updates else [])
            self.assertEqual("Keeping version %s." % collector.VERSION in output.getvalue(), not updates)

    def start(self, typed, *flags):
        """Start main() as the packaged Windows program does, with `typed` as what the player types (one answer
        a line). Returns (exit code, what the window showed, the programs it started, its own arguments)."""
        class Console(io.StringIO):
            def isatty(self):
                return True

        class WindowsOs:                    # this computer's os, but named as Windows' until the update offer
            name = "nt"

            def __getattr__(self, name):
                return getattr(os, name)
        started, offer = [], collector.offer_update

        def offer_update(url, check):
            collector.os = os               # from here on, what really runs here
            return offer(url, check, spawn=started.append)
        argv = [self.program, "--server", self.url, "--key", self.key, "--league-dir", self.league_dir,
                "--data-dir", self.data_dir, "--minutes", "0.04"] + list(flags)
        with contextlib.ExitStack() as stack:
            for name, value in (("executable", self.program), ("argv", argv), ("frozen", True),
                                ("stdin", Console(typed))):
                stack.enter_context(unittest.mock.patch.object(sys, name, value, create=True))
            stack.enter_context(unittest.mock.patch.object(collector, "offer_update", offer_update))
            # already administrator: the question about it (test_collector.AdminRights) is not what is tested here
            stack.enter_context(unittest.mock.patch.object(collector, "is_elevated", lambda: True))
            stack.enter_context(unittest.mock.patch.object(collector, "os", WindowsOs()))
            output = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            code = collector.main()
        return code, output.getvalue(), started, argv

    def assertInOrder(self, text, *parts):
        places = [text.find(part) for part in parts]
        self.assertNotIn(-1, places, parts)
        self.assertEqual(places, sorted(places), parts)

    def test_no_to_the_update_then_the_fast_mode_question_then_collection(self):
        self.publish("99.0.0", b"new program")
        code, shown, started, _ = self.start("n\ny\n")
        self.assertEqual((code, started), (0, []))
        self.assertInOrder(shown, "Update now? 现在更新？ [Y/n] ", "Keeping version", "Activate fast mode? 开启快速模式？ [y/N] ",
                           collector.FAST_ON, "Connected to the League client", "Press Enter to close.")
        self.assertEqual(shown.count("Activate fast mode?"), 1)
        self.assertTrue(history(self.fake.requests))                       # and it collects
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen").fetchone()[0], "collecting_fast")

    def test_enter_to_the_fast_mode_question_means_no(self):
        code, shown, _, _ = self.start("\n")
        self.assertInOrder(shown, "Activate fast mode? 开启快速模式？ [y/N] ", "Connected to the League client")
        self.assertNotIn(collector.FAST_ON, shown)
        self.assertEqual(self.db.execute("SELECT state FROM contributor_seen").fetchone()[0], "collecting")

    def test_yes_to_the_update_starts_the_new_version_with_the_same_choice_and_asks_nothing_more(self):
        self.publish("99.0.0", b"new program")
        code, shown, started, argv = self.start("\n", "--fast")
        self.assertEqual(code, 0)
        self.assertEqual(started, [argv])                                  # the same arguments, --fast included
        self.assertEqual(started[0][-1], "--fast")
        self.assertIn("Updated to 99.0.0. Starting it ...", shown)
        self.assertNotIn("Activate fast mode?", shown)
        self.assertEqual(history(self.fake.requests), [])                  # the old version stops there

    def test_the_flags_skip_the_question(self):
        self.publish(collector.VERSION, b"this version")                   # nothing newer
        for flag, on in (("--fast", True), ("--no-fast", False)):
            code, shown, _, _ = self.start("", flag)
            self.assertEqual(code, 0)
            self.assertNotIn("Update now?", shown)
            self.assertNotIn("Activate fast mode?", shown)
            self.assertEqual(collector.FAST_ON in shown, on)

    def test_a_download_that_fails_its_checksum_changes_nothing(self):
        self.publish("99.0.0", b"tampered program", digest="0" * 64)
        self.addCleanup(setattr, sys, "executable", sys.executable)
        sys.executable = self.program
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertFalse(collector.offer_update(self.url, ask=lambda prompt: "y", spawn=self.fail))
        self.assertIn("did not work", output.getvalue())
        with open(self.program, "rb") as handle:
            self.assertEqual(handle.read(), b"old program")
        self.assertEqual(os.listdir(os.path.dirname(self.program)), ["ArenaSweatsCollector.exe"])

    def test_latest_and_download_need_no_key(self):
        self.assertEqual(self.http_get("/latest")[0], 404)
        self.publish("99.0.0", b"new program")
        status, body = self.http_get("/latest")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["path"], "/download/ArenaSweatsCollector.exe")
        self.assertEqual(self.http_get("/download/ArenaSweatsCollector.exe"), (200, b"new program"))

    def http_get(self, path):
        try:
            with urllib.request.urlopen(self.url + path, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()


class HostileServer(CollectorCase):
    """An upload server (or a proxy in front of it) that answers with rubbish must not hurt the collector."""

    ANSWERS = [
        (503, {"Retry-After": "\xb2"}, b"busy"),                            # a 'digit' that is not a number
        (503, {"Retry-After": "9" * 5000}, b""),
        (200, {}, b'{"enabled": true, "delay": ' + b"9" * 400 + b"}"),       # a delay too big for a float
        (200, {}, b"[" * 60000),                                              # nesting deep enough to exhaust Python
        (200, {}, b'{"enabled": "no", "delay": -5, "message": 7, "season_start": "never"}'),
        (200, {}, b'{"delay": NaN, "message": "\\ud800\\u0007 hi", "season_start": 1e400}'),
        (200, {}, b'{"delay": true, "policy": [1], "games": 5, "players": "all", "wait": -1}'),
        (200, {}, b'{"accepted": "x", "rejected": 5, "policy": {"delay": "fast", "enabled": null, "season_start": -4}}'),
        (200, {}, b'{"rejected": [5, null, {"gameId": [1]}, {"gameId": {}}], "policy": {"delay": 0.001, '
                  b'"fast_delay": 0.001}}'),
        (200, {}, b'{"enabled": true, "fast_delay": -1}'),
        (200, {}, b'{"enabled": true, "fast_delay": NaN}'),
        (200, {}, b'{"games": [1, "x", 1e400, -5, 1e3, true, null, {"a": 1}, 99999999999999999999999], "wait": 0}'),
        (200, {}, b'{"players": [{"puuid": "../../x", "since": 5}, {"puuid": 7}, 7, null, [],'
                  b' {"puuid": "' + b"z" * 36 + b'", "since": "a"}, {"puuid": "' + b"y" * 36 + b'", "since": 1e400}]}'),
        (200, {}, b'{"games": [' + b"7," * 5000 + b'7], "players": [' + b'{"puuid": "' + b"w" * 36 + b'"},' * 500
                  + b"null]}"),
        (200, {}, b"<html>captive portal</html>"),
        (302, {"Location": "http://example.com/"}, b""),
        (200, {}, b"null"),
    ]

    def setUp(self):
        super().setUp()
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        case = self
        case.served = []

        class Handler(BaseHTTPRequestHandler):
            def answer(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                status, headers, body = case.ANSWERS[len(case.served) % len(case.ANSWERS)]
                case.served.append(self.path)
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = answer

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.addCleanup(self.http.shutdown)

    def test_rubbish_answers_cannot_crash_it_or_speed_it_up(self):
        server = collector.Server("http://127.0.0.1:%d" % self.http.server_port, "as_key")
        self.run_collector(minutes=12 * 60, server=server)
        self.assertGreater(len(self.served), len(self.ANSWERS) * 3)       # every kind of answer was met
        times = [when for _, _, when in history(self.fake.requests)]
        self.assertGreater(len(times), 20)
        self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), 1.0 - 0.001)
        for method, path, _ in self.fake.requests:                        # and it only ever did what it may do
            self.assertEqual(method, "GET")
            self.assertTrue(any(p.fullmatch(path) for p in collector.LCU_ALLOWED), path)
        work_calls = [path for path in self.served if path == "/v1/work"]
        self.assertLessEqual(len(work_calls), 12 * 3600 / collector.WORK_SECONDS + 1)

    def test_rubbish_answers_cannot_push_fast_mode_below_the_floor(self):
        server = collector.Server("http://127.0.0.1:%d" % self.http.server_port, "as_key")
        self.run_collector(minutes=3 * 60, server=server, fast=True)
        times = [when for _, _, when in history(self.fake.requests)]
        self.assertGreater(len(times), 20)
        self.assertGreaterEqual(min(b - a for a, b in zip(times, times[1:])), collector.FAST_MIN_DELAY - 0.001)


if __name__ == "__main__":
    unittest.main()
