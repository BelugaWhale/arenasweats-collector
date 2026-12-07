"""Tests for collector.py against the fake League client.  Run:  python -m unittest discover tests"""

import argparse
import collections
import contextlib
import inspect
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.parse
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

import collector  # noqa: E402
from fake_lcu import Clock, FakeClient, FakeSgp, PretendFlights  # noqa: E402


def history(requests):
    """Only the match-history requests (the ones that reach Riot's servers)."""
    return [r for r in requests if r[1].startswith("/lol-match-history/")]


class CollectorCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.clock = Clock()
        self.real_start = time.time() - self.clock.now()     # pretend time and calendar time move together
        self.fake = FakeClient(clock=self.clock)
        self.addCleanup(self.fake.close)
        self.league_dir = self.fake.write_lockfile(os.path.join(self.tmp.name, "League"))
        self.data_dir = os.path.join(self.tmp.name, "data")
        os.makedirs(self.data_dir)
        # This computer's own programs and League install are not part of the tests: a League client
        # running here must never be found and read from.
        # Nor is how the tests were started: GitHub's Windows machine runs them as administrator, which the
        # collector would report and act on. As off Windows (None), unless a test says otherwise.
        # Nor is the game's match-history server: fast mode's test of it (collector.Probe) is started only by the tests
        # that ask for it, against FakeSgp, and never reaches a real host.
        for name, value in (("process_table", lambda: {}), ("running_programs", lambda: []),
                            ("installer_dirs", lambda: []), ("installed_dirs", lambda: []),
                            ("pc_memory", lambda: None), ("is_elevated", lambda: None),
                            ("in_background", lambda work: None)):
            original = getattr(collector, name)
            setattr(collector, name, value)
            self.addCleanup(setattr, collector, name, original)

    def collector(self, minutes=60, server=None, hours_later=0, **options):
        opts = argparse.Namespace(league_dir=self.league_dir, delay=2.0, minutes=minutes,
                                  since=int((self.real_start - 30 * 86400) * 1000))     # "the season" began 30 days ago
        vars(opts).update(options)
        if hours_later:
            self.fake.forget()      # hours later the client (restarted since) no longer has the match lists it saved
        made = collector.Collector(opts, self.data_dir, server, sleep=self.clock.sleep, now=self.clock.now,
                                   wall=lambda: self.real_start + self.clock.now() + hours_later * 3600)
        self.addCleanup(made.close)        # Windows cannot delete the temporary folder while it is open
        return made

    def run_collector(self, *args, **kwargs):
        made = self.collector(*args, **kwargs)
        self.output = io.StringIO()
        with contextlib.redirect_stdout(self.output):
            made.run()
        return made

    def stored_ids(self, made):
        return {row[0] for row in made.store.db.execute("SELECT game_id FROM games WHERE state != 2")}


class ReadOnly(CollectorCase):
    def test_refuses_anything_not_on_the_allowed_list(self):
        lcu = collector.read_lockfile(os.path.join(self.league_dir, "lockfile"))
        for path in ("/lol-login/v1/session", "/lol-lobby/v2/lobby", "/lol-match-history/v1/games/1/../../x",
                     "/lol-match-history/v1/products/lol/../matches?begIndex=0&endIndex=19",
                     "/lol-gameflow/v1/gameflow-phase?x=1", "/process-control/v1/process/quit"):
            with self.assertRaises(ValueError):
                lcu.get(path)
        self.assertEqual(self.fake.requests, [])

    def test_every_request_is_an_allowed_get(self):
        self.run_collector()
        self.assertGreater(len(self.fake.requests), 50)
        for method, path, _ in self.fake.requests:
            self.assertEqual(method, "GET")
            self.assertTrue(any(p.fullmatch(path) for p in collector.LCU_ALLOWED), path)

    def test_token_is_not_written_to_the_data_folder(self):
        self.run_collector()
        for name in os.listdir(self.data_dir):
            with open(os.path.join(self.data_dir, name), "rb") as handle:
                self.assertNotIn(self.fake.token.encode(), handle.read(), name)


class Crawl(CollectorCase):
    def test_collects_every_arena_match_and_nothing_else(self):
        made = self.run_collector()
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())
        for game in made.store.stored_games():
            self.assertEqual(game["gameMode"], "CHERRY")
            self.assertEqual(len(game["participants"]), 16)      # the full record, not one player's row

    def test_each_match_is_fetched_once(self):
        self.run_collector()
        details = [path for _, path, _ in self.fake.requests if "/v1/games/" in path]
        self.assertEqual(len(details), len(set(details)))

    def test_second_run_fetches_no_match_again(self):
        self.run_collector()
        before = len(self.fake.requests)
        self.run_collector(minutes=10)
        again = history(self.fake.requests[before:])
        self.assertEqual([path for _, path, _ in again if "/v1/games/" in path], [])
        self.assertLessEqual(len(again), 2)      # only my own match list; everyone else was read recently

    def test_later_run_reads_only_what_is_new(self):
        self.run_collector()
        new_game = self.fake.add_game("CHERRY", 1700, self.fake.players[:16], age_seconds=-3600)
        before = len(self.fake.requests)
        made = self.run_collector(hours_later=7)
        again = history(self.fake.requests[before:])
        self.assertEqual([path for _, path, _ in again if "/v1/games/" in path],
                         ["/lol-match-history/v1/games/%d" % new_game])
        self.assertTrue(all("begIndex=0&" in path for _, path, _ in again if "/matches?" in path))
        self.assertIn(new_game, self.stored_ids(made))

    def test_the_rest_of_a_list_is_read_later_not_dropped(self):
        """The review's case: a list whose newest page holds nothing new still gets its older part read."""
        fake = self.fake
        fake.history.clear()
        fake.games.clear()
        me, other = fake.players[0], fake.players[1]
        strangers = ["%08d-0000-4000-8000-%012d" % (n, n) for n in range(100, 400)]
        older = [fake.add_game("CHERRY", 1700, [other] + strangers[i * 15:(i + 1) * 15], age_seconds=86400 * 5 + i * 3600)
                 for i in range(20)]
        recent = [fake.add_game("CHERRY", 1700, [me, other] + fake.players[2:16], age_seconds=3600 + i * 600)
                  for i in range(20)]
        made = self.run_collector(minutes=6 * 60)
        self.assertTrue(set(recent) | set(older) <= self.stored_ids(made))

    def test_nothing_from_before_the_season_is_fetched(self):
        old = self.fake.add_game("CHERRY", 1700, self.fake.players[:16], age_seconds=40 * 86400)
        made = self.run_collector()
        self.assertNotIn(old, self.stored_ids(made))
        self.assertNotIn("/lol-match-history/v1/games/%d" % old, [path for _, path, _ in self.fake.requests])

    def test_a_long_history_is_read_in_one_request(self):
        heavy = self.fake.players[0]
        ids = [self.fake.add_game("CHERRY", 1700, [heavy] + self.fake.players[1:16], age_seconds=3600 * n)
               for n in range(1, 60)]                                     # 59 more matches: over 120 in the list
        made = self.run_collector(minutes=180)
        self.assertTrue(set(ids) <= self.stored_ids(made))
        self.assertGreater(len(self.fake.history[heavy]), collector.OWN_BLOCK)
        # The client gives as many matches as its first request for a player asks for, and only ever those: so the
        # list is asked for once, as one block, never page by page.
        self.assertEqual([path for _, path, _ in self.fake.requests if heavy in path],
                         ["/lol-match-history/v1/products/lol/%s/matches?begIndex=0&endIndex=%d"
                          % (heavy, collector.OWN_BLOCK - 1)])

    def test_wrong_record_is_not_stored(self):
        target, other = min(self.fake.arena_ids()), max(self.fake.arena_ids())
        self.fake.wrong_record[target] = self.fake.games[other]     # the client answers with a different match
        made = self.run_collector(minutes=600)
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids() - {target})
        self.assertEqual(made.store.one("SELECT state FROM games WHERE game_id = ?", target), collector.UNAVAILABLE)


class Gentle(CollectorCase):
    def gaps(self, requests):
        times = [when for _, _, when in history(requests)]
        return [b - a for a, b in zip(times, times[1:])]

    def test_keeps_the_pace(self):
        self.run_collector()
        gaps = self.gaps(self.fake.requests)
        self.assertGreater(len(gaps), 50)
        self.assertGreaterEqual(min(gaps), 2.0 * 0.8 - 0.001)

    def test_the_client_state_is_not_asked_before_every_request(self):
        self.run_collector()
        phase = [r for r in self.fake.requests if r[1] == "/lol-gameflow/v1/gameflow-phase"]
        self.assertGreater(len(history(self.fake.requests)), 50)
        self.assertLessEqual(len(phase), len(history(self.fake.requests)) / 2)      # was one per request

    def test_pace_has_a_hard_floor(self):
        self.run_collector(delay=0.0)
        self.assertGreaterEqual(min(self.gaps(self.fake.requests)), 1.0 - 0.001)   # never above one a second

    def test_no_match_history_requests_while_playing(self):
        start = self.clock.now()
        self.fake.phase = "InProgress"                                    # already in a game at start
        self.clock.at(start + 600, lambda: setattr(self.fake, "phase", "PreEndOfGame"))     # the honor vote
        self.clock.at(start + 660, lambda: setattr(self.fake, "phase", "None"))
        self.clock.at(start + 760, lambda: setattr(self.fake, "phase", "ChampSelect"))
        self.clock.at(start + 1000, lambda: setattr(self.fake, "phase", "Lobby"))
        self.run_collector(minutes=30)
        times = [when - start for _, _, when in history(self.fake.requests)]
        self.assertTrue(times)
        busy = [(0, 660 + collector.RESUME_GRACE - 5), (760 + 5, 1000 + collector.RESUME_GRACE - 5)]
        for when in times:
            for begin, end in busy:
                self.assertFalse(begin <= when < end, "request at %.0fs while the player was busy" % when)
        self.assertTrue(any(660 < when < 760 for when in times))
        self.assertTrue(any(when > 1000 for when in times))
        self.assertIn("Paused: a game is being played.", self.output.getvalue())

    def test_collects_on_the_post_game_screen_but_not_just_after_the_match(self):
        # Why: the README promises "never while you play"; a client left on the post-game screen used to keep the
        # collector paused for hours, and the states just after a match must still pause it.
        start = self.clock.now()
        self.fake.phase = "InProgress"
        self.clock.at(start + 300, lambda: setattr(self.fake, "phase", "WaitingForStats"))
        self.clock.at(start + 330, lambda: setattr(self.fake, "phase", "PreEndOfGame"))
        self.clock.at(start + 360, lambda: setattr(self.fake, "phase", "EndOfGame"))        # then left for good
        self.run_collector(minutes=30)
        times = [when - start for _, _, when in history(self.fake.requests)]
        self.assertFalse([when for when in times if when < 360 + collector.RESUME_GRACE - 5])
        self.assertGreater(len(times), 20)      # it collects from then on (each list is one request)

    def test_backs_off_when_requests_fail(self):
        self.run_collector()                                              # learn the players first
        self.fake.fail = lambda path: 500 if "match-history" in path else None
        before = len(self.fake.requests)
        made = self.run_collector(minutes=120, hours_later=7)
        gaps = self.gaps(self.fake.requests[before:])
        self.assertLessEqual(len(gaps), 25)                              # two hours, a couple of dozen tries
        self.assertGreaterEqual(max(gaps), collector.MAX_BACKOFF)
        self.assertEqual(gaps[:6], sorted(gaps[:6]))                     # waits grow
        self.assertEqual(made.stats["failed"], made.stats["requests"])

    def test_recovers_after_failures(self):
        failing = {"on": True}
        self.fake.fail = lambda path: 503 if failing["on"] and "match-history" in path else None
        self.clock.at(self.clock.now() + 300, lambda: failing.update(on=False))
        made = self.run_collector(minutes=90)
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())

    def test_survives_a_client_restart(self):
        def restart():
            self.fake.close()
            self.fake2 = FakeClient(clock=self.clock)
            self.fake2.write_lockfile(self.league_dir)
        self.clock.at(self.clock.now() + 60, restart)
        made = self.run_collector()
        self.addCleanup(lambda: self.fake2.close())
        self.assertEqual(self.stored_ids(made), self.fake2.arena_ids())
        self.assertIn("The League client closed", self.output.getvalue())

    def test_waits_for_the_client_to_open(self):
        os.remove(os.path.join(self.league_dir, "lockfile"))
        self.clock.at(self.clock.now() + 120, lambda: self.fake.write_lockfile(self.league_dir))
        made = self.run_collector()
        self.assertIn("League is not open. Open League and log in", self.output.getvalue())
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())


class FastMode(CollectorCase):
    """Fast mode (beta, only when the user turns it on): a fifth of the gap, never below its own floor, with every
    other limit kept. These are test runs, which read one request at a time in fast mode too; fast mode with
    ArenaSweats, where several requests can be on their way at once, is in test_server.py (SeveralAtOnce)."""

    def setUp(self):
        super().setUp()
        self.fake.close()
        self.fake = FakeClient(players=100, arena=400, clock=self.clock)    # enough to keep it reading for a while
        self.fake.write_lockfile(self.league_dir)

    def gaps(self, requests):
        times = [when for _, _, when in history(requests)]
        return [b - a for a, b in zip(times, times[1:])]

    def test_is_off_unless_turned_on(self):
        made = self.run_collector(minutes=10)
        self.assertFalse(made.fast_on)
        self.assertGreaterEqual(min(self.gaps(self.fake.requests)), 2.0 * 0.8 - 0.001)

    def test_a_tenth_of_the_gap_but_never_below_its_own_floor(self):
        # Why: this floor is the fastest any volunteer's client is ever asked; admin approved 0.2 s and no lower.
        made = self.run_collector(minutes=10, fast=True)
        gaps = self.gaps(self.fake.requests)
        self.assertGreater(len(gaps), 400)
        self.assertEqual((collector.FAST_MIN_DELAY, collector.DEFAULT_DELAY / collector.FAST_FACTOR), (0.2, 0.2))
        self.assertGreaterEqual(min(gaps), collector.FAST_MIN_DELAY - 0.001)     # never above 5 a second
        self.assertLess(sorted(gaps)[len(gaps) // 2], 0.25)
        self.assertEqual(made.delay, collector.FAST_MIN_DELAY)
        self.assertIn("one request every 0.2 seconds", self.output.getvalue())
        made.apply_policy({"fast_delay": 0.4})                                # ArenaSweats can raise the floor,
        self.assertEqual((made.floor, made.delay), (0.4, 0.4))
        self.assertGreaterEqual(min(made.gap() for _ in range(100)), 0.4)
        made.apply_policy({"fast_delay": 0.0})                                # but never lower it
        self.assertEqual((made.floor, made.delay), (0.2, 0.2))
        self.fake.requests.clear()
        self.data_dir = os.path.join(self.tmp.name, "data-again")            # start again from nothing
        os.makedirs(self.data_dir)
        self.run_collector(minutes=10, fast=True, delay=0.0)                  # asking for less changes nothing
        self.assertGreaterEqual(min(self.gaps(self.fake.requests)), collector.FAST_MIN_DELAY - 0.001)

    def test_the_pace_is_kept_with_an_exact_clock(self):
        # Why: with Windows' monotonic clock (steps of 15.6 ms) 1 in 27 requests started less than 0.2 s after the one
        # before, down to 0.19 s: volunteers' accounts depend on that floor, and nothing else would show it broken.
        now = inspect.signature(collector.Collector).parameters["now"].default
        steps = []
        for _ in range(20):
            began = later = now()
            while later == began:
                later = now()
            steps.append(later - began)
        self.assertLess(max(steps), 0.005)

    def test_reads_more_in_the_same_time(self):
        self.fake.close()
        self.fake = FakeClient(players=400, arena=2000, clock=self.clock)    # more than fast mode reads in 5 min
        self.addCleanup(self.fake.close)
        self.fake.write_lockfile(self.league_dir)
        normal = self.run_collector(minutes=5)
        requests = len(history(self.fake.requests))
        self.fake.requests.clear()
        self.data_dir = os.path.join(self.tmp.name, "data-fast")             # start again from nothing
        os.makedirs(self.data_dir)
        fast = self.run_collector(minutes=5, fast=True)
        self.assertGreater(len(history(self.fake.requests)), requests * 4)    # answers take no time here
        self.assertGreater(len(self.stored_ids(fast)), len(self.stored_ids(normal)) * 3)

    def test_normal_mode_is_unchanged(self):
        made = self.run_collector(minutes=10)
        gaps = self.gaps(self.fake.requests)
        self.assertEqual((made.floor, made.delay), (collector.MIN_DELAY, 2.0))
        self.assertGreaterEqual(min(gaps), 2.0 * 0.8 - 0.001)
        self.assertTrue(1.9 < sorted(gaps)[len(gaps) // 2] < 2.1)
        made.apply_policy({"fast_delay": 0.0})                                # fast mode's settings change nothing
        self.assertEqual((made.floor, made.delay), (collector.MIN_DELAY, 2.0))
        self.assertIn("one request every 2.0 seconds", self.output.getvalue())

    def test_a_slower_pace_the_user_chose_is_divided_not_ignored(self):
        self.run_collector(minutes=10, fast=True, delay=6.0)
        self.assertGreaterEqual(min(self.gaps(self.fake.requests)), 6.0 / collector.FAST_FACTOR * 0.8 - 0.001)

    def test_no_match_history_requests_while_playing(self):
        start = self.clock.now()
        self.fake.phase = "InProgress"                                    # already in a game at start
        self.clock.at(start + 600, lambda: setattr(self.fake, "phase", "None"))
        self.clock.at(start + 700, lambda: setattr(self.fake, "phase", "ChampSelect"))
        self.clock.at(start + 1000, lambda: setattr(self.fake, "phase", "Lobby"))
        self.run_collector(minutes=30, fast=True)
        times = [when - start for _, _, when in history(self.fake.requests)]
        for when in times:
            for begin, end in ((0, 600 + collector.RESUME_GRACE - 5), (700 + 5, 1000 + collector.RESUME_GRACE - 5)):
                self.assertFalse(begin <= when < end, "request at %.0fs while the player was busy" % when)
        self.assertTrue(any(600 < when < 700 for when in times))
        self.assertTrue(any(when > 1000 for when in times))
        self.assertIn("Paused: a game is being played.", self.output.getvalue())

    def test_backs_off_when_requests_fail(self):
        self.run_collector(minutes=10, fast=True)                         # learn the players first
        self.fake.fail = lambda path: 500 if "match-history" in path else None
        before = len(self.fake.requests)
        made = self.run_collector(minutes=120, hours_later=7, fast=True)
        gaps = self.gaps(self.fake.requests[before:])
        self.assertLessEqual(len(gaps), 25)                              # two hours, a couple of dozen tries
        self.assertGreaterEqual(max(gaps), collector.MAX_BACKOFF)
        self.assertEqual(gaps[:6], sorted(gaps[:6]))                     # waits grow
        self.assertGreaterEqual(min(gaps), 2.0 * 0.8 - 0.001)            # and fast mode rests after 3 failures
        self.assertFalse(made.fast_on)

    def test_rests_at_the_normal_pace_after_the_client_pushes_back(self):
        self.addCleanup(setattr, collector, "FAST_REST", collector.FAST_REST)
        collector.FAST_REST = 600
        self.fake.close()
        self.fake = FakeClient(players=150, arena=600, clock=self.clock)     # enough left to read after the rest
        self.addCleanup(self.fake.close)
        self.fake.write_lockfile(self.league_dir)
        start = self.clock.now()
        self.fake.fail = lambda path: 429 if "/v1/games/" in path and self.clock.now() < start + 60 else None
        self.run_collector(minutes=30, fast=True)
        times = [when - start for _, _, when in history(self.fake.requests)]
        resting = [b - a for a, b in zip(times, times[1:]) if 60 < a < 590]
        later = [b - a for a, b in zip(times, times[1:]) if a > 700]
        self.assertTrue(resting and later)
        self.assertGreaterEqual(min(resting), 2.0 * 0.8 - 0.001)          # the normal pace while resting
        self.assertLess(sorted(later)[len(later) // 2], 0.5)              # then fast again
        self.assertEqual(self.output.getvalue().count("fast mode rests for an hour"), 1)

    def test_the_question_defaults_to_no(self):
        for answer, expected in (("", False), ("n", False), ("no", False), ("whatever", False),
                                 ("y", True), (" Yes ", True), ("是", True)):
            asked = []
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(collector.ask_fast_mode(lambda prompt: asked.append(prompt) or answer), expected)
            self.assertEqual(asked, ["Activate fast mode? 开启快速模式？ [y/N]  No answer = normal mode / 不回答即普通模式: "])
        self.assertEqual(collector.FAST_SPEEDUP, "2-3")
        # Why: admin's exact words (3 Dec 2026) are what a volunteer reads before risking an account.
        self.assertEqual(output.getvalue(),
                         "Fast mode collects about 2-3 times faster. 快速模式的采集速度约为正常速度的 2-3 倍。\n"
                         "WARNING: Fast mode is experimental! Use it only on an account you don't mind losing. Do NOT "
                         "use it on your important accounts!\n"
                         "警告：快速模式是实验性功能！请只在可以接受丢失的账号（小号）上使用。切勿在重要账号上使用！\n")
        for words in ("unimportant", "BETA", "不重要", "测试版"):
            self.assertNotIn(words, output.getvalue())
            self.assertNotIn(words, collector.__doc__)

        def closed(prompt):
            raise EOFError
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(collector.ask_fast_mode(closed))
        with contextlib.redirect_stdout(io.StringIO()) as output:     # nobody at the PC: normal mode
            self.assertFalse(collector.ask_fast_mode(lambda prompt: None))
        self.assertIn("No answer: starting in normal mode. 无人回答：以普通模式开始。", output.getvalue())

    @unittest.skipIf(os.name == "nt", "the Windows console is read key by key; this checks the pipe version")
    def test_an_unanswered_question_gives_up_after_its_time(self):
        reader, writer = os.pipe()
        self.addCleanup(os.close, writer)
        with os.fdopen(reader, "r") as stream, unittest.mock.patch.object(sys, "stdin", stream), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            started = time.monotonic()
            self.assertIsNone(collector.timed_input("Question? ", seconds=0.2))
            self.assertLess(time.monotonic() - started, 5)
            os.write(writer, "是\n".encode("utf-8"))
            self.assertEqual(collector.timed_input("Question? ", seconds=5), "是")
        self.assertEqual(output.getvalue(), "Question? \nQuestion? ")

    def test_help_and_readmes_give_the_same_warning(self):
        with contextlib.redirect_stdout(io.StringIO()) as output, self.assertRaises(SystemExit):
            collector.main(["--help"])
        self.assertIn("collect about 2-3 times faster. " + collector.FAST_WARNING[0], " ".join(output.getvalue().split()))
        texts = {}
        for path in ("README.md", os.path.join("server", "README.md")):
            with open(os.path.join(ROOT, path), encoding="utf-8") as handle:
                texts[path] = " ".join(handle.read().split())
            self.assertNotIn("unimportant", texts[path], path)
            self.assertNotIn("never reads or sends your password or login.", texts[path], path)    # (fast mode's test)
        self.assertIn("Fast mode collects about 2-3 times faster: up to five requests a second, each sent at least "
                      "0.2 seconds after the last one was sent, not after its answer. "
                      "**%s**" % collector.FAST_WARNING[0], texts["README.md"])
        self.assertEqual(collector.FAST_MAX_FLIGHT, 4)

    def test_the_flag_turns_it_on_and_says_so_every_start(self):
        for flags, on in ((["--fast"], True), (["--no-fast"], False), ([], False)):
            with contextlib.redirect_stdout(io.StringIO()) as output:
                collector.main(["--test-run", "--minutes", "0.02", "--league-dir", self.league_dir,
                                "--data-dir", self.data_dir] + flags)
            self.assertEqual(collector.FAST_ON in output.getvalue(), on, flags)
            self.assertEqual(collector.FAST_WARNING[0] in output.getvalue(), on, flags)       # and the warning with it
            self.assertEqual(collector.FAST_WARNING[1] in output.getvalue(), on, flags)
            with open(os.path.join(self.data_dir, "collector.log"), encoding="utf-8") as handle:
                last = [line for line in handle if "fast mode: " in line][-1]
            self.assertIn("fast mode: on (experimental)" if on else "fast mode: off", last)


class Quiet(CollectorCase):
    def test_an_idle_collector_says_why_every_ten_minutes_and_does_not_repeat_its_counts(self):
        # Why: a volunteer whose collector only repeats the same counts and "nothing to read" thinks it is broken and
        # closes it (seen 2 Dec 2026), while what it needs is the reason, again, until they restart League.
        made = self.collector()
        made.output = io.StringIO()
        with contextlib.redirect_stdout(made.output):
            for at in (0, 100, 599, 600, 1300):
                self.clock.sleep(at - (self.clock.now() - self.began))
                made.remind("league_memory", lambda: "why, at %d" % at)
                made.status()
                made.last_status = float("-inf")
        lines = [line[9:] for line in made.output.getvalue().splitlines()]
        self.assertEqual([line for line in lines if line.startswith("why")], ["why, at 0", "why, at 600", "why, at 1300"])
        self.assertEqual(sum("Arena matches collected" in line for line in lines), 3)     # (0, 600 and 1300: unchanged)
        made.stats["matches"] += 1
        with contextlib.redirect_stdout(made.output):
            made.status()
        self.assertIn("1 Arena matches collected", made.output.getvalue().splitlines()[-2])   # (a change: at once)

    def setUp(self):
        super().setUp()
        self.began = self.clock.now()


class Failures(CollectorCase):
    """What the independent review found: failures must slow the collector down and never lose matches."""

    def test_dropped_connections_are_backed_off_too(self):
        self.run_collector()                                              # learn the players first
        self.fake.drop = lambda path: "match-history" in path            # the client hangs up on every request
        before = len(self.fake.requests)
        self.run_collector(minutes=120, hours_later=7, delay=45)
        times = [when for _, _, when in history(self.fake.requests[before:])]
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertLessEqual(len(times), 25)
        self.assertGreaterEqual(min(gaps), 45 * 0.8)                      # the chosen pace still applies
        self.assertGreaterEqual(max(gaps), collector.MAX_BACKOFF)

    def test_a_long_outage_loses_no_matches(self):
        down = {"on": True}
        self.fake.fail = lambda path: 503 if down["on"] and "/v1/games/" in path else None
        self.clock.at(self.clock.now() + 3 * 3600, lambda: down.update(on=False))
        made = self.run_collector(minutes=30 * 60)
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())
        self.assertEqual(made.store.count(collector.UNAVAILABLE), 0)

    def test_a_match_that_keeps_failing_is_left_to_rest(self):
        target = min(self.fake.arena_ids())
        self.fake.fail = lambda path: 500 if path.endswith("/games/%d" % target) else None
        made = self.run_collector(minutes=24 * 60)
        tries = [when for _, path, when in self.fake.requests if path.endswith("/games/%d" % target)]
        self.assertLessEqual(len(tries), 15)                              # 3 tries, then rests of 1h, 2h, 4h ...
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids() - {target})
        self.assertEqual(made.store.count(collector.UNAVAILABLE), 0)      # never written off for good

    def test_a_player_whose_list_keeps_failing_is_asked_less_and_less(self):
        self.run_collector()
        victim = self.fake.players[5]
        self.fake.fail = lambda path: 500 if victim in path else None
        before = len(self.fake.requests)
        self.run_collector(minutes=24 * 60, hours_later=7)
        times = [when for _, path, when in self.fake.requests[before:] if victim in path]
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertLessEqual(len(times), 14)                              # was 168 a day before the fix
        self.assertEqual(gaps[:5], sorted(gaps[:5]))
        self.assertGreaterEqual(max(gaps), 3600)

    def test_odd_data_from_the_client_does_not_stop_it(self):
        ids = sorted(self.fake.arena_ids())
        odd = [dict(self.fake.games[ids[0]], participantIdentities=5),
               dict(self.fake.games[ids[1]], participants=[{"participantId": 1, "stats": None}]),
               dict(self.fake.games[ids[2]], participantIdentities=[None, 7, {"player": 3}, {"player": {"puuid": 9}}]),
               "text", None, 12, []]
        for game_id, record in zip(ids, odd):
            self.fake.wrong_record[game_id] = record

        def spoil(player, page):
            return page + [{"gameId": 2 ** 70, "gameMode": "CHERRY", "gameCreation": float("inf")},
                           {"gameId": ids[10], "gameMode": "CHERRY", "platformId": "\ud800", "gameCreation": 2 ** 80},
                           {"gameId": "x", "gameMode": ["CHERRY"]}, {"gameMode": "CHERRY"}, "junk", None, 5,
                           {"gameId": True, "gameMode": "CHERRY", "queueId": {"a": 1}}]
        self.fake.list_hook = spoil
        made = self.run_collector(minutes=180)
        self.assertGreaterEqual(len(self.stored_ids(made)), len(ids) - 7)
        for name in ("out.jsonl", "out.jsonl.gz"):                        # odd characters must not break the export
            with contextlib.redirect_stdout(io.StringIO()):
                collector.export(self.data_dir, os.path.join(self.tmp.name, name))

    def test_unexpected_shapes_everywhere_do_not_crash(self):
        self.fake.list_hook = lambda player, page: {"not": "a list"}
        self.run_collector(minutes=30)
        self.fake.list_hook = lambda player, page: [[1, 2], {"gameId": 5}] * 30
        self.run_collector(minutes=30, hours_later=7)


class TestRun(CollectorCase):
    def test_writes_one_file_to_send_back(self):
        made = self.run_collector(minutes=15)
        reports = [name for name in os.listdir(self.data_dir) if name.endswith(".zip")]
        self.assertEqual(len(reports), 1)
        with zipfile.ZipFile(os.path.join(self.data_dir, reports[0])) as archive:
            lines = archive.read("matches.jsonl").decode().splitlines()
        self.assertEqual({json.loads(line)["gameId"] for line in lines}, self.stored_ids(made))
        self.assertGreater(len(lines), 10)
        self.assertIn("Please send this one file back", self.output.getvalue())

    def test_still_writes_the_file_when_no_client_was_found(self):
        os.remove(os.path.join(self.league_dir, "lockfile"))
        self.run_collector(minutes=15)
        reports = [name for name in os.listdir(self.data_dir) if name.endswith(".zip")]
        self.assertEqual(len(reports), 1)
        self.assertIn("Nothing was collected", self.output.getvalue())
        self.assertEqual(history(self.fake.requests), [])

    def test_a_crash_is_in_the_file_that_gets_sent_back(self):
        def explode(self):
            raise RuntimeError("boom for the test")
        original, collector.Collector.own_round = collector.Collector.own_round, explode
        self.addCleanup(setattr, collector.Collector, "own_round", original)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            code = collector.main(["--test-run", "--minutes", "1", "--league-dir", self.league_dir, "--data-dir", self.data_dir])
        self.assertEqual(code, 1)
        self.assertIn("Unexpected error", output.getvalue())
        reports = [name for name in os.listdir(self.data_dir) if name.endswith(".zip")]
        with zipfile.ZipFile(os.path.join(self.data_dir, reports[0])) as archive:
            self.assertIn("boom for the test", archive.read("collector.log").decode())

    def test_program_entry_point(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = collector.main(["--test-run", "--minutes", "0.05", "--league-dir", self.league_dir, "--data-dir", self.data_dir])
        self.assertEqual(code, 0)
        self.assertIn("test run", output.getvalue())
        with open(os.path.join(self.data_dir, "collector.log"), encoding="utf-8") as handle:
            text = handle.read()
        self.assertIn("first Arena match this run: platform=OC1", text)
        self.assertIn("subteamPlacement=yes", text)
        self.assertNotIn(self.fake.token, text)
        target = os.path.join(self.tmp.name, "out.jsonl")
        with contextlib.redirect_stdout(io.StringIO()):
            collector.main(["--data-dir", self.data_dir, "--export", target])
        with open(target, encoding="utf-8") as handle:
            self.assertGreaterEqual(len(handle.read().splitlines()), 1)


class Lockfile(unittest.TestCase):
    def test_reads_port_token_and_protocol(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "lockfile")
            with open(path, "w") as handle:
                handle.write("LeagueClient:100:54321:secret:https")
            lcu = collector.read_lockfile(path)
            self.assertEqual(lcu.base, "https://127.0.0.1:54321")
            for bad in ("", "LeagueClient:100", "a:b:notaport:d:https"):
                with open(path, "w") as handle:
                    handle.write(bad)
                with self.assertRaises(ValueError):
                    collector.read_lockfile(path)

    def setUp(self):
        for name in ("running_client_dirs", "installer_dirs", "installed_dirs"):     # this computer's own League, if any
            original = getattr(collector, name)
            setattr(collector, name, lambda: [])
            self.addCleanup(setattr, collector, name, original)

    def test_accepts_the_folder_its_subfolder_or_the_file(self):
        with tempfile.TemporaryDirectory() as folder:
            inner = os.path.join(folder, "LeagueClient")
            os.makedirs(inner)
            path = os.path.join(inner, "lockfile")
            open(path, "w").close()
            for given in (folder, inner, path, '"%s"' % folder):
                self.assertEqual(collector.lockfile_paths(given), ([path], False, False))

    def test_a_folder_inside_the_install_is_enough(self):
        with tempfile.TemporaryDirectory() as folder:
            install = os.path.join(folder, "WeGameApps", "英雄联盟")
            os.makedirs(os.path.join(install, "LeagueClient"))
            os.makedirs(os.path.join(install, "TCLS"))
            path = os.path.join(install, "LeagueClient", "lockfile")
            open(path, "w").close()
            launcher = os.path.join(install, "TCLS", "Client.exe")
            open(launcher, "w").close()
            for given in (install, os.path.join(install, "TCLS"), launcher, os.path.join(install, "Game")):
                self.assertEqual(collector.lockfile_paths(given)[0], [path], given)

    def test_installer_entries_are_read_as_folders(self):
        cases = {'"D:\\WeGameApps\\英雄联盟\\TCLS\\Client.exe",0': "D:\\WeGameApps\\英雄联盟\\TCLS",
                 "D:\\Games\\英雄联盟\\uninst.exe /S": "D:\\Games\\英雄联盟",
                 '"D:\\Program Files\\英雄联盟\\uninst.exe" /S': "D:\\Program Files\\英雄联盟",
                 "D:\\英雄联盟\\": "D:\\英雄联盟",
                 "C:\\Riot Games\\League of Legends\\icon.ico,-101": "C:\\Riot Games\\League of Legends",
                 "": None, "  ": None}
        for value, folder in cases.items():
            self.assertEqual(collector.folder_in(value), folder, value)

    def test_drive_search_finds_installs_by_name_or_by_the_client(self):
        with tempfile.TemporaryDirectory() as root:
            def make(*parts, program=False):
                folder = os.path.join(root, *parts)
                os.makedirs(os.path.join(folder, "LeagueClient") if program else folder, exist_ok=True)
                if program:
                    open(os.path.join(folder, "LeagueClient", "LeagueClient.exe"), "w").close()
                return folder
            wanted = {make("Games", "英雄联盟"),
                      make("Program Files (x86)", "WeGameApps", "英雄联盟"),
                      make("Stuff", "MyLoL", program=True),
                      make("Riot Games", "League of Legends")}
            make("Users", "me", "英雄联盟")                  # people's own folders are not looked in
            make("Other", "Deep", "英雄联盟")                # too deep, and not in a games folder
            self.assertEqual(set(collector.scan_drives(roots=[root])), wanted)

    def test_reads_the_port_and_password_from_the_command_line(self):
        line = ('"D:\\WeGameApps\\英雄联盟\\LeagueClient\\LeagueClientUx.exe" "--riotclient-auth-token=xyz" '
                '"--riotclient-app-port=50000" "--app-port=50123" "--remoting-auth-token=Zx_9-q" "--region=TENCENT"')
        self.assertEqual(collector.login_from_command_line(line), (50123, "Zx_9-q"))
        for bad in (None, "", "--app-port=50123", "--remoting-auth-token=abc", "--app-port=99999 --remoting-auth-token=a"):
            self.assertIsNone(collector.login_from_command_line(bad), bad)

    def test_console_and_sleep_settings_never_fail(self):
        for on in (False, True):
            collector.set_quick_edit(on)      # no console here: must quietly do nothing
        collector.keep_awake()

    @unittest.skipUnless(os.name == "nt", "asks Windows about a running program")
    def test_windows_gives_a_programs_path_and_command_line(self):
        import subprocess
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)",
                                  "--app-port=50123", "--remoting-auth-token=abc_DEF-1"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        self.assertIn(child.pid, [pid for pid, _ in collector.running_programs()])
        path, line, error = collector.query_program(child.pid, command_line=True)
        self.assertEqual(os.path.normcase(path), os.path.normcase(sys.executable))
        self.assertEqual(collector.login_from_command_line(line), (50123, "abc_DEF-1"))
        self.assertEqual(error, 0)
        self.assertIn("C:\\", collector.fixed_drives())


class HiddenClient(CollectorCase):
    """The client runs as administrator, so Windows will not say where it is."""

    def setUp(self):
        super().setUp()
        os.remove(os.path.join(self.league_dir, "lockfile"))
        self.logins = []
        for name, value in (("running_client_dirs", lambda: [None]), ("installer_dirs", lambda: []),
                            ("installed_dirs", lambda: []), ("scan_drives", lambda: []),
                            ("command_line_logins", lambda: self.logins)):
            original = getattr(collector, name)
            setattr(collector, name, value)
            self.addCleanup(setattr, collector, name, original)

    def test_connects_through_the_command_line_when_no_lockfile_is_found(self):
        self.logins = [(self.fake.port, self.fake.token, "http")]
        made = self.run_collector(minutes=10, league_dir=None)
        self.assertIn("Connected to the League client.", self.output.getvalue())
        self.assertTrue(self.stored_ids(made))

    def test_says_the_client_is_open_but_out_of_reach(self):
        made = self.run_collector(minutes=2, league_dir=None)
        self.assertIn("Windows hides the League client from the collector, because League runs as administrator.",
                      self.output.getvalue())
        self.assertIn("answer y to the administrator question", self.output.getvalue())
        self.assertNotIn("League is not open", self.output.getvalue())
        self.assertEqual(self.stored_ids(made) if made.store else set(), set())

class PlainLcu(collector.Lcu):
    """The fake client speaks plain HTTP, where the real one speaks HTTPS."""

    def __init__(self, port, token, scheme="https"):
        super().__init__(port, token, "http")


class ProgramList(unittest.TestCase):
    def test_a_size_far_beyond_the_real_list_is_not_asked_for(self):
        # Why: on some PCs Windows answered with a size the collector could not reserve, and it crashed with MemoryError.
        self.assertEqual(collector.next_table_size(1 << 20, 3 << 20), (3 << 20) + (1 << 16))
        self.assertEqual(collector.next_table_size(1 << 20, 100), 2 << 20)
        self.assertIsNone(collector.next_table_size(1 << 20, 0xFFFFFFF0))
        self.assertIsNone(collector.next_table_size(collector.TABLE_MAX_BYTES, 100))

    def test_no_memory_for_the_list_is_logged_and_counted_and_the_list_left_out(self):
        # Why: MemoryError here ended collection on three PCs (26-29 Nov 2026); unlogged, the cause would stay unseen.
        answers = [MemoryError(), MemoryError(), {1: "a program"}, MemoryError()]
        with unittest.mock.patch.object(collector, "process_table", side_effect=answers), \
                unittest.mock.patch.object(collector, "tables_without_memory", collections.Counter()), \
                unittest.mock.patch.dict(collector.noted, clear=True), \
                self.assertLogs(collector.log, "INFO") as logs:
            self.assertEqual([collector.try_process_table(purpose) for purpose in ("log", "log", "log", "search")],
                             [{}, {}, {1: "a program"}, {}])
            self.assertEqual(collector.tables_without_memory, {"log": 2, "search": 1})     # told apart
        self.assertEqual([line.split("program list for the ")[1] for line in logs.output],         # each change once
                         ["log: no memory left to read it; going on without it", "log: read",
                          "search: no memory left to read it; going on without it"])

    @unittest.skipUnless(os.name == "nt", "asks Windows")
    def test_windows_says_how_much_memory_the_pc_has(self):
        # Why: these numbers decide whether the PC or the collector runs out of memory, so a slip in reading them
        # would point at the wrong cause.
        used, ram, limit, left = collector.pc_memory()
        self.assertTrue(0 < used <= 100, used)
        self.assertGreater(ram, 1 << 30)
        self.assertTrue(ram // 2 < limit and 0 < left < limit, (ram, limit, left))


class ClientNumbers(CollectorCase):
    """The numbers that show whether League runs out of memory on a volunteer's PC, and after how much reading."""

    def test_new_matches_are_counted_in_a_fixed_amount_of_memory(self):
        # Why: the count runs for days on volunteers' PCs, so one that grew with every match would use up the memory
        # it is there to watch, and one that counted too many would hide what a new match takes.
        counter = collector.DifferentMatches()
        bits, size = counter.bits, len(counter.bits)
        self.assertEqual(size, 1 << 20)
        ids = range(7 * 10 ** 9, 7 * 10 ** 9 + 10 ** 8, 170)              # 588,000 different matches of a season
        counted = counter.add(ids)
        self.assertTrue(0.96 * len(ids) < counted <= len(ids), counted)
        self.assertEqual(counter.add(ids[:50000]), 0)                     # listed again: not new
        counter.clear()
        self.assertIs(counter.bits, bits)                                 # (no new memory is asked for)
        self.assertEqual((len(bits), any(bits)), (size, False))
        self.assertEqual(counter.add([5, 6, 5]), 2)

    def test_what_a_client_gave_starts_again_with_another_client_only(self):
        # Why: League's memory is judged by the new matches its own run gave: counted over two runs, or lost when
        # only the connection dropped, it would put a memory limit in the wrong place.
        made = self.collector(server=StubServer())
        connect = lambda: collector.read_lockfile(os.path.join(self.league_dir, "lockfile"))
        first, second, third = self.fake.players[1:4]
        lists = [set(self.fake.history[player]) for player in (first, second, third)]

        def use(lcu):
            made.last_lcu, made.lcu = made.lcu or made.last_lcu, None
            with contextlib.redirect_stdout(io.StringIO()):
                made.use_client(lcu, self.fake.me, "test")

        def read(player, took=17.0):
            listed = collector.ListRead(player, 0, 200)
            made.took = took
            made.take_list(listed, connect().get(listed.path)[1])
            return made.client_gave["listed"], made.client_gave["new"]
        use(connect())
        self.assertEqual(read(first), (len(lists[0]), len(lists[0])))
        new = len(lists[0] | lists[1])
        self.assertLess(new, len(lists[0]) + len(lists[1]))               # (they played matches together)
        self.assertEqual(read(second), (len(lists[0]) + len(lists[1]), new))
        self.assertEqual(read(first), (2 * len(lists[0]) + len(lists[1]), new))      # fetched again: listed, not new
        use(connect())                                                    # only the connection had dropped
        self.assertEqual(made.client_gave["new"], new)
        use(collector.Lcu(self.fake.port, "another-start", "http"))       # the client was started again
        self.assertEqual(made.client_gave, {})
        self.assertEqual(read(third, took=0.05), (0, 0))                  # what its saved copy holds is not new to it,
        self.assertEqual(read(third), (len(lists[2]), 0))                 # also not when it is listed afresh
        self.assertEqual(read(first)[1], len(lists[0] - lists[2]))        # the matches of before are new to it again

    def look(self, watch, *programs, left=4 << 30):
        """One look, 5 seconds later, at these programs: (process id, name, when it started, private MB, processor
        seconds), with that much memory left to the PC."""
        self.clock.sleep(5)
        table = {pid: collector.Running(pid, name, self.real_start + start, 0, size << 20, 9, cpu)
                 for pid, name, start, size, cpu in programs}
        with unittest.mock.patch.object(collector, "process_table", lambda: table), \
                unittest.mock.patch.object(collector, "pc_memory", lambda: (90, 16 << 30, 20 << 30, left)), \
                self.assertLogs(collector.log, "INFO"):
            collector.log.info("look")
            watch.look(lambda: "testing")

    def test_an_ending_of_the_client_is_counted_with_what_the_look_before_showed(self):
        # Why: these numbers are the only sign of League running out of memory on a volunteer's PC; an ending missed,
        # or given another client's numbers, would put a memory limit in the wrong place.
        made = self.collector(server=StubServer())
        watch, began = made.watch, self.clock.now()
        me, window = (os.getpid(), "collector.exe", 0, 45, 9.0), (77, "LeagueClientUx.exe", 0, 300, 70.0)
        league = lambda start, size, cpu: (4141, "LeagueClient.exe", start, size, cpu)
        self.look(watch, me, window, league(began - 6000, 900, 50.0))
        made.client_gave.update(listed=27359, new=20512)
        self.clock.sleep(12000)
        self.look(watch, me, window, league(began - 6000, 9480, 60.5), left=210 << 20)
        self.assertEqual((watch.endings, watch.peak, watch.client_cpu), (0, [45, 9480], 10.5))
        # It ends and starts again between two looks, with the same process id (and its window programs go on). Before
        # the next look this program connects to the new one, so it counts from 0 again.
        restarted = self.clock.now() + 2
        made.client_gave = collections.Counter(listed=200, new=180)
        self.look(watch, me, window, league(restarted, 600, 1.5))
        ending = [300, 9480, 210, 27359, 20512]
        self.assertEqual((watch.endings, watch.ending), (1, ending))
        self.assertEqual(watch.client_cpu, 12.0)
        report = made.pace_report()
        self.assertEqual((report["ended"], report["peak"], report["cpu"][1]), ([1] + ending, [45, 9480], 12000))
        self.assertEqual((report["pc"][3], report["client"][2], report["new"]), (210, 200, 180))
        self.look(watch, me, window, league(restarted, 600, 1.5))
        report = made.pace_report()                                       # each ending is told once
        self.assertEqual((report["ended"], report["peak"], report["cpu"][1]), ([0] * 6, [45, 600], 0))
        self.look(watch, me)                                              # this one ends (after 10 s),
        self.assertEqual((watch.endings, watch.ending), (1, [0, 600, 4096, 200, 180]))
        self.assertEqual(made.pace_report()["client"], [0, 0, 0, 0])      # (nothing is connected: nothing was given)
        self.look(watch, me, (5151, "LeagueClient.exe", self.clock.now(), 700, 1.0))      # and one this program never
        self.assertEqual((made.pace_report()["client"], made.client_gave["new"]), ([0, 0, 0, 0], 180))    # connects to
        self.look(watch, me)
        self.assertEqual((watch.endings, watch.ending), (1, [0, 700, 4096, 0, 0]))        # has none of its numbers
        self.look(watch)                                                  # a list that cannot be read is no ending,
        self.look(watch, me, (6161, "LeagueClient.exe", self.clock.now(), 700, 1.0))
        self.look(watch, left=3 << 20)
        self.assertEqual(watch.endings, 1)
        self.look(watch, me)                                              # and the memory left is that of the look
        self.assertEqual((watch.endings, watch.ending), (2, [0, 700, 3, 0, 0]))           # just before, all the same


class StopAndStart(unittest.TestCase):
    """When match lists would stop for want of memory and when they would start again (collector.MemoryLimit's
    check_limits, kept but unused since 0.3.13), look by look; and that nothing stops them now (check)."""

    def setUp(self):
        self.time = 1000.0
        self.limit = collector.MemoryLimit(lambda: self.time)

    def look(self, league=1000, left=9000, client=(4141, 5.0), seconds=5):
        """A look `seconds` later, and the check after it: whether lists may be read, and what is told (the limits
        reached, and "again" when lists start again). `league`, `left`: MB (None: not known); `client`: None: closed."""
        self.time += seconds
        pc = None if left is None else (80, 16 << 30, 24 << 30, left << 20)
        self.limit.looked(pc)
        watch = argparse.Namespace(memory=None if league is None else [30, league if client else 0, 500], pc=pc,
                                   running={client} if client else set())
        reached, again = self.limit.check_limits(watch)
        return not self.limit.stopped, sorted(reached) + ["again"] * again

    def test_since_0_3_13_nothing_stops_lists(self):
        # Why: admin, 2 Dec 2026: the limits left lone volunteers collecting nothing for hours; a big League is League's
        # problem, and a League that ends is waited for. A limit that came back by mistake would stop collection again.
        self.limit.set({"league_memory": 3072, "pc_memory": 8192})        # (whatever ArenaSweats says)
        for league, left in ((6200, 9000), (20000, 100), (None, None)):
            self.time += 5
            pc = None if left is None else (99, 16 << 30, 24 << 30, left << 20)
            self.limit.looked(pc)
            watch = argparse.Namespace(memory=None if league is None else [30, league, 500], pc=pc, running={(4141, 5.0)})
            self.assertEqual(self.limit.check(watch), (set(), False))
            self.assertEqual(self.limit.stopped, set())

    def test_after_leagues_limit_only_another_league_starts_them_again(self):
        # Why: LeagueClient keeps its memory until it ends; lists started again on the same one would go on until the
        # volunteer's League, or the whole PC, runs out of memory.
        self.assertEqual(self.look(league=6143), (True, []))
        self.assertEqual(self.look(league=6144), (False, ["league_memory"]))
        for league in (6200, 6143, 900, None):                            # told once; even if its memory fell, the same
            self.assertEqual(self.look(league=league, seconds=600), (False, []), league)      # one does not do
        self.assertEqual(self.look(client=None), (False, []))             # League is closed,
        self.assertEqual(self.look(league=6144, client=(77, 9.0)), (False, []))      # another one is as big already,
        self.assertEqual(self.look(league=900, client=(77, 9.0)), (False, []))
        self.assertEqual(self.look(league=900, left=3071, client=(77, 12.0)), (False, ["pc_memory"]))     # (the same
        self.assertEqual(self.look(league=900, left=4096, client=(77, 12.0)), (False, []))      # process id, another
        self.assertEqual(self.look(league=900, left=4096, client=(77, 12.0), seconds=119), (False, []))      # start)
        self.assertEqual(self.look(league=900, left=4096, client=(77, 12.0), seconds=1), (True, ["again"]))   # both are
        self.assertEqual(self.look(league=900, left=4096, client=(77, 12.0)), (True, []))          # clear; told once
        self.assertEqual(self.look(league=6144, client=(77, 12.0)), (False, ["league_memory"]))
        self.assertEqual(self.look(league=900, left=3072, client=(88, 20.0)), (True, ["again"]))     # (only this limit)

    def test_after_the_pcs_limit_they_start_again_after_two_steady_minutes(self):
        # Why: memory left goes up and down all the time; lists that stopped and started with it would push a PC that
        # is short of memory over the edge again and again, and fill the volunteer's window with messages.
        self.assertEqual(self.look(left=3072), (True, []))
        self.assertEqual(self.look(left=3071), (False, ["pc_memory"]))
        told = []
        for left in [3071, 3500, 4095] * 200:                             # 50 minutes up and down, never enough
            told += [self.look(left=left)]
        self.assertEqual(set(map(str, told)), {"(False, [])"})
        for _ in range(3):
            for _ in range(24):                                           # enough for nearly 2 minutes,
                self.assertEqual(self.look(left=4096), (False, []))
            self.assertEqual(self.look(left=4095), (False, []))           # but not at every look
        self.assertEqual(self.look(left=4096), (False, []))
        for _ in range(23):
            self.assertEqual(self.look(left=4096), (False, []))
        self.assertEqual(self.look(left=4096, client=(99, 50.0)), (True, ["again"]))      # (any League will do)
        self.assertEqual([self.look(left=left) for left in (3500, 3072, 3071, 9000)],     # a little less does not stop
                         [(True, []), (True, []), (False, ["pc_memory"]), (False, [])])    # them again at once

    def test_a_number_that_is_not_known_stops_nothing(self):
        # Why: where Windows does not give a number, as for a volunteer not on Windows, collection must not stop.
        for league, left in ((None, None), (None, 9000), (1000, None)):
            self.assertEqual(self.look(league, left, seconds=600), (True, []), (league, left))
        self.assertEqual(self.look(None, 3071), (False, ["pc_memory"]))   # the other limit still holds,
        self.assertEqual(self.look(None, 4096), (False, []))              # ends as always,
        self.assertEqual(self.look(None, 4096, seconds=120), (True, ["again"]))
        self.assertEqual(self.look(6144, None), (False, ["league_memory"]))
        self.assertEqual(self.look(None, None, client=(77, 9.0), seconds=600), (False, []))     # and nothing is taken
        self.assertEqual(self.look(900, None, client=(77, 9.0)), (True, ["again"]))             # for enough unseen
        self.assertEqual(self.look(900, 3071, client=(77, 9.0)), (False, ["pc_memory"]))
        self.assertEqual(self.look(900, 4096, client=(77, 9.0)), (False, []))
        self.assertEqual(self.look(900, None, client=(77, 9.0), seconds=110), (False, []))      # (2 minutes from here)
        self.assertEqual(self.look(900, 4096, client=(77, 9.0)), (False, []))
        self.assertEqual(self.look(900, 4096, client=(77, 9.0), seconds=115), (False, []))
        self.assertEqual(self.look(900, 4096, client=(77, 9.0)), (True, ["again"]))

    def test_arenasweats_can_move_the_limits_only_within_their_ranges(self):
        # Why: these limits protect volunteers' PCs; a slip in ArenaSweats' settings must never turn them off.
        limits = lambda policy: self.limit.set(policy) or (self.limit.league, self.limit.pc, self.limit.enough)
        self.assertEqual(limits({}), (6144, 3072, 4096))
        self.assertEqual(limits({"league_memory": 3072, "pc_memory": 2048}), (3072, 2048, 4096))
        self.assertEqual(limits({"league_memory": 8192, "pc_memory": 8192}), (8192, 8192, 9216))     # (above the limit)
        self.assertEqual(limits({"league_memory": 4000}), (4000, 3072, 4096))        # the other one's own again
        for league, pc in ((3071, 2047), (8193, 8193), (0, 0), (-1, -1), (10 ** 30, 10 ** 30), ("4000", "4000"), (None, None),
                           (True, True), (4000.0, 4000.5), ([4000], {"mb": 4000}), (float("inf"), float("nan"))):
            self.assertEqual(limits({"league_memory": league, "pc_memory": pc}), (6144, 3072, 4096), (league, pc))
        self.limit.set({"league_memory": 3072, "pc_memory": 8192})
        self.assertEqual(self.look(league=3072, left=8191), (False, ["league_memory", "pc_memory"]))


class ClientPrograms(CollectorCase):
    """The Tencent client: its lockfile is empty, so the port and password come from
    LeagueClientUx's command line. Windows' list of running programs is pretend here."""

    def setUp(self):
        super().setUp()
        open(os.path.join(self.league_dir, "lockfile"), "w").close()      # empty, as the Tencent client leaves it
        self.client = self.fake
        self.programs = {}
        self.start_client(4141, 4242, up=3600)
        for pid, name in ((77, "SGuard64.exe"), (78, "tcls_core.exe"), (79, "wegame.exe")):
            self.programs[pid] = collector.Running(pid, name, self.wall() - 7200, 50 << 20, 40 << 20, 300)
        self.opened, self.refuse = [], False

        def query_program(pid, command_line=False):
            self.opened.append((pid, command_line))
            if self.refuse:
                return None, None, 5
            line = "LeagueClientUx.exe --app-port=%d --remoting-auth-token=%s" % (self.client.port, self.client.token)
            return os.path.join(self.league_dir, self.programs[pid].name), line if command_line else None, 0
        for name, value in (("running_programs", lambda: [(pid, p.name) for pid, p in self.programs.items()]),
                            ("process_table", lambda: dict(self.programs)), ("query_program", query_program),
                            ("installer_dirs", lambda: []), ("installed_dirs", lambda: []),
                            ("scan_drives", lambda: []), ("Lcu", PlainLcu)):
            original = getattr(collector, name)
            setattr(collector, name, value)
            self.addCleanup(setattr, collector, name, original)
        collector.answers.clear()
        self.addCleanup(collector.answers.clear)

    def wall(self):
        return self.real_start + self.clock.now()

    def start_client(self, main_pid, window_pid, up=0):
        for pid, name, memory in ((main_pid, "LeagueClient.exe", 300), (window_pid, "LeagueClientUx.exe", 200),
                                  (window_pid + 1, "LeagueClientUxRender.exe", 100),
                                  (window_pid + 2, "LeagueClientUxRender.exe", 150)):
            self.programs[pid] = collector.Running(pid, name, self.wall() - up, memory << 20, (memory + 50) << 20, 900)

    def close_client(self):
        for pid in [pid for pid, p in self.programs.items() if p.name.lower().startswith("leagueclient")]:
            del self.programs[pid]
        self.client.close()

    def restart_client(self):
        self.close_client()
        self.client = FakeClient(clock=self.clock)
        self.addCleanup(self.client.close)
        self.start_client(5151, 5252)

    def run_logged(self, **kwargs):
        with self.assertLogs(collector.log, "INFO") as logs:
            made = self.run_collector(**kwargs)
        return made, logs.output

    def test_the_client_is_opened_once_while_it_runs(self):
        dropped = []

        def drop(path):         # the connection drops once, 2 minutes in
            if self.clock.now() > 1000 + 120 and not dropped:
                dropped.append(path)
                return True
            return False
        self.fake.drop = drop
        made = self.run_collector()
        self.assertIn("The League client closed", self.output.getvalue())
        self.assertEqual(len([r for r in self.fake.requests if r[1] == "/lol-summoner/v1/current-summoner"]), 2)
        self.assertEqual(self.opened, [(4141, False), (4242, False), (4242, True)])     # was three more each round
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())

    def test_a_restarted_client_is_read_again(self):
        self.clock.at(self.clock.now() + 120, self.restart_client)
        self.run_collector()
        self.assertEqual(self.opened, [(4141, False), (4242, False), (4242, True),
                                       (5151, False), (5252, False), (5252, True)])
        self.assertTrue(history(self.client.requests))           # collecting from the new client

    def test_a_refusal_is_asked_again_only_now_and_then(self):
        self.refuse = True
        self.addCleanup(setattr, sys, "stdin", sys.stdin)
        sys.stdin = io.StringIO()          # not a console: the collector must not stop to ask for the folder
        self.run_collector(minutes=60, league_dir=None)
        self.assertIn("Windows hides the League client from the collector", self.output.getvalue())
        self.assertLessEqual(len(self.opened), 3 * (3600 / collector.QUERY_RETRY + 1))   # was 3 every 10 seconds

    def test_a_new_program_with_the_same_process_id_is_read_again(self):
        first = {4242: collector.Running(4242, "LeagueClientUx.exe", 100.0, 0, 0, 0)}
        later = {4242: collector.Running(4242, "LeagueClientUx.exe", 200.0, 0, 0, 0)}
        for table in (first, first, later, later):
            collector.query_once(4242, command_line=True, table=table)
        self.assertEqual(self.opened, [(4242, True), (4242, True)])

    def test_the_client_is_described_every_ten_minutes(self):
        _, output = self.run_logged(minutes=35)
        lines = [line for line in output if "League client: LeagueClient pid 4141 up 1h" in line]
        self.assertGreaterEqual(len(lines), 4)
        self.assertIn("memory 300 MB, private 350 MB, 900 handles; LeagueClientUx pid 4242 up 1h", lines[-1])
        self.assertIn("2 LeagueClientUxRender programs, memory 250 MB", lines[-1])
        self.assertIn("requests to the client", lines[-1])

    def test_no_memory_for_the_program_list_does_not_end_collection(self):
        # Why: one failed read of a list kept only for the log and for finding the client ended the whole run.
        with unittest.mock.patch.object(collector, "process_table", side_effect=MemoryError), \
                unittest.mock.patch.object(collector, "tables_without_memory", collections.Counter()):
            made = self.run_collector()
            self.assertGreater(collector.tables_without_memory["log"], 100)
            self.assertGreater(collector.tables_without_memory["search"], 0)
        self.assertEqual(self.stored_ids(made), self.fake.arena_ids())      # the client was found and all was collected

    def test_memory_is_measured_and_logged(self):
        # Why: whether the client, this program or the PC runs out of memory is what these numbers are to settle.
        self.programs[os.getpid()] = collector.Running(os.getpid(), "collector.exe", self.wall(), 60 << 20, 45 << 20, 300)
        left = iter([4 << 30, 1 << 30])                 # what the PC has left: least at the second look
        pc = lambda: (80, 16 << 30, 20 << 30, next(left, 2 << 30))
        with unittest.mock.patch.object(collector, "pc_memory", pc):
            made, output = self.run_logged(minutes=5)
        self.assertEqual((made.watch.memory, made.watch.client_minutes), ([45, 350, 600], 64))
        self.assertEqual(made.watch.least_left, 1 << 30)
        lines = [line for line in output if "League client: LeagueClient pid" in line]
        self.assertIn("PC memory: 80% of 16384 MB RAM in use, 4096 MB left of the 20480 MB all programs together may "
                      "take. Collector (private 45 MB): ", lines[0])

    def test_the_moment_the_client_closes_is_logged_with_what_the_collector_was_doing(self):
        self.clock.at(self.clock.now() + 120, self.close_client)
        _, output = self.run_logged(minutes=30)
        self.assertIn("League is not open. Open League and log in", self.output.getvalue())
        closed = [line for line in output if "League client program closed" in line]
        self.assertEqual(len(closed), 1)
        for text in ("LeagueClient (pid 4141) after running 1h02m, memory 300 MB", "LeagueClientUx (pid 4242)",
                     "2 of 2 LeagueClientUxRender programs closed too", "last request to the client",
                     "Programs still running: tcls_core.exe, wegame.exe", "Crash reporters running: none"):
            self.assertIn(text, closed[0])
        gone = [line for line in output if "client gone:" in line]
        self.assertTrue(gone and "last request to the client" in gone[0], gone)
        self.assertNotIn(self.fake.token, "\n".join(output))

    @unittest.skipUnless(os.name == "nt", "reads Windows' list of running programs")
    def test_windows_list_of_programs(self):
        import subprocess
        started = time.time()
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        time.sleep(1)
        table = self.original_process_table()
        me, kid = table[os.getpid()], table[child.pid]
        self.assertEqual(os.path.normcase(kid.name), os.path.normcase(os.path.basename(sys.executable)))
        self.assertLess(abs(kid.started - started), 5)
        self.assertGreater(me.memory, 1 << 20)
        self.assertGreater(me.private, 1 << 20)
        self.assertGreater(me.handles, 0)
        begins = time.process_time()                # its processor time is the one Windows says of this program
        while time.process_time() - begins < 0.5:
            pass
        spent = self.original_process_table()[os.getpid()].cpu
        self.assertAlmostEqual(spent, time.process_time(), delta=0.2)
        self.assertGreater(spent - me.cpu, 0.3)

    original_process_table = staticmethod(collector.process_table)


class PlainSgp(collector.Sgp):
    """The fake match-history server speaks plain HTTP, where the real one speaks HTTPS."""
    scheme = "http"


class DirectCase(CollectorCase):
    """Fast mode's test of the game's own match-history server (collector.Probe), against FakeSgp on 127.0.0.1, which
    stands in for the table's host for OC1 here."""

    def setUp(self):
        super().setUp()
        self.fake.close()
        self.fake = FakeClient(players=30, arena=150, other=2, clock=self.clock)
        self.addCleanup(self.fake.close)
        self.fake.write_lockfile(self.league_dir)
        self.sgp = FakeSgp(self.fake)
        self.addCleanup(self.sgp.close)
        for name, value in (("Sgp", PlainSgp), ("SGP_HOSTS", {"OC1": "127.0.0.1"}), ("SGP_PORT", self.sgp.port)):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        self.fake.edges = {"league_edge": "https://127.0.0.1:%d" % self.sgp.port,
                           "player_platform_edge": "https://apse1-red.pp.sgp.pvp.net"}
        self.other = max(self.fake.players[1:], key=lambda p: len(self.fake.history[p]))    # in 50 Arena matches or more
        self.asked_at = []                  # when each request reached the match-history server (pretend time)
        self.answer = lambda path: None     # what it answers instead, (status, body), or None

        def fail(path):
            self.asked_at.append(self.clock.now())
            return self.answer(path)
        self.sgp.fail = fail

    def probe(self, platform="OC1", other=True, **options):
        lcu = PlainLcu(self.fake.port, self.fake.token)
        made = collector.Probe(lcu, platform, self.fake.me, self.other if other else None, sleep=self.clock.sleep,
                               clock=self.clock.now, **options)
        return made.run()

    def secrets(self):
        """What must never leave the PC: the login token, the client's other token and password, and player ids."""
        return [self.fake.access_token, "entitlements-" + self.fake.token, self.fake.token] + self.fake.players


class Direct(DirectCase):
    def test_a_test_asks_six_times_at_most_one_at_a_time_and_its_result_holds_no_login_or_id(self):
        # Why: the login token is the volunteer's account; an id or a token in what is sent would leak it for good.
        collector.SGP_HOSTS["HN1"] = "localhost"                 # the client's settings name another of the table's hosts
        self.fake.edges["league_edge"] = "https://localhost:%d" % self.sgp.port
        result = self.probe()
        asked = [(headers["Host"].split(":")[0], path.split("SUMMARY")[1]) for path, headers in self.sgp.requests]
        self.assertEqual(asked, [("127.0.0.1", "?startIndex=0&count=20"), ("127.0.0.1", "?startIndex=0&count=20&tag=q_1750"),
                                 ("127.0.0.1", "?startIndex=0&count=50&tag=q_1750"),
                                 ("127.0.0.1", "?startIndex=50&count=50&tag=q_1750"),
                                 ("localhost", "?startIndex=0&count=20"), ("localhost", "?startIndex=0&count=20&tag=q_1750")])
        self.assertEqual(len(asked), collector.PROBE_REQUESTS)
        gaps = [b - a for a, b in zip(self.asked_at, self.asked_at[1:])]
        self.assertGreaterEqual(min(gaps), collector.SGP_GAP)
        for _, headers in self.sgp.requests:            # the token goes to the match-history server, with League's label
            self.assertEqual(headers["Authorization"], "Bearer " + self.fake.access_token)
            self.assertEqual(headers["User-Agent"], "LeagueOfLegendsClient/16.23.843.1362 (rcp-be-lol-match-history)")
        for method, path, _ in self.fake.requests:      # and the League client is only read, at allowed addresses
            self.assertEqual(method, "GET")
            self.assertTrue(any(p.fullmatch(path) for p in collector.LCU_ALLOWED), path)
        self.assertEqual([entry["status"] for entry in result["requests"]], [200] * 6)
        self.assertEqual(result["requests"][2]["games"], 50)
        self.assertEqual((result["requests"][1]["queues"], result["requests"][1]["players"]), ([1750], [16]))
        self.assertEqual(result["token"], {"status": 200, "issuer": "entitlements.auth.riotgames.com",
                                           "length": len(self.fake.access_token), "minutes_left": 59})
        self.assertEqual([(entry["host"], entry["in_table"]) for entry in result["config"]],
                         [("localhost", True), ("apse1-red.pp.sgp.pvp.net", False)])
        text = json.dumps(result)
        for secret in self.secrets() + [str(game_id) for game_id in self.fake.games]:
            self.assertNotIn(secret, text)

    def test_only_the_tables_hosts_are_ever_asked(self):
        # Why: the login token must reach the game's own server and nothing else, whatever the client or anyone says.
        self.fake.edges = {"league_edge": "https://evil.example:21019", "player_platform_edge": "https://localhost:1"}
        result = self.probe(platform="EUW1")
        self.assertEqual((self.sgp.requests, result["hosts"]), ([], []))
        self.assertEqual([entry["in_table"] for entry in result["config"]], [False, False])
        collector.SGP_HOSTS = {"HN1": "hn1-k8s-sgp.lol.qq.com"}
        self.assertEqual(collector.sgp_place("HN1"), ("hn1-k8s-sgp.lol.qq.com", collector.SGP_PORT))
        self.assertIsNone(collector.sgp_place("OC1"))
        self.assertIsNone(collector.sgp_place("OC1", "evil.example"))
        self.assertIsNone(collector.sgp_place("HN10", "apse1-red.pp.sgp.pvp.net"))
        self.assertEqual(collector.sgp_place("OC1", "apse1-red.pp.sgp.pvp.net"), ("apse1-red.pp.sgp.pvp.net", 443))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            collector.main(["--sgp-test-host", "evil.example", "--test-run"])
        sgp = PlainSgp("127.0.0.1", self.sgp.port, PlainLcu(self.fake.port, self.fake.token))
        before = len(self.fake.requests)
        for path in ("/match-history-query/v1/products/lol/player/%s/SUMMARY?startIndex=0&count=51" % self.fake.me,
                     "/match-history-query/v1/products/lol/player/%s/SUMMARY?startIndex=0&count=20&tag=q_420" % self.fake.me,
                     "/match-history-query/v1/products/lol/player/../SUMMARY?startIndex=0&count=20",
                     "/match-history-query/v1/products/lol/%s_1/DETAILS" % self.fake.platform):
            with self.assertRaises(ValueError):
                sgp.get(path)
        self.assertEqual((len(self.fake.requests), self.sgp.requests), (before, []))    # not even the token was read

    def test_error_texts_lose_anything_like_a_login_or_an_id_and_an_expired_token_is_read_again_once(self):
        # Why: an error text is sent on as it came; a server that echoes the token or an id must not leak it through us.
        self.assertEqual(collector.scrub("INVALID_PLAYER_SESSION: Jwt is expired for eyJhbGciOi.eyJzdWIi.c2lnbmF0dXJl "
                                         "player 6f1d3c5e-0a1b-4c2d-8e9f-0123456789ab", "secret"),
                         "INVALID_PLAYER_SESSION: Jwt is expired for [x] player [x]")
        self.assertEqual(collector.scrub("a\x00b secret " + "x" * 300, "secret"), "a b [x] [x]")
        self.sgp.expire = 1
        self.answer = lambda path: (400, {"message": "A newer more recent session (%s, token %s, id %s)" % (
            "INVALID_PLAYER_SESSION", self.fake.access_token, self.fake.me), "pid": self.other}) if "tag" in path else None
        result = self.probe()
        self.assertEqual([(entry["request"], entry["status"]) for entry in result["requests"]],
                         [("own", 401), ("own_again", 200), ("own_arena", 400), ("own_arena_again", 400),
                          ("other_arena", 400), ("other_arena_again", 400)])      # six at most, retries included
        self.assertIn("INVALID_PLAYER_SESSION", result["requests"][2]["body"])
        text = json.dumps(result)
        for secret in self.secrets():
            self.assertNotIn(secret, text)

    def test_a_game_starting_stops_the_test(self):
        # Why: "never while you play" is the collector's first promise, and the test runs beside collecting.
        def start_a_game(path):
            self.fake.phase = "ChampSelect"
        self.answer = start_a_game
        result = self.probe()
        self.assertEqual((len(self.sgp.requests), result["stopped"]), (1, "busy"))
        self.fake.phase = "InProgress"
        self.sgp.requests.clear()
        self.assertEqual((self.probe()["stopped"], self.sgp.requests), ("busy", []))
        self.fake.phase = "None"
        self.assertEqual((self.probe(busy=lambda: True)["stopped"], self.sgp.requests), ("busy", []))

    def test_a_busy_server_is_given_longer_and_longer_and_too_many_requests_ends_it(self):
        self.answer = lambda path: (503, {"message": "UPSTREAM_RESPONSE_TIMEOUT"})
        result = self.probe()
        self.assertEqual([entry["status"] for entry in result["requests"]], [503] * collector.PROBE_FAILURES)
        gaps = [b - a for a, b in zip(self.asked_at, self.asked_at[1:])]
        self.assertEqual([round(gap) for gap in gaps], [collector.SGP_REST, 2 * collector.SGP_REST])
        self.sgp.requests.clear()
        self.answer = lambda path: (429, {"message": "slow down"})
        self.assertEqual([entry["status"] for entry in self.probe()["requests"]], [429])
        self.answer = lambda path: None
        self.fake.edges.clear()
        self.fake.close()                                   # a client that closes: the test ends, and says why
        self.assertEqual(self.probe()["stopped"], "client_gone")


class StubServer:
    """Stands in for ArenaSweats: answers every check-in and keeps what each one said."""

    def __init__(self):
        self.key, self.state, self.detail, self.told, self.fast, self.problem, self.pace = (
            "as_" + "k" * 30, "starting", "", None, False, [], None)
        self.calls = []

    def call(self, method, path, payload=None, timeout=30):
        self.told = (self.state, self.detail)
        self.calls.append((path, self.state, self.detail))
        return 200, {"enabled": True} if path == "/v1/policy" else {"games": [], "players": [], "wait": 600}, 0


class WorkStub(StubServer):
    """Stands in for ArenaSweats handing out work: each request for more work gets the next of `rounds`, then
    nothing. Keeps every match-list report sent back, with the pretend time it arrived."""

    def __init__(self, rounds, now):
        super().__init__()
        self.rounds, self.now, self.reports = list(rounds), now, []

    def call(self, method, path, payload=None, timeout=30):
        if path != "/v1/work":
            return super().call(method, path, payload, timeout)
        self.reports += [(self.now(), report) for report in payload["reports"]]
        work = self.rounds.pop(0) if self.rounds and payload["more"] else {}
        return 200, dict({"games": [], "players": [], "wait": 600, "lease": 900, "policy": {"enabled": True}}, **work), 0


class DeepLists(CollectorCase):
    """A player's list read as one block of up to MAX_BLOCK matches, which a client can take a minute to answer (it
    lists 200 at most: fake_lcu.LIST_MAX). The client's answers take pretend time here (PretendFlights)."""

    def setUp(self):
        super().setUp()
        self.heavy = self.fake.players[5]
        for n in range(1100):                       # a player with a long history: over 1,000 matches
            self.fake.add_game("CLASSIC", 420, [self.heavy, self.fake.players[6]], age_seconds=600 + 60 * n)
        self.fake.delay = lambda path: 0.08
        self.fake.entry_seconds = 0.25              # the slowest client measured (OC1): a list of 200 takes 50 s

    def run_with_work(self, minutes, fast=False):
        """Run a collector that ArenaSweats hands the heavy player's whole list (it names more than MAX_BLOCK)."""
        self.server = WorkStub([{"players": [{"puuid": self.heavy, "job": "deep", "since": 0, "count": 5000}]}],
                               self.clock.now)
        made = self.collector(minutes=minutes, server=self.server, fast=fast)
        made.flights = PretendFlights(self.clock, self.fake)
        self.output = io.StringIO()
        with self.assertLogs(collector.log, "INFO") as self.logs, contextlib.redirect_stdout(self.output):
            made.run()
        return made

    def heavy_lists(self):
        return [path for _, path, _ in self.fake.requests if self.heavy in path]

    def test_a_list_of_1000_that_takes_minutes_is_neither_cut_short_nor_taken_for_trouble(self):
        # Why: a long list that timed out or looked like a struggling client would fail every deep read, or slow every
        # collector down, without anyone seeing why.
        self.assertEqual(collector.MAX_BLOCK, 1000)
        timeout = collector.ListRead(self.heavy, 0, 1000).timeout
        self.assertEqual((collector.ListRead(self.heavy, 0, 20).timeout, collector.ListRead(self.heavy, 0, 200).timeout,
                          timeout), (20, 83, 360))
        self.assertGreaterEqual(timeout, 1.4 * 1000 * self.fake.entry_seconds)     # room to spare on the slowest client
        self.assertGreaterEqual(collector.ListRead(self.heavy, 0, 200).timeout, 1.4 * 200 * self.fake.entry_seconds)
        for fast in (False, True):
            self.fake.forget()
            self.fake.requests.clear()
            self.data_dir = os.path.join(self.tmp.name, "data-%s" % fast)
            os.makedirs(self.data_dir)
            made = self.run_with_work(10, fast=fast)
            self.assertEqual(self.heavy_lists(), ["/lol-match-history/v1/products/lol/%s/matches?begIndex=0&endIndex=999"
                                                  % self.heavy])        # one request for all of it
            (report,) = [report for _, report in self.server.reports if report["puuid"] == self.heavy]
            self.assertEqual((report["asked"], report["listed"], report["failed"], report["took"]),
                             (1000, 200, False, 50.08))                 # (no client lists more than 200)
            self.assertEqual((made.stats["failed"], made.failures, made.fast_on), (0, 0, fast))
            self.assertFalse([line for line in self.logs.output if "down to" in line or "rests for an hour" in line])
            self.assertNotIn("struggling", self.output.getvalue())

    def test_a_game_that_starts_while_a_long_list_is_on_its_way_stops_everything(self):
        # Why: "never while you play" is the collector's first promise, and a list of 1,000 is on its way for minutes.
        start = self.clock.now()
        self.clock.at(start + 30, lambda: setattr(self.fake, "phase", "ChampSelect"))     # the list takes 50 s
        self.clock.at(start + 600, lambda: setattr(self.fake, "phase", "None"))
        self.run_with_work(15, fast=True)
        times = [when - start for _, _, when in history(self.fake.requests)]
        self.assertFalse([when for when in times if 30 + 5 <= when < 600 + collector.RESUME_GRACE - 5])
        self.assertEqual(len(self.heavy_lists()), 2)            # dropped unanswered, then asked again after the game
        reports = [(when - start, report) for when, report in self.server.reports if report["puuid"] == self.heavy]
        self.assertEqual(len(reports), 1)                       # the first answer was not taken in:
        self.assertGreater(reports[0][0], 600)
        self.assertEqual((reports[0][1]["listed"], reports[0][1]["failed"]), (200, False))

    def test_fast_mode_holds_lists_by_the_matches_in_them_not_by_their_number(self):
        # Why: work held longer than its time is handed to another collector as well, so deep lists must not be taken
        # on faster than the client can read them.
        made = self.collector(server=StubServer(), fast=True)
        players, games = self.fake.players, sorted(self.fake.arena_ids())

        def hold(lists, size, matches=0):
            made.todo = collections.deque([collector.ListRead(p, 0, size) for p in players[:lists]]
                                          + [collector.MatchFetch(g) for g in games[:matches]])
            return made.list_room(), made.wants_work()
        self.assertEqual(hold(2, 1000), (0, True))             # (few matches left: it asks for matches only)
        self.assertEqual(hold(1, 1000, matches=10), (9, False))      # 80 s of reading or more: no need to ask ahead
        self.assertEqual(hold(4, 200, matches=10), (6, True))        # lists of 200, as before
        self.assertEqual(hold(10, 200), (0, True))
        self.assertEqual(made.work_request()["lists"], 0)
        self.assertEqual([hold(0, 200, matches)[1] for matches in (5, 6, 30)], [True, True, True])      # no lists are
        self.assertEqual(made.work_request()["lists"], 10)                                        # held: it asks for some,
        made.limit.stopped.add("league_memory")                           # but not while they are stopped: then only
        self.assertEqual([hold(0, 200, matches)[1] for matches in (5, 6, 30)], [True, False, False])    # when few
        self.assertEqual(made.work_request()["lists"], 0)                 # matches are left, or it would ask all the time


class Windows(CollectorCase):
    """From 0.3.11 a list is read from the place ArenaSweats names ("begin"), so that places further down a list than
    its latest 200 can be read. A client's first request for a player may start at any place and lists 200 at most;
    every later request for that player gets the copy that request made, and the answer says which places it holds
    (measured on OC1, 27 Nov 2026; fake_lcu copies it)."""

    def setUp(self):
        super().setUp()
        self.fake.close()
        self.fake = FakeClient(players=30, arena=400, other=5, clock=self.clock)    # lists of about 260 matches
        self.fake.write_lockfile(self.league_dir)
        self.made = self.collector(server=StubServer())
        self.made.lcu = collector.read_lockfile(os.path.join(self.league_dir, "lockfile"))

    def places(self, puuid, first, last):
        """The match ids at those places of a player's list (0: the latest)."""
        return sorted(self.fake.history[puuid], key=lambda i: -self.fake.games[i]["gameCreation"])[first:last + 1]

    def read(self, puuid, begin, count, data=None):
        """Hand the collector one list to read, from `begin`, as ArenaSweats does; read it and return (the address
        asked for, the report). `data`: the client's answer instead of asking it."""
        self.made.take_work({"games": [], "lease": 900, "players": [
            {"puuid": puuid, "job": "j%d" % begin, "since": 0, "begin": begin, "pages": 1, "count": count}]})
        read = self.made.todo.pop()
        self.made.take_list(read, data if data is not None else self.made.lcu.get(read.path, read.timeout)[1])
        self.made.report_list(read)
        return read.path.split("?")[1], self.made.reports[-1]

    def test_the_fake_client_answers_as_a_real_one_was_measured(self):
        # Why: every test of reading from a place relies on this stand-in giving what a real client gave, copy and all.
        a, b, c = self.fake.players[1:4]
        get = lambda puuid, first, last: self.made.lcu.get(
            "/lol-match-history/v1/products/lol/%s/matches?begIndex=%d&endIndex=%d" % (puuid, first, last))[1]["games"]
        answer = get(a, 0, 399)                                           # asked for 400: lists 200, says 0-399
        self.assertEqual((answer["gameIndexBegin"], answer["gameIndexEnd"], answer["gameCount"]), (0, 399, 200))
        answer = get(b, 200, 399)                                         # a first request may start anywhere
        self.assertEqual([game["gameId"] for game in answer["games"]], self.places(b, 200, 399))
        again = get(b, 0, 199)                                            # later ones get the copy, as it was
        self.assertEqual((again["gameIndexBegin"], again["gameIndexEnd"], again["games"]),
                         (200, 399, answer["games"]))
        self.assertEqual(get(c, 0, 19)["games"], get(c, 20, 39)["games"])

    def test_a_list_is_read_from_the_place_named_and_its_places_are_reported(self):
        # Why: ArenaSweats moves a list's next window on by these reports; places misread or misreported would skip
        # matches for good, or read the same ones again for nothing.
        puuid = self.fake.players[4]
        length = len(self.fake.history[puuid])
        self.assertTrue(220 < length < 400, length)
        path, report = self.read(puuid, 200, 200)
        self.assertEqual(path, "begIndex=200&endIndex=399")
        listed = [self.fake.games[i] for i in self.places(puuid, 200, 399)]
        self.assertEqual((report["begin"], report["asked"], report["listed"], report["window"], report["cached"]),
                         (200, 200, length - 200, [200, 399], False))
        self.assertEqual(report["oldest"], listed[-1]["gameCreation"])
        self.assertEqual(sorted(report["ids"]), sorted(g["gameId"] for g in listed if g["gameMode"] == "CHERRY"))
        self.assertEqual(report["next"], 0)                               # fewer than asked: the list's end
        path, report = self.read(self.fake.players[5], 0, 200)            # from the top, as before
        self.assertEqual((path, report["window"], report["cached"], report["listed"]),
                         ("begIndex=0&endIndex=199", [0, 199], False, 200))
        self.assertEqual(self.made.work_request()["windows"], 1)          # and ArenaSweats is told it reads from a place

    def test_an_answer_from_the_clients_copy_of_other_places_is_reported_as_such(self):
        # Why: the client answers every request after the first for a player with that first one's copy; taken for the
        # places asked for, a window would be marked read that never was, and its matches never collected.
        puuid = self.fake.players[6]
        self.read(puuid, 0, 200)                                          # this client now holds places 0-199
        top = self.places(puuid, 0, 199)
        _, report = self.read(puuid, 200, 200)
        self.assertEqual((report["window"], report["cached"], report["listed"], report["next"]), ([0, 199], True, 200, 0))
        self.assertEqual(sorted(report["ids"]), sorted(i for i in top if self.fake.games[i]["gameMode"] == "CHERRY"))
        self.assertEqual(self.read(puuid, 0, 40)[1]["cached"], True)      # more places than asked for: the copy too
        other = self.fake.players[7]
        self.read(other, 0, 20)
        self.assertEqual(self.read(other, 0, 200)[1]["cached"], False)    # fewer, from the same place: maybe the list's
        # end, as before (that copy is told by how fast it came)
        games = [self.fake.summary(i, puuid) for i in top[:3]]            # an answer that does not say its places:
        self.assertEqual(self.read(puuid, 0, 200, {"games": {"games": games}})[1]["window"], [0, -1])
        self.assertEqual(self.read(puuid, 0, 200, {"games": {"games": games}})[1]["cached"], False)   # from the top, as
        self.assertEqual(self.read(puuid, 200, 200, {"games": {"games": games}})[1]["cached"], True)  # before; further
        # down, nobody can tell it holds those places, so it is not taken for them


class AdminRights(CollectorCase):
    """At start, on Windows, the collector asks whether to run as administrator (the Chinese client needs it).
    Windows' permission box, the console and the game program are pretend here."""

    def setUp(self):
        super().setUp()
        self.outcomes, self.starts, self.saved, self.asked, self.waited = [], [], {}, [], []
        self.answer, self.console, self.elevated, self.config = None, True, False, {}

        def start_elevated(args):
            self.starts.append(list(args))
            return self.outcomes.pop(0)

        def save_config(**values):
            self.saved.update(values)
            for name in [name for name, value in self.saved.items() if value is None]:
                del self.saved[name]

        def timed_input(prompt, seconds=10):
            self.asked.append(prompt)
            self.waited.append(seconds)
            return self.answer
        for name, value in (("start_elevated", start_elevated), ("save_config", save_config),
                            ("timed_input", timed_input), ("answerable", lambda: self.console),
                            ("is_elevated", lambda: self.elevated), ("game_running", lambda: False),
                            ("load_config", lambda folder: dict(self.config, **self.saved))):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        collector.ask_admin.__defaults__ = (collector.timed_input,)
        self.addCleanup(setattr, collector.ask_admin, "__defaults__", (self.original_timed_input,))

    original_timed_input = staticmethod(collector.timed_input)

    def start(self, *flags):
        """main() as a helper starts it; returns (exit code, what the window showed)."""
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = collector.main(["--test-run", "--minutes", "0.01", "--data-dir", self.data_dir] + list(flags))
        return code, output.getvalue()

    def test_yes_is_remembered_and_starts_it_as_administrator(self):
        # Why: the Chinese client can only be read as administrator; a yes that is lost or loops leaves nothing.
        self.answer, self.outcomes = "y", ["started"]
        code, text = self.start()
        self.assertEqual(code, 0)
        self.assertEqual(self.saved, {"admin": True})
        self.assertEqual(self.starts, [["--test-run", "--minutes", "0.01", "--data-dir", self.data_dir, "--elevated"]])
        self.assertIn("Run the collector as administrator? Your yes is remembered. [y/N]", text)
        self.assertEqual(self.waited, [collector.ADMIN_SECONDS])        # it waits 30 s for an answer, not 10
        self.assertNotIn("ArenaSweats collector", text)                 # nothing else ran in this copy
        self.outcomes = ["started"]
        code, text = self.start()                                       # a later start: no question
        self.assertEqual(len(self.asked), 1)
        self.assertIn("Starting as administrator, as you chose: Windows hides League from it otherwise.", text)
        self.assertEqual(len(self.starts), 2)

    def test_no_or_no_answer_runs_as_it_is_and_asks_again_next_time(self):
        # Why: a no must never start anything as administrator, and must not be remembered.
        for answer in ("n", "", None):
            self.answer = answer
            code, text = self.start()
            self.assertEqual((code, self.starts, self.saved), (0, [], {}), answer)
            self.assertIn("ArenaSweats collector", text)
        self.assertEqual(len(self.asked), 3)
        self.assertIn("No answer: running without administrator rights.", text)

    def test_yes_then_windows_declines_is_not_remembered(self):
        # Why: a yes Windows refused must not leave every later start asking Windows by itself.
        self.answer, self.outcomes = "y", ["declined"]
        code, text = self.start()
        self.assertEqual(self.saved, {})
        self.assertIn("Windows did not start it as administrator, so it runs without administrator rights this "
                      "time and asks again at the next start.", text)
        self.assertIn("ArenaSweats collector", text)
        self.answer = "n"
        self.start()
        self.assertEqual(len(self.asked), 2)                            # asked again

    def test_no_question_as_administrator_or_without_a_console(self):
        # Why: a copy already running as administrator must not start another, and nobody can answer without a console.
        self.elevated = True
        self.start()
        self.console, self.elevated = False, False
        self.start()
        self.assertEqual((self.asked, self.starts), ([], []))

    def test_no_admin_forgets_the_saved_yes(self):
        # Why: the helper needs a way back that works without editing files.
        self.config = {"admin": True}
        code, text = self.start("--no-admin")
        self.assertEqual((self.starts, self.asked), ([], []))
        self.assertIn("Forgot the choice to start as administrator.", text)
        self.assertEqual(self.saved, {})

    def test_a_saved_yes_waits_for_the_match_to_end(self):
        # Why: Windows' permission box covers the whole screen and must never interrupt a match.
        playing = [True, True, False]
        self.addCleanup(setattr, collector, "game_running", collector.game_running)
        collector.game_running = lambda: playing.pop(0)
        self.outcomes, waits = ["started"], []
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(collector.become_admin(["--fast"], sleep=waits.append), "started")
        self.assertEqual((waits, self.starts), ([5], [["--fast", "--elevated"]]))
        self.assertIn("A match is on", output.getvalue())

    def start_packaged(self, latest_release):
        """start() as the packaged Windows program does it, with this update check. Returns (exit code, what the window
        showed, seconds until the question, seconds in all, the newer version offered or None)."""
        class WindowsOs:                    # this computer's os, but named as Windows' until the update offer
            name = "nt"

            def __getattr__(self, name):
                return getattr(os, name)

        class Console(io.StringIO):
            def isatty(self):
                return True
        offer, offered, asked_at, began = collector.offer_update, [], [], time.monotonic()

        def offer_update(url, check):
            collector.os = os               # from here on, what really runs here
            return offer(url, check, ask=lambda prompt: offered.append(prompt) or "n", spawn=self.fail)

        def ask_admin():
            asked_at.append(time.monotonic() - began)
            time.sleep(0.3)                 # the time it takes to read it: the check fails or answers meanwhile
            return self.answer == "y"
        with contextlib.ExitStack() as stack:
            for target, name, value in ((sys, "frozen", True), (sys, "stdin", Console("\n")),
                                        (collector, "os", WindowsOs()), (collector, "offer_update", offer_update),
                                        (collector, "ask_admin", ask_admin), (collector, "latest_release", latest_release),
                                        (collector, "remove_old_program", lambda: None)):
                stack.enter_context(unittest.mock.patch.object(target, name, value, create=True))
            errors = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
            code, text = self.start()
        return code, text + errors.getvalue(), asked_at, time.monotonic() - began, offered

    def test_the_early_update_check_never_holds_up_the_question_the_start_or_the_end(self):
        # Why: a check that hangs or fails while the question is on the screen must never keep anybody from answering,
        # starting or leaving: everyone who starts the program gets it, and nobody who gives up tells us why.
        self.addCleanup(collector.early_notes.clear)
        self.addCleanup(collector.log.removeHandler, collector.early_log)
        over, checks = threading.Event(), []
        self.addCleanup(over.set)

        def hangs(url):
            checks.append(url)
            over.wait(60)

        def fails(url):
            checks.append(url)
            collector.log.warning("something to note")
            raise OSError("no network")

        def newer(url):
            checks.append(url)
            return {"version": "99.0.0", "sha256": "0" * 64, "url": url + "/download/x.exe"}

        self.answer, self.outcomes = "y", ["started"]                   # yes: this copy ends at once
        code, text, asked_at, took, offered = self.start_packaged(hangs)
        self.assertEqual((code, len(checks), offered), (0, 1, []))
        self.assertLess(asked_at[0], 2)
        self.assertLess(took, 5)
        self.saved.clear()
        self.answer = "n"
        with unittest.mock.patch.object(collector, "CHECK_SECONDS", 0.5):       # no: it starts without the answer
            code, text, asked_at, took, offered = self.start_packaged(hangs)
        self.assertEqual((code, len(checks), offered), (0, 2, []))
        self.assertLess(asked_at[0], 2)
        self.assertLess(took, 20)
        self.assertIn("ArenaSweats collector", text)
        code, text, _, _, offered = self.start_packaged(fails)
        self.assertEqual((code, len(checks), offered), (0, 3, []))
        self.assertTrue(text.startswith("ArenaSweats collector"), text)         # nothing of it was shown
        with open(os.path.join(self.data_dir, "collector.log"), encoding="utf-8") as handle:
            logged = handle.read()
        self.assertIn("something to note", logged)                              # it is in the log file instead
        self.assertIn("update check got no answer: no network", logged)
        code, text, _, _, offered = self.start_packaged(newer)
        self.assertEqual((code, len(checks), len(offered)), (0, 4, 1))          # one check, and its answer is used
        self.assertIn("A new version of the collector is available: 99.0.0", text)

    def test_hidden_league_after_a_no_only_says_what_to_do(self):
        # Why: during a run nothing may pop up or wait for typing; the helper is told how to collect instead.
        os.remove(os.path.join(self.league_dir, "lockfile"))
        for name, value in (("running_client_dirs", lambda: [None]), ("command_line_logins", lambda: []),
                            ("scan_drives", lambda roots=None, seconds=0: [])):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        seen = []
        made = self.collector(minutes=5, league_dir=None, admin_start="no")
        made.heartbeat = lambda state, detail="": seen.append(detail)
        self.output = io.StringIO()
        with contextlib.redirect_stdout(self.output):
            made.run()
        text = self.output.getvalue()
        self.assertIn("Windows hides the League client from the collector, because League runs as administrator.", text)
        self.assertIn("To collect: close this window, start the collector again and answer y to the administrator "
                      "question.", text)
        self.assertIn("在询问是否以管理员身份运行时回答 y", text)
        self.assertEqual((self.starts, self.asked), ([], []))
        self.assertEqual(seen[-1], "path_hidden.lock_none.cmd_none.admin_no")


def make_shortcut(path, target=None, start_in=None):
    """A Windows shortcut (.lnk) as Windows writes one: the target's path in its LinkInfo (as Unicode), and/or a
    'Start in' folder."""
    flags = 0x80 | (0x02 if target else 0) | (0x10 if start_in else 0)
    data = (76).to_bytes(4, "little") + bytes(16) + flags.to_bytes(4, "little") + bytes(52)
    if target:
        wide = target.encode("utf-16-le") + b"\0\0"
        volume = (16).to_bytes(4, "little") + bytes(12)
        offsets = [0x24, 0x24 + 16, 0, 0x24 + 17, 0x24 + 18, 0x24 + 18 + len(wide)]   # volume, path, -, suffix ...
        body = volume + b"\0" + b"\0" + wide + b"\0\0"
        head = (0x24 + len(body)).to_bytes(4, "little") + (0x24).to_bytes(4, "little") + (1).to_bytes(4, "little")
        data += head + b"".join(offset.to_bytes(4, "little") for offset in offsets) + body
    if start_in:
        data += len(start_in).to_bytes(2, "little") + start_in.encode("utf-16-le")
    with open(path, "wb") as handle:
        handle.write(data + bytes(4))


class PastedFolders(unittest.TestCase):
    """Whatever form a helper pastes League's place in, it leads to the install."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.install = os.path.join(self.root, "WeGameApps", "英雄联盟（含经典模式）")
        for folder, program in (("LeagueClient", "LeagueClient.exe"), ("LeagueClient", "LeagueClientUx.exe"),
                                ("Game", "League of Legends.exe"), ("Launcher", "Client.exe")):
            os.makedirs(os.path.join(self.install, folder), exist_ok=True)
            open(os.path.join(self.install, folder, program), "w").close()
        open(os.path.join(self.install, "LeagueClient", "lockfile"), "w").close()

    def found(self, text):
        return collector.find_install(text)

    def test_the_install_a_folder_in_it_or_a_folder_one_or_two_above_it(self):
        # Why: a helper whose paste is not understood cannot collect, and most will not try twice.
        for place in (self.install, os.path.join(self.install, "LeagueClient"), os.path.join(self.install, "Game"),
                      os.path.join(self.install, "Launcher"), os.path.join(self.root, "WeGameApps"), self.root):
            self.assertEqual(self.found(place), (self.install, None), place)

    def test_only_league_named_folders_with_leagues_files_are_found_below(self):
        # Why: a folder that merely looks like League's must never be taken for it.
        other = os.path.join(self.tmp.name, "other")
        for name in ("英雄联盟", "LOL", "League of Legends", "Lollipop"):
            os.makedirs(os.path.join(other, name, "LeagueClient"))
        open(os.path.join(other, "LOL", "LeagueClient", "LeagueClient.exe"), "w").close()      # only LOL has a file
        open(os.path.join(other, "Lollipop", "LeagueClient", "LeagueClient.exe"), "w").close()
        self.assertEqual(self.found(other), (os.path.join(other, "LOL"), None))

    def test_a_file_in_it(self):
        # Why: "Open file location" and copying a program's path give a file, not a folder.
        for name in ("LeagueClient/LeagueClient.exe", "LeagueClient/LeagueClientUx.exe", "Game/League of Legends.exe",
                     "Launcher/Client.exe", "LeagueClient/lockfile"):
            self.assertEqual(self.found(os.path.join(self.install, *name.split("/"))), (self.install, None), name)

    def test_quotes_spaces_trailing_slashes_addresses_and_full_width_signs(self):
        # Why: "Copy as path" adds quotes, browsers give file:/// addresses, Chinese keyboards type full-width signs.
        place = os.path.join(self.install, "Launcher")
        for text in ('"%s"' % place, "'%s'" % place, "\u201c%s\u201d" % place, "\u300c%s\u300d" % place,
                     "  %s \u3000" % place, place + "/", place + "//", "file://" + place,
                     "file://" + urllib.parse.quote(place), "file://localhost" + place, place.replace("/", "\uff0f")):
            self.assertEqual(self.found(text), (self.install, None), text)
        self.assertEqual(collector.half_width("\uff24\uff1a\u3001WeGameApps\u3001英雄联盟（含经典模式）"),
                         "D:\\WeGameApps\\英雄联盟（含经典模式）")             # the folder's own brackets are kept
        self.assertEqual(collector.half_width("\uff37\uff45\uff27\uff41\uff4d\uff45", everything=True), "WeGame")
        self.assertEqual(collector.clean_pasted("file:///D:/WeGameApps/%E8%8B%B1%E9%9B%84%E8%81%94%E7%9B%9F"),
                         "D:/WeGameApps/英雄联盟")
        for drive in ("D:", "d:", "D:\\", "D:/", '"D:"'):
            self.assertEqual(collector.clean_pasted(drive), drive.strip('"')[:2] + "\\", drive)       # a bare drive

    @unittest.skipUnless(os.name == "nt", "Windows' own slashes and drives")
    def test_back_and_forward_slashes_and_a_bare_drive(self):
        # Why: people paste either slash, trailing ones, and a drive alone, on Windows.
        for text in (self.install.replace("/", "\\"), self.install.replace("\\", "/"), self.install + "\\",
                     self.install + "\\\\"):
            self.assertEqual(os.path.normcase(self.found(text)[0]), os.path.normcase(self.install), text)
        self.assertEqual(os.path.normpath(collector.clean_pasted("C:")), "C:\\")

    def test_a_shortcut(self):
        # Why: the League shortcut on the desktop is what most helpers have at hand.
        target = os.path.join(self.root, "to-client.lnk")
        make_shortcut(target, target=os.path.join(self.install, "Launcher", "Client.exe"))
        self.assertEqual(self.found(target), (self.install, None))
        start_in = os.path.join(self.root, "start-in.lnk")
        make_shortcut(start_in, start_in=os.path.join(self.install, "Launcher"))
        self.assertEqual(self.found('"%s"' % start_in), (self.install, None))
        broken = os.path.join(self.root, "broken.lnk")
        with open(broken, "wb") as handle:
            handle.write(b"not a shortcut")
        self.assertEqual(self.found(broken), (None, "shortcut"))

    def test_a_place_without_league(self):
        # Why: a wrong folder must be said to be wrong, never taken as League's.
        os.makedirs(os.path.join(self.root, "Music", "Songs"))
        for text in (os.path.join(self.root, "Music"), os.path.join(self.root, "nothing-here"), "", "   "):
            self.assertEqual(self.found(text), (None, "nowhere"), text)


class Lockfiles(CollectorCase):
    def test_only_the_league_clients_lockfile_is_used(self):
        # Why: the Tencent client's empty lockfile and the Riot Client's lockfile must each be told apart, and the
        # Riot Client's must never be taken for a League client waiting for a login.
        path = os.path.join(self.tmp.name, "lockfile")
        for text, code in (("", "empty"), ("Riot Client:9:5555:abc:https", "riotclient"), ("12345", "badfile"),
                           ("LeagueClient:9:notaport:abc:https", "badfile")):
            with open(path, "w") as handle:
                handle.write(text)
            with self.assertRaises(collector.BadLockfile) as raised:
                collector.read_lockfile(path)
            self.assertEqual(raised.exception.code, code, text)
            self.assertEqual(collector.failure_code(raised.exception), code)
        with open(path, "w") as handle:
            handle.write("LeagueClient:9:5555:abc:https")
        self.assertEqual(collector.read_lockfile(path).base, "https://127.0.0.1:5555")

    def test_a_refusal_with_403_is_not_taken_for_a_login_wait(self):
        # Why: China's anti-cheat may refuse unknown programs with 403; telling the helper to log in would mislead.
        self.fake.fail = lambda path: 403 if path == "/lol-summoner/v1/current-summoner" else None
        seen = []
        made = self.collector(minutes=1)
        made.heartbeat = lambda state, detail="": seen.append(detail)
        self.output = io.StringIO()
        with contextlib.redirect_stdout(self.output):
            made.run()
        self.assertNotIn("Waiting for you to log in", self.output.getvalue())
        self.assertIn("lock_forbidden", seen[-1])


class DefaultSearch(unittest.TestCase):
    """Where the collector looks for League by itself."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def make(self, *parts, program="LeagueClient/LeagueClient.exe"):
        folder = os.path.join(self.tmp.name, *parts)
        if program:
            os.makedirs(os.path.join(folder, os.path.dirname(program)), exist_ok=True)
            open(os.path.join(folder, *program.split("/")), "w").close()
        else:
            os.makedirs(folder, exist_ok=True)
        return folder

    def test_the_usual_places_on_each_drive(self):
        # Why: most Chinese installs sit in one of these places; missing them leaves the helper to find it alone.
        wanted = {self.make("WeGameApps", "英雄联盟（含经典模式）"), self.make("英雄联盟(26)", program="TCLS/Client.exe"),
                  self.make("Program Files (x86)", "腾讯游戏", "英雄联盟", program="Launcher/Client.exe"),
                  self.make("GameFile", "TencentGames", "英雄联盟", program="Game/League of Legends.exe"),
                  self.make("Riot Games", "League of Legends", program="LeagueClient.exe")}
        self.make("WeGameApps", "英雄联盟备份", program=None)                     # no League file in it
        self.make("Downloads", "英雄联盟")                                         # not a usual place
        self.assertEqual(set(collector.usual_places([self.tmp.name])), wanted)

    def test_riots_records(self):
        # Why: Riot's installer says exactly where League is; reading it wrong would hide the install.
        riot = os.path.join(self.tmp.name, "Riot Games")
        os.makedirs(os.path.join(riot, "Metadata", "league_of_legends.live"))
        with open(os.path.join(riot, "Metadata", "league_of_legends.live",
                               "league_of_legends.live.product_settings.yaml"), "w") as handle:
            handle.write('product_install_full_path: "D:/Riot Games/League of Legends"\n')
        with open(os.path.join(riot, "RiotClientInstalls.json"), "w") as handle:
            json.dump({"associated_client": {"E:/LoL/": "E:/Riot Client/RiotClientServices.exe"},
                       "rc_default": "C:/Riot Games/Riot Client/RiotClientServices.exe"}, handle)
        self.assertEqual(collector.riot_records(riot), ["D:/Riot Games/League of Legends", "E:/LoL/"])


class FoundBy(CollectorCase):
    """Which step of its own search found the client is told to ArenaSweats while it collects."""

    def setUp(self):
        super().setUp()
        os.remove(os.path.join(self.league_dir, "lockfile"))
        self.install = os.path.join(self.tmp.name, "Riot Games", "League of Legends")
        os.makedirs(self.install)
        open(os.path.join(self.install, "LeagueClient.exe"), "w").close()
        for name, value in (("running_client_dirs", lambda: []), ("command_line_logins", lambda: []),
                            ("scan_drives", lambda roots=None, seconds=0: []), ("is_elevated", lambda: True),
                            ("game_running", lambda: False)):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)

    def test_how_the_client_was_found_is_said_while_collecting(self):
        # Why: this shows which of the search's steps installs need, so the search can be fixed where it fails.
        self.fake.write_lockfile(self.install)
        self.addCleanup(setattr, collector, "installed_dirs", collector.installed_dirs)
        collector.installed_dirs = lambda: [self.install]
        server = StubServer()
        self.run_collector(minutes=3, league_dir=None, server=server)
        self.assertEqual({detail for _, state, detail in server.calls if state == "collecting"}, {"found_usual"})


if __name__ == "__main__":
    unittest.main()
