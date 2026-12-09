"""Tests for collector.py against the fake League client.  Run:  python -m unittest discover tests"""

import argparse
import collections
import contextlib
import gc
import inspect
import io
import json
import os
import queue
import sys
import shutil
import tempfile
import threading
import time
import unittest
import unittest.mock
import weakref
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
        window_words = str(collector.QUESTIONS["fast"])
        for words in ("unimportant", "BETA", "不重要", "测试版"):
            self.assertNotIn(words, output.getvalue())
            self.assertNotIn(words, collector.__doc__)
            self.assertNotIn(words, window_words)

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
        self.assertIn("first Arena match this run: platform=WT1", text)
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


class StartsInTheWindow(CollectorCase):
    """The start as the packaged program with its window does it: there is no console at all (sys.stdin and the console's
    output are None). The window is pretend here: it keeps what it is asked and told."""

    class PretendWindow:
        unread, begins, offered = False, "starting", ""

        def __init__(self, answers):
            self.answers, self.asked, self.began, self.text = answers, [], time.monotonic(), ""

        def asker(self, kind):
            def ask(prompt, seconds=collector.ANSWER_SECONDS):
                self.asked.append((kind, seconds))
                self.took = time.monotonic() - self.began
                time.sleep(0.2)
                return self.answers.get(kind)
            return ask

        def attach(self, made):
            self.made = made

        def hear(self, text):
            self.text += text

    def start(self, latest_release, answers, **given):
        class WindowsOs:                    # this computer's os, but named as Windows' until the update offer
            name = "nt"

            def __getattr__(self, name):
                return getattr(os, name)
        offer, window = collector.offer_update, self.PretendWindow(answers)

        def offer_update(url, check, ask):
            collector.os = os               # from here on, what really runs here
            return offer(url, check, ask, spawn=self.fail)
        self.saved = {}
        opts = argparse.Namespace(
            minutes=0.01, league_dir=self.league_dir, test_run=False, server=None, key=None, delay=2.0, since="2026-10-09",
            data_dir=self.data_dir, fast=None, no_update=False, export=None, no_admin=False, elevated=False, argv=[],
            handed_over=False, sgp_test_host=None)
        patches = dict({"window": window, "os": WindowsOs(), "latest_release": latest_release, "offer_update": offer_update,
                        "timed_input": self.fail, "is_elevated": lambda: False, "game_running": lambda: False,
                        "remove_old_program": lambda: None, "load_config": lambda folder: {},
                        "save_config": lambda **values: self.saved.update(values),
                        "Server": lambda url, key: StubServer(), "CHECK_SECONDS": 0.5}, **given)
        with unittest.mock.patch.multiple(collector, **patches), unittest.mock.patch.object(sys, "frozen", True, create=True), \
                unittest.mock.patch.object(sys, "stdin", None), unittest.mock.patch.object(sys, "stderr", None), \
                unittest.mock.patch.object(sys, "stdout", collector.WindowOutput(window.hear)):
            code = collector.start(opts)
        self.addCleanup(collector.early_notes.clear)
        self.addCleanup(collector.log.removeHandler, collector.early_log)
        return code, window, opts.handed_over

    def test_every_question_is_asked_there_and_the_update_check_holds_none_up(self):
        # Why: helpers only have the window; a question that needed a console, or waited for the network, would leave
        # them with a program that asks nothing and never starts.
        over, checks = threading.Event(), []
        self.addCleanup(over.set)

        def newer(url):
            checks.append(url)
            return {"version": "99.0.0", "sha256": "0" * 64, "url": url + "/download/x.exe"}

        def hangs(url):
            checks.append(url)
            over.wait(60)
        code, window, _ = self.start(newer, {"update": "n"})            # (nobody answers the other two)
        self.assertEqual((code, window.asked, len(checks), window.offered), (
            0, [("admin", collector.ADMIN_SECONDS), ("update", collector.ANSWER_SECONDS),
                ("fast", collector.ANSWER_SECONDS)], 1, "99.0.0"))
        self.assertEqual((window.made.admin_code, window.made.fast, self.saved), ("admin_no", False, {}))
        code, window, _ = self.start(hangs, {"fast": "y"})
        self.assertEqual((code, [kind for kind, _ in window.asked], len(checks)), (0, ["admin", "fast"], 2))
        self.assertLess(window.took, 5)
        self.assertTrue(window.made.fast)
        starts, began = [], time.monotonic()
        code, window, handed_over = self.start(hangs, {"admin": "y"},
                                               start_elevated=lambda args: starts.append(args) or "started")
        self.assertLess(time.monotonic() - began, 5)                    # (a yes: this copy ends at once)
        self.assertEqual((code, window.asked, self.saved, starts[0][-1], handed_over),
                         (0, [("admin", collector.ADMIN_SECONDS)], {"admin": True}, "--elevated", True))
        code, window, handed_over = self.start(hangs, {"admin": "y"}, start_elevated=lambda args: "declined")
        self.assertIn("Windows did not start it as administrator", window.text)
        self.assertEqual((window.made.admin_code, self.saved, handed_over), ("admin_declined", {"admin": None}, False))

    def test_an_update_that_fails_shows_updating_and_then_starts_as_before(self):
        # Why: the window must not say "updating" for ever when the update did not work: the collector runs on.
        began = []

        def fails(release, path):
            began.append(collector.window.begins)
            raise ValueError("the download does not match its checksum")
        code, window, handed_over = self.start(
            lambda url: {"version": "99.0.0", "sha256": "0" * 64, "url": url}, {}, install_update=fails)
        self.assertEqual((code, began, window.begins, handed_over), (0, ["updating"], "starting", False))
        self.assertIn("The update did not work (the download does not match its checksum).", window.text)


class StartedByAnUpdate(unittest.TestCase):
    """The packaged program started by another version's update (start_hook.py and collector.start_new_program)."""

    def run_hook(self, folder, **environment):
        """What start_hook.py starts (the command and its environment), when the program was given the files in
        `folder`; None when it lets the program go on."""
        started = []
        with open(os.path.join(ROOT, "start_hook.py"), encoding="utf-8") as handle:
            hook = compile(handle.read(), "start_hook.py", "exec")
        with unittest.mock.patch.object(sys, "_MEIPASS", folder, create=True), \
                unittest.mock.patch.object(sys, "executable", "collector.exe"), \
                unittest.mock.patch.object(sys, "argv", ["collector.exe", "--fast", "--data-dir", "C:\\a b"]), \
                unittest.mock.patch.dict(os.environ, environment), \
                unittest.mock.patch("subprocess.Popen", lambda command, env: started.append((command, env))), \
                unittest.mock.patch.object(os, "_exit", side_effect=SystemExit):
            try:
                exec(hook, {})
            except SystemExit:
                self.assertEqual(len(started), 1)
                return started[0]
        self.assertEqual(started, [])
        return None

    def test_the_window_gets_its_own_files_after_the_update_of_a_version_without_one(self):
        # Why: without this, every helper's automatic update from 0.3.12 or earlier ends in an error box, and nobody
        # collects until each of them starts the program again by hand (seen with real builds).
        with tempfile.TemporaryDirectory() as folder:
            command, environment = self.run_hook(folder)                # the old version's files: no window in them
            self.assertEqual(command, ["collector.exe", "--fast", "--data-dir", "C:\\a b"])
            self.assertEqual(environment["PYINSTALLER_RESET_ENVIRONMENT"], "1")
            again = {"ARENASWEATS_STARTED_AGAIN": environment["ARENASWEATS_STARTED_AGAIN"]}
            self.assertIsNone(self.run_hook(folder, **again))           # only once, never in a loop
            os.mkdir(os.path.join(folder, "_tcl_data"))
            self.assertIsNone(self.run_hook(folder))                    # a normal start
        with open(os.path.join(ROOT, "ArenaSweatsCollector.spec"), encoding="utf-8") as handle:
            self.assertIn('Analysis(["collector.py"], runtime_hooks=["start_hook.py"])', handle.read())
        started = []
        with unittest.mock.patch("subprocess.Popen", lambda command, env: started.append((command, env))):
            collector.start_new_program(["collector.exe"])              # and the updates after that
        self.assertEqual((started[0][0], started[0][1]["PYINSTALLER_RESET_ENVIRONMENT"]), (["collector.exe"], "1"))


class SavedChoices(unittest.TestCase):
    """config.json beside the program holds the upload key, and now also the window's choices."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "config.json")
        patch = unittest.mock.patch.object(collector, "program_dir", lambda: self.tmp.name)
        patch.start()
        self.addCleanup(patch.stop)

    def read(self):
        with open(self.path, encoding="utf-8") as handle:
            return handle.read()

    def save(self, **values):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            collector.save_config(**values)
        return output.getvalue()

    def test_a_choice_never_costs_the_key(self):
        # Why: losing the upload key makes ArenaSweats count the install as a new one; where the dancer stands is not
        # worth that, whatever goes wrong as it is saved.
        key = "as_" + "k" * 30
        self.save(key=key, admin=True)
        self.save(careful=True, dancer_at=[1200, 900])
        self.save(careful=True, dancer_at=[-300, 700], lang="zh")
        self.assertEqual(collector.load_config(self.tmp.name),
                         {"key": key, "admin": True, "dancer_at": [-300, 700], "lang": "zh"})
        whole = self.read()

        def broken(source, target):
            raise PermissionError(13, "another program is using it")
        with unittest.mock.patch.object(collector.os, "replace", broken):       # it cannot take the old one's place
            self.assertIn("another program is using it", self.save(careful=True, dancer_at=[1, 2]))
        with unittest.mock.patch.object(collector.os, "fsync", side_effect=OSError(28, "the disk is full")):
            self.assertIn("the disk is full", self.save(careful=True, dancer_at=[1, 2]))
        with unittest.mock.patch.object(collector.json, "load", side_effect=PermissionError(13, "cannot be read now")):
            self.assertIn("cannot be read now", self.save(careful=True, dancer_at=[1, 2]))
        self.assertEqual((self.read(), os.listdir(self.tmp.name)), (whole, ["config.json"]))     # nothing left behind
        tries, replace = [], os.replace

        def busy(source, target):           # (as while a virus scanner reads it: it is free again soon)
            tries.append(target)
            if len(tries) < 4:
                raise PermissionError(13, "another program is using it")
            replace(source, target)
        with unittest.mock.patch.object(collector.os, "replace", busy):
            self.assertEqual(self.save(careful=True, dancer_at=[5, 6]), "")
        self.assertEqual((collector.load_config(self.tmp.name)["dancer_at"], len(tries)), ([5, 6], 4))
        for damaged in ('{"key": "%s",' % key, "[]"):                           # edited by hand, not quite right
            with open(self.path, "w", encoding="utf-8") as handle:
                handle.write(damaged)
            self.save(careful=True, dancer_at=[1, 2])
            self.assertEqual(self.read(), damaged)
        self.save(key=key)                                                      # (a new key still replaces it, as before)
        self.assertEqual(collector.load_config(self.tmp.name), {"key": key})

    def test_two_threads_saving_at_once_lose_nothing(self):
        # Why: the window saves a choice while the collector may be saving a new install's key.
        threads = [threading.Thread(target=collector.save_config, kwargs={"value%d" % number: number})
                   for number in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(collector.load_config(self.tmp.name), {"value%d" % number: number for number in range(12)})

    def test_a_place_that_cannot_be_right_counts_as_none(self):
        # Why: config.json can be damaged or edited; the dancer must then be in its corner, not somewhere unseen.
        self.assertEqual(collector.read_place([-300, 700]), (-300, 700))
        for bad in (None, 5, "1,2", [1], [1, 2, 3], ["1", 2], [1.5, 2], [True, 2], [10 ** 9, 2], {"x": 1, "y": 2}):
            self.assertIsNone(collector.read_place(bad), bad)


class OutOfReach(WorkStub):
    """ArenaSweats that answers nothing between two times (pretend time)."""

    def __init__(self, rounds, now, since, until):
        super().__init__(rounds, now)
        self.since, self.until = since, until

    def call(self, method, path, payload=None, timeout=30):
        if self.since <= self.now() < self.until:
            self.told = (self.state, self.detail)
            return 0, None, 0
        return super().call(method, path, payload, timeout)


def until(true, seconds=10):
    end = time.monotonic() + seconds
    while not true():
        if time.monotonic() > end:
            raise AssertionError("it did not get there")
        time.sleep(0.01)


def stop_fetching(window):
    """End the dancers' own thread (it runs while the dancer is on), and wait for it."""
    thread, window.dancer_on = window.fetching, False
    window.fetch_now.set()
    if thread:
        thread.join(10)


class NoTk(collector.Window):
    """The window without its Tk part."""

    def __init__(self, config=(), **given):
        if not given.get("data_dir"):           # (a folder of its own, so that its chart is never kept in the checkout)
            given["data_dir"] = tempfile.mkdtemp()
            weakref.finalize(self, shutil.rmtree, given["data_dir"], True)
        with unittest.mock.patch.object(collector, "load_config", lambda folder: dict(config)):
            super().__init__(argparse.Namespace(**dict({"lang": "en", "server": None, "dancers_dir": None, "dancer": None, "demo": None,
                                                        "data_dir": None, "minutes": None, "handed_over": False}, **given)))

    def build(self):
        nothing = lambda *args: None                                            # noqa: E731
        self.root = argparse.Namespace(withdraw=nothing, destroy=nothing, after_cancel=nothing)

    def fetch_dancer(self):
        pass


class WindowFacts(CollectorCase):
    """What the collector tells its window (Collector.facts), and what the window and the dancer make of it."""

    def seen(self, made):
        """What the window is told from now on: (pretend time, facts)."""
        said = []
        made.listener = lambda facts: said.append((self.clock.now(), dict(facts)))
        return said

    @staticmethod
    def changes(said):
        shown = [collector.situation(facts) for _, facts in said]
        return [now for at, now in enumerate(shown) if not at or shown[at - 1] != now]

    def dancing(self, window, facts, at):
        """Whether the dancer may be shown with these facts, at this pretend time."""
        window.told = facts
        with unittest.mock.patch.object(collector.time, "perf_counter", lambda: at):
            return window.dancer_allowed()

    @staticmethod
    def quietly(call, *args):
        with contextlib.redirect_stdout(io.StringIO()):
            return call(*args)

    def test_the_window_hears_of_every_change_and_the_dancer_is_gone_before_a_game(self):
        # Why: the window is all a helper sees, and the dancer must never be over a game or anything towards one: it has
        # to go with the collector's first look that does not say "idle", and stay away until the collector goes on.
        os.remove(os.path.join(self.league_dir, "lockfile"))           # League opens a little later
        self.fake = FakeClient(players=60, arena=150, clock=self.clock)
        self.addCleanup(self.fake.close)
        start = self.clock.now()
        self.clock.at(start + 30, lambda: self.fake.write_lockfile(self.league_dir))
        for at, phase in ((100, "Matchmaking"), (130, "ChampSelect"), (160, "InProgress"), (300, "EndOfGame"), (500, "Odd")):
            self.clock.at(start + at, lambda phase=phase: setattr(self.fake, "phase", phase))
        self.clock.at(start + 600, lambda: setattr(self.fake, "phase", "Lobby"))
        server = WorkStub([{"games": sorted(self.fake.arena_ids())[:50]}] * 8, self.clock.now)
        made, window = self.collector(minutes=14, server=server), NoTk()
        said = self.seen(made)
        self.quietly(made.run)
        self.assertEqual(self.changes(said)[:8], ["starting", "no_league", "collecting", "paused", "collecting",
                                                  "paused_back", "paused", "collecting"])
        times = {}
        for at, facts in said:
            connected = facts["connected"]
            if connected and facts["state"] == "paused":
                self.assertFalse(self.dancing(window, facts, at), facts)
            for name in (facts["detail"], "resuming" if facts["resuming"] else ""):
                times.setdefault(name, at)
        self.assertLessEqual(times["phase_matchmaking"], start + 110)   # at the latest: 5 s before it looks, 5 to wait
        back = [(at, facts) for at, facts in said if at > start + 170 and facts["state"] == "collecting"][0]
        self.assertGreaterEqual(back[0], start + 300 - 5 + collector.RESUME_GRACE)      # (after the last look in the game)
        self.assertTrue(self.dancing(window, *back[::-1]))
        # While it can't tell, as when a look at the client hangs, the dancer goes after CLEAR_SECONDS.
        self.assertTrue(self.dancing(window, back[1], back[1]["idle_at"] + collector.CLEAR_SECONDS - 1))
        self.assertFalse(self.dancing(window, back[1], back[1]["idle_at"] + collector.CLEAR_SECONDS))
        self.assertEqual(said[-1][1]["matches"], made.stats["matches"])
        self.assertGreater(made.stats["matches"], 50)

    def test_as_it_connects_the_dancer_waits_for_the_clients_first_answer(self):
        # Why: the collector can be started in the middle of a game, or the client can come back in one; "connected" says
        # nothing about that yet.
        self.fake.phase = "InProgress"
        made, window = self.collector(minutes=1), NoTk()
        said = self.seen(made)
        self.quietly(made.run)
        connected = [(facts, at) for at, facts in said if facts["connected"]]
        self.assertEqual(collector.situation(connected[0][0]), "collecting")
        self.assertEqual(self.changes(said)[-1], "paused")
        self.assertEqual({self.dancing(window, *one) for one in connected}, {False})
        self.fake.phase, start = "None", self.clock.now()               # idle, then it closes, and is back in a game
        self.clock.at(start + 60, lambda: setattr(self.fake, "drop", lambda path: True))

        def back():
            self.fake.phase, self.fake.drop = "InProgress", lambda path: False
        self.clock.at(start + 69, back)
        made = self.collector(minutes=2)
        said = self.seen(made)
        self.quietly(made.run)
        gone = next(number for number, (at, facts) in enumerate(said) if at > start + 50 and not facts["connected"])
        again = [(facts, at) for at, facts in said[gone:] if facts["connected"]]
        self.assertLess(again[0][1], start + 59 + collector.CLEAR_SECONDS)      # (its last look before is not too old)
        self.assertEqual({self.dancing(window, *one) for one in again}, {False})

    def test_a_closed_client_is_not_collecting(self):
        # Why: after League closes, the collector's state still says "collecting" for a while; the window must not.
        self.clock.at(self.clock.now() + 60, lambda: setattr(self.fake, "drop", lambda path: True))
        made = self.collector(minutes=2)
        said = self.seen(made)
        self.quietly(made.run)
        self.assertEqual(self.changes(said), ["collecting", "no_client", "no_league"])

    def test_a_test_run_ends_with_the_file_to_send_back(self):
        # Why: sending that file is the whole point of a test run; "stopped, start me again" would lose it.
        made, window = self.collector(minutes=1), NoTk()
        window.attach(made)
        self.quietly(made.run)
        self.assertTrue(window.told["report"].endswith(".zip"))
        for code in (0, 1):
            window.code = code
            self.assertEqual(window.current(), "test_done")
        window.told = dict(window.told, report=None)
        self.assertEqual(window.current(), "failed")                    # (such as a wrong key: the details say what to do)
        window.told = dict(window.told, failed=True)
        self.assertEqual(window.current(), "stopped")                   # an unexpected error: start it again
        window.told = None
        self.assertEqual(window.current(), "failed")                    # (such as a second copy, which gets no dancer)
        champion = collector.Champion("Teemo", "Teemo", "提莫", "Teemo.dancer", 5, "0" * 64)
        window.champions, window.dancer_file, window.state = [champion], ("nowhere", champion), "failed"
        with unittest.mock.patch.object(collector, "DesktopDancer", self.fail):
            window.guide_dancer()

        def broken():
            raise KeyError("a mistake")
        made = self.collector(minutes=0, server=StubServer())
        made.step, made.sleep = broken, lambda seconds: None
        window.attach(made)
        window.code = 1
        with self.assertRaises(collector.Fatal):
            self.quietly(made.run)
        self.assertEqual((window.told["failed"], window.current()), (True, "stopped"))

    def test_out_of_reach_it_goes_on_with_what_it_has_and_then_says_offline(self):
        # Why: the window must say what is true: without ArenaSweats the collector reads what it was handed and keeps the
        # matches, then nothing until ArenaSweats answers again.
        ids = sorted(self.fake.arena_ids())
        start = self.clock.now()
        server = OutOfReach([{"games": ids[:20]}, {"games": ids[20:30]}], self.clock.now, start + 10, start + 400)
        made = self.collector(minutes=10, server=server)
        said = self.seen(made)
        self.quietly(made.run)
        away = [(at, facts) for at, facts in said if facts["reachable"] is False]
        self.assertTrue(all(collector.situation(facts) == ("collecting" if facts["work"] else "offline")
                            for _, facts in away))
        self.assertEqual(self.changes(said)[-2:], ["offline", "collecting"])
        self.assertEqual(max(facts["matches"] for _, facts in away), 20)        # all it was handed, none of it lost
        self.assertEqual((made.stats["matches"], made.stats["uploaded"]), (30, 30))
        server = OutOfReach([], self.clock.now, 0, self.clock.now() + 200)      # a new install that cannot sign up yet
        server.key = None
        made = self.collector(minutes=3, server=server)
        said = self.seen(made)
        self.quietly(made.run)
        self.assertEqual(self.changes(said), ["offline"])

    def test_however_little_memory_there_is_it_says_it_collects(self):
        # Why: admin, 2 Dec 2026: nothing stops for memory any more (a big League is League's problem); a window that
        # still said RESTART LEAGUE or CLOSE SOME APPS, or a dancer that died for it, would tell helpers to stop for
        # nothing.
        begin = self.clock.now()
        low = lambda: begin + 300 <= self.clock.now() < begin + 900             # noqa: E731
        collector.pc_memory = lambda: (80, 16 << 30, 24 << 30, (2900 if low() else 9000) << 20)
        asked = []
        self.fake.fail = lambda path: (500 if path.startswith("/lol-match-history/") and
                                       asked.append(path) is None and len(asked) % 4 == 0 else None)     # now and then
        for at, phase in ((400, "ChampSelect"), (420, "InProgress"), (600, "None")):        # and a game meanwhile
            self.clock.at(begin + at, lambda phase=phase: setattr(self.fake, "phase", phase))
        made = self.collector(minutes=25)
        said = self.seen(made)
        self.quietly(made.run)
        low_memory = [facts for at, facts in said if begin + 300 <= at < begin + 900]
        self.assertEqual({collector.situation(facts) for facts in low_memory}, {"collecting", "paused"})
        self.assertIn("client_failing", {facts["state"] for facts in low_memory})
        self.assertNotIn("lists_off", said[0][1])
        self.assertEqual({one for one in collector.STATES if "memory" in one or "lists" in one}, set())

    def test_a_window_that_hangs_holds_nothing_up(self):
        # Why: the collector must go on collecting and sending whatever its window does; one that waited for a window
        # that hangs, or filled the memory with what it had to tell it, would fail on helpers' PCs unseen.
        window = NoTk()                                                 # (nobody runs it: it takes nothing in)
        began = time.monotonic()
        self.assertIsNone(self.quietly(window.asker("admin"), "prompt", 0.2))       # as when nobody answers
        self.assertLess(time.monotonic() - began, 5)
        self.assertIsNone(window.question)                              # (and no late answer is taken)
        server = WorkStub([{"games": sorted(self.fake.arena_ids())[:30]}], self.clock.now)
        made = self.collector(minutes=10, server=server)
        made.listener = window.listen
        self.quietly(made.run)
        self.assertEqual((made.stats["uploaded"], window.told["matches"]), (30, 30))
        for _ in range(30000):
            window.hear("a line like those the collector prints\n")
        self.assertLessEqual(len(window.text), 50000)

    def test_how_it_ended_is_the_last_thing_arenasweats_hears(self):
        # Why: ArenaSweats keeps what each install said last; the window's own request, arriving after the one that
        # says the window was closed, would make a collector somebody closed look like one still running, or killed.
        server, heard, asking = StubServer(), [], threading.Event()
        call = server.call

        def me():                           # slow: it is on its way as the window is closed
            told = server.told
            asking.set()
            time.sleep(0.4)
            heard.append(("me", told))
            return 200, {}
        server.me = me
        server.call = lambda method, path, *rest, **named: (call(method, path), heard.append(("call", server.told)))[0]
        made, window = self.collector(server=server), NoTk()
        made.set_state("collecting", "found_usual")
        made.refresh_policy()
        with unittest.mock.patch.multiple(collector, ME_SECONDS=0, ME_LOOK_SECONDS=0.01):
            worker = threading.Thread(target=window.ask_numbers, args=(made, server), daemon=True)
            worker.start()
            self.assertTrue(asking.wait(5))
            window.made = made
            began = time.monotonic()
            window.close()
            self.assertLess(time.monotonic() - began, 5)
            worker.join(5)
        self.assertEqual(heard[-2:], [("me", ("collecting", "found_usual")), ("call", ("closed", "window"))])

    def test_each_state_of_the_collector_shows_as_it_should(self):
        # Why: these words are all most helpers read, and the dancer only dances while matches are collected; mixing
        # them up tells a helper the opposite of the truth, or hides what only they can do.
        def facts(**given):
            return dict({"state": "collecting", "detail": "", "note": "", "connected": True, "resuming": False,
                         "reachable": True, "full": False, "work": True, "failures": 0, "fast": False},
                        **given)
        away = {"connected": False}
        cases = [(facts(), "collecting", "dance"), (facts(fast=True), "fast", "dance"),
                 (facts(work=False), "collecting", "dance"),            # nothing to read now: that is no problem
                 (facts(state="client_failing", failures=1), "collecting", "dance"),          # one failure: not yet
                 (facts(state="client_failing", failures=3), "failing", "death"),
                 (facts(state="lists_paused"), "collecting", "dance"),  # (only up to 0.3.12: nothing stops lists now)
                 (facts(reachable=False), "collecting", "dance"),       # it still has work,
                 (facts(reachable=False, work=False), "offline", "death"),       # and now it has none
                 (facts(reachable=False, full=True), "offline", "death"),
                 (facts(full=True), "switched_off", None),              # ArenaSweats takes no more matches for now
                 (facts(state="switched_off"), "switched_off", None),
                 (facts(state="paused", detail="phase_inprogress", reachable=False, work=False), "paused", None),
                 (facts(state="paused", detail="phase_status_0"), "not_ready", None),
                 (facts(state="paused", detail="phase_status_404"), "not_ready", None),
                 (facts(state="paused", detail="phase_odd"), "paused_back", None),
                 (facts(state="paused", detail="phase_somethingnew"), "paused_back", None),
                 (facts(state="paused", detail="phase_somethingnew", resuming=True), "paused", None),
                 (facts(**away), "no_client", None),                    # League has just closed: it is looked for again
                 (facts(state="paused", detail="phase_inprogress", **away), "no_client", None),
                 (facts(state="waiting_for_client", reachable=False, **away), "no_league", "death"),   # (they can do that)
                 (facts(state="waiting_for_client", note="login", **away), "login", "death"),
                 (facts(state="client_unreachable", note="login", **away), "login", "death"),
                 (facts(state="client_unreachable", note="admin", **away), "admin", "death"),
                 (facts(state="client_unreachable", **away), "no_client", None),
                 (facts(state="not_china", **away), "not_china", "death"),         # (a client on another server)
                 (facts(state="retrying", detail="error.keyerror.step.work_round.2431", note="admin", **away), "retrying", "death"),
                 (facts(state="starting", reachable=None, **away), "starting", None),
                 (facts(state="starting", reachable=False, **away), "offline", "death")]
        for phase, (_, _, ends) in collector.PAUSE_STATES.items():
            cases.append((facts(state="paused", detail=collector.phase_code(200, phase)),
                          "paused_back" if ends == "back" else "paused", None))
        for given, shown, dancer in cases:
            now = collector.situation(given)
            self.assertEqual((now, collector.STATES[now][1]), (shown, dancer), given)
        source = inspect.getsource(collector.Collector)                 # every state it sets is in the cases above
        states = set(collector.re.findall(r'(?:set_state|heartbeat|tell|tell_end)\("([a-z_]+)"', source)) | set(
            collector.re.findall(r'return "([a-z_]+)", ', source)) | set(collector.re.findall(r'state = "([a-z_]+)"', source))
        self.assertTrue({"paused", "collecting"} <= states, states)
        self.assertEqual(states - {given["state"] for given, _, _ in cases} - {"closed", "error"}, set())

        # With nothing collected yet, it warms up, for a while.
        window = NoTk()
        for collected_for, matches, shown in ((0, 0, "first"), (599, 0, "first"), (600, 0, "collecting"), (0, 1, "collecting")):
            window.told, window.rates.collected_for = facts(matches=matches), collected_for
            self.assertEqual(window.current(), shown)
        # What else a helper can do, or should read, is in the line under the words when there is room for it.
        for given, unread, line in ((facts(matches=1), False, ""), (facts(matches=1), True, collector.NEWS["en"]),
                                    (facts(state="client_failing", failures=3, matches=1), True, collector.NEWS["en"]),
                                    (facts(state="waiting_for_client", matches=1, note="admin", **away), True,
                                     "REOPEN, CLICK YES")):
            window.told, window.unread = given, unread
            window.state = window.current()
            self.assertEqual(window.status()[2], line)

    def test_what_arenasweats_says_and_what_cannot_be_saved_is_pointed_out(self):
        # Why: both are only in the log; a helper who is asked something, or whose key cannot be saved, must know
        # that there is something to read.
        with unittest.mock.patch.object(collector, "window", NoTk()) as window:
            self.quietly(self.collector().apply_policy, {"message": "Please update"})
            self.assertTrue(window.unread)
            window.unread = False
            with unittest.mock.patch.object(collector, "write_file", side_effect=PermissionError(13, "denied")), \
                    unittest.mock.patch.object(collector, "program_dir", lambda: self.tmp.name):
                self.quietly(lambda: collector.save_config(key="as_" + "k" * 30))
            self.assertTrue(window.unread)

    def test_the_numbers_from_arenasweats_are_shown_or_not_known_but_never_made_up(self):
        # Why: an older ArenaSweats has no best day, and an odd answer must not be shown; 0 would look like a loss.
        self.assertEqual(collector.read_me({"days": [], "total": 900, "best_day": 70, "server": "HN1"}), (900, 70))
        self.assertEqual(collector.read_me({"total": 0, "best_day": 0}), (0, 0))
        self.assertEqual(collector.read_me({"total": 900}), (900, None))
        for bad in (None, [], {}, {"total": -1, "best_day": "70"}, {"total": True, "best_day": 1.5}):
            self.assertEqual(collector.read_me(bad), (None, None), bad)

    def test_messages_reach_arenasweats_and_only_replies_not_seen_count_as_new(self):
        # Why: messages are how a stuck helper reaches us and hears back; a message that never arrives, or replies that
        # are never pointed out (or again after every restart), would leave them stuck without anyone knowing.
        import gzip
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        now, got, answers = int(time.time()), [], {"post": [(200, {"id": 10, "at": 1765100000})]}
        conversation = [{"id": 3, "at": now - 900, "from": "you", "text": "It says OFFLINE."},
                        {"id": 8, "at": now - 600, "from": "us", "text": "Old reply."},
                        {"id": 9, "at": now - 300, "from": "us", "text": "New reply."}]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self, status, data):
                body = json.dumps(data).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                got.append(("GET", self.path, self.headers.get("Authorization"), None))
                self.answer(200, {"total": 5, "best_day": 2, "newest_from_us": 9} if self.path == "/v1/me" else
                            {"messages": conversation})

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                got.append(("POST", self.path, self.headers.get("Authorization"), json.loads(gzip.decompress(raw))))
                self.answer(*answers["post"].pop(0))
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        key = "as_" + "k" * 30
        server = collector.Server("http://127.0.0.1:%d" % httpd.server_port, key)
        answers["post"].append((429, {"error": "too many"}))
        self.assertEqual(server.send_message("Hello", "the end of the log"), (200, {"id": 10, "at": 1765100000}))
        self.assertEqual(server.send_message("Again")[0], 429)
        self.assertEqual([one[1:] for one in got], [("/v1/messages", "Bearer " + key, {"text": "Hello", "log": "the end of the log"}),
                                                    ("/v1/messages", "Bearer " + key, {"text": "Again"})])
        self.assertEqual(collector.read_messages(server.messages()[1])[-1], collector.Message(9, now - 300, "us", "New reply."))
        for bad in ({}, {"messages": [{"id": 1, "at": 1, "from": "them", "text": "x"}]},
                    {"messages": [{"id": "1", "at": 1, "from": "us", "text": "x"}]}):
            self.assertRaises(ValueError, collector.read_messages, bad)
        self.assertEqual([collector.read_newest(one) for one in ({"newest_from_us": 4}, {}, {"newest_from_us": -1})],
                         [4, None, None])

        # The window asks how many are new only when ArenaSweats tells of a newer one than the helper has seen.
        saved = []
        for seen, unseen, asked in ((8, 1, True), (9, 0, False)):
            window, made = NoTk(config={"messages_seen": seen}), argparse.Namespace(
                beside=threading.Lock(), ended=False, state="collecting")
            window.refresh, window.visible = (lambda: None), True
            del got[:]
            with unittest.mock.patch.multiple(collector, ME_SECONDS=0, ME_LOOK_SECONDS=0.01):
                worker = threading.Thread(target=window.ask_numbers, args=(made, server), daemon=True)
                worker.start()
                end = time.monotonic() + 5
                while sum(one[1] == "/v1/me" for one in got) < 3:
                    self.assertLess(time.monotonic(), end)
                    time.sleep(0.01)
                window.closed = True
                worker.join(5)
            window.take_answers()
            self.assertEqual((window.unseen(), "/v1/messages" in [one[1] for one in got]), (unseen, asked))
            self.assertEqual(got.count(("GET", "/v1/messages", "Bearer " + key, None)), 1 if asked else 0)
            if asked:                       # once they are shown, they count as seen, also after a restart
                with unittest.mock.patch.object(collector, "save_config", lambda **values: saved.append(values)):
                    window.mark_seen()
                self.assertEqual((window.unseen(), saved), (0, [{"careful": True, "messages_seen": 9}]))
        # What happened to a message is said; one that arrived joins the conversation.
        for status, data, said in ((429, None, ("limit", {"most": 10})), (0, None, ("offline", {})),
                                   (403, None, ("refused", {"status": 403})), (200, {"id": 12, "at": now}, ("sent", {}))):
            window.posting = True
            window.post_answer(status, data, "Thanks!")
            self.assertEqual((window.said, window.posting), (said, False))
        self.assertEqual(window.conversation[-1], collector.Message(12, now, "you", "Thanks!"))


class ChartRates(unittest.TestCase):
    def test_the_demo_goes_on_through_games_and_looks_like_real_use(self):
        # Why: admin judges the chart by the demo, and its pictures are made with it; a demo that breaks after a game,
        # or that looks unlike a real helper's numbers, misleads that judgement.
        made = collector.DemoMinutes(collector.random.Random(4))
        while not made.game:
            made.next()
        self.assertIsNotNone(made.next(games=False))                   # (a game left from before is no game now)
        window = NoTk(demo="sped_up")
        window.refresh = lambda: None
        window.demo_step(0.15)                                          # (as it starts, before it shows anything)
        window.demo_show("collecting")
        states = []
        for _ in range(12 * 3600 // 18):                                # 12 hours, 18 s at a time (150 ms, 120 times)
            window.demo_step(0.15)
            states.append(window.state)
        minutes = list(window.rates.minutes)
        runs = "".join("g" if count is None else "." for count in minutes).strip("g").split(".")    # (whole games)
        gaps = [len(run) for run in runs if run]
        counts = sorted(count for count in minutes if count is not None)
        self.assertEqual(set(states), {"collecting", "paused"})        # (games, and on after them)
        self.assertTrue(gaps and all(20 <= length <= 41 for length in gaps), gaps)
        self.assertTrue(10 <= counts[len(counts) // 2] <= 35 and counts[-1] <= 250, counts)
        window = NoTk(demo="collecting")
        window.refresh = lambda: None
        window.demo_show("collecting")
        self.assertEqual(len(window.rates.minutes), collector.CHART_MINUTES)   # (6 hours to start with)
        matches = window.rates.matches
        for _ in range(600):
            window.demo_step(1.0)
        self.assertGreater(window.rates.matches, matches)

    def test_gaps_are_gaps_zeros_are_zeros_and_nothing_is_lost(self):
        # Why: the chart is how helpers see whether it works; a pause drawn as zero, or a zero left out, would mislead.
        rates = collector.Rates()
        self.assertIsNone(rates.now())                      # (nothing to say yet)
        for half in range(240):                             # two minutes of collecting, a match every 5 seconds
            rates.step(0.5, (half + 1) // 10, True)
        self.assertEqual((list(rates.minutes), rates.now(), rates.seconds), ([12, 12], 12, 120))
        for _ in range(120):                                # a minute of collecting without any
            rates.step(0.5, 24, True)
        for half in range(120):                             # 29.5 s of it: a gap
            rates.step(0.5, 24, half < 59)
        for half in range(120):                             # 30 s of it, and 3 matches
            rates.step(0.5, 27 if half > 70 else 24, half >= 60)
        self.assertEqual(list(rates.minutes), [12, 12, 0, None, 3])
        self.assertEqual((rates.matches, rates.now(), rates.collected_for), (27, 27 / 4, 239.5))
        self.assertEqual(rates.averages(), [12, 12, 8, None, 27 / 4])       # (the gap is left out, not counted as 0)
        rates.step(3600, 27, True)                          # the PC slept for an hour: an hour of gaps, not of zeros
        self.assertEqual((len(rates.minutes), set(list(rates.minutes)[5:])), (65, {None}))
        self.assertEqual(rates.seconds, 5 * 60 + 3600)      # (but the run goes on, as after a pause)

    def test_the_chart_moves_on_a_column_at_a_time_and_its_height_seldom(self):
        # Why: a chart that jumps about, or redraws itself somewhere else each minute, says less than one that stays.
        rates, seen = collector.Rates(), []
        for minute in range(collector.KEPT_MINUTES + 7):
            rates.step(59.999, rates.matches + 20 + minute % 7, True)           # (looked at as each minute ends)
            columns = rates.columns(rates.now())
            rates.step(0.001, rates.matches, True)
            self.assertEqual(len(columns), 120)
            seen.append(columns)
        for before, after in zip(seen, seen[1:]):           # (each column keeps its value until it moves a place on)
            same = before[-1] == after[-2] or None not in (before[-1], after[-2]) and abs(before[-1] - after[-2]) < 0.01
            moved = before[1:-1] == after[:-2] and same     # (and a column that is done shows what it showed at its end)
            self.assertTrue(moved or (before[:-1] == after[:-1]), (before[-3:], after[-3:]))
        self.assertEqual(sum(before[1:-1] == after[:-2] and before[:-1] != after[:-1]
                             for before, after in zip(seen, seen[1:])), (len(seen) - 1) // 3)
        self.assertTrue(all(20 <= value <= 26 for value in seen[-1]))           # (the average: no 20s and 26s)
        tops = [rates.scale(most) for most in (8, 12, 49, 51, 230, 90)]
        self.assertEqual(tops, [10, 20, 50, 100, 500, 500])                     # (up at once)
        for _ in range(29):
            rates.step(60, rates.matches, True)
            self.assertEqual(rates.scale(90), 500)          # (under half of it, but not for 30 minutes yet)
        rates.step(60, rates.matches, True)
        self.assertEqual(rates.scale(90), 100)              # (then down to what fits)
        self.assertEqual(rates.scale(260), 500)
        rates.step(1800, rates.matches, True)
        self.assertEqual(rates.scale(251), 500)             # (half of it or more: it stays)

    def test_the_chart_kept_from_before_never_breaks_starting(self):
        # Why: the file is read as the window opens; a damaged or strange one must cost the chart at most, never the run.
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        folder = made.name
        path = os.path.join(folder, "chart.json")
        rates = collector.Rates()
        for minute in range(10):
            rates.step(60, rates.matches + minute, minute != 4)
        rates.save(path)
        again = collector.Rates()
        with unittest.mock.patch.object(collector.time, "time", lambda: rates.ended + 150):      # (2.5 minutes later)
            again.load(path)
        self.assertEqual(list(again.minutes), list(rates.minutes) + [None, None])
        self.assertEqual(again.whole, 12)
        for text in (b"", b"{", b"[]", b"null", b'{"version": 1}', b'{"version": 2, "ended": 1, "minutes": []}',
                     b'{"version": 1, "ended": "x", "minutes": []}', b'{"version": 1, "ended": 1e400, "minutes": []}',
                     b'{"version": 1, "ended": 1, "minutes": [1]}', b"\xff\xfe", b"{" * 100000,
                     json.dumps({"version": 1, "ended": time.time(), "minutes": [1, -1]}).encode(),
                     json.dumps({"version": 1, "ended": time.time(), "minutes": [True]}).encode(),
                     json.dumps({"version": 1, "ended": time.time(), "minutes": [1] * 421}).encode(),
                     json.dumps({"version": 1, "ended": time.time() + 600, "minutes": [1]}).encode()):
            with open(path, "wb") as out:
                out.write(text)
            again = collector.Rates()
            again.load(path)                                # (no error, and nothing)
            self.assertEqual((list(again.minutes), again.whole), ([], 0), text[:60])
        os.remove(path)
        again.load(path)
        os.mkdir(path)                                      # (not even a file)
        again.load(path)
        self.assertEqual(list(again.minutes), [])
        with open(os.path.join(folder, "config.json"), "w") as out:
            out.write("{}")
        window = NoTk(data_dir=folder)                      # (and the window starts as always)
        self.assertEqual(list(window.rates.minutes), [])


class DancerFailures(CollectorCase):
    """Whatever goes wrong with the dancer, collecting, uploading and closing go on: one line in the log, no dancer."""

    def test_a_dancer_that_fails_stops_nothing(self):
        # Why: the dancer is for fun; a bug or a strange PC must never cost a single match, or keep the window open.
        class Broken:
            def __init__(self, *args):
                raise RuntimeError("can't start new thread")

        class HalfBroken:
            place = good = None

            def __init__(self, *args):
                pass

            def show(self, *args):
                raise OSError("no window for it")

            def close(self):
                pass
        champion = collector.Champion("Teemo", "Teemo", "提莫", "Teemo.dancer", 5, "0" * 64)
        for kind, why in ((Broken, "can't start new thread"), (HalfBroken, "no window for it")):
            window = NoTk({"dancer_on": True})
            window.champions, window.dancer_file = [champion], ("nowhere", champion)
            server = WorkStub([{"games": sorted(self.fake.arena_ids())[:20]}], self.clock.now)
            made = self.collector(minutes=10, server=server)

            def listen(facts, window=window):
                window.told = facts
                window.state = window.current()
                window.guide_dancer()
            made.listener = listen
            with unittest.mock.patch.object(collector, "DesktopDancer", kind), \
                    self.assertLogs(collector.log, "WARNING") as logged, contextlib.redirect_stdout(io.StringIO()):
                made.run()
                window.made = made
                window.close()
            lines = [line for line in logged.output if "dancer: " in line]
            self.assertEqual((made.stats["uploaded"], len(lines)), (20, 1), lines)
            self.assertIn(why, lines[0])
            self.assertIn(why, window.text)
            made.close()
            os.remove(os.path.join(self.data_dir, "collector-%s.db" % made.me[:8]))

    def test_no_download_or_a_damaged_file_only_says_so(self):
        # Why: the same, for what comes from outside: no network, a server without dancers, an edited config.json.
        for given, why in (({"server": "http://127.0.0.1:9"}, "NoAnswer"), ({"server": "ftp://x"}, "none are kept"),
                           ({"dancers_dir": os.path.join(self.tmp.name, "nowhere")}, "FileNotFoundError"),
                           ({"dancers_dir": 5}, "TypeError")):
            window = NoTk({"dancer_on": True}, data_dir=self.data_dir, **given)
            with unittest.mock.patch.object(collector, "os", unittest.mock.Mock(wraps=os, name="nt")) as windows, \
                    self.assertLogs(collector.log, "WARNING") as logged:
                windows.name, windows.path = "nt", os.path
                collector.Window.fetch_dancer(window)
                until(lambda: logged.output, 20)
                window.fetch_now.set()                          # (once more: it is said once, not again)
                time.sleep(0.3)
                stop_fetching(window)
            self.assertEqual((len(logged.output), window.dancer_file, window.dancer_wanted), (1, None, None), given)
            self.assertIn(why, logged.output[0])
        window = NoTk()
        with self.assertLogs(collector.log, "WARNING") as logged:       # (how long a try took is nothing new)
            for why in ("NoAnswer: direct: refused after 2.0s", "NoAnswer: direct: refused after 2.1s", "OSError: full"):
                window.dancer_failed(why)
        self.assertEqual(len(logged.output), 2)
        rounds = []

        def offer(*given):
            rounds.append(1)
            raise ConnectionRefusedError("out of reach")
        window = NoTk({"dancer_on": True}, data_dir=self.data_dir, server="http://127.0.0.1:9")
        with unittest.mock.patch.object(collector, "os", unittest.mock.Mock(wraps=os, name="nt")) as windows, \
                unittest.mock.patch.object(collector, "dancers_on_offer", offer), \
                unittest.mock.patch.object(collector, "FETCH_SECONDS", 0.01), \
                unittest.mock.patch.object(collector, "FETCH_AGAIN_SECONDS", 0.16), self.assertLogs(collector.log, "WARNING"):
            windows.name, windows.path = "nt", os.path
            collector.Window.fetch_dancer(window)
            time.sleep(1.5)
            stop_fetching(window)
        self.assertTrue(5 <= len(rounds) <= 15, len(rounds))           # (not 150: out of reach, it is asked less often)


    def test_right_clicks_change_it_once_a_second_at_most_and_a_bad_file_changes_nothing(self):
        # Why: however often somebody right-clicks, it must never download more than one file at a time or faster than
        # the limits, use up those ready ahead at once, or get stuck at one that cannot be used; and the one that dances
        # stays until the next is ready.
        champions = [collector.Champion("C%d" % number, "C", "C", "C%d.dancer" % number, 5, "0" * 64) for number in range(40)]
        downloads, saved, changed, at_once, ready, started = [], [], [], [0, 0], threading.Event(), []
        ready.set()
        bag = ("0123456789abcdef", "")
        order = [name for name, _ in collector.bag_next([one.id for one in champions], bag, 40)]
        kept = os.path.join(self.data_dir, "dancers")

        def path(champion, folder, base, where):
            if base is None:                    # (only what is there)
                if not os.path.isfile(os.path.join(where, champion.file)):
                    raise FileNotFoundError(champion.file)
                return champion.id
            at_once[0] += 1
            at_once[1] = max(at_once)
            downloads.append(champion.id)
            started.append(time.monotonic())
            ready.wait(5)
            at_once[0] -= 1
            if champion.id == order[2]:
                raise ValueError("%s.dancer is not the file its manifest names" % champion.id)
            os.makedirs(where, exist_ok=True)
            with open(os.path.join(where, champion.file), "w") as out:
                out.write("x")
            return champion.id

        class Clicked(NoTk):
            fetch_dancer = collector.Window.fetch_dancer
        made = argparse.Namespace(sending=None, full=False, upload_failures=0)
        with unittest.mock.patch.object(collector, "os", unittest.mock.Mock(wraps=os, name="nt")) as windows, \
                unittest.mock.patch.object(collector, "dancer_path", path), \
                unittest.mock.patch.object(collector, "secure", lambda address: True), \
                unittest.mock.patch.object(collector, "dancers_on_offer", lambda *where: champions), \
                unittest.mock.patch.object(collector, "save_config", lambda **values: saved.append(values)), \
                unittest.mock.patch.object(collector, "DOWNLOAD_SECONDS", 0.05), \
                unittest.mock.patch.object(collector, "FETCH_SECONDS", 0.1), \
                self.assertLogs(collector.log, "WARNING") as logged:
            windows.name, windows.path = "nt", os.path
            window = Clicked({"dancer_on": True, "dancer_bag": list(bag)}, data_dir=self.data_dir)
            self.addCleanup(stop_fetching, window)
            window.made, window.code, window.working = made, None, True
            until(lambda: window.dancer_file)
            self.assertEqual((downloads, window.dancer_file[1].id), (order[:1], order[0]))     # (the first in the bag)

            def dances(name):
                window.dancer = argparse.Namespace(place=None, good=(name, champions[int(name[1:])]), hint=lambda on: None,
                                                   change=lambda path, champion: changed.append((time.monotonic(), champion.id)))
                window.keep_dancer()
                window.fetch_now.set()
            dances(order[0])
            self.assertEqual(saved[-1], {"careful": True, "dancer": order[0], "dancer_bag": list(window.dancer_wanted[1])})
            until(lambda: len(downloads) == collector.DANCERS_AHEAD + 2)    # (8 ahead, and the one that is not right)
            self.assertEqual(downloads, order[:collector.DANCERS_AHEAD + 2])
            self.assertEqual(len(logged.output), 1)
            self.assertIn(order[2], logged.output[0])                   # (so it is passed over)
            ahead = order[1:2] + order[3:collector.DANCERS_AHEAD + 2]
            until(lambda: window.ready >= set(ahead))
            ready.clear()                                               # (downloads now take their time)
            began = time.monotonic()
            for _ in range(50):                                         # 50 right-clicks in 5 seconds
                window.next_champion()
                time.sleep(0.1)
                if changed and window.dancer.good[1].id != changed[-1][1]:
                    dances(changed[-1][1])
            took = time.monotonic() - began
            time.sleep(collector.SWITCH_SECONDS + 0.3)                  # (the last click that waited)
            ready.set()
            stop_fetching(window)
        self.assertLess(took, 7)
        names, times = [name for _, name in changed], [at for at, _ in changed]
        self.assertTrue(5 <= len(names) <= 7, names)                    # (once a second at most, and the one that waited)
        self.assertEqual(names, ahead[:len(names)])                     # (in order, never the one that is not right)
        self.assertTrue(all(two - one >= collector.SWITCH_SECONDS - 0.05 for one, two in zip(times, times[1:])), times)
        self.assertEqual(at_once[1], 1)                                 # (never two downloads at once)
        self.assertLessEqual(sum(began <= at <= began + took for at in started), 2)   # (each took 5 s: one at a time)
        self.assertEqual(len(logged.output), 1)

    def test_a_click_with_nothing_ready_waits_once_shows_so_and_a_folder_of_dancers_never_waits(self):
        # Why: a click that is lost looks broken, a queue of them would go on changing the champion long after the
        # clicks, and with a folder of dancers (the demo) there is nothing to wait for.
        names = ["D%d" % number for number in range(8)]
        champions = {name: collector.Champion(name, name, name, name + ".dancer", 1, "0" * 64) for name in names}
        hints, changes = [], []

        def path(champion, local, base, kept):
            where = os.path.join(local or kept, champion.file)
            if not os.path.isfile(where):
                raise FileNotFoundError(where)
            return where

        def there(folder, *which):
            os.makedirs(folder, exist_ok=True)
            for name in which:
                with open(os.path.join(folder, name + ".dancer"), "w") as out:
                    out.write("x")
        window = NoTk({"dancer_on": True}, data_dir=self.data_dir)
        window.keep, window.champions = (lambda **choices: None), list(champions.values())
        place = ("0123456789abcdef", "")
        order = [name for name, _ in collector.bag_next(names, place, len(names))]
        window.dancer_wanted = champions[order[0]], collector.bag_next(names, place, 1)[0][1]

        def dances(name):
            window.dancer = argparse.Namespace(good=("path", champions[name]), hint=hints.append,
                                               change=lambda path, champion: changes.append(champion.id))
        dances(order[0])
        with unittest.mock.patch.object(collector, "dancer_path", path):
            window.next_champion()                                      # (nothing is ready)
            self.assertEqual((window.pending, changes, hints[-1:]), (True, [], [True]))
            window.next_champion()
            window.next_champion()
            self.assertEqual((window.pending, changes), (True, []))    # (one waits, however often it is clicked)
            there(window.kept_dancers, order[1])
            window.ready.add(order[1])
            self.assertTrue(window.switch_pending())                    # (its download has ended: at once)
            self.assertEqual((window.pending, changes, hints[-1]), (False, order[1:2], False))
            dances(order[1])
            there(window.kept_dancers, order[2])
            window.ready.add(order[2])
            clicked = time.monotonic()
            window.next_champion()                                      # (ready, but it changed less than a second ago)
            self.assertEqual((window.pending, changes, hints[-1]), (True, order[1:2], False))
            until(lambda: changes == order[1:3], 3)                     # (then it does)
            self.assertAlmostEqual(time.monotonic() - clicked, collector.SWITCH_SECONDS, delta=0.3)
            dances(order[2])
            window.dancers_dir = os.path.join(self.data_dir, "folder")  # (a folder of dancers: all ready, at once)
            there(window.dancers_dir, *names)
            window.ready = set()
            for _ in range(4):
                window.next_champion()
            self.assertEqual((window.pending, changes), (False, order[1:7]))
            window.dancer_on = False
            window.next_champion()
            self.assertEqual(changes, order[1:7])

class DancerChoice(CollectorCase):
    """The dancer is off until somebody switches it on, and what they chose then counts."""

    def window(self, config, **given):
        asked, saved, test = [], [], self

        class Off(NoTk):
            fetch_dancer = collector.Window.fetch_dancer
        for name, value in (("dancers_on_offer", lambda *where: asked.append("manifest") or test.champions),
                            ("dancer_path", lambda champion, *where: asked.append(champion.id) or champion.id),
                            ("save_config", lambda **values: saved.append(values))):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)
        windows = unittest.mock.patch.object(collector, "os", unittest.mock.Mock(wraps=os, name="nt"))
        mocked = windows.start()
        self.addCleanup(windows.stop)
        mocked.name, mocked.path = "nt", os.path
        return Off(config, data_dir=self.data_dir, **given), asked, saved

    def settle(self, window=None, asked=None, count=2):
        if window and window.dancer_on:
            until(lambda: len(asked) >= count)
            stop_fetching(window)

    def setUp(self):
        super().setUp()
        self.before = set(threading.enumerate())
        self.champions = [collector.Champion(name, name, name, name + ".dancer", 5, "0" * 64) for name in "AB"]

    def test_for_somebody_new_nothing_about_the_dancer_is_fetched_or_started(self):
        # Why: helpers who don't want it must not download anything for it, or have anything of it running.
        with unittest.mock.patch.object(collector, "DesktopDancer", self.fail):
            window, asked, saved = self.window({})
            self.assertFalse(window.dancer_on)
            made = self.collector(minutes=0)
            window.attach(made)
            for state in ("collecting", "no_league", "paused", "failed"):
                window.state = state
                window.guide_dancer()
                window.next_champion()
            self.settle()
        self.assertEqual((asked, saved, window.dancer, window.dancer_file), ([], [], None, None))

    def test_what_was_chosen_before_still_counts(self):
        # Why: an update must not switch the dancer off for those who have it, or on for those who switched it off.
        for config, on in (({"dancer_on": True}, True), ({"dancer_on": False}, False), ({"dancer": "B"}, True),
                           ({"dancer_at": [2000, 1400]}, True), ({"dancer": "B", "dancer_on": False}, False), ({}, False),
                           ({"lang": "zh", "key": "x"}, False), ({"dancer_on": "yes"}, False), ({"dancer": None}, False)):
            window, asked, _ = self.window(config)
            on_at_first = window.dancer_on
            self.settle(window, asked)
            self.assertEqual((on_at_first, asked[:1]), (on, ["manifest"] if on else []), config)
            if on and config.get("dancer"):         # (the one shown last stays; else the first in the bag)
                self.assertEqual(asked[1], config["dancer"], config)
        window, asked, saved = self.window({"dancer": "B", "dancer_at": [1, 2]}, dancer="new", demo="collecting")
        self.assertEqual((window.dancer_on, window.choice, window.place), (False, None, None))      # (as for somebody new)
        window.keep(dancer_on=True)
        self.assertEqual(saved, [])                             # (... and what they choose there is not kept)
        self.assertTrue(self.window({"dancer_on": False}, dancer="on", demo="collecting")[0].dancer_on)
        with contextlib.redirect_stderr(io.StringIO()) as said, self.assertRaises(SystemExit):
            collector.main(["--dancer", "on"])
        self.assertIn("only for --demo", said.getvalue())

    def test_the_one_shown_last_comes_back_while_its_file_is_there_and_right(self):
        # Why: helpers who like theirs keep it until they right-click; and one whose file is gone or damaged must not
        # leave them with none.
        for broken, shown in ((set(), "B"), ({"B"}, "A")):
            def path(champion, folder, base, kept, broken=broken):
                if champion.id in broken:
                    raise ValueError("%s.dancer is not the file its manifest names" % champion.id)
                return champion.id
            window, asked, saved = self.window({"dancer": "B", "dancer_bag": ["0123456789abcdef", ""]})
            stop_fetching(window)
            window.dancer_wanted = window.dancer_file = None
            with unittest.mock.patch.object(collector, "dancer_path", path):
                window.dancer_on = True
                collector.Window.fetch_dancer(window)
                until(lambda: window.dancer_file)
                stop_fetching(window)
            self.assertEqual(window.dancer_file[1].id, shown, broken)

    def test_it_is_kept_either_way_and_switched_off_everything_of_it_ends(self):
        # Why: off must mean that nothing of it runs or is in memory; and on must stay on after the next start.
        ended, shown = [], []

        class Dancer:
            place, good = (7, 8), None

            def __init__(self, *args):
                shown.append("made")

            def show(self, *args):
                shown.append(args)

            def close(self, wait=2):
                ended.append(wait)
        window, _, saved = self.window({})
        window.refresh, window.told = lambda: None, {"connected": False}
        window.state = "no_league"
        with unittest.mock.patch.object(collector, "DesktopDancer", Dancer):
            window.toggle_dancer()
            until(lambda: window.dancer_file)
            window.guide_dancer()
            self.assertEqual(shown, ["made", window.dancer_file + ("death",)])
            window.toggle_dancer()
            window.fetching and window.fetching.join(10)
            self.assertIsNone(window.fetching)                      # (and its thread is gone)
        self.assertEqual((ended, window.dancer, window.guided), ([0], None, None))
        self.assertEqual(saved, [{"careful": True, "dancer_on": True}, {"careful": True, "dancer_at": [7, 8]},
                                 {"careful": True, "dancer_on": False}])
        self.assertEqual(saved.count({"careful": True, "dancer_on": True}), 1)


class Bag(unittest.TestCase):
    def test_every_dancer_comes_once_before_any_comes_again_and_never_the_one_shown(self):
        # Why: with thousands of them, a plain random pick would show some again and again and others never; and a
        # right-click that brings the same one back looks broken.
        names = ["Champion%d" % number for number in range(300)]
        place, seen = collector.read_bag(None), []
        self.assertEqual(place[1], "")
        for _ in range(900):
            (name, place), = collector.bag_next(names, place, 1, {seen[-1]} if seen else ())
            seen.append(name)
        for start in (0, 300, 600):
            self.assertEqual(sorted(seen[start:start + 300]), sorted(names))        # each round: every one, once
        self.assertNotEqual(seen[:300], seen[300:600])                              # (in another order)
        self.assertTrue(all(one != two for one, two in zip(seen, seen[1:])))
        kept = json.loads(json.dumps(list(place)))                  # (all of it that config.json keeps)
        self.assertEqual(collector.read_bag(kept), place)
        changed = names[50:] + ["New%d" % number for number in range(40)]           # 50 are gone, 40 are new
        after, rounds = tuple(kept), {}
        for _ in range(2 * len(changed)):
            (name, after), = collector.bag_next(changed, after, 1)
            rounds.setdefault(after[0], []).append(name)
        self.assertTrue(all(len(picked) == len(set(picked)) for picked in rounds.values()))    # (none twice in a round,
        whole = [picked for picked in rounds.values() if len(picked) == len(changed)]           # and a whole one has
        self.assertTrue(whole and all(sorted(picked) == sorted(changed) for picked in whole))   # every one)
        two = collector.bag_next(names, place, 2, {seen[-1]})
        self.assertEqual(len({name for name, _ in two} | {seen[-1]}), 3)
        self.assertEqual(collector.bag_next(["Only"], place, 2, {"Only"}), [])
        self.assertEqual([name for name, _ in collector.bag_next(["A", "B"], place, 2, {"A"})], ["B"])
        for wrong in (None, [], ["x", ""], ["0" * 16], ["0" * 16, "1"], [1, ""], "0" * 16, ["0" * 16, "g" * 64]):
            self.assertEqual(collector.read_bag(wrong)[1], "", wrong)

    def test_files_ahead_come_one_at_a_time_never_in_a_game_or_with_uploads_and_at_most_twelve_are_kept(self):
        # Why: the dancers are for fun: their downloads must never get in the way of a game, of the collector's
        # uploads or of a slow line, and the data folder must not fill up with thousands of them.
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        names = ["C%02d" % number for number in range(20)]
        champions = {name: collector.Champion(name, name, name, name + ".dancer", 5, "0" * 64) for name in names}
        downloads = []

        def path(champion, local, base, kept):
            if base is None:
                if not os.path.isfile(os.path.join(kept, champion.file)):
                    raise FileNotFoundError(champion.file)
                return os.path.join(kept, champion.file)
            downloads.append(champion.id)
            with open(os.path.join(kept, champion.file), "w") as out:
                out.write("x")
            return os.path.join(kept, champion.file)
        window = NoTk(data_dir=folder)
        window.keep = lambda **choices: None
        place = ("0123456789abcdef", "")
        order = [name for name, _ in collector.bag_next(names, place, 20)]
        asked = champions[order[0]], collector.bag_next(names, place, 1)[0][1]
        before = order[12:18] + ["Old"]                                 # (others from before: the newest first)
        for age, name in enumerate(order[:1] + before):
            made = os.path.join(folder, name + ".dancer")
            with open(made, "w") as out:
                out.write("x")
            os.utime(made, (time.time() - 3600 * age, time.time() - 3600 * age))
        with open(os.path.join(folder, "Old.dancer.123.part"), "w") as out:
            out.write("x")
        window.made, window.code, window.working = argparse.Namespace(sending=None, full=False, upload_failures=0), None, True
        window.dancer = argparse.Namespace(good=("path", asked[0]), hint=lambda waiting: None)
        window.dancer_wanted, window.ready = asked, {order[0]}
        self.assertEqual((collector.DANCERS_AHEAD, collector.KEPT_DANCERS, collector.DOWNLOAD_SECONDS,
                          collector.DOWNLOADS_A_DAY), (8, 12, 2, 200))
        with unittest.mock.patch.object(collector, "dancer_path", path):
            def ahead():
                wait = collector.Window.fetch_ahead(window, champions, asked, folder, "https://x")
                collector.Window.prune(window, champions, folder)
                return wait
            for change in (dict(working=False), dict(made=argparse.Namespace(sending=(1, 2), full=False, upload_failures=0)),
                           dict(made=argparse.Namespace(sending=None, full=True, upload_failures=0)),
                           dict(made=argparse.Namespace(sending=None, full=False, upload_failures=1)), dict(code=0),
                           dict(made=None)):
                saved = {name: getattr(window, name) for name in change}
                for name, value in change.items():
                    setattr(window, name, value)
                self.assertIsNone(ahead(), change)
                self.assertEqual(downloads, [], change)                 # (never in a game, or while uploads wait)
                for name, value in saved.items():
                    setattr(window, name, value)
            wait = ahead()
            ahead()
            self.assertEqual(downloads, order[1:2])                     # (one at a time, DOWNLOAD_SECONDS apart)
            self.assertTrue(0 < wait <= collector.DOWNLOAD_SECONDS, wait)
            for _ in range(10):
                window.downloads[-1] -= collector.DOWNLOAD_SECONDS
                ahead()
                self.assertLessEqual(len(os.listdir(folder)), collector.KEPT_DANCERS)  # (room is made first)
            self.assertEqual(downloads, order[1:9])                     # (8 ahead, in order, and no more)
            kept = sorted(name[:-7] for name in os.listdir(folder))
            self.assertEqual(kept, sorted(order[:9] + before[:3]))      # (12: of the others, the newest 3)
            self.assertEqual(window.ready, set(order[:9]))
            window.downloads = [time.time() - 3600] * collector.DOWNLOADS_A_DAY
            os.remove(os.path.join(folder, order[8] + ".dancer"))
            self.assertIsNone(ahead())
            self.assertEqual(downloads, order[1:9])                     # (and no more than DOWNLOADS_A_DAY in a day)
            window.downloads = [time.time() - 25 * 3600] * collector.DOWNLOADS_A_DAY
            ahead()
            self.assertEqual(downloads, order[1:9] + order[8:9])        # (a day later, again)
            window.dancer, window.choice, window.bag = None, order[0], place    # (switched on again, the day's limit
            window.downloads = [time.time() - 3600] * collector.DOWNLOADS_A_DAY     # reached, the next one not there)
            wanted = champions[order[9]], asked[1]
            first = lambda: collector.Window.first_dancer(window, champions, wanted, folder, "https://x")    # noqa: E731
            self.assertEqual(first(), ((champions[order[0]], place), os.path.join(folder, order[0] + ".dancer")))
            self.assertEqual(len(downloads), 9)                         # (the one shown last, from its file)
            os.remove(os.path.join(folder, order[0] + ".dancer"))
            self.assertEqual(first(), (wanted, os.path.join(folder, order[9] + ".dancer")))
            self.assertEqual(downloads[9:], order[9:10])                # (with nothing to show: past the limit)

class Stuck(unittest.TestCase):
    def test_a_stuck_thread_is_one_line_in_the_log_and_never_more_than_five(self):
        # Why: it is the only trace of a freeze on a helper's PC; but it must not fill the log, or take a PC that was
        # asleep for one.
        window, clock, rounds = NoTk(), [1000.0], []
        self.assertEqual(collector.STUCK_SECONDS, 3)
        window.dancer = argparse.Namespace(thread=threading.current_thread(), window=None, round=0.0)
        window.ticked = 1000.0

        def sleep(seconds):
            rounds.append(clock[0])
            clock[0] += 60 if len(rounds) == 3 else 1           # (the 3rd time: the PC slept)
            if len(rounds) <= 4 or len(rounds) % 10 < 5:        # (it comes round, then not for 5 seconds, again and again)
                window.ticked = clock[0]
            window.closed = len(rounds) > 200
        with unittest.mock.patch.object(collector.time, "monotonic", lambda: clock[0]), \
                self.assertLogs(collector.log, "WARNING") as logged:
            collector.Window.watch(window, threading.get_ident(), sleep)
        self.assertEqual(len(logged.output), 5, logged.output)
        self.assertLess(len(rounds), 100)                       # (then it ends)
        self.assertIn("the window's thread has not come round for 3 s. It is at", logged.output[0])
        self.assertIn("test_a_stuck_thread_is_one_line_in_the_log", logged.output[0])
        self.assertFalse([line for line in logged.output if "\n" in line or "dancer's" in line])   # (it has no window)


def tk_or_skip():
    """Skip the test where no window can be opened (no desktop, or a Python without tkinter)."""
    try:
        import tkinter
        tkinter.Tk().destroy()
    except Exception as error:      # ImportError, or TclError: no display
        raise unittest.SkipTest("no window can be opened here: %s" % error)


class WindowShown(CollectorCase):
    """The real window, where one can be opened (on Windows; skipped elsewhere). Its dancer stays off."""

    def setUp(self):
        super().setUp()
        tk_or_skip()
        gc.disable()                # (a window that is done with may only be cleaned up in the thread it was made in)
        self.addCleanup(gc.enable)
        self.addCleanup(gc.collect)
        for name, value in (("load_config", lambda folder: {"dancer_on": False}),
                            ("save_config", lambda **values: None)):            # (not this checkout's config.json)
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, value)

    def window(self, **given):
        made = collector.Window(argparse.Namespace(**dict(
            {"lang": "en", "server": None, "dancers_dir": None, "dancer": None, "demo": None, "data_dir": self.data_dir, "minutes": None,
             "handed_over": False}, **given)))
        self.addCleanup(made.close)
        return made

    def pump(self, made, until, seconds=10):
        end = time.monotonic() + seconds
        while not until():
            self.assertLess(time.monotonic(), end, "the window did not get there")
            made.root.update()
            time.sleep(0.01)

    def test_the_start_up_questions_have_the_same_answers_in_the_window(self):
        # Why: the administrator question decides whether the Chinese client can be read at all, and fast mode is
        # beta; the window must keep the console's answers and defaults (only a yes is yes, the update's default yes).
        for lang in ("zh", "en"):
            made, results = self.window(lang=lang), []
            made.offered = "9.9.9"

            def click(name):
                x, y, wide, high, _ = made.hots[name]
                at = {"x": int((x + wide / 2) * made.unit), "y": int((y + high / 2) * made.unit)}
                made.canvas.event_generate("<ButtonPress-1>", **at)
                made.canvas.event_generate("<ButtonRelease-1>", **at)

            def ask(question):
                with contextlib.redirect_stdout(io.StringIO()):
                    results.append(question())
            for question, press, expected in (
                    (lambda: collector.ask_fast_mode(made.asker("fast")), lambda: click("yes"), True),
                    (lambda: collector.ask_admin(made.asker("admin")), lambda: click("no"), False),
                    (lambda: collector.ask_admin(made.asker("admin")), lambda: made.answer(None), False),      # Enter
                    (lambda: made.asker("update")("prompt"), lambda: made.answer(None), "y"),
                    (lambda: made.asker("admin")("prompt", 0.6), lambda: None, None)):     # nobody answers in time
                del results[:]
                worker = threading.Thread(target=ask, args=(question,), daemon=True)
                worker.start()
                self.pump(made, lambda: "yes" in made.hots or results)
                self.assertEqual((made.state, made.working), ("asking", False))
                press()
                self.pump(made, lambda: not worker.is_alive())
                self.assertEqual(results, [expected])
                self.pump(made, lambda: "yes" not in made.hots)
            made.close()

    def test_a_stuck_window_stops_nothing_and_then_shows_how_it_is(self):
        # Why: Windows can keep a window from being drawn for as long as it likes (a stuck desktop, some screen capture
        # programs); collecting must go on unseen, and the window must not show what was true before that.
        window, made = self.window(), self.collector(minutes=10)
        window.attach(made)

        def run():
            with contextlib.redirect_stdout(io.StringIO()):
                made.run()
            made.close()
        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        worker.join(60)                                                 # (and nothing is done for the window)
        self.assertFalse(worker.is_alive())
        self.assertEqual(window.rates.matches, 0)
        window.tick()
        window.root.update()
        self.assertEqual((window.rates.matches, window.drawn["main"][0]), (made.stats["matches"], made.stats["matches"]))
        self.assertGreater(made.stats["matches"], 0)

    def test_the_log_holds_what_was_printed_and_what_was_missed_counts_as_read(self):
        # Why: everything a helper may have to do is explained there, and only there.
        window = self.window()
        window.hear("19:01:12 before\n")
        window.unread = True
        self.assertEqual((window.status()[2], window.log_look()), (collector.NEWS["en"], "red"))
        wide = window.base.w
        window.toggle_log()                                             # (it slides out to the right)
        self.assertEqual((window.base.w, window.log_look()), (wide + collector.DRAWER * window.unit, "gold"))
        window.hear("19:01:13 " + collector.both("after", "之后") + "\n")
        window.write_log()
        self.assertTrue(window.log_text.get("1.0", "end").startswith("19:01:12 before\n19:01:13 after\n之后\n"))
        self.assertFalse(window.unread)
        window.switch_language()                                        # (it is drawn again, in the other language)
        self.assertIn("19:01:13 after", window.log_text.get("1.0", "end"))
        for number in range(2500):
            window.hear("line %d\n" % number)
            window.write_log()
        text = window.log_text.get("1.0", "end")
        self.assertTrue(text.rstrip().endswith("line 2499") and len(text) < 120000)
        window.copy_log()
        self.assertEqual(window.root.clipboard_get(), window.text)
        window.toggle_log()
        window.hear("19:01:14 more\n")
        call_attention = collector.call_attention
        with unittest.mock.patch.object(collector, "window", window):
            call_attention()
        window.write_log()
        self.assertEqual((window.base.w, window.log_text, window.unread), (wide, None, True))   # (unread while it is in)

    def test_after_an_error_the_log_comes_out_once_the_window_is_used_and_only_then(self):
        # Why: it says what went wrong and what to do; but a run can end while its helper plays, and a window that
        # grew by itself then could come in front of the game.
        for code, used, opened in ((1, False, False), (1, True, True), (0, True, False)):
            window = self.window()
            window.hear("The collector is already running on this computer.\n")
            window.code = code
            with unittest.mock.patch.object(window.root, "focus_displayof", lambda: window.root if used else None):
                window.tick()
                window.tick()
            self.assertEqual(window.log_out, opened, (code, used))
            if opened:
                self.assertIn("already running", window.log_text.get("1.0", "end"))
                window.toggle_log()
                with unittest.mock.patch.object(window.root, "focus_displayof", lambda: window.root):
                    window.tick()
                self.assertFalse(window.log_out)                    # (put back by its reader: it stays in)
            window.close()

    def test_a_page_never_hides_or_answers_a_start_up_question(self):
        # Why: the administrator question decides whether the Chinese client can be read at all; a page over it, or a
        # "y" typed into a message taken as its answer, would hide it or answer it for the helper.
        window = self.window()
        window.toggle_log()
        wide = window.base.w
        window.show_page("help")
        self.assertEqual((window.base.w, sorted(window.hots)), (collector.Window.WIDE * window.unit, ["back"]))
        window.root.focus_force()
        window.root.update()
        window.root.event_generate("<Escape>")
        self.assertEqual((window.page, window.base.w), (None, wide))       # (the log is out again)
        window.show_page("messages")
        self.assertEqual(sorted(window.hots), ["attach", "back", "send"])
        window.writing.focus_force()
        question = window.question = ("admin", time.monotonic() + 30, queue.Queue())
        for key in ("y", "Return"):
            window.writing.event_generate("<KeyPress-%s>" % key)
        self.assertEqual((window.question, question[2].empty()), (question, True))
        window.tick()                                                   # (the window itself comes back, with it)
        self.assertEqual((window.page, window.draft), (None, "y\n"))
        self.pump(window, lambda: "yes" in window.hots)
        window.answer("n")
        self.assertEqual(question[2].get_nowait(), "n")

    def test_a_mistake_that_happens_again_and_again_is_said_once(self):
        # Why: the window looks twice a second; a mistake there would push everything else out of the log within hours.
        window = self.window()

        def broken():
            raise KeyError("a mistake")
        with unittest.mock.patch.object(window, "guide_dancer", broken), \
                self.assertLogs(collector.log, "ERROR") as logged:
            self.pump(window, lambda: window.text)
            end = time.monotonic() + 1.7
            self.pump(window, lambda: time.monotonic() > end)
        self.assertEqual((len(logged.output), window.text.count("KeyError: 'a mistake'"), window.unread), (1, 1, True))

    def test_closing_the_window_tells_arenasweats_once(self):
        # Why: a collector that somebody closed must not look like one that crashed, or that other software stopped.
        window, told = self.window(), []
        window.made = argparse.Namespace(closing=told.append)
        window.close()
        window.close()
        self.assertEqual((told, window.closed), ([2], True))

    def test_windows_asking_the_dancer_to_close_closes_it_all_as_the_x_does(self):
        # Why: taskkill and Task Manager's End task ask each of a program's windows to close, and the dancer's is one;
        # a collector that went on with no window to close it by, or that ended without a word, would look broken.
        window, told, closed = self.window(), [], []
        window.made = argparse.Namespace(closing=told.append)
        window.dancer = argparse.Namespace(asked_to_close=True, place=None, good=None, close=lambda *given: closed.append(1))
        window.tick()
        self.assertEqual((told, window.closed, closed), ([2], True, [1]))

    def key(self, made, event, name, x=None, y=None):
        """A press or release of the mouse on one of its keys (or at this place, in pixels)."""
        left, top, wide, high, _ = made.hots[name]
        made.canvas.event_generate(event, x=int((left + wide / 2) * made.unit) if x is None else x,
                                   y=int((top + high / 2) * made.unit) if y is None else y)

    def test_its_x_closes_it_and_answers_no_question(self):
        # Why: the X is the only one there is now. It must end the collector as cleanly as a title bar's did, and never
        # count as an answer, such as a yes to running as administrator.
        window, told = self.window(), []
        window.made = argparse.Namespace(closing=told.append, notify=lambda: None)
        question = window.question = ("admin", time.monotonic() + 30, queue.Queue())
        self.pump(window, lambda: "yes" in window.hots)
        self.key(window, "<ButtonPress-1>", "close")
        self.key(window, "<ButtonRelease-1>", "close", x=window.base.w // 2, y=3 * window.unit)     # (let go beside it)
        self.key(window, "<ButtonPress-1>", "yes")
        self.key(window, "<ButtonRelease-1>", "close")                                              # (and the other way)
        self.assertEqual((window.closed, window.question, told), (False, question, []))
        self.key(window, "<ButtonPress-1>", "minimise")
        self.key(window, "<ButtonRelease-1>", "minimise")
        self.pump(window, lambda: not window.visible)
        self.assertEqual((window.root.state(), window.closed, window.question), ("iconic", False, question))
        window.root.deiconify()
        self.pump(window, lambda: window.visible)
        with self.assertNoLogs(collector.log, "ERROR"):
            self.key(window, "<ButtonPress-1>", "close")
            self.key(window, "<ButtonRelease-1>", "close")
        self.assertEqual((window.closed, told, question[2].empty()), (True, [2], True))

    def test_the_window_can_never_be_lost_with_its_log_out_or_not(self):
        # Why: without a title bar, only its keys minimise and close it, and only its body moves it: off the screen, or
        # on one that is unplugged, nobody could ever get it back.
        made = self.window(demo="no_league")
        self.pump(made, lambda: made.visible)

        def is_inside():
            x, y = made.root.winfo_rootx(), made.root.winfo_rooty()
            return made.inside(x, y, made.middle()) == (x, y)
        left, top, right, bottom = made.work_area(made.middle())
        made.put(right - made.base.w, top, made.middle())               # (at the right of the screen, the log comes
        made.toggle_log()                                               # out to the left)
        made.root.update()
        self.assertTrue(is_inside())
        for x, y in ((-9000, -9000), (30000, 200), (200, 30000)):
            made.root.geometry("+%d+%d" % (x, y))               # (as when its screen is gone)
            self.pump(made, lambda: not is_inside())
            self.pump(made, is_inside)                          # (it comes back by itself)
        made.canvas.event_generate("<ButtonPress-1>", x=made.base.w // 2, y=3 * made.unit)
        for x, y in ((-9000, 50), (30000, 30000), (60, -9000)):
            with unittest.mock.patch.object(made.root, "winfo_pointerxy", lambda: (x, y)):
                made.canvas.event_generate("<Motion>", x=5, y=5, state=0x100)
            made.root.update()
            self.assertTrue(is_inside(), (x, y))
        made.canvas.event_generate("<ButtonRelease-1>", x=5, y=5)
        self.assertIsNone(made.held)

    def test_a_whole_test_run_in_the_window(self):
        # Why: this is the program as people use it, from its start to the file a test run leaves.
        seen, tick = {}, collector.Window.tick

        def ticked(window):
            tick(window)
            if window.code is not None and not seen:
                seen.update(state=window.state, matches=window.rates.matches, told=window.told, code=window.code)
                window.root.after(100, window.close)
        with unittest.mock.patch.object(collector.Window, "tick", ticked):
            code = collector.main(["--test-run", "--window", "--minutes", "0.05", "--league-dir", self.league_dir,
                                   "--data-dir", self.data_dir])
        self.assertEqual((code, seen["code"], seen["state"]), (0, 0, "test_done"))
        self.assertEqual(seen["matches"], seen["told"]["matches"])
        self.assertGreater(seen["matches"], 0)
        self.assertTrue(os.path.isfile(seen["told"]["report"]))

    def windows_chinese(self):
        """Measure Chinese as Windows draws it (chinese_shapes: 12 units a mark, its punctuation trimmed to about 6),
        not as the question marks it is off Windows, so the widths checked are the ones helpers see."""
        saved = dict(collector.chinese)

        def restore():
            collector.chinese.clear()
            collector.chinese.update(saved)
            collector.text_mask.cache_clear()
        self.addCleanup(restore)
        self.addCleanup(setattr, collector, "chinese_shapes", collector.chinese_shapes)
        collector.chinese_shapes = lambda text, faces=None: {
            mark: [[True] * (6 if mark in "，。：？“”" else 12) for _ in range(12)] for mark in text}
        collector.chinese.clear()
        collector.text_mask.cache_clear()

    def test_the_demo_shows_every_state_and_needs_no_client_and_no_server(self):
        # Why: admin, the pictures and the release check use it; it must never read a League client or reach ArenaSweats.
        self.windows_chinese()
        for name in ("request_url", "lockfile_paths", "game_running"):
            self.addCleanup(setattr, collector, name, getattr(collector, name))
            setattr(collector, name, lambda *args, name=name, **kwargs: self.fail("the demo used %s" % name))
        self.assertEqual(collector.main(["--demo", "--minutes", "0.02", "--data-dir", self.data_dir]), 0)
        for lang in ("en", "zh"):
            window = self.window(demo="all", lang=lang)
            for state in collector.DEMO_STATES:
                window.demo_show(state)
                window.tick()
                self.assertEqual(window.state, "asking" if state.startswith("ask_") else state)
                _, words, line = window.status()
                bold = lang == "en" and collector.text_mask(words, True).w <= window.ROOM
                self.assertLessEqual(collector.text_mask(words, bold).w, 85, words)             # (they fit beside the keys)
                if line:                                    # (and below them, left of the LOG key: see draw_status)
                    self.assertLess(54 + collector.text_mask(line).w, window.hots["log"][0], line)
            (x, _, wide, _, _), language = window.hots["dancer"], window.hots["language"]
            for text in collector.WORDS[lang]["click"]:         # (between the dancer's box and the language key)
                self.assertLess(x + wide + 4 + collector.text_mask(text).w, language[0] - 1, text)
            window.close()
        self.assertEqual(self.fake.requests, [])


if __name__ == "__main__":
    unittest.main()
