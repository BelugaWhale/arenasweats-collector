#!/usr/bin/env python3
"""How long should an install wait before it is handed the next block of a list it has read, and what does it cost?

    python server/tools/repeat_waits.py --helpers 1 --hours 48 day 6 10 15 20     # a line for each wait
    python server/tools/repeat_waits.py --list                                     # the other cases

It plays the real collector (collector.py, one for each helper, in fast mode) and ingest.py itself, with a League client
each that behaves as the one measured on OC1 on 30 Nov 2026 (tests/fake_lcu.py, as_measured: it keeps a copy of a list for
5 minutes from when it was fetched, and takes 0.45 MB for each list entry that is new to its run). Requests take as long as
on Tencent clients: 0.075 s for each match listed (15 s for 200), 0.08 s for a match, one at a time. Only the network is
left out: what they ask each other for goes straight from one to the other. All of it happens in one pretend time.

The players and matches are simulate.py's made-up world (shaped like HN1's; see there), smaller, with matches from
before the season further down each list. The server starts empty on 30 Nov, so it has a whole season to catch up on. A
client restarts every 8 hours, which clears its copies and memory. With --run-mb, a helper takes no more lists once the
entries its client has listed in that run take that much (a stand-in for the release after 0.3.11, which stops reading
lists at 6 GB; the lists it already holds are still read). It is always on and nobody plays, so the numbers compare the
rules; they are not what a real server gets. Nothing here knows how long Tencent's clients keep a copy (--life tries
other times), or how much memory they take.
"""

import argparse
import bisect
import contextlib
import heapq
import io
import json
import logging
import os
import sys
import tempfile
import threading
import time
import types

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for folder in ("", "server", "tests", os.path.join("server", "tools")):
    sys.path.insert(0, os.path.join(ROOT, folder))
import collector  # noqa: E402
import ingest  # noqa: E402
import simulate  # noqa: E402
from fake_lcu import FakeClient, PretendFlights  # noqa: E402

START = 55.0                    # days into the season (30 Nov 2026) when the helpers start, on an empty server
ENTRY_SECONDS, MATCH_SECONDS, COPY_ANSWER, CALL_SECONDS = 0.075, 0.08, 0.05, 0.3    # how long answers take: a match in a
                                # list, a match in full, a list from the copy; ArenaSweats
RESTART_HOURS = 8               # a League client restarts this often (each at another time)
WORTH_FROM = 1000               # see worth_at_least
BEFORE_SEASON = 400             # matches from before the season at the end of each list
FIRST_ID, OTHER_ID, OLD_ID = 5 * 10 ** 9, 10 ** 12, 5 * 10 ** 4      # ids: Arena matches, and others' (in those, from
                                # OLD_ID on: from before the season)


class SharedClock:
    """Pretend time shared by several collectors, each in a thread of its own. Only one thread runs at a time; one that
    sleeps hands the turn to the one that wakes first, and time jumps there."""

    def __init__(self):
        self.time, self.order, self.sleepers = 0.0, 0, []
        self.done, self.errors = threading.Event(), []

    def now(self):
        return self.time

    def sleep(self, seconds):
        wake = self.time + max(0.0, seconds)
        if not self.sleepers or wake <= self.sleepers[0][0]:        # nobody else wakes before
            self.time = wake
            return
        turn = threading.Semaphore(0)
        self.add(wake, turn)
        self.hand_on()
        turn.acquire()

    def add(self, wake, turn):
        self.order += 1
        heapq.heappush(self.sleepers, (wake, self.order, turn))

    def hand_on(self):
        if self.sleepers:
            self.time, _, turn = heapq.heappop(self.sleepers)
            turn.release()
        else:
            self.done.set()

    def run(self, tasks):
        """Run each (start, task) in a thread, taking turns, until all have ended."""
        def thread(task, turn):
            turn.acquire()
            try:
                task()
            except BaseException as error:
                self.errors.append(error)
            self.hand_on()
        for start, task in tasks:
            turn = threading.Semaphore(0)
            self.add(start, turn)
            threading.Thread(target=thread, args=(task, turn), daemon=True).start()
        self.hand_on()
        self.done.wait()
        if self.errors:
            raise self.errors[0]


class Lists:
    """What the match lists of a made-up world's players (simulate.World) hold at any moment, all modes together, and
    the matches in them in full. Times are in days since the season began."""

    def __init__(self, world, season):
        self.world, self.season, self.kept = world, season, {}

    def puuid(self, player):
        return "made-up-player-%09d" % player

    def stamp(self, when):
        return int((self.season + when * 86400) * 1000)

    def entries(self, player):
        """When each match in the player's list was played, the oldest first, and its id."""
        if player not in self.kept:
            world, entries = self.world, list(zip(self.world.ptimes[player], (
                FIRST_ID + match for match in self.world.pmatches[player])))
            rate = world.other[player]
            last = min(world.days, world.quit_at[player])
            entries += [((k + 1) / rate, OTHER_ID + player * 10 ** 5 + k) for k in range(int(rate * last))] if rate else []
            entries.sort()
            pace = self.pace(player, entries)
            before = [(-(k + 1) / pace, OTHER_ID + player * 10 ** 5 + OLD_ID + k) for k in range(BEFORE_SEASON)]
            entries = before[::-1] + entries
            self.kept[player] = ([when for when, _ in entries], [name for _, name in entries])
        return self.kept[player]

    @staticmethod
    def pace(player, entries):
        """Matches a day before the season: as many as while the player played this season."""
        days = max(5.0, entries[-1][0] - entries[0][0]) if entries else 5.0
        return min(30.0, max(0.5, len(entries) / days))

    def places(self, player, now, begin, end):
        times, names = self.entries(player)
        newest = bisect.bisect_right(times, now) - 1
        return [names[place] for place in range(newest - begin, max(newest - end - 1, -1), -1)]

    def played(self, game_id):
        if game_id < OTHER_ID:
            return self.world.mtime[game_id - FIRST_ID]
        player, number = divmod(game_id - OTHER_ID, 10 ** 5)
        if number < OLD_ID:
            return (number + 1) / self.world.other[player]
        times, names = self.entries(player)
        return times[BEFORE_SEASON - 1 - (number - OLD_ID)]

    def short(self, game_id):
        arena = game_id < OTHER_ID
        return {"gameId": game_id, "platformId": "HN1", "gameCreation": self.stamp(self.played(game_id)),
                "gameMode": "CHERRY" if arena else "CLASSIC", "queueId": 1700 if arena else 420}

    def __contains__(self, game_id):
        return FIRST_ID <= game_id < FIRST_ID + len(self.world.mtime)

    def __getitem__(self, game_id):
        lobby = self.world.mplayers[game_id - FIRST_ID]
        return dict(self.short(game_id), gameDuration=1200,
                    participants=[{"participantId": seat, "championId": 1, "stats": {"subteamPlacement": 1 + seat // 3}}
                                  for seat in range(len(lobby))],
                    participantIdentities=[{"participantId": seat, "player": {"puuid": self.puuid(player)}}
                                           for seat, player in enumerate(lobby)])

    def get(self, game_id, default=None):
        return self[game_id] if game_id in self else default


class Client(FakeClient):
    """A helper's League client, as measured on 30 Nov 2026, in the made-up world."""

    def __init__(self, lists, me, clock, life):
        super().__init__(players=1, arena=0, other=0, platform="HN1", clock=clock)
        self.as_measured()
        self.saved_for = life
        self.lists, self.me, self.games = lists, lists.puuid(me), lists
        self.entry_seconds, self.saved_seconds = ENTRY_SECONDS, COPY_ANSWER
        self.delay = lambda path: MATCH_SECONDS
        self.peak = 0.0                                     # the most memory its entries took in one run (MB)
        self.kinds = {"re-reads": [0, 0], "first reads": [0, 0], "deeper blocks": [0, 0]}     # lists fetched afresh, and
                                                            # the entries new to the run in them

    def places(self, puuid, begin, end):
        return self.lists.places(int(puuid[-9:]), START + self.clock.now() / 86400, begin, end)

    def summary(self, game_id, puuid):
        return self.lists.short(game_id)

    def listed(self, puuid, begin, end):
        before, answer = self.new_entries, super().listed(puuid, begin, end)
        if not answer[3]:
            kind = self.kinds["deeper blocks" if begin else "first reads" if end - begin + 1 >= 200 else "re-reads"]
            kind[0], kind[1] = kind[0] + 1, kind[1] + self.new_entries - before
        return answer

    def forget(self):
        self.peak = max(self.peak, self.memory)
        super().forget()

    @staticmethod
    def reply(handler, status, data):
        handler.status, handler.data = status, data


def straight_lines(clients):
    """The collector asks its client, and ArenaSweats, without a network: the same requests, straight to the code that
    answers them. `clients`: address -> Client. Returns what to put back."""
    app = ingest.app.test_client()

    def get(lcu, path, timeout=collector.LCU_SECONDS):
        if not any(pattern.fullmatch(path) for pattern in collector.LCU_ALLOWED):
            raise ValueError("refused: not on the allowed list: " + path)
        lcu.sent += 1
        handler = types.SimpleNamespace(path=path, headers=lcu.headers)
        clients[lcu.base].handle(handler, "GET")
        lcu.last = (path, time.monotonic(), handler.status)
        return handler.status, handler.data

    def request_url(url, body, headers, method, timeout=30):
        answer = app.open("/" + url.split("/", 3)[3], method=method, data=body, headers=headers)
        return answer.status_code, answer.get_data(), answer.headers
    before = [(collector.Lcu, "get", collector.Lcu.get), (collector, "request_url", collector.request_url)]
    collector.Lcu.get, collector.request_url = get, request_url
    for name, value in (("process_table", lambda: {}), ("running_programs", lambda: []), ("installer_dirs", lambda: []),
                        ("installed_dirs", lambda: []), ("is_elevated", lambda: None)):
        before.append((collector, name, getattr(collector, name)))
        setattr(collector, name, value)
    return before


# ---------------------------------------------------------------------------
# The cases: what each changes in ingest.py (name -> value). "day" is how it is now.
# ---------------------------------------------------------------------------
NO_COPY = ("AND NOT EXISTS (SELECT 1 FROM copies c WHERE c.platform = players.platform AND c.puuid = players.puuid AND "
           "c.contributor_id = this_install() AND c.at > this_copied()) ORDER BY due_at LIMIT ?")


def waits(minutes, **changes):
    return dict({"COPY_SECONDS": int(minutes * 60)}, **changes)


def tops(sql):
    """Lists due again are not handed to an install whose client may hold a copy of them either."""
    return sql.replace("ORDER BY due_at LIMIT ?", NO_COPY)


def own_first(sql):
    """Lists due again go to the install that read them last (only what is new then takes its client memory), and to
    others once they have been due for half an hour."""
    return sql.replace("ORDER BY due_at LIMIT ?",
                       "AND (reader = this_install() OR due_at <= this_now() - 1800) ORDER BY due_at LIMIT ?")


def worth_at_least(floor):
    """Lists not read in one request yet, and deeper blocks, that should show fewer than `floor` new matches are not
    handed out at all (a read of 200 takes a client 90 MB), once the server holds WORTH_FROM matches. Until then
    everything is worth little on paper: without that, an empty server never reads its first list."""
    judge = ingest.worths

    def worths(db, platform, now):
        judged = judge(db, platform, now)
        if db.execute("SELECT COUNT(*) FROM games WHERE platform = ?", (platform,)).fetchone()[0] < WORTH_FROM:
            return judged
        return dict(judged, order=[entry for entry in judged["order"] if entry[0] >= floor],
                    deeper=[entry for entry in judged["deeper"] if entry[0] >= floor])
    # (Players in a number of held matches not judged yet are only looked up by FIRST_READS: they are judged first.)
    return {"worths": worths, "FIRST_READS": ingest.FIRST_READS.replace("LIMIT ?", (
        "LIMIT ? * (SELECT COUNT(*) < %d FROM (SELECT 1 FROM games LIMIT %d))" % (WORTH_FROM, WORTH_FROM)))}


TOPS = tops(ingest.DUE_TOP)
SHORT = {"PAGE": 10, "SPARE": 1.25}         # re-reads of fewer places: 10 at a time, with a quarter to spare
CASES = {
    "day": {},
    "6": waits(6), "8": waits(8), "10": waits(10), "15": waits(15), "20": waits(20),
    "tops too": waits(10, DUE_TOP=TOPS),
    "short": waits(10, DUE_TOP=TOPS, **SHORT),
    "own first": waits(10, DUE_TOP=own_first(TOPS)),
    "due at 15": waits(10, DUE_TOP=TOPS, TARGET_SEEN=15),
    "due at 20": waits(10, DUE_TOP=TOPS, TARGET_SEEN=20),
    "worth 5": waits(10, DUE_TOP=TOPS, **worth_at_least(5)),
    "worth 10": waits(10, DUE_TOP=TOPS, **worth_at_least(10)),
    "day worth 5": worth_at_least(5),
    "short, worth 5": waits(10, DUE_TOP=TOPS, **dict(SHORT, **worth_at_least(5))),
    "short, own, worth 5": waits(10, DUE_TOP=own_first(TOPS), **dict(SHORT, **worth_at_least(5))),
}


def play(world, case, helpers, hours, life, run_mb=None):
    """Play a case. Returns its numbers: one set for every hour, and the totals."""
    clock = SharedClock()
    season = ingest.date_ms(ingest.DEFAULT_SEASON_START) / 1000
    wall = lambda: season + START * 86400 + clock.now()
    lists = Lists(world, season)
    changes = dict(CASES[case], clock=wall, MIN_FREE_BYTES=0, REQUESTS_PER_MINUTE=10 ** 9, GAMES_PER_DAY=10 ** 9)
    before = [(ingest, name, getattr(ingest, name)) for name in changes]
    connect = ingest.connect

    def connect_here():
        db = connect()
        db.create_function("this_install", 0, lambda: ingest.g.contributor)
        db.create_function("this_copied", 0, lambda: int(wall()) - ingest.COPY_SECONDS)
        db.create_function("this_now", 0, lambda: int(wall()))
        return db
    before.append((ingest, "connect", connect))
    for name, value in dict(changes, connect=connect_here).items():
        setattr(ingest, name, value)
    path_before = os.environ.get("INGEST_DB")
    folder = tempfile.TemporaryDirectory(dir="/dev/shm" if os.path.isdir("/dev/shm") else None)
    os.environ["INGEST_DB"] = os.path.join(folder.name, "ingest.db")
    ingest.fits.clear()
    db, clients, rows = ingest.connect(), {}, []
    db.executemany("INSERT OR REPLACE INTO settings VALUES(?, ?)", [("fast_flight", "1"), ("season_start", str(int(season * 1000)))])
    # Each helper's account: somebody who played a fair amount lately.
    starts = [player for player in range(world.players) if sum(
        1 for when in world.ptimes[player] if START - 3 < when < START) > 10][:helpers]
    for number in range(helpers):
        db.execute("INSERT INTO contributors(name, key_hash, created_at) VALUES(?, ?, 0)",
                   ("auto-%08d" % number, ingest.hash_key("as_" + "%024d" % number)))
    db.commit()
    folders, played = [], sum(1 for when in world.mtime if when < START)
    for number, me in enumerate(starts):
        client = Client(lists, me, clock, life)
        league, data = os.path.join(folder.name, "League%d" % number), os.path.join(folder.name, "data%d" % number)
        os.makedirs(data)
        client.write_lockfile(league)
        clients["http://127.0.0.1:%d" % client.port] = client
        folders.append((league, data, client))
    before += straight_lines(clients)

    def helper(number):
        league, data, client = folders[number]
        server = collector.Server("http://127.0.0.1:9/collector", "as_" + "%024d" % number)
        server.url = "http://127.0.0.1:9"
        opts = argparse.Namespace(league_dir=league, delay=2.0, minutes=(hours * 3600 - clock.now()) / 60,
                                  since=int(season * 1000), fast=True)
        made = collector.Collector(opts, data, server, sleep=clock.sleep, now=clock.now, wall=wall)
        made.flights = PretendFlights(clock, client, CALL_SECONDS)
        made.flights.flown = types.SimpleNamespace(append=lambda flight: None)     # (not kept: there are hundreds of thousands)
        client.requests = LastOnly()
        if run_mb:
            room = made.list_room
            made.list_room = lambda: 0 if client.memory >= run_mb else room()
        try:
            made.run()
        finally:
            made.close()

    def look():
        """Every hour: how far it all is; and each client that is due to restarts."""
        db = ingest.connect()                   # (this thread's own)
        while clock.now() < hours * 3600 - 1:
            clock.sleep(3600)
            hour = round(clock.now() / 3600)
            held, old = db.execute("SELECT COUNT(*), SUM(created_ms < ?) FROM games", (lists.stamp(START),)).fetchone()
            windows = db.execute("SELECT COALESCE(SUM(fresh), 0), COALESCE(SUM(copied + ignored), 0), COALESCE(SUM(new), 0) "
                                 "FROM deep_days").fetchone()
            waiting = db.execute("SELECT COUNT(*) FROM players INDEXED BY players_deep WHERE platform = 'HN1' AND "
                                 "deep > 0").fetchone()[0]
            unread = db.execute("SELECT COUNT(*) FROM players INDEXED BY players_back WHERE platform = 'HN1' AND back = 0 "
                                "AND games >= ?", (ingest.REGULAR,)).fetchone()[0]
            for number, (_, _, client) in enumerate(folders):
                client.peak = max(client.peak, client.memory)
                if (hour + number * RESTART_HOURS // max(helpers, 1)) % RESTART_HOURS == 0:
                    client.forget()
            rows.append({"hour": hour, "held": held, "old": (old or 0) / played, "windows": windows[0], "missed": windows[1],
                         "window_new": windows[2], "waiting": waiting, "unread": unread,
                         "entries": sum(client.new_entries for _, _, client in folders),
                         "copies": sum(client.from_copy for _, _, client in folders)})
        db.close()
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            clock.run([(number * 7.0, lambda number=number: helper(number)) for number in range(helpers)] + [(1.0, look)])
        numbers = totals(db, world, rows, folders, hours)
    finally:
        for owner, name, value in reversed(before):
            setattr(owner, name, value)
        db.close()
        for _, _, client in folders:
            client.close()
        if path_before is None:
            os.environ.pop("INGEST_DB", None)
        else:
            os.environ["INGEST_DB"] = path_before
        folder.cleanup()
    return dict(numbers, case=case, hours_seen=rows)


class LastOnly:
    """Stands in for the fake client's list of requests, which PretendFlights only looks at the last of."""

    def __init__(self):
        self.last = None

    def append(self, request):
        self.last = request

    def __getitem__(self, _):
        return self.last


def totals(db, world, rows, folders, hours):
    pace = [json.loads(text) for text, in db.execute("SELECT report FROM contributor_pace")]
    seconds = sum(report.get("seconds", 0) for report in pace)
    sizes = db.execute("SELECT SUM(CASE WHEN asked < 200 THEN fresh END), SUM(CASE WHEN asked < 200 THEN listed END), "
                       "SUM(CASE WHEN asked < 200 THEN new END), SUM(CASE WHEN asked >= 200 THEN fresh END), "
                       "SUM(CASE WHEN asked >= 200 THEN listed END), SUM(CASE WHEN asked >= 200 THEN new END) "
                       "FROM size_days").fetchone()
    late = START + hours / 24 - 0.25                # (matches of the last 6 hours may still be on their way)
    new = [match for match, when in enumerate(world.mtime) if START <= when < late]
    got = dict(db.execute("SELECT game_id - %d, received_at * 1000 - created_ms FROM games WHERE created_ms >= ?" % FIRST_ID,
                          (int((ingest.date_ms(ingest.DEFAULT_SEASON_START) / 1000 + START * 86400) * 1000),)))
    delays = sorted(got[match] / 3600000 for match in new if match in got)
    kinds = {kind: [sum(client.kinds[kind][part] for _, _, client in folders) for part in (0, 1)] for kind in folders[0][2].kinds}
    return {"kinds": kinds, "idle": sum(report.get("idle", 0) for report in pace) / max(seconds, 1), "small": sizes[:3], "full": sizes[3:],
            "peak": max(client.peak for _, _, client in folders),
            "new_held": len(delays) / max(len(new), 1), "delay": delays[len(delays) // 2] if delays else None,
            "delay_90": delays[int(len(delays) * 0.9)] if delays else None}


def line(result):
    """One line of the table, from the numbers `play` gives."""
    rows, last = result["hours_seen"], result["hours_seen"][-1]
    reach = lambda test: next(("%3d" % row["hour"] for row in rows if test(row)), "  -")
    entries, held = last["entries"], last["held"]
    return "%-15s %6.0f %5.1f%% %6d %5d %4s %4s %4s %5s %6d %6.0f %7.2f %6.0f %5.0f%% %5.1f %5.1f" % (
        result["case"], held / last["hour"], 100 * result["idle"], last["windows"], last["copies"],
        reach(lambda row: row["old"] >= 0.9), reach(lambda row: row["old"] >= 0.95), reach(lambda row: row["old"] >= 0.99),
        reach(lambda row: row["hour"] > 2 and row["waiting"] + row["unread"] == 0), entries / last["hour"],
        entries / last["hour"] * 0.45, held / max(entries * 0.45, 1), result["peak"], 100 * result["new_held"],
        result["delay"] or 0, result["delay_90"] or 0)


HEAD = ("%-15s matches idle  deeper lists hours to hold of the season  list entries new to  matches  most  new matches:\n"
        "%-15s  an hour        blocks from 90%%  95%%  99%%  all     the run, an hour   for   in one held, hours until\n"
        "%-15s                  read copy            read  entries  MB      1 MB   run MB       half  9 in 10")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("cases", nargs="*", default=["day", "6", "10", "15", "20"], help="which to play (see --list)")
    parser.add_argument("--helpers", type=int, default=1)
    parser.add_argument("--hours", type=int, default=48)
    parser.add_argument("--matches-a-day", type=int, default=600, help="the size of the made-up server")
    parser.add_argument("--life", type=int, default=300, help="seconds clients keep a copy, from when it was fetched")
    parser.add_argument("--run-mb", type=float, help="take no more lists once a run's entries take this much memory")
    parser.add_argument("--only-arena", type=float, default=0.15, help="share of regulars who play only Arena")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--json", help="also write every number, hour by hour, to this file")
    parser.add_argument("--list", action="store_true", help="name the cases")
    args = parser.parse_args()
    if args.list:
        print("\n".join(CASES))
        return
    logging.disable(logging.CRITICAL)
    simulate.PURE = args.only_arena
    world = simulate.World(int(START + args.hours / 24) + 1, args.matches_a_day, args.seed)
    print("%d helper(s), %d hours, a server of %d Arena matches a day (%d before the start), copies kept for %d s, %s" % (
        args.helpers, args.hours, args.matches_a_day, sum(1 for when in world.mtime if when < START), args.life,
        "at most %.0f MB of list entries a run" % args.run_mb if args.run_mb else "any memory"))
    print(HEAD % ("", "", ""), flush=True)
    results = []
    for case in args.cases:
        began = time.time()
        results.append(play(world, case, args.helpers, args.hours, args.life, args.run_mb))
        print(line(results[-1]) + "   (%.0f s to play)" % (time.time() - began), flush=True)
        if args.json:
            with open(args.json, "w", encoding="utf-8") as handle:
                json.dump({"arguments": vars(args), "results": results}, handle)


if __name__ == "__main__":
    main()
