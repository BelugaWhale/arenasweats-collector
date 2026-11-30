#!/usr/bin/env python3
"""What one unattended night brings, by the limit on list entries, the order of work and how long an install waits before
it is handed the next block of a list it has read.

    python server/tools/repeat_waits.py --build 0.8 /dev/shm/server80      # a server 80% held, to start from (once)
    python server/tools/repeat_waits.py --from /dev/shm/server80 --helpers 1 --stop 11300 day 10 short
    python server/tools/repeat_waits.py --list                             # the cases

It plays the real collector (collector.py, one for each helper) and ingest.py itself, with a League client each that
behaves as the one measured on OC1 on 30 Nov 2026 (tests/fake_lcu.py, as_measured: it keeps a copy of a list for 5
minutes from when it was fetched, and takes 0.45 MB for each list entry that is new to its run). Requests take as long
as on Tencent clients: 0.075 s for each match listed (15 s for 200), 0.08 s for a match, one at a time. Only the
network is left out: what they ask each other for goes straight from one to the other. All of it happens in one
pretend time.

A night is one run of each client: nobody restarts it. --stop N: no more lists once the run has listed N new entries,
as the release after 0.3.11 does at a memory limit; matches go on. How many entries a limit is depends on what one
takes, which is not known on Tencent's clients: with League at 1,045 MB before any list (admin's client on OC1),
6,144 MB is 11,300 entries at 0.45 MB (as measured there), 34,000 at 0.15 and 102,000 at 0.05; 8,192 MB is 15,900,
47,600 and 143,000. (On 28 Nov one client on HN10 listed about 100,000 or more in one run.) --ends LOW HIGH: no limit,
but the client closes after a number of new entries between those (some helpers' clients seem to have ended after
19,000-27,000) and stays closed. --spread: a helper reads its lists over the whole
night instead of as soon as it can.

The players and matches are simulate.py's made-up world (shaped like HN1's; see there), with matches from before the
season further down each list. The helpers of --build are others, whose clients are closed by the time the night
starts. Their copies stay on record, so nobody is kept from a list because of them. The made-up helpers never play or
pause, so the numbers compare the rules; they are not what a real server gets. Nothing here knows how long Tencent's
clients keep a copy (--life tries other times), or how much memory they take.

The score is admin's (30 Nov 2026), for one night and one PC: matches * W / (1 + E), W = 1 / (1 - the share held when
the night starts, 0.9 at most), E the average GB the entries took while the helper was collecting, at 0.45 MB each
(--json also keeps that GB, for other sizes). The season starts on 9 Oct 2026.
"""

import argparse
import bisect
import collections
import contextlib
import heapq
import io
import json
import logging
import os
import random
import shutil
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

SEASON = "2026-10-09"           # its start (moved there from 6 Oct on 30 Nov 2026: see policy --season-start)
START = 52.0                    # days into the season (30 Nov 2026) when the helpers start, on an empty server
ENTRY_SECONDS, MATCH_SECONDS, COPY_ANSWER, CALL_SECONDS = 0.075, 0.08, 0.05, 0.3    # how long answers take: a match in a
                                # list, a match in full, a list from the copy; ArenaSweats
LOOK_SECONDS = 300              # how often the numbers are written down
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
        self.ends_at, self.ended = None, lambda: None       # it closes after this many new entries (None: never)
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
        if self.ends_at and len(self.entries) >= self.ends_at:
            self.ended()
        return answer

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
BLOCK = lambda size: {"DEFAULT_BLOCK": size}            # first reads and deeper blocks of fewer places
CASES = {
    "day": {},
    "block 100": waits(10, DUE_TOP=TOPS, **BLOCK(100)), "block 60": waits(10, DUE_TOP=TOPS, **BLOCK(60)),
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


def play(world, case, helpers=1, hours=10.0, life=300, fast=True, stop=None, ends=None, spread=False, begin=None,
         until=None, seed=1):
    """Play a case: `hours` of `helpers` helpers, from a server saved by --build (`begin`: its folder) or an empty one,
    or `until` this share of the season's matches played before the start is held. Returns its numbers."""
    season, rng = ingest.date_ms(SEASON) / 1000, random.Random(seed)
    clock, lists = SharedClock(), Lists(world, season)
    saved = json.load(open(os.path.join(begin, "time.json"), encoding="utf-8")) if begin else {"time": 0.0}
    opened = clock.time = saved["time"]
    night = opened + hours * 3600
    wall = lambda: season + START * 86400 + clock.now()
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
    if begin:
        shutil.copy(os.path.join(begin, "ingest.db"), os.environ["INGEST_DB"])
    ingest.fits.clear()
    ingest.prepared.clear()
    ingest.recent.clear()
    ingest.seen_written.clear()
    db, clients = ingest.connect(), {}
    db.executemany("INSERT OR REPLACE INTO settings VALUES(?, ?)", [("fast_flight", "1"), ("season_start", str(int(season * 1000)))])
    # Each helper's account: somebody who played a fair amount lately. (Other people than the helpers of --build.)
    tag = "night" if begin else "build"
    starts = [player for player in range(world.players) if sum(
        1 for when in world.ptimes[player] if START - 3 < when < START) > 10][3 * bool(begin):][:helpers]
    keys = ["as_%s%020d" % (tag, number) for number in range(helpers)]
    for key in keys:
        db.execute("INSERT INTO contributors(name, key_hash, created_at) VALUES(?, ?, 0)", (key[3:], ingest.hash_key(key)))
    db.commit()
    ids = [db.execute("SELECT id FROM contributors WHERE name = ?", (key[3:],)).fetchone()[0] for key in keys]
    played = sum(1 for when in world.mtime if when < START + opened / 86400)
    held_at_start = db.execute("SELECT COUNT(*) FROM games").fetchone()[0] / max(played, 1)
    folders = []
    for number, me in enumerate(starts):
        client = Client(lists, me, clock, life)
        client.ends_at = rng.randint(*ends) if ends else None
        league, data = os.path.join(folder.name, "League%d" % number), os.path.join(folder.name, "data%d" % number)
        os.makedirs(data)
        client.write_lockfile(league)
        clients["http://127.0.0.1:%d" % client.port] = client
        folders.append({"league": league, "data": data, "client": client, "stopped": None, "over": None, "gb": []})
    before += straight_lines(clients)

    def full(number):
        """Whether this helper takes no more lists for now (see --stop and --spread)."""
        client, mine = folders[number]["client"], folders[number]
        allowed = stop * min(1.0, 0.02 + (clock.now() - opened) / (0.9 * hours * 3600)) if stop and spread else stop
        reached = bool(allowed and len(client.entries) >= allowed)
        if reached and mine["stopped"] is None and len(client.entries) >= stop:
            mine["stopped"] = clock.now()
        return reached

    def helper(number):
        mine = folders[number]
        server = collector.Server("http://127.0.0.1:9", keys[number])
        opts = argparse.Namespace(league_dir=mine["league"], delay=2.0, minutes=(night - clock.now()) / 60,
                                  since=int(season * 1000), fast=fast)
        made = collector.Collector(opts, mine["data"], server, sleep=clock.sleep, now=clock.now, wall=wall)
        made.flights = PretendFlights(clock, mine["client"], CALL_SECONDS)
        made.flights.flown = types.SimpleNamespace(append=lambda flight: None)     # (not kept: there are very many)
        mine["client"].requests = LastOnly()
        mine["made"] = made
        ask, start_request = made.work_request, made.start_request

        def work_request(more=True):
            request = ask(more)
            if more and full(number):
                request["lists"] = 0
            return request
        made.work_request = work_request

        def start():
            """As the release after 0.3.11 does when its limit is reached: the lists it still holds are left to other
            collectors (their time runs out); one that is on its way is read."""
            if full(number):
                made.todo = collections.deque(job for job in made.todo if not isinstance(job, collector.ListRead))
            start_request()
        made.start_request = start

        def ended():
            """The client has closed for the night: what was read until then is still sent."""
            mine["over"] = mine["over"] or clock.now()
            made.deadline = min(made.deadline, clock.now())
        mine["client"].ended = ended
        try:
            made.run()
        finally:
            mine["over"] = mine["over"] or clock.now()
            made.close()

    rows = []

    def look():
        here = ingest.connect()                 # (this thread's own)
        while clock.now() < night - 1 and any(mine["over"] is None for mine in folders):
            clock.sleep(LOOK_SECONDS)
            for mine in folders:
                if mine["over"] is None:
                    mine["gb"].append(mine["client"].memory / 1024)
            old = here.execute("SELECT COUNT(*) FROM games WHERE created_ms < ?", (lists.stamp(START),)).fetchone()[0]
            if until and old / played >= until:
                rows.append("there")
                for mine in folders:
                    mine["made"].deadline = clock.now()
                break
        here.close()
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            clock.run([(opened + number * 7.0, lambda number=number: helper(number)) for number in range(helpers)] +
                      [(opened + 1.0, look)])
        numbers = totals(db, folders, ids, opened, night, held_at_start)
        if until:
            numbers.update(there=bool(rows), time=clock.now())
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            os.makedirs(until_folder["path"], exist_ok=True)
            shutil.copy(os.environ["INGEST_DB"], os.path.join(until_folder["path"], "ingest.db"))
            with open(os.path.join(until_folder["path"], "time.json"), "w", encoding="utf-8") as handle:
                json.dump({"time": clock.now() + 3600, "old": until}, handle)      # (an hour after they stopped)
    finally:
        for owner, name, value in reversed(before):
            setattr(owner, name, value)
        db.close()
        for mine in folders:
            mine["client"].close()
        if path_before is None:
            os.environ.pop("INGEST_DB", None)
        else:
            os.environ["INGEST_DB"] = path_before
        folder.cleanup()
    return dict(numbers, case=case)


until_folder = {}               # where --build saves the server


class LastOnly:
    """Stands in for the fake client's list of requests, which PretendFlights only looks at the last of."""

    def __init__(self):
        self.last = None

    def append(self, request):
        self.last = request

    def __getitem__(self, _):
        return self.last


def totals(db, folders, ids, opened, night, held_at_start):
    """What the night brought, a helper (the mean over the helpers)."""
    season = ingest.date_ms(SEASON) / 1000
    marks, since = ", ".join("?" * len(ids)), int(season + START * 86400 + opened)
    got = db.execute("SELECT COUNT(*), SUM(created_ms >= ?) FROM games WHERE contributor_id IN (%s)" % marks,
                     [since * 1000] + ids).fetchone()
    pace = [json.loads(text) for text, in db.execute("SELECT report FROM contributor_pace WHERE contributor_id IN (%s)" % marks, ids)]
    seconds, number = sum(report.get("seconds", 0) for report in pace), len(folders)
    kinds = {kind: [sum(mine["client"].kinds[kind][part] for mine in folders) for part in (0, 1)]
             for kind in folders[0]["client"].kinds}
    entries = sum(mine["client"].new_entries for mine in folders)
    gigabytes = [sum(mine["gb"]) / len(mine["gb"]) if mine["gb"] else 0.0 for mine in folders]
    weight = 1 / (1 - min(held_at_start, 0.9))
    each = [db.execute("SELECT COUNT(*) FROM games WHERE contributor_id = ?", (install,)).fetchone()[0] for install in ids]
    return {"held": held_at_start, "matches": got[0] / number, "fresh": (got[1] or 0) / number,
            "entries": entries / number, "kinds": kinds, "copies": sum(mine["client"].from_copy for mine in folders),
            "idle": sum(report.get("idle", 0) for report in pace) / max(seconds, 1),
            "stopped": sorted((mine["stopped"] - opened) / 3600 for mine in folders if mine["stopped"]),
            "over": sorted((mine["over"] - opened) / 3600 for mine in folders),
            "gb": sum(gigabytes) / number, "score": sum(
                matches * weight / (1 + gb) for matches, gb in zip(each, gigabytes)) / number}


def line(result):
    """One line of the table, from the numbers `play` gives."""
    kinds, entries = result["kinds"], max(result["entries"], 1)
    share = lambda kind: 100 * kinds[kind][1] / max(sum(part[1] for part in kinds.values()), 1)
    return "%-19s %7.0f %7.0f %8.0f %8.1f %6s %5.0f%% %5.2f %7.0f  %3.0f/%3.0f/%3.0f %5d" % (
        result["case"], result["matches"], result["fresh"], result["entries"], 1000 * result["matches"] / entries,
        "%.1f" % result["stopped"][0] if result["stopped"] else "%.1f*" % result["over"][0], 100 * result["idle"],
        result["gb"], result["score"], share("re-reads"), share("first reads"), share("deeper blocks"), result["copies"])


HEAD = ("%-19s matches   of them   new   matches lists   idle  mean   score   entries %%:   from\n"
        "%-19s  a       played   entries  for   stop at        GB   a PC    re-reads/   a\n"
        "%-19s helper  that night a helper 1,000  hour*                  first/deeper  copy\n"
        "%-19s                           entries  (* the hour the client closed, or the night ended, if lists never stopped)")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("cases", nargs="*", help="which to play (see --list)")
    parser.add_argument("--build", nargs=2, metavar=("SHARE", "FOLDER"),
                        help="let three fast helpers hold this share of the season, and save the server to the folder")
    parser.add_argument("--from", dest="begin", metavar="FOLDER", help="start the night from a server saved by --build")
    parser.add_argument("--helpers", type=int, default=1)
    parser.add_argument("--hours", type=float, default=10.0)
    parser.add_argument("--normal", action="store_true", help="helpers at the normal pace (else fast)")
    limit = parser.add_mutually_exclusive_group()
    limit.add_argument("--stop", type=int, metavar="N", help="no more lists after N new entries in a run")
    limit.add_argument("--ends", type=int, nargs=2, metavar=("LOW", "HIGH"), help="the client closes after that many")
    parser.add_argument("--spread", action="store_true", help="with --stop: spread the lists over the night")
    parser.add_argument("--matches-a-day", type=int, default=6000, help="the size of the made-up server (HN10: about 6,000)")
    parser.add_argument("--life", type=int, default=300, help="seconds clients keep a copy, from when it was fetched")
    parser.add_argument("--only-arena", type=float, default=0.15, help="share of regulars who play only Arena")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--json", help="also write every number to this file")
    parser.add_argument("--list", action="store_true", help="name the cases")
    args = parser.parse_args()
    if args.list:
        print("\n".join(CASES))
        return
    logging.disable(logging.CRITICAL)
    simulate.PURE = args.only_arena
    world = simulate.World(int(START) + 4, args.matches_a_day, args.seed)
    if args.build:
        share, until_folder["path"] = float(args.build[0]), args.build[1]
        began, result = time.time(), play(world, "day", 3, 72, args.life, until=share, seed=args.seed)
        print("%s: %.1f%% of the season's matches from before the start held after %.1f pretend hours (%.0f s to play)" % (
            args.build[1] if result["there"] else "NOT REACHED", 100 * share, result["time"] / 3600, time.time() - began))
        return
    if args.begin:
        with open(os.path.join(args.begin, "time.json"), encoding="utf-8") as handle:
            print("from a server about %.0f%% held (of the matches from before the start)" % (100 * json.load(handle)["old"]))
    print("%d helper(s) at the %s pace, %g hours, %s%s, copies kept for %d s, %d Arena matches a day" % (
        args.helpers, "normal" if args.normal else "fast", args.hours, "lists stop after %d new entries" % args.stop
        if args.stop else "the client closes after %d-%d new entries" % tuple(args.ends) if args.ends else "no limit",
        ", spread over the night" if args.spread else "", args.life, args.matches_a_day))
    print(HEAD % ("", "", "", ""), flush=True)
    results = []
    for case in args.cases or ["day"]:
        began = time.time()
        results.append(play(world, case, args.helpers, args.hours, args.life, not args.normal, args.stop, args.ends,
                            args.spread, args.begin, seed=args.seed))
        print(line(results[-1]) + "   (%.0f s)" % (time.time() - began), flush=True)
        if args.json:
            with open(args.json, "w", encoding="utf-8") as handle:
                json.dump({"arguments": vars(args), "results": results}, handle)


if __name__ == "__main__":
    main()
