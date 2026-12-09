"""A stand-in for the League client's local API, with a small made-up world of players and matches.

It answers the same addresses the real client does, in the same shapes, over plain
HTTP on 127.0.0.1. Tests point the collector at it with a lockfile.

Like the real client (measured on one, 25-27 Nov 2026), it gives the places of a player's list that its first
match-list request for them asks for, from any place on and LIST_MAX at most, saves that answer, and gives the
saved copy to every later request for that player whatever places are asked for: see FakeClient.listed. It keeps a
copy for 6 hours unless told to behave as the client measured on 30 Nov (FakeClient.as_measured), which keeps it for
about 5 minutes and takes memory for every list entry that is new to it.
"""

import base64
import gzip
import json
import os
import random
import re
import socket
import threading
import time
import uuid
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def fake_jwt(expires, subject):
    """A token shaped like the login token League holds (a JWT), for the fake client to hand out."""
    part = lambda data: base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
    return "%s.%s.%s" % (part({"alg": "RS256", "kid": "s1"}), part({"sub": subject, "exp": int(expires),
                                                                      "iat": int(expires) - 3600}), "c2lnbmF0dXJl" * 20)


COPY_LIFE = 300     # seconds the measured client keeps a copy, from when it was fetched: fresh again after 5.5-6 minutes,
                    # also when it had been asked for again meanwhile (OC1, 30 Nov 2026). Not measured on Tencent clients.
ENTRY_MB = 0.45     # private memory each list entry that is new to a run of the client took, not freed (the same client)
LIST_MAX = 200      # the most matches a client lists in one answer, whatever is asked for (measured on Tencent clients
                    # and on OC1, 27 Nov 2026)


class Clock:
    """Pretend time, so tests that 'wait' an hour finish at once."""

    def __init__(self):
        self.time = 1000.0
        self.events = []

    def now(self):
        return self.time

    def sleep(self, seconds):
        self.time += max(0.0, seconds)
        for event in [e for e in self.events if e[0] <= self.time]:
            self.events.remove(event)
            event[1]()

    def at(self, when, action):
        self.events.append((when, action))


class PretendFlights:
    """Stands in for collector.Flights when time is pretend, so that answers can take pretend time and
    overlap: each call is made on the spot, and its answer is handed over once its answer time has
    passed (FakeClient.delay for the client; `server` seconds for a call to ArenaSweats)."""

    def __init__(self, clock, fake, server=0.0):
        self.clock, self.fake, self.server = clock, fake, server
        self.waiting = []                     # (due, order, tag, answer)
        self.count = self.order = 0
        self.most = self.together = 0         # the most requests to the client at once; how many were not sent alone
        self.flown = []                       # every request to the client: (sent, answered, its address)

    def start(self, tag, call):
        self.fake.took = 0.0
        try:
            answer = call()
        except Exception as error:
            answer = error
        took = self.fake.took if isinstance(tag, int) else self.server    # requests to the client are numbered
        self.count += 1
        self.order += 1
        self.waiting.append((self.clock.now() + took, self.order, tag, answer))
        if isinstance(tag, int):
            self.most = max(self.most, self.flying())
            self.together += self.flying() > 1
            self.flown.append((self.clock.now(), self.clock.now() + took, self.fake.requests[-1][1]))

    def flying(self):
        """How many requests to the client are on their way."""
        return sum(1 for flight in self.waiting if isinstance(flight[2], int))

    def land(self, seconds):
        first = min(self.waiting) if self.waiting else None
        if first is None or first[0] > self.clock.now() + seconds:
            self.clock.sleep(seconds)
            return None
        self.clock.sleep(first[0] - self.clock.now())
        self.waiting.remove(first)
        self.count -= 1
        return first[2], first[3]


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.fake.handle(self, "GET")

    def other(self):
        self.server.fake.handle(self, self.command)

    do_POST = do_PUT = do_DELETE = do_PATCH = other

    def log_message(self, *args):
        pass


class FakeClient:
    def __init__(self, players=24, arena=40, other=4, seed=7, platform="WT1", clock=None):
        self.random = random.Random(seed)
        self.clock = clock
        self.token = "fake-token"
        self.platform = platform
        self.players = [str(uuid.UUID(int=self.random.getrandbits(128))) for _ in range(players)]
        self.me = self.players[0]
        self.games = {}                       # match id -> full record
        self.history = defaultdict(list)      # player -> match ids
        self.next_id = 600000000
        self.phase = "None"
        self.fail = lambda path: None         # tests set this to return a status code for a path
        self.wrong_record = {}                # match id -> a different record to answer with
        self.drop = lambda path: False        # tests set this to cut the connection for a path
        self.list_hook = None                 # tests set this to change a match-list page: hook(player, page)
        self.delay = lambda path: 0.0         # tests set this: seconds a match-history answer takes. Without a
        self.took = 0.0                       # pretend clock it is really waited; with one, PretendFlights reads it here
        self.saved = {}                       # player -> the match list saved for them: (first and last place asked for,
                                              # match ids, when)
        self.saved_for = 6 * 3600             # seconds from when it was fetched that a saved list is kept (see as_measured)
        self.from_copy = 0                    # match-list requests answered from a saved list
        self.entries = set()                  # the list entries, (player, match id), this run of the client has listed, and
        self.new_entries = 0                  # how many entries were new to the run they were listed in, over all runs
        self.entry_mb = 0.0                   # memory each of `entries` takes (see `memory`; 0: none)
        self.pages = False                    # True: answer every match-list request afresh, as no real client does
        self.entry_seconds = 0.0              # a match list fetched afresh takes this much longer for every match in it;
        self.saved_seconds = 0.0              # one from the saved copy takes this long
        self.flying = self.most_at_once = 0   # match-history requests being answered right now, and the most there were
        self.lock = threading.Lock()
        self.requests = []                    # (method, path, pretend time)
        self.edges = {}                       # the client's settings: lol.client_settings.NAME.url -> an address
        self.access_token = None              # the login token it hands out (made once there is a player: see below)
        self.hidden = set()                   # players who hid their match history
        self.privacy = True                   # False: the client does not say whose history is hidden
        for _ in range(arena):
            self.add_game("CHERRY", 1750, self.random.sample(self.players, 16))
        for player in self.players:
            for _ in range(other):
                others = self.random.sample([p for p in self.players if p != player], 9)
                self.add_game("CLASSIC", 420, [player] + others)
        self.access_token = fake_jwt(time.time() + 3540, self.me)
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.fake = self
        self.port = self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()

    def write_lockfile(self, folder):
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "lockfile"), "w") as handle:
            handle.write("LeagueClient:4321:%d:%s:http" % (self.port, self.token))
        return folder

    # -- the made-up world ---------------------------------------------------
    def add_game(self, mode, queue, lobby, age_seconds=None):
        self.next_id += 1
        age = age_seconds if age_seconds is not None else self.random.randint(600, 20 * 86400)
        created = int((time.time() - age) * 1000)
        identities, participants = [], []
        for seat, puuid in enumerate(lobby, start=1):
            identities.append({"participantId": seat, "player": {
                "puuid": puuid, "gameName": "Player" + puuid[:4], "tagLine": "OCE",
                "platformId": self.platform, "summonerId": seat}})
            team = (seat - 1) // 2 + 1
            participants.append({"participantId": seat, "championId": self.random.randint(1, 900), "teamId": 100,
                                 "stats": {"win": team == 1, "kills": self.random.randint(0, 20),
                                           "deaths": self.random.randint(0, 12), "assists": self.random.randint(0, 20),
                                           "subteamPlacement": team, "playerSubteamId": team,
                                           "playerAugment1": self.random.randint(1, 300)}})
        self.games[self.next_id] = {
            "gameId": self.next_id, "platformId": self.platform, "gameCreation": created,
            "gameCreationDate": time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(created / 1000)),
            "gameDuration": 900 + self.random.randint(0, 600), "gameMode": mode, "gameType": "MATCHED_GAME",
            "gameVersion": "16.21.700.1234", "mapId": 30 if mode == "CHERRY" else 11, "queueId": queue,
            "participantIdentities": identities, "participants": participants, "teams": []}
        for puuid in lobby:
            self.history[puuid].append(self.next_id)
        return self.next_id

    def arena_ids(self):
        return {game_id for game_id, game in self.games.items() if game["gameMode"] == "CHERRY"}

    def listed_arena_ids(self):
        """The Arena matches among some player's latest 20 matches."""
        listed = set()
        for ids in self.history.values():
            listed.update(sorted(ids, key=lambda i: -self.games[i]["gameCreation"])[:20])
        return listed & self.arena_ids()

    def summary(self, game_id, puuid):
        """A match as it appears in one player's match list: only that player's own row."""
        game = dict(self.games[game_id])
        seat = next(i["participantId"] for i in game["participantIdentities"] if i["player"]["puuid"] == puuid)
        game["participantIdentities"] = [i for i in game["participantIdentities"] if i["participantId"] == seat]
        game["participants"] = [p for p in game["participants"] if p["participantId"] == seat]
        return game

    # -- match lists as the real client gives them -------------------------------
    def as_measured(self):
        """Keep a copy for as long as the real client measured on 30 Nov 2026 did (OC1), and take as much memory."""
        self.saved_for, self.entry_mb = COPY_LIFE, ENTRY_MB

    @property
    def memory(self):
        """MB of the client's memory that this run's list entries take: full matches, and entries listed before in this
        run, took nothing (measured on that client). Nothing until entry_mb is set."""
        return self.entry_mb * len(self.entries)

    def places(self, puuid, begin, end):
        """The match ids at places `begin` to `end` of a player's list, the latest first."""
        return sorted(self.history.get(puuid, []), key=lambda i: -self.games[i]["gameCreation"])[begin:end + 1]

    def listed(self, puuid, begin, end):
        """What a match-list request is answered with: (the first and the last place the answer says it holds, the
        match ids, whether they come from the saved copy). The first request for a player decides what the client
        holds for them, and it may start at any place: it fetches the places asked for, LIST_MAX at most, saves them,
        and answers every later request for that player with that copy, whatever places are asked for. The answer
        names the places of the request that made the copy, also when it lists fewer (measured on OC1, 27 Nov 2026:
        asked for 0-399, it listed 200 and said 0-399; asked for 0-19 and then 20-39, it said 0-19 both times)."""
        now = self.clock.now() if self.clock else time.monotonic()
        if puuid in self.saved and now - self.saved[puuid][3] < self.saved_for and not self.pages:
            self.from_copy += 1
            return self.saved[puuid][:3] + (True,)
        ids = self.places(puuid, begin, min(end, begin + LIST_MAX - 1))
        before = len(self.entries)
        self.entries.update((puuid, game_id) for game_id in ids)
        self.new_entries += len(self.entries) - before
        self.saved[puuid] = (begin, end, ids, now)
        return begin, end, ids, False

    def forget(self):
        """Drop the saved match lists and the memory their entries took, as a restart of the client does."""
        self.saved.clear()
        self.entries.clear()

    def wait(self, seconds):
        """A match-history answer takes `seconds`: really so without a pretend clock; with one,
        PretendFlights reads the time from `took`."""
        if self.clock is None:
            time.sleep(seconds)
        else:
            self.took = seconds

    # -- answering requests ----------------------------------------------------
    def handle(self, handler, method):
        self.requests.append((method, handler.path, self.clock.now() if self.clock else time.monotonic()))
        history = handler.path.startswith("/lol-match-history/")
        with self.lock:
            self.flying += history
            self.most_at_once = max(self.most_at_once, self.flying)
        try:
            self.answer(handler, method, history)
        finally:
            with self.lock:
                self.flying -= history

    def answer(self, handler, method, history):
        expected = "Basic " + base64.b64encode(("riot:" + self.token).encode()).decode()
        if handler.headers.get("Authorization") != expected:
            return self.reply(handler, 401, {"errorCode": "RPC_ERROR", "httpStatus": 401, "message": "Unauthorized"})
        if method != "GET":
            return self.reply(handler, 405, {"message": "this fake only expects GET"})
        if self.drop(handler.path):           # hang up without answering, like a client that is shutting down
            handler.close_connection = True
            handler.connection.shutdown(socket.SHUT_RDWR)
            return None
        forced = self.fail(handler.path)
        if forced:
            if history:
                self.wait(self.delay(handler.path))
            return self.reply(handler, forced, {"errorCode": "RPC_ERROR", "httpStatus": forced, "message": "forced"})
        url = urlparse(handler.path)
        parts = url.path.strip("/").split("/")
        if url.path == "/lol-gameflow/v1/gameflow-phase":
            return self.reply(handler, 200, self.phase)
        if url.path == "/lol-summoner/v1/current-summoner":
            return self.reply(handler, 200, {"puuid": self.me, "gameName": "Me", "tagLine": "OCE", "summonerLevel": 30})
        if parts[:4] == ["lol-summoner", "v2", "summoners", "puuid"] and len(parts) == 5:
            if parts[4] not in self.players:
                return self.reply(handler, 404, {"errorCode": "RPC_ERROR", "httpStatus": 404, "message": "not found"})
            summoner = {"puuid": parts[4], "gameName": "Player" + parts[4][:4], "tagLine": "OCE", "summonerLevel": 30}
            if self.privacy:
                summoner["privacy"] = "PRIVATE" if parts[4] in self.hidden else "PUBLIC"
            return self.reply(handler, 200, summoner)
        if url.path == "/riotclient/region-locale":
            # (every client on China's servers says TENCENT, whichever server it is on: see collector.CHINA_REGION)
            region = "TENCENT" if re.fullmatch(r"(HN|TJ|NJ|GZ|CQ|WT|BGP)[0-9]{1,3}", self.platform) else self.platform
            return self.reply(handler, 200, {"locale": "en_AU", "region": region, "webRegion": "oce"})
        if url.path == "/system/v1/builds":
            return self.reply(handler, 200, {"branch": "releases/16.23", "gameBranch": "16.23",
                                             "version": "16.23.843.1362+branch.releases-16-23.content.release"})
        if url.path == "/entitlements/v1/token":
            return self.reply(handler, 200, {"accessToken": self.access_token, "token": "entitlements-" + self.token,
                                             "subject": self.me, "issuer": "https://entitlements.auth.riotgames.com",
                                             "entitlements": []})
        if url.path.startswith("/lol-client-config/v3/client-config/lol.client_settings."):
            name = url.path.split("lol.client_settings.")[1].rsplit(".url", 1)[0]
            if name in self.edges:
                return self.reply(handler, 200, self.edges[name])
            return self.reply(handler, 404, {"errorCode": "RESOURCE_NOT_FOUND", "httpStatus": 404, "message": "not found"})
        if parts[:4] == ["lol-match-history", "v1", "products", "lol"] and parts[-1] == "matches":
            query = parse_qs(url.query)
            first, last, ids, saved = self.listed(parts[4], int(query["begIndex"][0]), int(query["endIndex"][0]))
            page = [self.summary(i, parts[4]) for i in ids]
            if self.list_hook:
                page = self.list_hook(parts[4], page)
            self.wait(self.saved_seconds if saved else self.delay(handler.path) + self.entry_seconds * len(ids))
            return self.reply(handler, 200, {"accountId": 1, "platformId": self.platform, "games": {
                "gameCount": len(page), "gameIndexBegin": first, "gameIndexEnd": last, "games": page}})
        if history:
            self.wait(self.delay(handler.path))
        if parts[:3] == ["lol-match-history", "v1", "games"] and int(parts[3]) in self.games:
            return self.reply(handler, 200, self.wrong_record.get(int(parts[3]), self.games[int(parts[3])]))
        return self.reply(handler, 404, {"errorCode": "RESOURCE_NOT_FOUND", "httpStatus": 404, "message": "not found"})

    @staticmethod
    def reply(handler, status, data):
        body = json.dumps(data).encode()
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler.wfile.write(body)


class SgpHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.sgp.handle(self)

    def log_message(self, *args):
        pass


class FakeSgp:
    """A stand-in for the game's own match-history server (SGP), over plain HTTP on 127.0.0.1: a player's matches from
    a FakeClient's world, the latest first, in the shape Riot's server gave them on OC1 (3 Dec 2026): {"games":
    [{"metadata": {...}, "json": Match-V5's info}]}, gzip when asked, for the login token that client hands out."""

    def __init__(self, fake):
        self.fake = fake
        self.requests = []                    # (path, headers)
        self.fail = lambda path: None         # tests set this: (status, body) to answer with instead
        self.expire = 0                       # this many requests are answered "Jwt is expired" first
        self.by_id = 0                        # requests for one match
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), SgpHandler)
        self.httpd.sgp = self
        self.port = self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()

    def handle(self, handler):
        self.requests.append((handler.path, dict(handler.headers)))
        if handler.headers.get("Authorization") != "Bearer " + self.fake.access_token:
            return self.reply(handler, 401, {"status": {"message": "Unauthorized", "status_code": 401}})
        if self.expire:
            self.expire -= 1
            return self.reply(handler, 401, {"status": {"message": "Jwt is expired", "status_code": 401}})
        forced = self.fail(handler.path)
        if forced:
            return self.reply(handler, forced[0], forced[1])
        url = urlparse(handler.path)
        query = parse_qs(url.query)
        gzip_it = "gzip" in handler.headers.get("Accept-Encoding", "")
        if "/player/" not in url.path:        # one match: /match-history-query/v1/products/lol/OC1_<id>/SUMMARY
            self.by_id += 1
            game_id = int(url.path.split("/")[-2].split("_")[1])
            if game_id not in self.fake.games:
                return self.reply(handler, 404, {"status": {"message": "Not Found", "status_code": 404}})
            return self.reply(handler, 200, self.entry(game_id), gzip_it=gzip_it)
        puuid = url.path.split("/")[-2]
        ids = sorted(self.fake.history.get(puuid, []), key=lambda i: -self.fake.games[i]["gameCreation"])
        if "tag" in query:                    # a queue: q_1750 lists only the matches of queue 1750
            ids = [i for i in ids if "q_%d" % self.fake.games[i]["queueId"] == query["tag"][0]]
        start, count = int(query["startIndex"][0]), min(200, int(query["count"][0]))
        games = [self.entry(game_id) for game_id in ids[start:start + count]]
        return self.reply(handler, 200, {"games": games}, gzip_it=gzip_it)

    def entry(self, game_id):
        """A match as this server gives it: each player's row flat, with who played (Match-V5), and the nested parts."""
        game = self.fake.games[game_id]
        players = []
        for participant, identity in zip(game["participants"], game["participantIdentities"]):
            row = dict(participant["stats"], participantId=participant["participantId"],
                       championId=participant["championId"], teamId=participant["teamId"],
                       puuid=identity["player"]["puuid"], riotIdGameName=identity["player"]["gameName"],
                       riotIdTagline=identity["player"]["tagLine"], perks={"styles": [{"style": 8000}]},
                       challenges={"kda": 2.5})
            players.append(row)
        info = {name: game[name] for name in ("gameId", "gameCreation", "gameDuration", "gameMode", "queueId",
                                              "platformId", "gameVersion", "gameType", "mapId")}
        return {"metadata": {"match_id": "%s_%d" % (game["platformId"], game_id), "participants":
                             [player["puuid"] for player in players], "tags": ["normal"]},
                "json": dict(info, participants=players, teams=[{"teamId": 100, "bans": []}])}

    @staticmethod
    def reply(handler, status, data, gzip_it=False):
        body = json.dumps(data).encode()
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        if gzip_it:
            body = gzip.compress(body)
            handler.send_header("Content-Encoding", "gzip")
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler.wfile.write(body)
