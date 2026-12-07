#!/usr/bin/env python3
"""ArenaSweats collector: reads Arena match history from your own League client.

WHAT IT DOES
  1. Finds the League client that is running on this computer, through the
     "lockfile" in its folder or, when that cannot be found, the command line
     the client was started with (what Task Manager shows for it).
  2. While you are not playing, slowly asks that client for this season's Arena
     match history: match lists of players (a part of one player's history in
     each request: ArenaSweats asks for up to 200 matches, the most a client
     gives, and this program never asks for more than 1,000; a client usually
     answers 200 within a minute), and the full record of Arena matches.
     Fast mode, which you can turn on at start, starts each request at least
     0.2 seconds after it started the one before, not after its answer, with
     at most 4 on their way at once (as many as ArenaSweats allows), and fewer
     whenever the client is slow to answer or fails. WARNING: Fast mode is
     experimental! Use it only on an account you don't mind losing. Do NOT use
     it on your important accounts!
     From 0.3.17, at either pace, match lists and matches come from the
     game's own match-history server instead, with the login League holds,
     unless ArenaSweats switches that off (see DirectRead and sgp_match).
     Fast mode also tests the game's own match-history server in the
     background, once a run and again at most every 6 hours, unless
     ArenaSweats switches that off (see Probe): at most 6 requests, one at a
     time and at least 2 seconds apart, with the login League holds, and it
     sends ArenaSweats what came back (never the login or a player id). It
     changes nothing about how the collector collects.
     Match lists take memory in the client. When it uses 6,144 MB, or less
     than 3,072 MB is left to the PC, no more are read until there is enough
     again; matches still are (see MemoryLimit). Only the short list of your
     own latest matches, which shows the account's server, is read even then.
     ArenaSweats can move both limits within fixed ranges; nothing can turn
     them off.
  3. Sends the matches to ArenaSweats (DEFAULT_SERVER below), which tells it which
     players and matches to read next, so no two collectors read the same thing.
     The first time, it asks ArenaSweats for this install's own upload key and
     keeps it in config.json beside the program. With --test-run it uploads
     nothing: it starts from your own matches, moves on to the players you met,
     and after 15 minutes saves everything in one file in the "data" folder.

WHAT IT NEVER DOES
  - It never changes anything. Every request to the League client is a GET to
    one of the addresses in LCU_ALLOWED below; anything else is refused. So is
    every request to the game's match-history server (fast mode only, see
    DirectRead and Probe) but a GET of a page of a player's matches, or of
    one match (SGP_ALLOWED).
  - It never touches the game itself (its process, memory or files).
  - It never sends your password or account details anywhere, nor your login
    token, except in fast mode to the game's own match-history server (one of
    SGP_HOSTS), and nowhere else (see Sgp).
    What leaves this computer, and only to the upload address, is: match
    records, which Arena matches a player's list contains (with how long and
    how old that list is), your own player id (the same id that is in your
    match records; a server with no players yet starts from it) and server,
    short fixed codes for what the collector is doing and, when it is not
    collecting, why (such as paused in champion select, or the client's folder
    hidden) and which step of its own search found the client: never a path, a
    name or an error message; and a few numbers (see pace_report) about
      - the collector's own pace: how many requests it made, how many failed,
        how long answers took, and how long it was paused, had nothing to
        read, or read no match lists for want of memory;
      - memory: how much this program, the League client, its window and the
        whole PC use and have left, and the most that was;
      - processor time: how much of it this program and the client used;
      - the League client: how long it has run, how many lists and matches it
        gave and how many of the listed matches were new, and how often it
        ended, with these numbers from just before (a crash and a normal
        close look the same);
    and, from fast mode's test (see Probe), what the client's settings and the
    game's match-history server said: host names, the region, statuses, sizes,
    times, counts, match days and short error texts with anything that looks
    like a login or an id taken out; never the login, a player id or a match id.
    What it says of the League client's programs (memory, processor time,
    how long they have run) is only what Windows' list of running programs
    says. No program is opened for it.
  - It keeps the computer awake while it runs (the screen can still turn off),
    and stops a click in its window from freezing it.
  - It installs nothing. At start it asks whether to run as administrator,
    which the Chinese client needs (it runs as administrator, and Windows then
    hides it from other programs); a yes is kept in config.json (--no-admin
    forgets it), a no is asked again at the next start. As administrator it
    makes the same requests and nothing else.

Only the Python standard library is used, so this one file is the whole program.
"""

import argparse
import base64
import calendar
import contextlib
import errno
import glob
import gzip
import hashlib
import http.client
import json
import logging
import logging.handlers
import ntpath
import os
import queue
import random
import re
import socket
import sqlite3
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import warnings
import zipfile
import zlib
from collections import Counter, deque, namedtuple

VERSION = "0.3.17"
DEFAULT_SERVER = "https://arenasweats.lol/collector"   # where matches go unless told otherwise
KEY_RE = re.compile(r"as_[A-Za-z0-9_-]{20,100}")

# ---------------------------------------------------------------------------
# Limits. These keep the collector gentle. The upload server can slow it down
# or switch it off, but nothing can make it go faster than MIN_DELAY, or than
# FAST_MIN_DELAY in fast mode, which only the user can turn on.
# ---------------------------------------------------------------------------
MIN_DELAY = 1.0        # hard floor at the normal pace: at most one match-history request per second
DEFAULT_DELAY = 2.0    # normal gap between match-history requests, in seconds
FAST_FACTOR = 10       # fast mode (beta, only when the user turns it on) divides the gap by this,
FAST_MIN_DELAY = 0.2   # never below its own hard floor; ArenaSweats can raise it (policy "fast_delay"). In fast mode
                       # the gap runs from one request's start to the next one's: it does not wait for the answer first,
FAST_MAX_FLIGHT = 4    # so several can be on their way at once, never more than this; ArenaSweats can lower it
                       # (policy "fast_flight"). It starts with one at a time and allows one more after
FLIGHT_CLEAN = 20      # this many good answers in a row that the next request was waiting for,
FLIGHT_HOLD = 600      # but not for this long after trouble took one away (twice as long each time trouble comes
                       # back soon after, up to FAST_REST).
FLIGHT_FAILURES = 100  # Trouble is two failed requests within this many (one alone happens one at a time too),
SLOW_FACTOR = 1.5      # or answers taking this many times as long as they do one at a time, and at least
SLOW_SECONDS = {"match": 0.1, "list": 0.005}    # this much longer: a match by its answer, a match list by the seconds
                       # for each match listed, as a list's answer takes the longer the more matches it holds
FLIGHT_WINDOW = 20     # (the middle one of this many answers of the same kind, against that of the last ones sent alone;
FLIGHT_ALONE = 5       # the first this many requests of each kind are always sent alone, to know how long that takes).
FAST_SPEEDUP = "2-3"   # matches an hour in fast mode against the normal pace: 2.2 measured on real clients (0.3.7),
                       # about 3 estimated with the 0.2 s floor (0.3.9; the fake client with Chinese answer times: 3.3)
FAST_REST = 3600       # in fast mode, a 429 or 3 failed requests in a row bring back the normal pace for this long
FAST_AHEAD = 5         # fast mode asks ArenaSweats for more work when this few matches are left to fetch, or when it
FAST_LISTS = 10        # holds fewer than half this many match lists, of fewer than half
FAST_PLACES = 2000     # this many matches in all (a list of 1,000 takes a Chinese client about 80 s, and what it holds
                       # has to be read before its time runs out). It says how many lists it has room for: up to
                       # FAST_LISTS, none while it holds lists of FAST_PLACES matches (ArenaSweats decides how many
                       # it hands out),
FAST_WORK_SECONDS = 3  # and asks at most this often (the normal pace: WORK_SECONDS)
# A player's match list is read in ONE request, for N of their matches from a place ArenaSweats names ("begin": 0 is
# the latest). The client gives the places its first request for a player asks for (200 at most), and answers every
# later request for that player from the copy it saved then, whatever places are asked for, saying which places its
# copy holds (measured on a real client, 25-27 Nov 2026). So a list cannot be read page by page, and an answer whose
# places are not the ones asked for is that copy (see take_list).
LIST_SIZE = 20         # N when ArenaSweats names no number (an older ArenaSweats)
MAX_BLOCK = 1000       # the largest N this collector reads, whatever ArenaSweats asks for ("count")
MAX_BEGIN = 9000       # the furthest place a read may start at (the client's addresses take places up to 9999)
OWN_BLOCK = 100        # N when the collector decides for itself (a test run)
LCU_SECONDS = 20       # longest wait for the client's answer. A list of more than LIST_SIZE matches gets
LIST_ENTRY_SECONDS = 0.35   # this much longer for every further match (measured: about 0.08 s each on Chinese clients,
                            # 0.17 s in the slowest tenth there, 0.25 s on one OC1 client),
LCU_SECONDS_MAX = 360  # but never more than this (a list of 1,000: 6 minutes, about 80 s on a Chinese client)
SAVED_SECONDS = 0.3    # a list answered quicker than this came from the client's saved copy, not from Riot's servers
SEASON_START = "2026-10-09"   # UTC. Nothing older is read. The upload server's date replaces this one.
MAX_WORK_GAMES = 50    # most matches to accept from the server in one round
MAX_WORK_PLAYERS = 20  # most match lists to accept from the server in one round
WORK_SECONDS = 5       # least time between two requests for work
RECHECK_HOURS = 6      # wait this long before reading the same player again
RETRY_SECONDS = 120    # ...or this long after a failed read, doubling with every failure in a row
RESUME_GRACE = 20      # seconds the client must stay idle before collection resumes
MAX_BACKOFF = 600      # longest extra wait after repeated failures, in seconds
OUTBOX_LIMIT = 2000    # stop collecting when this many matches are waiting to upload
UPLOAD_BATCH = 20      # matches per upload
POLICY_SECONDS = 600   # how often to ask the server whether collection should continue
PACE_SECONDS = 300     # how often ArenaSweats is told a few numbers about this collector's own pace (see pace_report)
SEEN_BITS = 23         # the different matches a client's lists gave are counted in 2 to this many bits (1 MB), however
                       # many there are (see DifferentMatches)
CHANGE_SECONDS = 10    # before collection starts, a change in why it has not is told at once, but not more often
# No more match lists are read when the League client or the PC is short of memory (whole MB; see MemoryLimit).
# ArenaSweats can move both limits (policy "league_memory", "pc_memory"), each only within its range here. Nothing
# turns them off.
LEAGUE_MEMORY = 6144   # LeagueClient's private memory has reached this,
LEAGUE_MEMORY_RANGE = (3072, 8192)
PC_MEMORY = 3072       # or less than this is left to the PC (see pc_memory). After that they start again once at least
PC_MEMORY_RANGE = (2048, 8192)
PC_ENOUGH = 4096       # this much was left, and at least
PC_SPARE = 1024        # this much more than the limit (so that they do not stop again at once),
PC_ENOUGH_SECONDS = 120    # at every look for this long
RETRY_WAITS = (120, 600, 1800)     # after an unexpected error, wait this long (seconds) and start over: after the
                       # first in a run, the second and the third. One more ends the run. (The first is longer than a
                       # list of 200 may take to be answered, so no earlier request is still on its way.)
TEST_MINUTES = 15      # length of a test run (no upload address set)
MAX_LCU_BYTES = 16 * 1024 * 1024    # largest answer read from the client (a list of 1,000: about 4.5 MB)
# The game's own match-history server (SGP), which League's lists come from. In fast mode only, and while ArenaSweats'
# policy allows it ("direct": on unless it says false), match lists are read from there (see DirectRead), and it is
# tested now and then (see Probe), to learn how it answers on China's servers.
SGP_HOSTS = {"HN1": "hn1-k8s-sgp.lol.qq.com", "HN10": "hn10-k8s-sgp.lol.qq.com", "BGP2": "bgp2-k8s-sgp.lol.qq.com",
             "NJ100": "nj100-sgp.lol.qq.com", "GZ100": "gz100-sgp.lol.qq.com", "CQ100": "cq100-sgp.lol.qq.com",
             "TJ100": "tj100-sgp.lol.qq.com", "TJ101": "tj101-sgp.lol.qq.com"}     # Tencent's eight servers: the only
SGP_PORT = 21019       # hosts it ever asks (https, this port). Nothing ArenaSweats says can add one.
SGP_NAMES = ("league_edge", "player_platform_edge")     # the client's own settings that name such a host
SGP_TEST_HOST = ("OC1", "apse1-red.pp.sgp.pvp.net", 443)   # --sgp-test-host (hidden): admin's tests on OC1, this host only
SGP_PAGE = 50          # the most matches asked for in one request
ARENA_QUEUES = (1750, 1740)     # Arena's queue since patch 16.20 (6 teams of 3) and Arena Bravery's (Wednesdays): the
                       # server lists one queue at a time (tag q_1750). (1700, the earlier Arena, gave none on HN10.)
DIRECT_PAGES = 20      # the most pages one match list read from there takes (1,000 Arena matches)
DIRECT_REST = 300      # fast mode goes at the normal pace, through the League client, for this long after the client
                       # gave no login or version or did not say whether a history is public, or 3 reads in a row
                       # failed on the game's match-history server;
DIRECT_REFUSED_REST = 3600     # and this long (or as long as it asks, up to 6 hours) after that server refused (429)
PROBE_REQUESTS = 6     # the most requests one test sends,
SGP_GAP = 2.0          # one at a time, each at least this many seconds after the last one's answer
SGP_REST = 60          # after an answer that says busy (429, 5xx) or none, the next waits this long (twice as long after
PROBE_FAILURES = 3     # each such answer in a row); this many in a row end the test
PROBE_EVERY = 6 * 3600     # a test once a run, and again at most this often
PROBE_WAIT = 600       # a test waits up to this long after connecting for a list ArenaSweats hands out (it reads a page
                       # of that player's too), then goes without
SGP_SECONDS = 30       # longest wait for an answer
MAX_SGP_BYTES = 32 * 1024 * 1024    # largest answer read, unpacked (a page of 50 Arena matches: about 9-11 MB)
SGP_AGENT = "LeagueOfLegendsClient/%s (rcp-be-lol-match-history)"   # League's own, on the client's version (see Sgp)
CLIENT_VERSION_RE = re.compile(r"[0-9]{1,4}(\.[0-9]{1,12}){1,3}")     # 16.23.843.1362

# Client states in which collection is allowed: the client is open and you are not in a match: on its home screen,
# in a lobby, or on the post-game screen after a match (EndOfGame, where a client left after a game stays for
# hours). Right after a match (WaitingForStats, then the honor vote, PreEndOfGame) it stays paused: those pass
# by themselves within a minute or two.
IDLE_PHASES = {"None", "Lobby", "EndOfGame"}
PHASE_SECONDS = 5                 # while it is idle, the client's state is asked at most this often

# What the other states mean, for the window: (English, Simplified Chinese), and in which cases collection starts again
# (PAUSE_ENDS). Before a game nobody knows yet whether there will be one: a queue can be left, a match declined.
PAUSE_STATES = {
    "Matchmaking": ("you are in a queue", "你正在排队", "before"),
    "CheckedIntoTournament": ("you are checked in to a tournament", "你已签到参加赛事", "before"),
    "ReadyCheck": ("a match has been found", "已找到对局", "before"),
    "ChampSelect": ("you are in champion select", "你正在选择英雄", "before"),
    "GameStart": ("a game is starting", "对局正在启动", "game"),
    "InProgress": ("a game is being played", "对局正在进行", "game"),
    "Reconnect": ("a game is on and you can reconnect to it", "对局仍在进行，你可以重新连接", "game"),
    "WatchInProgress": ("you are watching a game", "你正在观战", "back"),
    "WaitingForStats": ("the game has ended and the client is waiting for its results",
                        "对局已结束，客户端正在等待战绩", "after"),
    "PreEndOfGame": ("the game has ended and the client has not shown its results yet",
                     "对局已结束，客户端还没有显示战绩", "after"),
    "FailedToLaunch": ("the client could not start the game", "客户端未能启动对局", "back"),
    "TerminatedInError": ("the game stopped with an error", "对局因出错而中止", "back"),
}
PAUSE_ENDS = {                    # (all of them: once it has been idle for RESUME_GRACE)
    "before": ("shortly after the game, or after you are back in the lobby", "对局结束后，或者你回到房间后，"),
    "game": ("shortly after the game", "对局结束后，"),
    "after": ("shortly after the results are shown or you are back in the lobby", "战绩显示后，或者你回到房间后，"),
    "back": ("shortly after you are back in the lobby or on the home screen", "你回到房间或主页后，"),
    "no answer": ("shortly after the client says that you are not playing", "客户端确认你不在游戏中后，"),
}
ARENA_MODES = {"CHERRY"}          # Riot's internal name for Arena

# A player id may only contain these characters, so it is safe inside an address.
PUUID = r"[0-9A-Za-z_-]{20,100}"
PUUID_RE = re.compile(PUUID)
PLATFORM_RE = re.compile(r"[A-Z0-9_]{2,12}")        # a server name such as OC1 or HN1

# The ONLY addresses this program may ask the League client for. All are GET.
LCU_ALLOWED = [re.compile(p) for p in (
    r"/lol-gameflow/v1/gameflow-phase",       # are you in a game / queue / lobby?
    r"/lol-summoner/v1/current-summoner",     # which account is logged in (to start from)
    r"/riotclient/region-locale",             # which region (written to the log; fast mode's test sends it)
    r"/system/v1/builds",                     # the client's version (fast mode only: see Sgp)
    r"/lol-match-history/v1/products/lol/" + PUUID + r"/matches\?begIndex=\d{1,4}&endIndex=\d{1,4}",
    r"/lol-match-history/v1/games/\d{1,20}",
    # Fast mode only (see DirectRead and Probe): the login token League holds, read right before each request to the
    # game's match-history server and sent nowhere else, and the client's own settings that name that server.
    r"/entitlements/v1/token",
    r"/lol-client-config/v3/client-config/lol\.client_settings\.(league_edge|player_platform_edge)\.url",
    # Fast mode only (see DirectRead): whether a player's match history is public, before it is read from that server.
    r"/lol-summoner/v2/summoners/puuid/" + PUUID,
)]
# The ONLY request ever sent to the game's match-history server (GET): a page of up to 50 of one player's matches, all
# of them or Arena only.
SGP_ALLOWED = re.compile(r"/match-history-query/v1/products/lol/(player/" + PUUID +
                         r"/SUMMARY\?startIndex=\d{1,4}&count=([1-9]|[1-4][0-9]|50)(&tag=q_(%s))?" %
                         "|".join(map(str, ARENA_QUEUES)) +
                         r"|[A-Z][A-Z0-9]{1,11}_\d{1,20}/SUMMARY)")      # (or one match: server_id, see sgp_match)

PENDING, UNAVAILABLE, REFUSED = 0, 2, 3   # states of a match in the local store (uploaded ones are deleted)

# Data from outside (the client, the upload server) is never trusted to have the right shape.
DATA_ERRORS = (TypeError, ValueError, KeyError, AttributeError, IndexError, OverflowError, RecursionError)


def parse_json(raw):
    """Parsed JSON, or None when the text is not usable JSON."""
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        return None


def as_list(value):
    return value if isinstance(value, list) else []


def as_dict(value):
    return value if isinstance(value, dict) else {}


def both(english, chinese, indent=9):
    """A message in English and, on the next line, in Simplified Chinese. `indent` lines the Chinese up under the
    English after the time that Collector.say puts in front; 0 for a plain print."""
    return english + "\n" + " " * indent + chinese

log = logging.getLogger("collector")


class ClientGone(Exception):
    """The League client stopped answering (closed or restarting)."""


class Done(Exception):
    """The time limit was reached."""


class Fatal(Exception):
    """Something the user has to fix; the message says what."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never follow redirects, so requests only go to the address we chose."""

    def redirect_request(self, *args, **kwargs):
        return None


# ---------------------------------------------------------------------------
# Finding and talking to the League client
# ---------------------------------------------------------------------------
class Lcu:
    """The League client's local address (LCU). Read-only: GET, allowed paths only."""

    def __init__(self, port, token, scheme="https"):
        self.base = "%s://127.0.0.1:%d" % (scheme, port)
        auth = base64.b64encode(("riot:" + token).encode()).decode()
        self.headers = {"Authorization": "Basic " + auth, "Accept": "application/json"}
        # The client uses its own self-signed certificate on 127.0.0.1, which
        # cannot be verified. This traffic never leaves this computer. (ArenaSweats
        # is always checked: see https_context.)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        # ProxyHandler({}) = never send these local requests through a proxy.
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context), NoRedirect())
        self.opened, self.sent, self.last = time.monotonic(), 0, None    # for the log: see Collector.doing

    def get(self, path, timeout=LCU_SECONDS):
        """GET one allowed path. Returns (status, parsed JSON or None); status 0 = timed out."""
        if not any(pattern.fullmatch(path) for pattern in LCU_ALLOWED):
            raise ValueError("refused: not on the allowed list: " + path)
        self.sent += 1
        self.last = (path, time.monotonic(), None)      # what was asked last, when, and its status (None: no answer)
        request = urllib.request.Request(self.base + path, headers=self.headers, method="GET")
        try:
            try:
                with self.opener.open(request, timeout=timeout) as response:
                    status, body = response.status, response.read(MAX_LCU_BYTES + 1)
            except urllib.error.HTTPError as error:
                status, body = error.code, error.read(MAX_LCU_BYTES + 1)
        except (TimeoutError, socket.timeout):
            return 0, None
        except urllib.error.URLError as error:
            if isinstance(error.reason, (TimeoutError, socket.timeout)):
                return 0, None
            raise ClientGone(str(error.reason))
        except (OSError, http.client.HTTPException) as error:
            raise ClientGone(str(error))
        self.last = (path, self.last[1], status)
        if len(body) > MAX_LCU_BYTES:       # not read to the end: counts as a failed request
            log.warning("the client's answer to %s is over %d MB, so it was not read", short_path(path),
                        MAX_LCU_BYTES // 2 ** 20)
            return status, None
        return status, parse_json(body)


class Sgp:
    """The game's own match-history server (SGP) at one host of SGP_HOSTS (see Probe). Only GET, and only SGP_ALLOWED: a
    page of a player's matches.

    It needs the login League holds: the token from the client's /entitlements/v1/token, read right before each request
    and sent with it to this host only. It is never kept, written down, shown or sent anywhere else. The host's
    certificate and name are checked, and no proxy or redirect is used, so the request goes to this host and nowhere
    else. Its user agent is the one League sends with its own match-history requests (SGP_AGENT), on the version of the
    client in use, read once from the client's /system/v1/builds."""
    scheme = "https"

    def __init__(self, host, port, lcu):
        self.host, self.port, self.lcu = host, port, lcu
        self.agent = None
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                                  urllib.request.HTTPSHandler(context=https_context()), NoRedirect())

    def get(self, path):
        """GET one allowed path. Returns (status, the body as sent (MAX_SGP_BYTES + 1 at most), its Content-Encoding,
        the seconds it asks us to wait (Retry-After)). Status 0: no answer; 1: the client gave no token or version."""
        if not SGP_ALLOWED.fullmatch(path):
            raise ValueError("refused: not the one request allowed: " + path)
        if self.agent is None:
            status, data = self.lcu.get("/system/v1/builds", timeout=10)
            version = as_dict(data).get("version") if status == 200 else None
            found = CLIENT_VERSION_RE.search(version) if isinstance(version, str) else None
            if found is None:
                return 1, b"", "", 0
            self.agent = SGP_AGENT % found.group(0)
        status, data = self.lcu.get("/entitlements/v1/token", timeout=10)
        token = as_dict(data).get("accessToken") if status == 200 else None
        data = None
        if not isinstance(token, str) or not TOKEN_RE.fullmatch(token):
            return 1, b"", "", 0
        request = urllib.request.Request("%s://%s:%d%s" % (self.scheme, self.host, self.port, path), method="GET", headers={
            "Authorization": "Bearer " + token, "Accept": "application/json", "Accept-Encoding": "gzip",
            "User-Agent": self.agent})
        token = None
        try:
            try:
                with self.opener.open(request, timeout=SGP_SECONDS) as response:
                    status, headers, raw = response.status, response.headers, response.read(MAX_SGP_BYTES + 1)
            except urllib.error.HTTPError as error:
                status, headers, raw = error.code, error.headers, error.read(65536)
        except (OSError, http.client.HTTPException):
            return 0, b"", "", 0
        finally:
            request = None
        retry = headers.get("Retry-After") or ""
        return (status, raw, headers.get("Content-Encoding") or "",
                min(3600, int(retry)) if re.fullmatch(r"[0-9]{1,5}", retry) else 0)


TOKEN_RE = re.compile(r"[A-Za-z0-9._~+/=-]{16,16384}")     # a token that may go in a header as it is (no space or line end)
SECRET_LIKE = re.compile(r"[A-Za-z0-9_~+/=.%-]{20,}")     # what may be a token, a JWT, a player id: never sent on
HOST_RE = re.compile(r"[a-z0-9.-]{1,253}")
WORD_RE = re.compile(r"[A-Za-z0-9_.-]{1,32}")


def scrub(text, *secrets):
    """An answer's text as it may be sent: without anything that looks like a token, a JWT or a player id (any run of 20
    or more letters, digits and the like, other than capitals and underscores alone, such as INVALID_PLAYER_SESSION),
    nor the `secrets` given; printable, 200 characters at most."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[x]")
    text = SECRET_LIKE.sub(lambda found: found.group(0) if re.fullmatch(r"[A-Z_]+", found.group(0)) else "[x]", text)
    return "".join(c if c.isprintable() else " " for c in text)[:200]


def word(value):
    """A short word from the client (a region, a locale, a server, an encoding) as it may be sent, or None."""
    return value if isinstance(value, str) and WORD_RE.fullmatch(value) else None


def url_host(value):
    """(host name, port) of an address such as https://hn1-k8s-sgp.lol.qq.com:21019; (None, None) for anything else. The
    rest of the address is never kept."""
    try:
        parts = urllib.parse.urlsplit(value.strip()) if isinstance(value, str) else None
        host = parts.hostname if parts else None
        return (host, parts.port) if host and HOST_RE.fullmatch(host) else (None, None)
    except ValueError:
        return None, None


def minutes_left(token, now):
    """Minutes until a JWT expires (its `exp`), or None when it is not one. Nothing else of it is read."""
    try:
        middle = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(middle + "=" * (-len(middle) % 4)))
        expires = claims.get("exp") if isinstance(claims, dict) else None
        return round((expires - now) / 60) if isinstance(expires, int) and not isinstance(expires, bool) else None
    except (IndexError, ValueError, TypeError, AttributeError, RecursionError, OverflowError):
        return None


def sgp_place(platform, test_host=None):
    """(host, port) of the game's match-history server for a server: from SGP_HOSTS only, or, with --sgp-test-host, the
    one OC1 host that flag allows. None for any other server."""
    if platform in SGP_HOSTS:
        return SGP_HOSTS[platform], SGP_PORT
    if test_host == SGP_TEST_HOST[1] and platform == SGP_TEST_HOST[0]:
        return SGP_TEST_HOST[1], SGP_TEST_HOST[2]
    return None


def unpack(raw, encoding):
    """An answer's body, unpacked when it is gzip, MAX_SGP_BYTES at most. Returns (the body, why not: "" when it is
    there; "too_big" or "not_gzip")."""
    if len(raw) > MAX_SGP_BYTES:
        return None, "too_big"
    if encoding.lower() != "gzip":
        return raw, ""
    unpacker = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        body = unpacker.decompress(raw, MAX_SGP_BYTES + 1)
    except zlib.error:
        return None, "not_gzip"
    return (None, "too_big") if len(body) > MAX_SGP_BYTES or unpacker.unconsumed_tail else (body, "")


PAGE_KEEP = frozenset(("games", "json", "gameCreation", "queueId", "platformId", "participants"))


def keep_little(pairs):
    """For json.loads: of every object only what a page's description needs (see describe_page). A player's row (it
    has a participantId) becomes the number of its fields. So the matches of a page (about 200 KB of JSON each) never sit
    in memory whole, and no player id is kept: the ones in `metadata` go with it."""
    if any(name == "participantId" for name, _ in pairs):
        return {"fields": len(pairs)}
    return {name: value for name, value in pairs if name in PAGE_KEEP}


def describe_page(body):
    """What a page of matches from the game's match-history server holds, as numbers and days only: how many matches,
    the queues and servers seen, players a match and fields a player, and the days of its oldest and newest match.
    Returns (that, "" or "not_json" when it is not such a page)."""
    try:
        data = json.loads(body, object_pairs_hook=keep_little)
    except (ValueError, RecursionError):
        return {}, "not_json"
    games = data.get("games") if isinstance(data, dict) else None
    if not isinstance(games, list):
        return {}, "not_json"
    infos = [as_dict(as_dict(game).get("json")) for game in games]
    players = [as_list(info.get("participants")) for info in infos]
    times = sorted(created_ms(info) for info in infos if created_ms(info))
    day = lambda ms: time.strftime("%Y-%m-%d", time.gmtime(ms / 1000))

    def seen(values):
        return sorted({value for value in values if value is not None}, key=str)[:10]
    return {"games": len(games), "queues": seen(info.get("queueId") if isinstance(info.get("queueId"), int) else None
                                                for info in infos),
            "platforms": seen(word(info.get("platformId")) for info in infos),
            "players": seen(len(rows) for rows in players),
            "fields": seen(as_dict(row).get("fields") for rows in players for row in rows),
            "oldest": day(times[0]) if times else None, "newest": day(times[-1]) if times else None}, ""


def in_background(work):
    """Start `work` in a thread of its own, and return the thread. (Tests do it on the spot.)"""
    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    return thread


class Busy(Exception):
    """A game, queue or champion select started: the test stops."""


class Probe:
    """Fast mode's test of the game's own match-history server (SGP), which the League client's match lists come from:
    how it answers on China's servers, before any version reads lists from it (on OC1 a list read from there took nothing
    of League's memory, 3 Dec 2026). It changes nothing about how the collector collects.

    It runs in a thread of its own (see Collector.maybe_probe), once a run and again at most every PROBE_EVERY, and
    learns, from the League client: the region; the hosts the client's settings name for that server (host names
    only) and whether each is in SGP_HOSTS; and of the login token League holds only whether it was given, its
    issuer's host, its length and the minutes until it expires. Then it asks the host of SGP_HOSTS for this account's
    server, and the one the client's settings name if that is another of SGP_HOSTS (nothing else), for: this
    account's latest 20 matches; the same, Arena only; and for one player ArenaSweats handed this collector to list,
    when the client says that player's match history is public, 50 Arena matches, and the next 50 when that gave 50.
    At most PROBE_REQUESTS requests, one at a time, each SGP_GAP after the last answer, never while a game, queue or
    champion select is on (the test stops when one starts). Of each
    answer it keeps what describe_page says, its status, time and sizes, and of an error its first 200 characters with
    anything like a login or an id taken out (see scrub). The result goes to ArenaSweats (/v1/direct)."""

    def __init__(self, lcu, platform, me, other, test_host=None, busy=lambda: False, sleep=time.sleep,
                 clock=time.monotonic, wall=time.time):
        self.lcu, self.platform, self.me, self.other, self.test_host = lcu, platform, me, other, test_host
        self.busy, self.sleep, self.clock, self.wall = busy, sleep, clock, wall
        self.sent, self.next_at, self.failures = 0, float("-inf"), 0

    def run(self):
        """The whole test. Returns its result (see the class); never raises."""
        result = {"version": VERSION, "platform": self.platform, "requests": [], "stopped": ""}
        try:
            self.learn(result)
            self.ask_all(result)
        except Busy:
            result["stopped"] = "busy"
        except ClientGone:
            result["stopped"] = "client_gone"
        except Exception as error:      # (a test only: whatever happens, collecting goes on)
            log.exception("the test of the game's match-history server failed")
            result["stopped"] = "error." + re.sub(r"[^a-z]", "", type(error).__name__.lower())[:32]
        return result

    def learn(self, result):
        """What the League client says: the region, the hosts its settings name, and about the login token."""
        status, region = self.lcu.get("/riotclient/region-locale", timeout=10)
        result["region"] = {"status": status, "region": word(as_dict(region).get("region")),
                            "locale": word(as_dict(region).get("locale"))}
        result["config"] = []
        for name in SGP_NAMES:
            status, value = self.lcu.get("/lol-client-config/v3/client-config/lol.client_settings.%s.url" % name,
                                         timeout=10)
            host, port = url_host(value) if status == 200 else (None, None)
            result["config"].append({"name": name, "status": status, "host": host, "port": port,
                                     "in_table": host in SGP_HOSTS.values()})
        status, data = self.lcu.get("/entitlements/v1/token", timeout=10)
        token = as_dict(data).get("accessToken")
        result["token"] = {"status": status, "issuer": url_host(as_dict(data).get("issuer"))[0],
                           "length": len(token) if isinstance(token, str) else 0,
                           "minutes_left": minutes_left(token, self.wall()) if isinstance(token, str) else None}
        token = data = None

    def ask_all(self, result):
        """The requests (see the class), to the table's host for this server, then to the one the client's settings name
        if that is another of SGP_HOSTS."""
        place = sgp_place(self.platform, self.test_host)
        hosts = [place] if place else []
        for entry in result["config"]:
            other = (entry["host"], SGP_PORT)
            if entry["host"] in SGP_HOSTS.values() and other not in hosts:
                hosts.append(other)
        result["hosts"] = [host for host, _ in hosts]
        for number, (host, port) in enumerate(hosts[:2]):
            sgp = Sgp(host, port, self.lcu)
            self.ask(result, sgp, "own", self.me, 0, 20, False)
            self.ask(result, sgp, "own_arena", self.me, 0, 20, True)
            if number == 0 and self.other and self.public(result):
                page = self.ask(result, sgp, "other_arena", self.other, 0, SGP_PAGE, True)
                if page and page.get("games") == SGP_PAGE:
                    self.ask(result, sgp, "other_arena_next", self.other, SGP_PAGE, SGP_PAGE, True)

    def public(self, result):
        """Whether the other player's match history is public, as the client says (0.3.14 did not ask). Nothing of a
        hidden one is read, nor when the client does not say."""
        status, summoner = self.lcu.get("/lol-summoner/v2/summoners/puuid/" + self.other, timeout=10)
        privacy = as_dict(summoner).get("privacy") if status == 200 else None
        result["other_privacy"] = word(privacy) if isinstance(privacy, str) else "status_%s" % status
        return privacy == "PUBLIC"

    def ask(self, result, sgp, which, puuid, start, count, arena):
        """One request (and once more with the token read again when the server said it had expired), recorded in the
        result. Returns what describe_page says of a page, or None."""
        path = "/match-history-query/v1/products/lol/player/%s/SUMMARY?startIndex=%d&count=%d%s" % (
            puuid, start, count, "&tag=q_%d" % ARENA_QUEUES[0] if arena else "")
        for again in (False, True):
            if self.sent >= PROBE_REQUESTS or self.failures >= PROBE_FAILURES:
                return None
            self.sleep(max(0.0, self.next_at - self.clock()))
            status, phase = self.lcu.get("/lol-gameflow/v1/gameflow-phase", timeout=10)
            if self.busy() or status != 200 or phase not in IDLE_PHASES:
                raise Busy()
            self.sent += 1
            started = self.clock()
            status, raw, encoding, wait = sgp.get(path)
            seconds = self.clock() - started
            entry = {"host": sgp.host, "request": which + ("_again" if again else ""), "status": status,
                     "seconds": round(seconds, 2), "wire": len(raw), "encoding": word(encoding)}
            result["requests"].append(entry)
            body, problem = unpack(raw, encoding) if status else (None, "")
            raw = None
            if body is not None:
                entry["unpacked"] = len(body)
            page, text = None, ""
            if status == 200 and body is not None:
                page, problem = describe_page(body)
                entry.update(page)
            elif body is not None:
                text = body[:4096].decode("utf-8", "replace")
                if len(body) > 4096:        # (a run cut short at the end might be part of a token)
                    text = re.sub(r"[A-Za-z0-9_~+/=.%-]*$", "", text)
                entry["body"] = scrub(text, self.me, self.other)
            if problem:
                entry["problem"] = problem
            body = None
            # Busy (5xx: Tencent's evenings) or no answer: the next request waits longer, and a few in a row end the
            # test. "Too many requests" ends it at once.
            busy = status == 0 or status >= 500
            self.failures = PROBE_FAILURES if status == 429 else self.failures + 1 if busy else 0
            self.next_at = self.clock() + max(SGP_GAP, min(wait, 300), SGP_REST * 2 ** (self.failures - 1) if busy else 0)
            log.info("test of the game's match-history server: %s %s -> %s in %.2fs, %d bytes", sgp.host,
                     entry["request"], status, seconds, entry["wire"])
            expired = status == 401 or (status in (400, 403) and (
                "Jwt is expired" in text or "INVALID_PLAYER_SESSION" in text))
            if not expired:
                return page
        return None


DIRECT_KEEP = frozenset(("games", "json", "gameId", "gameCreation", "gameMode", "queueId", "platformId"))


def keep_matches(pairs):
    """For json.loads: of every object only what a match list needs (see DirectRead.page). A player's row (it has a
    participantId) is dropped, and so are `metadata` and its player ids: the matches of a page (about 200 KB of JSON
    each) never sit in memory whole."""
    if any(name == "participantId" for name, _ in pairs):
        return None
    return {name: value for name, value in pairs if name in DIRECT_KEEP}


# A player's row in the match-history server's records (Match-V5) holds who played next to the numbers; the League
# client's records keep those apart (participantIdentities), with the seat, champion, team and spells.
SGP_IDENTITY = {"puuid": "puuid", "riotIdGameName": "gameName", "riotIdTagline": "tagLine", "summonerName": "summonerName",
                "summonerId": "summonerId", "profileIcon": "profileIcon"}
SGP_SEAT = {"participantId": "participantId", "championId": "championId", "teamId": "teamId", "spell1Id": "spell1Id",
            "spell2Id": "spell2Id"}
# Numbers the client names otherwise (compared on 21 Arena matches, OC1, 4 Dec 2026): kept under both names
SGP_STATS = {"magicDamageTaken": "magicalDamageTaken", "totalTimeCCDealt": "totalTimeCrowdControlDealt",
             "totalEnemyJungleMinionsKilled": "neutralMinionsKilledEnemyJungle",
             "totalAllyJungleMinionsKilled": "neutralMinionsKilledTeamJungle"}


def keep_records(pairs):
    """For json.loads of a page of full matches from the match-history server: a player's row keeps its own numbers and
    words (not the nested challenges, missions and perks), a match its own fields and its players, a page its matches
    (not `metadata`). Everything else (what is nested in a player's row, the teams) is dropped."""
    names = dict(pairs)
    if "participantId" in names and "puuid" in names:
        return {name: value for name, value in pairs if not isinstance(value, (dict, list))}
    if "gameId" in names and "participants" in names:
        return {name: value for name, value in pairs if name == "participants" or not isinstance(value, (dict, list))}
    if "json" in names:
        return {"json": names["json"]}
    if "games" in names:
        return {"games": names["games"]}
    return {}


def lcu_shape(info):
    """A match from the game's match-history server (Match-V5's info, read with keep_records) in the shape the League
    client gives it (/lol-match-history/v1/games/{id}), which is what ArenaSweats takes: each player's numbers in
    `stats`, who they are in `participantIdentities`."""
    participants, identities = [], []
    for row in as_list(info.get("participants")):
        row = as_dict(row)
        seat = {lcu: row.get(sgp) for sgp, lcu in SGP_SEAT.items()}
        seat["stats"] = {name: value for name, value in row.items() if name not in SGP_IDENTITY and name not in SGP_SEAT}
        seat["stats"].update({lcu: row[sgp] for sgp, lcu in SGP_STATS.items() if sgp in row},
                             participantId=row.get("participantId"))
        participants.append(seat)
        player = {lcu: row.get(sgp) for sgp, lcu in SGP_IDENTITY.items()}
        player.update(gameName=player["gameName"] or "", tagLine=player["tagLine"] or "",
                      platformId=info.get("platformId"))
        identities.append({"participantId": row.get("participantId"), "player": player})
    game = {name: value for name, value in info.items() if name != "participants"}
    created = created_ms(info)
    if created:
        game["gameCreationDate"] = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(created / 1000))
    game.update(participants=participants, participantIdentities=identities, teams=[])
    return game


def sgp_match(sgp, platform, game_id):
    """One match from the game's match-history server, in the client's shape (see lcu_shape): fast mode's way to fetch
    a match (Collector.start_request), as the League client's records fill its memory on China's servers (about 0.8 MB
    each, 3 Dec 2026). Returns (status, the record), as Lcu.get does; the record is None when the answer is not one
    match. Compared on OC1 (4 Dec 2026): 21 Arena and Arena Bravery matches had every number ArenaSweats uses the same as
    the client's."""
    status, raw, encoding, _ = sgp.get("/match-history-query/v1/products/lol/%s_%d/SUMMARY" % (platform, game_id))
    body, _ = unpack(raw, encoding) if status == 200 else (None, "")
    raw = None
    try:
        data = json.loads(body, object_pairs_hook=keep_records) if body is not None else None
    except (ValueError, RecursionError):
        data = None
    info = as_dict(as_dict(data).get("json"))
    return status, lcu_shape(info) if info.get("participants") else None


class DirectRead:
    """Fast mode's way to read a match list (see Collector.direct_on): from the game's own match-history server (SGP)
    instead of the League client, which keeps every match it lists in its memory until it is closed (about 0.7 MB each on
    China's servers, so that lists stopped within an hour or so of League starting). On OC1 a list read from there took
    none of League's memory (3 Dec 2026). The matches it finds are fetched from there too, one by one (see sgp_match).

    First it asks the client whether the player's match history is public, and reads nothing of one that is hidden or
    when the client does not say. Then the list of each of ARENA_QUEUES (Arena, Arena Bravery), a page of SGP_PAGE at a
    time from the latest, until a match as old as the read's `since`, the end of that list, or DIRECT_PAGES pages. One
    request at a time, each SGP_GAP after the last answer. Never while a game, queue or champion select is on: then it
    stops, and the list waits.

    `run` (in a thread of its own) returns what came of it: "outcome" (see OUTCOMES); "games", the Arena matches newer
    than `since` on this server, as {"gameId", "gameCreation"}; "listed", the Arena matches it listed in all; how far
    down it read them all: "end" when every list ended, otherwise "oldest", when the oldest match listed began (ms) in the
    list that it read least far; "pages", "seconds" and "bytes" received; and "wait", the seconds the last answer asked
    us to wait (Retry-After)."""
    # read: it was read. hidden: the player hid their match history, so nothing was read. unknown: the client did not say
    # whether it is hidden. busy: a game, queue or champion select started. client_gone: the client went away. no_login:
    # the client gave no login token. refused: the server said too many requests, or did not take the login (twice).
    # failed: no answer, a server error, or an answer that is not a page of matches.
    OUTCOMES = ("read", "hidden", "unknown", "busy", "client_gone", "no_login", "refused", "failed")

    def __init__(self, sgp, lcu, platform, read, busy=lambda: False, sleep=time.sleep, clock=time.monotonic):
        self.sgp, self.lcu, self.platform, self.read = sgp, lcu, platform, read
        self.busy, self.sleep, self.clock = busy, sleep, clock
        self.asked = 0                  # requests sent to the server

    def run(self):
        """The whole read (see the class). Returns its result."""
        result = {"outcome": "", "games": [], "listed": 0, "oldest": 0, "end": False, "pages": 0, "seconds": 0.0,
                  "bytes": 0, "wait": 0}
        started = self.clock()
        try:
            result["outcome"] = self.read_all(result)
        except Busy:
            result["outcome"] = "busy"
        except ClientGone:
            result["outcome"] = "client_gone"
        result["seconds"] = self.clock() - started
        return result

    def idle(self):
        """Raise Busy unless the client is idle (see IDLE_PHASES)."""
        status, phase = self.lcu.get("/lol-gameflow/v1/gameflow-phase", timeout=10)
        if self.busy() or status != 200 or phase not in IDLE_PHASES:
            raise Busy()

    def read_all(self, result):
        """Whether the history is public, then the pages. Returns the outcome."""
        read = self.read
        self.idle()
        status, summoner = self.lcu.get("/lol-summoner/v2/summoners/puuid/" + read.puuid, timeout=10)
        privacy = as_dict(summoner).get("privacy") if status == 200 else None
        summoner = None
        if not isinstance(privacy, str):
            return "unknown"
        if privacy != "PUBLIC":
            return "hidden"
        down = []                       # how far down each list was read (ms); 0: to its end
        for queue in ARENA_QUEUES:
            oldest = 0
            for number in range(DIRECT_PAGES):
                games, outcome = self.page(result, queue, number * SGP_PAGE)
                if outcome:
                    return outcome
                times = [created_ms(game) for game in games]
                if None in times:
                    return "failed"
                result["pages"] += 1
                result["listed"] += len(games)
                oldest = min(times, default=oldest)
                for game, created in zip(games, times):
                    if (created > read.since and is_arena(game) and match_id(game)
                            and game.get("platformId") == self.platform):
                        result["games"].append({"gameId": match_id(game), "gameCreation": created})
                if len(games) < SGP_PAGE:
                    oldest = 0
                    break
                if oldest <= read.since:
                    break
            down.append(oldest)
        result["end"], result["oldest"] = not any(down), max(down)
        return "read"

    def page(self, result, queue, start):
        """One page of the player's matches of `queue` from place `start` on, asked for once more (with the token read
        again) when the server says the login has expired. Returns (its matches, "") or (None, the outcome)."""
        path = "/match-history-query/v1/products/lol/player/%s/SUMMARY?startIndex=%d&count=%d&tag=q_%d" % (
            self.read.puuid, start, SGP_PAGE, queue)
        for again in (False, True):
            if self.asked:
                self.sleep(SGP_GAP)
            self.idle()
            self.asked += 1
            status, raw, encoding, result["wait"] = self.sgp.get(path)
            result["bytes"] += len(raw)
            body, _ = unpack(raw, encoding) if status else (None, "")
            raw = None
            if status == 1:
                return None, "no_login"
            if status == 429:
                return None, "refused"
            if status == 200:
                try:
                    data = json.loads(body, object_pairs_hook=keep_matches) if body is not None else None
                except (ValueError, RecursionError):
                    data = None
                games = as_dict(data).get("games")
                if not isinstance(games, list):
                    return None, "failed"
                return [as_dict(as_dict(game).get("json")) for game in games], ""
            text = body[:4096].decode("utf-8", "replace") if body is not None else ""
            body = None
            expired = status == 401 or (status in (400, 403) and (
                "Jwt is expired" in text or "INVALID_PLAYER_SESSION" in text))
            if not expired:
                return None, "failed"
            if again:
                return None, "refused"
        return None, "failed"


class BadLockfile(ValueError):
    """A lockfile that cannot give the League client's port and password. `code` says which kind (see read_lockfile)."""

    def __init__(self, code, text):
        super().__init__(text)
        self.code = code


def read_lockfile(path):
    """While it runs, the League client keeps a file holding 'LeagueClient:pid:port:token:protocol'. Refused: an
    empty one (empty: the Tencent client writes it so, 0 bytes), the Riot Client's own (riotclient: a different
    program, whose password the League client does not take), and any other shape (badfile)."""
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        text = handle.read().strip()
    parts = text.split(":")
    if not text:
        raise BadLockfile("empty", "the lockfile is empty")
    if parts[0].lower().startswith("riot client"):
        raise BadLockfile("riotclient", "the Riot Client's lockfile, not the League client's")
    if parts[0] != "LeagueClient" or len(parts) < 5 or not parts[2].isdigit():
        raise BadLockfile("badfile", "unexpected lockfile format (%d fields)" % len(parts))
    return Lcu(int(parts[2]), parts[3], "http" if parts[4] == "http" else "https")


CLIENT_NAMES = ("leagueclient.exe", "leagueclientux.exe")
WINDOW_PROGRAM = "leagueclientux.exe"     # the client's window program, started with its port and password
RELATED_WORDS = ("league", "lol", "riot", "wegame", "tcls", "tencent")   # program names worth noting in the log
LAUNCHER_WORDS = ("wegame", "tcls", "riotclient")    # programs that start the client: running, the client may follow
related_running = []    # names of the programs with RELATED_WORDS running at the last look (running_client_dirs)
LEAGUE_FOLDER_WORDS = ("英雄联盟", "league of legends")
GAME_FOLDER_WORDS = ("game", "游戏", "tencent", "腾讯", "riot", "lol")   # folders worth looking one level deeper in
SKIP_FOLDERS = {"windows", "users", "programdata", "recovery", "system volume information", "perflogs"}
SCAN_SECONDS = 20
noted = {}


def note(topic, text):
    """Write a line to the log, but only when it differs from the last line on the same topic."""
    if noted.get(topic) != text:
        noted[topic] = text
        log.info("%s: %s", topic, text)


_windows = None


def windows_api():
    """The few Windows functions used below, set up once (Windows only)."""
    global _windows
    if _windows is None:
        import ctypes
        from ctypes import wintypes

        class Entry(ctypes.Structure):      # one program in Windows' list of running programs
            _fields_ = [("dwSize", wintypes.DWORD), ("cntUsage", wintypes.DWORD),
                        ("th32ProcessID", wintypes.DWORD), ("th32DefaultHeapID", ctypes.c_size_t),
                        ("th32ModuleID", wintypes.DWORD), ("cntThreads", wintypes.DWORD),
                        ("th32ParentProcessID", wintypes.DWORD), ("pcPriClassBase", wintypes.LONG),
                        ("dwFlags", wintypes.DWORD), ("szExeFile", wintypes.WCHAR * 260)]

        class Text(ctypes.Structure):       # how Windows hands back a command line
            _fields_ = [("Length", wintypes.USHORT), ("MaximumLength", wintypes.USHORT), ("Buffer", ctypes.c_void_p)]

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
        k32.CreateToolhelp32Snapshot.argtypes = (wintypes.DWORD, wintypes.DWORD)
        k32.Process32FirstW.argtypes = (wintypes.HANDLE, ctypes.POINTER(Entry))
        k32.Process32NextW.argtypes = (wintypes.HANDLE, ctypes.POINTER(Entry))
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        k32.QueryFullProcessImageNameW.argtypes = (
            wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD))
        k32.CloseHandle.argtypes = (wintypes.HANDLE,)
        k32.GetDriveTypeW.argtypes = (wintypes.LPCWSTR,)
        nt = ctypes.WinDLL("ntdll")
        nt.NtQueryInformationProcess.restype = ctypes.c_long
        nt.NtQueryInformationProcess.argtypes = (
            wintypes.HANDLE, ctypes.c_ulong, ctypes.c_void_p, ctypes.c_ulong, ctypes.POINTER(ctypes.c_ulong))
        _windows = (ctypes, wintypes, k32, nt, Entry, Text)
    return _windows


def running_programs():
    """(process id, program name) of every running program, from Windows' list (Windows only)."""
    if os.name != "nt":
        return []
    ctypes, _, k32, _, Entry, _ = windows_api()
    snapshot = k32.CreateToolhelp32Snapshot(0x2, 0)      # 0x2 = the list of running programs
    if not snapshot or snapshot == ctypes.c_void_p(-1).value:
        return []
    programs = []
    entry = Entry()
    entry.dwSize = ctypes.sizeof(Entry)
    more = k32.Process32FirstW(snapshot, ctypes.byref(entry))
    while more:
        programs.append((entry.th32ProcessID, entry.szExeFile))
        more = k32.Process32NextW(snapshot, ctypes.byref(entry))
    k32.CloseHandle(snapshot)
    return programs


def query_program(pid, command_line=False):
    """Ask Windows for one running program's file path and, if asked, the command line it was
    started with (what Task Manager shows in its "Command line" column). Nothing inside the
    program is read. Returns (path, command line, Windows error code); a value is None when
    Windows will not say, which happens when that program runs as administrator and this one
    does not."""
    ctypes, wintypes, k32, nt, _, Text = windows_api()
    handle = k32.OpenProcess(0x1000, False, pid)        # 0x1000 = "limited information" only
    if not handle:
        return None, None, ctypes.get_last_error()
    try:
        path = line = None
        buffer = ctypes.create_unicode_buffer(32768)
        size = wintypes.DWORD(32768)
        if k32.QueryFullProcessImageNameW(handle, 0, buffer, ctypes.byref(size)):
            path = buffer.value
        if command_line:
            raw = ctypes.create_string_buffer(65536)
            if nt.NtQueryInformationProcess(handle, 60, raw, len(raw), None) == 0:   # 60 = its command line
                text = Text.from_buffer(raw)
                start = ctypes.addressof(raw)
                if text.Buffer and start <= text.Buffer and text.Buffer + text.Length <= start + len(raw):
                    line = ctypes.wstring_at(text.Buffer, text.Length // 2)
        return path, line, 0
    finally:
        k32.CloseHandle(handle)


Running = namedtuple("Running", "pid name started memory private handles cpu", defaults=(0.0,))
_table_api = None
TABLE_MAX_BYTES = 64 << 20      # the list of running programs is a few hundred KB to a few MB; never ask for more than this


def next_table_size(size, needed):
    """The buffer to try next for Windows' list of running programs, after `size` bytes did not fit and Windows said
    it needs `needed`; None when that is more than TABLE_MAX_BYTES. Some PCs answer with a size far beyond the real
    list (collectors crashed with MemoryError asking for it, 26-27 Nov 2026): the list is then left out, as when
    Windows will not give it, and the client is still found in the other ways."""
    wanted = max(size * 2, needed + (1 << 16))
    return wanted if wanted <= TABLE_MAX_BYTES else None


def process_table():
    """Every running program as {process id: Running}, from the list Windows keeps of them (what
    Task Manager shows): its name, when it started (seconds since 1970), its memory (working set)
    and private memory in bytes, its handle count and the processor time it has used (seconds).
    No program is opened for this, so the League client is not touched. Empty off Windows, or
    when Windows will not say."""
    global _table_api
    if os.name != "nt":
        return {}
    ctypes = windows_api()[0]
    if _table_api is None:
        nt = ctypes.WinDLL("ntdll")
        nt.NtQuerySystemInformation.restype = ctypes.c_long
        nt.NtQuerySystemInformation.argtypes = (ctypes.c_ulong, ctypes.c_void_p, ctypes.c_ulong,
                                                ctypes.POINTER(ctypes.c_ulong))

        class Info(ctypes.Structure):       # one program in that list (SYSTEM_PROCESS_INFORMATION)
            _fields_ = [("NextEntryOffset", ctypes.c_ulong), ("NumberOfThreads", ctypes.c_ulong),
                        ("WorkingSetPrivateSize", ctypes.c_longlong), ("HardFaultCount", ctypes.c_ulong),
                        ("NumberOfThreadsHighWatermark", ctypes.c_ulong), ("CycleTime", ctypes.c_ulonglong),
                        ("CreateTime", ctypes.c_longlong), ("UserTime", ctypes.c_longlong),
                        ("KernelTime", ctypes.c_longlong), ("NameLength", ctypes.c_ushort),
                        ("NameMaximumLength", ctypes.c_ushort), ("NameBuffer", ctypes.c_void_p),
                        ("BasePriority", ctypes.c_long), ("UniqueProcessId", ctypes.c_void_p),
                        ("InheritedFromUniqueProcessId", ctypes.c_void_p), ("HandleCount", ctypes.c_ulong),
                        ("SessionId", ctypes.c_ulong), ("UniqueProcessKey", ctypes.c_void_p),
                        ("PeakVirtualSize", ctypes.c_size_t), ("VirtualSize", ctypes.c_size_t),
                        ("PageFaultCount", ctypes.c_ulong), ("PeakWorkingSetSize", ctypes.c_size_t),
                        ("WorkingSetSize", ctypes.c_size_t), ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPagedPoolUsage", ctypes.c_size_t), ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaNonPagedPoolUsage", ctypes.c_size_t), ("PagefileUsage", ctypes.c_size_t),
                        ("PeakPagefileUsage", ctypes.c_size_t), ("PrivatePageCount", ctypes.c_size_t)]
        _table_api = (nt, Info)
    nt, Info = _table_api
    size, status = 1 << 20, None
    for _ in range(6):
        buffer = ctypes.create_string_buffer(size)
        needed = ctypes.c_ulong(0)
        status = nt.NtQuerySystemInformation(5, buffer, size, ctypes.byref(needed)) & 0xFFFFFFFF  # 5 = programs
        if status != 0xC0000004:            # 0xC0000004 = the list did not fit: try a bigger buffer
            break
        size = next_table_size(size, needed.value)
        if size is None:
            break
    if status != 0:
        note("program list", "Windows did not give it (status %#x, asked for %d bytes)" % (status, needed.value))
        return {}
    table, offset, start = {}, 0, ctypes.addressof(buffer)
    while offset + ctypes.sizeof(Info) <= size:
        info = Info.from_buffer(buffer, offset)
        name = ""
        if info.NameBuffer and start <= info.NameBuffer and info.NameBuffer + info.NameLength <= start + size:
            name = ctypes.wstring_at(info.NameBuffer, info.NameLength // 2)
        pid = info.UniqueProcessId or 0
        started = info.CreateTime / 1e7 - 11644473600 if info.CreateTime > 0 else 0.0   # 1601 -> 1970
        table[pid] = Running(pid, name, started, info.WorkingSetSize, info.PrivatePageCount, info.HandleCount,
                             (info.UserTime + info.KernelTime) / 1e7)
        if not info.NextEntryOffset:
            break
        offset += info.NextEntryOffset
    return table


tables_without_memory = Counter()   # what the list was for -> how often there was no memory for it, not reported yet


def try_process_table(purpose):
    """process_table for "log" (ClientWatch) or "search" (finding the client). Neither may end collection, so when
    there is no memory for the list it is left out (empty): the log says so, and ArenaSweats is told how often for
    each, and how much memory the PC had left (see pace_report). This limits the damage, and is not a fix. Whatever
    used the memory up (not known yet, 30 Nov 2026) is still there. If the PC is out of memory, going on can use up
    more and make the client or other programs fail too."""
    try:
        table = process_table()
    except MemoryError:
        tables_without_memory[purpose] += 1
        note("program list for the " + purpose, "no memory left to read it; going on without it")
        return {}
    if table:
        note("program list for the " + purpose, "read")     # (so the log shows when it could be read again)
    return table


def pc_memory():
    """The PC's memory, from Windows: how much of its RAM is in use (%), its RAM, how much memory all programs together
    may take (RAM and page file: Windows' commit limit) and how much of that is left, in bytes. When nothing is left,
    the next program to ask for memory fails. When something limits this program to less, Windows gives its limit and
    what is left to it instead. None off Windows, or when Windows will not say."""
    if os.name != "nt":
        return None
    ctypes, _, k32, _, _, _ = windows_api()
    status = (ctypes.c_ulonglong * 8)(64)       # MEMORYSTATUSEX: its own size (64) with the % in use above it, then
    if not k32.GlobalMemoryStatusEx(status):    # RAM, free RAM, the limit and what is left of it, ...
        return None
    return status[0] >> 32, status[1], status[3], status[4]


QUERY_RETRY = 600     # seconds before asking again about a program Windows would not tell about
answers = {}          # (process id, start time, with command line) -> (what query_program said, when)


def query_once(pid, command_line=False, table=None):
    """query_program, but each running program is opened once, not every round: its path and
    command line stay the same for as long as it runs. When Windows refused, it is asked again
    only after QUERY_RETRY seconds. `table` (from process_table) tells a program apart from a
    later one that happens to get the same process id."""
    program = (table or {}).get(pid)
    started = program.started if program else None
    for key in ((pid, started, True), (pid, started, command_line)):
        found = answers.get(key)
        if found and (found[0][1 if command_line else 0] is not None or time.monotonic() - found[1] < QUERY_RETRY):
            return found[0]
    answer = query_program(pid, command_line)
    answers[(pid, started, command_line)] = (answer, time.monotonic())
    log.info("asked Windows about program %d (%s)%s: path %s%s", pid, program.name if program else "?",
             " and its command line" if command_line else "", "given" if answer[0] else "refused",
             (", command line " + ("given" if answer[1] else "refused")) if command_line else "")
    return answer


def forget_closed(programs):
    """Drop what was learned about programs that are no longer running."""
    running = {pid for pid, _ in programs}
    for key in [key for key in answers if key[0] not in running]:
        del answers[key]


def running_client_dirs(names=CLIENT_NAMES):
    """Folders of the running League client programs (Windows only). A folder is None when
    Windows would not say where the program is."""
    dirs, related, errors = [], set(), set()
    programs, table = running_programs(), try_process_table("search")
    forget_closed(programs)
    for pid, name in programs:
        if any(word in name.lower() for word in RELATED_WORDS):
            related.add(name)
        if name.lower() in names:
            path, _, error = query_once(pid, table=table)
            folder = os.path.dirname(path) if path else None
            if folder is None:
                errors.add(str(error))
            if folder not in dirs:
                dirs.append(folder)
    related_running[:] = sorted(related)
    note("related programs running", ", ".join(sorted(related)) or "none")
    note("League client folders", ", ".join(
        folder or "(Windows would not say: error %s)" % "/".join(sorted(errors)) for folder in dirs)
        or "client not running")
    return dirs


def login_from_command_line(line):
    """(port, password) from the client's command line, or None."""
    port = re.search(r"--app-port=([0-9]{1,5})\b", line or "")
    token = re.search(r"--remoting-auth-token=([A-Za-z0-9_-]{1,200})", line or "")
    if port and token and 0 < int(port.group(1)) < 65536:
        return int(port.group(1)), token.group(1)
    return None


def command_line_logins():
    """(port, password, protocol) of the running client, taken from the command line its window
    program was started with. Used only when no lockfile works. Windows gives this only when it
    lets this program see the client. Read once for each start of the client (see query_once).
    The password is never written anywhere."""
    logins = []
    programs, table = running_programs(), try_process_table("search")
    forget_closed(programs)
    for pid, name in programs:
        if name.lower() == WINDOW_PROGRAM:
            login = login_from_command_line(query_once(pid, command_line=True, table=table)[1])
            if login:
                logins.append(login + ("https",))
    note("client command line", "%d usable" % len(logins))
    return logins


def registry_text(key, name):
    import winreg
    try:
        value = winreg.QueryValueEx(key, name)[0]
    except OSError:
        return ""
    return value if isinstance(value, str) else ""


def folder_in(value):
    """The folder named in an installer's registry value: a folder, or a program or icon path
    with quotes, ",0" or " /S" around it."""
    value = (value or "").strip()
    if value.startswith('"'):
        value = value[1:].split('"', 1)[0]
    else:
        value = re.split(r",-?[0-9]+$| +/", value)[0]
    value = value.strip()
    if re.search(r"\.(exe|ico|dll)$", value, re.I):
        value = ntpath.dirname(value)
    return ntpath.normpath(value) if value else None


def installer_dirs():
    """Folders League's installers recorded in Windows' list of installed programs. They can
    point at a folder inside the install, such as its launcher's."""
    try:
        import winreg
    except ImportError:
        return []
    dirs = []
    for root in (winreg.HKEY_LOCAL_MACHINE, winreg.HKEY_CURRENT_USER):
        for path in (r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
                     r"SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall"):
            try:
                key = winreg.OpenKey(root, path)
            except OSError:
                continue
            with key:
                for index in range(winreg.QueryInfoKey(key)[0]):
                    try:
                        with winreg.OpenKey(key, winreg.EnumKey(key, index)) as entry:
                            if any(word in registry_text(entry, "DisplayName").lower() for word in LEAGUE_FOLDER_WORDS):
                                for field in ("InstallLocation", "InstallSource", "DisplayIcon", "UninstallString"):
                                    folder = folder_in(registry_text(entry, field))
                                    if folder and folder not in dirs:
                                        dirs.append(folder)
                    except OSError:
                        continue
    return dirs


# Folders a League install is usually found in, on each of the computer's own drives ("" is a drive's top).
INSTALL_PARENTS = ("", "WeGameApps", "WeGameApps\\WeGameApps", "WeGame", "Software\\WeGameApps",
                   "GameFile\\TencentGames", "Program Files", "Program Files (x86)", "腾讯游戏",
                   "Program Files\\腾讯游戏", "Program Files (x86)\\腾讯游戏", "Tencent", "Program Files\\Tencent",
                   "Program Files (x86)\\Tencent", "Games", "Riot Games")
INSTALLS_CHECK = 600    # the usual places are looked through again at most this often (their lockfiles every round)
_installed = ([], float("-inf"))     # what installed_dirs found last, and when


def installed_dirs():
    """Folders where League is installed, for when the running client's path is not available: from the records
    Riot's and Tencent's installers keep, and from the usual places on each drive. That reads a few folders on
    each drive, so it is done again at most every INSTALLS_CHECK seconds."""
    global _installed
    if sys.platform == "darwin":
        return ["/Applications/League of Legends.app/Contents/LoL"]
    if os.name != "nt":
        return []
    if time.monotonic() - _installed[1] < INSTALLS_CHECK:
        return list(_installed[0])
    dirs = []
    riot = os.path.join(os.environ.get("PROGRAMDATA", r"C:\ProgramData"), "Riot Games")
    for folder in riot_records(riot) + tencent_records() + usual_places(fixed_drives()):
        folder = os.path.normpath(folder.strip()) if folder.strip() else None
        if folder and folder not in dirs:
            dirs.append(folder)
    _installed = (dirs, time.monotonic())
    return list(dirs)


def riot_records(riot):
    """Installs Riot's installer recorded in its folder `riot` (ProgramData\\Riot Games): the settings file of each
    League product (live, pbe), and the list of Riot Client installs (other Riot games' folders in it hold no
    League lockfile, so they cost a look and no more)."""
    found = []
    products = os.path.join(glob.escape(riot), "Metadata", "league_of_legends*", "*.product_settings.yaml")
    for settings in glob.glob(products):
        try:
            with open(settings, "r", encoding="utf-8", errors="replace") as handle:
                place = re.search(r'product_install_full_path:\s*"?([^"\r\n]+)', handle.read())
            if place:
                found.append(place.group(1).replace("\\\\", "\\"))
        except OSError:
            pass
    try:
        with open(os.path.join(riot, "RiotClientInstalls.json"), "r", encoding="utf-8", errors="replace") as handle:
            found += [folder for folder in as_dict(as_dict(parse_json(handle.read())).get("associated_client"))
                      if isinstance(folder, str)]
    except OSError:
        pass
    return found


def tencent_records():
    """Installs Tencent's installer recorded in the registry (Windows only)."""
    try:
        import winreg
    except ImportError:
        return []
    found = []
    for root, key, name in ((winreg.HKEY_CURRENT_USER, r"Software\Tencent\LOL", "InstallPath"),
                            (winreg.HKEY_CURRENT_USER, r"Software\Tencent\LOL", "setup"),
                            (winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\Tencent\LOL", "InstallPath"),
                            (winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\WOW6432Node\Tencent\LOL", "InstallPath")):
        try:
            with winreg.OpenKey(root, key) as opened:
                value = registry_text(opened, name)
        except OSError:
            continue
        if name == "setup":                         # <install>\TCLS\Client.exe: the install is one folder up
            value = ntpath.dirname(folder_in(value) or "")
        found.append(value)
    return found


def usual_places(drives):
    """League installs in the usual places (INSTALL_PARENTS) on `drives`: a folder named as league_name, confirmed
    by one of League's files."""
    return [folder for drive in drives for parent in INSTALL_PARENTS
            for folder in installs_in(os.path.join(drive, *parent.split("\\")))]


def fixed_drives():
    """The computer's own drives (not network or removable ones)."""
    if os.name != "nt":
        return []
    k32 = windows_api()[2]
    return [letter + ":\\" for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ" if k32.GetDriveTypeW(letter + ":\\") == 3]


def looks_like_league(folder):
    name = os.path.basename(folder).lower()
    return (any(word in name for word in LEAGUE_FOLDER_WORDS)
            or os.path.isfile(os.path.join(folder, "LeagueClient", "LeagueClient.exe"))
            or os.path.isfile(os.path.join(folder, "LeagueClient.exe")))


scanned = None


def scan_drives(roots=None, seconds=SCAN_SECONDS):
    """League installs anywhere in the top levels of the computer's drives, found by folder
    name or by the client program inside. Only folder names are looked at. Done once, and only
    when the client is running but could not be found any other way."""
    global scanned
    if roots is None and scanned is not None:
        return scanned
    end = time.monotonic() + seconds
    found, waiting = [], [(root, 0) for root in (fixed_drives() if roots is None else roots)]
    while waiting and time.monotonic() < end:
        folder, depth = waiting.pop(0)
        try:
            with os.scandir(folder) as entries:
                children = sorted(entry.path for entry in entries if entry.is_dir(follow_symlinks=False))
        except OSError:
            continue
        for child in children[:2000]:
            name = os.path.basename(child).lower()
            if name in SKIP_FOLDERS or name[:1] in ("$", "."):
                continue
            if looks_like_league(child):
                found.append(child)
            elif depth < 1 or (depth < 2 and any(word in name for word in GAME_FOLDER_WORDS)):
                waiting.append((child, depth + 1))
    note("League folders found on the drives", ", ".join(found) or "none")
    if roots is None:
        scanned = found
    return found


def lockfile_candidates(folder, parents=0):
    """Where the lockfile can be for a folder that is, or is up to `parents` levels inside, the install."""
    paths = []
    for _ in range(parents + 1):
        paths += [os.path.join(folder, "lockfile"), os.path.join(folder, "LeagueClient", "lockfile")]
        parent = os.path.dirname(folder)
        if parent == folder:
            break
        folder = parent
    return paths


def existing_lockfiles(*groups):
    """The lockfiles that exist, from groups of (folders, parents), without repeats."""
    paths = []
    for folders, parents in groups:
        for folder in folders:
            for path in lockfile_candidates(folder, parents):
                if path not in paths and os.path.isfile(path):
                    paths.append(path)
    return paths


QUOTES = "\"'“”‘’「」『』"     # straight, curly and Chinese corner quotes


def clean_pasted(text):
    """What someone pasted, as a path: spaces and quotes around it removed (also full-width ones), a file:///
    address (plain or %-encoded) turned into the path it names, and a bare drive (D:) into that drive's top
    (D:\\). Slashes and trailing slashes are left to normpath."""
    text = (text or "").strip().strip("\u3000").strip(QUOTES).strip()
    if text.lower().startswith("file:"):
        text = urllib.parse.unquote(re.sub(r"^file:(//(localhost)?)?/*", "", text, flags=re.I))
        if not re.match(r"[A-Za-z]:", text) and os.name != "nt":
            text = "/" + text                       # file:///home/... elsewhere than Windows
    if re.fullmatch(r"[A-Za-z]:[\\/]?", text):
        text = text[:2] + "\\"
    return text


def half_width(text, everything=False):
    """Signs typed by accident with a Chinese keyboard, as the ordinary ones: full-width slashes and colons, a
    full-width drive letter (Ｄ：＼), and the Chinese enumeration comma (、), which that keyboard types for a
    backslash. Other full-width characters are kept, since folder names have them (英雄联盟（含经典模式）),
    unless `everything`."""
    text = text.replace("\u3001", "\\")
    if everything:
        return "".join(chr(ord(char) - 0xFEE0) if "\uff01" <= char <= "\uff5e" else char for char in text)
    text = text.replace("\uff3c", "\\").replace("\uff0f", "/").replace("\uff1a", ":")
    if text[:2] and "\uff21" <= text[0] <= "\uff5a" and text[1] == ":":
        text = chr(ord(text[0]) - 0xFEE0) + text[1:]
    return text


def shortcut_places(path):
    """The places a Windows shortcut (.lnk) names that exist, read from the file itself (no other program needed):
    its target, then its 'Start in' folder. None when it cannot be read."""
    try:
        with open(path, "rb") as handle:
            data = handle.read(1 << 20)
        flags = int.from_bytes(data[20:24], "little")
        unicode = bool(flags & 0x80)
        at = 76                                                     # after the header
        if flags & 0x01:                                            # a list of shell items: skipped
            at += 2 + int.from_bytes(data[at:at + 2], "little")
        found = []
        if flags & 0x02:                                            # where the target is (LinkInfo)
            info = data[at:at + int.from_bytes(data[at:at + 4], "little")]
            header = int.from_bytes(info[4:8], "little")
            if int.from_bytes(info[8:12], "little") & 0x01:          # on a local drive
                if header >= 0x24:
                    start = end = int.from_bytes(info[28:32], "little")
                    while info[end:end + 2] not in (b"\0\0", b""):     # two bytes a character, up to a 0
                        end += 2
                    found.append(info[start:end].decode("utf-16-le"))
                else:
                    start = int.from_bytes(info[16:20], "little")
                    found.append(info[start:info.index(b"\0", start)].decode("mbcs" if os.name == "nt" else "utf-8"))
            at += len(info)
        for bit in (0x04, 0x08, 0x10):                              # name, relative path, 'Start in' folder
            if flags & bit:
                count = int.from_bytes(data[at:at + 2], "little")
                size = count * 2 if unicode else count
                text = data[at + 2:at + 2 + size].decode("utf-16-le" if unicode else "mbcs" if os.name == "nt"
                                                          else "utf-8")
                at += 2 + size
                if bit == 0x10:
                    found.append(text)
    except (OSError, ValueError, IndexError, LookupError):
        return None
    return [place for place in found if place and os.path.exists(place)]


# One of these files confirms a League install: a Tencent install has the first ones (older ones TCLS, newer ones
# Launcher), Riot's own install has LeagueClient.exe at its top.
LEAGUE_FILES = ("LeagueClient\\LeagueClient.exe", "LeagueClient\\LeagueClientUx.exe", "TCLS\\Client.exe",
                "Launcher\\Client.exe", "WeGameLauncher\\launcher.exe", "Game\\League of Legends.exe",
                "LeagueClient.exe")


def has_league_files(folder):
    return any(os.path.isfile(os.path.join(folder, *name.split("\\"))) for name in LEAGUE_FILES)


def league_name(name):
    """A folder name League is installed under: 英雄联盟 and anything after it (英雄联盟(26), 英雄联盟（含经典模式）),
    LOL or League of Legends."""
    return name.startswith("英雄联盟") or name.lower() in ("lol", "league of legends")


def installs_in(parent):
    """League installs directly in `parent`: folders with such a name, confirmed by one of League's files."""
    try:
        with os.scandir(parent) as entries:
            names = sorted(entry.name for entry in entries if entry.is_dir(follow_symlinks=False))
    except OSError:
        return []
    return [os.path.join(parent, name) for name in names
            if league_name(name) and has_league_files(os.path.join(parent, name))]


def installs_below(folder):
    """League installs one or two folders below `folder`, such as the WeGame library or a drive's top."""
    found = installs_in(folder)
    if not found:
        try:
            with os.scandir(folder) as entries:
                children = sorted(entry.path for entry in entries if entry.is_dir(follow_symlinks=False))
        except OSError:
            children = []
        for child in children[:500]:
            found += installs_in(child)
    return found


def install_root(folder, levels=3):
    """The League install that `folder` is, or is up to `levels` folders inside: the highest folder that holds one
    of League's files, or None."""
    found = None
    for _ in range(levels + 1):
        if has_league_files(folder):
            found = folder
        parent = os.path.dirname(folder)
        if parent == folder:
            break
        folder = parent
    return found


def find_install(text, look_below=True):
    """The League install someone pasted the place of: the install folder, a folder inside it, a folder one or two
    levels above it (such as the WeGame library or a drive), a file in it (LeagueClient.exe, the game, the
    launcher's Client.exe, the lockfile) or a shortcut to one, with or without quotes, either slash, trailing
    slashes, a file:/// address, a bare drive or full-width characters. Returns (folder, None), or (None, why):
    "shortcut" (one that cannot be read) or "nowhere". `look_below`: also look one or two folders down."""
    def install_at(place):
        if os.path.isfile(place):
            place = os.path.dirname(place)
        if not os.path.isdir(place):
            return None
        folder = install_root(place)
        if folder is None and look_below:                   # a folder above the install
            below = installs_below(place)
            running = [found for found in below if existing_lockfiles(([found], 0))]
            folder = (running or below or [None])[0]
        return folder
    tried = []
    for place in (clean_pasted(text), half_width(clean_pasted(text)), half_width(clean_pasted(text), everything=True)):
        place = os.path.normpath(place) if place else place
        if not place or place in tried:
            continue
        tried.append(place)
        if place.lower().endswith(".lnk") and os.path.isfile(place):
            places = shortcut_places(place)
            if not places:
                return None, "shortcut"
            folder = next((found for found in map(install_at, places) if found), None)
            return (folder, None) if folder else (None, "nowhere")
        folder = install_at(place)
        if folder:
            return folder, None
    return None, "nowhere"


def given_folder(league_dir):
    """The install for a folder typed in by the user (see find_install, without looking below), or the folder as
    typed when it does not lead to one (League's files may not be there yet)."""
    folder, _ = find_install(league_dir, look_below=False)
    return folder or os.path.normpath(half_width(clean_pasted(league_dir)))


def lockfile_paths(league_dir=None):
    """Existing lockfiles, most likely first.

    Returns (paths, client_running, hidden): whether a League client program is running,
    and whether Windows would not say where it is installed."""
    running = running_client_dirs()
    found_by.clear()
    for step, folders, parents in (("running", [folder for folder in running if folder], 0),
                                   ("installer", installer_dirs(), 2), ("usual", installed_dirs(), 0)):
        for path in existing_lockfiles((folders, parents)):
            found_by.setdefault(path, step)
    typed = existing_lockfiles(([given_folder(league_dir)] if league_dir else [], 2))
    paths = typed + [path for path in found_by if path not in typed]       # the folder typed in first
    for path in typed:
        found_by.setdefault(path, "typed")
    if running and not paths:
        paths = existing_lockfiles((scan_drives(), 0))
        for path in paths:
            found_by.setdefault(path, "scan")
    note("lockfile search", "found: %s" % (paths or "none"))
    return paths, bool(running), None in running


found_by = {}   # lockfile -> which step of the search found it, when the folder typed in was not needed for it:
                # running (the running client's folder), installer (Windows' list of installed programs), usual (a
                # usual place), scan (the drives searched), or typed (only the folder typed in led to it)


# ---------------------------------------------------------------------------
# Watching the client's programs, for the log
# ---------------------------------------------------------------------------
WATCH_SECONDS = 5            # how often the list of running programs is looked at
CLIENT_LOG_SECONDS = 600     # how often the client's programs are described in the log
MAIN_PROGRAMS = ("leagueclient.exe", "leagueclientux.exe")
RENDER_PROGRAM = "leagueclientuxrender.exe"           # the client's window contents; there are several
CRASH_WORDS = ("werfault", "bugsplat", "bssndrpt")   # programs that report a crash (League's own crash
                                                      # handlers run all the time, so they are not counted)


def duration(seconds):
    seconds = max(0, int(seconds))
    if seconds >= 3600:
        return "%dh%02dm" % (seconds // 3600, seconds // 60 % 60)
    return "%dm%02ds" % (seconds // 60, seconds % 60)


def megabytes(size):
    return "%d MB" % round(size / 2 ** 20)


def short_path(path):
    """A client address for the log, with player ids cut to 8 characters."""
    return re.sub(PUUID, lambda found: found.group(0)[:8], path)


class MemoryLimit:
    """When no more match lists may be read, because the League client or the PC is short of memory. Only lists are
    stopped: each match in them that is new to the client takes memory in it, which it was never seen to give back
    before it ended, and matches read in full take none (measured on OC1, 30 Nov 2026).

    Lists stop (`stopped`, see check) when the last look showed
      league_memory: LeagueClient's private memory at `league` MB or more, or
      pc_memory: less than `pc` MB left to the PC.
    They start again when the last look shows neither and, after league_memory, another LeagueClient runs than then;
    after pc_memory, at least `enough` MB was left at every look for PC_ENOUGH_SECONDS; after both, both. A number that
    is not known (not Windows, Windows does not say, no memory for the list of programs) stops nothing. Nor does it
    start anything again: whether the client was started again, or the PC has enough, cannot be seen then."""
    CODES = {"league_memory": 1, "pc_memory": 2}     # each limit as pace_report gives it (both: 3)

    def __init__(self, now):
        self.now = now
        self.stopped = set()         # the limits that stop lists now (codes); none: lists may be read
        self.full = set()            # the LeagueClients (process id, start) that ran when league_memory was reached
        self.enough_since = None     # since when `enough` was left at every look
        self.set({})

    def set(self, policy):
        """Take ArenaSweats' limits from its policy. One that is missing, or out of its range, is the program's own."""
        def limit(name, default, least_and_most):
            value = policy.get(name)
            good = isinstance(value, int) and not isinstance(value, bool)
            return value if good and least_and_most[0] <= value <= least_and_most[1] else default
        self.league = limit("league_memory", LEAGUE_MEMORY, LEAGUE_MEMORY_RANGE)
        self.pc = limit("pc_memory", PC_MEMORY, PC_MEMORY_RANGE)
        self.enough = max(PC_ENOUGH, self.pc + PC_SPARE)

    def looked(self, pc):
        """Called at every look, also while you play: `pc` is pc_memory then."""
        if pc is None or pc[3] < self.enough << 20:
            self.enough_since = None
        elif self.enough_since is None:
            self.enough_since = self.now()

    def check(self, watch):
        """Since 0.3.13 nothing stops match lists (admin, 2 Dec 2026: if League gets big, that is League's problem; the
        collector goes on, and when League ends it waits for it and goes on with the next one). So it returns no limit
        reached and nothing that starts again, whatever the policy says. The numbers about memory are still sent, and
        what is below is kept for if a limit is ever wanted again."""
        return set(), False

    def check_limits(self, watch):
        """(Up to 0.3.12, as check.) Take in what the last look showed, when a list could be read next. (Not while you
        play: a game takes memory, and nothing is read then.) Returns the limits reached that had not stopped lists yet,
        and whether lists start again now."""
        reached = set()
        if watch.memory and watch.memory[1] >= self.league:
            reached.add("league_memory")
            self.full |= watch.running
        if watch.pc and watch.pc[3] < self.pc << 20:
            reached.add("pc_memory")
        new, before = reached - self.stopped, bool(self.stopped)
        self.stopped |= reached
        another = bool(watch.memory and watch.running - self.full)
        enough = self.enough_since is not None and self.now() - self.enough_since >= PC_ENOUGH_SECONDS
        if reached or ("league_memory" in self.stopped and not another) or ("pc_memory" in self.stopped and not enough):
            return new, False
        self.stopped.clear()
        self.full.clear()
        return new, before


class ClientWatch:
    """Writes to the log how the League client's programs are doing, from the list of running
    programs Windows keeps (nothing is opened for it): every 10 minutes their process ids, how long
    they have run, their memory, the collector's own and the PC's, and, within seconds, when one of
    them closes or starts, with what the collector was doing then. So a report of the client closing
    comes with data. It also keeps the numbers about memory, processor time and LeagueClient's
    endings for ArenaSweats (see pace_report)."""

    def __init__(self, now, wall, gave, looked):
        """`gave`: a function that gives what the client in use gave so far (Collector.client_gave: "listed", "new").
        `looked`: one that is told pc_memory at every look (MemoryLimit.looked)."""
        self.now, self.wall, self.gave, self.looked = now, wall, gave, looked
        self.known = None            # process id -> Running: the client's programs at the last look that gave the list,
        self.known_at = 0.0          # and when that was (wall)
        self.looked_at = self.described_at = float("-inf")
        # For pace_report. At the last look, when it gave the list (else None): the private memory, in MB, of this
        # program, LeagueClient and its window programs (0: not running), and how many minutes LeagueClient has run.
        self.memory = self.client_minutes = None
        self.running = set()         # the LeagueClients at that look: (process id, start)
        self.pc = None               # pc_memory at the last look
        self.gave_then = (None, 0, 0)    # gave() at the last look, and its "listed" and "new" as they were then
        self.over = None             # gave() of the LeagueClient that ended last: it says nothing about a later one
        self.start_count()

    def start_count(self):
        """What is counted from one report to the next starts again (see pace_report)."""
        self.peak = self.memory[:2] if self.memory else None    # the most private memory at a look, in MB: this
        self.least_left = self.pc[3] if self.pc else None       # program, LeagueClient; the least memory left to the PC
        self.client_cpu = 0.0               # processor time LeagueClient used (s)
        self.endings = 0                    # how often a LeagueClient ended, and what the last look before the latest
        self.ending = [0, 0, 0, 0, 0]       # ending showed (see count_endings)

    def tick(self, doing):
        if self.now() - self.looked_at >= WATCH_SECONDS:
            self.look(doing)

    def describe_soon(self):
        self.described_at = float("-inf")

    @staticmethod
    def name(program):
        return program.name[:-4] if program.name.lower().endswith(".exe") else program.name

    def look(self, doing):
        """`doing`: a function that says what the collector is doing."""
        last_look, self.looked_at = self.looked_at, self.now()
        last_pc, (last_gave, *last_counts) = self.pc, self.gave_then
        gave = self.gave()
        self.gave_then = (gave, gave["listed"], gave["new"])
        self.memory = self.client_minutes = None
        self.pc = pc_memory()
        self.looked(self.pc)
        if self.pc:
            self.least_left = self.pc[3] if self.least_left is None else min(self.least_left, self.pc[3])
        table = try_process_table("log")
        if not table:
            return                   # not Windows, Windows would not say, or no memory for it
        client = {pid: p for pid, p in table.items() if p.name.lower() in MAIN_PROGRAMS + (RENDER_PROGRAM,)}
        main = [p for p in client.values() if p.name.lower() == MAIN_PROGRAMS[0]]
        windows = [p for p in client.values() if p.name.lower() != MAIN_PROGRAMS[0]]
        self.memory = [round(sum(p.private for p in programs) / 2 ** 20)
                       for programs in ([p for p in table.values() if p.pid == os.getpid()], main, windows)]
        self.running = {(p.pid, p.started) for p in main}
        self.client_minutes = max([self.minutes(p, self.wall()) for p in main], default=0)
        self.peak = [max(sizes) for sizes in zip(self.peak or (0, 0), self.memory)]
        if self.known is not None:
            def gone(p):
                return p.pid not in client or client[p.pid].started != p.started
            for p in main:              # (one that started since the last look used all its time since then)
                last = self.known.get(p.pid)
                self.client_cpu += p.cpu - (last.cpu if last and last.started == p.started else 0.0)
            ended = [p for p in self.known.values() if p.name.lower() == MAIN_PROGRAMS[0] and gone(p)]
            if ended:
                self.count_endings(ended, last_pc, last_gave, last_counts)
            closed = [p for p in self.known.values() if p.name.lower() in MAIN_PROGRAMS and gone(p)]
            opened = [p for p in client.values() if p.name.lower() in MAIN_PROGRAMS
                      and (p.pid not in self.known or self.known[p.pid].started != p.started)]
            if closed:
                renders = [p for p in self.known.values() if p.name.lower() == RENDER_PROGRAM]
                related = sorted({p.name for p in table.values() if any(w in p.name.lower() for w in RELATED_WORDS)})
                crash = sorted({p.name for p in table.values() if any(w in p.name.lower() for w in CRASH_WORDS)})
                log.warning("League client program closed: %s; %s of %d LeagueClientUxRender programs closed too. "
                            "Collector: %s. Programs still running: %s. Crash reporters running: %s",
                            "; ".join("%s (pid %d) after running %s, memory %s, private %s, %d handles at the "
                                      "last look %ds before" % (self.name(p), p.pid, duration(self.wall() - p.started),
                                                                 megabytes(p.memory), megabytes(p.private), p.handles,
                                                                 self.looked_at - last_look) for p in closed),
                            sum(1 for p in renders if gone(p)), len(renders), doing(),
                            ", ".join(related) or "none", ", ".join(crash) or "none")
            for p in opened:
                log.info("League client program started: %s (pid %d)", self.name(p), p.pid)
        self.known, self.known_at = client, self.wall()
        if self.now() - self.described_at >= CLIENT_LOG_SECONDS:
            self.described_at = self.now()
            self.describe(client, doing)

    @staticmethod
    def minutes(program, at):
        return max(0, int(at - program.started) // 60)

    def count_endings(self, ended, pc, gave, counts):
        """These LeagueClients ended (there is hardly ever more than one; another may run in its place by now). Whether
        one crashed or was closed cannot be seen from here. Kept is what the last look before that showed: how many
        minutes it had run, its private memory and the memory left to the PC (MB), and the matches its lists gave, all
        and new ones (`counts`). Those are 0 for one that this program did not connect to."""
        program = max(ended, key=lambda p: p.private)
        self.endings += len(ended)
        self.ending = [self.minutes(program, self.known_at), round(program.private / 2 ** 20),
                       pc[3] // 2 ** 20 if pc else 0] + (counts if gave is not self.over else [0, 0])
        self.over = gave

    def describe(self, client, doing):
        parts = ["%s pid %d up %s, memory %s, private %s, %d handles"
                 % (self.name(p), p.pid, duration(self.wall() - p.started), megabytes(p.memory),
                    megabytes(p.private), p.handles)
                 for p in sorted(client.values(), key=lambda p: (p.name.lower(), p.started))
                 if p.name.lower() in MAIN_PROGRAMS]
        renders = [p for p in client.values() if p.name.lower() == RENDER_PROGRAM]
        if renders:
            parts.append("%d LeagueClientUxRender programs, memory %s, private %s" % (
                len(renders), megabytes(sum(p.memory for p in renders)),
                megabytes(sum(p.private for p in renders))))
        pc = ("%d%% of %s RAM in use, %s left of the %s all programs together may take"
              % (self.pc[0], megabytes(self.pc[1]), megabytes(self.pc[3]), megabytes(self.pc[2])) if self.pc else "not known")
        log.info("League client: %s. PC memory: %s. Collector (private %d MB): %s",
                 "; ".join(parts) or "not running", pc, self.memory[0], doing())


# ---------------------------------------------------------------------------
# Reading the client's match data
# ---------------------------------------------------------------------------
def match_list(data):
    """The list of matches inside a match-list answer."""
    games = data.get("games") if isinstance(data, dict) else None
    if isinstance(games, dict):
        games = games.get("games")
    return [game for game in games if isinstance(game, dict)] if isinstance(games, list) else []


def is_arena(game):
    return isinstance(game.get("gameMode"), str) and game["gameMode"] in ARENA_MODES


def match_id(game):
    """A match's id, or None when it is not a usable number."""
    value = game.get("gameId")
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 < value < 2 ** 53 else None


def date_ms(text):
    """'2026-10-06' (UTC midnight) as milliseconds."""
    return calendar.timegm(time.strptime(text, "%Y-%m-%d")) * 1000


def created_ms(game):
    """When a match started, in milliseconds, or None when the client does not say."""
    value = game.get("gameCreation")
    if isinstance(value, int) and not isinstance(value, bool) and 0 < value < 2 ** 53:
        return value
    return None


def player_ids(game):
    """The player ids in a full match record (computer players are skipped)."""
    ids = []
    for identity in as_list(game.get("participantIdentities")):
        puuid = as_dict(as_dict(identity).get("player")).get("puuid")
        if isinstance(puuid, str) and PUUID_RE.fullmatch(puuid) and puuid.strip("0-"):
            ids.append(puuid)
    return ids


def describe(game):
    """A one-line description of a match record's shape, for the log."""
    participants = as_list(game.get("participants"))
    stats = as_dict(as_dict(participants[0] if participants else None).get("stats"))
    wanted = ("subteamPlacement", "playerSubteamId", "playerAugment1", "win")
    return "platform=%.20s queue=%.10s version=%.30s players=%d identities=%d fields: %s" % (
        game.get("platformId"), game.get("queueId"), game.get("gameVersion"), len(participants),
        len(as_list(game.get("participantIdentities"))),
        ", ".join("%s=%s" % (name, "yes" if name in stats else "NO") for name in wanted))


def request_kind(path):
    """Which kind of match-history request an address is: a match list ("list") or a match ("match")."""
    return "match" if "/games/" in path else "list"


class DifferentMatches:
    """Counts different matches in a fixed 2 ** SEEN_BITS bits (1 MB), however many there are. Each match id belongs to
    one bit; a match whose bit is set counts as one that was there before. Now and then two matches share a bit, so it
    counts too few: of 30,000 different matches about 0.2% are missed, of 100,000 0.6%, of 300,000 1.8%, of 500,000
    2.9% and of a million 5.8%. It can never count too many. The memory is taken once, at start: clearing it needs no
    more, also when the PC has none left."""

    def __init__(self):
        self.bits = bytearray(2 ** SEEN_BITS // 8)

    def add(self, ids):
        """Returns how many of these match ids were not there before."""
        new = 0
        for value in ids:
            # Multiplying by this number and keeping the top bits spreads ids that follow each other evenly.
            place = (value * 0x9E3779B97F4A7C15 & 0xFFFFFFFFFFFFFFFF) >> (64 - SEEN_BITS)
            byte, bit = place >> 3, 1 << (place & 7)
            if not self.bits[byte] & bit:
                self.bits[byte] |= bit
                new += 1
        return new

    def clear(self):
        empty = bytes(4096)
        for start in range(0, len(self.bits), len(empty)):
            self.bits[start:start + len(empty)] = empty


class ListRead:
    """One read of a player's match list: `count` matches from place `begin` on (0: their latest), asked for in one
    request (see LIST_SIZE). The Arena matches among them that are newer than `since` (ms) are what it is for.
    Collector.take_list takes in the client's answer."""
    kind = "list"

    def __init__(self, puuid, since, count=LIST_SIZE, begin=0):
        self.puuid, self.since, self.count, self.begin = puuid, since, count, begin
        self.path = "/lol-match-history/v1/products/lol/%s/matches?begIndex=%d&endIndex=%d" % (
            puuid, begin, begin + count - 1)
        self.timeout = min(LCU_SECONDS_MAX, LCU_SECONDS + LIST_ENTRY_SECONDS * max(0, count - LIST_SIZE))
        self.took = 0.0                 # seconds the client took to answer
        self.complete = True            # the request worked
        self.listed = 0                 # matches the client listed (of any kind and age)
        self.arena, self.newest, self.oldest = [], 0, 0     # the Arena matches newer than `since`; the newest match
                                        # newer than `since` and the oldest match listed (when they began, ms)
        self.more = False               # the list may go on beyond what was asked for
        self.window = (0, -1)           # the first and last place the client says its answer holds (0, -1: it does not say)
        self.cached = False             # the answer was the client's copy of other places, saved by an earlier request
        self.direct = None              # read from the game's match-history server: what the report says of it

    def fail(self):
        """The read did not work: nothing it found counts, and it is tried again another time."""
        self.complete, self.listed, self.arena, self.newest, self.oldest, self.more = False, 0, [], 0, 0, False
        self.window, self.cached = (0, -1), False


class MatchFetch:
    """One match to ask the client for in full (or, in fast mode, the game's match-history server: see sgp_match)."""
    kind, timeout = "match", LCU_SECONDS

    def __init__(self, game_id):
        self.game_id = game_id
        self.path = "/lol-match-history/v1/games/%d" % game_id
        self.direct = False             # asked of the game's match-history server


class Flights:
    """Calls that are on their way, each in a thread of its own, so that the next request need not wait
    for the last one's answer. A thread only makes its one call. Everything that is done with the
    answer happens in the main thread, which takes it with `land`."""

    def __init__(self):
        self.landed = queue.Queue()
        self.count = 0                  # calls started whose answer has not been taken yet

    def start(self, tag, call):
        self.count += 1
        threading.Thread(target=self.fly, args=(tag, call), daemon=True).start()

    def fly(self, tag, call):
        try:
            answer = call()
        except Exception as error:      # handed to the main thread like an answer; it decides what to do
            answer = error
        self.landed.put((tag, answer))

    def land(self, seconds):
        """The next call that finished, as (tag, answer), waiting up to `seconds` for one. None when none did."""
        try:
            landed = self.landed.get(timeout=seconds) if seconds > 0 else self.landed.get_nowait()
        except queue.Empty:
            return None
        self.count -= 1
        return landed


# ---------------------------------------------------------------------------
# Local store: one small SQLite file per account, in the data folder
# ---------------------------------------------------------------------------
class Store:
    """Which players and matches we know, and the matches waiting to be uploaded."""

    def close(self):
        self.db.close()

    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")      # fewer disk flushes
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS players(
                puuid TEXT PRIMARY KEY,
                seen INTEGER NOT NULL DEFAULT 0,        -- Arena matches we saw this player in
                checked_at INTEGER NOT NULL DEFAULT 0,  -- when we last read their history
                newest_ms INTEGER NOT NULL DEFAULT 0,   -- their history is read up to this time
                fails INTEGER NOT NULL DEFAULT 0);      -- reads that failed in a row
            CREATE TABLE IF NOT EXISTS games(
                platform TEXT NOT NULL, game_id INTEGER NOT NULL, created_ms INTEGER,
                payload BLOB,                           -- the match record, compressed
                state INTEGER NOT NULL DEFAULT 0,       -- 0 waiting, 2 not available, 3 refused
                PRIMARY KEY(platform, game_id));
            CREATE INDEX IF NOT EXISTS games_by_state ON games(state, created_ms);
        """)

    def one(self, sql, *args):
        row = self.db.execute(sql, args).fetchone()
        return row[0] if row else None

    def add_players(self, puuids, seen=1):
        with self.db:
            self.db.executemany("INSERT INTO players(puuid, seen) VALUES(?, ?) ON CONFLICT(puuid) "
                                "DO UPDATE SET seen = seen + excluded.seen", [(puuid, seen) for puuid in puuids])

    def next_player(self, stale_before):
        """The most active player whose history has not been read recently."""
        return self.one("SELECT puuid FROM players WHERE checked_at < ? "
                        "ORDER BY seen DESC, checked_at ASC LIMIT 1", int(stale_before))

    def newest_ms(self, puuid):
        return self.one("SELECT newest_ms FROM players WHERE puuid = ?", puuid) or 0

    def mark_checked(self, puuid, newest_ms, when, failed=False):
        """Note that a player's history was read. After a failure: come back sooner, but later each time."""
        with self.db:
            fails = 0
            if failed:
                fails = (self.one("SELECT fails FROM players WHERE puuid = ?", puuid) or 0) + 1
                retry = min(RECHECK_HOURS * 3600, RETRY_SECONDS * 2 ** min(fails - 1, 20))
                when = when - RECHECK_HOURS * 3600 + retry
            self.db.execute("UPDATE players SET checked_at = ?, newest_ms = ?, fails = ? WHERE puuid = ?",
                            (int(when), newest_ms, fails, puuid))

    def has_game(self, platform, game_id):
        return self.one("SELECT 1 FROM games WHERE platform = ? AND game_id = ?", platform, game_id) is not None

    def save_game(self, platform, game_id, game, state=PENDING):
        payload = zlib.compress(json.dumps(game, separators=(",", ":")).encode()) if game else None
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO games VALUES(?, ?, ?, ?, ?)",
                            (platform, game_id, created_ms(game) if game else None, payload, state))

    def pending(self, limit):
        rows = self.db.execute("SELECT platform, game_id, payload FROM games WHERE state = ? "
                               "ORDER BY created_ms LIMIT ?", (PENDING, limit)).fetchall()
        return [((platform, game_id), json.loads(zlib.decompress(payload))) for platform, game_id, payload in rows]

    def mark_uploaded(self, keys):
        """The server has these now, so they are removed from this computer."""
        with self.db:
            self.db.executemany("DELETE FROM games WHERE platform = ? AND game_id = ?", keys)

    def mark_refused(self, keys):
        """The server would not take these. The record is kept so nothing is lost."""
        with self.db:
            self.db.executemany("UPDATE games SET state = 3 WHERE platform = ? AND game_id = ?", keys)

    def retry_refused(self):
        with self.db:
            self.db.execute("UPDATE games SET state = 0 WHERE state = 3")

    def count(self, state):
        return self.one("SELECT COUNT(*) FROM games WHERE state = ?", state)

    def count_games(self):
        return self.one("SELECT COUNT(*) FROM games WHERE state != ?", UNAVAILABLE)

    def stored_games(self):
        """Every match record still held locally."""
        for (payload,) in self.db.execute("SELECT payload FROM games WHERE payload IS NOT NULL ORDER BY created_ms"):
            yield json.loads(zlib.decompress(payload))


# ---------------------------------------------------------------------------
# Reaching ArenaSweats over the internet
# ---------------------------------------------------------------------------
# Python checks ArenaSweats' certificate only against root certificates it already holds: unlike
# Windows' own programs, it cannot fetch a missing root. Windows fetches most roots only when one
# of its own programs first needs them (a fresh Windows holds none for websites at all;
# internet-cafe PCs, reset at every restart, and PCs whose updates are blocked may never keep
# them), while browsers bring their own, so a PC whose browser opens arenasweats.lol can still lack
# the root that ArenaSweats' certificate (from Let's Encrypt) leads to. So every root a Let's
# Encrypt certificate can lead to is carried here, besides Windows' own: ISRG Root X1 and X2, and
# Root YE and YR, the newer roots its certificates lead to now through X1 and X2, and will lead to
# on their own once Let's Encrypt stops sending that link. All four are Let's Encrypt's (ISRG's).
# Google Trust Services' two roots in use, GTS Root R1 and R4, are carried too, so that ArenaSweats
# can move to Google's certificates (see server/README.md, "Certificate") without leaving a
# collector behind. All six are in Mozilla's and the other trusted lists.
EXTRA_ROOT_NAMES = {"96bcec06264976f37460779acf28c5a7cfe8a3c0aae11a8ffcee05c0bddf08c6": "ISRG Root X1",
                    "69729b8e15a86efc177a57afb7171dfc64add28c2fca8cf1507e34453ccb1470": "ISRG Root X2",
                    "e14ffcad5b0025731006caa43a121a22d8e9700f4fb9cf852f02a708aa5d5666": "ISRG Root YE",
                    "e57b7e6f150c419102e8d5c055729ff967b9d1a829bf00cec89ca604ebf4a86f": "ISRG Root YR",
                    "d947432abde7b7fa90fc2e6b59101b1280e0e1c7e4e40fa3c6887fff57a7f4cf": "GTS Root R1",
                    "349dfa4058c5e263123b398ae795573c4e1313c83fe68f93556cd5e8031b3c7d": "GTS Root R4"}
EXTRA_ROOTS = """
-----BEGIN CERTIFICATE-----
MIIFazCCA1OgAwIBAgIRAIIQz7DSQONZRGPgu2OCiwAwDQYJKoZIhvcNAQELBQAw
TzELMAkGA1UEBhMCVVMxKTAnBgNVBAoTIEludGVybmV0IFNlY3VyaXR5IFJlc2Vh
cmNoIEdyb3VwMRUwEwYDVQQDEwxJU1JHIFJvb3QgWDEwHhcNMTUwNjA0MTEwNDM4
WhcNMzUwNjA0MTEwNDM4WjBPMQswCQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJu
ZXQgU2VjdXJpdHkgUmVzZWFyY2ggR3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBY
MTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAK3oJHP0FDfzm54rVygc
h77ct984kIxuPOZXoHj3dcKi/vVqbvYATyjb3miGbESTtrFj/RQSa78f0uoxmyF+
0TM8ukj13Xnfs7j/EvEhmkvBioZxaUpmZmyPfjxwv60pIgbz5MDmgK7iS4+3mX6U
A5/TR5d8mUgjU+g4rk8Kb4Mu0UlXjIB0ttov0DiNewNwIRt18jA8+o+u3dpjq+sW
T8KOEUt+zwvo/7V3LvSye0rgTBIlDHCNAymg4VMk7BPZ7hm/ELNKjD+Jo2FR3qyH
B5T0Y3HsLuJvW5iB4YlcNHlsdu87kGJ55tukmi8mxdAQ4Q7e2RCOFvu396j3x+UC
B5iPNgiV5+I3lg02dZ77DnKxHZu8A/lJBdiB3QW0KtZB6awBdpUKD9jf1b0SHzUv
KBds0pjBqAlkd25HN7rOrFleaJ1/ctaJxQZBKT5ZPt0m9STJEadao0xAH0ahmbWn
OlFuhjuefXKnEgV4We0+UXgVCwOPjdAvBbI+e0ocS3MFEvzG6uBQE3xDk3SzynTn
jh8BCNAw1FtxNrQHusEwMFxIt4I7mKZ9YIqioymCzLq9gwQbooMDQaHWBfEbwrbw
qHyGO0aoSCqI3Haadr8faqU9GY/rOPNk3sgrDQoo//fb4hVC1CLQJ13hef4Y53CI
rU7m2Ys6xt0nUW7/vGT1M0NPAgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNV
HRMBAf8EBTADAQH/MB0GA1UdDgQWBBR5tFnme7bl5AFzgAiIyBpY9umbbjANBgkq
hkiG9w0BAQsFAAOCAgEAVR9YqbyyqFDQDLHYGmkgJykIrGF1XIpu+ILlaS/V9lZL
ubhzEFnTIZd+50xx+7LSYK05qAvqFyFWhfFQDlnrzuBZ6brJFe+GnY+EgPbk6ZGQ
3BebYhtF8GaV0nxvwuo77x/Py9auJ/GpsMiu/X1+mvoiBOv/2X/qkSsisRcOj/KK
NFtY2PwByVS5uCbMiogziUwthDyC3+6WVwW6LLv3xLfHTjuCvjHIInNzktHCgKQ5
ORAzI4JMPJ+GslWYHb4phowim57iaztXOoJwTdwJx4nLCgdNbOhdjsnvzqvHu7Ur
TkXWStAmzOVyyghqpZXjFaH3pO3JLF+l+/+sKAIuvtd7u+Nxe5AW0wdeRlN8NwdC
jNPElpzVmbUq4JUagEiuTDkHzsxHpFKVK7q4+63SM1N95R1NbdWhscdCb+ZAJzVc
oyi3B43njTOQ5yOf+1CceWxG1bQVs5ZufpsMljq4Ui0/1lvh+wjChP4kqKOJ2qxq
4RgqsahDYVvTH9w7jXbyLeiNdd8XM2w9U/t7y0Ff/9yi0GE44Za4rF2LN9d11TPA
mRGunUHBcnWEvgJBQl9nJEiU0Zsnvgc/ubhPgXRR4Xq37Z0j4r7g1SgEEzwxA57d
emyPxgcYxn/eR44/KJ4EBs+lVDR3veyJm+kXQ99b21/+jh5Xos1AnX5iItreGCc=
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIICGzCCAaGgAwIBAgIQQdKd0XLq7qeAwSxs6S+HUjAKBggqhkjOPQQDAzBPMQsw
CQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJuZXQgU2VjdXJpdHkgUmVzZWFyY2gg
R3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBYMjAeFw0yMDA5MDQwMDAwMDBaFw00
MDA5MTcxNjAwMDBaME8xCzAJBgNVBAYTAlVTMSkwJwYDVQQKEyBJbnRlcm5ldCBT
ZWN1cml0eSBSZXNlYXJjaCBHcm91cDEVMBMGA1UEAxMMSVNSRyBSb290IFgyMHYw
EAYHKoZIzj0CAQYFK4EEACIDYgAEzZvVn4CDCuwJSvMWSj5cz3es3mcFDR0HttwW
+1qLFNvicWDEukWVEYmO6gbf9yoWHKS5xcUy4APgHoIYOIvXRdgKam7mAHf7AlF9
ItgKbppbd9/w+kHsOdx1ymgHDB/qo0IwQDAOBgNVHQ8BAf8EBAMCAQYwDwYDVR0T
AQH/BAUwAwEB/zAdBgNVHQ4EFgQUfEKWrt5LSDv6kviejM9ti6lyN5UwCgYIKoZI
zj0EAwMDaAAwZQIwe3lORlCEwkSHRhtFcP9Ymd70/aTSVaYgLXTWNLxBo1BfASdW
tL4ndQavEi51mI38AjEAi/V3bNTIZargCyzuFJ0nN6T5U6VR5CmD1/iQMVtCnwr1
/q4AaOeMSQ+2b1tbFfLn
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIB2TCCAWCgAwIBAgIRAKQCa6LvbHwg1AR+XmWmk4AwCgYIKoZIzj0EAwMwLjEL
MAkGA1UEBhMCVVMxDTALBgNVBAoTBElTUkcxEDAOBgNVBAMTB1Jvb3QgWUUwHhcN
MjUwOTAzMDAwMDAwWhcNNDUwOTAyMjM1OTU5WjAuMQswCQYDVQQGEwJVUzENMAsG
A1UEChMESVNSRzEQMA4GA1UEAxMHUm9vdCBZRTB2MBAGByqGSM49AgEGBSuBBAAi
A2IABDwS/6vhrcVqcbBo+wgdI3fwn9x7DNJJOY/lTOti0vkwuRN87RhEhTH17E7X
yFjWsPYhIPt/wzOqxTd2b+4ZJNy9ID04YywF9U5zasDVyGSNErVNtz8uSGh5izW8
7j77GaNCMEAwDgYDVR0PAQH/BAQDAgEGMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0O
BBYEFKPIJlqOoUzQNWP8myPIOq5W809WMAoGCCqGSM49BAMDA2cAMGQCMHhMr8N9
LdL1VQKs9BdV81r76eXRB6mtjuNjzk6/lBsPNToWLTDzGYgtQKO1jl63uAIwGV7m
onyF377c+MM1oqVNs17sgu7F9YKZwgLmVbeOMDbKAXHtKMDLbiGllCcs8f47
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIFKTCCAxGgAwIBAgIRAOxGNJNgz0sP+KmC2Tqpyj0wDQYJKoZIhvcNAQELBQAw
LjELMAkGA1UEBhMCVVMxDTALBgNVBAoTBElTUkcxEDAOBgNVBAMTB1Jvb3QgWVIw
HhcNMjUwOTAzMDAwMDAwWhcNNDUwOTAyMjM1OTU5WjAuMQswCQYDVQQGEwJVUzEN
MAsGA1UEChMESVNSRzEQMA4GA1UEAxMHUm9vdCBZUjCCAiIwDQYJKoZIhvcNAQEB
BQADggIPADCCAgoCggIBANvGJnN78CTJdWL3+eGfsLN5TrNBJs+VH9hRXqRbwxu9
sGNiB0BD1fcOxbSUQCJIM1xE13Db+5Cw1w0s0EBYsvuIP/6joF0w8cuImbgR1OGg
YbSQ4OpzI+DG8SGuTlcE873OCS+kh3srlo6vl43M5OJg4Aeo1sfHp6kTJDoIiFBN
JAY+OKfX/FUvYKuhjT+no49lmqmupSBI5PkBQiqrEGtWU5uxU/cQWHGu8jSjFBzn
ZqvbNPLMXMLFxCb3WTfrJBXXjqvWG+v4bjzxjjeAtOlU7qarRDvNOyAuQYLln904
M+faKx8hnLCpJ15ZqaEgcNlY+9MMWcC5yvL2A2j3l9+2buggZX+dOE91zYmIdawT
vSZuVvlbRrAlLxIB6pwMBjneXCjYQ8+3BCCjssbSNpZU3hTcBDdhfAlEDlYr6pEa
tnMdmDT5BqnKC92bd0EhM1fbLHioLccLCuievT8ZkPhZrq7Mii7gNXAcUEAR8+lz
Yal+9zTg7C5DALyVOeG/CqfRAMn1KSHCR0NSA6P8tn/mGRlnCct5rtVCLnVySVpU
6H1qGg3DgTOuskf8eahTMiYbI5ezPJmO5ertalskQ1utp74+eDy92PI4ftHKTbq9
IWhH4YZKh3WnJEIt+oQvlYZbY8tpEroKrFB6PFGzrJIDRyts4HqvuH52RFj2zv/B
AgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNVHRMBAf8EBTADAQH/MB0GA1Ud
DgQWBBTe51tg0CJtQCh9Pw0B/qS1UrRRlDANBgkqhkiG9w0BAQsFAAOCAgEAWHnf
713Bdkq7t5yN2dNIgQakUb94X9WuyhMEHHkgx4oDpSUlnG0w4g94MoqaEUE31ZjR
LU7L5LD1g9ujFHTQu8AD215AHMVQFbm6j8hQxdXHAzDajFNQnOlDJrLjzIx176oy
AjvUtejZx2NNmdb5fd0WGVGsCdoAJ3N8ozo7ajE8t6vfxStZb4BQ9WYJGHUDrv2N
i5tJF6CNiPnlzs3BUfECRbE4JSk+jvy8+VoGiFE8qsH/j78x2fjgQhAQFV7P7Zxy
dBTZ1wEkNpZNW2qnaK1SKBLa+xf6E06YRIq5uaI+HWH8SY1y5VbRgzq40EKg3yxP
06fz+uYAUIFJoLNfhwRCc3Q6pQVuMX3yAjHAes4gk4moGcLQ5p7HAh39yeylZc1J
41sx/jKwLIkPE6Rr1Nf4pxdsxf9SA4yOEiAkDgq04DVxn8hgYFdUtBCuiuVC2heA
EiqVEa+8QZjuw8Gj0EbHXcRd1nInvGqRS1o9Is7YBdQN57X1AYveGBNNqjICSb7c
awuw1EawTDrs13VUlJVEsbQ0/O/1aaV73mCdOQ8azqL2KTv1Ewu1xbquE2S+kdQU
To9TUwat3wUA6cwXh1EfpS/3fJ0aGah5hdpRyoCLDlsSn8tkrjMfFFX0viC+GxHc
sI1ANRYvqSFC2X1VRZfDg+wD6E21BccmifG4yWc=
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIFVzCCAz+gAwIBAgINAgPlk28xsBNJiGuiFzANBgkqhkiG9w0BAQwFADBHMQsw
CQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEU
MBIGA1UEAxMLR1RTIFJvb3QgUjEwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAw
MDAwWjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZp
Y2VzIExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjEwggIiMA0GCSqGSIb3DQEBAQUA
A4ICDwAwggIKAoICAQC2EQKLHuOhd5s73L+UPreVp0A8of2C+X0yBoJx9vaMf/vo
27xqLpeXo4xL+Sv2sfnOhB2x+cWX3u+58qPpvBKJXqeqUqv4IyfLpLGcY9vXmX7w
Cl7raKb0xlpHDU0QM+NOsROjyBhsS+z8CZDfnWQpJSMHobTSPS5g4M/SCYe7zUjw
TcLCeoiKu7rPWRnWr4+wB7CeMfGCwcDfLqZtbBkOtdh+JhpFAz2weaSUKK0Pfybl
qAj+lug8aJRT7oM6iCsVlgmy4HqMLnXWnOunVmSPlk9orj2XwoSPwLxAwAtcvfaH
szVsrBhQf4TgTM2S0yDpM7xSma8ytSmzJSq0SPly4cpk9+aCEI3oncKKiPo4Zor8
Y/kB+Xj9e1x3+naH+uzfsQ55lVe0vSbv1gHR6xYKu44LtcXFilWr06zqkUspzBmk
MiVOKvFlRNACzqrOSbTqn3yDsEB750Orp2yjj32JgfpMpf/VjsPOS+C12LOORc92
wO1AK/1TD7Cn1TsNsYqiA94xrcx36m97PtbfkSIS5r762DL8EGMUUXLeXdYWk70p
aDPvOmbsB4om3xPXV2V4J95eSRQAogB/mqghtqmxlbCluQ0WEdrHbEg8QOB+DVrN
VjzRlwW5y0vtOUucxD/SVRNuJLDWcfr0wbrM7Rv1/oFB2ACYPTrIrnqYNxgFlQID
AQABo0IwQDAOBgNVHQ8BAf8EBAMCAYYwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4E
FgQU5K8rJnEaK0gnhS9SZizv8IkTcT4wDQYJKoZIhvcNAQEMBQADggIBAJ+qQibb
C5u+/x6Wki4+omVKapi6Ist9wTrYggoGxval3sBOh2Z5ofmmWJyq+bXmYOfg6LEe
QkEzCzc9zolwFcq1JKjPa7XSQCGYzyI0zzvFIoTgxQ6KfF2I5DUkzps+GlQebtuy
h6f88/qBVRRiClmpIgUxPoLW7ttXNLwzldMXG+gnoot7TiYaelpkttGsN/H9oPM4
7HLwEXWdyzRSjeZ2axfG34arJ45JK3VmgRAhpuo+9K4l/3wV3s6MJT/KYnAK9y8J
ZgfIPxz88NtFMN9iiMG1D53Dn0reWVlHxYciNuaCp+0KueIHoI17eko8cdLiA6Ef
MgfdG+RCzgwARWGAtQsgWSl4vflVy2PFPEz0tv/bal8xa5meLMFrUKTX5hgUvYU/
Z6tGn6D/Qqc6f1zLXbBwHSs09dR2CQzreExZBfMzQsNhFRAbd03OIozUhfJFfbdT
6u9AWpQKXCBfTkBdYiJ23//OYb2MI3jSNwLgjt7RETeJ9r/tSQdirpLsQBqvFAnZ
0E6yove+7u7Y/9waLd64NnHi/Hm3lCXRSHNboTXns5lndcEZOitHTtNCjv0xyBZm
2tIMPNuzjsmhDYAPexZ3FL//2wmUspO8IFgV6dtxQ/PeEMMA3KgqlbbC1j+Qa3bb
bP6MvPJwNQzcmRk13NfIRmPVNnGuV/u3gm3c
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIICCTCCAY6gAwIBAgINAgPlwGjvYxqccpBQUjAKBggqhkjOPQQDAzBHMQswCQYD
VQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEUMBIG
A1UEAxMLR1RTIFJvb3QgUjQwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAwMDAw
WjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2Vz
IExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjQwdjAQBgcqhkjOPQIBBgUrgQQAIgNi
AATzdHOnaItgrkO4NcWBMHtLSZ37wWHO5t5GvWvVYRg1rkDdc/eJkTBa6zzuhXyi
QHY7qca4R9gq55KRanPpsXI5nymfopjTX15YhmUPoYRlBtHci8nHc8iMai/lxKvR
HYqjQjBAMA4GA1UdDwEB/wQEAwIBhjAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQW
BBSATNbrdP9JNqPV2Py1PsVq8JQdjDAKBggqhkjOPQQDAwNpADBmAjEA6ED/g94D
9J+uHXqnLrmvT/aDHQ4thQEd0dlq7A/Cr8deVl5c1RxYIigL9zC2L7F8AjEA8GE8
p/SgguMh1YQdc4acLa/KNJvxn7kjNuK8YAOdgLOaVsjh4rsUecrNIdSUtUlD
-----END CERTIFICATE-----
"""
_https = None           # the certificate checking set up by https_context()
_way = "proxy"          # the way that reached ArenaSweats last: "proxy" (Windows' setting, when there is one) or "direct"
early_notes = []        # what happened before the log file was opened; written to it once it is


def https_context():
    """Certificate checking for ArenaSweats, used for every request to it: EXTRA_ROOTS plus Windows' own roots.
    The certificate and the name in it are always checked. A Windows store that cannot be read, or holds
    expired or odd certificates, at worst adds nothing; it can never switch the checking off."""
    global _https
    if _https is None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)      # requires a valid certificate for the right name
        try:
            context.load_verify_locations(cadata=EXTRA_ROOTS)
        except (ssl.SSLError, ValueError) as error:
            log.warning("could not add the carried root certificates: %s", error)
        try:
            # A bad certificate in Windows' store goes to the log, not the screen.
            with warnings.catch_warnings(record=True) as odd:
                warnings.simplefilter("always")
                context.load_default_certs()                    # Windows' roots (elsewhere, the system's)
            for warning in odd:
                log.info("Windows certificates: %s", warning.message)
        except (OSError, ssl.SSLError, ValueError) as error:
            log.warning("could not read Windows' root certificates; using only the carried ones: %s", error)
        _https = context
    return _https


def system_proxy(url):
    """The proxy that Windows' internet settings (or an HTTPS_PROXY variable) send `url` through, or None.
    An automatic proxy script (PAC) is not followed; network_setup() notes one in the log."""
    parts = urllib.parse.urlsplit(url)
    if parts.hostname in ("127.0.0.1", "localhost"):
        return None
    try:
        proxy = urllib.request.getproxies().get(parts.scheme)
        return proxy if proxy and not urllib.request.proxy_bypass(parts.hostname or "") else None
    except (OSError, ValueError):
        return None


def shown(proxy):
    """A proxy's address without its scheme or any user name and password, for the screen and the log."""
    return re.sub(r"^[A-Za-z0-9+.-]+://", "", proxy or "").rsplit("@", 1)[-1].rstrip("/")


def error_reason(error):
    """The error underneath urllib's wrapper."""
    reason = getattr(error, "reason", None) if isinstance(error, urllib.error.URLError) else None
    return reason if isinstance(reason, BaseException) else error


def error_detail(error):
    """All an error says about a failed request, for the log."""
    reason = error_reason(error)
    text = "%s: %s" % (type(reason).__name__, reason)
    if isinstance(reason, ssl.SSLCertVerificationError):
        text += " (verify code %s: %s)" % (reason.verify_code, reason.verify_message)
    return text


def connection_problem(error):
    """What went wrong with a request that got no answer, in a few words: (English, Simplified Chinese)."""
    reason = error_reason(error)
    if isinstance(reason, ssl.SSLCertVerificationError):
        if reason.verify_code in (9, 10):           # "not valid yet" or "expired": usually the PC's clock
            return "certificate not valid, check this PC's date and time", "证书无效，请检查电脑的日期和时间"
        return "certificate check failed", "证书验证失败"
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return "timed out", "连接超时"
    if isinstance(reason, socket.gaierror):
        return "name lookup (DNS) failed", "域名解析（DNS）失败"
    if isinstance(reason, ssl.SSLError):
        return "secure connection (TLS) failed", "安全连接（TLS）失败"
    if isinstance(reason, ConnectionRefusedError):
        return "connection refused", "连接被拒绝"
    if isinstance(reason, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
        return "connection cut off", "连接被中断"
    if str(reason).startswith("Tunnel connection failed"):
        return "the proxy would not connect", "代理拒绝连接"
    if isinstance(reason, OSError) and reason.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH, 10051, 10065):
        return "no network", "网络不通"
    return "network error", "网络错误"


def why_unreachable(status, tries=()):
    """Why ArenaSweats could not be used, in a few words: (English, Simplified Chinese).
    `tries` is what NoAnswer holds, when there was no answer (status 0)."""
    if status == 429:
        return "ArenaSweats is busy, status 429", "ArenaSweats 繁忙，状态码 429"
    if status >= 500:
        return "ArenaSweats server error, status %d" % status, "ArenaSweats 服务器出错，状态码 %d" % status
    if status:
        return "ArenaSweats answered with status %d" % status, "ArenaSweats 返回状态码 %d" % status
    proxied = any(way != "direct" for way, _, _ in tries)
    english, chinese = [], []
    for way, error, _ in tries:
        en, zh = connection_problem(error)
        if proxied:         # say which way had which problem
            en, zh = "%s: %s" % (way, en), "%s：%s" % ("直连" if way == "direct" else way.replace("proxy", "代理", 1), zh)
        if en not in english:
            english.append(en)
            chinese.append(zh)
    return "; ".join(english) or "no connection", "；".join(chinese) or "无法连接"


class NoAnswer(OSError):
    """No way of reaching ArenaSweats got an answer. `tries` holds (way, error, seconds) for each way tried."""

    def __init__(self, tries):
        super().__init__("; ".join("%s: %s after %.1fs" % (way, error_detail(error), seconds)
                                   for way, error, seconds in tries))
        self.tries = tries


def request_url(url, data=None, headers=None, method=None, timeout=30, limit=65536):
    """Send one request to ArenaSweats. Returns (status, up to `limit` bytes of the body, headers).
    It goes the way Windows' internet settings say: through their proxy when one is set. When that
    gets no answer it tries directly, and whichever way answered goes first from then on, so a
    proxy that is switched off or broken does not cut the collector off. Never follows a redirect.
    Raises NoAnswer when no way got an answer."""
    global _way
    proxy = system_proxy(url)
    ways = ["proxy", "direct"] if proxy else ["direct"]
    if _way == "direct":
        ways.reverse()
    tries = []
    for way in ways:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({urllib.parse.urlsplit(url).scheme: proxy} if way == "proxy" else {}),
            urllib.request.HTTPSHandler(context=https_context()), NoRedirect())
        request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
        started = time.monotonic()
        try:
            try:
                with opener.open(request, timeout=timeout) as response:
                    answer = response.status, response.read(limit), response.headers
            except urllib.error.HTTPError as error:         # an answer too, just not a happy one
                answer = error.code, error.read(limit), error.headers
        except (OSError, http.client.HTTPException) as error:
            tries.append(("proxy " + shown(proxy) if way == "proxy" else "direct", error, time.monotonic() - started))
            continue
        if tries:
            log.info("ArenaSweats answered %s after: %s", "directly" if way == "direct" else "through the proxy",
                     NoAnswer(tries))
        _way = way if proxy else _way
        return answer
    raise NoAnswer(tries)


def network_setup(url):
    """One line for the log on what reaching `url` depends on: the TLS library, the roots Windows holds, the proxy."""
    parts = [ssl.OPENSSL_VERSION]
    if hasattr(ssl, "enum_certificates"):       # Windows
        try:
            held = {hashlib.sha256(cert).hexdigest() for store in ("ROOT", "CA")
                    for cert, encoding, _ in ssl.enum_certificates(store) if encoding == "x509_asn"}
            parts.append("Windows holds %d certificates%s" % (len(held), "".join(
                ", %s: %s" % (name, "yes" if digest in held else "no") for digest, name in EXTRA_ROOT_NAMES.items())))
        except (OSError, ValueError) as error:
            parts.append("Windows certificates not readable: %s" % error)
    parts.append("proxy: %s" % (shown(system_proxy(url)) or "none"))
    try:
        import winreg
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Internet Settings") as key:
            script = registry_text(key, "AutoConfigURL")
        if script:
            parts.append("automatic proxy script (not followed): %.200s" % script)
    except (ImportError, OSError):
        pass
    return "; ".join(parts)


# ---------------------------------------------------------------------------
# The upload address
# ---------------------------------------------------------------------------
class Server:
    """ArenaSweats' upload address. Match records and the upload key are all it is sent."""

    def __init__(self, url, key):
        self.url = url.rstrip("/")
        local_test = re.match(r"http://(127\.0\.0\.1|localhost)(:\d+)?(/|$)", self.url)
        if not (self.url.startswith("https://") or local_test):
            raise Fatal("The upload address must start with https://")
        self.key = key or None      # None until this install has signed up (Collector.sign_up)
        self.state = "starting"     # what this collector is doing, sent with every request (see Collector.heartbeat)
        self.detail = ""            # ... and when it is not collecting why: a short fixed code, never a path or name
        self.told = None            # the (state, detail) last sent to ArenaSweats (answered or not: no retry)
        self.problem = []           # after a call that got no answer: what went wrong (NoAnswer.tries)
        log.info("network: %s", network_setup(self.url))
        self.fast = False           # the user turned fast mode on: "_fast" is added to the state sent
        self.pace = None            # numbers about this collector's own pace (Collector.pace_report): the next
                                    # request takes them along. When it gets no answer, they go along once more,
        self.hold_pace = False      # after a request without them has been answered, so they can never be what
        self.pace_again = False     # keeps the requests from getting through

    def call(self, method, path, payload=None, timeout=30):
        """Returns (status, parsed JSON or None, seconds the server asked us to wait).
        Status 0 = unreachable; `problem` then says why."""
        headers = {"Accept": "application/json", "User-Agent": "arenasweats-collector/" + VERSION,
                   "X-Collector-State": self.state + ("_fast" if self.fast else ""), "X-Collector-Detail": self.detail}
        self.told = (self.state, self.detail)
        pace = None
        if not self.hold_pace:
            pace, self.pace = self.pace, None
        if self.key:
            headers["Authorization"] = "Bearer " + self.key
            if pace:
                headers["X-Collector-Pace"] = pace
        body = None
        if payload is not None:
            body = gzip.compress(json.dumps(payload, separators=(",", ":")).encode())
            headers.update({"Content-Type": "application/json", "Content-Encoding": "gzip"})
        try:
            status, raw, answer_headers = request_url(self.url + path, body, headers, method, timeout=timeout)
        except NoAnswer as error:
            self.problem, self.hold_pace = error.tries, True
            if pace:
                self.pace = self.pace or (None if self.pace_again else pace)
                self.pace_again = not self.pace_again
            log.warning("%s %s got no answer: %s", method, path, error)
            return 0, None, 0
        self.problem, self.hold_pace = [], False
        if pace:
            self.pace_again = False
        retry = answer_headers.get("Retry-After")
        wait = int(retry) if retry and re.fullmatch(r"[0-9]{1,5}", retry) else 0
        return status, parse_json(raw), min(3600, wait)


# ---------------------------------------------------------------------------
# Why it is not collecting, as short fixed codes for ArenaSweats (X-Collector-Detail). Only these words and numbers
# are sent: never a path, a name or an error message.
# ---------------------------------------------------------------------------
def failure_code(error):
    """A try at reaching the client that failed: refused (nothing listens on its port, as with a lockfile left
    over from an earlier start), reset, tls, denied (Windows would not let the file be read), gone, a lockfile
    that cannot give a port and password (empty: the Tencent client's; riotclient: the Riot Client's; badfile:
    another shape), or oserror / failed."""
    if isinstance(error, BadLockfile):
        return error.code
    cause = error.__context__ if isinstance(error, ClientGone) else error      # ClientGone keeps only the text
    cause = error_reason(cause) if isinstance(cause, urllib.error.URLError) else cause
    for kind, code in ((ConnectionRefusedError, "refused"), (ConnectionResetError, "reset"), (ssl.SSLError, "tls"),
                       (PermissionError, "denied"), (FileNotFoundError, "gone"), (ValueError, "badfile"),
                       (OSError, "oserror")):
        if isinstance(cause, kind):
            return code
    return "failed"


def phase_code(status, phase):
    """Why collection is paused: the client's state, such as phase_inprogress or phase_endofgame, or, when asking
    for it failed, its status, such as phase_status_404 (0: no answer)."""
    if status != 200:
        return "phase_status_%d" % status
    if not isinstance(phase, str):
        return "phase_odd"
    return "phase_" + (re.sub(r"[^a-z]", "", phase.lower())[:24] or "blank")


def pause_message(status, phase):
    """Why collection is paused and when it starts again by itself, for the window (see PAUSE_STATES)."""
    if status != 200:
        why = ("the League client does not say whether you are playing (status %s)" % status,
               "英雄联盟客户端没有说明你是否在游戏中（状态码 %s）" % status, "no answer")
    else:
        why = PAUSE_STATES.get(phase) if isinstance(phase, str) else None
        why = why or ("the League client may be busy with a game (its state: %.40s)" % (phase,),
                      "英雄联盟客户端可能正在处理对局（状态：%.40s）" % (phase,), "back")
    ends = PAUSE_ENDS[why[2]]
    return both("Paused: %s. You can leave the collector open. It starts again by itself %s." % (why[0], ends[0]),
                "已暂停：%s。采集器可以一直开着：%s稍等片刻就会自动继续采集。" % (why[1], ends[1]))


REMIND_SECONDS = 600    # a line that says nothing new (the counts, "nothing to read", why lists stopped) at most this often


def memory_message(code, watch):
    """Why match lists stopped, and what starts them again, for the window (see MemoryLimit)."""
    if code == "league_memory":
        size = watch.memory[1] / 1024
        return both("League is using about %.1f GB of memory, so the collector has stopped reading match lists. It keeps "
                    "collecting the matches that are waiting. Restart League when it suits you: match lists then start "
                    "again by themselves." % size,
                    "英雄联盟客户端已占用约 %.1f GB 内存，所以采集器已停止读取对局列表，但会继续采集等待中的对局。"
                    "请在方便的时候重启英雄联盟客户端，之后采集器会自动恢复读取对局列表。" % size)
    left = watch.pc[3] / 2 ** 30
    return both("This PC has only about %.1f GB of memory left (page file included), so the collector has stopped reading "
                "match lists. It keeps collecting the matches that are waiting. Please close programs you don't need, or "
                "restart League if it is using a lot of memory. Match lists start again by themselves once there is "
                "enough." % left,
                "这台电脑只剩约 %.1f GB 内存（含虚拟内存），所以采集器已停止读取对局列表，但会继续采集等待中的对局。"
                "请关闭不需要的程序；如果英雄联盟客户端占用内存较多，也可以重启它。内存足够后，采集器会自动恢复读取对局列表。"
                % left)


def error_code(error):
    """An unexpected error: its kind, the collector's function it happened in, after the one that called it, and the
    line there, such as error.keyerror.step.work_round.2431, so that it can be found and fixed."""
    here = [frame for frame in traceback.extract_tb(error.__traceback__)
            if os.path.basename(frame.filename) == os.path.basename(__file__)]
    code = ".".join(["error", type(error).__name__] + [frame.name for frame in here[-2:]]).lower()
    line = ".%d" % here[-1].lineno if here else ""
    return re.sub(r"[^a-z0-9_.]", "", code)[:64 - len(line)] + line


# ---------------------------------------------------------------------------
# The collector
# ---------------------------------------------------------------------------
class Collector:
    # The pace is kept with perf_counter: on Windows, Python 3.12's monotonic moves in steps of 15.6 ms, so a gap of
    # 0.2 s kept with it could really be 0.1875 s.
    def __init__(self, opts, data_dir, server=None, sleep=time.sleep, now=time.perf_counter, wall=time.time):
        self.opts, self.data_dir, self.server = opts, data_dir, server
        self._sleep, self.now, self.wall = sleep, now, wall     # replaceable so tests need not wait
        self.test_run = server is None
        self.deadline = now() + opts.minutes * 60 if opts.minutes else None
        self.lcu = self.store = self.me = None
        self.checked_me = False
        self.season_start = opts.since     # ms; nothing older is read
        self.platform = None               # which server this account is on, learned from a match list
        self.reports, self.last_work, self.work_failures = [], float("-inf"), 0    # dealings with the upload server
        self.introduced = False
        self.next_ask = 0.0                # earliest time of the next request for work (later after a failed one)
        self.todo = deque()                # what ArenaSweats handed out and has still to be asked of the client
        self.flights, self.flying, self.flown = Flights(), {}, 0    # requests on their way: number -> what it reads
        self.asking = self.sending = None  # a request for work / an upload on its way: (reports | rows sent, when)
        self.flight = 1                    # fast mode: how many requests may be on their way at once right now,
        self.policy_flight = FAST_MAX_FLIGHT    # and ArenaSweats' ceiling for that (policy "fast_flight")
        self.clean = 0                     # good answers in a row that the next request was waiting for
        self.flight_hold, self.rise_at = FLIGHT_HOLD, float("-inf")    # after trouble: no more at once before rise_at
        self.eased_at = float("-inf")      # when trouble last took one away
        self.failed_at = float("-inf")     # when a match-history request last failed
        self.landings, self.failed_landing = 0, float("-inf")      # requests answered; which of them failed last
        kinds = ("list", "match")          # answer times of the last requests of each kind (a match: seconds; a list:
        self.alone = {kind: deque(maxlen=FLIGHT_WINDOW) for kind in kinds}      # seconds for each match listed) sent
        self.shared = {kind: deque(maxlen=FLIGHT_WINDOW) for kind in kinds}     # alone / with others on their way
        self.took = 0.0                    # seconds the client took to answer the last match-history request
        self.pace, self.pace_at = Counter(), now()                              # for pace_report:
        self.pace_times = {"match": [], "call": [], "direct": []}               # answer times (s)
        self.pace_lists = {}               # ... and per size of list asked for: [answer times, matches listed, saved copies]
        self.client_gave = Counter()       # ... and what the client in use gave since we connected to it: "lists" it
                                           # fetched afresh, the matches "listed" in them, how many of those were "new"
        self.client_matches = DifferentMatches()    # (no list of it had given them since then), "matches" in full
        self.cpu_at = time.process_time()  # ... and the processor time this program had used then
        self.waiting_since = None          # when a wait that counts as paused began, or was last counted (not_collecting)
        self.no_memory = False             # a report says there was no memory for the list of programs: still to be said
        self.next_allowed = 0.0            # earliest time of the next match-history request
        self.failures = 0                  # match-history requests that failed in a row
        self.busy_at = float("-inf")       # last time the client was seen busy
        self.paused = False
        self.enabled, self.policy_delay, self.message, self.policy_at = True, 0.0, "", now()
        self.fast = bool(getattr(opts, "fast", False))     # the user turned fast mode on (beta)
        self.fast_allowed = True           # ArenaSweats can switch fast mode off for everyone (policy "fast")
        self.policy_fast_delay = 0.0       # ... or make fast mode keep a longer gap (policy "fast_delay")
        self.fast_rest_until = float("-inf")    # the normal pace until then, after the client pushed back
        # Fast mode's test of the game's match-history server (see Probe and maybe_probe)
        self.probe_allowed = True          # ArenaSweats can switch it off (policy "direct": on unless it says false)
        self.probe_thread = None           # the test that runs, or ran last
        self.probe_at = float("-inf")      # when it started
        self.probe_player = None           # a player ArenaSweats handed this collector to list (the test reads a page)
        self.probe_result = None           # a test's result, still to be sent to ArenaSweats
        self.probe_sending = False         # ... and on its way there
        # Fast mode's match lists from the game's match-history server (see DirectRead and direct_on)
        self.direct_read = None            # the list being read there (one at a time)
        self.direct_next = float("-inf")   # the earliest start of the next one
        self.direct_failures = 0           # reads that failed in a row
        self.direct_rest_until = float("-inf")     # the normal pace, through the client, until then (see DIRECT_REST)
        self.direct_said = False           # it has said that lists come from there (once a run)
        self.sgp = None                    # that server, for the client in use (see direct_sgp)
        self.connected_at = now()          # when it connected to the client in use
        if server:
            server.fast = self.fast
        self.batch, self.next_upload, self.last_upload, self.upload_failures = UPLOAD_BATCH, 0.0, float("-inf"), 0
        self.stats, self.modes = Counter(), Counter()
        self.wrong_records, self.failed_fetches, self.rests = Counter(), Counter(), Counter()   # per match id
        self.rest_until = {}               # match id -> when a match that keeps failing may be tried again
        self.owed = {}                     # match id -> list entry, for matches still to be fetched after a failure
        self.last_said, self.last_status, self.described = None, now(), False
        self.said_at, self.last_counts = {}, None      # when each line was said last (see remind); the counts last said
        self.said_working = False          # it has said that it works, which it does once a run (see gate)
        self.limit, self.limits_met = MemoryLimit(now), set()      # (the limits that stopped lists since the last report)
        self.watch = ClientWatch(now, wall, lambda: self.client_gave, self.limit.looked)     # the client's programs,
        self.last_lcu = None               # for the log, pace_report and the limit; and the client used last
        self.idle_at = float("-inf")       # last time the client was seen idle
        self.ended = False                 # why it stops has been told to ArenaSweats (tell_end)
        self.retries = 0                   # how often it has started over after an unexpected error (see RETRY_WAITS)
        self.elevated = is_elevated()      # this copy runs as administrator (None: not Windows)
        self.found_code = ""               # which step of the search found the client in use (report_found)
        # Administrator rights (asked at start, see main), for the reason codes: this copy runs as administrator;
        # or asked and answered no (or nothing), or --no-admin; or answered yes and Windows did not start it so.
        start = "no" if getattr(opts, "no_admin", False) else getattr(opts, "admin_start", None)
        self.admin_code = "admin" if self.elevated else "admin_" + start if start else ""
        self.set_state("starting", self.admin_code)

    # -- small helpers -------------------------------------------------------
    @property
    def fast_on(self):
        """Fast mode sets the pace now: the user turned it on, ArenaSweats allows it, the client has not
        pushed back lately, and the game's match-history server is not resting after trouble (see
        DIRECT_REST): at the fast pace through the client, League's memory would grow."""
        return (self.fast and self.fast_allowed and self.now() >= self.fast_rest_until
                and self.now() >= self.direct_rest_until)

    @property
    def direct_on(self):
        """Match lists and matches come from the game's own match-history server (see DirectRead and sgp_match), at
        either pace (from 0.3.17; before, in fast mode only): ArenaSweats allows it (policy "direct"), it knows that
        server's host for this server (see sgp_place), and it is not resting after trouble there (see DIRECT_REST).
        Only with ArenaSweats, not in a test run."""
        return (self.probe_allowed and self.server is not None and self.platform is not None
                and self.now() >= self.direct_rest_until
                and sgp_place(self.platform, getattr(self.opts, "sgp_test_host", None)) is not None)

    @property
    def lists_stopped(self):
        """The limits that stop match lists for want of memory (see MemoryLimit), unless they come from the game's
        match-history server, which takes none of League's."""
        return set() if self.direct_on else self.limit.stopped

    @property
    def floor(self):
        """The shortest gap there may be between two match-history requests: MIN_DELAY, or in fast mode
        FAST_MIN_DELAY, or the longer one ArenaSweats asks fast mode for."""
        return max(FAST_MIN_DELAY, self.policy_fast_delay) if self.fast_on else MIN_DELAY

    @property
    def delay(self):
        """Seconds between match-history requests. The server can raise it and fast mode divides it by
        FAST_FACTOR, but nothing can lower it below the floor."""
        delay = max(MIN_DELAY, self.opts.delay, self.policy_delay)
        return max(self.floor, delay / FAST_FACTOR) if self.fast_on else delay

    def gap(self):
        """The wait before the next match-history request, a little different every time."""
        return max(self.floor, self.delay * random.uniform(0.8, 1.2))

    @property
    def flight_limit(self):
        """How many match-history requests may be on their way at once: one, or in fast mode as many as
        the client has taken well so far, never more than FAST_MAX_FLIGHT or than ArenaSweats allows."""
        return max(1, min(self.flight, FAST_MAX_FLIGHT, self.policy_flight)) if self.fast_on else 1

    def say(self, text, once=False):
        if once and text == self.last_said:
            return
        self.last_said = text
        log.info("%s", text)
        print(time.strftime("%H:%M:%S ") + text, flush=True)

    def remind(self, key, text):
        """Say text() (a line about `key`), but not again within REMIND_SECONDS of saying anything about it, whatever
        was said in between."""
        if self.now() - self.said_at.get(key, float("-inf")) >= REMIND_SECONDS:
            self.said_at[key] = self.now()
            self.say(text())

    def sleep(self, seconds):
        end = self.now() + seconds
        while True:
            if self.deadline is not None and self.now() >= self.deadline:
                raise Done()
            self.watch.tick(self.doing)
            left = end - self.now()
            if left <= 0:
                return
            self._sleep(min(left, 1.0))

    def doing(self):
        """What the collector is doing, in one line for the log (said when the client closes)."""
        parts = ["paused" if self.paused else "collecting" if self.lcu else "not connected"]
        lcu = self.lcu or self.last_lcu
        if lcu is not None and lcu.last:
            path, when, status = lcu.last
            parts.append("last request to the client %.0fs before: %s -> %s"
                         % (time.monotonic() - when, short_path(path), "no answer" if status is None else status))
            parts.append("%d requests to the client in %s on that connection"
                         % (lcu.sent, duration(time.monotonic() - lcu.opened)))
        if self.last_said:
            parts.append("last message: %s" % self.last_said)
        return "; ".join(parts)

    @contextlib.contextmanager
    def not_collecting(self):
        """Around a wait that may last a while: pace_report counts it as paused, also when the client closes in it. (A
        report made in the middle of it counts the wait up to then.)"""
        self.waiting_since = self.now()
        try:
            yield
        finally:
            self.count_wait()
            self.waiting_since = None

    def count_wait(self):
        """Count the wait that is on, if any, as paused up to now (see not_collecting)."""
        if self.waiting_since is not None:
            waited, self.waiting_since = self.now() - self.waiting_since, self.now()
            if waited >= 1:
                self.pace["paused"] += waited

    # -- main loop -----------------------------------------------------------
    def run(self):
        if self.server and not self.server.key:
            try:
                self.sign_up()
            except Done:
                self.say("Time limit reached.")
                return
        if self.server:
            self.refresh_policy(first=True)     # a wrong key stops here, before anything is read
        try:
            while True:
                code = None
                try:
                    self.turn()
                except (Done, Fatal):
                    raise
                except Exception as error:
                    if self.test_run or self.retries == len(RETRY_WAITS):    # (a test run's file says what happened)
                        raise
                    log.exception("unexpected error")
                    code = error_code(error)
                if code:        # not in the except block: until that ends, the error keeps all it was working on in memory
                    self.start_over(code)
        except Done:
            self.say("Time limit reached.")
        except Fatal:
            raise
        except Exception as error:
            log.exception("unexpected error")       # logged here so a test run's report includes it
            self.tell_end("error", error_code(error))
            raise Fatal(both("Unexpected error. Details are in collector.log in the data folder.",
                             "发生意外错误。详细信息在 data 文件夹里的 collector.log 中。", 0)) from error
        finally:
            self.finish()

    def turn(self):
        """Connect to the client when it is not connected, and do one round of work."""
        try:
            if self.lcu is None:
                with self.not_collecting():
                    self.connect()
            self.step()
        except ClientGone as error:
            log.warning("client gone: %s. Collector: %s", error, self.doing())
            self.last_lcu, self.lcu = self.lcu, None
            self.watch.look(self.doing)     # which of the client's programs are still running
            self.tell_endings()
            self.say(both("The League client closed. Waiting for it to open again.",
                          "英雄联盟客户端已关闭，等待它重新打开。"))
            with self.not_collecting():
                self.sleep(10)

    def start_over(self, code):
        """After an unexpected error (its error_code): tell ArenaSweats, wait, and start over in this same program from
        finding the client, at most len(RETRY_WAITS) times a run. A PC that is out of memory may still be then, and
        going on can use up more (see try_process_table); this limit is also the limit to that."""
        wait = RETRY_WAITS[self.retries]
        self.retries += 1
        # Answers still on their way are not looked at. What was being sent to ArenaSweats is still held, and is sent
        # again; what it handed out is left to other collectors.
        self.flights, self.asking, self.sending, self.probe_sending = Flights(), None, None, False
        self.flying.clear()
        self.todo.clear()
        self.last_lcu, self.lcu = self.lcu or self.last_lcu, None
        self.say(both("Unexpected error. Details are in collector.log in the data folder. Starting over in %d min "
                      "(%d of %d times)." % (wait // 60, self.retries, len(RETRY_WAITS)),
                      "发生意外错误，详细信息在 data 文件夹里的 collector.log 中。%d 分钟后重新开始（第 %d 次，最多 %d 次）。"
                      % (wait // 60, self.retries, len(RETRY_WAITS))))
        self.tell("retrying", code)
        with self.not_collecting():
            self.sleep(wait)

    def connect(self):
        """Wait for a running, logged-in League client."""
        while True:
            paths, running, hidden = lockfile_paths(self.opts.league_dir)
            by_lockfile, by_command_line = [], None
            for path in paths:
                by_lockfile.append(self.try_client(path, lambda path=path: read_lockfile(path)))
                if by_lockfile[-1] == "connected":
                    self.report_found(found_by.get(path, "typed"))
                    return
            answered = any(result.startswith("login") for result in by_lockfile)
            if running and not answered:
                by_command_line = []
                for login in command_line_logins():         # (port, password, protocol)
                    by_command_line.append(self.try_client("the client's command line", lambda login=login: Lcu(*login)))
                    if by_command_line[-1] == "connected":
                        self.report_found("cmdline")
                        return
                answered = any(result.startswith("login") for result in by_command_line)
            # Why, for ArenaSweats: whether Windows lists the client's programs and says where they are, a program
            # that starts the client (WeGame, TCLS, Riot Client), and what the first lockfile and command line gave.
            state = "client_unreachable" if running else "waiting_for_client"
            if running:
                steps = ["path_hidden" if hidden else "path_seen"]
            else:
                steps = ["no_client"]
                if any(word in name.lower() for name in related_running for word in LAUNCHER_WORDS):
                    steps.append("launcher")
            if running or by_lockfile:
                steps.append("lock_" + (by_lockfile[0] if by_lockfile else "none"))
            if by_command_line is not None:
                steps.append("cmd_" + (by_command_line[0] if by_command_line else "none"))
            if answered:
                self.say(both("Found the League client. Waiting for you to log in.",
                              "已找到英雄联盟客户端，等待你登录。"), once=True)
            elif running:
                # Windows keeps a normal program away from a client that runs as administrator: it will not say
                # where the client is, or (the Tencent client, whose lockfile is empty) how to log in to it.
                tencent_lockfile = any(code in ("empty", "badfile") for code in by_lockfile)
                needs_admin = hidden or (tencent_lockfile and not by_command_line)
                if not needs_admin or self.elevated:
                    self.say(both("The League client is open, but the collector cannot reach it yet. It keeps trying.",
                                  "英雄联盟客户端已打开，但采集器暂时连接不上它，正在继续尝试。"), once=True)
                else:                       # only the question at start can change this: say so, ask nothing here
                    self.say(both("Windows hides the League client from the collector, because League runs as "
                                  "administrator.\n         To collect: close this window, start the collector again "
                                  "and answer y to the administrator question.",
                                  "英雄联盟以管理员身份运行，所以 Windows 不让采集器看到它。\n         "
                                  "要开始采集：请关闭此窗口，重新启动采集器，在询问是否以管理员身份运行时回答 y。"), once=True)
            else:
                self.say(both("League is not open. Open League and log in: the collector starts by itself when "
                              "it sees League.",
                              "没有检测到英雄联盟客户端。请打开英雄联盟并登录，采集器检测到后会自动开始。"), once=True)
            self.heartbeat(state, ".".join(steps + ([self.admin_code] if self.admin_code else [])))
            self.sleep(10)

    def report_found(self, step):
        """Note which step of the search found the client in use, sent with the state while it collects (found_ and
        running, installer, usual, scan, cmdline or typed), so it is known what real installs need. No path."""
        self.found_code = "found_" + step
        self.set_state("collecting", self.found_code)

    def try_client(self, where, make):
        """Try one way of reaching the client. Returns "connected" (and in use), "login" and the status the
        client answered with when nobody is logged in yet (such as login404), forbidden (it answered 403), or why
        it could not be reached (see failure_code)."""
        try:
            lcu = make()
            status, me = lcu.get("/lol-summoner/v1/current-summoner")
        except (OSError, ValueError, ClientGone) as error:
            log.info("client via %s not usable: %s", where, error)
            return failure_code(error)
        puuid = me.get("puuid") if isinstance(me, dict) else None
        if status == 200 and isinstance(puuid, str) and PUUID_RE.fullmatch(puuid):
            self.use_client(lcu, puuid, where)
            return "connected"
        log.info("client via %s not ready: status %s, player id %s", where, status,
                 "missing" if not puuid else "in an unexpected format")
        if status == 403:           # not a client waiting for a login: something refuses this program (China's
            return "forbidden"      # anti-cheat may answer so to programs it does not know; unconfirmed)
        return "login%d" % status

    def use_client(self, lcu, puuid, path):
        last = self.last_lcu
        if last is None or (lcu.base, lcu.headers) != (last.base, last.headers):     # not the same client again
            self.client_gave = Counter()
            self.client_matches.clear()
        self.lcu, self.connected_at = lcu, self.now()
        self.set_state("collecting")
        if puuid != self.me:
            if self.me is not None:
                self.leave_account()
            self.me, self.checked_me = puuid, False
            self.store = Store(os.path.join(self.data_dir, "collector-%s.db" % puuid[:8]))
            self.store.add_players([puuid], seen=0)
            self.store.retry_refused()       # offer matches the server refused before once more
        status, region = lcu.get("/riotclient/region-locale")
        log.info("connected via %s, account %s..., region-locale: %s %s", path, puuid[:8], status, region)
        self.watch.describe_soon()
        place = " in " + os.path.dirname(path) if os.path.isabs(path) else ""
        self.say(both("Connected to the League client%s." % place, "已连接到英雄联盟客户端。"))
        self.say(both("Collecting only while you are not playing, one request every %.1f seconds, matches since %s."
                      % (self.delay, time.strftime("%Y-%m-%d", time.gmtime(self.season_start / 1000))),
                      "只在你不玩游戏时采集。"))

    def leave_account(self):
        """Another account is logged in now, and it may be on another server (every account on a Tencent server has
        its own player id). What is ready goes to ArenaSweats as the last account's server's. Nothing else of that
        server's is kept: its client cannot read it, and reports sent under the new server's name would be wrong.
        The new account's server is learned again (see work_round). The last account's file stays as it is."""
        self.hand_in()
        self.close()
        log.info("another account is logged in: leaving server %s (%d match-list reports not sent)",
                 self.platform, len(self.reports))
        self.platform, self.introduced = None, False
        self.reports.clear()
        self.todo.clear()       # (hand_in may have taken in work handed out for the last server)

    def step(self):
        try:
            if self.outbox_full():
                self.upload()
            if self.outbox_full():
                self.say("ArenaSweats is not taking uploads from this collector right now, so collection is paused.",
                         once=True)
                self.sleep(60)
            elif self.server:
                self.work_round()
            else:
                self.own_round()
        except ClientGone:
            self.drop_flying()      # no answer comes from a client that is gone,
            self.todo.clear()       # and what was still to be read is left to other collectors
            raise
        if self.now() - self.last_status >= 30:
            self.status()

    def outbox_full(self):
        return bool(self.server) and self.store.count(PENDING) + self.store.count(REFUSED) >= OUTBOX_LIMIT

    # -- deciding what to read, on its own (no upload address) -----------------------
    def own_round(self):
        """Read the next player: me first, then whoever turned up in the most matches so far."""
        for game_id, summary in list(self.owed.items()):       # first, matches whose fetch failed earlier
            if self.fetch_game(summary):
                del self.owed[game_id]
        puuid = self.store.next_player(self.wall() - RECHECK_HOURS * 3600) if self.checked_me else self.me
        if puuid is not None:
            self.wait_turn()            # (so that the memory is checked just before the list is asked for)
        if puuid is None or not self.check_memory():
            self.say("Nothing new to read right now. Looking again in a minute.", once=True)
            self.sleep(60)
            return
        try:
            known = self.store.newest_ms(puuid)
            read = self.read_list(puuid, max(known, self.season_start), OWN_BLOCK)
            for game in read.arena:
                if not self.fetch_game(game):
                    self.owed[match_id(game)] = game            # tried again at the start of later rounds
            # If the list request failed, keep the old mark so the list is read again.
            self.store.mark_checked(puuid, max(known, read.newest) if read.complete else known, self.wall(),
                                    failed=not read.complete)
        except DATA_ERRORS:
            log.exception("unexpected data while reading player %s", puuid[:8])
            self.store.mark_checked(puuid, self.store.newest_ms(puuid), self.wall(), failed=True)
        self.checked_me = True

    @staticmethod
    def platform_of(game):
        platform = game.get("platformId")
        return platform if isinstance(platform, str) and PLATFORM_RE.fullmatch(platform) else ""

    def fetch_game(self, summary):
        """Fetch one Arena match in full. True when it is dealt with, False when it should be tried again later."""
        game_id, platform = match_id(summary), self.platform_of(summary)
        if self.store.has_game(platform, game_id):
            return True
        if self.now() < self.rest_until.get(game_id, 0):
            return False                # it failed three times lately: leave it alone for a while
        game, problem = self.get_game(game_id, platform)
        if game:
            self.store.save_game(platform, game_id, game)
            self.store.add_players(player_ids(game))
            return True
        if problem == "request failed":         # says nothing about the match itself
            self.failed_fetches[game_id] += 1
            if self.failed_fetches[game_id] % 3 == 0:      # rest 1 hour, then 2, 4 ... up to 32
                self.rests[game_id] += 1
                self.rest_until[game_id] = self.now() + 3600 * 2 ** min(self.rests[game_id] - 1, 5)
            return False
        self.wrong_records[game_id] += 1
        if self.wrong_records[game_id] < 3:
            return False
        self.store.save_game(platform, game_id, None, UNAVAILABLE)   # answered wrongly three times: give up
        return True

    # -- deciding what to read, with ArenaSweats (upload address set) ----------------
    def work_round(self):
        """One turn of the work with ArenaSweats: send it the matches that are waiting, ask it for more work
        when it is time, send the client the next request that may go, then take in the next answer.
        Uploads and requests for work travel in the background, so reading never waits for ArenaSweats.
        At the normal pace one request to the client is on its way at a time, and more work is asked for
        once the last has been done and sent; in fast mode there can be a few, and work is asked for a
        little ahead."""
        if self.platform is None:
            # One look at my own match list shows which server this account is on.
            self.read_list(self.me, int(self.wall() * 1000))
            if self.platform is None:
                self.say("Could not tell yet which server this account is on. Trying again in a minute.", once=True)
                self.sleep(60)
                return
        with self.not_collecting():
            self.gate()     # nothing is read or taken on while you play (a pause hands in first: see hand_in)
        self.check_memory()     # (the one list above is read all the same: without a server, nothing can be uploaded)
        self.maybe_probe()
        if self.failures:
            self.heartbeat("client_failing")
        if self.now() - self.pace_at >= PACE_SECONDS and self.server.pace is None:
            self.send_numbers()
        if self.no_memory:
            self.no_memory = False
            self.say(both("Windows had no memory left when the collector looked at the running programs, so this PC "
                          "may be out of memory. Collection goes on.",
                          "采集器查看正在运行的程序时，Windows 已经没有可用内存，这台电脑的内存可能不足。采集会继续。"))
        self.send_matches()
        self.ask_ahead()
        self.start_request()
        self.start_direct()
        began, idle = self.now(), not self.todo and not self.flying and self.direct_read is None
        off = bool(self.lists_stopped)
        self.take(self.await_landing(self.patience()))
        if idle:
            self.pace["idle"] += self.now() - began
        if off:
            self.pace["off"] += self.now() - began
        if self.fast and self.fast_allowed and self.now() < max(self.fast_rest_until, self.direct_rest_until):
            self.pace["rested"] += self.now() - began

    def maybe_probe(self):
        """Fast mode's test of the game's match-history server (see Probe), in a thread of its own so that it never holds
        collecting up. It starts when fast mode is on, ArenaSweats allows it (policy "direct"), the client is idle (this
        runs after gate) and no test started in the last PROBE_EVERY; it waits up to PROBE_WAIT after connecting for a
        list ArenaSweats hands out, to read a page of that player's too. A finished test's result is sent from here."""
        if self.probe_result is not None and not self.probe_sending:
            result, self.probe_result, self.probe_sending = self.probe_result, None, True
            answers = [entry["status"] for entry in result["requests"]]
            self.say(both("Fast mode tested the game's match-history server: %d requests, answered %s%s."
                          % (len(answers), answers, ", stopped: " + result["stopped"] if result["stopped"] else ""),
                          "快速模式已测试游戏的战绩服务器：%d 次请求，结果 %s。" % (len(answers), answers)))
            log.info("test of the game's match-history server: %s", json.dumps(result, ensure_ascii=False))
            self.flights.start("direct", lambda: self.server.call("POST", "/v1/direct", result))
        if self.probe_thread is not None and self.probe_thread.is_alive():
            return
        if (not (self.fast_on and self.probe_allowed and self.server and self.platform and self.lcu)
                or self.direct_read is not None or self.now() < self.probe_at + PROBE_EVERY
                or (self.probe_player is None and self.now() - self.connected_at < PROBE_WAIT)):
            return
        self.probe_at = self.now()
        probe = Probe(self.lcu, self.platform, self.me, self.probe_player, getattr(self.opts, "sgp_test_host", None),
                      busy=lambda: self.paused)
        log.info("testing the game's match-history server for server %s, in the background", self.platform)
        self.probe_thread = in_background(lambda: setattr(self, "probe_result", probe.run()))

    def check_memory(self):
        """Whether match lists may be read now (see MemoryLimit). Checked before every one, by a look that is at most
        WATCH_SECONDS old, and never while you play. When they stop, the person is told once for each limit, and once
        when they start again. The lists still to be read are dropped without a word to ArenaSweats, so that nothing
        counts as read or failed: the time it gave this collector for them (15 minutes) runs out, and then another one
        gets them, as if they had never been handed out. One that is on its way is still taken in. While fast mode reads
        lists from the game's match-history server, which takes none of League's memory, they never stop."""
        self.watch.tick(self.doing)
        if self.direct_on:
            self.set_state(*self.collecting_state())
            return True
        reached, again = self.limit.check(self.watch)
        for code in sorted(reached):
            self.said_at[code] = self.now()             # (so the reminder comes REMIND_SECONDS after this, see work_round)
            self.say(memory_message(code, self.watch))
        if again:
            self.say(both("There is enough memory again, so match lists are being read again.",
                          "内存已经足够，采集器已恢复读取对局列表。"))
        self.limits_met |= self.limit.stopped
        dropped = len(self.todo)
        if self.limit.stopped:
            self.todo = deque(job for job in self.todo if not isinstance(job, ListRead))
        if len(self.todo) < dropped:
            log.info("%d match lists are left to other collectors", dropped - len(self.todo))
        self.set_state(*self.collecting_state())
        return not self.limit.stopped

    def collecting_state(self):
        """The state and its detail while it collects: collecting and how the client was found, or lists_paused and the
        limits that stop match lists (it goes on collecting matches)."""
        if self.lists_stopped:
            return "lists_paused", ".".join(sorted(self.lists_stopped))
        return "collecting", self.found_code

    def patience(self):
        """How long to wait for an answer before looking again at what may be sent: until the pace allows
        the next request or it is time to ask for work, and never more than 5 seconds, so that the
        client is looked at that often."""
        waits = [5.0]
        if self.next_job() is not None:
            waits.append(self.next_allowed - self.now())
        if self.direct_waiting():
            waits.append(self.direct_next - self.now())
        if self.asking is None and self.wants_work():
            waits.append(self.ask_at() - self.now())
        return max(0.001, min(waits))

    def await_landing(self, seconds):
        """Wait up to `seconds` for a call that is on its way. Returns it as (tag, answer), or None."""
        if not self.flights.count:
            self.sleep(seconds)
            return None
        end = self.now() + seconds
        while True:
            if self.deadline is not None and self.now() >= self.deadline:
                raise Done()
            self.watch.tick(self.doing)
            left = end - self.now()
            landed = self.flights.land(min(max(left, 0.0), 1.0))
            if landed or left <= 0:
                return landed

    def take(self, landed):
        """Take in a call that was on its way: an upload, a request for work, or a request to the client
        (whose answer is not looked at when it was dropped meanwhile: see drop_flying)."""
        if landed is None:
            return
        tag, answer = landed
        if isinstance(answer, Exception) and not isinstance(answer, ClientGone):
            raise answer
        if tag == "upload":
            (rows, began), self.sending = self.sending, None
            self.pace_times["call"].append(self.now() - began)
            self.uploaded(rows, answer)
        elif tag == "work":
            self.asked(answer)
        elif tag == "list_direct":
            self.direct_landed(answer)
        elif tag == "direct":
            self.probe_sending = False
            log.info("the test's result went to ArenaSweats: status %s", answer[0])
        elif tag in self.flying:
            waiting = bool(self.todo) and self.choose() is None      # a request is waiting for a place to come free
            self.landed(self.flying.pop(tag), answer, waiting)

    def settle(self):
        """Wait for the upload and the request for work that are on their way, and take in their answers."""
        while (self.sending is not None or self.asking is not None) and self.flights.count:
            self.take(self.flights.land(1.0))

    def drop_flying(self):
        """Give up on the match-history requests that are on their way: their answers will not be looked
        at. What they asked for goes back to the front of the queue."""
        self.todo.extendleft(reversed(self.flying.values()))
        self.flying.clear()

    def skip_stale(self):
        """Take out of the queue the work that was held too long (usually through a game): the server has
        handed it to someone else."""
        late = sum(self.now() > job.deadline for job in self.todo)
        if late:
            log.info("%d pieces of work waited too long; they are left to other collectors", late)
            self.pace["expired"] += late
            self.todo = deque(job for job in self.todo if self.now() <= job.deadline)

    def list_places(self):
        """How many of the requests on their way may be match lists. A list can take the client many
        seconds, a match hardly any: so when more than one request may be on its way, one place is kept
        for the matches, and they go on being fetched while lists are being answered."""
        return max(1, self.flight_limit - 1)

    def choose(self):
        """The request in the queue that the places allow to go next, or None when it has to wait for an
        answer first. One at a time, the matches go before the match lists, as they are handed out. With
        more at once, a match list goes first while there is a place for one (its answer takes long, and
        the matches it shows are what is fetched next), otherwise the next match."""
        if not self.todo or len(self.flying) >= self.flight_limit:
            return None
        if self.flight_limit == 1:
            order = (MatchFetch, ListRead)
        elif sum(isinstance(job, ListRead) for job in self.flying.values()) < self.list_places():
            order = (ListRead, MatchFetch)
        else:
            order = (MatchFetch,)
        for kind in order:
            for job in self.todo:
                if isinstance(job, kind) and self.for_client(job):
                    return job
        return None

    def for_client(self, job):
        """Whether a request in the queue goes to the League client: all of them, except match lists while fast mode
        reads them from the game's match-history server (see start_direct)."""
        return not (isinstance(job, ListRead) and self.direct_on)

    def next_job(self):
        """The request that may be sent as soon as the pace allows, or None. Besides the places (see
        choose): while it is not known how long requests of a kind take alone, the next one of that kind
        goes before the others and alone, so nothing else is sent until it has been answered."""
        if self.flight_limit > 1:
            if any(job.learning for job in self.flying.values()):
                return None
            for job in self.todo:
                if self.for_client(job) and len(self.alone[job.kind]) < FLIGHT_ALONE:
                    return None if self.flying else job
        return self.choose()

    def start_request(self):
        """Send the client the next match-history request, if the pace and the requests on their way allow."""
        self.skip_stale()
        job = self.next_job()
        if job is None or self.now() < self.next_allowed:
            return
        self.todo.remove(job)
        self.flown += 1
        lcu, path, timeout = self.lcu, job.path, job.timeout
        job.started, job.alone = self.now(), not self.flying
        job.learning = len(self.alone[job.kind]) < FLIGHT_ALONE
        for other in self.flying.values():
            other.alone = False
        self.flying[self.flown] = job
        self.pace["most"] = max(self.pace["most"], len(self.flying))
        job.direct = isinstance(job, MatchFetch) and self.direct_on
        if job.direct:          # (from the game's match-history server, which takes none of League's memory)
            sgp, platform, game_id = self.direct_sgp(), self.platform, job.game_id
            self.flights.start(self.flown, lambda: sgp_match(sgp, platform, game_id))
        else:
            self.flights.start(self.flown, lambda: lcu.get(path, timeout))
        # In fast mode the gap runs from this start. At the normal pace it runs from the answer
        # (see answered), which is awaited first: only one request is on its way.
        self.next_allowed = self.now() + self.gap()

    def direct_sgp(self):
        """The game's match-history server for this account's server (see sgp_place), with the login of the client in
        use."""
        if self.sgp is None or self.sgp.lcu is not self.lcu:
            host, port = sgp_place(self.platform, getattr(self.opts, "sgp_test_host", None))
            self.sgp = Sgp(host, port, self.lcu)
        return self.sgp

    def direct_waiting(self):
        """Whether a match list waits to be read from the game's match-history server, and none is on its way there."""
        return (self.direct_read is None and self.direct_on
                and any(isinstance(job, ListRead) for job in self.todo))

    def start_direct(self):
        """Send the next match list in the queue to be read from the game's match-history server (see
        DirectRead), in a thread of its own, while the client goes on with the matches. One at a time, SGP_GAP or more
        after the last one ended, and not while fast mode's test of that server runs (see maybe_probe)."""
        if (not self.direct_waiting() or self.now() < self.direct_next
                or (self.probe_thread is not None and self.probe_thread.is_alive())):
            return
        self.skip_stale()
        read = next((job for job in self.todo if isinstance(job, ListRead)), None)
        if read is None:
            return
        self.todo.remove(read)
        reader = DirectRead(self.direct_sgp(), self.lcu, self.platform, read, busy=lambda: self.paused,
                            sleep=self._sleep, clock=self.now)
        self.direct_read = read
        self.flights.start("list_direct", reader.run)

    def direct_landed(self, result):
        """Take in a match list read from the game's match-history server (see DirectRead) and report it. One that was
        not read because you began to play or the client went away goes back to the front of the queue, unreported.
        After the server refused, the client gave no login or version or did not say whether a history is hidden, or 3
        reads in a row failed, fast mode goes at the normal pace through the League client for DIRECT_REST (after a
        refusal, DIRECT_REFUSED_REST): then the list goes back to the queue for it (one that failed is reported, and
        handed out again later). A hidden history is reported as failed, with nothing read of it."""
        read, self.direct_read = self.direct_read, None
        outcome = result["outcome"]
        log.info("match list of %s from the game's match-history server: %s, %d pages, %d Arena matches listed, "
                 "%d newer than %s, %.2fs, %d bytes", read.puuid[:8], outcome, result["pages"], result["listed"],
                 len(result["games"]), time.strftime("%Y-%m-%d %H:%M", time.gmtime(read.since / 1000)),
                 result["seconds"], result["bytes"])
        self.pace["direct_" + outcome] += 1
        self.pace["direct_pages"] += result["pages"]
        if outcome in ("busy", "client_gone"):
            self.todo.appendleft(read)
            return
        rest = outcome in ("unknown", "no_login", "refused")
        if outcome in ("read", "hidden", "failed"):
            read.direct = {"outcome": outcome, "listed": result["listed"], "oldest": result["oldest"],
                           "end": result["end"], "pages": result["pages"], "took": round(result["seconds"], 2)}
            if outcome == "read":
                read.arena, read.took = result["games"], result["seconds"]
                read.newest = max((game["gameCreation"] for game in read.arena), default=0)
                self.pace_times["direct"].append(result["seconds"])
            else:
                read.fail()
            self.report_list(read)
        else:
            self.todo.appendleft(read)
        self.direct_failures = self.direct_failures + 1 if outcome == "failed" else 0
        rest = rest or self.direct_failures >= 3
        self.direct_next = self.now() + max(SGP_GAP, min(result["wait"], 300),
                                            SGP_REST * 2 ** (self.direct_failures - 1) if self.direct_failures else 0)
        if rest:
            seconds = max(DIRECT_REFUSED_REST, min(result["wait"], 6 * 3600)) if outcome == "refused" else DIRECT_REST
            self.direct_rest_until = self.now() + seconds
            self.direct_failures = 0
            self.say(both("The game's match-history server cannot be read right now (%s), so for %d minutes the "
                          "collector reads through the League client%s." % (outcome.replace("_", " "), seconds // 60,
                                                                           ", at the normal pace" if self.fast else ""),
                          "暂时无法从游戏的战绩服务器读取（%s），%d 分钟内改为%s通过客户端读取。"
                          % (outcome, seconds // 60, "以正常速度" if self.fast else "")))
        elif outcome == "read" and not self.direct_said:
            self.direct_said = True
            self.say(both("Match lists and matches now come from the game's own match-history server, with the login "
                          "League holds (never your password). This takes none of League's memory.",
                          "对局列表和对局现在使用客户端持有的登录凭证（从不读取你的密码）从游戏自己的战绩服务器读取，"
                          "不占用客户端的内存。"))

    def landed(self, job, answer, waiting):
        """Take in the answer to a request that was on its way: a match, or a match list. `waiting`: a
        request in the queue was waiting for one of those on their way to be answered."""
        gone = answer if isinstance(answer, ClientGone) else None
        status, data = (0, None) if gone else answer
        seconds, new_trouble = self.now() - job.started, job.started >= self.failed_at
        # Did this answer let a waiting request go? Then more at once would be used.
        awaited = waiting and self.now() >= self.next_allowed and self.choose() is not None
        data = self.answered(job.path, job.started, status, data, gone, flown=True, direct=job.direct)
        self.landings += 1
        if isinstance(job, MatchFetch):
            game, _ = self.check_game(job.game_id, self.platform, data)
            if game:
                self.store.save_game(self.platform, job.game_id, game)
            measure = seconds
        else:
            try:
                self.take_list(job, data)
            except DATA_ERRORS:
                log.exception("unexpected data while reading player %s", job.puuid[:8])
                job.fail()
            self.report_list(job)
            # A list is measured by the seconds for each match it lists; one that came from the client's
            # saved copy, or lists nothing, says nothing about how the client is keeping up.
            measure = seconds / job.listed if job.listed and seconds >= SAVED_SECONDS else None
        if data is None and new_trouble:
            self.clean = 0
            if self.landings - self.failed_landing <= FLIGHT_FAILURES:
                self.ease_off("two requests failed within %d" % FLIGHT_FAILURES)
            self.failed_landing = self.landings
        elif data is not None and measure is not None:
            self.clean += awaited
            (self.alone if job.alone else self.shared)[job.kind].append(measure)
            self.adjust_flight(job.kind, awaited)

    def report_list(self, read):
        """Put what ArenaSweats needs to know about a match list that was read in a small record: the Arena
        matches newer than `since` it showed and the newest of those matches, how many matches were asked
        for and how many the client listed, when the oldest of them began, how long the client took, and
        the place the list may go on from (only when ArenaSweats said how many to ask for: otherwise it
        would hand out a following page, which the client cannot give). When ArenaSweats said how many, also
        the places the client said its answer holds, and whether that was its copy of other places than the
        ones asked for: then what it listed is not those places (its Arena matches are real all the same)."""
        self.stats["players"] += 1
        if read.direct is not None:
            # From the game's match-history server (see DirectRead): Arena matches only, down to `since` or the list's
            # end, so there is no place to go on from. What it says of the list ("direct") is in Arena matches.
            self.reports.append({"puuid": read.puuid, "ids": [match_id(game) for game in read.arena],
                                 "newest": read.newest, "begin": read.begin, "next": 0, "failed": not read.complete,
                                 "job": read.token, "direct": read.direct})
            return
        self.reports.append({"puuid": read.puuid, "ids": [match_id(game) for game in read.arena], "newest": read.newest,
                             "begin": read.begin, "next": read.count if read.more and read.named else 0,
                             "failed": not read.complete, "job": read.token, "asked": read.count,
                             "listed": read.listed, "oldest": read.oldest, "took": round(read.took, 2)})
        if read.named:
            self.reports[-1].update(window=list(read.window), cached=read.cached)

    def adjust_flight(self, kind, awaited):
        """After a good answer: one fewer at once when answers of its kind have become slower with others
        on their way than they are alone. One more when the client has kept up for a while and the next
        request was waiting for this answer; with others on their way already, only once there are
        enough answers of this kind to tell that they are no slower."""
        alone, shared = self.alone[kind], self.shared[kind]
        compared = len(alone) >= FLIGHT_ALONE and len(shared) == FLIGHT_WINDOW
        if compared and statistics.median(shared) > SLOW_FACTOR * statistics.median(alone) + SLOW_SECONDS[kind]:
            self.ease_off("%s answers took %.3fs with others on their way, %.3fs alone"
                          % (kind, statistics.median(shared), statistics.median(alone)))
        elif (awaited and self.fast_on and self.clean >= FLIGHT_CLEAN and self.now() >= self.rise_at
              and self.flight < min(FAST_MAX_FLIGHT, self.policy_flight) and (compared or self.flight == 1)):
            self.flight += 1
            self.clean = 0
            for times in self.shared.values():
                times.clear()
            log.info("the client keeps up: up to %d requests at once now", self.flight)

    def ease_off(self, why):
        """The client did not take this many requests at once well: one fewer, and no more for a while,
        which is longer each time trouble comes back soon after more were allowed again."""
        if self.now() - self.eased_at > 2 * self.flight_hold:
            self.flight_hold = FLIGHT_HOLD
        if self.flight > 1:
            log.info("%s: down to %d requests at once, no more for %s", why, self.flight - 1, duration(self.flight_hold))
        self.flight = max(1, self.flight - 1)
        self.eased_at, self.rise_at = self.now(), self.now() + self.flight_hold
        self.flight_hold = min(FAST_REST, self.flight_hold * 2)
        self.clean = 0
        for times in self.shared.values():
            times.clear()

    def lists_held(self):
        """The match lists waiting to be read or on their way."""
        return [job for job in list(self.todo) + list(self.flying.values()) if isinstance(job, ListRead)]

    def list_room(self):
        """How many more match lists fast mode has room for (see FAST_PLACES)."""
        held = self.lists_held()
        return 0 if sum(read.count for read in held) >= FAST_PLACES else max(0, FAST_LISTS - len(held))

    def wants_work(self):
        """Whether to ask ArenaSweats for more work now: at the normal pace once everything handed out has
        been done and sent. In fast mode already when few matches are left to fetch or few lists are held,
        so reading need not stop; but not while so much is waiting that its time would run out."""
        if self.fast_on:
            lists = sum(isinstance(job, ListRead) for job in self.todo)
            matches = len(self.todo) - lists
            held = self.lists_held()
            return lists <= 2 * FAST_LISTS and (matches <= FAST_AHEAD or (
                not self.lists_stopped and matches <= MAX_WORK_GAMES and len(held) < FAST_LISTS // 2
                and sum(read.count for read in held) < FAST_PLACES // 2))
        return not self.todo and not self.flying and self.direct_read is None and self.sending is None

    def work_request(self, more=True):
        """What a request for work says: the match-list reports that are waiting, whether more work is wanted,
        the largest list this collector reads in one request, that it reads a list from the place it is told
        ("windows"; up to 0.3.10 from the top whatever the place) and, in fast mode, how many lists it has room for
        ("lists"). While lists are stopped (see check_memory) that is none, at the normal pace too."""
        request = {"version": VERSION, "platform": self.platform, "reports": self.reports[:MAX_WORK_PLAYERS],
                   "more": more, "block": MAX_BLOCK, "windows": 1}
        if not self.introduced:         # a server that knows no players yet starts from this account's list
            request["start"] = self.me
        if self.direct_on:              # (ArenaSweats then hands out no deeper windows: see DirectRead)
            request["direct"] = 1
        if more and self.lists_stopped:
            request["lists"] = 0
        elif more and self.fast_on:
            request["lists"] = self.list_room()
        self.asking, self.last_work = (len(request["reports"]), self.now()), self.now()
        return request

    def ask_at(self):
        """The earliest time of the next request for work."""
        return max(self.next_ask, self.last_work + (FAST_WORK_SECONDS if self.fast_on else WORK_SECONDS))

    def ask_ahead(self):
        """Start a request for work when it is time for one (see wants_work, ask_at)."""
        if self.asking is not None or not self.wants_work() or self.now() < self.ask_at():
            return
        request = self.work_request()
        self.flights.start("work", lambda: self.server.call("POST", "/v1/work", request))

    def asked(self, answer, more=True):
        """Take in ArenaSweats' answer to a request for work: the reports it carried are done with, and what
        it hands out is queued. After a failure the next try waits longer each time."""
        (sent, began), self.asking = self.asking, None
        self.pace_times["call"].append(self.now() - began)
        status, work, retry = answer
        if status in (401, 403):
            raise self.bad_key()
        if status != 200 or not isinstance(work, dict):
            self.work_failures += 1
            wait = max(retry, min(600, 30 * 2 ** min(self.work_failures - 1, 10)))
            log.warning("asking for work failed (status %s); next try in %ds", status, wait)
            if self.work_failures == 3:
                self.say("Cannot reach ArenaSweats right now. Trying again later.")
            del self.reports[:-MAX_WORK_PLAYERS]        # keep only the latest reports while it is away
            self.next_ask = self.now() + wait
            return
        self.work_failures, self.introduced = 0, True
        del self.reports[:sent]
        self.apply_policy(work.get("policy"))
        if more:
            self.take_work(work)

    def take_work(self, work):
        """Queue what ArenaSweats handed out: matches to fetch, then match lists to read. A piece that has
        not been asked of the client when its time is nearly up is dropped (see skip_stale)."""
        games = [i for i in as_list(work.get("games"))[:MAX_WORK_GAMES] if match_id({"gameId": i})]
        # (Lists handed out all the same while they are stopped are not taken on: see check_memory. With no matches,
        # the next request then waits as when there is nothing, so that no more and more of them are handed out.)
        players = [] if self.lists_stopped else [
            as_dict(item) for item in as_list(work.get("players"))[:MAX_WORK_PLAYERS]]
        lease = work.get("lease")
        lease = lease if isinstance(lease, int) and not isinstance(lease, bool) and 120 <= lease <= 3600 else 900
        jobs = [MatchFetch(game_id) for game_id in games]
        for item in players:
            def number(name, low, high, default):
                value = item.get(name)
                good = isinstance(value, int) and not isinstance(value, bool) and low <= value <= high
                return value if good else default
            if isinstance(item.get("puuid"), str) and PUUID_RE.fullmatch(item["puuid"]):
                if self.probe_player in (None, self.me):     # fast mode's test reads a page of one such player's:
                    self.probe_player = item["puuid"]        # another player's, when there is one
                # "count": how many of the player's matches to ask for, in one request, from place "begin" on. An
                # older ArenaSweats names a place and pages instead: its first page is read as LIST_SIZE matches.
                count, begin = number("count", 1, 10000, None), number("begin", 0, MAX_BEGIN, 0)
                read = ListRead(item["puuid"], max(number("since", 0, 2 ** 53, 0), self.season_start),
                                min(count or LIST_SIZE, MAX_BLOCK), begin if count else 0)
                job = item.get("job")
                read.token = job[:64] if isinstance(job, str) else None
                read.begin, read.named = begin, bool(count)
                if read.begin and not read.named:
                    # An older ArenaSweats asking for a following page. The client would only give its saved
                    # first page again, so nothing is asked of it: the report says that the list ends here.
                    read.count = 0
                    self.report_list(read)
                else:
                    jobs.append(read)
        for job in jobs:
            job.deadline = self.now() + lease - 60
        self.todo.extend(jobs)
        if not games and not players:
            wait = work.get("wait")
            wait = wait if isinstance(wait, (int, float)) and not isinstance(wait, bool) and 10 <= wait <= 3600 else 60
            if not self.todo and not self.flying:
                # While lists are stopped there is nothing else to read here: say why, not that ArenaSweats has nothing.
                stopped = self.lists_stopped
                if stopped:
                    code = "league_memory" if "league_memory" in stopped else "pc_memory"
                    self.remind(code, lambda: memory_message(code, self.watch))
                else:
                    self.remind("nothing", lambda: both("ArenaSweats has nothing for this collector to read right now. "
                                                        "Asking again shortly.",
                                                        "ArenaSweats 暂时没有需要这台采集器读取的内容，稍后会再询问。"))
            self.next_ask = self.now() + wait

    # -- reading match history -------------------------------------------------
    def wait_until_idle(self):
        """Return only when the client is idle (not in queue, champion select, a game or just after one).
        While it stays idle, its state is asked at most every PHASE_SECONDS, not before every request."""
        if not self.paused and self.now() - self.idle_at < PHASE_SECONDS:
            return
        while True:
            status, phase = self.lcu.get("/lol-gameflow/v1/gameflow-phase", timeout=10)
            if status == 200 and isinstance(phase, str) and phase in IDLE_PHASES:
                if self.now() - self.busy_at >= RESUME_GRACE:
                    self.idle_at = self.now()
                    if self.paused:
                        self.paused = False
                        self.say(both("The pause is over. Collection resumed.", "暂停结束，继续采集。"))
                    return
            else:
                self.busy_at = self.now()
                why = phase_code(status, phase)
                if not self.paused:
                    self.paused = True
                    self.set_state("paused", why)
                    log.info("pausing: %s", why)
                    self.say(pause_message(status, phase))
                    self.hand_in()      # so nothing that is ready waits through the game
                self.heartbeat("paused", why)
            self.sleep(5)

    def hand_in(self):
        """Send ArenaSweats the matches and match-list reports that are ready, taking on no new work.
        Nothing more is read now, so requests that are still on their way are dropped."""
        self.drop_flying()
        if self.server:
            self.upload(final=True)
            if self.reports and self.platform:
                self.asked(self.server.call("POST", "/v1/work", self.work_request(more=False)), more=False)

    def gate(self):
        """Return only when collecting is allowed: you are not playing and ArenaSweats has not switched it off."""
        while True:
            self.wait_until_idle()
            self.set_state(*(self.collecting_state() if self.enabled else ("switched_off",)))
            if self.server and self.now() - self.policy_at >= POLICY_SECONDS:
                self.refresh_policy()
                continue                # that took a moment, so look at the client again
            if self.enabled:
                if not self.said_working:
                    self.said_working = True
                    self.say(both("The collector is working. The first match lists can take a few minutes, so 0 matches "
                                  "at first is normal. You can leave it open.",
                                  "采集器正在工作。读取最初的对局列表可能要几分钟，所以刚开始显示 0 场是正常的。采集器可以一直开着。"))
                return
            self.say(both("ArenaSweats has switched collection off for now. Checking again every 10 minutes.",
                          "ArenaSweats 暂时关闭了采集，每 10 分钟检查一次。"), once=True)
            self.hand_in()
            self.sleep(60)

    def wait_turn(self):
        """Return only when a match-history request may be sent: the pace allows it, and collecting is allowed."""
        while True:                     # wait out the pace, looking at the client at least every 5 seconds
            self.sleep(min(5.0, self.next_allowed - self.now()))
            if self.failures:
                self.heartbeat("client_failing")
            self.gate()
            if self.now() >= self.next_allowed:
                break

    def history_get(self, path, timeout=LCU_SECONDS):
        """One match-history request: paced, and only while collecting is allowed. None on failure."""
        self.wait_turn()
        started, status, data, gone = self.now(), 0, None, None
        try:
            status, data = self.lcu.get(path, timeout)
        except ClientGone as error:     # a dropped connection counts as a failure too
            gone = error
        return self.answered(path, started, status, data, gone)

    def answered(self, path, started, status, data, gone=None, flown=False, direct=False):
        """Take in the answer to one match-history request, or its failure: after failures the next request
        waits longer and longer, and fast mode rests. Returns what the client sent, or None on failure.
        `flown`: the request was one of those sent on their way by start_request. `direct`: it went to the game's
        match-history server (a match in fast mode, see sgp_match)."""
        ok = status == 200 and data is not None
        if ok:
            self.failures = 0
        elif started >= self.failed_at or not self.failures:
            self.failures += 1          # (requests sent before the last failure was known count with it)
        if not ok:
            self.failed_at = self.now()
        if not ok and self.fast_on and (status == 429 or self.failures >= 3):
            self.fast_rest_until = self.now() + FAST_REST       # the client is pushing back: no fast mode for a while
            self.flight = 1
            self.say("The game's match-history server is struggling, so fast mode rests for an hour (normal pace). "
                     "游戏的战绩服务器响应异常，快速模式暂停一小时（恢复正常速度）。" if direct else
                     "The League client is struggling, so fast mode rests for an hour (normal pace). "
                     "客户端响应异常，快速模式暂停一小时（恢复正常速度）。")
        # After failures, wait longer and longer (3s, 6s, 12s ... up to MAX_BACKOFF).
        backoff = 0 if ok else min(MAX_BACKOFF, 3 * 2 ** min(self.failures - 1, 10))
        if not (ok and flown and self.fast_on):     # (fast mode's gap already runs, from the request's start)
            self.next_allowed = self.now() + self.gap() + backoff
        self.stats["requests"] += 1
        self.stats["failed"] += 0 if ok else 1
        self.pace["requests"] += 1
        self.pace["failed"] += 0 if ok else 1
        self.pace["refused"] += 1 if status == 429 else 0
        self.took = self.now() - started
        if ok and request_kind(path) == "match":
            self.pace_times["match"].append(self.took)
            self.pace["direct_matches"] += direct
            self.client_gave["matches"] += not direct
        short = re.sub(PUUID, lambda found: found.group(0)[:8], path.split("/lol-match-history/v1/")[-1])
        log.info("GET %s%s -> %s in %.2fs%s", "(match-history server) " if direct else "", short, gone or status,
                 self.now() - started,
                 "" if ok else "  body: %.200s  (next wait +%ds)" % (data, backoff))
        if gone:
            raise gone
        return data if ok else None

    def read_list(self, puuid, since, count=LIST_SIZE):
        """Read one player's latest `count` matches, in one request (waiting for its turn and its answer).
        Returns the ListRead: its Arena matches newer than `since` (ms), and whether the request worked."""
        read = ListRead(puuid, since, count)
        self.take_list(read, self.history_get(read.path, read.timeout))
        self.stats["players"] += 1
        return read

    def take_list(self, read, data):
        """Take in the client's answer to a match-list request (None: the request failed)."""
        read.took = self.took
        if data is None:
            read.fail()
            return
        games = match_list(data)
        if self.platform is None:       # the list says which server it is from
            for value in [as_dict(data).get("platformId")] + [game.get("platformId") for game in games]:
                if isinstance(value, str) and PLATFORM_RE.fullmatch(value):
                    self.platform = value
                    log.info("this account is on server %s", value)
                    break
        fresh = [game for game in games if created_ms(game) is None or created_ms(game) > read.since]
        read.arena = [game for game in fresh if is_arena(game) and match_id(game)]
        saved = bool(games) and read.took < SAVED_SECONDS
        # Which places the answer holds, as the client says: those its first request for the player asked for. Other
        # places than the ones asked for (another first place, or more of them) are its copy from an earlier request.
        # (Fewer from the same first place may be the list's end.) One that does not say counts as places 0 on.
        said = as_dict(as_dict(data).get("games"))
        first, last = said.get("gameIndexBegin"), said.get("gameIndexEnd")
        if all(isinstance(value, int) and not isinstance(value, bool) for value in (first, last)):
            read.window = (first, last)
        read.cached = read.window[0] != read.begin or read.window[1] > read.begin + read.count - 1
        log.info("  %d of %d matches listed%s, %d newer than %s, %d of those Arena", len(games), read.count,
                 " (the client's copy of places %d-%d, asked for %d-%d)" % (
                     read.window + (read.begin, read.begin + read.count - 1)) if read.cached and read.named else
                 " (from the client's saved copy)" if saved else "", len(fresh),
                 time.strftime("%Y-%m-%d %H:%M", time.gmtime(read.since / 1000)), len(read.arena))
        for game in fresh:
            self.modes["%.20s/%.10s" % (game.get("gameMode"), game.get("queueId"))] += 1
            read.newest = max(read.newest, created_ms(game) or 0)
        read.listed = len(games)
        read.oldest = min((created_ms(game) for game in games if created_ms(game)), default=0)
        # Fewer than asked for: the end of the list (or a smaller saved copy). One too old: `since` is reached.
        read.more = len(games) >= read.count and len(fresh) == len(games) and not read.cached
        times = self.pace_lists.setdefault(read.count, [[], 0, 0])      # for pace_report
        new = self.client_matches.add(filter(None, map(match_id, games)))
        if saved:                       # (the client held what is in its saved copy already: none of it counts as new)
            times[2] += 1
        else:
            times[0].append(read.took)
            times[1] += len(games)
            self.client_gave["lists"] += 1
            self.client_gave["listed"] += len(games)
            self.client_gave["new"] += new

    def get_game(self, game_id, platform):
        """Ask the client for one match in full. Returns (the record, None) or (None, why not)."""
        return self.check_game(game_id, platform, self.history_get("/lol-match-history/v1/games/%d" % game_id))

    def check_game(self, game_id, platform, game):
        """Look at the client's answer for one match. Returns (the record, None) or (None, why not)."""
        problem = None
        if game is None:
            return None, "request failed"
        if not isinstance(game, dict):
            problem = "not a match record"
        elif game.get("gameId") != game_id:
            problem = "the record is for match %.30s" % (game.get("gameId"),)
        elif platform and game.get("platformId") and game["platformId"] != platform:
            problem = "the record is from %.20s, expected %s" % (game["platformId"], platform)
        elif not is_arena(game):
            problem = "the record's mode is %.30s" % (game.get("gameMode"),)
        elif not isinstance(game.get("participants"), list):
            problem = "the record has no participants"
        if problem:
            log.info("match %s not stored: %s", game_id, problem)
            return None, problem
        self.stats["matches"] += 1
        if not self.described:
            self.described = True
            log.info("first Arena match this run: %s", describe(game))
        return game, None

    # -- uploading ---------------------------------------------------------------
    def apply_policy(self, policy):
        """What the server can set: pause, go slower, switch fast mode off, slow it down or let it send
        fewer requests at once, the memory limits for match lists (within their ranges: see MemoryLimit), show a
        short message, the date the season began."""
        if not isinstance(policy, dict):
            return
        self.policy_at = self.now()
        self.enabled = policy.get("enabled") is not False
        fast_allowed = policy.get("fast") is not False
        self.probe_allowed = policy.get("direct") is not False      # fast mode's test (see Probe); old ArenaSweats: on
        if self.fast and fast_allowed != self.fast_allowed:
            self.say("ArenaSweats has switched fast mode back on. 快速模式已恢复。" if fast_allowed else
                     "ArenaSweats has switched fast mode off for now, so collection goes at the normal pace. "
                     "ArenaSweats 已暂时关闭快速模式，现按正常速度采集。")
        if fast_allowed != self.fast_allowed:
            self.flight = 1         # when fast mode comes back, it starts with one request at a time again
        self.fast_allowed = fast_allowed
        self.limit.set(policy)
        season = policy.get("season_start")
        if isinstance(season, int) and not isinstance(season, bool) and 0 < season < 2 ** 53:
            self.season_start = season
        delay = policy.get("delay")
        if isinstance(delay, (int, float)) and not isinstance(delay, bool) and 0 <= delay <= 3600:
            self.policy_delay = min(60.0, float(delay))
        fast_delay = policy.get("fast_delay")      # fast mode's shortest gap; never below FAST_MIN_DELAY
        if isinstance(fast_delay, (int, float)) and not isinstance(fast_delay, bool) and 0 <= fast_delay <= 3600:
            self.policy_fast_delay = min(60.0, float(fast_delay))
        flight = policy.get("fast_flight")         # fast mode's most requests at once; never above FAST_MAX_FLIGHT
        if isinstance(flight, int) and not isinstance(flight, bool) and 1 <= flight <= 1000:
            self.policy_flight = flight
        message = policy.get("message")
        if isinstance(message, str) and message != self.message:
            self.message = message
            if message:
                self.say("Message from ArenaSweats: " + "".join(c for c in message[:200] if c.isprintable()))

    def bad_key(self):
        self.server = None
        return Fatal(both("ArenaSweats did not accept the upload key. Check the key in config.json.",
                          "ArenaSweats 不接受这个上传密钥。请检查 config.json 中的密钥。", 0))

    def sign_up(self):
        """A new install asks ArenaSweats for its own upload key, once, and keeps it in config.json."""
        while True:
            status, data, wait = self.server.call("POST", "/v1/register", {"version": VERSION})
            key = as_dict(data).get("key")
            if status == 201 and isinstance(key, str) and KEY_RE.fullmatch(key):
                self.server.key = key
                save_config(key=key)
                log.info("signed up with ArenaSweats as %.40s", as_dict(data).get("name"))
                self.say(both("Signed up with ArenaSweats.", "已在 ArenaSweats 注册。"))
                return
            if status == 403:
                raise Fatal("ArenaSweats is not taking new collectors right now. Please try again another day.\n"
                            "ArenaSweats 目前不接受新的采集器，请改天再试。")
            log.info("sign-up answered %s", status)
            wait = max(60, wait)
            self.cannot_reach(status, -(-wait // 60))
            self.sleep(wait)

    def cannot_reach(self, status, minutes=None):
        """Say briefly, in English and Simplified Chinese, why ArenaSweats could not be reached and
        when the next try is. The details are in the log file, which the last line names."""
        english, chinese = why_unreachable(status, self.server.problem)
        when = (("Trying again in %d min." % minutes, "%d 分钟后重试。" % minutes) if minutes
                else ("Trying again shortly.", "稍后重试。"))
        self.say("Cannot reach ArenaSweats yet: %s. %s\n%s暂时连不上 ArenaSweats：%s。%s\n%sDetails / 详细信息: %s"
                 % (english, when[0], " " * 9, chinese, when[1], " " * 9, os.path.join(self.data_dir, "collector.log")),
                 once=True)

    def set_state(self, state, detail=""):
        """What the collector is doing now, and when it is not collecting why (a short fixed code), for the next
        request to ArenaSweats."""
        if self.server:
            self.server.state, self.server.detail = state, detail

    def heartbeat(self, state, detail=""):
        """While it waits, still tell ArenaSweats every 10 minutes what it is doing and why, so a paused collector
        looks different from one that was closed. Until it has started collecting, a change is told at once (at
        most every CHANGE_SECONDS), so an install that never gets going shows why, even when it is soon closed."""
        self.set_state(state, detail)
        if not (self.server and self.server.key):
            return
        self.tell_endings()
        since = self.now() - self.policy_at
        if since >= POLICY_SECONDS or (not self.introduced and since >= CHANGE_SECONDS
                                       and self.server.told != (state, detail)):
            self.refresh_policy()

    def tell_end(self, state, detail):
        """One last check-in as the collector stops, so ArenaSweats sees why it stopped; only the first reason
        counts (closing the window after an error must not hide the error)."""
        if self.ended or not (self.server and self.server.key):
            return
        self.ended = True
        self.tell(state, detail)

    def tell(self, state, detail):
        """Tell ArenaSweats at once what the collector does now, and after an error (`detail` is its code) also the
        numbers of pace_report up to now. If that fails, it only goes to the log: the error itself is there too."""
        if not (self.server and self.server.key):
            return
        self.set_state(state, detail)
        waiting = None                      # (a report that still waited for a request goes with the one after this)
        if detail.startswith("error."):     # how much memory was left, above all
            try:
                self.watch.look(self.doing)
                report = json.dumps(self.pace_report(), separators=(",", ":"))
                waiting, self.server.pace = self.server.pace, report
            except Exception:
                log.exception("the last numbers cannot go with it")
        self.server.hold_pace = False       # (this may be the last request: the numbers that wait go with it)
        try:
            status, _, _ = self.server.call("GET", "/v1/policy", timeout=5)     # not keeping the person waiting
            log.info("told ArenaSweats: %s %s (status %s)", state, detail, status)
        except Exception:
            log.exception("could not tell ArenaSweats: %s %s", state, detail)
        if waiting:
            self.server.pace = self.server.pace or waiting

    def closing(self, event):
        """Windows is closing the window (event 2), or the user signs out or Windows shuts down (5, 6): tell
        ArenaSweats, so a collector someone closed looks different from one that crashed or that other software
        stopped. Returns False, so Windows then ends the program as it always did."""
        if event in (2, 5, 6):
            self.tell_end("closed", {2: "window", 5: "logoff", 6: "shutdown"}[event])
        return False

    def refresh_policy(self, first=False):
        self.policy_at = self.now()
        status, data, _ = self.server.call("GET", "/v1/policy")
        if status == 200:
            self.apply_policy(data)
            if first:
                self.say(both("Connected to ArenaSweats.", "已连接到 ArenaSweats。"))
        elif status in (401, 403):
            raise self.bad_key()
        elif first:
            self.cannot_reach(status)

    def upload(self, final=False):
        """Send waiting matches to ArenaSweats, one batch at a time, waiting for each to arrive: when a game
        starts, on the way out, and while ArenaSweats is not taking uploads. (While reading, send_matches
        sends them without holding the reading up.)"""
        self.settle()
        while self.server and self.now() >= self.next_upload:
            rows = self.store.pending(self.batch)
            if not rows or (len(rows) < self.batch and not final and self.now() - self.last_upload < 60):
                return
            if not self.uploaded(rows, self.server.call("POST", "/v1/games", self.batch_of(rows))):
                return

    @staticmethod
    def batch_of(rows):
        return {"version": VERSION, "games": [game for _, game in rows]}

    def send_matches(self):
        """Start sending a batch of the waiting matches, unless one is on its way: a full batch at once,
        fewer when nothing is left to read and no work is on its way, or the last upload was a minute ago."""
        if self.sending is not None or self.now() < self.next_upload:
            return
        waiting = self.store.count(PENDING)
        last = not self.todo and not self.flying and self.asking is None
        if waiting >= self.batch or (waiting and (last or self.now() - self.last_upload >= 60)):
            rows = self.store.pending(self.batch)
            games = self.batch_of(rows)
            self.sending = (rows, self.now())
            self.flights.start("upload", lambda: self.server.call("POST", "/v1/games", games))

    def uploaded(self, rows, answer):
        """Take in ArenaSweats' answer to an upload of `rows`. False when it failed and uploads must wait."""
        status, data, retry = answer
        self.last_upload = self.now()
        keys = [key for key, _ in rows]
        if status == 200 and isinstance(data, dict):
            reasons = {as_dict(item).get("gameId"): as_dict(item).get("reason")
                       for item in as_list(data.get("rejected"))[:len(rows)]}
            refused = [key for key in keys if key[1] in reasons]
            self.store.mark_uploaded([key for key in keys if key[1] not in reasons])
            self.store.mark_refused(refused)
            self.upload_failures = 0
            self.stats["uploaded"] += len(rows) - len(refused)
            log.info("uploaded %d matches, %d refused%s", len(rows) - len(refused), len(refused),
                     "".join("  %s: %.60s" % (key[1], reasons[key[1]]) for key in refused))
            self.apply_policy(data.get("policy"))
        elif status in (401, 403):
            raise self.bad_key()
        elif status == 413 and self.batch > 1:
            self.batch = max(1, self.batch // 2)       # too big for the server: send fewer at a time
        elif status == 413:
            log.warning("match %s is too large for the server", keys[0])
            self.store.mark_refused(keys)
        else:
            self.upload_failures += 1
            wait = max(retry, min(600, 30 * 2 ** min(self.upload_failures - 1, 10)))
            self.next_upload = self.now() + wait
            log.warning("upload failed (status %s); next try in %ds", status, wait)
            if self.upload_failures == 3:
                self.say("Cannot reach ArenaSweats right now. Matches are kept and will be sent later.")
            return False
        return True

    def send_numbers(self):
        """Let the next request to ArenaSweats, whichever that is, take the numbers of pace_report up to now along."""
        report = self.pace_report()
        self.server.pace = json.dumps(report, separators=(",", ":"))
        self.no_memory = self.no_memory or any(report["nomem"])

    def tell_endings(self):
        """After a LeagueClient has ended, let the next request take the numbers along, whichever that is. Otherwise
        they are only made every PACE_SECONDS while it collects, and League may stay closed for hours. No request is
        made for it: while it waits, it checks in every POLICY_SECONDS (see heartbeat), and as its window is closed. A
        report that still waits goes first: the ending is in the next one."""
        if self.server and self.watch.endings and self.server.pace is None:
            self.send_numbers()

    def pace_report(self):
        """A few numbers about this collector's own pace since the last report, so ArenaSweats can see where
        the time goes. Nothing but counts, seconds and milliseconds:
          requests, failed, refused (answered 429): match-history requests
          match, calls: [how many, the middle answer time, a slow one (9 in 10 are quicker)] in ms, for
            matches and for requests to ArenaSweats
          lists: for each size of match list asked for, [the size, how many answers, their middle time and
            a slow one in ms, how many matches they listed in all, how many more answers came from the
            client's saved copy (those are not in the other numbers)]
          paused: seconds not collecting (you were playing, ArenaSweats switched collection off, the League
            client was closed or not answering, or it waited after an unexpected error)
          rested: seconds at the normal pace because the client pushed back in fast mode
          idle: seconds with nothing to read; expired: pieces of work dropped because they waited too long
          fast: 1 when you turned fast mode on; flight: requests allowed on their way at once now; most: the
            most there were
          direct: match lists from the game's match-history server (see DirectRead): [1 when they come from there now,
            how many were read, hidden, failed, and stopped it for a while (DIRECT_REST), the pages read, and how many
            read, the middle and a slow time of one in ms]; direct_matches: matches fetched from there (see sgp_match;
            they are in requests, failed, refused and match too)
          off: [seconds of collecting without match lists, because the League client or the PC was short of memory
            (paused is not in it); the limits that did it (see MemoryLimit): 1 the League client's, 2 the PC's, 3 both]
        And what may use up the PC's memory (Windows only, as far as Windows says; whole MB):
          memory: private memory of [this program, the League client (LeagueClient), its window programs]
          peak: the most private memory that [this program, the League client] used at a look (every WATCH_SECONDS)
            since the last report
          client: [minutes the client has run; and since this program connected to it, the match lists it fetched
            afresh, the matches they listed, and the matches it gave in full]
          new: of the matches they listed, the different ones: that no list had given since this program connected to
            that client (a little too few: see DifferentMatches). Each takes memory in the client (about 0.45 MB on
            OC1); one listed again takes none.
          ended: [times a League client ended since the last report; and as the last look before the latest ending
            showed it: the minutes it had run, its private memory, the PC's memory left (pc's last number then), the
            matches listed and the new ones, as above]. It may have crashed or been closed: the numbers do not say.
          cpu: processor time since the last report, in ms, of [this program, the League client (what you do in it
            included)]: 1,000 is one processor core for a second
          pc: [RAM in use in %, RAM, the most all programs together may take (RAM and page file; less when something
            limits this program, see pc_memory), the least of that left since the last report]
          nomem: times there was no memory to read the list of running programs, [for the log, to find the client]
            (see try_process_table)"""
        def answers(times):
            if not times:
                return [0, 0, 0]
            times = sorted(times)
            return [len(times), round(1000 * times[len(times) // 2]), round(1000 * times[len(times) * 9 // 10])]
        self.count_wait()
        pace, times = self.pace, self.pace_times
        lists = [[size] + answers(seconds) + [listed, saved]
                 for size, (seconds, listed, saved) in sorted(self.pace_lists.items())[:8]]
        report = {"seconds": int(self.now() - self.pace_at), "requests": pace["requests"], "failed": pace["failed"],
                  "refused": pace["refused"], "lists": lists,
                  "match": answers(times["match"]), "calls": answers(times["call"]), "paused": int(pace["paused"]),
                  "rested": int(pace["rested"]), "idle": int(pace["idle"]), "expired": pace["expired"],
                  "fast": int(self.fast), "flight": self.flight_limit, "most": pace["most"],
                  "off": [int(pace["off"]), sum(MemoryLimit.CODES[code] for code in self.limits_met)],
                  "direct": [int(self.direct_on), pace["direct_read"], pace["direct_hidden"], pace["direct_failed"],
                             pace["direct_unknown"] + pace["direct_no_login"] + pace["direct_refused"],
                             pace["direct_pages"]] + answers(times["direct"]),
                  "direct_matches": pace["direct_matches"]}
        watch, cpu = self.watch, time.process_time()
        if watch.memory:
            # (Not connected, and the client used last has ended: another one gave nothing yet.)
            gave = Counter() if self.lcu is None and self.client_gave is watch.over else self.client_gave
            report["memory"] = watch.memory
            report["client"] = [watch.client_minutes, gave["lists"], gave["listed"], gave["matches"]]
            report["new"] = gave["new"]
        if watch.peak:
            report["peak"] = watch.peak
        if watch.known is not None:         # (Windows gave the list of running programs)
            report["ended"] = [watch.endings] + watch.ending
            report["cpu"] = [round(1000 * (cpu - self.cpu_at)), round(1000 * watch.client_cpu)]
        if watch.pc:
            report["pc"] = [watch.pc[0]] + [size // 2 ** 20 for size in (watch.pc[1], watch.pc[2], watch.least_left)]
        report["nomem"] = [tables_without_memory[purpose] for purpose in ("log", "search")]
        tables_without_memory.clear()
        watch.start_count()
        self.cpu_at, self.limits_met = cpu, set(self.lists_stopped)
        self.pace, self.pace_at, self.pace_lists = Counter(), self.now(), {}
        self.pace_times = {kind: [] for kind in times}
        return report

    # -- reporting ---------------------------------------------------------------
    def status(self):
        """The counts, every 30 s while they change, otherwise every REMIND_SECONDS (an idle collector would only repeat them)."""
        self.last_status = self.now()
        numbers = (self.stats["matches"], self.stats["players"], self.stats["requests"], self.stats["failed"])
        counts = numbers + ((self.store.count(PENDING), self.store.count(REFUSED)) if self.server else ())
        if counts == self.last_counts and self.now() - self.said_at.get("counts", float("-inf")) < REMIND_SECONDS:
            return
        self.last_counts, self.said_at["counts"] = counts, self.now()
        english = "%d Arena matches collected, %d match lists read, %d requests (%d failed)" % numbers
        chinese = "已采集 %d 场斗魂竞技场对局，已读取 %d 份对局列表，共 %d 次请求（%d 次失败）" % numbers
        if self.server:
            waiting, refused = self.store.count(PENDING), self.store.count(REFUSED)
            english += ", %d waiting to upload" % waiting
            chinese += "，%d 场等待上传" % waiting
            if refused:
                english += ", %d refused by ArenaSweats" % refused
                chinese += "，ArenaSweats 拒收 %d 场" % refused
        self.say(both(english, chinese))

    def close(self):
        """Close the local database. Done on the way out, after anything that reads it."""
        if self.store is not None:
            self.store.close()
            self.store = None

    def finish(self):
        if self.store is None:
            self.say(both("Stopped before a logged-in League client was found. Nothing was collected.",
                          "在找到已登录的英雄联盟客户端之前就停止了，没有采集到任何数据。"))
        else:
            try:
                self.hand_in()      # the last matches and reports, without taking on more
            except (Fatal, Done) as error:
                if isinstance(error, Fatal):
                    self.say(str(error))
            self.status()
            log.info("match types seen in match lists: %s", dict(self.modes.most_common()))
        if self.test_run:
            path = write_report(self.data_dir, self.store, (self.me or "none")[:8])
            self.say("Test run finished. Please send this one file back:")
            self.say("  " + path)


def write_report(data_dir, store, tag):
    """A test run's result as one zip: the collected matches and the log."""
    for handler in log.handlers:
        handler.flush()
    path = os.path.join(data_dir, "arenasweats-test-%s-%s.zip" % (tag, time.strftime("%Y%m%d-%H%M%S")))
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        with archive.open("matches.jsonl", "w") as out:
            for game in store.stored_games() if store else ():
                out.write(json.dumps(game, ensure_ascii=False).encode("utf-8", "backslashreplace") + b"\n")
        log_path = os.path.join(data_dir, "collector.log")
        if os.path.isfile(log_path):
            archive.write(log_path, "collector.log")
    return path


# ---------------------------------------------------------------------------
# Start-up
# ---------------------------------------------------------------------------
def program_dir():
    if getattr(sys, "frozen", False):     # running as the packaged .exe
        return os.path.dirname(os.path.abspath(sys.executable))
    return os.path.dirname(os.path.abspath(__file__))


MAX_UPDATE_BYTES = 60 * 1024 * 1024
CHECK_SECONDS = 10     # how long the update check waits for the network each time, and the update offer for a check
                       # that was started before the administrator question (check_early)


def version_tuple(text):
    """'0.3.4' as (0, 3, 4), or None when it is not a plain version number."""
    if not isinstance(text, str) or not re.fullmatch(r"[0-9]{1,4}(\.[0-9]{1,4}){1,3}", text):
        return None
    return tuple(int(part) for part in text.split("."))


def latest_release(base_url):
    """What ArenaSweats says the newest collector is ({version, sha256, url}), or None.
    The download must come from the same server this collector talks to."""
    base = base_url.rstrip("/")
    status, body, _ = request_url(base + "/latest", headers={"User-Agent": "arenasweats-collector/" + VERSION},
                                  timeout=CHECK_SECONDS)
    data = as_dict(parse_json(body)) if status == 200 else {}
    path, digest = data.get("path"), data.get("sha256")
    if (version_tuple(data.get("version")) and isinstance(path, str) and re.fullmatch(r"/download/[A-Za-z0-9_.-]{1,80}", path)
            and isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest)):
        return {"version": data["version"], "sha256": digest, "url": base + path}
    return None


class EarlyNotes(logging.Handler):
    """Keeps what is logged in early_notes, for the log file, instead of showing it."""

    def emit(self, record):
        early_notes.append(record.getMessage())


early_log = EarlyNotes()    # in use from check_early until the log file is open (main takes it out before it writes
                            # early_notes to the file: that would add every line to them again, without end)


def check_early(base_url):
    """Start the update check just before the administrator question, so that ArenaSweats also hears of copies that are
    closed at that question. It runs in a thread of its own: nothing waits for it, and nothing of it is shown. Its
    answer is for offer_update."""
    log.addHandler(early_log)
    check = Flights()
    check.start("latest", lambda: latest_release(base_url))
    return check


def install_update(release, exe_path):
    """Download the new program beside this one, check it against its SHA-256 and put it in this
    one's place. The running program is renamed to <name>.old (Windows allows that), not deleted;
    it is removed on the next start. Raises on any problem, leaving this program as it was."""
    temp = os.path.join(os.path.dirname(exe_path), ".ArenaSweatsCollector.update")
    old = exe_path + ".old"
    status, body, _ = request_url(release["url"], headers={"User-Agent": "arenasweats-collector/" + VERSION},
                                  timeout=60, limit=MAX_UPDATE_BYTES + 1)
    if status != 200:
        raise ValueError("the download answered with status %d" % status)
    if len(body) > MAX_UPDATE_BYTES:
        raise ValueError("the download is too large")
    if hashlib.sha256(body).hexdigest() != release["sha256"]:
        raise ValueError("the download does not match its checksum")
    try:
        with open(temp, "wb") as out:
            out.write(body)
        if os.path.exists(old):
            os.remove(old)
        os.replace(exe_path, old)
        try:
            os.replace(temp, exe_path)
        except OSError:
            os.replace(old, exe_path)       # put this program back
            raise
    finally:
        if os.path.exists(temp):
            os.remove(temp)


ANSWER_SECONDS = 10    # a start-up question nobody answers takes its default after this long (admin, 2026-11-24)
ADMIN_SECONDS = 30     # ... and the administrator question, the first one asked, after this long (admin, 2026-11-26)


def timed_input(prompt, seconds=ANSWER_SECONDS):
    """input() for the start-up questions, so a collector started with nobody at the PC still starts: returns None
    when nothing is typed within `seconds`. In the Windows console it counts the seconds down after the question;
    once a key is pressed the count goes and it waits for Enter, like input()."""
    sys.stdout.write(prompt)
    sys.stdout.flush()
    if os.name == "nt":
        if sys.stdin is sys.__stdin__ and sys.stdin is not None and sys.stdin.isatty():
            return _console_timed_input(seconds)
        return input()                          # not the console (a pipe, or tests): an answer a line, as input()
    import select
    try:
        ready = select.select([sys.stdin], [], [], seconds)[0]
    except (OSError, ValueError):               # not a stream it can wait on: wait for the answer as input() does
        return input()
    if not ready:
        sys.stdout.write("\n")
        return None
    line = sys.stdin.readline()
    if not line:
        raise EOFError
    return line.rstrip("\r\n")


def _console_timed_input(seconds):
    """timed_input() in the Windows console: read key by key, with the seconds left shown after the question."""
    import msvcrt
    typed, deadline, shown = [], time.monotonic() + seconds, ""

    def show(count):                            # replace the shown count (only it: the question stays)
        nonlocal shown
        spare = max(0, len(shown) - len(count))
        sys.stdout.write("\b" * len(shown) + count + " " * spare + "\b" * spare)
        sys.stdout.flush()
        shown = count

    show("%d " % seconds)
    while True:
        if msvcrt.kbhit():
            char = msvcrt.getwch()
            if deadline is not None:            # someone is typing: the count goes, and it waits for Enter
                show("")
                deadline = None
            if char in ("\x00", "\xe0"):        # an arrow or function key; its second half follows
                msvcrt.getwch()
            elif char == "\x03":
                raise KeyboardInterrupt
            elif char in ("\r", "\n"):
                sys.stdout.write("\n")
                sys.stdout.flush()
                return "".join(typed)
            elif char == "\x08":
                if typed:
                    typed.pop()
                    sys.stdout.write("\b \b")
            else:
                typed.append(char)
                sys.stdout.write(char)
            sys.stdout.flush()
        elif deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                show("0")
                sys.stdout.write("\n")
                sys.stdout.flush()
                return None
            count = "%d " % int(left + 0.999)
            if count != shown:
                show(count)
            time.sleep(0.05)
        else:
            time.sleep(0.05)


def offer_update(base_url, check=None, ask=timed_input, spawn=subprocess.Popen):
    """When ArenaSweats has a newer collector, ask whether to update; on yes, or no answer within ANSWER_SECONDS,
    install and start it. Returns True when the new version was started (this one should then stop). `check`: the
    update check that is already on its way (check_early); without one, it checks now."""
    try:
        if check is None:
            release = latest_release(base_url)
        else:
            landed, ends = None, time.monotonic() + CHECK_SECONDS
            while landed is None and time.monotonic() < ends:
                landed = check.land(0.5)        # (in short steps: between them, Windows lets Ctrl+C through)
            if landed is None:
                raise TimeoutError("not answered in time")
            if isinstance(landed[1], Exception):
                raise landed[1]
            release = landed[1]
    except (OSError, ValueError, http.client.HTTPException) as error:
        early_notes.append("update check got no answer: %s" % error)
        return False                        # no answer: carry on with this version
    if not release or version_tuple(release["version"]) <= version_tuple(VERSION):
        return False
    print("A new version of the collector is available: %s (you have %s)." % (release["version"], VERSION))
    print("有新版本的采集器：%s（当前 %s）。" % (release["version"], VERSION))
    try:
        answer = ask("Update now? 现在更新？ [Y/n]  No answer = update / 不回答即更新: ")
    except (EOFError, KeyboardInterrupt):
        answer = "n"
    if answer is None:
        print("No answer: updating. 无人回答：自动更新。")
        answer = "y"
    answer = answer.strip().lower()
    if answer not in ("", "y", "yes", "是"):
        print("Keeping version %s." % VERSION)
        return False
    print("Downloading %s ..." % release["version"])
    try:
        install_update(release, sys.executable)
    except (OSError, ValueError, http.client.HTTPException) as error:
        print("The update did not work (%s). Carrying on with version %s." % (error, VERSION))
        return False
    print("Updated to %s. Starting it ..." % release["version"])
    spawn([sys.executable] + sys.argv[1:])
    return True


FAST_WARNING = ("WARNING: Fast mode is experimental! Use it only on an account you don't mind losing. Do NOT use it on "
                "your important accounts!",
                "警告：快速模式是实验性功能！请只在可以接受丢失的账号（小号）上使用。切勿在重要账号上使用！")   # (admin, 3 Dec 2026)
FAST_ON = "Fast mode is on. 快速模式已开启。"


def ask_fast_mode(ask=timed_input):
    """Ask at start whether to turn fast mode on, after its warning. Only a yes turns it on; Enter, or no answer within
    ANSWER_SECONDS, means no."""
    print("Fast mode collects about %s times faster. 快速模式的采集速度约为正常速度的 %s 倍。" % (FAST_SPEEDUP, FAST_SPEEDUP))
    print(FAST_WARNING[0])
    print(FAST_WARNING[1])
    try:
        answer = ask("Activate fast mode? 开启快速模式？ [y/N]  No answer = normal mode / 不回答即普通模式: ")
    except (EOFError, KeyboardInterrupt):
        answer = "n"
    if answer is None:
        print("No answer: starting in normal mode. 无人回答：以普通模式开始。")
        return False
    return answer.strip().lower() in ("y", "yes", "是")


def ask_admin(ask=timed_input):
    """Ask at start whether to run as administrator, which the Chinese client needs (it runs as administrator, and
    Windows then hides it from a program that does not). Only a yes is yes; Enter, or no answer within
    ADMIN_SECONDS, is no."""
    print("League on Chinese servers runs as administrator, and Windows then hides it from the collector.")
    print("Run the collector as administrator? Your yes is remembered. [y/N]")
    print("国服英雄联盟以管理员身份运行，Windows 因此不让采集器看到它。")
    try:
        answer = ask("以管理员身份运行采集器吗？你的“是”会被记住。[y/N]  No answer = no / 不回答即否: ", ADMIN_SECONDS)
    except (EOFError, KeyboardInterrupt):
        answer = "n"
    if answer is None:
        print("No answer: running without administrator rights. 无人回答：以普通权限运行。")
        return False
    return answer.strip().lower() in ("y", "yes", "是")


def become_admin(argv, sleep=time.sleep):
    """Start this program again as administrator with the same arguments: Windows shows its own permission box,
    which covers the whole screen, so not while a match is on. Returns start_elevated's outcome; on "started" this
    copy ends and the new one, in its own window, asks the start-up questions."""
    if game_running():
        print(both("A match is on, and Windows' permission box would cover it: the collector waits until it ends.",
                   "正在进行一局游戏，Windows 的权限窗口会挡住它：采集器等这局结束后再继续。", 0))
        while game_running():
            sleep(5)
    return start_elevated(list(argv) + ["--elevated"])


def remove_old_program():
    """Delete the previous version left behind by an update, once it is no longer running."""
    try:
        if os.path.exists(sys.executable + ".old"):
            os.remove(sys.executable + ".old")
    except OSError:
        pass


def load_config(folder):
    """config.json beside the program may hold: server, key, league_dir, and admin (true: the person chose to have
    it start as administrator, see ask_admin)."""
    try:
        with open(os.path.join(folder, "config.json"), "r", encoding="utf-8-sig") as handle:
            config = json.load(handle)
        return config if isinstance(config, dict) else {}
    except (OSError, ValueError):
        return {}


def save_config(**values):
    """Keep `values` in config.json beside the program; a value of None removes that setting."""
    folder = program_dir()
    config = load_config(folder)
    config.update(values)
    config = {name: value for name, value in config.items() if value is not None}
    try:
        with open(os.path.join(folder, "config.json"), "w", encoding="utf-8") as handle:
            json.dump(config, handle, indent=2, ensure_ascii=False)
    except OSError as error:
        log.warning("could not save config.json: %s", error)
        print(both("Could not save config.json beside the program (%s). The collector carries on, but next time\n"
                   "it will not remember this. Move ArenaSweatsCollector.exe into a folder of its own that you can\n"
                   "write to."
                   % (error.strerror or error),
                   "无法在程序旁边保存 config.json（%s）。采集器会继续运行，但下次启动时不会记得这次的设置。"
                   "请把 ArenaSweatsCollector.exe 移到一个你可以写入的单独文件夹。" % (error.strerror or error), 0))


def set_quick_edit(on):
    """Clicking in a console window normally freezes the program until Enter is pressed
    (Windows' "QuickEdit" selection). It is off while collecting, so a stray click cannot
    stop collection, and on only while the user is asked to paste something."""
    if os.name != "nt":
        return
    try:
        import ctypes
        k32 = ctypes.WinDLL("kernel32")
        k32.GetStdHandle.restype = ctypes.c_void_p
        handle = ctypes.c_void_p(k32.GetStdHandle(-10))        # the console's input
        mode = ctypes.c_uint32()
        if handle.value and k32.GetConsoleMode(handle, ctypes.byref(mode)):
            mode = (mode.value | 0x0040) if on else (mode.value & ~0x0040)    # 0x40 = QuickEdit
            k32.SetConsoleMode(handle, mode | 0x0080)                         # 0x80 = apply it
    except (OSError, AttributeError, ValueError):
        pass


def keep_awake():
    """Keep the computer from going to sleep while this program runs (the screen can still
    turn off). Windows lifts this by itself when the program closes."""
    if os.name != "nt":
        return
    try:
        import ctypes
        ctypes.WinDLL("kernel32").SetThreadExecutionState(0x80000000 | 0x00000001)   # continuous, system needed
    except (OSError, AttributeError):
        pass


def lock_single_instance():
    """Refuse to start twice: two copies would double the request rate."""
    handle = open(os.path.join(tempfile.gettempdir(), "arenasweats-collector.lock"), "w")
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise Fatal(both("The collector is already running on this computer.", "采集器已经在这台电脑上运行。", 0))
    return handle      # stays locked for as long as this object is kept


def answerable():
    """Whether somebody can answer a question in the window (the console check the start-up questions use)."""
    return bool(sys.stdin and sys.stdin.isatty())


def is_elevated():
    """Whether this copy runs as administrator: True or False on Windows; None elsewhere, where the collector never
    starts itself as administrator."""
    if os.name != "nt":
        return None
    import ctypes
    return bool(ctypes.WinDLL("shell32").IsUserAnAdmin())


def start_elevated(args):
    """Ask Windows to start this program again as administrator, with `args`. Windows shows its own permission
    request and this waits for the answer. Returns "started", "declined" (refused, or Windows gave up waiting) or
    "failed". Run from source, the new copy is Python running this file."""
    import ctypes
    if not getattr(sys, "frozen", False):
        args = [os.path.abspath(sys.argv[0])] + list(args)
    shell32 = ctypes.WinDLL("shell32")
    shell32.ShellExecuteW.restype = ctypes.c_void_p
    result = shell32.ShellExecuteW(None, "runas", sys.executable, subprocess.list2cmdline(args), os.getcwd(), 1) or 0
    log.info("asked Windows to start the collector as administrator: %s", result)
    if result > 32:                 # Windows' way of saying it started; 32 and less say why not
        return "started"
    return "declined" if result == 5 else "failed"      # 5: the request was refused


GAME_PROGRAM = "league of legends.exe"     # the game itself (not the client): while it runs, a match is on


def game_running():
    """Whether a match is being played: the game program is running. Windows lists every program's name, even
    when it hides where the client is."""
    return any(name.lower() == GAME_PROGRAM for _, name in running_programs())


def export(data_dir, target):
    """Write every match record held locally to a file, one JSON record per line."""
    count = 0
    opener = gzip.open if target.endswith(".gz") else open
    with opener(target, "wt", encoding="utf-8", errors="backslashreplace") as out:
        for name in sorted(os.listdir(data_dir)):
            if name.startswith("collector-") and name.endswith(".db"):
                store = Store(os.path.join(data_dir, name))
                try:
                    for game in store.stored_games():
                        out.write(json.dumps(game, ensure_ascii=False) + "\n")
                        count += 1
                finally:
                    store.close()
    print("Wrote %d matches to %s" % (count, target))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Collect Arena match history from your own League client (read-only).")
    parser.add_argument("--minutes", type=float,
                        help="stop after this many minutes; 0 = run until closed "
                             "(default: %d for a test run, otherwise until closed)" % TEST_MINUTES)
    parser.add_argument("--league-dir", help="folder where League is installed, if it is not found automatically")
    parser.add_argument("--test-run", action="store_true",
                        help="upload nothing: collect for %d minutes, then write one file to send back" % TEST_MINUTES)
    parser.add_argument("--server", help="upload address (default: from config.json, else %s)" % DEFAULT_SERVER)
    parser.add_argument("--key", help="upload key (default: from config.json; a new install gets its own)")
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY,
                        help="seconds between match-history requests (default %.0f, never below %.0f)"
                             % (DEFAULT_DELAY, MIN_DELAY))
    parser.add_argument("--since", metavar="YYYY-MM-DD", default=SEASON_START,
                        help="read nothing older than this UTC date, the start of the season (default %(default)s; "
                             "with an upload address, ArenaSweats sets it)")
    parser.add_argument("--data-dir", help="where to keep collected data (default: 'data' beside this program)")
    parser.add_argument("--fast", action=argparse.BooleanOptionalAction,
                        help="collect about %s times faster. %s (Either flag skips the question at start.)"
                             % (FAST_SPEEDUP, FAST_WARNING[0].replace("%", "%%")))
    parser.add_argument("--no-update", action="store_true", help="don't check for a newer version at start")
    parser.add_argument("--export", metavar="FILE",
                        help="write the match records held locally to FILE (JSON lines; .gz to compress) and exit")
    parser.add_argument("--no-admin", action="store_true",
                        help="forget the choice to start as administrator, and don't ask about it this time")
    parser.add_argument("--elevated", action="store_true", help=argparse.SUPPRESS)  # started as administrator by a copy
    parser.add_argument("--sgp-test-host", help=argparse.SUPPRESS)     # admin's tests on OC1: SGP_TEST_HOST's host only
    opts = parser.parse_args(argv)
    if opts.sgp_test_host is not None and opts.sgp_test_host != SGP_TEST_HOST[1]:
        parser.error("--sgp-test-host takes %s only" % SGP_TEST_HOST[1])
    opts.argv = list(sys.argv[1:] if argv is None else argv)       # to start again with (start_elevated)

    for stream in (sys.stdout, sys.stderr):     # never crash on a character the console cannot show
        if stream and hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    set_quick_edit(False)       # before the questions at start too: a click must not freeze their count

    config = load_config(program_dir())
    if opts.no_admin and "admin" in config:
        save_config(admin=None)
        del config["admin"]
        print(both("Forgot the choice to start as administrator.", "已取消“以管理员身份启动”的选择。", 0))
    # Administrator rights, asked before the questions below, so that after a yes those are asked once, in the
    # copy that runs as administrator. A yes is kept in config.json; then later starts go to administrator at once.
    opts.admin_start = None         # for the reason codes: no (answered no, or nothing), declined (Windows did not)
    packaged = getattr(sys, "frozen", False) and os.name == "nt"        # the packaged Windows program: it alone updates
    updates = packaged and not opts.no_update and not opts.export and bool(sys.stdin and sys.stdin.isatty())
    update_url, check = opts.server or config.get("server") or DEFAULT_SERVER, None
    if not opts.export and not opts.elevated and is_elevated() is False:
        wanted = config.get("admin") is True
        if wanted:
            print(both("Starting as administrator, as you chose: Windows hides League from it otherwise.",
                       "按你的选择以管理员身份启动：否则 Windows 不让采集器看到英雄联盟客户端。", 0))
        elif not opts.no_admin and answerable():
            if updates:
                check = check_early(update_url)
            wanted = ask_admin()
            if wanted:
                save_config(admin=True)
                print(both("Starting as administrator: Windows asks for your permission, then the collector opens in "
                           "a new window.", "正在以管理员身份启动：Windows 会请你允许，然后采集器会在新窗口中打开。", 0))
            else:
                opts.admin_start = "no"
        if wanted:
            if become_admin(opts.argv) == "started":
                return 0
            save_config(admin=None)
            opts.admin_start = "declined"
            early_notes.append("Windows did not start the collector as administrator")
            print(both("Windows did not start it as administrator, so it runs without administrator rights this time "
                       "and asks again at the next start.",
                       "Windows 没有以管理员身份启动采集器，所以这次以普通权限运行，下次启动时会再问。", 0))
    if packaged:
        remove_old_program()
    if updates and offer_update(update_url, check):
        return 0
    data_dir = os.path.abspath(opts.data_dir or os.path.join(program_dir(), "data"))
    try:
        os.makedirs(data_dir, exist_ok=True)
    except OSError as error:
        return cannot_write(data_dir, error)
    if opts.export:
        export(data_dir, opts.export)
        return 0

    try:
        handler = logging.handlers.RotatingFileHandler(
            os.path.join(data_dir, "collector.log"), maxBytes=2_000_000, backupCount=2, encoding="utf-8")
    except OSError as error:
        return cannot_write(data_dir, error)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(handler)
    log.removeHandler(early_log)
    log.setLevel(logging.INFO)
    log.info("=== collector %s starting on %s, python %s ===", VERSION, sys.platform, sys.version.split()[0])
    for text in early_notes:
        log.info("%s", text)

    code, lock, made = 0, None, None
    try:
        opts.league_dir = opts.league_dir or config.get("league_dir")
        try:
            opts.since = date_ms(opts.since)
        except ValueError:
            raise Fatal("--since must be a date like 2026-10-06")
        server_url = None if opts.test_run else (opts.server or config.get("server", DEFAULT_SERVER))
        server = Server(server_url, opts.key or config.get("key")) if server_url else None
        if opts.minutes is None:
            opts.minutes = 0 if server else TEST_MINUTES
        lock = lock_single_instance()
        print("ArenaSweats collector %s - reads Arena match history from your League client. Read-only." % VERSION)
        print("ArenaSweats 采集器 %s：从你的英雄联盟客户端读取斗魂竞技场的对局记录，只读不改。" % VERSION)
        if server is None:
            print("This is a test run: it collects for up to %g min, then writes one file\n"
                  "for you to send back. Nothing is uploaded." % opts.minutes
                  if opts.minutes else "Nothing is uploaded: matches are only saved on this computer.")
        else:
            print(both("It sends the Arena matches it reads to ArenaSweats%s. Close this window to stop."
                       % (", for up to %g min" % opts.minutes if opts.minutes else ""),
                       "它会把读取到的斗魂竞技场对局发送给 ArenaSweats。关闭此窗口即可停止。", 0))
        if server and opts.fast is None and sys.stdin and sys.stdin.isatty():
            opts.fast = ask_fast_mode()         # after the update offer, so an update never asks twice
        opts.fast = bool(opts.fast)
        log.info("fast mode: %s; administrator: %s%s", "on (experimental)" if opts.fast else "off",
                 {True: "yes", False: "no", None: "not Windows"}[is_elevated()],
                 "; test host %s for %s" % SGP_TEST_HOST[1::-1] if opts.sgp_test_host else "")
        if opts.fast:
            print(FAST_ON)
            print(FAST_WARNING[0])
            print(FAST_WARNING[1])
        keep_awake()
        made = Collector(opts, data_dir, server)
        with told_on_close(made.closing):
            made.run()
    except KeyboardInterrupt:
        print("Stopped.")
        if made:
            made.tell_end("stopped", "ctrl_c")
    except Fatal as error:
        log.error("%s", error)
        print(error)
        code = 1
    except Exception as error:
        log.exception("unexpected error")
        if made:
            made.tell_end("error", error_code(error))
        print(both("Unexpected error. Details are in %s" % os.path.join(data_dir, "collector.log"),
                   "发生意外错误。详细信息在 %s 中。" % os.path.join(data_dir, "collector.log"), 0))
        code = 1
    finally:
        if made:
            made.close()
        if lock:
            lock.close()
        log.removeHandler(handler)
        handler.close()
    keep_window_open()
    return code


@contextlib.contextmanager
def told_on_close(action):
    """Inside this, `action(event)` is called when the window is closed (Windows only). Windows waits about 5
    seconds for it before it ends the program."""
    if os.name != "nt":
        yield
        return
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32")
    handler = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.DWORD)(action)
    if not k32.SetConsoleCtrlHandler(handler, True):
        log.warning("could not watch for the window being closed")
    try:
        yield
    finally:
        k32.SetConsoleCtrlHandler(handler, False)


def keep_window_open():
    """The packaged program's window closes as soon as it ends, so it first waits for Enter: the last message can
    be read."""
    if getattr(sys, "frozen", False) and sys.stdin and sys.stdin.isatty():
        try:
            input("Press Enter to close. 按回车键关闭。")
        except (EOFError, KeyboardInterrupt):
            pass


def cannot_write(folder, error):
    """The collector cannot make its data folder or its log file: say so plainly instead of a window that
    vanishes with Python's error report. Returns the exit code."""
    print(both("The collector cannot write in the folder %s (%s).\nMove ArenaSweatsCollector.exe into a folder of its "
               "own that you can write to, such as a new folder\non the Desktop or on drive D:, and start it again."
               % (folder, error.strerror or error),
               "采集器无法在文件夹 %s 中写入（%s）。\n请把 ArenaSweatsCollector.exe 移到一个你可以写入的单独文件夹"
               "（例如在桌面或 D 盘新建一个文件夹），然后重新运行。" % (folder, error.strerror or error), 0))
    keep_window_open()
    return 1


if __name__ == "__main__":
    sys.exit(main())
