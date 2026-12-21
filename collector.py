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
  4. Shows in its own window (see Window) what it is doing and what it has
     collected, with this PC's totals (asked of ArenaSweats at most once a
     minute). The start-up questions are asked there, and "?" shows the lines
     it writes. Run from source, it uses the console unless --window.
  5. While it collects, a champion dances in a corner of the desktop, or where
     you drag it; it dies while something has to be done (see DesktopDancer).
     It goes as soon as the League client says that you queue or play, and
     while the game runs or a fullscreen program is shown. Its one file (1 to
     3 MB) is downloaded from ArenaSweats once. It can be switched off.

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
  - It never watches your keyboard, your mouse or what is on the screen. Its
    window and the dancer only get what Windows sends every program: what you
    press or click in them. For the dancer, it asks Windows whether a window
    covers a whole screen, and looks for the game's name in Windows' list of
    running programs.
  - It keeps the computer awake while it runs (the screen can still turn off),
    and stops a click in its console from freezing it.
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
import ctypes
import ctypes.wintypes as wintypes
import errno
import functools
import glob
import gzip
import hashlib
import http.client
import io
import json
import logging
import logging.handlers
import lzma
import math
import ntpath
import os
import queue
import random
import re
import socket
import sqlite3
import ssl
import statistics
import struct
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

VERSION = "0.4.3"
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
BRAVERY_READS = 50     # Arena Bravery's list is asked for in about one list read in this many, only to notice if it starts
                       # on China's servers: none of about 174,000 lists read from 8 to 21 Dec 2026 had a match of it newer
                       # than the season's start.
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
MAX_LOOKUPS = 8            # players looked up at most in one go (see Lookup)
LOOKUP_GAP = 2.0           # ... one request at a time, each this many seconds after the last one's answer
LOOKUP_KEPT = 4000         # ... and of each answer this many characters are sent to ArenaSweats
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
RIOT_PART = r"[%0-9A-Za-z._~-]{1,200}"      # one part of a Riot ID, percent-encoded (so no & or = of its own)
PLATFORM_RE = re.compile(r"[A-Z0-9_]{2,12}")        # a server name such as OC1 or HN1
# The collector works on China's servers only (admin, 9 Dec 2026). A client on one of them says CHINA_REGION in
# /riotclient/region-locale (all 70 fast-mode tests sent from 7 of them by 9 Dec 2026; OC1's says OC1), and its match
# lists name servers as CHINA_PLATFORM_RE does: the servers ArenaSweats-database's collector_ingest.py takes matches from.
CHINA_REGION = "TENCENT"
CHINA_PLATFORM_RE = re.compile(r"(HN|TJ|NJ|GZ|CQ|WT|BGP)[0-9]{1,3}")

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
    # Only for a lookup ArenaSweats asks for (see Lookup): the client's own player search, by Riot ID and by PUUID.
    r"/lol-summoner/v1/summoners\?name=" + RIOT_PART,
    r"/lol-summoner/v1/alias/lookup\?gameName=" + RIOT_PART + r"&tagLine=" + RIOT_PART,
    r"/player-account/aliases/v1/lookup\?gameName=" + RIOT_PART + r"&tagLine=" + RIOT_PART,
    r"/lol-summoner/v1/summoners-by-puuid-cached/" + PUUID,
    r"/lol-summoner/v1/summoner-profile\?puuid=" + PUUID,
    r"/lol-ranked/v1/ranked-stats/" + PUUID,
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


class Lookup:
    """Players looked up the way the League client's own search does, because ArenaSweats asked this install to (with
    its work; `ingest.py lookup`): whether the client finds an account by its Riot ID, and what it says of it by its
    PUUID. A one-off test (17 Dec 2026: can a banned account be found?); collecting does not use it.

    For each player: the client's searches by Riot ID (LCU_ALLOWED's three), then, with the PUUID ArenaSweats gave or
    else one a search found, the account, its cached copy, its profile, its ranked numbers and its latest match. Each
    answer's status, time and first LOOKUP_KEPT characters go to ArenaSweats (/v1/lookup). One request at a time,
    LOOKUP_GAP after the last answer, never while a game, queue or champion select is on (it stops; the players not
    done are asked for again later). It runs in a thread of its own and never raises."""

    def __init__(self, lcu, players, busy=lambda: False, sleep=time.sleep):
        self.lcu, self.players, self.busy, self.sleep = lcu, players, busy, sleep

    def run(self):
        result = {"version": VERSION, "lookups": [], "stopped": ""}
        try:
            for player in self.players:
                result["lookups"].append(self.look_up(player))
        except Busy:
            result["stopped"] = "busy"
        except ClientGone:
            result["stopped"] = "client_gone"
        except Exception as error:      # (a test only: whatever happens, collecting goes on)
            log.exception("looking players up failed")
            result["stopped"] = "error." + re.sub(r"[^a-z]", "", type(error).__name__.lower())[:32]
        return result

    def look_up(self, player):
        name, tag = (urllib.parse.quote(part, safe="") for part in (player["name"], player["tag"]))
        answers = [self.ask("/lol-summoner/v1/summoners?name=" + urllib.parse.quote(player["name"] + "#" + player["tag"],
                                                                                   safe="")),
                   self.ask("/lol-summoner/v1/alias/lookup?gameName=%s&tagLine=%s" % (name, tag)),
                   self.ask("/player-account/aliases/v1/lookup?gameName=%s&tagLine=%s" % (name, tag))]
        found = [answer["puuid"] for answer in answers if answer["puuid"]]
        puuid = player["puuid"] or (found[0] if found else None)
        if puuid:
            for path in ("/lol-summoner/v2/summoners/puuid/%s", "/lol-summoner/v1/summoners-by-puuid-cached/%s",
                         "/lol-summoner/v1/summoner-profile?puuid=%s", "/lol-ranked/v1/ranked-stats/%s",
                         "/lol-match-history/v1/products/lol/%s/matches?begIndex=0&endIndex=1"):
                answers.append(self.ask(path % puuid))
        return {"job": player["job"], "riot_id": player["name"] + "#" + player["tag"],
                "puuid": "given" if player["puuid"] else "found" if puuid else "none", "answers": answers}

    def ask(self, path):
        """One request: what it answered (status 0: no answer in time)."""
        if self.busy():
            raise Busy()
        self.sleep(LOOKUP_GAP)
        started = time.monotonic()
        status, data = self.lcu.get(path, timeout=10)
        found = data[0] if isinstance(data, list) and data else data
        puuid = as_dict(found).get("puuid") if status == 200 else None
        return {"path": path, "status": status, "seconds": round(time.monotonic() - started, 2),
                "puuid": puuid if isinstance(puuid, str) and PUUID_RE.fullmatch(puuid) else None,
                "body": None if data is None else json.dumps(data, ensure_ascii=False)[:LOOKUP_KEPT]}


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
    when the client does not say. Then Arena's list (and Arena Bravery's, see BRAVERY_READS), a page of SGP_PAGE at a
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
        for queue in ARENA_QUEUES if random.randrange(BRAVERY_READS) == 0 else ARENA_QUEUES[:1]:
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
def secure(url):
    """Whether ArenaSweats may be asked there: over https (or on this computer, for tests)."""
    return bool(re.match(r"https://|http://(127\.0\.0\.1|localhost)(:\d+)?(/|$)", url))


class Server:
    """ArenaSweats' upload address. Match records and the upload key are all it is sent."""

    def __init__(self, url, key):
        self.url = url.rstrip("/")
        if not secure(self.url):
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

    def headers(self, said):
        """What every request to ArenaSweats carries: what the collector is doing and why (`said`), and the key."""
        headers = {"Accept": "application/json", "User-Agent": "arenasweats-collector/" + VERSION,
                   "X-Collector-State": said[0] + ("_fast" if self.fast else ""), "X-Collector-Detail": said[1]}
        if self.key:
            headers["Authorization"] = "Bearer " + self.key
        return headers

    def call(self, method, path, payload=None, timeout=30):
        """Returns (status, parsed JSON or None, seconds the server asked us to wait).
        Status 0 = unreachable; `problem` then says why."""
        self.told = (self.state, self.detail)
        headers = self.headers(self.told)
        pace = None
        if not self.hold_pace:
            pace, self.pace = self.pace, None
        if self.key and pace:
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

    def window_call(self, method, path, payload=None, limit=65536):
        """A request of the window's own: (status, parsed JSON or None); status 0 = no answer. It runs beside the
        collector, so it leaves `told`, `problem` and the pace numbers to `call`, and says again what `call` said last:
        ArenaSweats hears of a change when it would without the window."""
        headers, body = self.headers(self.told or (self.state, self.detail)), None
        if payload is not None:
            body = gzip.compress(json.dumps(payload, separators=(",", ":")).encode())
            headers.update({"Content-Type": "application/json", "Content-Encoding": "gzip"})
        try:
            status, raw, _ = request_url(self.url + path, body, headers, method, timeout=15, limit=limit)
        except NoAnswer as error:
            log.info("%s %s got no answer: %s", method, path, error)
            return 0, None
        return status, parse_json(raw)

    def me(self):
        """This install's own numbers, for the window (GET /v1/me): see window_call."""
        return self.window_call("GET", "/v1/me")

    def messages(self):
        """The conversation with ArenaSweats, for the window (GET /v1/messages): see window_call."""
        return self.window_call("GET", "/v1/messages", limit=MAX_MESSAGES_BYTES)

    def send_message(self, text, log_text=None):
        """A message the helper wrote to ArenaSweats, with the end of the log when they chose to (POST /v1/messages):
        see window_call."""
        payload = {"text": text} if log_text is None else {"text": text, "log": log_text}
        return self.window_call("POST", "/v1/messages", payload)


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
        self.region = None                 # CHINA_REGION once a client on China's servers was found (sent at sign-up)
        self.other_region = None           # the region a client not on China's servers named (see not_china)
        self.joined = False                # signed up (if new) and checked in, once a client on China's servers was found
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
        self.lookup_thread = None          # players ArenaSweats asked this install to look up (see Lookup), being looked up
        self.lookup_result = None          # ... the answers, still to be sent to ArenaSweats
        self.lookup_sending = False        # ... and on their way there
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
        # For the window, when there is one (see facts). Nothing here depends on it.
        self.listener = None               # called with facts() after each change
        self.state = self.detail = ""      # what set_state set last
        self.client_note = ""              # why the client cannot be read: "login" (found, nobody is logged in yet) or
                                           # "admin" (hidden: a yes to the administrator question is needed)
        self.resuming = False              # paused, but the client is idle again: RESUME_GRACE is running
        self.reachable = None              # whether ArenaSweats answered well the last time (None: not asked yet)
        self.full = False                  # nothing is collected, as too many matches wait to be sent (outbox_full)
        self.failed = False                # an unexpected error ended the run
        self.report_path = None            # the file a finished test run wrote
        self.beside = threading.Lock()     # held while the window's own request to ArenaSweats is on its way (see tell)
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
            self.failed = True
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
            self.notify()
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
            if "not_china" in by_lockfile:
                self.not_china()
                continue
            answered = any(result.startswith("login") for result in by_lockfile)
            if running and not answered:
                by_command_line = []
                for login in command_line_logins():         # (port, password, protocol)
                    by_command_line.append(self.try_client("the client's command line", lambda login=login: Lcu(*login)))
                    if by_command_line[-1] == "connected":
                        self.report_found("cmdline")
                        return
                if "not_china" in by_command_line:
                    self.not_china()
                    continue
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
            self.client_note = "login" if answered else ""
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
                    self.client_note = "admin"
                    self.say(both("Windows hides the League client from the collector, because League runs as "
                                  "administrator.\n         To collect: close this window, start the collector again "
                                  "and answer y to the administrator question.",
                                  "英雄联盟以管理员身份运行，所以 Windows 不让采集器看到它。\n         "
                                  "要开始采集：请关闭此窗口，重新启动采集器，在询问是否以管理员身份运行时回答 y。"), once=True)
            else:
                self.say(both("League is not open. Open League and log in: the collector starts by itself when "
                              "it sees League.",
                              "没有检测到英雄联盟客户端。请打开英雄联盟并登录，采集器检测到后会自动开始。"), once=True)
            if self.server and not self.joined:     # (no client says which server it is on yet: see join)
                self.join()
            self.heartbeat(state, ".".join(steps + ([self.admin_code] if self.admin_code else [])))
            self.sleep(10)

    def not_china(self):
        """The logged-in client is not on China's servers: nothing is read from it, nothing is sent to ArenaSweats (no
        sign-up either), and it is looked at again in 10 seconds, in case another account or client is used."""
        self.set_state("not_china")
        self.say(both("The collector only works on China's League servers. This League client is on another server "
                      "(region %s), so nothing is collected or sent." % self.other_region,
                      "采集器只能在国服使用。这个英雄联盟客户端不在国服（%s），所以不会采集或发送任何数据。" % self.other_region),
                 once=True)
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
            status, region = lcu.get("/riotclient/region-locale")
            if status != 200:
                log.info("client via %s not ready: region-locale status %s", where, status)
                return "region%d" % status
            if as_dict(region).get("region") != CHINA_REGION and not self.test_run:    # (a test run sends nothing)
                self.other_region = "%.20s" % as_dict(region).get("region")
                return "not_china"
            log.info("client via %s: account %s..., region-locale: %s", where, puuid[:8], region)
            self.region = CHINA_REGION
            if self.server and not self.joined:
                self.join()             # (before it shows that it collects: a new install may not reach ArenaSweats yet)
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
        self.idle_at = float("-inf")        # (whether you are playing is still to be asked)
        self.set_state("collecting")
        if puuid != self.me:
            if self.me is not None:
                self.leave_account()
            self.me, self.checked_me = puuid, False
            self.store = Store(os.path.join(self.data_dir, "collector-%s.db" % puuid[:8]))
            self.store.add_players([puuid], seen=0)
            self.store.retry_refused()       # offer matches the server refused before once more
        log.info("connected via %s, account %s...", path, puuid[:8])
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
            self.full = self.outbox_full()
            if self.full:
                self.upload()
                self.full = self.outbox_full()
            if self.full:
                self.notify()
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
            if not CHINA_PLATFORM_RE.fullmatch(self.platform) and not self.test_run:
                raise Fatal(both("League says this client is on China's servers, but its match list is from server %s. "
                                 "The collector stops: nothing was sent." % self.platform,
                                 "英雄联盟客户端显示在国服，但对局列表来自服务器 %s。采集器已停止，没有发送任何数据。"
                                 % self.platform, 0))
        with self.not_collecting():
            self.gate()     # nothing is read or taken on while you play (a pause hands in first: see hand_in)
        self.check_memory()     # (the one list above is read all the same: without a server, nothing can be uploaded)
        self.maybe_probe()
        self.send_lookups()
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

    def look_up(self, asked):
        """Start looking up the players ArenaSweats asked for (see Lookup), unless a lookup is under way or not sent yet.
        Each one: {"job", "name", "tag", "puuid" (or none)}; one that is not so is left out."""
        players = []
        for item in map(as_dict, as_list(asked)[:MAX_LOOKUPS]):
            job, name, tag, puuid = item.get("job"), item.get("name"), item.get("tag"), item.get("puuid")
            if (isinstance(job, str) and re.fullmatch(r"[0-9]{1,12}", job) and isinstance(name, str)
                    and 1 <= len(name) <= 64 and isinstance(tag, str) and 1 <= len(tag) <= 16
                    and (puuid is None or isinstance(puuid, str) and PUUID_RE.fullmatch(puuid))):
                players.append({"job": job, "name": name, "tag": tag, "puuid": puuid})
        if not players or not self.lcu or self.lookup_result is not None or self.lookup_sending or (
                self.lookup_thread is not None and self.lookup_thread.is_alive()):
            return
        log.info("looking up %d players ArenaSweats asked about, in the background", len(players))
        lookup = Lookup(self.lcu, players, busy=lambda: self.paused)
        self.lookup_thread = in_background(lambda: setattr(self, "lookup_result", lookup.run()))

    def send_lookups(self):
        """Send what a finished lookup (see Lookup) found to ArenaSweats."""
        if self.lookup_result is None or self.lookup_sending or not self.server:
            return
        result, self.lookup_result, self.lookup_sending = self.lookup_result, None, True
        result["platform"] = self.platform
        log.info("players looked up: %s", "; ".join("%s %s" % (entry["riot_id"], [answer["status"] for answer in
                                                                                   entry["answers"]])
                                                  for entry in result["lookups"]) + (
            ", stopped: " + result["stopped"] if result["stopped"] else ""))
        self.flights.start("lookup", lambda: self.server.call("POST", "/v1/lookup", result))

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
        elif tag == "lookup":
            self.lookup_sending = False
            log.info("the players looked up went to ArenaSweats: status %s", answer[0])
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
            self.heard(False)
            return
        self.heard(True)
        self.work_failures, self.introduced = 0, True
        del self.reports[:sent]
        self.apply_policy(work.get("policy"))
        if more:
            self.take_work(work)

    def take_work(self, work):
        """Queue what ArenaSweats handed out: matches to fetch, then match lists to read. A piece that has
        not been asked of the client when its time is nearly up is dropped (see skip_stale). Players to look up
        (see Lookup) are started on in the background."""
        self.look_up(work.get("lookups"))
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
                self.resuming = True
                self.notify()
            else:
                self.busy_at, self.idle_at, self.resuming = self.now(), float("-inf"), False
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
        self.notify()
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
                call_attention()

    def bad_key(self):
        self.server = None
        return Fatal(both("ArenaSweats did not accept the upload key. Check the key in config.json.",
                          "ArenaSweats 不接受这个上传密钥。请检查 config.json 中的密钥。", 0))

    def join(self):
        """A new install signs up, and every install checks in (a wrong key stops here, before anything is read): once a
        client on China's servers is found (its region is CHINA_REGION), or while no client can be read yet, so that
        ArenaSweats sees why an install that never finds one sends nothing. Never while the client found is another
        server's (see not_china)."""
        if not self.server.key:
            self.sign_up()
        self.refresh_policy(first=True)
        self.joined = True

    def sign_up(self):
        """A new install asks ArenaSweats for its own upload key, once, and keeps it in config.json."""
        while True:
            status, data, wait = self.server.call("POST", "/v1/register", dict(
                {"version": VERSION}, **({"region": self.region} if self.region else {})))
            key = as_dict(data).get("key")
            if status == 201 and isinstance(key, str) and KEY_RE.fullmatch(key):
                self.server.key = key
                self.heard(True)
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
        self.heard(False)
        english, chinese = why_unreachable(status, self.server.problem)
        when = (("Trying again in %d min." % minutes, "%d 分钟后重试。" % minutes) if minutes
                else ("Trying again shortly.", "稍后重试。"))
        self.say("Cannot reach ArenaSweats yet: %s. %s\n%s暂时连不上 ArenaSweats：%s。%s\n%sDetails / 详细信息: %s"
                 % (english, when[0], " " * 9, chinese, when[1], " " * 9, os.path.join(self.data_dir, "collector.log")),
                 once=True)

    def set_state(self, state, detail=""):
        """What the collector is doing now, and when it is not collecting why (a short fixed code), for the next
        request to ArenaSweats and for the window."""
        self.state, self.detail = state, detail
        if self.server:
            self.server.state, self.server.detail = state, detail
        self.notify()

    def facts(self):
        """What the window is told of this collector (see situation): plain values, as it uses them in other threads."""
        return {"state": self.state, "detail": self.detail, "note": self.client_note,
                "connected": self.lcu is not None, "idle_at": self.idle_at, "resuming": self.resuming,
                "reachable": self.reachable, "full": self.full, "work": bool(self.todo or self.flying),
                "failures": self.failures, "fast": self.fast_on,
                "matches": self.stats["matches"], "failed": self.failed, "report": self.report_path}

    def notify(self):
        """Tell the window, if there is one. It only keeps what it was told last, so nothing here waits for it."""
        if self.listener is not None:
            self.listener(self.facts())

    def heard(self, well):
        """Note for the window whether ArenaSweats answered well."""
        if well != self.reachable:
            self.reachable = well
            self.notify()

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
        numbers of pace_report up to now. If that fails, it only goes to the log: the error itself is there too.
        (Nothing while the client found is not on China's servers.)"""
        if not (self.server and self.server.key) or self.state == "not_china":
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
        alone = self.beside.acquire(timeout=1)      # (the window's own request, if one is on its way, says what was
        try:                                        # said before this: it must not be the last one ArenaSweats gets)
            status, _, _ = self.server.call("GET", "/v1/policy", timeout=5)     # not keeping the person waiting
            log.info("told ArenaSweats: %s %s (status %s)", state, detail, status)
        except Exception:
            log.exception("could not tell ArenaSweats: %s %s", state, detail)
        finally:
            if alone:
                self.beside.release()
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
        self.heard(status == 200)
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
          memory: private memory of [this program (its window and dancer included), the League client (LeagueClient),
            its window programs]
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
            path = self.report_path = write_report(self.data_dir, self.store, (self.me or "none")[:8])
            self.notify()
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


def start_new_program(command):
    """Start the new program. It has this one's name, so PyInstaller would take it for a part of this one and have it
    use the files this one unpacked, which are deleted as this one ends. PYINSTALLER_RESET_ENVIRONMENT makes it unpack
    its own. (Programs up to 0.3.12 start it without this: see start_hook.py.)"""
    subprocess.Popen(command, env=dict(os.environ, PYINSTALLER_RESET_ENVIRONMENT="1"))


def offer_update(base_url, check=None, ask=timed_input, spawn=start_new_program):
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
    if window:
        window.offered = release["version"]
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
    starts_with("updating")
    try:
        install_update(release, sys.executable)
    except (OSError, ValueError, http.client.HTTPException) as error:
        starts_with("starting")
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
        starts_with("paused")
        while game_running():
            sleep(5)
        starts_with("starting")
    return start_elevated(list(argv) + ["--elevated"])


def remove_old_program():
    """Delete the previous version left behind by an update, once it is no longer running."""
    try:
        if os.path.exists(sys.executable + ".old"):
            os.remove(sys.executable + ".old")
    except OSError:
        pass


def read_config(folder):
    """config.json beside the program may hold: server, key, league_dir, admin (true: the person chose to have it start
    as administrator, see ask_admin), and the window's choices: lang ("en" or "zh"), dancer_on (see wants_dancer),
    dancer (a champion's id), dancer_at (where it was dragged to, see DesktopDancer) and dancers_dir (see --dancers-dir).
    Raises OSError or ValueError when it is there and cannot be used."""
    try:
        with open(os.path.join(folder, "config.json"), "r", encoding="utf-8-sig") as handle:
            config = json.load(handle)
    except FileNotFoundError:
        return {}
    if not isinstance(config, dict):
        raise ValueError("it does not hold settings")
    return config


def load_config(folder):
    """read_config, but empty when it cannot be used."""
    try:
        return read_config(folder)
    except (OSError, ValueError):
        return {}


def write_file(path, data):
    """Write a whole file, or leave the one that is there as it was: the new one only gets its name once all of it is
    on the disk. Windows refuses that while another program, such as a virus scanner, reads the one that is there: then
    it is tried again for a second."""
    part = "%s.%d.part" % (path, threading.get_ident())
    try:
        with open(part, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        for left in reversed(range(11)):
            try:
                os.replace(part, path)
                break
            except PermissionError:
                if not left:
                    raise
                time.sleep(0.1)
    finally:
        if os.path.exists(part):
            os.remove(part)


config_lock = threading.Lock()      # the window saves its choices while the collector may save its key


def save_config(careful=False, **values):
    """Keep `values` in config.json beside the program; a value of None removes that setting. `careful` (for the window's
    choices): when config.json is there and cannot be read, it stays as it is, as the key in it is worth more."""
    folder = program_dir()
    try:
        with config_lock:
            config = read_config(folder) if careful else load_config(folder)
            config.update(values)
            config = {name: value for name, value in config.items() if value is not None}
            write_file(os.path.join(folder, "config.json"),
                       json.dumps(config, indent=2, ensure_ascii=False).encode())
    except (OSError, ValueError) as error:
        log.warning("could not save config.json: %s", error)
        call_attention()
        reason = getattr(error, "strerror", None) or error
        print(both("Could not save config.json beside the program (%s). The collector carries on, but next time\n"
                   "it will not remember this. Move ArenaSweatsCollector.exe into a folder of its own that you can\n"
                   "write to."
                   % reason,
                   "无法在程序旁边保存 config.json（%s）。采集器会继续运行，但下次启动时不会记得这次的设置。"
                   "请把 ArenaSweatsCollector.exe 移到一个你可以写入的单独文件夹。" % reason, 0))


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
    """Whether somebody can answer the start-up questions: in the collector's window, or in a console."""
    return window is not None or bool(sys.stdin and sys.stdin.isatty())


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


# ---------------------------------------------------------------------------
# The window: what the collector is doing, what it has collected, the start-up questions and, behind "?", the lines a
# console would show. And the dancer: a champion in a corner of the desktop. tkinter, from the standard library, is
# only loaded for the window.
# ---------------------------------------------------------------------------
window = None           # the collector's window while it is open (Window); None: the console
windows_made = []       # kept to the end: Tk ends the whole program when a window is cleaned up in another thread
TICK_MS = 500           # how often the window looks at what the collector told it
ME_SECONDS = 60         # how often it asks ArenaSweats for this install's numbers (GET /v1/me) at most,
ME_LOOK_SECONDS = 2     # ... and how often it looks whether it is time
FAILING_AFTER = 3       # match-history requests failed in a row before it says that the client does not reply
WARM_SECONDS = 600      # with nothing collected yet, it says "warming up" for this much of collecting at most
CLEAR_SECONDS = 30      # the dancer goes when the client has not said for this long that you are not playing
STUCK_SECONDS = 3       # the window's or the dancer's thread that does not come round for this long is stuck (Window.watch)
CHART_MINUTES = 360     # minutes in the chart: the last 6 hours, also from before a restart (Rates.load)
CHART_COLUMN = 3        # minutes in each of its columns, which are a unit wide: 120 of them
KEPT_MINUTES = CHART_MINUTES + 60   # (an hour more is kept: the oldest points need the minutes before them)
AVERAGE_MINUTES = 15    # what the chart and its number show: the average of the last ones in which it collected
SCALES = (10, 20, 50, 100, 200, 500, 1000, 2000, 5000)     # the chart's heights, in matches a minute
KEEP_CHART_SECONDS = 300    # how often (at most) the chart's minutes are kept in the data folder, and as it closes
# The face on the LCD: a new one comes after so many hours of collecting on this PC, over all runs, and never goes.
FACES = ("smile", "grin", "cool", "fire", "stars", "hearts", "party", "crown", "diamond", "goat")
FACE_HOURS = (0, 1, 6, 24, 72, 168, 336, 720, 1440, 3000)   # from which each of FACES is shown
FAST_COUNTS = 3         # a second of collecting in fast mode counts as this many
DRAWER = 222            # the window is this much wider (in units) while the log is out (Window.toggle_log)
COPIED_SECONDS = 2      # the log's COPY key says COPIED for this long
MESSAGE_CHARACTERS = 1000   # the longest message to ArenaSweats
MESSAGE_LOG = 60000     # the most of the log a message takes along: its last this many characters
MAX_MESSAGES_BYTES = 1024 * 1024    # the most of GET /v1/messages that is read (50 of 1,000 Chinese characters: 300 KB)

# What the window says. For each state: its light ("go": it collects; "wait": it waits by itself, and nothing needs
# doing; "act": you have to do something), what the dancer does ("dance", "death" again and again, None: it is not
# there), then the words and the line under them, in English and in Chinese. It collects in those with "dance".
STATES = {
    "starting": ("wait", None, "STARTING", "", "正在启动", ""),
    "updating": ("wait", None, "UPDATING", "", "正在更新", ""),
    "asking": ("wait", None, "YES OR NO?", "", "请选择", ""),
    "first": ("go", "dance", "WARMING UP", "", "准备中", ""),
    "collecting": ("go", "dance", "COLLECTING", "", "采集中", ""),
    "fast": ("go", "dance", "FAST MODE", "", "快速采集中", ""),
    "paused": ("wait", None, "PAUSED", "", "已暂停", ""),
    "paused_back": ("act", None, "PAUSED", "BACK TO THE LOBBY", "已暂停", "请回到房间"),
    "not_ready": ("wait", None, "LEAGUE LOADING", "", "客户端未就绪", ""),
    "no_league": ("act", "death", "OPEN LEAGUE", "", "请打开英雄联盟", ""),
    "login": ("act", "death", "LOG IN", "", "请登录", ""),
    "no_client": ("wait", None, "FINDING LEAGUE", "", "正在连接客户端", ""),
    "not_china": ("act", "death", "CHINA ONLY", "NOTHING IS SENT", "仅限国服", "不会发送数据"),
    "admin": ("act", "death", "NEEDS ADMIN", "REOPEN, CLICK YES", "需要管理员", "重新打开，选“是”"),
    "failing": ("wait", "death", "NO REPLY YET", "", "客户端无响应", ""),
    "offline": ("wait", "death", "OFFLINE", "", "离线", ""),
    "switched_off": ("wait", None, "ON A BREAK", "", "暂时停用", ""),
    "retrying": ("wait", "death", "TRYING AGAIN", "", "稍后重试", ""),
    "stopped": ("act", "death", "STOPPED", "RESTART REQUIRED", "已停止", "需要重新启动"),
    "failed": ("act", "death", "STOPPED", "SEE THE LOG", "已停止", "请查看日志"),
    "test_done": ("act", "death", "TEST DONE", "SEND US THE FILE", "测试完成", "把文件发给我们"),
}
NEWS = {"en": "SEE THE LOG", "zh": "请查看日志"}     # the line when there is something to read (call_attention)
WANTS_READING = ("failed", "stopped", "test_done")   # the states in which the log says what to do (its key is red)
# The start-up questions: what Enter answers (as in the console), then in each language the title and up to three lines.
# (The update's is which version it is and which comes.)
QUESTIONS = {
    "admin": ("n", {"en": ("RUN AS ADMIN?", "LEAGUE IN CHINA NEEDS IT.", "YES IS REMEMBERED."),
                    "zh": ("管理员运行？", "国服英雄联盟需要。", "选“是”会被记住。")}),
    "update": ("y", {"en": ("UPDATE NOW?", "%s > %s", ""), "zh": ("现在更新？", "%s > %s", "")}),
    "fast": ("n", {"en": ("FAST MODE?", "COLLECTS " + FAST_SPEEDUP + "X FASTER, BUT IT'S", "EXPERIMENTAL. USE A SPARE",
                          "ACCOUNT, NOT YOUR MAIN."),           # (admin's pick, 9 Dec 2026; the console says FAST_WARNING)
                   "zh": ("开快速模式？", "采集速度快 %s 倍，" % FAST_SPEEDUP, "但这是实验性功能。", "请用小号，不要用主号。")})}
# What the window says, in the pixel letters (in capitals) and on its pages. The messages page's lines about sending
# and loading are named as Window.messages_said says. ({...}: filled in where they are used.)
WORDS = {
    "en": {"title": "ArenaSweats collector", "collected": "COLLECTED", "in": "MATCHES IN", "all": "ALL TIME",
           "best": "BEST DAY", "rate": "/MIN", "dancer": "DANCER", "switch": "中",
           "yes": "YES", "no": "NO", "help": "HELP", "back": "BACK", "log": "LOG >", "log_title": "LOG",
           "copy": "COPY", "copied": "COPIED", "message": "MESSAGE ARENASWEATS", "message_us": "MESSAGE US",
           "replies": ("1 NEW REPLY", "%d NEW REPLIES"), "messages": "MESSAGES", "send": "SEND",
           "hint": "Click the dancer to change it. Drag to move it.", "click": ("CLICK TO SWAP", "DRAG TO MOVE"),
           "about": "Reads Arena match history from your own League client, read-only, and shares it with ArenaSweats.\n"
                    "Open source, MIT licence: ",
           "faces": "Faces: you have collected for {hours} hours (fast mode counts {fast} times). The next face comes "
                    "at {next} hours.",
           "last_face": "Faces: you have collected for {hours} hours (fast mode counts {fast} times). You have every "
                        "face.",
           "trouble": "Something wrong? Click MESSAGE ARENASWEATS and tick Attach my log, or click LOG, then COPY, and "
                      "paste it to us.",
           "first": "Write to us about anything: a problem, a question, an idea. We read every message and reply here.",
           "attach": "Attach my log (helps us fix problems)", "you": "You", "us": "ArenaSweats",
           "sending": "Sending...", "sent": "Sent. We will reply here.", "empty": "Write something first.",
           "too_long": "Too long: {count} characters. At most {most}.",
           "limit": "You can send up to {most} messages a day. Please try again tomorrow.",
           "offline": "Can't reach ArenaSweats right now. Please try again later.",
           "not_yet": "Not connected to ArenaSweats yet. Please try again in a minute.",
           "refused": "ArenaSweats did not take it (error {status}). Please try again later.",
           "demo": "This is a demo: nothing is sent.", "loading": "Loading...",
           "unloaded": "Can't load the messages right now. They come once ArenaSweats can be reached."},
    "zh": {"title": "ArenaSweats 采集器", "collected": "采集场数", "in": "用时", "all": "总计", "best": "单日最高",
           "rate": "场/分", "dancer": "小人", "switch": "EN", "yes": "是", "no": "否", "help": "帮助", "back": "返回",
           "log": "日志 >", "log_title": "日志", "copy": "复制", "copied": "已复制", "message": "给 ARENASWEATS 留言",
           "message_us": "留言", "replies": ("1 条新回复", "%d 条新回复"), "messages": "留言", "send": "发送",
           "hint": "点击小人可以更换，拖动可以移动。",
           "click": ("点击切换",),
           "about": "从你自己的英雄联盟客户端读取斗魂竞技场的对局记录（只读不改），并分享给 ArenaSweats。\n"
                    "开源，MIT 许可证：",
           "faces": "表情：你已经采集了 {hours} 小时（快速模式按 {fast} 倍计算）。采集满 {next} 小时会出现下一个表情。",
           "last_face": "表情：你已经采集了 {hours} 小时（快速模式按 {fast} 倍计算）。你已经拥有全部表情。",
           "trouble": "遇到问题？点击“给 ARENASWEATS 留言”并勾选“附上我的日志”；或者点击“日志”，再点“复制”，"
                      "然后粘贴发给我们。",
           "first": "有什么都可以写给我们：遇到的问题、疑问或想法。每条留言我们都会看，并在这里回复。",
           "attach": "附上我的日志（帮助我们解决问题）", "you": "你", "us": "ArenaSweats",
           "sending": "正在发送……", "sent": "已发送。我们会在这里回复。", "empty": "请先写点内容。",
           "too_long": "太长了：{count} 个字，最多 {most} 个字。", "limit": "每天最多发送 {most} 条留言，请明天再试。",
           "offline": "暂时连不上 ArenaSweats，请稍后再试。", "not_yet": "还没有连接到 ArenaSweats，请过一会儿再试。",
           "refused": "ArenaSweats 没有收下这条留言（错误 {status}），请稍后再试。", "demo": "这是演示：不会发送任何内容。",
           "loading": "正在加载……", "unloaded": "暂时无法加载留言，连上 ArenaSweats 后就会显示。"}}
MESSAGES_A_DAY = 10     # ArenaSweats takes at most this many messages a day from one collector (then it answers 429)
RIOT_NOTICE = (
    "ArenaSweats isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot Games or anyone "
    "officially involved in producing or managing Riot Games properties. Riot Games, and all associated properties are "
    "trademarks or registered trademarks of Riot Games, Inc. The dancing champions are Riot Games' art.",
    "ArenaSweats 未获得 Riot Games 的认可，不代表 Riot Games 或任何正式参与制作或管理 Riot Games 产品的人员的观点或意见。"
    "Riot Games 及所有相关产品均为 Riot Games, Inc. 的商标或注册商标。跳舞的英雄是 Riot Games 的美术作品。")
DEMO_STATES = tuple(name for name in STATES if name != "asking") + tuple("ask_" + kind for kind in QUESTIONS)
# The pauses that end by themselves, as phase_code gives them. The others end once you are back in the lobby or on the
# home screen. (phase_status_...: the client does not say whether you are playing.)
PASSING = {phase_code(200, phase) for phase, (_, _, ends) in PAUSE_STATES.items() if ends != "back"}


def situation(facts):
    """What the window says (a key of STATES) about a Collector that runs, from its facts()."""
    state, detail = facts["state"], facts["detail"]
    if not facts["connected"]:
        if facts["note"] and state in ("waiting_for_client", "client_unreachable"):
            return facts["note"]
        if state == "starting" and facts["reachable"] is False:
            return "offline"            # (up to 0.4.0 it signed up with ArenaSweats before it looked for League)
        # (no_client also as the client has just closed or stopped answering: it is looked for again within 10 seconds)
        return {"starting": "starting", "retrying": "retrying", "waiting_for_client": "no_league",
                "not_china": "not_china"}.get(state, "no_client")
    if state == "paused":
        if facts["resuming"] or detail in PASSING:
            return "paused"
        return "not_ready" if detail.startswith("phase_status_") else "paused_back"
    if facts["reachable"] is False and (facts["full"] or not facts["work"]):
        return "offline"                # (until then it goes on with what ArenaSweats handed out, and keeps the matches)
    if state == "switched_off" or facts["full"]:
        return "switched_off"
    if facts["failures"] >= FAILING_AFTER:
        return "failing"
    return "fast" if facts["fast"] else "collecting"        # (lists_paused too: only up to 0.3.12, see MemoryLimit)


def starts_with(name):
    """Before there is a Collector: what the window, if there is one, says (a key of STATES)."""
    if window:
        window.begins = name


def asking(kind):
    """How a start-up question (a key of QUESTIONS) is asked: in the window when there is one, else in the console."""
    return {"ask": window.asker(kind)} if window else {}


def call_attention():
    """There is something to read in the log: the window, if there is one, says so until it is read (Window.unread)."""
    if window:
        window.unread = True


def data_folder(opts):
    """Where collected data, the log and the dancers are kept: --data-dir, or "data" beside the program."""
    return os.path.abspath(opts.data_dir or os.path.join(program_dir(), "data"))


def is_whole(value, low, high):
    return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high


def read_me(data):
    """(all matches this install has sent, the most on one day) from GET /v1/me. None for a number that is missing
    (the best day, from an older ArenaSweats) or that cannot be right."""
    return tuple(value if is_whole(value, 0, 10 ** 12) else None
                 for value in (as_dict(data).get("total"), as_dict(data).get("best_day")))


def read_newest(data):
    """The id of the newest message from ArenaSweats to this install (0: there is none) from GET /v1/me. None from an
    older ArenaSweats, or when it cannot be right."""
    value = as_dict(data).get("newest_from_us")
    return value if is_whole(value, 0, 2 ** 53) else None


Message = namedtuple("Message", "id at sender text")    # in the conversation with ArenaSweats; sender: "you" or "us"


def read_messages(data):
    """[Message], oldest first, from GET /v1/messages. Raises ValueError when it is not such a list."""
    items = as_dict(data).get("messages")
    if not isinstance(items, list) or len(items) > 1000:
        raise ValueError("it holds no list of messages")
    messages = [Message(*(as_dict(item).get(name) for name in ("id", "at", "from", "text"))) for item in items]
    for one in messages:
        if not (is_whole(one.id, 1, 2 ** 53) and is_whole(one.at, 0, 2 ** 34) and one.sender in ("you", "us")
                and isinstance(one.text, str) and len(one.text) <= 100000):
            raise ValueError("a message that cannot be right: %.200r" % (one,))
    return sorted(messages, key=lambda one: one.id)


def face_level(seconds):
    """Which of FACES is shown after this much collecting (seconds, fast mode counted FAST_COUNTS times)."""
    return max(number for number, hours in enumerate(FACE_HOURS) if seconds >= hours * 3600)


class Rates:
    """The run's length and matches, and the chart: each whole minute's matches, or None (a gap) when it collected for
    less than half of it, for the last CHART_MINUTES, also from before a restart (load). A helper's matches come in
    bursts, so the chart and the number beside it show the average of the last AVERAGE_MINUTES in which it collected
    (gaps are left out: after a game it goes on from before it). And how long it has collected on this PC over all runs
    (`lifetime`, for the face: see FACE_HOURS), which is kept with the chart."""

    def __init__(self):
        self.minutes = deque(maxlen=KEPT_MINUTES)
        self.whole = 0                  # whole minutes that were ever in it (each column stays where it is till it goes)
        self.ended = None               # when the last whole minute ended (time.time())
        self.matches = self.seconds = self.collected_for = 0    # (seconds: pauses included)
        self.lifetime = 0               # seconds it collected on this PC, ever (a second in fast mode: FAST_COUNTS)
        self.part = self.part_on = self.part_matches = 0        # the minute that is not whole yet: how much of it has
                                                                # passed, how much of that it collected, its matches
        self.top, self.low_since = SCALES[0], None              # the chart's height, and since when the line stays low

    def step(self, passed, matches, collecting, fast=False):
        """`passed` seconds have gone by. There are `matches` now, and it is collecting or not (`fast`: in fast mode)."""
        collecting = collecting and passed < 120        # (after more than that, the PC has slept)
        if collecting:
            self.lifetime += passed * (FAST_COUNTS if fast else 1)
        new, self.matches = matches - self.matches, matches
        self.part_matches += new
        while passed > 0:
            part = min(passed, 60 - self.part)
            passed -= part
            self.seconds += part
            self.part += part
            if collecting:
                self.part_on += part
                self.collected_for += part
            if self.part >= 60:
                self.minutes.append(self.part_matches if self.part_on >= 30 else None)
                self.whole, self.ended = self.whole + 1, time.time()
                self.part = self.part_on = self.part_matches = 0

    def averages(self):
        """Each whole minute's point: the average of the last AVERAGE_MINUTES in which it collected (None: a gap)."""
        last, total, points = deque(), 0, []
        for count in self.minutes:
            if count is not None:
                last.append(count)
                total += count
                if len(last) > AVERAGE_MINUTES:
                    total -= last.popleft()
            points.append(None if count is None else total / len(last))
        return points

    def now(self):
        """The same average now: the minute that is not whole yet counts for as much of it as it collected. None until
        that is a minute."""
        counts = [count for count in self.minutes if count is not None][-(AVERAGE_MINUTES - 1):]
        weight = len(counts) + self.part_on / 60
        return (sum(counts) + self.part_matches) / weight if weight >= 1 else None

    def columns(self, live):
        """The chart's columns, oldest first: each its last minute's point that is not a gap (None: only gaps). The last
        one is the minute now: `live` (None: it does not collect now). So a column shows what the number beside the
        chart said as its minutes ended, and stays as it is from then on."""
        count, points = CHART_MINUTES // CHART_COLUMN, self.averages()
        first = self.whole - len(points) - (self.whole // CHART_COLUMN - count + 1) * CHART_COLUMN  # (its column's minute)
        columns = [None] * count
        for number, point in enumerate(points):
            column = (first + number) // CHART_COLUMN
            if point is not None and 0 <= column < count:
                columns[column] = point
        if live is not None:
            columns[-1] = live
        return columns

    def scale(self, most):
        """The chart's height for a line that goes up to `most`: up a step at once when the line would go over it, and
        down only once the line has stayed under half of it for 30 minutes."""
        if most > self.top or (self.low_since is not None and self.seconds - self.low_since >= 1800):
            self.top, self.low_since = next((step for step in SCALES if step >= most), SCALES[-1]), None
        elif most >= self.top / 2:
            self.low_since = None
        elif self.low_since is None:
            self.low_since = self.seconds
        return self.top

    def save(self, path):
        """Keep the chart's minutes, and how long it has collected. Raises OSError."""
        write_file(path, json.dumps({"version": 1, "ended": self.ended, "minutes": list(self.minutes),
                                     "collected": int(self.lifetime)}).encode())

    def load(self, path):
        """What save kept: how long it has collected (0 when that is not there, or cannot be right), and the minutes,
        with the time since then as a gap. None of those when they are not there, or cannot be right (also when the clock
        was put back)."""
        try:
            with open(path, "rb") as handle:
                data = json.loads(handle.read(64 * 1024))
        except (OSError, ValueError):
            return
        collected = as_dict(data).get("collected")
        self.lifetime = collected if is_whole(collected, 0, 10 ** 12) else 0
        try:
            minutes, since = data["minutes"], (time.time() - data["ended"]) / 60
        except (KeyError, TypeError):
            return
        if data.get("version") != 1 or not isinstance(minutes, list) or len(minutes) > KEPT_MINUTES or not all(
                count is None or is_whole(count, 0, 100000) for count in minutes) or not 0 <= since < CHART_MINUTES:
            return
        self.minutes.extend(minutes + [None] * int(since))
        self.whole, self.ended = len(self.minutes), time.time()


class DemoMinutes:
    """Made-up matches a minute for the demo, shaped like those of a helper who collected for 3 days: about 20 in the
    middle, mostly 10 to 50 for 5 minutes, rarely over 140, the hour's average mostly 13 to 27 (now and then a quiet
    or a fast hour), and now and then a game of 20 to 40 minutes, in which it does not collect."""

    def __init__(self, dice):
        self.dice, self.minute, self.hour, self.drift = dice, 0, 20.0, 0.0
        self.special = self.burst = 1
        self.game, self.next_game = 0, dice.randint(40, 150)

    def next(self, games=True):
        """A minute's matches, or None (a game)."""
        dice = self.dice
        if self.minute % 60 == 0:
            self.hour = min(25.0, max(14.0, self.hour * math.exp(dice.gauss(0, 0.15))))
            rare = dice.random()
            self.special = 0.03 if rare < 0.015 else 2.4 if rare > 0.985 else 1
        if self.minute % 5 == 0:                # (each 5 minutes follow on from those before, with a burst now and then)
            self.drift = 0.65 * self.drift + dice.gauss(0, 0.3)
            self.burst = 2.9 if dice.random() < 0.14 else 1
        self.minute += 1
        if games and self.minute >= self.next_game:
            self.game, self.next_game = dice.randint(20, 40), self.minute + dice.randint(60, 150)
        if self.game and games:
            self.game -= 1
            return None
        rate = min(140.0, self.hour * self.special * self.burst * math.exp(self.drift))
        return max(0, round(dice.gauss(rate, rate ** 0.5)))


# ---- the dancer -------------------------------------------------------------------------------------------------
# ArenaSweats serves a manifest at DANCERS + "manifest.json":
#   {"version": 2, "champions": [{"id": "Teemo", "name_en": "Teemo", "name_zh": "提莫", "file": "Teemo.dancer",
#     "bytes": 1112068, "sha256": "3647df..."}]}
# Only the chosen champion's file is downloaded, and kept in the data folder. It is checked against its size and
# SHA-256 whenever it is read. None of them is in this program or its repository.
DANCERS = "/dancers/"
MAX_DANCER_BYTES = 8 * 1024 * 1024
MAX_DANCER_PIXELS = 40 * 1024 * 1024    # of all a champion's frames together (a byte each)
MAX_DANCERS = 5000                      # entries in the manifest (champions, and their skins as entries of their own)
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MANIFEST_SECONDS = 24 * 3600            # ArenaSweats is asked for the manifest at most once a day
DANCERS_AHEAD = 8                       # the next ones in the bag, downloaded ahead (see Window.fetch_ahead)
KEPT_DANCERS = 12                       # champions' files kept in the data folder at most (the oldest others go)
DOWNLOAD_SECONDS = 2                    # downloads of dancers: one at a time, at least this long apart, and at most
DOWNLOADS_A_DAY = 200                   # ... this many in a day (but the first), however often it is clicked
SWITCH_SECONDS = 1.0                    # clicks change the champion at most this often (Window.switch_pending)
FETCH_SECONDS = 10                      # how often the dancers' own thread looks whether there is something to do,
FETCH_AGAIN_SECONDS = 3600              # ... and at most this long after a round that failed (twice as long each time)
Champion = namedtuple("Champion", "id name_en name_zh file bytes sha256")       # one in the manifest
Dancer = namedtuple("Dancer", "width height scenes colours pixels")             # what is in its file: see read_dancer
Scene = namedtuple("Scene", "fps hold frames")      # hold: seconds the last frame stays; frames: (x, y, width, height, start)


def read_manifest(data):
    """[Champion] from a dancers' manifest, checked. Raises ValueError when it is not one."""
    champions = [Champion(*(as_dict(item).get(name) for name in Champion._fields))
                 for item in as_list(as_dict(data).get("champions"))[:MAX_DANCERS]]
    if as_dict(data).get("version") != 2 or not champions or not all(
            all(isinstance(text, str) for text in (one.id, one.name_en, one.name_zh, one.file, one.sha256))
            and re.fullmatch(r"[A-Za-z0-9_]{1,40}", one.id) and re.fullmatch(r"[A-Za-z0-9_]{1,64}\.dancer", one.file)
            and all(0 < len(name) <= 40 and name.isprintable() for name in (one.name_en, one.name_zh))
            and is_whole(one.bytes, 1, MAX_DANCER_BYTES) and re.fullmatch(r"[0-9a-f]{64}", one.sha256)
            for one in champions):
        raise ValueError("the dancers' manifest is not usable")
    return champions


def gunzip(data, limit):
    """What gzip packed into `data`, of at most `limit` bytes. Raises ValueError."""
    unpacker = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        out = unpacker.decompress(data, limit + 1)
    except zlib.error as error:
        raise ValueError("the packed manifest is damaged: %s" % error) from None
    if len(out) > limit or not unpacker.eof:
        raise ValueError("the packed manifest is too large or cut off")
    return out


def dancers_on_offer(folder, base, kept):
    """[Champion]: from `folder` (--dancers-dir) when given, else from ArenaSweats at `base`, at most once a day. The
    manifest is kept in the folder `kept`, and the last good one is used without `base` (the demo), within the day,
    and when ArenaSweats does not answer well. It is the one way to the manifest. Raises OSError or ValueError."""
    path = os.path.join(folder or kept, "manifest.json")
    fresh = os.path.isfile(path) and 0 <= time.time() - os.path.getmtime(path) < MANIFEST_SECONDS
    if not folder and not fresh:
        try:
            if not base:
                raise ValueError("none are kept on this computer")
            status, body, headers = request_url(
                base + DANCERS + "manifest.json", timeout=30, limit=MAX_MANIFEST_BYTES + 1,
                headers={"User-Agent": "arenasweats-collector/" + VERSION, "Accept-Encoding": "gzip"})
            if status != 200:
                raise ValueError("ArenaSweats answered with status %d" % status)
            if (headers.get("Content-Encoding") or "").lower() == "gzip":
                body = gunzip(body, MAX_MANIFEST_BYTES)
            if len(body) > MAX_MANIFEST_BYTES:
                raise ValueError("the manifest is too large")
            champions = read_manifest(parse_json(body))
        except (OSError, ValueError):
            if not os.path.isfile(path):
                raise
        else:
            os.makedirs(kept, exist_ok=True)
            write_file(path, body)
            return champions
    with open(path, "rb") as handle:
        return read_manifest(parse_json(handle.read().decode("utf-8-sig")))


def check_dancer(champion, packed):
    """Raise ValueError unless `packed` is the file the manifest names."""
    if len(packed) != champion.bytes or hashlib.sha256(packed).hexdigest() != champion.sha256:
        raise ValueError("%s is not the file its manifest names" % champion.file)


def dancer_path(champion, folder, base, kept):
    """Where a champion's file is (see dancers_on_offer). When `kept` does not hold the one the manifest names, it is
    downloaded, and checked before it is kept. Raises OSError or ValueError when there is none."""
    path = os.path.join(folder or kept, champion.file)
    if not folder:
        try:
            with open(path, "rb") as handle:
                check_dancer(champion, handle.read(champion.bytes + 1))
        except (OSError, ValueError):
            if not base:
                raise
            status, body, _ = request_url("%s%s%s?v=%s" % (base, DANCERS, champion.file, champion.sha256[:12]),
                                          headers={"User-Agent": "arenasweats-collector/" + VERSION},
                                          limit=champion.bytes + 1)
            if status != 200:
                raise ValueError("%s: ArenaSweats answered with status %d" % (champion.file, status))
            check_dancer(champion, body)
            os.makedirs(kept, exist_ok=True)
            write_file(path, body)
    return path


def read_dancer(path, champion):
    """A champion's frames from its file, checked (see check_dancer). A frame is a rectangle in the champion's box, one
    byte per pixel (which of 256 colours), from `start` on in `pixels`; a colour is blue, green, red, alpha, the first
    three already multiplied by alpha. Raises OSError, EOFError, lzma.LZMAError, KeyError, TypeError or ValueError when
    it cannot be used."""
    with open(path, "rb") as handle:
        packed = handle.read(champion.bytes + 1)
    check_dancer(champion, packed)
    with lzma.open(io.BytesIO(packed)) as source:
        data = json.loads(source.readline(1 << 20))
        width, height, scenes, total = data["width"], data["height"], {}, 0
        if not (data["version"] == 1 and 16 <= width <= 1024 and 16 <= height <= 1024):
            raise ValueError("%s is not a dancer this version can show" % champion.file)
        for name in ("dance", "death"):
            scene = data["scenes"][name]
            if not (1 <= scene["fps"] <= 60 and 0 <= scene["hold"] <= 30 and 1 <= len(scene["frames"]) <= 1000):
                raise ValueError("%s: its %s is not usable" % (champion.file, name))
            for x, y, wide, high, start in scene["frames"]:
                if not (0 <= x < x + wide <= width and 0 <= y < y + high <= height and
                        0 <= start <= MAX_DANCER_PIXELS - wide * high):
                    raise ValueError("%s: a frame of its %s is not usable" % (champion.file, name))
                total = max(total, start + wide * high)
            scenes[name] = Scene(scene["fps"], scene["hold"], scene["frames"])
        colours, pixels, at = source.read(1024), bytearray(total), 0
        while at < total:               # (a piece at a time, so that they are never in memory twice)
            piece = source.read(min(1 << 20, total - at))
            if not piece:
                raise ValueError("%s ends too early" % champion.file)
            pixels[at:at + len(piece)] = piece
            at += len(piece)
    return Dancer(width, height, scenes, colours, pixels)


def wants_dancer(config):
    """Whether the dancer was switched on, from config.json: it is off until somebody does that. Where neither on nor off
    was kept, a champion or a place was: only somebody who had it on could choose one."""
    on = config.get("dancer_on")
    return on if isinstance(on, bool) else bool(config.get("dancer") or config.get("dancer_at"))


def bag_next(names, place, count, skip=()):
    """The next `count` of `names` in the bag after `place`, with their places: [(name, place)]. The bag goes through
    every name before any comes again, in an order of its own each round. A place is (the round's seed, the name's key
    in it): a name's key is a hash of the seed and the name, so a name that is gone is left out, and a new one joins in
    where its key is. So only a place is kept (config.json: dancer_bag), however many there are."""
    seed, after, found = place[0], place[1], []
    for _ in range(3):                  # (this round and the next are enough; a third when it has only names to skip)
        for key, name in bag_order(seed, tuple(names)):
            if key > after and name not in skip and len(found) < count and name not in [one for one, _ in found]:
                found.append((name, (seed, key)))
        if len(found) >= count:
            break
        seed, after = hashlib.sha256(seed.encode()).hexdigest()[:16], ""        # (the next round, in another order)
    return found


@functools.lru_cache(4)
def bag_order(seed, names):
    """A round of the bag: [(key, name)] in order. (Worked out once for a round, as there may be thousands.)"""
    return sorted((hashlib.sha256((seed + "/" + name).encode()).hexdigest(), name) for name in names)


def read_bag(value):
    """The bag's place as config.json keeps it, or the start of a new bag."""
    good = isinstance(value, list) and len(value) == 2 and all(isinstance(part, str) for part in value) and \
        re.fullmatch(r"[0-9a-f]{16}", value[0]) and re.fullmatch(r"(|[0-9a-f]{64})", value[1])
    return tuple(value) if good else ("%016x" % random.getrandbits(64), "")


def read_place(value):
    """Where the dancer was dragged to, (x, y), as it is kept in config.json. None: nowhere, or it cannot be right."""
    good = isinstance(value, list) and len(value) == 2 and all(is_whole(part, -10 ** 5, 10 ** 5) for part in value)
    return tuple(value) if good else None


def typed(library, *functions):
    """A library of Windows', with what these functions give and take: (name, what it gives, *what it takes)."""
    for name, result, *takes in functions:
        function = getattr(library, name)
        function.restype, function.argtypes = result, takes
    return library


class Enlarger:
    """Windows' own imaging (WIC), which enlarges a picture smoothly: a frame takes it 0.2 to 0.4 ms. For one thread."""
    # IWICImagingFactory's class and interface, and the pixels: blue, green, red, alpha, already multiplied by alpha.
    KIND, FACTORY, PIXELS = (struct.pack("<IHH", *start) + bytes.fromhex(end) for start, end in (
        ((0xCACAF262, 0x9370, 0x4615), "a13b9f5539da4c0a"), ((0xEC5EC8A9, 0xC395, 0x4314), "9c7754d7a935ff70"),
        ((0x6FDDC324, 0x4E03, 0x4BFE), "b1853d77768dc910")))

    def __init__(self):
        def method(number, name, *takes):           # by its number in its interface (wincodec.h); raises OSError
            return ctypes.WINFUNCTYPE(ctypes.HRESULT, *takes)(number, name)
        size, anything = wintypes.UINT, ctypes.c_void_p
        self.from_memory = method(20, "CreateBitmapFromMemory", size, size, anything, size, size, anything, anything)
        self.new_scaler = method(11, "CreateBitmapScaler", anything)
        self.initialize = method(8, "Initialize", anything, size, size, ctypes.c_int)
        self.copy = method(7, "CopyPixels", anything, size, size, anything)
        self.release = ctypes.WINFUNCTYPE(wintypes.ULONG)(2, "Release")
        self.ole, self.factory = ctypes.OleDLL("ole32"), ctypes.c_void_p()
        self.ole.CoInitializeEx(None, 0)
        self.ole.CoCreateInstance(self.KIND, None, 1, self.FACTORY, ctypes.byref(self.factory))

    def enlarge(self, source, wide, high, zoom, target, across, room):
        """Enlarge `wide` x `high` pixels at `source` by `zoom` quarters, to the address `target`, where a row takes
        `across` bytes and `room` bytes are left."""
        bitmap, scaler = ctypes.c_void_p(), ctypes.c_void_p()
        try:
            self.from_memory(self.factory, wide, high, self.PIXELS, 4 * wide, 4 * wide * high, source, ctypes.byref(bitmap))
            self.new_scaler(self.factory, ctypes.byref(scaler))
            self.initialize(scaler, bitmap, wide * zoom // 4, high * zoom // 4, 1)          # (1: linear)
            self.copy(scaler, None, across, room, target)
        finally:
            for made in (scaler, bitmap):
                if made:
                    self.release(made)

    def close(self):
        if self.factory:
            self.release(self.factory)
        self.ole.CoUninitialize()


class Sheet:
    """One window of the dancer's, and the picture in it, for one champion at one size. Neither ever changes its size."""
    window = bitmap = None

    def __init__(self, dancer, size, zoom):
        self.dancer, self.size, self.zoom = dancer, size, zoom
        self.tables = [dancer.colours[channel::4] for channel in range(4)]
        self.room = bytearray(4 * max(frame[2] * frame[3] for scene in dancer.scenes.values() for frame in scene.frames))
        self.source = (ctypes.c_ubyte * (4 * (size[0] * 4 // zoom) * (size[1] * 4 // zoom)))() if zoom != 4 else None


class DesktopDancer:
    """The champion in the bottom right corner of the main screen, just above the taskbar, or where it was dragged to.
    A window of its own, with smooth edges (each pixel has its own transparency: UpdateLayeredWindow), that never takes
    the focus, and that is neither in the taskbar nor in Alt+Tab. Clicks on its empty parts go to what is behind it.
    The champion itself can be dragged, and a click on it asks for the next one (`clicked`), with nothing but the
    mouse messages Windows sends to this window. It is above ordinary windows, but never above a game or another fullscreen program: while one is shown (in_the_way), the
    game's program runs (`game`), or `allowed` says no, there is no window at all, and nothing is drawn.

    Use it from any thread: show(path, champion, "dance" or "death"), change(path, champion) for another champion in the
    same scene, show(None) for no dancer (its frames are then freed), and close(). It works in a thread of its own, so
    that it stays smooth while the collector or its window is busy. A champion's file is read in yet another one: the
    champion that is there dances on until the next one is ready, and stays when that one cannot be used (until the next
    show() or change()). When something fails, it says so (`say`), once, and is not there.
    `allowed` (asked for every frame), `game` (every GAME_SECONDS while it is shown) and `clicked` are called in its
    thread. `place` is where its bottom centre, where it stands, was dropped last (None: never, it is in the corner): the
    same for every champion. It only changes as the champion is dropped. `good` is the (path, champion) that was ready
    last. All places and sizes are in real pixels, on every screen: its own size at 100% scaling, and enlarged to a
    screen's scaling (`zoom`: in quarters, 6 at 150%)."""
    LOOK_SECONDS = 0.25         # how often it looks for fullscreen programs (and at once when another window comes in front)
    HIDDEN_SECONDS = 1.0        # ... and while it is hidden
    GAME_SECONDS = 2.0
    AGAIN_SECONDS = 60          # after something failed
    DEAD_SECONDS = 6            # how long it lies dead before it dies again (whatever its file says)
    REDRAW_SECONDS = 1.0        # it draws this often also when nothing moves: should Windows ever lose its picture (a
                                # graphics driver that restarts), it is back by then
    BESIDE, ABOVE = 200, 300    # this much (at 100% scaling) on either side of its place, and above it, stays on one
                                # screen, above the taskbar: nearly all of each champion while it dances
    NEAR = 4                    # a mouse that moves less than this between a button's down and up has not moved
    # What Windows says about the user: not there, busy or a fullscreen program, a fullscreen game, presenting, a
    # fullscreen app (1, 2, 3, 4, 7). Left out: 5 (nothing special) and 6 (quiet hours).
    AWAY = (1, 2, 3, 4, 7)
    # Windows' own windows that can be as large as the screen: the desktop, the Start menu and its like, Alt+Tab.
    SHELL = ("Progman", "WorkerW", "#32769", "Windows.UI.Core.CoreWindow", "XamlExplorerHostIslandWindow")

    def __init__(self, say, allowed=lambda: True, game=lambda: False, place=None, clicked=lambda: None):
        self.say, self.allowed, self.game, self.place, self.clicked = say, allowed, game, place, clicked
        handle, yes, anything, text = wintypes.HANDLE, wintypes.BOOL, ctypes.c_void_p, wintypes.LPCWSTR
        self.kernel = typed(
            ctypes.WinDLL("kernel32", use_last_error=True), ("CreateEventW", handle, anything, yes, yes, text),
            ("SetEvent", yes, handle), ("CloseHandle", yes, handle), ("GetModuleHandleW", handle, text),
            ("CreateWaitableTimerExW", handle, anything, text, wintypes.DWORD, wintypes.DWORD),
            ("SetWaitableTimer", yes, handle, anything, wintypes.LONG, anything, anything, yes))
        self.news = self.kernel.CreateEventW(None, False, False, None)      # there is something new for its thread (tell)
        if not self.news:
            raise ctypes.WinError(ctypes.get_last_error())
        self.pace = self.beat = None        # two timers: until when it rests, and one that only sends it a message
        self.round = time.monotonic()       # when its thread last came round (see Window.watch)
        self.wanted, self.closing, self.asking = None, False, threading.Lock()
        self.good, self.bad = None, set()   # the (path, champion) that was ready last, and those that cannot be used
        self.loading = self.loaded = None   # the one being read, and then (it, its frames or None)
        self.sheet = self.leaving = None    # its window, and the one before until the next frame (Sheet)
        self.where = self.frame = None      # what is drawn: the window's corner, the frame,
        self.drawn_at = 0.0                 # ... and when
        self.stale = False                  # the screens have changed: it needs a new window
        self.enlarger = self.said = self.kind = None
        self.grip = self.dragged = None     # while it is dragged: the mouse's place from its own, and its place by now
        self.held = None                    # where the right button went down on it
        self.asked_to_close = False         # Windows asked its window to close (WM_CLOSE): the whole program closes
        self.waiting = self.hinted = False  # the next one is on its way (see hint), and whether that is drawn
        self.looking = False                # it looks at what is behind it (in_the_way)
        self.game_on, self.game_looked = False, float("-inf")
        self.drawn_frames = 0               # (how many it has drawn, for tests)
        self.thread = threading.Thread(target=self.run, name="dancer", daemon=True)
        self.thread.start()

    def show(self, path, champion=None, scene="dance"):
        with self.asking:
            self.wanted, self.bad = (path, champion, scene) if path else None, set()
        self.tell()

    def change(self, path, champion):
        with self.asking:
            if self.wanted:
                self.wanted, self.bad = (path, champion, self.wanted[2]), set()
        self.tell()

    def close(self, wait=2):
        self.closing = True
        self.tell()
        self.thread.join(wait)

    def hint(self, waiting):
        """Show (or no longer) that the next champion is on its way: three dots above this one. Called from any thread."""
        if waiting != self.waiting:
            self.waiting = waiting
            self.tell()

    def tell(self):
        """Wake its thread: there is something new for it. When it does not rest now, its next rest ends at once."""
        with self.asking:
            if self.news:
                self.kernel.SetEvent(self.news)

    @property
    def window(self):
        sheet = self.sheet                  # (once: other threads ask, too)
        return sheet and sheet.window

    def load(self, file):
        """In a thread of its own: read a champion's file."""
        self.loaded = file, self.attempt(read_dancer, *file)
        self.tell()

    # -- everything below happens in the dancer's own thread -----------------------------------------------------
    def run(self):
        try:
            self.prepare()
            self.dance()
        except Exception as error:      # (nothing that goes wrong here may touch the collector)
            self.failed(error)
        finally:
            self.attempt(self.hide)
            if self.kind:
                self.attempt(self.user.UnregisterClassW, self.kind, self.program)
            if self.enlarger:
                self.attempt(self.enlarger.close)
            if self.beat:
                self.user.KillTimer(None, self.beat)
            with self.asking:
                for handle in filter(None, (self.news, self.pace)):
                    self.kernel.CloseHandle(handle)
                self.news = self.pace = None

    def rest(self, seconds=None):
        """Wait this long (None: without an end), or until there is something new (tell). Every wait of this thread is
        here, and is a wait for input that takes out everything that comes. For Windows, a window does not respond when
        its thread neither waits for input nor looks for messages for 5 seconds, and it can then cover the window with a
        copy, which is black or white where the window is clear. That happened to this one when its thread slept between
        its frames, though it looked for messages at each of them (why is not known). A timer of its own ends the wait
        to the millisecond: the time limits of Windows' waits are coarser than a frame."""
        until, handles, flags = None, (wintypes.HANDLE * 2)(self.news, self.pace), 4
        if seconds is not None:
            until = time.perf_counter() + seconds
            if not self.kernel.SetWaitableTimer(self.pace, ctypes.byref(ctypes.c_longlong(-max(1, int(seconds * 1e7)))),
                                                0, None, None, False):          # (in 100 ns; below 0: from now on)
                raise ctypes.WinError(ctypes.get_last_error())
        count = 1 if until is None else 2
        while True:
            self.round = time.monotonic()
            # No time limit; any input (QS_ALLINPUT), also what was there before (4: MWMO_INPUTAVAILABLE).
            woke = self.user.MsgWaitForMultipleObjectsEx(count, handles, 0xFFFFFFFF, 0x1CFF, flags)
            if woke == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            taken = self.take_messages()
            if woke < count or (until is not None and time.perf_counter() >= until):
                return
            flags = 4 if taken else 0       # (Windows can say that there is input, but keep it to itself. Asked in the
                                            # same way, it would say so again at once, and without end.)

    def take_messages(self):
        """Take out and handle every message for this thread's windows. Returns how many there were."""
        message, taken = wintypes.MSG(), 0
        while self.user.PeekMessageW(ctypes.byref(message), None, 0, 0, 1):         # PM_REMOVE
            self.user.DispatchMessageW(ctypes.byref(message))
            taken += 1
        return taken

    def dance(self):
        dancer = have = shown = front = None        # the frames in memory, whose they are (path, champion), (that, the scene)
        began = looked = 0.0
        while not self.closing:
            self.round = time.monotonic()
            wanted, loaded = self.wanted, self.loaded
            if loaded:
                self.loading = self.loaded = None
                if not loaded[1]:
                    self.bad.add(loaded[0])
            file = wanted and next((one for one in (wanted[:2], self.good) if one and one not in self.bad), None)
            if loaded and loaded[1] and loaded[0] == file:
                dancer, have, self.good = loaded[1], file, file
            loaded = None                   # (no frames are kept but the champion's that is shown)
            if not file:
                self.hide()
                dancer = have = None
                self.rest()
                continue
            if file != have and not self.loading:
                self.loading = file
                threading.Thread(target=self.load, args=(file,), name="dancer file", daemon=True).start()
            if not dancer:
                self.rest()
                continue
            if (have, wanted[2]) != shown:
                shown, began = (have, wanted[2]), time.perf_counter()
            now, foreground, allowed = time.perf_counter(), self.user.GetForegroundWindow(), self.allowed()
            if not (self.window and allowed and foreground == front and now - looked < self.LOOK_SECONDS):
                front, looked = foreground, now
                away = not allowed or self.attempt(self.in_the_way, dancer, front)
                if away is not False:
                    self.hide()
                    self.rest(self.AGAIN_SECONDS if away is None else self.HIDDEN_SECONDS)
                    continue
            scene = dancer.scenes[wanted[2]]
            if not self.window:
                began = now
            turn = int((now - began) * scene.fps)       # (by the clock: when the PC is busy it leaves frames out)
            length = len(scene.frames) + round((self.DEAD_SECONDS if wanted[2] == "death" else scene.hold) * scene.fps)
            at = min(turn % length, len(scene.frames) - 1)
            if self.attempt(self.draw, dancer, scene.frames[at]) is None:
                self.hide()
                self.rest(self.AGAIN_SECONDS)
                continue
            # Until the next frame; while it lies still, until it moves again. It still looks round every LOOK_SECONDS.
            following = turn + 1 if turn % length < len(scene.frames) - 1 else turn - turn % length + length
            self.rest(min(max(began + following / scene.fps - time.perf_counter(), 0.001), self.LOOK_SECONDS))

    def attempt(self, work, *given):
        """What `work` gives back, or None (and it is said) when it fails."""
        try:
            return work(*given)
        except Exception as error:
            self.failed(error)
            return None

    def failed(self, error):
        text = "%s: %s" % (type(error).__name__, error)
        if text != self.said:
            self.said = text
            self.say(text)

    def prepare(self):
        self.user, self.gdi = ctypes.WinDLL("user32", use_last_error=True), ctypes.WinDLL("gdi32", use_last_error=True)
        self.shell, self.dwm = ctypes.WinDLL("shell32"), ctypes.WinDLL("dwmapi")
        self.core = ctypes.WinDLL("shcore")
        handle, number, text, anything = wintypes.HANDLE, ctypes.c_int, wintypes.LPCWSTR, ctypes.c_void_p
        wide, long = ctypes.c_size_t, ctypes.c_ssize_t      # WPARAM, LPARAM
        for library, name, result, *takes in (
                (self.user, "GetForegroundWindow", handle), (self.user, "WindowFromPoint", handle, wintypes.POINT),
                (self.user, "GetAncestor", handle, handle, wintypes.UINT),
                (self.user, "GetWindowLongW", wintypes.LONG, handle, number),
                (self.user, "GetClassNameW", number, handle, wintypes.LPWSTR, number),
                (self.user, "GetWindowRect", wintypes.BOOL, handle, anything),
                (self.user, "MonitorFromWindow", handle, handle, wintypes.DWORD),
                (self.user, "MonitorFromPoint", handle, wintypes.POINT, wintypes.DWORD),
                (self.user, "GetMonitorInfoW", wintypes.BOOL, handle, anything),
                (self.core, "GetDpiForMonitor", ctypes.c_long, handle, number, anything, anything),
                (self.dwm, "DwmSetWindowAttribute", ctypes.c_long, handle, wintypes.DWORD, anything, wintypes.DWORD),
                (self.user, "LoadCursorW", handle, handle, anything),
                (self.user, "RegisterClassW", wintypes.ATOM, anything),
                (self.user, "UnregisterClassW", wintypes.BOOL, text, handle),
                (self.user, "CreateWindowExW", handle, wintypes.DWORD, text, text, wintypes.DWORD, number, number, number,
                 number, handle, handle, handle, anything),
                (self.user, "DefWindowProcW", long, handle, wintypes.UINT, wide, long),
                (self.user, "UpdateLayeredWindow", wintypes.BOOL, handle, handle, anything, anything, handle, anything,
                 wintypes.DWORD, anything, wintypes.DWORD),
                (self.user, "ShowWindow", wintypes.BOOL, handle, number),
                (self.user, "SetCapture", handle, handle), (self.user, "ReleaseCapture", wintypes.BOOL),
                (self.user, "DestroyWindow", wintypes.BOOL, handle),
                (self.user, "PeekMessageW", wintypes.BOOL, anything, handle, wintypes.UINT, wintypes.UINT, wintypes.UINT),
                (self.user, "DispatchMessageW", long, anything),
                (self.user, "MsgWaitForMultipleObjectsEx", wintypes.DWORD, wintypes.DWORD, anything, wintypes.DWORD,
                 wintypes.DWORD, wintypes.DWORD),
                (self.user, "SetTimer", wide, handle, wide, wintypes.UINT, anything),
                (self.user, "KillTimer", wintypes.BOOL, handle, wide),
                (self.gdi, "CreateCompatibleDC", handle, handle),
                (self.gdi, "CreateDIBSection", handle, handle, anything, wintypes.UINT, anything, handle, wintypes.DWORD),
                (self.gdi, "SelectObject", handle, handle, handle), (self.gdi, "DeleteObject", wintypes.BOOL, handle),
                (self.gdi, "DeleteDC", wintypes.BOOL, handle),
                (self.shell, "SHQueryUserNotificationState", ctypes.c_long, anything)):
            typed(library, (name, result, *takes))
        # Everything in this thread is in real pixels, on every screen, and Windows never enlarges its window itself (it
        # would have to make that again, at another size, whenever it comes to another scaling). Windows 10 from 2016 on;
        # before, only on the main screen.
        if hasattr(self.user, "SetThreadDpiAwarenessContext"):
            set_context = typed(self.user, ("SetThreadDpiAwarenessContext", handle, handle)).SetThreadDpiAwarenessContext
            set_context(ctypes.c_void_p(-4)) or set_context(ctypes.c_void_p(-3))        # PER_MONITOR_AWARE_V2, or the first
        procedure = ctypes.WINFUNCTYPE(long, handle, wintypes.UINT, wide, long)

        class WindowClass(ctypes.Structure):        # WNDCLASSW
            _fields_ = [("style", wintypes.UINT), ("procedure", procedure), ("extra", number * 2), ("program", handle),
                        ("icon", handle), ("cursor", handle), ("back", handle), ("menu", text), ("name", text)]

        self.procedure = procedure(self.message)    # (Windows calls it as long as there is a window: it is kept with self)
        self.program = self.kernel.GetModuleHandleW(None)
        kind = WindowClass(0, self.procedure, (0, 0), self.program, None, self.user.LoadCursorW(None, 32646),
                           None, None, "ArenaSweatsDancer%d" % threading.get_ident())       # (32646: IDC_SIZEALL)
        if not self.user.RegisterClassW(ctypes.byref(kind)):
            raise ctypes.WinError(ctypes.get_last_error())
        self.kind = kind.name
        # 2: CREATE_WAITABLE_TIMER_HIGH_RESOLUTION (Windows 10 from 2018 on), else an ordinary one. Any access.
        self.pace = (self.kernel.CreateWaitableTimerExW(None, None, 2, 0x1F0003) or
                     self.kernel.CreateWaitableTimerExW(None, None, 0, 0x1F0003))
        # A message a second for this thread, whichever window it has: so it always takes one out in time (see rest).
        self.beat = self.user.SetTimer(None, 0, 1000, None)
        if not (self.pace and self.beat):
            raise ctypes.WinError(ctypes.get_last_error())

    def spot(self, dancer):
        """(the window's top left corner, its size, its zoom): with its bottom centre where it is being dragged or was
        dropped; or at the bottom right of the main screen, above its taskbar (in its work area), also when the place
        where it was dropped is on no screen now. There its feet are as near the corner as a drag can take them, so
        that they stay put when another champion, in a box of another width, comes."""
        place, zoom, area = self.dragged or self.place, 4, None
        if place:
            monitor = self.user.MonitorFromPoint(wintypes.POINT(place[0], place[1] - 1), 0)
            zoom, area = self.screen(monitor) if monitor else (4, (0, 0, 0, 0))
            place = self.on_screen(zoom, area, *place)
        if not place:
            zoom, area = self.screen(self.user.MonitorFromPoint(wintypes.POINT(0, 0), 1))       # (1: the main screen)
            place = self.on_screen(zoom, area, area[2], area[3])
        wide, high = ((side + 3) // 4 * zoom for side in (dancer.width, dancer.height))
        left, bottom = (place[0] - wide // 2, place[1]) if place else (area[2] - wide, area[3])
        return (left, bottom - high), (wide, high), zoom

    def on_screen(self, zoom, area, x, y):
        """A place, moved so that BESIDE and ABOVE are in this screen's work area. None when that is too small."""
        (left, top, right, bottom), beside, above = area, self.BESIDE * zoom // 4, self.ABOVE * zoom // 4
        if right - left < 2 * beside or bottom - top < above:
            return None
        return min(max(x, left + beside), right - beside), min(max(y, top + above), bottom)

    def screen(self, monitor):
        """(the champion's zoom on a screen, the screen's work area)."""
        dpi, info = (wintypes.UINT * 2)(96, 96), (wintypes.LONG * 10)(40)
        if not self.user.GetMonitorInfoW(monitor, info):        # MONITORINFO: its size, the screen, its work area, flags
            return 4, (0, 0, 0, 0)                              # (it has just been unplugged)
        self.core.GetDpiForMonitor(monitor, 0, dpi, ctypes.byref(dpi, 4))
        return max(4, int(dpi[0] / 24 + 0.5)), tuple(info[5:9])

    def in_the_way(self, dancer, front):
        """Whether a game or another fullscreen program is shown. Windows says so; or the window in front, or one of
        those behind the dancer (at nine points; a game may stay open on this screen while another one is used), covers
        its whole screen; or the game's program runs."""
        state = ctypes.c_int()
        if self.shell.SHQueryUserNotificationState(ctypes.byref(state)) == 0 and state.value in self.AWAY:
            return True
        (left, top), (wide, high), _ = self.spot(dancer)
        right, bottom = left + wide - 1, top + high - 1
        self.looking = True             # (its own window lets these through to what is behind it: see message)
        try:
            behind = {self.user.WindowFromPoint(wintypes.POINT(x, y))
                      for x in (left, (left + right) // 2, right) for y in (top, (top + bottom) // 2, bottom)}
        finally:
            self.looking = False
        if behind & {sheet.window for sheet in (self.sheet, self.leaving) if sheet}:        # (never seen; without this, a game behind it would be missed)
            raise OSError("Windows does not say what is behind the dancer")
        if any(self.covers_screen(window) for window in behind | {front} if window):
            return True
        if time.perf_counter() - self.game_looked >= self.GAME_SECONDS:
            self.game_on, self.game_looked = bool(self.game()), time.perf_counter()
        return self.game_on

    def covers_screen(self, window):
        window = self.user.GetAncestor(window, 2) or window         # GA_ROOT: the whole window, not a part of it
        name = ctypes.create_unicode_buffer(64)
        self.user.GetClassNameW(window, name, 64)
        if name.value in self.SHELL or self.user.GetWindowLongW(window, -16) & 0xC00000 == 0xC00000:
            return False            # (one with a title bar is an ordinary window, as large as the screen it may be)
        mine, screen = wintypes.RECT(), (wintypes.LONG * 10)(40)
        if not (self.user.GetWindowRect(window, ctypes.byref(mine)) and
                self.user.GetMonitorInfoW(self.user.MonitorFromWindow(window, 2), screen)):
            return False            # (it has just been closed)
        return mine.left <= screen[1] and mine.top <= screen[2] and mine.right >= screen[3] and mine.bottom >= screen[4]

    def open(self, dancer, where, size, zoom):
        """A window that is not shown yet, where it belongs, and its picture."""
        sheet, (wide, high), bits = Sheet(dancer, size, zoom), size, ctypes.c_void_p()
        sheet.dc = self.gdi.CreateCompatibleDC(None)
        header = struct.pack("<IiiHHIIiiII", 40, wide, -high, 1, 32, 0, 0, 0, 0, 0, 0)          # 32 bits, top row first
        sheet.bitmap = self.gdi.CreateDIBSection(sheet.dc, header, 0, ctypes.byref(bits), None, 0)
        if sheet.bitmap:
            sheet.before, sheet.address = self.gdi.SelectObject(sheet.dc, sheet.bitmap), bits.value
            sheet.canvas = memoryview((ctypes.c_ubyte * (4 * wide * high)).from_address(bits.value)).cast("B")
            # WS_POPUP: no border. The rest: LAYERED (its own transparency: where that is complete, clicks go to what is
            # behind), NOACTIVATE (never the focus), TOOLWINDOW (not in the taskbar or Alt+Tab), TOPMOST.
            sheet.window = self.user.CreateWindowExW(
                0x80000 | 0x8000000 | 0x80 | 0x8, self.kind, "ArenaSweats dancer", 0x80000000, *where, *size, None, None,
                self.program, None)
        if not sheet.window:
            error = ctypes.WinError(ctypes.get_last_error())
            self.shut(sheet)
            raise error
        # Windows never fades it in or out, and draws no frame, shadow, round corners (Windows 11) or edge (Windows 11).
        for what, value in ((3, 1), (2, 1), (33, 1), (34, 0xFFFFFFFE)):
            self.dwm.DwmSetWindowAttribute(sheet.window, what, ctypes.byref(wintypes.DWORD(value)), 4)
        return sheet

    def shut(self, sheet):
        """Close a window and free its picture."""
        if sheet.window:
            self.user.DestroyWindow(sheet.window)
        if sheet.bitmap:
            sheet.canvas.release()
            self.gdi.SelectObject(sheet.dc, sheet.before)
            self.gdi.DeleteObject(sheet.bitmap)
        self.gdi.DeleteDC(sheet.dc)

    def paint(self, sheet, frame):
        """Draw a frame into a window's picture."""
        (x, y, wide, high, start), (across, down), zoom = frame, sheet.size, sheet.zoom
        size, index = wide * high, sheet.dancer.pixels[start:start + wide * high]
        for channel, table in enumerate(sheet.tables):
            sheet.room[channel:4 * size:4] = index.translate(table)
        ctypes.memset(sheet.address, 0, len(sheet.canvas))
        left = top = 0
        target, row = sheet.canvas, 4 * across
        if zoom != 4:
            # Only the part with the frame is enlarged: from and to whole groups of 4 pixels, so that it is enlarged the
            # same way wherever it is, and with a clear pixel around it, so that its edges are smooth.
            left, top = max(x - 1, 0) // 4 * 4, max(y - 1, 0) // 4 * 4
            right, bottom = min((x + wide + 4) // 4 * 4, 4 * across // zoom), min((y + high + 4) // 4 * 4, 4 * down // zoom)
            target, row = memoryview(sheet.source).cast("B"), 4 * (right - left)
            ctypes.memset(sheet.source, 0, row * (bottom - top))
        rows, to = memoryview(sheet.room), (y - top) * row + 4 * (x - left)
        for at in range(0, 4 * size, 4 * wide):
            target[to:to + 4 * wide] = rows[at:at + 4 * wide]
            to += row
        if zoom != 4:
            self.enlarger = self.enlarger or Enlarger()
            at = 4 * (top * zoom // 4 * across + left * zoom // 4)
            self.enlarger.enlarge(sheet.source, right - left, bottom - top, zoom, sheet.address + at, 4 * across,
                                  len(sheet.canvas) - at)

    def dots(self, sheet, frame):
        """Three white dots with a dark edge, just above the champion's head (or at the top of its window): the next one
        is on its way."""
        (x, y, wide, _, _), (across, down), zoom = frame, sheet.size, sheet.zoom
        size = zoom + 1                             # (a dot: 5 pixels at 100%)
        middle, top = (x + wide // 2) * zoom // 4, max(0, y * zoom // 4 - 2 * size)
        first = max(min(middle - 5 * size // 2, across - 5 * size), 0)     # (all three in the picture)
        for left in range(first, min(first + 5 * size, across - size + 1), 2 * size):
            for row in range(top, min(top + size, down)):
                edge = row in (top, top + size - 1)
                start = 4 * (row * across + left)
                sheet.canvas[start:start + 4 * size] = (b"\x28\x28\x28\xff" * size if edge else
                                                        b"\x28\x28\x28\xff" + b"\xff" * 4 * (size - 2) + b"\x28\x28\x28\xff")

    def draw(self, dancer, frame):
        """Put a frame into the window. Another champion, another zoom or changed screens get a new window: it is made
        where it belongs, and is only shown with a whole frame in it. The one before goes with the next frame. So there
        is always one, and Windows never has to show one that is empty or unfinished, that changes its size, or that
        comes to another scaling. Returns True."""
        if self.leaving:
            leaving, self.leaving = self.leaving, None
            self.shut(leaving)
        (where, size, zoom), now = self.spot(dancer), time.perf_counter()
        new = not self.sheet or self.sheet.dancer is not dancer or self.sheet.zoom != zoom or self.stale
        if new:
            self.leaving, self.sheet = self.sheet, self.open(dancer, where, size, zoom)
            self.stale, self.frame = False, None
        sheet, hint = self.sheet, self.waiting
        if frame is not self.frame or where != self.where or now - self.drawn_at >= self.REDRAW_SECONDS or \
                hint != self.hinted:
            self.paint(sheet, frame)
            if hint:
                self.dots(sheet, frame)
            self.hinted = hint
            if not self.user.UpdateLayeredWindow(
                    sheet.window, None, ctypes.byref(wintypes.POINT(*where)), ctypes.byref(wintypes.SIZE(*size)), sheet.dc,
                    ctypes.byref(wintypes.POINT(0, 0)), 0, b"\0\0\xff\1", 2):      # (over what is behind, by each
                raise ctypes.WinError(ctypes.get_last_error())                      # pixel's alpha; ULW_ALPHA)
            self.frame, self.where, self.drawn_at = frame, where, now
            self.drawn_frames += 1
        if new:
            self.user.ShowWindow(sheet.window, 4)           # SW_SHOWNOACTIVATE
            if self.grip or self.held:                      # (a button is down on it: go on with the new window)
                if self.grip:
                    self.grip = tuple(part * zoom // self.leaving.zoom for part in self.grip)
                self.user.SetCapture(sheet.window)
        return True

    def message(self, window, kind, wide, long):
        """The window's procedure: what Windows tells it. No error may leave it."""
        try:
            if kind == 0x84 and self.looking:       # WM_NCHITTEST, while it looks at what is behind it
                return -1                           # HTTRANSPARENT: Windows goes on to the window behind
            if kind == 0x21:                        # WM_MOUSEACTIVATE
                return 3                            # MA_NOACTIVATE: a click does not give it the focus
            if kind == 0x7E:                        # WM_DISPLAYCHANGE
                self.stale = True
            if kind == 0x10:                        # WM_CLOSE, such as from taskkill: the window says so (Window.tick)
                self.asked_to_close = True
                return 0
            if 0x200 <= kind <= 0x20E or kind == 0x215:     # anything the mouse does (so also no menu: none of it goes
                if window == self.window:                   # on to Windows), or WM_CAPTURECHANGED
                    self.mouse(kind, wide, *struct.unpack("hh", struct.pack("I", long & 0xFFFFFFFF)))
                return 0
        except Exception as error:
            self.failed(error)
        return self.user.DefWindowProcW(window, kind, wide, long)

    def mouse(self, kind, buttons, x, y):
        """One of the mouse's messages, with its place in the window. The left button drags it, and when it goes down and
        up without a drag, asks for the next one (from 0.4.0 test-8; before, the right one only). The right one, when it
        goes down and up on the champion, asks for the next one too. From a button's down to its up, all of them come here,
        wherever the mouse is: so what is behind never gets only the end of a click, which could open its menu."""
        wide, high = self.sheet.size
        at, grip = (self.where[0] + x, self.where[1] + y), (x - wide // 2, y - high)
        if kind == 0x201 and not self.grip:                 # WM_LBUTTONDOWN
            self.grip, self.held = grip, None
            self.user.SetCapture(self.window)
        elif kind == 0x204 and not self.grip:               # WM_RBUTTONDOWN
            self.held = at
            self.user.SetCapture(self.window)
        elif self.grip:
            if kind == 0x200 and buttons & 1:               # WM_MOUSEMOVE, with the left button down
                if self.dragged or self.apart(grip, self.grip):     # (Windows sends one after a click, too)
                    self.follow(*at)
            elif kind in (0x200, 0x202, 0x215):     # WM_LBUTTONUP, a move without the button (it was let go unseen), or
                click = kind == 0x202 and not self.dragged      # WM_CAPTURECHANGED: another window has taken the mouse
                self.let_go(True)
                if click:                           # (let go where it was taken hold of: a click)
                    self.clicked()
        elif self.held:
            if kind in (0x205, 0x215) or (kind == 0x200 and not buttons & 2):       # (WM_RBUTTONUP, or the same two)
                held, self.held = self.held, None
                self.user.ReleaseCapture()
                # (it may have danced away from under a mouse that has not moved)
                if kind == 0x205 and (not self.apart(at, held) or (
                        0 <= x < wide and 0 <= y < high and self.sheet.canvas[4 * (y * wide + x) + 3])):
                    self.clicked()

    def apart(self, one, two):
        return max(abs(one[0] - two[0]), abs(one[1] - two[1])) >= self.NEAR

    def follow(self, x, y):
        """The mouse, which holds it, is at (x, y) now: go along, on the screen where the mouse is."""
        sheet, (zoom, area) = self.sheet, self.screen(self.user.MonitorFromPoint(wintypes.POINT(x, y), 2))  # (2: the nearest)
        place = self.on_screen(zoom, area, *(here - part * zoom // sheet.zoom for here, part in zip((x, y), self.grip)))
        if place and place != self.dragged:
            self.dragged = place
            if zoom == sheet.zoom:              # (otherwise the next frame has a new window, of the right size)
                where = place[0] - sheet.size[0] // 2, place[1] - sheet.size[1]
                if not self.user.UpdateLayeredWindow(sheet.window, None, ctypes.byref(wintypes.POINT(*where)), None, None,
                                                     None, 0, None, 0):
                    raise ctypes.WinError(ctypes.get_last_error())
                self.where = where

    def let_go(self, dropped):
        """The drag ends, and it stays where it was dropped. (When it has to hide instead, it comes back at its place
        from before.)"""
        dragged, self.grip, self.dragged = self.dragged, None, None
        self.user.ReleaseCapture()
        if dropped and dragged:
            self.place = dragged

    def hide(self):
        """Close its window, and the one before if that is still there."""
        if self.grip:
            self.let_go(False)
        elif self.held:
            self.held = None
            self.user.ReleaseCapture()
        sheets, self.sheet, self.leaving = (self.sheet, self.leaving), None, None
        for sheet in filter(None, sheets):
            self.shut(sheet)


# ---- the window's letters and pictures ----------------------------------------------------------------------------
# Everything is drawn on a grid of "units": 2 real pixels at 100% scaling, 3 at 150%, 4 at 200%. So it is always crisp,
# and nothing is cut off at another scaling.
BLACK, GOLD, RED, WHITE = (0, 0, 0), (215, 168, 78), (166, 75, 68), (240, 240, 240)     # the website's colours
GLASS, DARK = (206, 170, 98), (30, 14, 12)      # the LCD, and what it shows,
SHADOW, UNLIT = (160, 126, 64), (192, 156, 86)  # ... its shadow on the glass, and shapes that are not lit
SHELL = [(0, (186, 66, 58)), (0.16, (160, 52, 47)), (0.55, (128, 38, 36)), (1, (106, 29, 29))]
EDGE, DEEP = (98, 22, 24), (90, 22, 24)         # the dark sides of its edge, clearly red: the window ends there
LIT_RED = ((255, 112, 92), (222, 48, 40))       # a red key's face (the X's under the mouse)
LINE, LINE_SHADOW = (255, 214, 132), (60, 12, 14)   # the line under the status, on the shell
LCD = (18, 58, 168, 140)                        # the LCD's place, width and height, in units


def read_letters(text):
    """{letter: its rows of on and off}, from a line for each letter."""
    return {name: [[mark == "#" for mark in row] for row in rows]
            for name, *rows in (line.split() for line in text.strip().splitlines())}


LETTERS = read_letters("""
A .###. #...# #...# ##### #...# #...# #...#
B ####. #...# #...# ####. #...# #...# ####.
C .#### #.... #.... #.... #.... #.... .####
D ####. #...# #...# #...# #...# #...# ####.
E ##### #.... #.... ####. #.... #.... #####
F ##### #.... #.... ####. #.... #.... #....
G .#### #.... #.... #..## #...# #...# .####
H #...# #...# #...# ##### #...# #...# #...#
I ### .#. .#. .#. .#. .#. ###
J ...## ....# ....# ....# #...# #...# .###.
K #...# #..#. #.#.. ##... #.#.. #..#. #...#
L #.... #.... #.... #.... #.... #.... #####
M #...# ##.## #.#.# #.#.# #...# #...# #...#
N #...# ##..# ##..# #.#.# #..## #..## #...#
O .###. #...# #...# #...# #...# #...# .###.
P ####. #...# #...# ####. #.... #.... #....
Q .###. #...# #...# #...# #.#.# #..#. .##.#
R ####. #...# #...# ####. #.#.. #..#. #...#
S .#### #.... #.... .###. ....# ....# ####.
T ##### ..#.. ..#.. ..#.. ..#.. ..#.. ..#..
U #...# #...# #...# #...# #...# #...# .###.
V #...# #...# #...# #...# #...# .#.#. ..#..
W #...# #...# #...# #.#.# #.#.# ##.## #...#
X #...# #...# .#.#. ..#.. .#.#. #...# #...#
Y #...# #...# .#.#. ..#.. ..#.. ..#.. ..#..
Z ##### ....# ...#. ..#.. .#... #.... #####
0 .###. #...# #...# #...# #...# #...# .###.
1 .#. ##. .#. .#. .#. .#. ###
2 .###. #...# ....# ..##. .#... #.... #####
3 ####. ....# ....# .###. ....# ....# ####.
4 #..#. #..#. #..#. ##### ...#. ...#. ...#.
5 ##### #.... ####. ....# ....# #...# .###.
6 .###. #.... #.... ####. #...# #...# .###.
7 ##### ....# ...#. ..#.. ..#.. ..#.. ..#..
8 .###. #...# #...# .###. #...# #...# .###.
9 .###. #...# #...# .#### ....# ....# .###.
. . . . . . . #
, .. .. .. .. .. .# #.
: . . # . # . .
! # # # # # . #
? .###. #...# ....# ..##. ..#.. ..... ..#..
' # # . . . . .
- ... ... ... ### ... ... ...
/ ..# ..# .#. .#. .#. #.. #..
> #... .#.. ..#. ...# ..#. .#.. #...
""")
LETTERS[" "] = [[False] * 2] * 7
# The bold letters that are not clear when they are only made one unit wider:
BOLD = read_letters("""
M ##...## ###.### ####### ##.#.## ##...## ##...## ##...##
N ##..## ###.## ###### ##.### ##..## ##..## ##..##
W ##...## ##...## ##...## ##.#.## ####### ###.### ##...##
""")
DIGITS = read_letters("""
0 .####. ##..## ##..## ##..## ##..## ##..## ##..## ##..## .####.
1 .##. ###. .##. .##. .##. .##. .##. .##. ####
2 .####. ##..## ....## ....## ..###. .###.. ##.... ##.... ######
3 .####. ##..## ....## ....## ..###. ....## ....## ##..## .####.
4 ##..## ##..## ##..## ##..## ###### ....## ....## ....## ....##
5 ###### ##.... ##.... #####. ....## ....## ....## ##..## .####.
6 .####. ##..## ##.... ##.... #####. ##..## ##..## ##..## .####.
7 ###### ....## ....## ...##. ...##. ..##.. ..##.. ..##.. ..##..
8 .####. ##..## ##..## ##..## .####. ##..## ##..## ##..## .####.
9 .####. ##..## ##..## ##..## .##### ....## ....## ##..## .####.
, .. .. .. .. .. .. .. ## ## .# #.
- .... .... .... .... #### #### .... .... ....
""")
# The faces the LCD shows (FACES), 32 x 32 units: a row in 8 hexadecimal digits. ("shut": the smile blinks.)
FACE_ROWS = {
    "smile": "000ff00000781e0000c00300030000c0060000600c000030180000181000000820000004602004064030060240100202c0f81f03"
             "80781e0180700e0180700e01800000018000000180000001c180018341c0038241e0078260f00f06207ffe04103ffc08181ff818"
             "0c01803006000060030000c000c0030000781e00000ff000",
    "shut": "000ff00000781e0000c00300030000c0060000600c000030180000181000000820000004600000064000000240000002c0000003"
            "80f81f0180300c0180000001800000018000000180000001c180018341c0038241e0078260f00f06207ffe04103ffc08181ff818"
            "0c01803006000060030000c000c0030000781e00000ff000",
    "fire": "000080000000c0000000e0000001f0000001f0000001f8000041fc000061fc000073fc00007f3e00007f3ec000ff1ec000fe1fe0"
            "01fe0fe003fe0ff007fc07f007fc07f00ff807f00fc003f80f8100f80f8280780f0540780f02a0700f055070070aa8f0070550e0"
            "038aa8e0038551c001c2a38000e1470000381c0000018000",
    "cool": "000ff00000781e0000c00300030000c0060000600c000030180000181000000820000004600000067ffffffe7ffffffefe7ff1ff"
            "8c7ff3f18cfe73f18cfc23f184fc27e187fc37e187f81fe1c1f00f83400000024000020260100306203c0e04101ffc08180ff818"
            "0c00c03006000060030000c000c0030000781e00000ff000",
    "stars": "000ff00000781e0000c00300030000c0060000600c000030184002181040020820e0070460e007065ffffffa47fe7fe2c3f81fc3"
             "81f00f8181f81f8183b81dc1831818c18000000180000001c30000c3438001c243e007c261ffff8621ffff8410ffff0818781e18"
             "0c300c30061c38600303c0c000c0030000781e00000ff000",
    "grin": "000ff00000781e0000c00300030000c0060000600c000030180000181000000820300c0460781e0640781e0240781e02c0781e0380"
            "300c01800000018000000187ffffe18400002184000021c7ffffe343ffffc243ffffc261ffff8620f00f0410700e08181ff8180c00"
            "003006000060030000c000c0030000781e00000ff000",
    "hearts": "000ff00000781e0000c00300030000c0060000600c00003018000018100000082000000461b00d8643f81fc243f81fc2c1f00f83"
              "80e007018040020180000001800000018000000180000001c180018341c0038241e0078260f00f06207ffe04103ffc08181ff818"
              "0c01803006000060030000c000c0030000781e00000ff000",
    "party": "000180001803c080000180400083c0000083c0000004200c400ff000203ffc0000e81704019ff984033ffcc006000060040000208"
             "c00003048600610189009181000000810000008100000081000000a1000000c107ffe08187ffe18083ffc100c1ff8300407e02006"
             "000060030000c00180018000e0070000381c00000ff000",
    "crown": "0001800000c3c30000c1830000e3c70000f7ef0000ffff0000ffff0000fcff0000ffff0001800180030000c006000060040000200"
             "c300c3008381c1018381c18100000081000000810000008100000081060018810700388183c0f18080ff0100c0000300400002006"
             "000060030000c00180018000e0070000381c00000ff000",
    "diamond": "00000010000000100000006c0000001000000010007ffe0000c1830001e3c78002e3c74005f7efa009f7ef9013ffffc83ffffff"
               "c100810080808101008042010040420200204204001042080010420800084210000424200082244001422440008124800000a50"
               "00000660000005a0000003c000000180000000000000000000",
    "goat": "0000000000000fe000003ff800007ffc0000f83e0001e00f0003c00700038002000780000007f000000ff800001ff800007ffc0000"
            "fffff001e7fff807e7fffe0fffffff1fffff0017ffff003fffff003ffffe0000fffe001ffffc0007fffc0003fe000001f8000001f8"
            "000000f8000000f8000000f000000070000000700000"}
# The website's icon (its favicon, made 128 pixels wide with 128 colours): the only picture.
ICON = """
iVBORw0KGgoAAAANSUhEUgAAAIAAAACACAMAAAD04JH5AAABgFBMVEXatGjWr2HWq1nPq2LUpk/PplXKpVzOok7NoEvMoE7JoVPFoFjJnkvInEnG
nEu/nFbDm0zDmEjAmEnAlUa9mE69lUi8k0a6kUS3kEO2jUCyjEGwikCviUCuhz6thTaohDqkfjCdeiuadi2WdCaUcCuNbieIaSWDZCSBXyJ3XCJ4
VCJsVB9hShpiQhlWQRhQPhVMOhRYMhVAMBNYGgpDHAs3Kw8wJQ0pHgshFQgVEAZfBQNRBANHBQQ2BwU2BAMmBQQWCQQXBAMNCgMNBAMIBgIFBAIF
AwFfAQFXAQFMAQE6AQAoAQEUAQEGAgIDAgEDAQECAgEBAgECAQECAQABAQEBAQAAAQFgAABZAABVAABRAABPAABMAABJAABGAABEAABCAABBAABA
AAA/AAA+AAA9AAA8AAA7AAA6AAA5AAA4AAA3AAA2AAA1AAA0AAAzAAAyAAAxAAAwAAAvAAAtAAAsAAAqAAAoAAAiAAAaAAARAAAGAAABAAEBAAAA
AAEAAAAXexbbAAAco0lEQVR42r1bh18a6dYm3riWFVcksRtARKoISBUQKQpERZTioNJBFOmggt7Z+de/c94BxBI1e/f3nWjsnGee09/CYT4vocDe
CXyI7LlMBo1aKZetSSRisUSyJpOr1BqDybUXgR+f7AVCv/GinE/+XiQSxFdnQPeGCnRLQbVIJCQiEgEMqUyuVG0ACvLbgUjkXwUAL4jKzQaNSib+
8eOHSCIFdSq1egNErVYBJKlEBD8Qy1Qag9nV/5N/BUAEeWc8FpNGLhaKxGsyJSgxmi2u3S7VoV2XxWwEcErZmlgkFMs1Jgsh4iTy7wAIMkces0Ym
BpEoN4wWz+4ea49IKAASYj8P7u16LMYNpQR/T6Yxe4JM8N8AEArC0xtVMolItKYywHMHGJqORCL4Hg5FQvAW7n5J00wAuDCo1oQiiUxl8DBMMPS/
AaCPQL3FoJIKf4B2k4X9ZiAYDIYig24GX4TgmwGafGUxAYYfQqlKB38QOqL/OQC0ocWolvwQy9UGoj0QCL7n3xArgQDBYFDLxT/EKqOl50P/AACw
ynjMajHQqTbvAZyutT/0mVAAVO6Z1WA2scrsAVj0PwIQCjGWDXDrtQ2LhwkHwcz0pwILXISOBMMQN5o1CJoNC77S7wMA3w8YlBKhZIPklpNg5HPK
Q0SOApgOXaYNiVCsNBwxv+buFwBodD6NVChWGUB9MPBJ7YNfRaNRjB+1RIgk/DIkOb8wI9hQJRLJ8E8/mdIYUE8/uh8OOu0n6RzY1xUy2QZ6wu8A
CEY9RrlILDcGADn9af1Hbsd28mxra8t76iUCn275rJubWrXxVwjeBBBkXBtSkVhtCUYin/U8VN+223ze01Nv7Nzvj4MkElafl6JifoCgczFvvhTn
rfBjLGA5GVo/8Fnt0SO3c9tmhUePxdOXxVKlVm80b1vNSvbc5/XGrJtaTCSRzwAAnBa1SKQ0RpjPeT7ojwbcDvbpqYtkNpvJ5S+vijelcrlar9zk
4jECwWj5L0N/DACTn0okVpqZk0/3FWG3027bAu59F8lMLpNKpdLZHEg2l78uVaqVy7jP67PpDRYgNPoBgEiINitBv4UJfNr4h84meXpQn85kUvD8
QMD1dSF/CZ+AFKvlzDlF+fV6c/CVFTiv4s+iRPeD1Pe5p48euh0/z0B9DJ4e2E9n81fXyP5N8Qq157PZHNBwHacoq15vCb60wgsAAcI/6A+EP27S
IuHwyeEBGh9dL0VYR+OD9lK5dFO8LhQIALDEVbWU9FHWTb3lXQDo/6z+vciHzJMXeuw0U+hi8exVIZ/NEderVKvlm5tisXh9jRzk87lcJn1ZqWYQ
gdH1AgHnmX7apWbt/3HJY8J7Ho+7DaFnPfdnijeFXL5YvKnUatVqpVJC/QCgwALIZjLpXKWW9nn9ekAQ+RWAILO7IRGB/k+EX9AFXaBOo0XR2yvF
QuG6VKvXGs1mnTw/PP0VkpJBSWfANzLFSipGQSzsPkPAGXyoXYNUCPEXPvlQ/55Zo5Sura6urKysSuQae/2mXG/e3jabzUatAo+P6i/hyVPJRDKZ
TKXT2WwqUywnqdim9nlW5gwSYJaLZKYPn5+Ggm9Rr8xOgUxOTk1OLcn17f3b29u729sW6C8R64N+VB8nKTmZAg5S2XLx3GvdVJuZ4FsAgsQBDZGP
2x5olHSrU184nC+sjK+odx727+/7AK4BQCGfTiXiFxcX5+cXF3FAAHJZyviAAg20KK8AQP+1p4EAcH3sgH+Hj8zK5SFOX4bmFGa6sw8AWs1GowoW
APNf5lD/+fnZ2RlAiCcgSjOZ60oCIkGp26P7vUMPQDjCGKTogO9Wf/yzQ3dnX0sI6MmXqVUTc3B/dwc+UAcXIOGXz6bicaIfIQAHmKPztbzPZ1XK
DEwk/BwAtPgWpVBmDDHvFwCoOu3t1KZiebin/D//+fJlRLDhemyzACAGiP58OgkEnJ3FQAABUpDNZG/Kfsq6DpEOw8QzAAHGsyERa0JM8EP1fjCj
dGaopx7ky9Cs1MR0bp8YKCCABKvf5wME5xfgiLl8JlfPx3zaNfGGhzkaBBANMeY1ocoSfrf9CB86seb6bNqVSWKB/3RlaEKoCRxAIIALNDAKWBcg
ACiK8iEAoCCXT2dqVb/Xui5cM/eoJgBoKEFqscTw/iQFDVfW6qXO8nolsQD7+H+ADA0vKc2BTgudsE6cEChIExdkAcQIAPSC62ZmawsoUFkYdmRi
GQgxRrFo4xdNU7/oO2w+6jxR6+ik3790n/8PIv8Z/i7RHR9gJmIBoA3ABBfAgI9iTYDJALJRvlnybtkg3oxdCji9Hky0Zn7fAQ6dWZ8vWa61nZqV
8S4AUP4nyB/DkwK162H/GYAMccIYERIGBECuWaFO781rIqCAPC6HHYANEgkQ8F4Jpt12K3XRvLvvmFkLPOlHBAtyo7vTarXYUoAAspAGL0gUkDCE
XITdSq5epk5bHo1YrGMNzprAo/ohs7xHAM2cOG2+s6tWq+PWSTAJ9PT/BW9//TE8vQKReIsAKtAKQCDms+kUJMLzXh5IsAAyNQBQYSyyHypPzwQh
JmCUitX9wHgbQMBhoxK3d/sPFpVgmPVAop/In8Njy0rL4z56YQ0QYDOUy2ImAEckuRj0p0hFYgF41GKpIYBuwCE5QCWUm8NM5CMA8dvOg9sknx0a
IICVP4bnpMaHDlLQ6ALIQxvCVoMLLEcEADJQok6rTMgsFwIFAQIgEjHLfqj3wu96ABNy/vTFCg9Yh8Z7FujrBwp4K2rLw10L3LBSKmE3VkAOUgm2
GpKajBWR+EAtGt1TC2VmXGrgYG3TSNYMzMkHXcAhUHDefuxbgDhgD8Bf42PLCvPjPgKokoYU2xHkIMkKtuoAIEmioBaFyrMm2cDGgIN9qJwExQdl
OOjEMGhAEniywF9PAMZn14yPnX0syNATQk8GyegSEYCQliSNPpjIA4CtbWAUar8Mez9kwCQW6T5uw6KQiP2+zfU+AX8Mjz8h+HN8akW7Q9JxvVZF
N8CSBO0oQAAa8PlBUslCLbe1ZWdOAoxOJDYhA2EYRMVrpk8M4fSh8za/Keu74PDX4UEKxpYUxod2667VrFVrVeKIbD+aSSMNaeICqVLpYmvTzoQC
jAlKEqQeTgAaMczMn2hEYQbpaFehDnUJ+Pp1fAAAuKHG2dkHAPU6AUBCgQWA72ksBdlawbe1uYO5z6ISy81MAAAYxNCIRT8xh0Lq3FGjBVgCRkbH
BgD8NTyypHQctO/YigReQEYjsAHMSyiZTC6dKlTTlHV/D7J/NIJ6AUCY1ggl5k/N4WEa2Po21CVg/PvS3FTXBt9AxkdmZIaHzj12BQ2cDYgj5nFC
hdEknycYStd+ytbB2QSYlwg1dJjDuFQipetzAKBvXx2GLpQQMCGQrnxn3RD1f5samVxROw/27zAb1Wo11hFxQsX+CAfVTOqykvb5cgdR0gK5lBh8
HMYkQ2c4+RQAi2pp6EvXA3ir67K54fE+AKBgTmFCGxAj1CpdBJiSyJQM7cj1zQVltbsx5Z2g88MQwAEXWDMGmM+4ABM2rY1/6QGYlUFrODb8BAAo
WNXsHBAA2BySEQ0nFMhJBTInXBWTFGVz7EZpfLWAcU1soDmRDSyEn1kJOoE0LOgTMCVYT2pXpgkFLIBvYyOkIrXu2AkJEhJ2qFCciRRyV+VczGt1
EAJIEyL7sRHh7Kl+KD104M2Vh5cAXOq5HoDxJbnhQS9bHEMv6AKYHOGvmR5xRkIKGpiQKjCngzPisHhZqJbjXq/dGWJfOkB7lD9UexwX/L8bCb65
WBmMRp+5gFk+3iNgUqi2RJ3aFR5S8K1ng4luNkQAwAEAwGgok8WCYrmUhuHUcdh9tmBkF57dxTHJRZrAawDRk0O30+k+HGSEWICtAsPTEsNeiDHJ
50aAAlb/928Towty0xFkw64b1DEYAEAFmqRStZiIUdaWO9qlNhgJaERyE0cnkxiCrwEcHrRb23Z7p48AModZPj3UqwKLMEVjKymYBAqmWADfp0a4
Qp27c3d31zMCAYBmqNZKceo0tn3QDzdQapDIDByNVGqMREKvC0/Gbz2Pb7cP+4tnHt3KcN8FV3UuGNR2DWvfR8bHp1j936fHRhaUJigI9yQZAII6
5MRyuQLF4SpOeX3bzqeuKxSJGKVSDUctgYz8PBFjA2i3nZ354/7zDCCgCYCIWUlcEKrwH+NzcjOMsyeMRbk0NtIH8H1yhLeqi3aaAwDAFWutZil9
Tnmtg/qBUvApiZqjxCWZyAsAbofVG0vV7mGOyjrJwlaE2TNKp/oWgC4cQjcEvczKFACYYgHM8MZGsT9v77fJsI6GQCDN60TM67ViAAwucgF8sZID
pdD1shmBDthLxcvtzn2csm672bzhYi3wR9cC2M1AMkE3HAME0wBgZgYomJUa3Q9kpfwe5Bb7g1IGHt9nc7iPn6+yQRUQyzkyker5og1DR91N3+lZ
vtq4b9fOIHACJAualQssAX8OD8/KTScsLy5wQ6RgehoBzPBGIT53OvD0d8jA3V3zJpeKw3xm3XZ4jukXmXUXuiKOVKQORZ73o0dIQLJYLjfabZjn
c84o9M/QjI4NEQ/4E+qQmq0eZFlpZmQMABD9s3yIRIW+ksYWCNqQy2I+jqOJP+04CLxcpA1HQmqRlCMRql/u6bgbMe959uqm3rpvN+Nea+sQF7DZ
OgQAxoe/S43/JaxFmKgZ3HBsEgDMIIBZ3ihvVetn5yGYSeN+q8+a2HY4Pcdv7UmphRIAsPGsHcMGHAhI5AFAs3F7V4h5bZ0Azi7ThACwwNhSz23g
3bUhnAAKugDm+BMTAqUt6bf6/X6r1R+3JfL19sEhpFT69YY0swEAxAgg9JwAq/cslS/cQDlp3DYTlG/bzbg0guGhLgFTK7pwN3WBDYxog0nwAXh+
kMnReZm+ve9w4HpRveloO91IPv3WaQAAIH4JAEegOIRAJn95U4WaXr8tnnmt+4cW1VzXA6ABl5t6azy4uK8WTIwQG4D6uVn+KB9C5OgQxQ1yFI7+
8jgCAfDSBGG33XcaS2ZzhRtoKcAR6ymvN2s2QBIYYgkYY5NA7w88Ogl/dGJqmk8AzM1wufjzwX0Bmv7FmQBigpdOeOiwnnrPM1nwAWhpSsWb+tWZ
90wP89DQECEA6pDxb3YTkwYJQYZcGAAwx+cuKM2hUIgmS3E0Tb+zMYpO+CIMw8609zSWAAKKN9jZXhVKpQRFaSXggkPDw2CAiWXo5E7Yl/07Gj3G
VDAxOsnrAZjhTq++WA/+RYfHhuGzRARJGHIQdZFK566gi7jBlu6qmL/AdTkgAEah8fHvTy9PB8DMR2AD3giXAAD9c7M8rgAgMvTHLR5JRM9TMUyg
3tOzRCqdv2aX27GdvMlvrvGHhoYBwPj42EJ3OT8acDsdLbt9v2OEdDzK4wMCBDDHn5z9YNjvp2IlpOJnxejEuQ0ExJOpbOGa9NT5XD6bK29rV8bQ
A0D/OK4GEQCHToc9YQW5tCuXR0e5fQCz01ASdz8DgBSjZ+XYjR54lkim8qifbLdk09mSXbH0FRhAAsa/S3Se40AoFHU7Mv5zyHi+c9v6CneEy8c8
NDc/vzDP54KbfDhq9crxU0NCM0ed9NZpjBCAC84EQDqV+wkDIepHABPQ+IawEkcfSpnS3f7+fqve0isWRkd5/B6AWR4f/eSDXb9eQzLQkkEVtIIH
JpLoAcT+MEylUgWbUtAnACyw+9/d3d1j920i1YYUC64QDGiE3NHJHoAFiMRlsNMHZzd6LRk2pXsIAAmwYQgmUhAC7HBNJuttPXFBon9kYlmu0WlA
1OuK9XU1kQ2NUgg2mCYAFgDADBfckI6+mwX6TelTWx49QA8EAmCCuSEAsqA/mbNrheCCqH9qYmSEvywUClCWn0QgmBsdmSAAFlDmePyVjZ3HQ6xB
v8qD/bb8aTDBHAghmEjloRW46QMo6hWLX7sApsZGxriTk5MTIKPPZATCoA9gYYa3KNPf7TvYvv5tBL3BpD+ahZ32rW4IlqqVEvoA7vqkt7WrPNYC
uEc0MTY2NgLy9ZmMgH4ef7YLYHERKBCuWy/iNrsDayHNvL1HT0YzujecAgFe6jyRzEIVAgBFsumWTGT1yuU+Ad+mv5GtKnj+MXxsUIwywZ3gdYOA
6F9cADdUbEJHYoXG3n0cfcMM3eG0P55HTpxZLwnB/HUZGgHceM1nU4lENwuyBHybxu5/epo3NTnJfRIeD/MgAOjqX1yc5c5KtOmUP0b5/NtOT/St
Ubc3nu+QBYoIWwXRA8v1Btl4KeCCdzKz3nfBKbb5B+FP8waFT9TPkhgkAJbmeTzBuv32Z6LbD7+ePfsLFN0lmuihnSXgsgRzBEwTpWIhn4rHU3rF
/NcuAX39yEEPAnz+TD8AWFpaWpzhYmPU+pm9oLxeIOFVS8ou0UTC3UWqI8ZtO/VCFcwUqk2y6g9ueJmKJ1JsFiQEsALkQwxw8V9fJgkPM6wLLqEA
BStAAdTz5BmFM8nxq7337iJVsLtM92CFHJTO5ktN3HxqwFRZzIMFiAt2PWBibGR0bOxlAD4Jlz/fBwBuCP35bfFnuYxTobXpfhYMkadlOnAGDS5U
HvhOgYD8TeMW5pkegERyc+371y4BE2Ok6C8sLizMI9vzs/wBmeHzuLzZPoClOS70hs3S5XW1UQYEuC5AP2vHeguVEA9GXKoFAIlstlC9g6EKKajX
SvlUyqYVjgx9JQRMjk0srK6ursmV8q5IV5+JcJ7HRxck+pcXeDzhur12mb+uNKtxiso6T54fFDPgvlF3sRq6ItcDdZoqFEowi8BUh/vg9Uohne+5
IMw+E6Mza1qtVmc09cSAe/dsZdBodLr1FT5vbqEHYGmWOy/VNy4z+Xz59ubc250xn3qB/mJ1iCzXGx993uxNqXHPzpW4wlArXtohCxILTEIW5kJg
+e3uvZOTk6Ojo5OToHvbat32QGl0O50O565RNk+8ABBggVjgcYGCPO5VlRvZWG91jE0Coe5yfai/YbHh9nmvqvXbdrtDBlucaitV+7qA6AcCJkfA
ptWLgntghryPx64eHh8fHjrt+/aDY13ABQp6AJbADWX6y0Q8mUiXS3EYbw7CfQCRgFoo7W5YsFs2SpMvVmy22p1Op8dBo7GvV8x+BQ+A2Q8sMK/Q
X1ptO8cRPM4JPUwk4LD5zqudzv7+XatWbrW1qzPcmT6A5TmIRG0u7o/HE9lSPub1Ow6fYnBwy+aECRikkvWt8/Ldfbtz0EfQundoV7hQaXD4nBzl
CrX7CZ9tpxdOUL6gfvuynQdE26zW23rFMo83t9gDABQI1m0J3LNKFIpAgd3dZeCot2l18rRtJ5RtxRt4/K53HO/+FncI54GAMZYAvsTYOd/66Xxy
Jejhrb5kGw1w26qVEC+PpYA0Cctz3Lk1re38DBCkisQLAt0VOrJt5+rvnIaCjE68tpXYh6d/eOhRcNt+0IELAgETBMCSwtyJbQ36Mjbxvou7AwRw
Wy+12vo1mErmewAEi9M8mJQvyL7p1fUZZe3aIIypR6xjz4p1t253VBIA8AAEIAACYb+zoxaMfh0GAFPTk6OTK1pnk/LCoEwPjFHbvvMy2uAegqbS
tiuWu27IUoCRuOnHndt4vnjhhSk7jH8NyZds3dL0wOa1QbZ1UXtAOThgIXTcJvlcl4Bp7uiM1HyQoM4GExodhUCM5ToPnXvwmHqx7VA/2UAA/xb4
/BXoS5CCzE2S2so40QYwkGw837xm6CPGrLXGEh36kUWAZnj0aIgLTkxMTvMmJpaUlgOf1zaYz8hqmi9BnOD+tnFz39ZLZycwGS0REwAF0JoBBQAg
VSqc+Ug+JjvVeFprcPueYXZ3bN5Y8zH0yJLQ6biPTIoF6Lyg+EDpneCuaJw1L2V3hgebm11wgrP6wQEBUK61YUbidgGQxnVhGiiwXSCAcvmCLBRH
ImGLihxgiA4e4aCZQ7uPSnSYI9YMnQN6R83G4AQMvrwJvtTc9p/6Wp4BHwQbQCDGrjskDpr10n4H4mByps+AYBm7083EBQCoVlgAASakEUteHuEA
AHsOG3VWBd0sBe49o3SW6Ofypvlc7rzC2aBObc7gMwCMu2WNZdEG7btWo3zv1ElmuN/n+wAEC9id2hLxeK7BAohGQiaZEA+x0C8OMuH5AF+83sZI
BBSMZR1C4Ct24dDxcLnLSnvyFFLJsw6XJoEYv304wLzRhEqql8+DDfomEAhmeRAI+Uwi26wTAMd4XlH6+hgPHg8jJzSK95iNHwIwNvF7BphBAArb
2ZbNefSixaYPck82qLQ6JsUSeuETgMUZvkBhq/782WpcgBN6/oZWVKTZfX2QCVfIwQjeWLZxt//A0CbF8ih6IBdbLf4ktDe2C0jm0Ze7KofbVird
jYNqO2BSLD5nQLDAn4XeDEpc+Yz4gEGMKSD01mG2v3GJ+jSWurk72DEqBd0QhJZ3dpbPnVndvOk8Hr8CsOvwxwgAzN0PRzrJLCQCKAaCvswjAr3r
4Zry5Z0wBIjkz3YpB88T/g1usHXqS9j1WhnRDxPHJFn5QBvI9Jbjl3tb5FyDL3GPANp3DrNeIeB2M1EfAETCrFChM9ko6+2jWSmUPl9AGgQQRQRe
yqqVCWe6sxdMPqTtHf3KXVhVmSMv1j1wZyFNnZU64IUdh06xusT9imslbJvOyix/dJS3vKrQbsU74ICSjd1nh1U4zw8ou+zW800F+v/g5AdDGPzP
XdEFXh90cW/7qGz7oN2hzesC3gj766xMdAWjiSdQbFYcGxKR+sVpJc6LE9oWu02/Lpzlk0kTmt/5WeyAlwUrq6srcsMbAGCi8qXBxzqP5vWVBRzO
SMu8OCBLi/PziyuKzaZeShyQfu9gc3BHr9eqFLIBUSiUKrXOaNAZLeE3D7fEEvfYkzkMKqVc2e2Zlc8FvqG16ZVvHJjmvHzBsEWj3tDp9fpNVvR6
o8lssXh2PZ7dwFvHyp0/redXOEvcOUwmI3kjYiSCH/AL/abVti4B/S8PbL462s2cmNVKtdHZuf2ZTuUq+1CV3l1tirodft/59e1to05y2Fty8LAf
P/NvypXm1+ckXgNgQhaVRLlhfuw4HO2Dh0Nc7X7nlgF97IQydlFsVsuVBh7nazabZMOswQoMWc37JnQStnX1Wwf8OW/tGcPYJlEaA0duz2EgeHz8
/iWHaMAJGfTiCubpnwNy2fsk/7NSiXspcpb1jdVLzttrqGoxe8HhUyfccX3Xe5bFtc2r62vcqIaP3W17kHItE6Osm7q39+jfv+IRgPaf/hyC01jy
snCZy+d7BxbwCE06k7+8vkrGKL/+V5dMfnnJxfA7l1zciIC6SOFJkUwWFLPnZlKp7PV1GtcHbGbPLxbLOL+6Yrj7O9d8aDxt6aViFynU3j2+BcP+
1VU2Hjv1Wu1Qh3/rms9vX3QKu9vb7A2XZIocombPzqTjMep0y2rf2f07/D9e9Tr+6Pbk4UEL73l4qbPuVYdsKnFxFvN6fTb7TiAa/Z8vu518dOUo
TC7aUKenAIKicN8SHn4L1DsglYT/X677HTodzbINb1edomxtba5r9Q7n4f984VH8qQuPQM/J4aHb6XDsd9p2rUIhW1NoTTue//79zwF0r3zqVFKh
cE2l++jKZ6Cbtlxmg1omEq0pdZaPI/hTl15dBpX0M5demadLr2IpiZ/Qh3nsc9d+g7997XfD7Dn51+4dk3Lsghf/zYvPdOjfAUD2mf/B1e/PXVX7
9OX3UO/yu+6ty++S7uV3Xffye/Bfvvze4+FT1/8Dv3X9//8ATcAm0x3GkSoAAAAASUVORK5CYII=
"""


class Mask:
    """A shape in one colour on the grid, kept as runs: rows[y] = [(x, length), ...]."""

    def __init__(self, grid):
        self.h, self.w, self.rows = len(grid), max(len(row) for row in grid), []
        for row in grid:
            runs, start = [], None
            for x, on in enumerate(list(row) + [False]):
                if on and start is None:
                    start = x
                elif not on and start is not None:
                    runs.append((start, x - start))
                    start = None
            self.rows.append(runs)


def chinese_shapes(text, faces=("SimSun", "Microsoft YaHei")):
    """Chinese characters as 12 rows of on and off: {character: rows}, drawn by Windows into a small picture in memory.
    SimSun has shapes made for exactly 12 pixels. Every Chinese Windows has it, and Windows 10 and 11 in English do
    too. Without it, the next of `faces` is used (or what Windows has instead). Empty off Windows."""
    if os.name != "nt":
        return {}
    gdi, pointer = ctypes.WinDLL("gdi32"), ctypes.c_void_p
    for name in ("CreateCompatibleDC", "CreateDIBSection", "CreateFontW", "SelectObject"):
        getattr(gdi, name).restype = pointer
    wide, high, bits = 12 * len(text) + 12, 12, pointer()
    header = struct.pack("<IiiHHIIiiII", 40, wide, -high, 1, 32, 0, 0, 0, 0, 0, 0)
    dc = pointer(gdi.CreateCompatibleDC(None))
    picture = pointer(gdi.CreateDIBSection(dc, header, 0, ctypes.byref(bits), None, 0))
    old = [pointer(gdi.SelectObject(dc, picture))]
    for name in faces:
        font = pointer(gdi.CreateFontW(-12, 0, 0, 0, 400, 0, 0, 0, 134, 0, 0, 3, 0, name))      # (3: no smoothing)
        before = pointer(gdi.SelectObject(dc, font))
        face = ctypes.create_unicode_buffer(64)
        gdi.GetTextFaceW(dc, 64, face)
        if face.value in (name, {"SimSun": "宋体", "Microsoft YaHei": "微软雅黑"}[name]) or name == faces[-1]:
            break
        gdi.SelectObject(dc, before)
        gdi.DeleteObject(font)
    old.append(before)
    sizes = (wintypes.LONG * 20)()                      # (a TEXTMETRICW: its 4th number is the space above the letters)
    gdi.GetTextMetricsW(dc, ctypes.byref(sizes))
    gdi.SetTextColor(dc, 0xFFFFFF)
    gdi.SetBkColor(dc, 0)
    for place, mark in enumerate(text):
        gdi.TextOutW(dc, 12 * place, -(sizes[3] // 2), mark, 1)
    gdi.GdiFlush()
    raw = ctypes.string_at(bits, wide * high * 4)
    for thing in old:
        gdi.SelectObject(dc, thing)
    gdi.DeleteObject(font)
    gdi.DeleteObject(picture)
    gdi.DeleteDC(dc)
    shapes = {mark: [[raw[(y * wide + 12 * place + x) * 4] > 127 for x in range(12)] for y in range(high)]
              for place, mark in enumerate(text)}
    for mark in shapes.keys() & set("，。：？“”"):         # (these are mostly empty: one empty column on each side will do)
        inked = [x for x in range(12) if any(row[x] for row in shapes[mark])]
        if inked:
            shapes[mark] = [[False] + row[inked[0]:inked[-1] + 1] + [False] for row in shapes[mark]]
    return shapes


chinese = {}            # the Chinese characters used so far, as chinese_shapes gives them


@functools.lru_cache(256)
def text_mask(text, bold=False):
    """A line of text as a Mask: 7 units high, or 12 when it has Chinese in it. Bold is one unit wider. What is in
    neither (a champion's name may have it) is a question mark."""
    unknown = set(text) - set(LETTERS) - set(chinese)
    if unknown:
        chinese.update(chinese_shapes("".join(sorted(unknown))))
    high = 12 if any(mark in chinese for mark in text) else 7
    grid = [[] for _ in range(high)]
    for mark in text:
        if mark in chinese:
            shape, top, after = chinese[mark], 0, 0
        else:
            shape, top, after = LETTERS.get(mark, LETTERS["?"]), 3 if high == 12 else 0, 1
            if bold and mark in BOLD:
                shape = BOLD[mark]
            elif bold:
                shape = [[(x < len(row) and row[x]) or (x and row[x - 1]) for x in range(len(row) + 1)] for row in shape]
        wide = len(shape[0])
        for y in range(high):
            inside = 0 <= y - top < len(shape)
            grid[y] += (shape[y - top] if inside else [False] * wide) + [False] * after
    return Mask(grid)


@functools.lru_cache(16)
def number_mask(text):
    """A number in bold digits 9 units high (a comma goes 2 lower)."""
    grid = [[] for _ in range(11)]
    for place, mark in enumerate(text):
        shape = DIGITS[mark]
        for y in range(11):
            grid[y] += (shape[y] if y < len(shape) else [False] * len(shape[0])) + [False] * (place < len(text) - 1)
    return Mask(grid)


@functools.lru_cache(None)
def lcd_digit(mark, wide, high, thick):
    """A digit made of up to seven bars with pointed ends, as an LCD shows it, as a Mask."""
    grid, half, middle = [[False] * wide for _ in range(high)], (high + thick) // 2, (thick - 1) / 2
    for name in {"0": "abcdef", "1": "bc", "2": "abged", "3": "abgcd", "4": "fgbc", "5": "afgcd", "6": "afgedc",
                 "7": "abcf", "8": "abcdefg", "9": "abcdfg"}[mark]:
        for side in range(thick):
            if name in "agd":                   # across: at the top, in the middle, at the bottom
                y, cut = {"a": (0, side), "g": (half - thick, int(abs(side - middle))),
                          "d": (high - thick, thick - 1 - side)}[name]
                for x in range(1 + cut, wide - 1 - cut):
                    grid[y + side][x] = True
            else:                               # down: f and b in the upper half, e and c in the lower half
                outer = side if name in "fe" else thick - 1 - side
                inner = max(0, int(middle) - min(side, thick - 1 - side))
                upper = name in "fb"
                y, length = (1, half - 2) if upper else (half - thick + 1, high - half + thick - 2)
                start, end = (outer, inner) if upper else (inner, outer)
                for step in range(start, length - end):
                    grid[y + step][side if name in "fe" else wide - thick + side] = True
    return Mask(grid)


@functools.lru_cache(None)
def face_mask(name):
    rows = (int(FACE_ROWS[name][at:at + 8], 16) for at in range(0, 256, 8))
    return Mask([[bool(row >> (31 - x) & 1) for x in range(32)] for row in rows])


def run_time(seconds, lang):
    """How long the run has lasted: 37 seconds, 42 minutes, 1 hour 42, 3 days 4 hours."""
    seconds = int(seconds)
    minutes, hours, days = seconds // 60, seconds // 3600, seconds // 86400
    if minutes < 1:
        return ("%d秒" if lang == "zh" else "%d SEC") % seconds
    if hours < 1:
        return ("%d分钟" if lang == "zh" else "%d MIN") % minutes
    if days < 1:
        return ("%d小时%d分" if lang == "zh" else "%dH %dM") % (hours, minutes % 60)
    return ("%d天%d小时" if lang == "zh" else "%dD %dH") % (days, hours % 24)


def mix(one, two, share):
    """Colour `one` with this share of colour `two`."""
    return tuple(int(a + (b - a) * share + 0.5) for a, b in zip(one, two))


def fade(stops, at):
    """The colour at `at` (0 to 1) of a gradient: [(place, colour), ...]."""
    for (start, one), (end, two) in zip(stops, stops[1:]):
        if at <= end:
            return mix(one, two, max(0, (at - start) / (end - start)))
    return stops[-1][1]


@functools.lru_cache(512)
def tint_table(value, share):
    return bytes(int(old + (value - old) * share / 100 + 0.5) for old in range(256))


def inset(row, high, cut, step=1):
    """How far a row of a box with cut corners starts from its sides, the cuts in steps of `step` pixels."""
    return max(0, cut - min(row, high - 1 - row) // step * step - step)


class Picture:
    """A picture being drawn, in real pixels: rows of red, green, blue. It is sent to Tk as it is (ppm)."""

    def __init__(self, wide, high, colour=BLACK):
        self.w, self.h = wide, high
        self.x, self.y = 0, 0           # where its corner is in the window: everything is drawn at the window's places
        self.b = bytearray(bytes(colour) * (wide * high))

    def rect(self, x, y, wide, high, colour):
        x, y = x - self.x, y - self.y
        left, top, right, bottom = max(x, 0), max(y, 0), min(x + wide, self.w), min(y + high, self.h)
        if left < right and top < bottom:
            row, step, at = bytes(colour) * (right - left), self.w * 3, (top * self.w + left) * 3
            for _ in range(bottom - top):
                self.b[at:at + len(row)] = row
                at += step

    def tint(self, x, y, wide, high, colour, share):
        """Mix a colour into what is there already."""
        x, y = x - self.x, y - self.y
        left, top, right, bottom = max(x, 0), max(y, 0), min(x + wide, self.w), min(y + high, self.h)
        if left >= right:
            return
        tables = [tint_table(value, int(share * 100)) for value in colour]
        for row in range(top, bottom):
            start, end = (row * self.w + left) * 3, (row * self.w + right) * 3
            for channel, table in enumerate(tables):
                self.b[start + channel:end:3] = self.b[start + channel:end:3].translate(table)

    def mask(self, mask, x, y, unit, colour):
        """Draw a Mask with its units `unit` pixels wide."""
        for number, runs in enumerate(mask.rows):
            for start, length in runs:
                self.rect(x + start * unit, y + number * unit, length * unit, unit, colour)

    def crop(self, x, y, wide, high):
        part = Picture(0, 0)
        part.x, part.y, part.w, part.h = x, y, wide, high
        for row in range(y - self.y, y - self.y + high):
            start = row * self.w + x - self.x
            part.b += self.b[start * 3:(start + wide) * 3]
        return part

    def octagon(self, x, y, wide, high, cut, colour, step=1):
        """A box with cut corners, the cuts in steps of `step` pixels. `colour`: one, or a function of 0 to 1 (down)."""
        for row in range(high):
            side = inset(row, high, cut, step)
            self.rect(x + side, y + row, wide - 2 * side, 1,
                      colour(row / max(1, high - 1)) if callable(colour) else colour)

    def bevel(self, x, y, wide, high, cut, thick, light, dark, step=1):
        """An octagon whose edge catches the light from the top left: its edge only (what is inside stays)."""
        inside = [bytes(self.b[((row - self.y) * self.w + x - self.x) * 3:((row - self.y) * self.w + x - self.x + wide) * 3])
                  for row in range(y, y + high)]
        inner = max(0, cut - thick // 2)
        side_light, side_dark = mix(light, dark, 0.28), mix(light, dark, 0.72)
        for row in range(high):
            out = inset(row, high, cut, step)
            place = row - thick
            if 0 <= place < high - 2 * thick:
                into = thick + inset(place, high - 2 * thick, inner, step)
                top = row < high / 2
                corner_row = out > 0 or into > thick
                left = (mix(light, side_light, 0.4) if top else mix(side_light, dark, 0.6)) if corner_row else side_light
                right = (mix(side_dark, light, 0.35) if top else dark) if corner_row else side_dark
                self.rect(x + out, y + row, into - out, 1, left)
                self.rect(x + wide - into, y + row, into - out, 1, right)
                at = ((y - self.y + row) * self.w + x - self.x + into) * 3
                self.b[at:at + (wide - 2 * into) * 3] = inside[row][into * 3:(wide - into) * 3]
            else:
                self.rect(x + out, y + row, wide - 2 * out, 1, light if row < thick else dark)

    def line(self, x0, y0, x1, y1, unit, colour):
        """A line on the grid (in units)."""
        dx, dy, x, y = abs(x1 - x0), -abs(y1 - y0), x0, y0
        step_x, step_y, error = 1 if x0 < x1 else -1, 1 if y0 < y1 else -1, dx + dy
        while True:
            self.rect(x * unit, y * unit, unit, unit, colour)
            if (x, y) == (x1, y1):
                return
            twice = 2 * error
            if twice >= dy:
                error, x = error + dy, x + step_x
            if twice <= dx:
                error, y = error + dx, y + step_y

    def resized(self, size):
        """A square picture at another size, each new pixel the average of what it covers."""
        out, scale, old, spans = Picture(size, size), self.w / size, self.w, []
        for place in range(size):
            start, end = place * scale, (place + 1) * scale
            cells = range(int(start), min(old, math.ceil(end - 1e-9)))
            spans.append([(cell, min(end, cell + 1) - max(start, cell)) for cell in cells])
        rows = []
        for row in range(old):
            line = self.b[row * old * 3:(row + 1) * old * 3]
            rows.append([[sum(line[cell * 3 + channel] * part for cell, part in span) / scale for channel in range(3)]
                         for span in spans])
        out.b = bytearray(int(sum(rows[row][x][channel] * part for row, part in down) / scale + 0.5)
                          for down in spans for x in range(size) for channel in range(3))
        return out

    def ppm(self):
        return b"P6 %d %d 255\n" % (self.w, self.h) + self.b


def windows_language():
    """"zh" when Windows is shown in Chinese (any zh-*), else "en"."""
    if os.name != "nt":
        return "en"
    return "zh" if ctypes.WinDLL("kernel32").GetUserDefaultUILanguage() & 0x3FF == 0x04 else "en"


def screen_scale(root):
    return root.winfo_fpixels("1i") / 96


@functools.lru_cache(None)
def window_calls():
    """(user32, gdi32) with what the window uses of them."""
    handle, number, yes, anything = wintypes.HANDLE, ctypes.c_int, wintypes.BOOL, ctypes.c_void_p
    return typed(
        ctypes.WinDLL("user32", use_last_error=True), ("GetParent", handle, handle),
        ("GetWindowRect", yes, handle, anything), ("ClientToScreen", yes, handle, anything),
        ("SetWindowRgn", number, handle, handle, yes),
        ("MonitorFromPoint", handle, wintypes.POINT, wintypes.DWORD), ("GetMonitorInfoW", yes, handle, anything)), typed(
        ctypes.WinDLL("gdi32", use_last_error=True), ("ExtCreateRegion", handle, anything, wintypes.DWORD, anything))


def only_body(root, wide, high, corner, owner=None):
    """Cut a Tk window down to its body: a box of this size with cut corners (before it is shown, and again when its
    size has changed). Its title bar, its frame and those corners are then no part of it, for the eye and for the mouse,
    and Windows draws no shadow, edge or round corners for a window that is cut. It keeps the styles Tk gave it. So to
    Windows it is like any other window: in the taskbar and in Alt+Tab, to be minimised, restored and closed. With an
    `owner`, it stays above that one, is minimised with it, and is in neither. (With Tk's own `transient` it would be a
    new window, with its frame, whenever the owner is restored.) Returns where the body is in the whole window."""
    if os.name != "nt":
        return 0, 0
    root.update_idletasks()
    (user, gdi), whole, place = window_calls(), wintypes.RECT(), wintypes.POINT(0, 0)
    outer = user.GetParent(root.winfo_id())
    user.GetWindowRect(outer, ctypes.byref(whole))
    user.ClientToScreen(root.winfo_id(), ctypes.byref(place))
    x, y = place.x - whole.left, place.y - whole.top
    shape = struct.pack("<4I4i", 32, 1, high, 16 * high, x, y, x + wide, y + high)      # RGNDATA: a rectangle for each row
    for row in range(high):
        side = inset(row, high, corner)
        shape += struct.pack("<4i", x + side, y + row, x + wide - side, y + row + 1)
    region = gdi.ExtCreateRegion(None, len(shape), shape)
    if not region or not user.SetWindowRgn(outer, region, True):        # (from now on the region is Windows')
        raise ctypes.WinError(ctypes.get_last_error())
    if owner:                               # (-8: GWLP_HWNDPARENT; a 32-bit Python has no such function)
        typed(user, ("SetWindowLongPtrW", wintypes.HANDLE, wintypes.HANDLE, ctypes.c_int, wintypes.HANDLE))
        user.SetWindowLongPtrW(outer, -8, user.GetParent(owner.winfo_id()))
    return x, y


class WindowOutput(io.TextIOBase):
    """What the program prints, for the window's log."""

    def __init__(self, hear):
        super().__init__()
        self.hear = hear

    def writable(self):
        return True

    def write(self, text):
        self.hear(text)
        return len(text)


class Body:
    """A window that is only a red body with cut corners (see only_body), on which everything is drawn in units. What is
    in `hots` is clicked when the left button goes down and up on it. Anywhere else, the body itself is dragged: all of
    it stays on one screen, the one where the mouse is, so that its keys can always be reached."""
    CUT = 12                                # its cut corners, in units
    over = pressed = None                   # what is under the mouse, and what is being pressed (names in `hots`)
    held = None                             # where the mouse holds the body while it is dragged
    inner = (0, 0)                          # where the body is in its whole window
    closed = False

    def prepare(self, tkinter, root, unit):
        """Get a new Tk window ready. It is only shown in the end (appear)."""
        self.tkinter, self.root, self.unit = tkinter, root, unit
        self.drawn, self.hots = {}, {}      # what each part was drawn from; {name: (x, y, width, height, what to do)}
        red = "#%02x%02x%02x" % SHELL[1][1]
        root.withdraw()
        root.resizable(False, False)
        root.configure(bg=red)
        self.canvas = tkinter.Canvas(root, highlightthickness=0, bd=0, bg=red)
        self.canvas.pack()
        for event, action in (("<Motion>", self.moved), ("<Leave>", self.moved), ("<ButtonPress-1>", self.press),
                              ("<ButtonRelease-1>", self.release)):
            self.canvas.bind(event, action)

    def draw_shell(self, wide, high):
        """The body itself, of this size in pixels: `base`, which everything else is drawn on. (Again: in place of the
        one there was.)"""
        unit, cut = self.unit, self.CUT * self.unit
        self.canvas.configure(width=wide, height=high)
        self.canvas.delete("shell")
        self.screen = self.tkinter.PhotoImage(master=self.root, width=wide, height=high)
        self.canvas.create_image(0, 0, anchor="nw", image=self.screen, tags="shell")
        base = self.base = Picture(wide, high, SHELL[1][1])
        base.octagon(0, 0, wide, high, cut, lambda at: fade(SHELL, at))
        dice = random.Random(2)                         # flecks in the red
        for _ in range(1500):
            base.tint(dice.randrange(wide // unit) * unit, dice.randrange(high // unit) * unit, unit, unit,
                      *dice.choice((((255, 190, 120), 0.16), ((255, 150, 120), 0.10), (BLACK, 0.16))))
        base.bevel(0, 0, wide, high, cut, 2 * unit, (236, 132, 112), EDGE)
        base.bevel(2 * unit, 2 * unit, wide - 4 * unit, high - 4 * unit, cut - unit, unit, (206, 90, 76), DEEP)

    def appear(self, middle, owner=None):
        """Show the window, with its middle at this point of the screen."""
        self.cut(owner)
        self.put(middle[0] - self.base.w // 2, middle[1] - self.base.h // 2, middle)
        self.root.deiconify()

    def cut(self, owner=None):
        """Cut the window down to its body (only_body), as it is now: as it opens, and when it has become wider or
        narrower."""
        try:
            self.inner = only_body(self.root, self.base.w, self.base.h, self.CUT * self.unit, owner)
        except Exception as error:          # (then it has its frame, but everything in it works)
            log.warning("the window keeps its frame: %s: %s", type(error).__name__, error)

    # -- where it is -----------------------------------------------------------------------------------------------
    def middle(self):
        return self.root.winfo_rootx() + self.base.w // 2, self.root.winfo_rooty() + self.base.h // 2

    def work_area(self, at):
        """(left, top, right, bottom) of the screen at this point, or of the nearest one, without its taskbar."""
        if os.name != "nt":
            return 0, 0, self.root.winfo_screenwidth(), self.root.winfo_screenheight()
        user, info = window_calls()[0], (wintypes.LONG * 10)(40)     # MONITORINFO: its size, the screen, its work area, flags
        if not user.GetMonitorInfoW(user.MonitorFromPoint(wintypes.POINT(*at), 2), info):
            return None                     # (it has just been unplugged)
        return tuple(info[5:9])

    def inside(self, x, y, at):
        """(x, y), or the nearest place from which the whole body is on the screen at `at`. (Should that be too small for
        it, its top right corner is on it, where its keys are.)"""
        area = self.work_area(at)
        if area:
            x, y = min(max(x, area[0]), area[2] - self.base.w), max(min(y, area[3] - self.base.h), area[1])
        return x, y

    def put(self, x, y, at):
        x, y = self.inside(x, y, at)
        self.root.geometry("+%d+%d" % (x - self.inner[0], y - self.inner[1]))

    def stay(self):
        """Come back when it is not wholly on a screen: one was unplugged, or has become smaller."""
        if self.root.state() == "zoomed":       # (another program has maximised it: Tk could then not move it any more)
            return self.root.state("normal")
        x, y, at = self.root.winfo_rootx(), self.root.winfo_rooty(), self.middle()
        if not self.held and self.inside(x, y, at) != (x, y):
            self.put(x, y, at)

    # -- pictures ------------------------------------------------------------------------------------------------
    def part(self, x, y, wide, high):
        """A part of the window (in units) as it is before anything changing is drawn on it."""
        unit = self.unit
        return self.base.crop(x * unit, y * unit, wide * unit, high * unit)

    def show(self, picture):
        """Put a drawn part on the screen."""
        self.screen.tk.call(self.screen, "put", picture.ppm(), "-format", "ppm", "-to", picture.x, picture.y)

    def words(self, part, text, x, y, colour, bold=False, shadow=None, middle=False, unit=None):
        """Draw a line of text at (x, y) in units (`middle`: x is its middle); returns its width. Chinese is 12 units
        high and Latin letters are 7, so y is the top of 7-unit letters and Chinese starts 3 higher."""
        size, mask = self.unit, text_mask(text, bold)
        unit = unit or size
        wide = (mask.w - (0 if mask.h == 12 and ord(text[-1]) > 255 else 1)) * unit
        left = x * size - (wide // 2 if middle else 0)
        left -= left % unit if unit == size else 0
        top = y * size - (3 * unit if mask.h == 12 else 0)
        if shadow:
            part.mask(mask, left, top + unit, unit, shadow)
        part.mask(mask, left, top, unit, colour)
        return wide / size

    def key(self, part, name, x, y, wide, high, action, gold=False, lit=None, red=False):
        """A key standing out of the shell, which can be clicked; returns how far it is pushed in. Gold, red (something
        waits behind it) or dark. `lit`: its face under the mouse (otherwise it only gets lighter)."""
        unit = self.unit
        self.hots[name] = (x, y, wide, high + 2, action)
        over = self.over == name
        down = 2 if over and self.pressed == name else 0
        part.octagon((x - 1) * unit, (y - 1) * unit, (wide + 2) * unit, (high + 4) * unit, 3 * unit, (40, 6, 10), unit)
        side = (96, 62, 24) if gold else (110, 16, 14) if red else (6, 4, 6)
        part.octagon(x * unit, (y + 2) * unit, wide * unit, high * unit, 2 * unit, side, unit)
        face = ((248, 212, 124), (206, 156, 72)) if gold else LIT_RED if red else ((66, 52, 52), (30, 22, 24))
        if over:
            face = lit or tuple(mix(colour, WHITE, 0.2) for colour in face)
        part.octagon(x * unit, (y + down) * unit, wide * unit, high * unit, 2 * unit, lambda at: mix(*face, at), unit)
        part.rect((x + 2) * unit, (y + down) * unit, (wide - 4) * unit, unit, mix(face[0], WHITE, 0.35))
        return down

    def close_key(self, part, x, y):
        down = self.key(part, "close", x, y, 14, 12, self.close, lit=LIT_RED)
        for step in range(7):
            for place in (step, 6 - step):
                part.rect((x + 3 + place) * self.unit, (y + 2 + step + down) * self.unit, 2 * self.unit, 2 * self.unit, WHITE)

    # -- the mouse -------------------------------------------------------------------------------------------------
    def under(self, event):
        """The name of what can be clicked under the mouse."""
        x, y = event.x / self.unit, event.y / self.unit
        return next((name for name, (left, top, wide, high, _) in self.hots.items()
                     if 0 <= x - left < wide and 0 <= y - top < high), None)

    def moved(self, event):
        motion = event.type == self.tkinter.EventType.Motion
        if motion and not event.state & 0x100:          # (the left button is up: it was let go unseen)
            self.held = None
        if self.held:
            if motion:                      # (not the event's own place on the screen: between two screens with
                at = self.root.winfo_pointerxy()        # different scaling, that can be on neither of them)
                self.put(at[0] - self.held[0], at[1] - self.held[1], at)
            return
        over = self.under(event) if motion else None
        if over != self.over:
            self.over = over
            self.canvas.configure(cursor="hand2" if over else "")
            self.refresh()

    def press(self, event):
        self.pressed = self.under(event)
        self.held = None if self.pressed else (event.x, event.y)
        self.refresh()

    def release(self, event):
        pressed, self.pressed, self.held = self.pressed, None, None
        if pressed and pressed == self.under(event):
            self.hots[pressed][4]()
        if not self.closed:
            self.refresh()


class Window(Body):
    """The collector's window, which is the program for most people: a red pocket toy with a gold LCD, in English or
    Simplified Chinese.
    Tk runs in the main thread, and the collector (start) in a thread of its own. That one leaves what it does (`told`),
    what it prints (`text`) and its questions (`question`) here, and the window looks at them every TICK_MS. So the
    collector never waits for the window, also when it is hidden or hangs, except for the answer to a start-up question,
    and for that no longer than the question waits for a person. The window never comes to the front or takes the
    keyboard by itself, except as it opens.
    A part of it is only drawn when what it shows has changed (refresh), and nothing is while it is minimised.
    Its log slides out to the right (toggle_log), and a page can take the whole window: help, or the messages to and
    from ArenaSweats (show_page). Collecting goes on meanwhile."""
    WIDE, HIGH = 204, 266                   # in units (without the log)
    ROOM = 84                               # for the status' words, in units: bold ones where they fit

    def __init__(self, opts):
        self.opts, config = opts, load_config(program_dir())
        self.lang = opts.lang or config.get("lang")
        if self.lang not in ("en", "zh"):
            self.lang = windows_language()
        self.address = (opts.server or config.get("server") or DEFAULT_SERVER).rstrip("/")
        # What the collector's threads leave here.
        self.made = self.told = None        # the Collector, once start() has made it (attach), and its latest facts()
        self.begins = "starting"            # before that: what it does (starts_with)
        self.text, self.heard, self.hearing = "", 0, threading.Lock()   # what it printed last, and how much in all
        self.unread = self.explained = False    # there is something to read in the log (call_attention); it has come
                                            # out by itself after an error that ended the run
        self.question = None                # the start-up question on screen: (its kind, when it ends, a queue for the answer)
        self.offered = ""                   # the newer version that the update question is about
        self.me = (None, None)              # ArenaSweats' numbers: read_me. None: not known
        self.code = None                    # start() has ended, with this exit code
        # The dancer. `champions`: those on offer, once known. `dancer_file`: (the path, the Champion) when it is there.
        self.champions, self.dancer_file, self.dancer, self.guided = [], None, None, None
        self.new = opts.dancer == "new"     # (the demo for somebody new: no choice about the dancer is read or kept)
        chosen = {} if self.new else config
        self.dancer_on = opts.dancer == "on" or wants_dancer(chosen)
        self.choice, self.place = chosen.get("dancer"), read_place(chosen.get("dancer_at"))     # (the one shown last)
        self.bag = read_bag(chosen.get("dancer_bag"))   # where the bag is: the place of the one shown last
        self.dancer_wanted = None           # (the Champion asked for now, its place in the bag)
        self.pending, self.switched_at = False, float("-inf")      # a right-click that waits (one at most), and when
        self.switch_lock, self.switch_timer = threading.Lock(), None    # ... the last one changed it (time.monotonic())
        self.kept_dancers = os.path.join(data_folder(opts), "dancers")  # where downloaded ones are kept
        self.fetching, self.fetch_lock, self.fetch_now = None, threading.Lock(), threading.Event()
        self.ready, self.unusable = set(), set()    # ids whose files are there and checked; ids that cannot be used
        downloads = chosen.get("dancer_downloads")  # when the last ones were downloaded (time.time())
        self.downloads = [at for at in downloads if isinstance(at, (int, float))][-DOWNLOADS_A_DAY:] \
            if isinstance(downloads, list) else []
        self.dancer_said = None
        self.dancers_dir = opts.dancers_dir or config.get("dancers_dir")
        # What is shown.
        self.rates, self.level, self.state, self.working = Rates(), 0, "starting", False
        self.demo, self.demo_part, self.demo_carry, self.demo_rate = DemoMinutes(random.Random()), 0.0, 0.0, 0.0
        self.chart_file = None if opts.demo else os.path.join(data_folder(opts), "chart.json")
        if self.chart_file:
            self.rates.load(self.chart_file)
        self.chart_saved = time.monotonic()
        self.asked, self.beat, self.visible = None, 0, False
        self.mistake = None                 # the last one in its own code (window_failed)
        self.level = face_level(self.rates.lifetime)
        self.chart_kept = self.rates.whole, int(self.rates.lifetime)
        # How it is laid out: a page in place of everything else ("help", "messages" or None), and whether the log is
        # out. `built`: (page, log out) as it is drawn now (arrange); `parts`: the Tk widgets on it then.
        self.page, self.log_out, self.built, self.parts = None, False, (None, False), []
        self.log_text = self.talk = self.writing = self.said_label = None   # (some of those widgets)
        self.written = 0                    # how much of what was printed is in the log (write_log)
        self.copied = float("-inf")         # when the log was last copied (time.monotonic())
        # The messages to and from ArenaSweats. `seen`: the newest one the helper has seen ("messages_seen").
        seen = config.get("messages_seen")
        self.seen = seen if is_whole(seen, 0, 2 ** 53) else 0
        self.conversation = None            # [Message] as last read (read_messages); None: not read yet
        self.newest = self.counted = 0      # the newest from ArenaSweats that GET /v1/me told of; the newest for which
                                            # the conversation was read (ask_numbers)
        self.answers = queue.Queue()        # what those requests brought, for the window's thread (take_answers)
        self.loading = self.posting = False     # the conversation, or a message, is on its way
        self.said = None                    # the line on the messages page: (a key of WORDS, what goes in it) or None
        self.draft, self.attaching = "", False  # what is in the box to write in, and whether the log goes along
        self.loops, self.waiting = [], {}
        self.shut = False                   # (the smile's eyes)
        self.ticked = time.monotonic()
        self.build()
        if self.dancer_on:
            self.fetch_dancer()

    def build(self):
        """Open the window."""
        import tkinter
        if os.name == "nt":
            # When a window does not respond for 5 seconds, Windows puts a copy of it there ("not responding"), with
            # which it can be moved or closed. Over the dancer, that was a black or white box. So never for this program.
            ctypes.WinDLL("user32").DisableProcessWindowsGhosting()
            try:                            # draw at the screen's own scaling, not enlarged (and blurred) by Windows
                ctypes.OleDLL("shcore").SetProcessDpiAwareness(1)
            except OSError:
                pass                        # (Windows was already told)
        root = tkinter.Tk()
        root.withdraw()
        root.report_callback_exception = self.window_failed
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.protocol("WM_SAVE_YOURSELF", self.session_ends)            # Windows signs out or shuts down
        scale = screen_scale(root)
        unit = max(1, int(2 * scale + 0.5))
        while unit > 1 and self.HIGH * unit + 90 * scale > root.winfo_screenheight():
            unit -= 1                       # (a small screen)
        self.picture = tkinter.PhotoImage(master=root, data=ICON)
        root.iconphoto(True, self.picture)
        self.prepare(tkinter, root, unit)
        self.draw_base()
        self.show(self.base)
        for key, answer in (("<Return>", None), ("<KP_Enter>", None), ("y", "y"), ("n", "n")):
            root.bind(key, lambda event, answer=answer: self.answer(answer))
        root.bind("<Escape>", lambda event: self.show_page(None))
        root.bind("<question>", lambda event: self.page != "messages" and self.show_page(None if self.page else "help"))
        root.bind("<Map>", lambda event: event.widget is root and self.shown(True))
        root.bind("<Unmap>", lambda event: event.widget is root and self.shown(False))
        self.refresh()
        self.every(150 if self.opts.demo == "sped_up" else TICK_MS, self.tick, always=True)
        self.every(1000, self.pulse)
        self.every(6500, self.blink)
        if os.name == "nt":
            # When another program, such as one that shares the screen, asks the window to draw itself just as Tk looks
            # for its messages, Tk waits for another one without end, and its own timers are none. (Tk 8.6 on Windows
            # 11 stopped 6 times in 77 s of that.) So Windows sends this thread one every second (WM_TIMER).
            ctypes.WinDLL("user32").SetTimer(None, 0, 1000, None)
        left, top, right, bottom = self.work_area((0, 0)) or (0, 0, 0, 0)       # (the main screen is always at (0, 0))
        self.appear(((left + right) // 2, (top + bottom) // 2))

    # -- pictures ------------------------------------------------------------------------------------------------
    def draw_base(self):
        """Everything that never changes: the shell, the icon, the LCD's glass and the status' slot, and the log's frame
        when it is out. Or a page's frame."""
        unit, (x, y, across, down), (page, log_out) = self.unit, LCD, self.built
        self.draw_shell((self.WIDE + (DRAWER if log_out else 0)) * unit, self.HIGH * unit)
        base = self.base
        if page:
            self.draw_frame(base, 8, self.WIDE - 16, self.HIGH - 31)
            self.words(base, WORDS[self.lang]["help" if page == "help" else "messages"], 14, 10, WHITE, True,
                       LINE_SHADOW)
            return
        # the LCD's frame, sunk into the shell
        base.octagon((x - 6) * unit, (y - 6) * unit, (across + 12) * unit, (down + 13) * unit, 8 * unit, (206, 88, 76))
        base.octagon((x - 6) * unit, (y - 6) * unit, (across + 12) * unit, (down + 11) * unit, 8 * unit, (60, 18, 20))
        base.octagon((x - 5) * unit, (y - 5) * unit, (across + 10) * unit, (down + 10) * unit, 7 * unit,
                     lambda at: mix((34, 22, 22), (10, 6, 8), at))
        base.bevel((x - 5) * unit, (y - 5) * unit, (across + 10) * unit, (down + 10) * unit, 7 * unit, unit,
                   (236, 188, 100), (120, 78, 34))
        for row in range(down * unit):
            base.rect(x * unit, y * unit + row, across * unit, 1, mix((214, 180, 108), (196, 158, 88), row / (down * unit)))
        for row in range(3 * unit):                     # the frame's shadow on the glass
            base.tint(x * unit, y * unit + row, across * unit, 1, (70, 44, 18), 0.6 * (1 - row / (3 * unit)))
            base.tint(x * unit + row, y * unit, 1, down * unit, (70, 44, 18), 0.45 * (1 - row / (3 * unit)))
        for row in range(down * unit):                  # light falling across the glass
            start = x * unit + int((down * unit - row) * 0.62) + 26 * unit
            base.tint(start, y * unit + row, min(26 * unit, (x + across) * unit - start), 1, WHITE, 0.10)
            start += 31 * unit
            base.tint(start, y * unit + row, max(0, min(7 * unit, (x + across) * unit - start)), 1, WHITE, 0.10)
        # the icon, set into the shell
        whole = Picture(self.picture.width(), self.picture.height())
        data = self.root.tk.call(self.picture, "data", "-format", "ppm")
        whole.b = bytearray(bytes(data).split(b"\n", 3)[3])
        size, left, top = 37 * unit, 12 * unit, 8 * unit
        icon, middle = whole.resized(size), (size - 1) / 2
        for row in range(-3 * unit, size + 3 * unit):
            for place in range(-3 * unit, size + 3 * unit):
                away = ((row - middle) ** 2 + (place - middle) ** 2) ** 0.5 - size / 2
                if away < -0.5:
                    at = (row * size + place) * 3
                    base.rect(left + place, top + row, 1, 1, icon.b[at:at + 3])
                elif away <= 2 * unit:
                    base.rect(left + place, top + row, 1, 1, mix((52, 10, 12), (232, 120, 100), min(1, max(
                        0, (row + place - middle * 2) / size / 1.4 + 0.5))))
        # the status' dark slot
        base.octagon(53 * unit, 6 * unit, 101 * unit, 17 * unit, 2 * unit, (206, 88, 76), unit)
        base.octagon(53 * unit, 6 * unit, 101 * unit, 16 * unit, 2 * unit, (46, 8, 12), unit)
        base.octagon(54 * unit, 7 * unit, 99 * unit, 14 * unit, unit, (12, 6, 8), unit)
        if log_out:                         # the seam it slides out of, and its frame
            left = self.WIDE
            base.rect((left - 2) * unit, 14 * unit, unit, (self.HIGH - 28) * unit, (70, 14, 16))
            base.rect((left - 1) * unit, 14 * unit, unit, (self.HIGH - 28) * unit, (214, 104, 88))
            self.words(base, WORDS[self.lang]["log_title"], left + 8, 10, WHITE, True, LINE_SHADOW)
            self.draw_frame(base, left + 4, DRAWER - 16, self.HIGH - 33)

    def draw_frame(self, base, x, wide, high):
        """A dark panel sunk into the shell, from 23 units down, for what Tk draws: the log, or a page's words."""
        unit = self.unit
        base.octagon(x * unit, 23 * unit, wide * unit, high * unit, 3 * unit, (206, 88, 76), unit)
        base.octagon(x * unit, 23 * unit, wide * unit, (high - 1) * unit, 3 * unit, (11, 8, 8), unit)

    def ink(self, part, mask, x, y):
        """Show a dark shape on the LCD, with its shadow on the glass behind it. It is faint while nothing is collected."""
        unit, clear = self.unit, self.working or self.asked
        part.mask(mask, x * unit + unit, y * unit + unit, unit, SHADOW if clear else mix(SHADOW, GLASS, 0.6))
        part.mask(mask, x * unit, y * unit, unit, DARK if clear else mix(DARK, GLASS, 0.4))

    def lcd_text(self, part, text, x, y, right=False, bold=False):
        mask = text_mask(text, bold)
        left = x - (mask.w - (1 if ord(text[-1]) < 256 else 0) if right else 0)
        self.ink(part, mask, left, y - (3 if mask.h == 12 else 0))
        return mask.w

    def lcd_number(self, part, number, right, y, wide, high, thick, gap, cells, commas=True):
        """A number in LCD digits, ending at `right`, in a row of `cells` digits whose unlit bars show faintly."""
        unit, digits, x = self.unit, "" if number is None else str(number), right
        comma = Mask([[True] * thick] * thick + [[False] * (thick - 2) + [True, True], [False] * (thick - 2) + [True, False]])
        for place in range(cells):
            if commas and place and place % 3 == 0:
                x -= thick + 1 - gap + 2
                if place < len(digits):
                    self.ink(part, comma, x + 1, y + high - thick)
                else:
                    part.mask(comma, (x + 1) * unit, (y + high - thick) * unit, unit, UNLIT)
                x -= gap - 1
            x -= wide
            part.mask(lcd_digit("8", wide, high, thick), x * unit, y * unit, unit, UNLIT)
            if place < len(digits):
                self.ink(part, lcd_digit(digits[-1 - place], wide, high, thick), x, y)
            x -= gap

    def rule(self, part, y):
        part.rect((LCD[0] + 5) * self.unit, (LCD[1] + y) * self.unit, (LCD[2] - 10) * self.unit, self.unit, (172, 136, 72))

    # -- what changes --------------------------------------------------------------------------------------------
    def current(self):
        """What the window says now (a key of STATES)."""
        facts = self.told
        if self.question:
            return "asking"
        if self.opts.demo:
            return self.state
        if self.code is not None:           # start() has ended
            if facts and facts["report"]:
                return "test_done"
            return "failed" if self.code and not (facts and facts["failed"]) else "stopped"
        if not facts:
            return self.begins
        name = situation(facts)
        if name in ("collecting", "fast") and not facts["matches"] and self.rates.collected_for < WARM_SECONDS:
            return "first"
        return name

    def status(self):
        """(light, words, line) now. Where there is room, the line says what else needs doing."""
        at = 2 if self.lang == "en" else 4
        light, words, line = STATES[self.state][0], STATES[self.state][at], STATES[self.state][at + 1]
        return light, words, line or (NEWS[self.lang] if self.unread else "")

    def refresh(self):
        """Draw what has changed."""
        question, lang, rates = self.question, self.lang, self.rates
        if bool(question) != bool(self.asked):
            self.drawn.clear()              # (a question takes the place of the numbers and the chart)
            for name in ("yes", "no"):
                self.hots.pop(name, None)
        self.asked, self.state = question, self.current()
        working = self.working = STATES[self.state][1] == "dance"
        status = self.status()
        self.live = rates.now() if working else None
        shown = None if self.live is None else round(self.live)         # (what the number shows)
        level = face_level(rates.lifetime)
        if level != self.level:
            self.level = level
            if self.visible and not question and not self.page:
                self.flash(6)
        hand = self.over, self.pressed
        if self.page:
            seen = lang, self.attaching, hand
            if self.drawn.get("page") != seen:
                self.drawn["page"] = seen
                self.draw_page()
            return
        asking = question and (question, self.seconds_left(), self.over, self.pressed)
        beat = self.beat % 2
        copied = time.monotonic() - self.copied < COPIED_SECONDS
        for name, seen in (("status", (status, beat if status[0] == "act" else 0, self.log_look(), hand)),
                           ("question", (lang, asking)),
                           ("main", (rates.matches, run_time(rates.seconds, lang), lang, working)),
                           ("totals", (self.me, lang, working)),
                           ("chart", (rates.whole, shown, lang, working)),
                           ("head", (rates.whole, shown, lang, working, beat if working else 0)),
                           ("corner", hand),
                           ("controls", (lang, self.dancer_on, hand)),
                           ("talk", (lang, self.unseen(), hand)),
                           ("copy", (lang, copied, hand))):
            if (name == "question" and not asking) or (name in ("main", "totals", "chart", "head") and asking) or (
                    name == "copy" and not self.built[1]):
                continue
            if self.drawn.get(name) != seen:
                self.drawn[name] = seen
                getattr(self, "draw_" + name)()

    def draw_status(self):
        """The light and the words of what it does, the line under them when there is one, and the LOG key."""
        light, text, line = self.status()
        unit, part, below = self.unit, self.part(52, 5, 103, 19), self.part(52, 24, 142, 20)
        colour = {"go": (124, 226, 104), "wait": (246, 186, 74), "act": (255, 70, 56)}[light]
        if light == "act" and self.beat % 2:
            colour = mix(colour, BLACK, 0.65)
        part.octagon(57 * unit, 10 * unit, 7 * unit, 7 * unit, 2 * unit, mix(colour, BLACK, 0.4), unit)
        part.octagon(58 * unit, 11 * unit, 5 * unit, 5 * unit, unit, colour, unit)
        part.rect(59 * unit, 12 * unit, unit, unit, mix(colour, WHITE, 0.8))
        self.words(part, text, 68, 10, WHITE, self.lang == "en" and text_mask(text, True).w <= self.ROOM)
        if line:                            # (plain words on the shell, which fit left of the LOG key)
            self.words(below, line, 54, 29, LINE, False, LINE_SHADOW)
        look = self.log_look()
        self.label_key(below, "log", WORDS[self.lang]["log"], 190, 26, 11, self.toggle_log, gold=look == "gold",
                       red=look == "red")
        self.show(part)
        self.show(below)

    def log_look(self):
        """The LOG key: "gold" while the log is out, "red" when something in it waits to be read, else ""."""
        if self.log_out:
            return "gold"
        return "red" if self.unread or self.state in WANTS_READING else ""

    def label_key(self, part, name, text, right, y, high, action, wide=None, **look):
        """A key with words in its middle, which ends at `right` (in units): as wide as the words and 7 more, or `wide`.
        Chinese, which is taller, makes it at least 13 high. `look`: as Body.key."""
        mask = text_mask(text)
        width = mask.w - (0 if mask.h == 12 and ord(text[-1]) > 255 else 1)
        wide, high = wide or width + 7, max(high, mask.h + 1)
        x = right - wide
        down = self.key(part, name, x, y, wide, high, action, **look)
        self.words(part, text, x + wide // 2, y + (high - mask.h + 1) // 2 + (3 if mask.h == 12 else 0) + down,
                   (72, 10, 12) if look.get("gold") else WHITE, middle=True)

    def draw_corner(self):
        """The keys that minimise and close it."""
        unit, part = self.unit, self.part(155, 5, 38, 19)
        down = self.key(part, "minimise", 157, 7, 14, 12, self.minimise, lit=((255, 226, 150), (222, 172, 84)))
        part.rect(160 * unit, (14 + down) * unit, 8 * unit, 2 * unit, DARK if self.over == "minimise" else WHITE)
        self.close_key(part, 176, 7)
        self.show(part)

    def draw_main(self):
        part, matches, words = self.part(LCD[0] + 2, LCD[1] + 3, LCD[2] - 3, 60), self.rates.matches, WORDS[self.lang]
        x, y = LCD[0] + 5, LCD[1]
        self.lcd_text(part, words["collected"], x, y + 6)
        if matches < 1000000:
            self.lcd_number(part, matches, x + 122, y + 17, 16, 31, 5, 3, 6)
        else:
            self.lcd_number(part, matches, x + 122, y + 17, 12, 31, 4, 3, 7)
        wide = self.lcd_text(part, words["in"], x, y + 54)
        self.lcd_text(part, run_time(self.rates.seconds, self.lang), x + wide + 3, y + 54, bold=self.lang == "en")
        self.draw_face(part)
        self.show(part)

    def draw_face(self, part):
        name = FACES[self.level]
        self.ink(part, face_mask("shut" if self.shut and name == "smile" else name), LCD[0] + 132, LCD[1] + 16)

    def draw_totals(self):
        part = self.part(LCD[0] + 2, LCD[1] + 64, LCD[2] - 3, 31)
        x, y = LCD[0] + 5, LCD[1]
        self.rule(part, 66)
        self.rule(part, 93)
        for place, name, number in ((x, "all", self.me[0]), (x + 84, "best", self.me[1])):
            self.lcd_text(part, WORDS[self.lang][name], place, y + 71)
            self.ink(part, number_mask("---" if number is None else "{:,}".format(number)), place,
                     y + (81 if self.lang == "en" else 82))
        self.show(part)

    def draw_chart(self):
        """The last 6 hours, a column (a unit) for every 3 minutes, and the average now beside it."""
        unit, part = self.unit, self.part(LCD[0] + 2, LCD[1] + 95, LCD[2] - 3, 44)
        left, bottom, highest = LCD[0] + 5, LCD[1] + 134, LCD[1] + 98
        columns = self.rates.columns(self.live)
        top = self.rates.scale(max([0] + [value for value in columns if value is not None]))
        places = [None if value is None else bottom - min(bottom - highest, int(value / top * (bottom - highest) + 0.5))
                  for value in columns]
        for colour, shift in ((SHADOW, 1), (DARK if self.working else mix(DARK, GLASS, 0.4), 0)):
            for number, (here, after) in enumerate(zip(places, places[1:] + [None])):
                x = left + number
                if here is None:
                    if number % 3 == 0:         # (a gap: dots on the ground)
                        part.rect((x + shift) * unit, (bottom + shift) * unit, unit, unit, colour)
                elif after is None:
                    part.rect((x + shift) * unit, (here + shift) * unit, unit, unit, colour)
                else:
                    part.line(x + shift, here + shift, x + 1 + shift, after + shift, unit, colour)
        right = LCD[0] + LCD[2] - 5
        self.lcd_number(part, None if self.live is None else min(round(self.live), 999), right, LCD[1] + 102, 8, 17, 3,
                        2, 3, commas=False)
        self.lcd_text(part, WORDS[self.lang]["rate"], right, LCD[1] + 125, right=True)
        self.show(part)
        self.chart, self.head = part, None if self.live is None else (left + len(places) - 1, places[-1])

    def draw_head(self):
        """The line's moving end, which blinks: a tiny part of the chart."""
        if self.head:
            unit, (x, y), size = self.unit, self.head, 2 - self.beat % 2
            part = self.chart.crop((x - 3) * unit, (y - 3) * unit, 9 * unit, min(9, LCD[1] + 139 - y + 3) * unit)
            for colour, shift in ((SHADOW, 1), (DARK, 0)):
                part.octagon((x - size + shift) * unit, (y - size + shift) * unit, (2 * size + 2) * unit,
                             (2 * size + 2) * unit, size * unit, colour, unit)
            self.show(part)

    def draw_controls(self):
        unit, part, words, english = self.unit, self.part(12, 207, 182, 30), WORDS[self.lang], self.lang == "en"
        y, x = 212, 14
        down = self.key(part, "dancer", x, y, 18, 17, self.toggle_dancer, gold=self.dancer_on)
        if self.dancer_on:                  # a big tick
            for step in range(12):
                part.rect((x + 2 + step) * unit, (y + 7 + down + (step if step < 5 else 8 - step)) * unit, 2 * unit, 3 * unit,
                          (72, 10, 12))
        wide = int(self.words(part, words["dancer"], x + 23, y + 5, WHITE, False, (60, 12, 14)))
        self.hots["dancer"] = (x, y, 24 + wide, 19, self.toggle_dancer)
        for row, text in enumerate(words["click"]):         # how to change it: faint while it is off
            self.words(part, text, x + 23 + wide + 5, y + (1 + 9 * row if english else 5),
                       (255, 214, 132) if self.dancer_on else (164, 88, 78))
        right, size = 190, text_mask(words["switch"]).w + (6 if english else 8)     # (size: the language key's width)
        down = self.key(part, "help", right - 13, y, 13, 17, lambda: self.show_page("help"))
        self.words(part, "?", right - 13 + 4, y + 5 + down, WHITE)
        down = self.key(part, "language", right - 17 - size, y, size, 17, self.switch_language)
        self.words(part, words["switch"], right - 17 - size + (3 if english else 4), y + 5 + down, WHITE)
        self.show(part)

    def draw_talk(self):
        """The row at the bottom, which opens the messages page: one key, or two when there are replies to read."""
        part, words, y = self.part(12, 234, 182, 28), WORDS[self.lang], 237
        unseen, talk = self.unseen(), lambda: self.show_page("messages")
        if unseen:
            down = self.key(part, "talk", 14, y, 86, 17, talk)
            self.words(part, words["message_us"], 14 + 43, y + 5 + down, WHITE, middle=True)
            down = self.key(part, "replies", 104, y, 86, 17, talk, red=True)
            one, more = words["replies"]
            self.words(part, one if unseen == 1 else more % unseen, 104 + 43, y + 5 + down, WHITE, middle=True)
        else:
            self.hots.pop("replies", None)
            down = self.key(part, "talk", 14, y, 176, 17, talk)
            self.words(part, words["message"], 14 + 88, y + 5 + down, WHITE, middle=True)
        self.show(part)

    def draw_copy(self):
        """The log's COPY key, which says COPIED for a moment once it has been clicked."""
        words, right = WORDS[self.lang], self.WIDE + DRAWER - 14
        copied = time.monotonic() - self.copied < COPIED_SECONDS
        wide = max(text_mask(words[name]).w for name in ("copy", "copied")) + 7
        part = self.part(right - wide - 2, 5, wide + 4, 21)
        self.label_key(part, "copy", words["copied" if copied else "copy"], right, 7, 12, self.copy_log, wide, gold=True)
        self.show(part)

    def draw_page(self):
        """A page's keys: BACK, and on the messages page the tick for the log and SEND."""
        unit, words = self.unit, WORDS[self.lang]
        part = self.part(self.WIDE - 60, 5, 56, 21)
        self.label_key(part, "back", words["back"], 190, 7, 12, lambda: self.show_page(None))
        self.show(part)
        if self.page != "messages":
            return
        y = self.HIGH - 30
        part = self.part(10, y - 2, self.WIDE - 20, 22)
        down = self.key(part, "attach", 12, y + 1, 13, 12, self.toggle_attach, gold=self.attaching)
        if self.attaching:                  # a tick
            for step in range(8):
                part.rect((14 + step) * unit, (y + 5 + down + (step if step < 3 else 5 - step)) * unit, 2 * unit,
                          2 * unit, (72, 10, 12))
        self.label_key(part, "send", words["send"], 190, y, 14, self.send_message, gold=True)
        self.show(part)

    def draw_question(self):
        unit, part = self.unit, self.part(LCD[0] + 2, LCD[1] + 3, LCD[2] - 3, 88)
        default, texts = QUESTIONS[self.asked[0]]
        title, *lines = texts[self.lang]
        if self.asked[0] == "update":
            lines[0] %= (VERSION, self.offered)
        x, y, mask = LCD[0] + 5, LCD[1], text_mask(title)
        for colour, shift in ((SHADOW, unit), (DARK, 0)):
            part.mask(mask, x * unit + shift, (y + (12 if mask.h == 7 else 8)) * unit + shift, 2 * unit, colour)
        for row, line in enumerate(filter(None, lines)):
            self.lcd_text(part, line, x, y + 46 + 15 * row)
        self.show(part)
        part = self.part(LCD[0] + 2, LCD[1] + 91, LCD[2] - 3, 48)
        for place, (name, answer) in enumerate((("yes", "y"), ("no", "n"))):
            left, top, wide, high = x + 7 + 74 * place, y + 101, 70, 24     # (in the middle of the space below the text)
            main = answer == default
            down = self.key(part, name, left, top, wide, high, lambda answer=answer: self.answer(answer), gold=main)
            text = WORDS[self.lang][name] + (" %d" % self.seconds_left() if main else "")
            self.words(part, text, left + wide // 2, top + 7 + down, (60, 12, 12) if main else WHITE, middle=True,
                       unit=3 * unit // 2)      # (letters 1.5 times the window's: whole pixels at every scaling)
        self.show(part)

    # -- small animations, only while the window is seen -----------------------------------------------------------
    def every(self, milliseconds, action, always=False):
        """Call `action` again and again, but (unless `always`) not while the window is minimised."""
        self.loops.append((milliseconds, action, always))
        if always:
            self.run_loop(len(self.loops) - 1)

    def run_loop(self, number):
        milliseconds, action, _ = self.loops[number]
        self.waiting[number] = self.root.after(milliseconds, self.run_loop, number)     # (first: a mistake in the action,
        action()                                                        # see window_failed, must not be the end of it)

    def shown(self, visible):
        if visible == self.visible or self.closed:
            return
        self.visible = visible
        for number, (milliseconds, _, always) in enumerate(self.loops):
            if not always:
                if visible:
                    self.waiting[number] = self.root.after(milliseconds, self.run_loop, number)
                else:
                    self.root.after_cancel(self.waiting.pop(number))
        if visible:
            self.refresh()

    def pulse(self):
        """Once a second: what blinks."""
        self.beat += 1
        self.refresh()

    def blink(self):
        """The smile shuts its eyes for a moment."""
        if FACES[self.level] == "smile" and not self.asked and not self.page:
            self.shut = True
            self.draw_face_alone()
            self.root.after(170, self.open_eyes)

    def open_eyes(self):
        self.shut = False
        self.draw_face_alone()

    def draw_face_alone(self, there=True):
        if not self.asked and not self.page:
            part = self.part(LCD[0] + 132, LCD[1] + 16, 33, 33)
            if there:
                self.draw_face(part)
            self.show(part)

    def flash(self, left):
        """A new face blinks, as on old LCD toys."""
        self.draw_face_alone(left % 2 == 0)
        if left:
            self.root.after(220, self.flash, left - 1)

    # -- what the user does ----------------------------------------------------------------------------------------
    def minimise(self):
        self.over = None                    # (the mouse is not seen to leave its key)
        self.root.iconify()                 # (not Windows' ShowWindow: Tk would call Python in the middle of it, which
                                            # ends the whole program)

    def switch_language(self):
        self.lang, self.over = "en" if self.lang == "zh" else "zh", None
        save_config(careful=True, lang=self.lang)
        self.root.title(WORDS[self.lang]["title"])
        self.arrange(again=True)

    def toggle_dancer(self):
        self.dancer_on = not self.dancer_on
        self.keep(dancer_on=self.dancer_on)
        if self.dancer_on:
            self.dancer_wanted = self.dancer_file = None    # (on again: the next one in the bag, once it is there)
            self.pending = False
            self.fetch_dancer()
        self.fetch_now.set()                # (off: its thread ends now)
        self.guide_dancer()
        self.refresh()

    def toggle_log(self):
        """Slide the log out to the right (the window becomes DRAWER units wider), or back in."""
        self.log_out = not self.log_out
        self.arrange()

    def show_page(self, page):
        """Show a page ("help" or "messages") in place of everything else, or (None) the window itself again."""
        if page != self.page:
            self.page = page
            self.arrange()

    def arrange(self, again=False):
        """Draw the window anew when what it shows has changed (or `again`: its language has): a page, or the window
        itself, with the log out or not. As it becomes wider or narrower, it is cut again (Body.cut), and all of it stays
        on the screen, where its left side was."""
        shown = self.page, self.log_out and not self.page
        if shown == self.built and not again:
            return
        x, y, at, wider = self.root.winfo_rootx(), self.root.winfo_rooty(), self.middle(), shown[1] != self.built[1]
        if self.writing:                    # (what is being written stays, for when the page is open again)
            self.draft = self.writing.get("1.0", "end-1c")
        for widget in self.parts:
            widget.destroy()
        self.canvas.delete("parts")
        self.parts, self.log_text, self.talk, self.writing, self.said_label = [], None, None, None, None
        self.built, self.over, self.pressed = shown, None, None
        self.hots.clear()
        self.drawn.clear()
        self.canvas.configure(cursor="")
        self.draw_base()
        self.show(self.base)
        if shown[0] == "help":
            self.make_help()
        elif shown[0] == "messages":
            self.make_messages()
        elif shown[1]:
            self.make_log()
        if wider:
            self.cut()
            self.put(x, y, at)
        self.refresh()

    def embed(self, widget, x, y, wide, high):
        """Put a Tk widget on the window at (x, y), of this size (in units). It goes as the window changes (arrange)."""
        unit = self.unit
        self.canvas.create_window(x * unit, y * unit, anchor="nw", window=widget, width=wide * unit, height=high * unit,
                                  tags="parts")
        self.parts.append(widget)

    def font(self, size, bold=False):
        return ("Microsoft YaHei UI", -size * self.unit // 2) + (("bold",) if bold else ())

    def make_log(self):
        """The log, out to the right: what the program printed (the collector's own lines), which can be selected."""
        unit = self.unit
        log_text = self.log_text = self.tkinter.Text(
            self.canvas, bg="black", fg="#b9a67c", font=("Consolas", -6 * unit), height=1, width=1, wrap="word",
            relief="flat", highlightthickness=1, highlightbackground="#5a3c18", padx=3 * unit, pady=2 * unit,
            state="disabled")
        log_text.bind("<Button-1>", lambda event: log_text.focus_set())     # (so that it can be copied with Ctrl+C)
        self.embed(log_text, self.WIDE + 6, 25, DRAWER - 20, self.HIGH - 37)
        self.written = 0
        self.write_log()

    def copy_log(self):
        """Put the whole log on the clipboard."""
        with self.hearing:
            text = self.text
        self.root.clipboard_clear()
        self.root.clipboard_append(text)
        self.copied = time.monotonic()
        self.root.after(int(COPIED_SECONDS * 1000) + 50, self.refresh)

    def make_help(self):
        """The help page: what this is, how to use the dancer, the faces, what to do when something is wrong, and
        Riot's notice."""
        tk, words, unit, back = self.tkinter, WORDS[self.lang], self.unit, "#0b0808"
        box = tk.Frame(self.canvas, bg=back, padx=5 * unit, pady=4 * unit)

        def label(text, size, colour, gap, bold=False):
            tk.Label(box, text=text, bg=back, fg="#%02x%02x%02x" % colour, wraplength=(self.WIDE - 32) * unit,
                     justify="left", font=self.font(size, bold), anchor="w").pack(fill="x", pady=(0, gap * unit))
        label("%s %s" % (words["title"], VERSION), 14, GOLD, 2, True)
        label(words["about"] + "github.com/BelugaWhale/arenasweats-collector", 12, WHITE, 5)
        label(words["hint"], 12, GOLD, 5, True)
        label(self.faces_line(), 12, WHITE, 5)
        label(words["trouble"], 12, GOLD, 6, True)
        for notice in RIOT_NOTICE:
            label(notice, 11, (150, 138, 124), 2)
        self.embed(box, 10, 25, self.WIDE - 20, self.HIGH - 35)

    def faces_line(self):
        """For the help page: how long this PC has collected, and when the next face comes."""
        level, words = face_level(self.rates.lifetime), WORDS[self.lang]
        values = {"hours": "{:,}".format(int(self.rates.lifetime // 3600)), "fast": FAST_COUNTS}
        if level + 1 == len(FACES):
            return words["last_face"].format(**values)
        return words["faces"].format(next="{:,}".format(FACE_HOURS[level + 1]), **values)

    # -- the messages to and from ArenaSweats --------------------------------------------------------------------------
    def make_messages(self):
        """The messages page: the conversation (or, before there is one, what to write about), the box to write in, and
        a line on what happened to what was sent. Below them, the tick for the log and SEND (draw_page)."""
        tk, words, unit, back = self.tkinter, WORDS[self.lang], self.unit, "#0b0808"
        page = tk.Frame(self.canvas, bg=back)
        page.columnconfigure(0, weight=1)
        talk = self.talk = tk.Text(page, bg=back, fg="#968a7c", font=self.font(12), height=3, width=1, wrap="word",
                                   relief="flat", highlightthickness=0, bd=0, padx=2 * unit, cursor="arrow",
                                   takefocus=0, state="disabled")
        for name, side in (("you", "right"), ("us", "left")):
            talk.tag_configure(name, justify=side, spacing3=4 * unit)
        talk.grid(row=0, column=0, sticky="nsew", pady=(0, 3 * unit))
        writing = self.writing = tk.Text(
            page, bg="black", fg="#%02x%02x%02x" % WHITE, insertbackground="#%02x%02x%02x" % WHITE, font=self.font(12),
            height=1, width=1, wrap="word", relief="flat", highlightthickness=1, highlightbackground="#5a3c18",
            highlightcolor="#8a6428", padx=3 * unit, pady=2 * unit, undo=True)
        writing.insert("1.0", self.draft)
        writing.grid(row=1, column=0, sticky="nsew")
        self.said_label = tk.Label(page, bg=back, font=self.font(12), anchor="w", justify="left",
                                   wraplength=(self.WIDE - 24) * unit)
        self.said_label.grid(row=2, column=0, sticky="ew", pady=(2 * unit, 0))
        self.embed(page, 10, 25, self.WIDE - 20, self.HIGH - 57)
        attach = tk.Label(self.canvas, text=words["attach"], bg=back, fg="#%02x%02x%02x" % WHITE, font=self.font(12),
                          anchor="w", cursor="hand2")
        attach.bind("<Button-1>", lambda event: self.toggle_attach())
        self.embed(attach, 28, self.HIGH - 30, self.WIDE - 74, 14)
        self.said = None
        self.fill_talk()
        writing.focus_set()
        self.load_messages()

    def fill_talk(self):
        """Show the conversation as it is now, newest at the bottom (it then counts as seen), or what to write about."""
        talk, words = self.talk, WORDS[self.lang]
        page = talk.master
        for widget in talk.window_names():
            talk.nametowidget(widget).destroy()
        talk.configure(state="normal")
        talk.delete("1.0", "end")
        if self.conversation:
            for one in self.conversation:
                self.bubble(one)
            talk.configure(height=1)
            self.writing.configure(height=5)
            page.rowconfigure(0, weight=1)
            page.rowconfigure(1, weight=0)
            self.mark_seen()
        else:
            talk.insert("end", words["first"])
            talk.configure(height=3)
            page.rowconfigure(0, weight=0)
            page.rowconfigure(1, weight=1)
        talk.configure(state="disabled")
        talk.update_idletasks()
        talk.yview_moveto(1.0)

    def bubble(self, one):
        """A message in the conversation: ours on the left, in gold; the helper's own on the right."""
        tk, talk, unit, ours = self.tkinter, self.talk, self.unit, one.sender == "us"
        fill, edge, ink = ((52, 38, 14), (120, 88, 30), GOLD) if ours else ((30, 26, 26), (70, 60, 56), (150, 138, 124))
        colour = "#%02x%02x%02x"
        box = tk.Frame(talk, bg=colour % fill, highlightthickness=1, highlightbackground=colour % edge, padx=4 * unit,
                       pady=2 * unit)
        who = "%s%s%s" % (WORDS[self.lang]["us" if ours else "you"], ", " if self.lang == "en" else "，", self.when(one.at))
        text = "".join(mark for mark in one.text if mark.isprintable() or mark == "\n")
        for words, font, size in ((who, self.font(11), ink), (text, self.font(12), WHITE)):
            tk.Label(box, text=words, bg=colour % fill, fg=colour % size, font=font, justify="left", anchor="w",
                     wraplength=(self.WIDE - 70) * unit).pack(anchor="w")
        for widget in (box,) + tuple(box.winfo_children()):     # (the wheel scrolls the conversation over them too)
            widget.bind("<MouseWheel>", lambda event: talk.yview_scroll(-1 if event.delta > 0 else 1, "units"))
            widget.bind("<Button-4>", lambda event: talk.yview_scroll(-1, "units"))
            widget.bind("<Button-5>", lambda event: talk.yview_scroll(1, "units"))
        start = talk.index("end-1c")
        talk.window_create("end", window=box)
        talk.insert("end", "\n")
        talk.tag_add("us" if ours else "you", start, "end-1c")

    def when(self, at):
        """When a message was sent, in the PC's own time: 7 Dec 21:14, 12月7日 21:14."""
        moment = time.localtime(at)
        if self.lang == "zh":
            return "%d月%d日 %02d:%02d" % (moment.tm_mon, moment.tm_mday, moment.tm_hour, moment.tm_min)
        return "%d %s %02d:%02d" % (moment.tm_mday, ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct",
                                                     "Nov", "Dec")[moment.tm_mon - 1], moment.tm_hour, moment.tm_min)

    def unseen(self):
        """How many messages from ArenaSweats the helper has not seen yet."""
        return sum(one.sender == "us" and one.id > self.seen for one in self.conversation or ())

    def mark_seen(self):
        """The conversation has been shown: keep the newest message's id, so that a restart shows nothing as new."""
        newest = max(one.id for one in self.conversation)
        if newest > self.seen:
            self.seen = newest
            if not self.opts.demo:
                save_config(careful=True, messages_seen=newest)

    def toggle_attach(self):
        self.attaching = not self.attaching
        self.refresh()

    def say_on_page(self, key, **values):
        """Say on the messages page what happened (a key of WORDS, with what goes in it), or nothing (None)."""
        self.said = key and (key, values)
        label = self.said_label
        if label:
            key, values = self.said or ("", {})
            good = key in ("sending", "sent", "loading")
            label.configure(text=WORDS[self.lang][key].format(**values) if key else "",
                            fg="#%02x%02x%02x" % (GOLD if good else (255, 140, 120)))

    def server_now(self):
        """The upload address with its key, through which messages go, or None: not yet (or a test run, or the demo)."""
        server = self.made and self.made.server
        return server if server and server.key and not self.opts.demo else None

    def send_message(self):
        """SEND: the message in the box goes to ArenaSweats in a thread of its own (post), with the log when it is
        ticked. Not while one is on its way. The page says what happened (take_answers)."""
        text = self.writing.get("1.0", "end-1c").strip() if self.writing else ""
        if self.posting:
            return
        if not text:
            return self.say_on_page("empty")
        if len(text) > MESSAGE_CHARACTERS:
            return self.say_on_page("too_long", count="{:,}".format(len(text)), most="{:,}".format(MESSAGE_CHARACTERS))
        if self.opts.demo:
            return self.say_on_page("demo")
        server = self.server_now()
        if not server:
            return self.say_on_page("not_yet")
        with self.hearing:
            log_text = self.text[-MESSAGE_LOG:] if self.attaching else ""
        self.posting = True
        self.say_on_page("sending")
        threading.Thread(target=self.post, args=(self.made, server, text, log_text or None), daemon=True).start()

    def post(self, made, server, text, log_text):
        """In a thread of its own: send a message (see send_message)."""
        status, data = None, None
        try:
            with made.beside:               # (see Collector.tell)
                status, data = server.send_message(text, log_text)
        finally:
            self.answers.put(("posted", status, data, text))

    def load_messages(self):
        """Have the conversation read again, in a thread of its own; the messages page shows it once it is there."""
        server = self.server_now()
        if not server:
            if self.conversation is None and not self.opts.demo:
                self.say_on_page("not_yet")
            return
        if self.loading:
            return
        self.loading = True
        if self.conversation is None:
            self.say_on_page("loading")
        threading.Thread(target=self.get_messages, args=(self.made, server, True), daemon=True).start()

    def get_messages(self, made, server, asked=False):
        """In a thread that is not the window's: read the conversation with ArenaSweats (`asked`: for the messages page,
        see load_messages). Returns whether it could."""
        messages = None
        try:
            with made.beside:               # (see Collector.tell)
                status, data = server.messages()
            if status == 200:
                messages = read_messages(data)
            elif status:
                log.warning("GET /v1/messages answered %s", status)
        except ValueError as error:
            log.warning("GET /v1/messages answered what cannot be right: %s", error)
        finally:
            self.answers.put(("read", messages, asked))
        return messages is not None

    def take_answers(self):
        """In the window's thread: what the requests about messages brought (get_messages, post)."""
        while True:
            try:
                kind, *answer = self.answers.get_nowait()
            except queue.Empty:
                return
            if kind == "read":
                self.read_answer(*answer)
            else:
                self.post_answer(*answer)

    def read_answer(self, messages, asked):
        if asked:
            self.loading = False
        loading = self.said and self.said[0] == "loading"
        if messages is None:
            if loading or (self.page == "messages" and self.conversation is None and not self.said):
                self.say_on_page("unloaded")
            return
        changed, self.conversation = messages != self.conversation, messages
        if loading:
            self.say_on_page(None)
        if self.page == "messages" and changed:
            self.fill_talk()
        self.refresh()

    def post_answer(self, status, data, text):
        self.posting = False
        if status == 200:
            message = Message(as_dict(data).get("id"), as_dict(data).get("at"), "you", text)
            self.draft, self.attaching = "", False
            if self.writing and self.writing.get("1.0", "end-1c").strip() == text:
                self.writing.delete("1.0", "end")
            self.say_on_page("sent")
            if is_whole(message.id, 1, 2 ** 53) and is_whole(message.at, 0, 2 ** 34):
                self.conversation = (self.conversation or []) + [message]
                if self.page == "messages":
                    self.fill_talk()
            else:
                log.warning("POST /v1/messages answered 200 with %.200r", data)
                if self.page == "messages":
                    self.load_messages()    # (it shows the message as ArenaSweats has it)
        elif status == 429:
            self.say_on_page("limit", most=MESSAGES_A_DAY)
        elif status == 0:
            self.say_on_page("offline")
        else:
            log.warning("POST /v1/messages answered %s", status)
            self.say_on_page("refused", status=status)
        self.refresh()

    def write_log(self):
        """Add what was printed since to the log, while it is out. It then counts as read."""
        if not self.log_text:
            return
        self.unread, log_text = False, self.log_text
        with self.hearing:
            text, new, self.written = self.text, self.heard - self.written, self.heard
        if new:
            at_end, whole = log_text.yview()[1] > 0.999, int(log_text.index("end").split(".")[0]) > 2000
            log_text.configure(state="normal")
            if whole:                       # (it has grown long)
                log_text.delete("1.0", "end")
            log_text.insert("end", text if whole else text[-new:])
            log_text.configure(state="disabled")
            if at_end:
                log_text.see("end")

    def answer(self, answer):
        """The user answers the question on screen, if there is one (None: Enter, which takes its default). Not from a
        page: what is typed there is no answer (a question closes the page: see tick)."""
        if self.question and not self.page:
            self.settle(self.question, answer or QUESTIONS[self.question[0]][0])
            self.refresh()

    def settle(self, question, answer):
        self.question = None
        question[2].put(answer)
        if self.opts.demo:
            self.demo_show("first")

    def seconds_left(self):
        return max(0, math.ceil(self.asked[1] - time.monotonic()))

    # -- the collector ---------------------------------------------------------------------------------------------
    def hear(self, text):
        """Keep what the program printed. Called from any thread."""
        text = text.replace("\n" + " " * 9, "\n")       # (the Chinese is only lined up in a console: see both)
        with self.hearing:
            self.text, self.heard = (self.text + text)[-50000:], self.heard + len(text)

    def asker(self, kind):
        """For start-up question `kind`: a function that asks it in the window and waits for the answer, as timed_input
        does in the console. Called from the collector's thread. A window that hangs gives no answer, like a person who
        is not there."""
        def ask(prompt, seconds=ANSWER_SECONDS):
            print(prompt, end="")
            reply = queue.Queue()
            self.question = (kind, time.monotonic() + seconds, reply)
            try:
                answer = reply.get(timeout=seconds + 2)
            except queue.Empty:
                answer = self.question = None
            print(answer or "")
            return answer
        return ask

    def attach(self, made):
        """The collector start() made: from now on it tells the window what it does. Called from its thread."""
        self.made, made.listener = made, self.listen
        made.notify()
        if made.server is not None:
            threading.Thread(target=self.ask_numbers, args=(made, made.server), daemon=True).start()

    def listen(self, facts):
        self.told = facts

    def ask_numbers(self, made, server):
        """In a thread of its own: this install's numbers from ArenaSweats, at most once a minute, once it has its key.
        Once there are any, not while you play or while the window is minimised. Not after the collector has ended, as
        ArenaSweats would take it for running. When they tell of a newer message from ArenaSweats than the helper has
        seen, the conversation is read, so the window can say how many there are (unseen)."""
        asked = float("-inf")
        while not self.closed and self.code is None:
            wanted = self.me == (None, None) or (self.visible and made.state != "paused")
            if server.key and wanted and time.monotonic() - asked >= ME_SECONDS:
                asked = time.monotonic()
                with made.beside:               # (see Collector.tell)
                    status, data = (0, None) if made.ended else server.me()
                if status == 200:
                    self.me = read_me(data)
                    self.newest = read_newest(data) or self.newest
                if self.newest > max(self.seen, self.counted) and not made.ended and self.get_messages(made, server):
                    self.counted = self.newest
            time.sleep(ME_LOOK_SECONDS)

    def work(self):
        """In the collector's thread: the program as it runs in a console (start)."""
        try:
            code = start(self.opts)
        except Exception:
            log.exception("unexpected error")
            print(traceback.format_exc())
            code = 1
        self.code = code

    def tick(self):
        """Every TICK_MS, also while the window is minimised: take in what the collector did."""
        now, code, facts = time.monotonic(), self.code, self.told
        passed, self.ticked = now - self.ticked, now
        question = self.question
        if question and now >= question[1]:
            self.settle(question, None)         # no answer in time: the question's own default (see ask_admin)
        if self.opts.demo:
            self.demo_step(passed)
        elif facts:
            now_state = self.current()
            self.rates.step(passed if code is None else 0, facts["matches"], STATES[now_state][1] == "dance",
                            now_state == "fast")
        if code is not None and self.opts.handed_over:      # another copy runs now (as administrator, or the update)
            return self.close()
        if self.dancer and self.dancer.asked_to_close:      # Windows asked the dancer's window to close: as the X does
            return self.close()
        self.state = self.current()
        if self.question and self.page:
            self.show_page(None)                # (a start-up question must be seen)
        self.guide_dancer()
        if code and not self.explained and self.root.focus_displayof():
            self.explained = True               # (only once the window is used: by itself, the window never becomes
            if not self.log_out:                # wider over anything else, such as a game. On a page, it is out once
                self.toggle_log()               # the window itself is back.)
        self.take_answers()
        self.write_log()
        if self.chart_file and now - self.chart_saved >= KEEP_CHART_SECONDS:
            self.keep_chart()
        if self.visible:
            self.refresh()
            self.stay()

    # -- the dancer --------------------------------------------------------------------------------------------------
    def keep(self, **choices):
        """Keep choices about the dancer."""
        if not self.new:
            save_config(careful=True, **choices)

    def next_champion(self):
        """The champion was right-clicked: go on to the next one in the bag, never the one that is there (see
        switch_pending). Called from the dancer's thread."""
        if self.dancer_on:
            with self.switch_lock:
                self.pending = True
            self.switch_pending()
            self.fetch_now.set()

    def switch_pending(self):
        """A right-click waits here, one at most however often it is right-clicked: it changes to the next one in the bag
        as soon as that is ready (its file is there and checked: see fetch_ahead), and SWITCH_SECONDS after the last
        change, so that clicks cannot use up those downloaded ahead at once. Meanwhile the dancer shows that the next one
        is on its way (DesktopDancer.hint). The one that is there stays until the next one dances. With a folder of
        dancers (--dancers-dir) all of them are ready, at once. Returns whether it changed. Called from any thread: the
        dancer's (a right-click), the dancers' own (a download has ended) and a timer (SWITCH_SECONDS are up)."""
        with self.switch_lock:
            ready = changed = False
            if self.pending and self.dancer_on and not self.closed:
                champions, dancer = self.champions, self.dancer
                good = dancer and dancer.good
                after = self.dancer_wanted[1] if self.dancer_wanted else self.bag
                following = bag_next([one.id for one in champions], after, 1,
                                     ({good[1].id} if good else set()) | self.unusable)
                up = following and (next(one for one in champions if one.id == following[0][0]), following[0][1])
                ready = bool(up) and (bool(self.dancers_dir) or up[0].id in self.ready)
                left = 0 if self.dancers_dir else SWITCH_SECONDS - (time.monotonic() - self.switched_at)
                if not up:
                    self.pending = False            # (there is no other one)
                elif ready and left <= 0:
                    self.dancer_wanted, self.switched_at, self.pending = up, time.monotonic(), False
                    changed = self.show_wanted(up[0])
                elif ready and not (self.switch_timer and self.switch_timer.is_alive()):
                    self.switch_timer = threading.Timer(left, self.switch_pending)
                    self.switch_timer.daemon = True
                    self.switch_timer.start()
            else:
                self.pending = False
            dancer = self.dancer
            if dancer:
                dancer.hint(self.pending and not ready)
        return changed

    def show_wanted(self, champion):
        """Have the dancer change to this champion, which is ready, at once. Returns whether it could (else the dancers'
        own thread gets it: see fetch_dancers)."""
        try:
            path = dancer_path(champion, self.dancers_dir, None, self.kept_dancers)   # (only what is there, checked)
        except (OSError, ValueError):
            self.ready.discard(champion.id)
            self.fetch_now.set()
            return False
        self.dancer_file, dancer = (path, champion), self.dancer
        if dancer:
            dancer.change(path, champion)
        return True

    def fetch_dancer(self):
        """Have the dancers' own thread look at once (and start it): see fetching."""
        if os.name != "nt":
            return                              # (the dancer is for Windows only)
        with self.fetch_lock:
            if not self.fetching:
                self.fetching = threading.Thread(target=self.fetch_dancers, name="dancers", daemon=True)
                self.fetching.start()
        self.fetch_now.set()

    def fetch_dancers(self):
        """In a thread of its own, while the dancer is on: get the manifest (see dancers_on_offer) and the champion asked
        for, which comes from the bag (bag_next); a right-click that waits (switch_pending); and the next ones when it is
        a good time (fetch_ahead), which also keeps no more than KEPT_DANCERS of their files."""
        kept = self.kept_dancers
        base = self.address if not self.opts.demo and secure(self.address) else None
        offered_at, backoff = float("-inf"), FETCH_SECONDS
        while True:
            with self.fetch_lock:
                if not self.dancer_on or self.closed:
                    self.fetching = None
                    return
            self.fetch_now.clear()
            try:
                if not self.champions or time.monotonic() - offered_at >= MANIFEST_SECONDS:
                    self.champions, offered_at = dancers_on_offer(self.dancers_dir, base, kept), time.monotonic()
                champions = {one.id: one for one in self.champions}
                self.switch_pending()                   # (a right-click that waited)
                asked = self.dancer_wanted
                shown = champions.get(self.choice) if asked is None else None
                known = shown and shown.id not in self.unusable and self.get_dancer(shown, kept, None)
                if known:
                    asked = self.dancer_wanted = shown, self.bag   # (the start, or on again: the one shown last stays,
                elif asked is None or asked[0].id not in champions or asked[0].id in self.unusable:  # while its file
                    # (is there and right; else, or when the one asked for cannot be used: the next in the bag)
                    skip = ({self.choice} if len(champions) > 1 else set()) | self.unusable
                    following = bag_next(list(champions), self.bag, 1, skip)
                    if not following:
                        raise ValueError("none of the dancers on offer can be used")
                    asked = self.dancer_wanted = champions[following[0][0]], following[0][1]
                if (self.dancer_file or (None, None))[1] != asked[0]:
                    dancer = self.dancer
                    path = known or self.get_dancer(asked[0], kept, base)
                    if path is None and not (dancer and dancer.good):
                        asked, path = self.first_dancer(champions, asked, kept, base)
                    if path and self.dancer_wanted is asked:    # (no other one was asked for meanwhile)
                        self.dancer_file, dancer = (path, asked[0]), self.dancer
                        if dancer:              # (it can be switched off at any moment)
                            dancer.change(path, asked[0])
                wait = self.fetch_ahead(champions, asked, kept, base)
                self.prune(champions, kept)
                pause = FETCH_SECONDS if wait is None else min(wait, FETCH_SECONDS)     # (0: the next download, now)
                if self.dancer_wanted is not asked:
                    pause = 0                           # (a right-click has changed it meanwhile)
                backoff = FETCH_SECONDS
            except Exception as error:          # (nothing that goes wrong with the dancer may touch anything else)
                self.dancer_failed("%s: %s" % (type(error).__name__, error))
                backoff = pause = min(2 * backoff, FETCH_AGAIN_SECONDS)     # (such as ArenaSweats out of reach: asked
            self.fetch_now.wait(pause)                                      # less and less often)

    def first_dancer(self, champions, asked, kept, base):
        """None dances, and the one asked for is not there and may not be downloaded now: the one shown last, when its
        file is there. Else the one asked for after all: with nothing to show, a download does not wait for the day's
        limit (see may_download). Returns what is asked for then, and its path or None."""
        shown = champions.get(self.choice)
        path = shown and shown.id not in self.unusable and self.get_dancer(shown, kept, None)
        if path:
            self.dancer_wanted = shown, self.bag
            return self.dancer_wanted, path
        return asked, self.get_dancer(asked[0], kept, base, first=True)

    def get_dancer(self, champion, kept, base, first=False):
        """A champion's file, when it is there and checked: then it is ready. When it is not, it is downloaded first if
        that may be now (see may_download; `first`: there is no dancer yet). One that is not right, or that ArenaSweats
        answers badly for, is not used again in this run. Returns its path, or None. Raises OSError or ValueError."""
        try:
            path = dancer_path(champion, self.dancers_dir, None, kept)      # (only what is there, checked)
        except (OSError, ValueError):
            if not (base and self.may_download(first)):
                return None
            self.downloads.append(time.time())
            self.keep(dancer_downloads=self.downloads)
            try:
                path = dancer_path(champion, None, base, kept)
            except ValueError:
                self.unusable.add(champion.id)
                raise
        self.ready.add(champion.id)
        return path

    def may_download(self, first):
        """Whether a dancer may be downloaded now: DOWNLOAD_SECONDS after the last one, and not more than
        DOWNLOADS_A_DAY in a day, unless there is nothing to show (`first`). (They are downloaded in one thread: one
        at a time.)"""
        return self.download_wait(first) == 0

    def download_wait(self, first=False):
        """How long until a dancer may be downloaded (see may_download); None: not today."""
        now = time.time()
        self.downloads = [at for at in self.downloads if 0 <= now - at < 24 * 3600]
        if not first and len(self.downloads) >= DOWNLOADS_A_DAY:
            return None
        return max(0.0, DOWNLOAD_SECONDS - (now - self.downloads[-1])) if self.downloads else 0.0

    def fetch_ahead(self, champions, asked, kept, base):
        """Once the one asked for is ready: get the next DANCERS_AHEAD in the bag ready, in order, so that a right-click
        changes at once. Downloads only while it collects (so never in a queue or a game), while no upload is on its way
        or held back after one failed and the outbox is not full, and within may_download. Returns how long until the
        next one may be downloaded, when one waits for that; else None. (With a folder of dancers, --dancers-dir, there
        is nothing to do: all of them are ready.)"""
        made = self.made
        if self.dancers_dir or asked[0].id not in self.ready:
            return None
        ahead = [champions[name] for name, _ in bag_next(list(champions), asked[1], DANCERS_AHEAD,
                                                          {asked[0].id} | self.unusable)]
        busy = made is None or self.code is not None or not self.working or made.sending is not None or made.full or \
            made.upload_failures
        wait = None
        for one in ahead:
            if one.id not in self.ready:
                if not busy and base:
                    self.prune(champions, kept, room=1)    # (room for it first: never more than KEPT_DANCERS)
                self.get_dancer(one, kept, None if busy else base)
                if one.id not in self.ready:
                    wait = None if busy or not base else self.download_wait()
                    break                       # (in order: the next one only once this one is ready)
                self.prune(champions, kept)
                if self.switch_pending():       # (a right-click waited for this one: it dances now, and the next
                    return 0                    # round goes on from there)
        return wait

    def prune(self, champions, kept, room=0):
        """Keep at most KEPT_DANCERS champions' files (and `room` fewer, for one about to come): never those of the one
        that dances, the one asked for or the next DANCERS_AHEAD after it; of the others, the oldest go. (Not in a folder
        of dancers, --dancers-dir.)"""
        asked, dancer = self.dancer_wanted, self.dancer
        if self.dancers_dir or not asked or not os.path.isdir(kept):
            return
        needed = {asked[0].id} | {name for name, _ in bag_next(list(champions), asked[1], DANCERS_AHEAD,
                                                                {asked[0].id} | self.unusable)}
        good = dancer and dancer.good
        keep = {champions[name].file for name in needed | ({good[1].id} if good else set()) if name in champions}
        files = [name for name in os.listdir(kept) if name.endswith((".dancer", ".part"))]
        others = sorted((os.path.getmtime(os.path.join(kept, name)), name) for name in files if name not in keep)
        extra = sum(name.endswith(".dancer") for name in files) - KEPT_DANCERS + room
        for _, name in others:
            if name.endswith(".part") or extra > 0:         # (.part: one that was cut off)
                os.remove(os.path.join(kept, name))
                extra -= name.endswith(".dancer")
        there = set(os.listdir(kept))
        self.ready = {one.id for one in champions.values() if one.id in self.ready and one.file in there}

    def dancer_failed(self, why):
        """Say what went wrong with the dancer, in the log and the details, once (and again when it is something
        else: numbers, such as how long a try took, do not count). Called from any thread."""
        kind = re.sub(r"\d+(\.\d+)?", "", why)
        if kind == self.dancer_said:
            return
        self.dancer_said = kind
        log.warning("dancer: %s", why)
        self.hear(time.strftime("%H:%M:%S ") + both("Dancer problem (%s)." % why, "小人出错（%s）。" % why) + "\n")

    def dancer_allowed(self):
        """Whether you are not playing, as far as the collector knows; the dancer asks this for every frame, in its own
        thread. While it is connected to the client, that must have said so within CLEAR_SECONDS (it never has while the
        collector is paused). Otherwise nothing can be asked, and the dancer only goes by what it sees itself."""
        facts = self.told
        if self.opts.demo or self.code is not None or not facts or not facts["connected"]:
            return True
        return time.perf_counter() - facts["idle_at"] < CLEAR_SECONDS

    def guide_dancer(self):
        """Have the dancer do what it should do now, and keep what was done with it. (None without a Collector: a second
        copy that says the collector already runs must not bring another one.)"""
        scene, found = STATES[self.state][1] if self.told or self.opts.demo else None, self.dancer_file
        wanted = found + (scene,) if scene and found else (None,)
        try:
            if not self.dancer_on:
                self.keep_dancer()
                dancer, self.dancer, self.guided = self.dancer, None, None
                if dancer:
                    dancer.close(0)             # its window, its frames and its thread go (nothing waits for that)
                return
            if wanted != self.guided and (self.dancer or wanted[0]):
                self.guided = wanted
                if not self.dancer:
                    self.dancer = DesktopDancer(self.dancer_failed, self.dancer_allowed,
                                                (lambda: False) if self.opts.demo else game_running, self.place,
                                                self.next_champion)
                self.dancer.show(*wanted)
        except Exception as error:              # (such as no thread for it: it may not touch anything else)
            self.dancer_failed("%s: %s" % (type(error).__name__, error))
        self.keep_dancer()

    def keep_dancer(self):
        """Keep its place when it was dropped somewhere else, and another champion once it has been ready."""
        if not self.dancer:
            return
        place, good = self.dancer.place, self.dancer.good
        if place != self.place:
            self.place = place
            self.keep(dancer_at=place and list(place))
        if good and good[1].id != self.choice:  # another one dances now: keep it, and where the bag is
            asked = self.dancer_wanted
            self.bag = asked[1] if asked and asked[0].id == good[1].id else self.bag
            self.choice = good[1].id
            self.keep(dancer=self.choice, dancer_bag=list(self.bag))

    def keep_chart(self):
        """Keep the chart's minutes and how long it has collected in the data folder, when there is something new."""
        self.chart_saved = time.monotonic()
        kept = self.rates.whole, int(self.rates.lifetime)
        if self.chart_file and kept != self.chart_kept:
            self.chart_kept = kept
            try:
                self.rates.save(self.chart_file)
            except OSError as error:
                log.warning("could not keep the chart: %s", error)

    # -- running -----------------------------------------------------------------------------------------------------
    def close(self):
        """The window is closed: tell ArenaSweats, as the console's close does (Collector.closing), then end."""
        if self.closed:
            return
        self.closed = True
        self.root.withdraw()
        if self.dancer:
            self.dancer.close()
            self.keep_dancer()
        self.keep_chart()
        if self.made is not None and self.code is None:
            telling = threading.Thread(target=self.made.closing, args=(2,), daemon=True)
            telling.start()
            telling.join(6)
        for waiting in self.waiting.values():
            self.root.after_cancel(waiting)
        self.root.destroy()

    def session_ends(self):
        if self.made is not None and self.code is None:
            self.made.closing(6)                # (Tk does not say whether Windows signs out or shuts down)

    def window_failed(self, kind, error, trace):
        """A mistake in the window's own code: never kept quiet, but said once when it happens again and again."""
        text = "".join(traceback.format_exception(kind, error, trace))
        if text != self.mistake:
            self.mistake, self.unread = text, True
            log.error("error in the window: %s", text)
            self.hear(text)

    def watch(self, thread, sleep=time.sleep):
        """In a thread of its own, which nothing waits for: when the window's thread (its number is `thread`) or the
        dancer's, while that has a window, is stuck, say in the log where it is. One line for each time, and 5 at most."""
        said, stuck, looked = 0, set(), time.monotonic()
        while not self.closed and said < 5:
            sleep(1)
            before, looked, dancer = looked, time.monotonic(), self.dancer
            if looked - before > 2:
                continue                    # (this thread was held up, too: the PC slept, or had no time for any of them)
            for name, number, came in (("window", thread, self.ticked),
                                       ("dancer", dancer and dancer.thread.ident, dancer and dancer.window and dancer.round)):
                if not came or looked - came < STUCK_SECONDS:
                    stuck.discard(name)
                elif name not in stuck:
                    stuck.add(name)
                    said += 1
                    frame = sys._current_frames().get(number)
                    places = ["%s:%d" % (one.f_code.co_name, line) for one, line in traceback.walk_stack(frame)] if frame else []
                    frame = None            # (it would keep everything that thread works with)
                    log.warning("the %s's thread has not come round for %.0f s. It is at %s", name, looked - came,
                                " < ".join(places[:10]))

    def run(self):
        """Show the window until it is closed. Returns the exit code."""
        threading.Thread(target=self.watch, args=(threading.get_ident(),), daemon=True).start()
        self.root.title(WORDS[self.lang]["title"])
        if self.opts.demo:
            self.demo_start()
        else:
            threading.Thread(target=self.work, daemon=True).start()
        self.root.mainloop()
        return self.code or 0

    # -- the demo: everything in it is made up -------------------------------------------------------------------------
    def demo_start(self):
        print("A demo: every number is made up, and nothing is collected. 这是演示：所有数字都是编造的，不会采集任何数据。")
        if self.opts.minutes:
            self.root.after(int(self.opts.minutes * 60000), self.close)
        if self.opts.demo == "all":
            self.demo_next(0)
        else:
            self.demo_show("collecting" if self.opts.demo == "sped_up" else self.opts.demo)

    def demo_next(self, number):
        self.waiting["demo"] = self.root.after(5000, self.demo_next, number + 1)
        self.demo_show(DEMO_STATES[number % len(DEMO_STATES)])

    def demo_show(self, name):
        """Show a state, with the numbers of a run that has lasted for 6 hours (or has just begun), on a PC that has
        collected for 37 hours."""
        asks = name[4:] if name.startswith("ask_") else None
        self.question = (asks, time.monotonic() + (ADMIN_SECONDS if asks == "admin" else ANSWER_SECONDS),
                         queue.Queue()) if asks else None
        self.offered, self.me, self.rates, self.state = "9.9.9", (48918, 14862), Rates(), "asking" if asks else name
        self.demo, self.demo_part, self.demo_carry = DemoMinutes(random.Random()), 0.0, 0.0     # (see demo_step)
        if not (asks or name in ("starting", "updating", "first") or self.opts.demo == "sped_up"):
            for minute in range(CHART_MINUTES):
                count = self.demo.next() if minute < CHART_MINUTES - 8 or STATES[name][1] == "dance" else None
                self.rates.step(60, self.rates.matches + (count or 0), count is not None)
        self.rates.lifetime = 37 * 3600
        self.demo_rate = self.demo.next(games=False)
        self.refresh()

    def demo_step(self, passed):
        sped_up = self.opts.demo == "sped_up"
        passed *= 120 if sped_up else 1
        working = STATES[self.state][1] == "dance"
        new, left = 0, passed
        if (working or self.demo_rate is None) and self.state != "first":
            while left > 0:                     # (each minute's matches, a part at a time; None: a game)
                part = min(left, 60 - self.demo_part)
                self.demo_carry += (self.demo_rate or 0) * part / 60
                self.demo_part, left = self.demo_part + part, left - part
                if self.demo_part >= 60:
                    self.demo_part, self.demo_rate = 0.0, self.demo.next(games=sped_up)
            new, self.demo_carry = int(self.demo_carry), self.demo_carry % 1
            if sped_up:                         # (sped up, there is a game now and then, as in real use)
                self.state = "collecting" if self.demo_rate is not None else "paused"
        if self.state not in ("starting", "updating", "asking"):
            self.rates.step(passed, self.rates.matches + new, working, self.state == "fast")
            self.me = (self.me[0] + new, self.me[1])


def run_window(opts):
    """The program with its window (see Window): Tk in this thread, the collector (start) in another. With --demo, only
    the window and the dancer. Returns the exit code."""
    global window
    log.addHandler(early_log)           # (what is logged before the log file is open goes there then)
    try:
        made = Window(opts)
    except Exception as error:          # Tk could not start: say so where it can be seen, also with no console
        message = both("The collector's window could not open (%s: %s)." % (type(error).__name__, error),
                       "采集器的窗口无法打开（%s：%s）。" % (type(error).__name__, error), 0)
        print(message)
        if os.name == "nt":
            ctypes.WinDLL("user32").MessageBoxW(None, message, "ArenaSweats collector", 0x10)
        return 1
    windows_made.append(made)
    window, printed = made, sys.stdout
    sys.stdout = WindowOutput(made.hear)
    try:
        return made.run()
    finally:
        sys.stdout, window = printed, None
        log.removeHandler(early_log)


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
    parser.add_argument("--window", action="store_true",
                        help="show the collector's window, as the packaged program always does")
    parser.add_argument("--lang", choices=("en", "zh"), help="the window's language (default: the one chosen in it, else "
                                                             "Windows' own)")
    parser.add_argument("--dancers-dir", metavar="FOLDER",
                        help="show the dancers from this folder (a manifest.json and its files) instead of downloading "
                             "them from ArenaSweats")
    parser.add_argument("--demo", nargs="?", const="all", choices=("all", "sped_up") + DEMO_STATES, metavar="STATE",
                        help="only show the window and the dancer, with made-up numbers: no League client, no ArenaSweats. "
                             "STATE: all (one after the other), sped_up, or one of: %s" % ", ".join(DEMO_STATES))
    parser.add_argument("--dancer", choices=("on", "new"),
                        help="only with --demo. on: start with the dancer on. new: as for somebody new, without the "
                             "choices that are kept about it (and keep none)")
    parser.add_argument("--sgp-test-host", help=argparse.SUPPRESS)     # admin's tests on OC1: SGP_TEST_HOST's host only
    opts = parser.parse_args(argv)
    if opts.dancer and not opts.demo:
        parser.error("--dancer is only for --demo")
    if opts.sgp_test_host is not None and opts.sgp_test_host != SGP_TEST_HOST[1]:
        parser.error("--sgp-test-host takes %s only" % SGP_TEST_HOST[1])
    opts.argv = list(sys.argv[1:] if argv is None else argv)       # to start again with (start_elevated)
    opts.handed_over = False        # set when this copy started another one (as administrator, or the update)
    packaged = getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS") and os.name == "nt"
    if opts.demo or ((opts.window or packaged) and not opts.export):
        return run_window(opts)
    return start(opts)


def start(opts):
    """The collector as it starts: the questions at start, then collecting until it is closed or its time is up.
    Returns the exit code. With a window, this runs in a thread of its own (see Window)."""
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
    updates = packaged and not opts.no_update and not opts.export and answerable()
    update_url, check = opts.server or config.get("server") or DEFAULT_SERVER, None
    if not opts.export and not opts.elevated and is_elevated() is False:
        wanted = config.get("admin") is True
        if wanted:
            print(both("Starting as administrator, as you chose: Windows hides League from it otherwise.",
                       "按你的选择以管理员身份启动：否则 Windows 不让采集器看到英雄联盟客户端。", 0))
        elif not opts.no_admin and answerable():
            if updates:
                check = check_early(update_url)
            wanted = ask_admin(**asking("admin"))
            if wanted:
                save_config(admin=True)
                print(both("Starting as administrator: Windows asks for your permission, then the collector opens in "
                           "a new window.", "正在以管理员身份启动：Windows 会请你允许，然后采集器会在新窗口中打开。", 0))
            else:
                opts.admin_start = "no"
        if wanted:
            if become_admin(opts.argv) == "started":
                opts.handed_over = True
                return 0
            save_config(admin=None)
            opts.admin_start = "declined"
            early_notes.append("Windows did not start the collector as administrator")
            print(both("Windows did not start it as administrator, so it runs without administrator rights this time "
                       "and asks again at the next start.",
                       "Windows 没有以管理员身份启动采集器，所以这次以普通权限运行，下次启动时会再问。", 0))
    if packaged:
        remove_old_program()
    if updates and offer_update(update_url, check, **asking("update")):
        opts.handed_over = True
        return 0
    data_dir = data_folder(opts)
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
        if server and opts.fast is None and answerable():
            opts.fast = ask_fast_mode(**asking("fast"))     # after the update offer, so an update never asks twice
        opts.fast = bool(opts.fast)
        log.info("fast mode: %s; administrator: %s; %s%s", "on (experimental)" if opts.fast else "off",
                 {True: "yes", False: "no", None: "not Windows"}[is_elevated()], "window" if window else "console",
                 "; test host %s for %s" % SGP_TEST_HOST[1::-1] if opts.sgp_test_host else "")
        if opts.fast:
            print(FAST_ON)
            print(FAST_WARNING[0])
            print(FAST_WARNING[1])
        keep_awake()
        made = Collector(opts, data_dir, server)
        if window:
            window.attach(made)             # (it tells ArenaSweats as it is closed, as told_on_close does for a console)
        with contextlib.nullcontext() if window else told_on_close(made.closing):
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
    """The packaged program's console closes as soon as it ends, so it first waits for Enter: the last message can
    be read. (The collector's own window stays open by itself.)"""
    if window is None and getattr(sys, "frozen", False) and sys.stdin and sys.stdin.isatty():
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
