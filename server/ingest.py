#!/usr/bin/env python3
"""ArenaSweats collector ingest: tells collectors what to read, and receives the matches they send.

Design rules
  - It is its own process with its own database, so a flood here cannot slow the website.
  - Collectors hold a key and are trusted: the first copy of a match is kept and never asked
    for again. Sizes are still capped and every record is checked for shape, so a broken
    or careless collector cannot fill the disk or store rubbish.
  - No match is fetched twice: collectors report which matches they saw in match lists, and
    are only told to fetch the ones not held yet.
  - Nothing from before the current season is asked for or kept.

Run for development:   python server/ingest.py serve
Manage keys / policy:  python server/ingest.py --help
"""

import argparse
import base64
import bisect
import calendar
import contextlib
import functools
import gzip
import hashlib
import heapq
import hmac
import json
import math
import os
import pathlib
import re
import secrets
import shutil
import sqlite3
import statistics
import sys
import threading
import time
import zlib
from collections import defaultdict, deque, namedtuple

from flask import Flask, g, jsonify, request

clock = time.time                # the time source, replaceable in tests

# ---- limits on what one collector can send
MAX_BODY = 2 * 1024 * 1024       # compressed bytes per request
MAX_RAW = 4 * 1024 * 1024        # bytes per request after decompression
MAX_PARTS = 100000               # JSON objects and lists per request (tiny bodies can expand hugely in memory)
MAX_GAMES = 50                   # matches per upload
MAX_GAME_BYTES = 300 * 1024      # one match record
MAX_REPORTS = 20                 # match lists reported per work request
MAX_REPORT_IDS = 3000            # matches named in one match-list report
REQUESTS_PER_MINUTE = 60         # per key; a collector makes at most ~48 a minute in fast mode (measured on the fake client: up to 21)
GAMES_PER_DAY = 440000           # per key; fast mode's floor (0.2 s between requests since 0.3.9, at most a match a
                                 # request) allows 432,000 a day, plus a held-back outbox (measured with 0.3.7-0.3.8's
                                 # 0.4 s: ~100k a day in fast mode, ~30k normally)
SIGNUPS_PER_ADDRESS = 10         # new installs one internet address can sign up a day (many homes in China share one)
SIGNUPS_PER_DAY = 500            # new installs signed up a day in all (close with: policy --signups off)
MAX_PACE_BYTES = 1400            # a collector's few numbers about its own pace and PC (see note_pace): more than any report
                                 # whose numbers are taken (with all of them at their most it is 1,336 long), and well
                                 # under what a header may have: 8,190 bytes in gunicorn, 8 KB in nginx
KEEP_PACE_DAYS = 14              # ... are kept this long
ME_DAYS = 30                     # /v1/me: an install's matches a day for this many days
ME_CACHE_SECONDS = 300           # ... and its server's numbers, worked out again this often (per worker)
CHINA_SERVERS = ("HN1", "HN10", "NJ100", "GZ100", "CQ100", "TJ100", "TJ101", "BGP2")   # every current Tencent server, as
                                 # the website lists them (ArenaSweats-webapp backend/china_regions.py, 22 Nov 2026)
CHINA_PLATFORM_RE = re.compile(r"(HN|TJ|NJ|GZ|CQ|WT|BGP)[0-9]{1,3}")    # China's servers, as ArenaSweats-database's
                                 # collector_ingest.py takes them. Matches, work and sign-ups from any other server are
                                 # refused (admin, 9 Dec 2026: the collector is for China's servers only)
CHINA_ONLY = "ArenaSweats collects China's servers only: nothing is collected on %s"
CHINA_REGION = "TENCENT"         # what a League client on China's servers names as its region (see collector.CHINA_REGION)
MAX_DIRECT_BYTES = 32 * 1024     # one test of the game's match-history server (see `direct`): a full one is about 4 KB
DIRECT_PER_INSTALL = 50          # ... an install's latest this many are kept,
KEEP_DIRECT_DAYS = 30            # ... for this long
MAX_LOOKUP_BYTES = 256 * 1024    # one install's answers to a lookup of players (see `lookup`): 8 players, ~12 KB each
HISTORY_PER_INSTALL = 100        # an install's latest changes of state kept (see note_seen) ...
HISTORY_DAYS = 30                # ... for this long
COLLECTING_HOURS = 1             # newcomers: an install still collecting this long after it began did not give up early
NEWCOMER_DAYS = 7                # ... of the installs that signed up in this many days (relay status; newcomers --days)

# ---- messages between helpers and ArenaSweats (see /v1/messages and the admin API)
MAX_MESSAGE_CHARS = 1000         # a helper's message, after the spaces at either end are taken off
MAX_LOG_CHARS = 60000            # the collector's log sent with it ("Attach my log")
MESSAGES_PER_DAY = 10            # a helper's messages a day (UTC), per install
MESSAGES_SHOWN = 50              # GET /v1/messages: the newest this many, oldest first
MAX_REPLY_CHARS = 4000           # a reply or an announcement (the longest message Discord takes)
ADMIN_BATCH = 100                # GET /admin/v1/messages: at most this many at a time
MIN_ADMIN_TOKEN = 32             # the admin API stays off while its token (admin_token) is shorter than this

# ---- what `ingest.py pcs` warns about (it changes nothing)
WARN_PC_LEFT_MB = 3072           # less than this was left of the memory all programs on the PC together may take
WARN_CLIENT_MB = 6144            # LeagueClient's private memory was above this
WARN_COLLECTOR_MB = 200          # the collector's own was above this (it uses about 25-43)
WARN_NO_MEMORY = 1               # this often or more there was no memory to read the list of programs
WARN_ENDINGS = 2                 # LeagueClient ended this often or more
WARN_ENDINGS_HOURS = 24          # ... within this many hours
ENTRY_MIN = 1000                 # MB for each new match is only worked out from this many new matches or more
SAME_START_SECONDS = 600         # reports of one LeagueClient put its start at most this far apart (they come minutes late)

ARENA_MODES = {"CHERRY"}
ARENA_QUEUE = 1750               # Arena's queue (since patch 16.20). Collectors from 0.3.17 on also send Arena Bravery's (1740),
                                 # which is CHERRY too: held, but not counted as held of the season (see held_since)
DEFAULT_SEASON_START = "2026-10-09"   # UTC. Change with: ingest.py policy --season-start YYYY-MM-DD
DEFAULT_FAST_DELAY = 0.2         # fast mode's shortest gap between requests, s. Change with: policy --fast-delay S
                                 # (collectors up to 0.3.8 never go under their own 0.4 s, 0.3.9 and later 0.2 s)
DEFAULT_FAST_FLIGHT = 4          # fast mode's most requests on their way at once. Change with: policy --fast-flight N
# The memory limits at which collectors after 0.3.11 stop reading match lists (see README.md), MB: their own default,
# and the range each can be moved in. Change with: policy --league-memory MB, --pc-memory MB. A collector keeps to the
# same ranges whatever this says. Until one is changed it is not sent, so each version has its own default.
MEMORY_LIMITS = {"league_memory": (6144, 3072, 8192),    # LeagueClient's private memory has reached this,
                 "pc_memory": (3072, 2048, 8192)}        # less than this is left to the PC

# ---- passing matches on to the rankings server (it pulls them over SSH: see `relay` below)
RELAY_BATCH = 5000               # most matches handed over in one pull
KEEP_SHIPPED_DAYS = 3            # a record is kept here this long after the rankings server confirmed it holds it
MAX_BACKLOG = 300000             # matches not passed on yet (about 2 GB); above this, uploads wait
MIN_FREE_BYTES = 5 * 1024 ** 3   # uploads also wait when the disk has less free than this

# ---- handing out work
LEASE_SECONDS = 15 * 60          # a collector has this long to do what it was given
GAMES_PER_ROUND = 40             # matches handed out per work request
GAME_TRIES = 6                   # a match nobody could fetch after this many tries is not handed out again
PLAYERS_PER_ROUND = 10           # match lists handed out per work request, unless the collector says how many it has room for
MAX_LISTS = 20                   # ... never more than this,
PLACES_PER_ROUND = 2000          # ... nor lists with more places in them than this in all (a place is one match in a list)
PAGE = 20                        # A collector's first request for a player's list decides how many matches its League
DEFAULT_BLOCK = 200              # client will give for that player: the client keeps a copy and answers every later
                                 # request from it, whatever places are asked for (measured on a real client, 25 Nov
                                 # 2026: see README.md). So a list is read in one request. Collectors up to 0.3.7 ask
                                 # for one page of 20. Newer ones say the most they can ask for ("block") and are told
                                 # how many to ask for ("count"): never more than that, nor than the policy's block,
                                 # which is DEFAULT_BLOCK until changed with: policy --block N (20: one page for all).
LIST_CAP = 200                   # A Tencent client never lists more than this many of a player's latest matches, whatever
                                 # is asked for (measured 27 Nov 2026: asked 540-1000, every read fetched afresh listed 200
                                 # at most), and its first request fixes its copy. So one request reads no further back than
                                 # 200 matches (all modes), and nobody is asked for more (policy --block too). A first
                                 # request may start further down the list, though (measured on OC1, 27 Nov 2026: a first
                                 # request for places 200-399 gave them): see the deeper windows below.
TARGET_SEEN = 10                 # read a list again when about this many more Arena matches are expected in it
MIN_INTERVAL = 3600              # ...but not more often than this
MAX_INTERVAL = 30 * 86400        # ...and not less often than this (a list that showed no Arena match)
SPARE = 1.5                      # a list read again for what is new at its top is asked for this many times the places
                                 # that should be enough
ARENA_SHARE = 0.8                # at most this share of a list's matches is judged to be Arena (of the matches that reads of
                                 # 200 listed on HN1 and HN10 on 25-27 Nov 2026, 74-85% were Arena: see `worths`)
FIT_MIN = 30                     # how fast lists fill is judged from at least this many lists of a band (see list_rates)
FIT_SECONDS = 600                # ... and judged again this often, with which lists are worth reading first (see worths)
DEFAULT_RATE = 8.0               # matches a day (all modes) in a list, when no list has been read in one request anywhere:
                                 # the middle of 2,143 lists of HN1 and HN10 read on 25-26 Nov 2026 (HN1 6.6, HN10 9.9)
COPY_SECONDS = 86400             # a list is not handed for a read in one request to the install that read it last within
                                 # this time: its client may answer from its saved copy (of a page of 20, if it read it as
                                 # a collector up to 0.3.7), which goes no further (measured on OC1: still there minutes
                                 # later; how long on the Chinese servers is not known)
WORTH_NEXT = 1000                # stats: what the next this many lists to be read for the first time should show
REGULAR = 20                     # stats: players in this many held matches or more are counted apart
SAVED_COPY_SECONDS = 0.3         # a list of SAVED_COPY_PLACES or more matches answered faster than this came from the
SAVED_COPY_PLACES = 10           # client's saved copy (measured: 0.02-0.15 s, against seconds for one fetched afresh)
ANSWER_SECONDS = (1, 2, 5, 10, 20, 40, 80)      # size_days counts a client's answers by how long they took: up to these
UNKNOWN_SPAN = 86400             # with no held match to tell when a list's matches were played, they count as a day's worth
RETRY_SECONDS = 600              # first retry after a failed read; doubles each time
HOT_SECONDS = 86400              # a match played this long ago or less makes its players' lists hot: read before the ones
HOT_GAP = 6 * 3600               # due again (see work), unless the list was read this recently
HIDDEN_SECONDS = 7 * 86400       # a list whose player hid their match history (0.3.15 on asks) is handed out again after this
MAX_INDEX = 1000                 # the furthest place in a list a report may name
SETTLED_SECONDS = 2 * 86400      # a match this old that turns up in a list should be held by now (see seen_days)
SEEN_MIN = 20                    # held_shares leaves out the days played that lists showed fewer matches of than this

# ---- following players through a session of matches, server by server (see games, work and take_report). Measured on
#      HN1 and HN10, 16-18 Dec 2026: an Arena match takes 22-30 min (p10-p90), and 66% of its players start another
#      within 5 min of its end (runs of 3.6-3.8 matches on average). Teams are of 3: 36% were three who play together, 40%
#      had two. On 17-18 Dec hot lists found 1.2 (HN10) and 1.9 (HN1) new matches a read, the other lists 0.1-0.4.
Session = namedtuple("Session", "window after gap copy share quiet")
# window: a match started this recently keeps its players' lists hot after a read (they may still be playing) ...
# after:  ... and such a list goes out once that match started this long ago (it and the next one have ended by then) ...
# gap:    ... and it was not read in this time (about one match). Lists hot from older matches (up to HOT_SECONDS) go
#         out HOT_GAP after their last read, if not read since that match began. Of each team only one list is made hot,
#         the same one each time (the lowest player id among its lists read in one request): three who play together
#         would each show the same matches.
# copy:   a hot list goes to the install that read it last only after this (not COPY_SECONDS): the trial's 44 reads of a
#         list by the install that had read it 9.6-15 min before were all fetched afresh (HN1, HN10, Dec 2026). Below the
#         gap, so it never holds a follow-up back; a copy shows only in answers of SAVED_COPY_PLACES or more.
# share:  hot lists may take this share of the lists in an answer: they found several times more a read than the others.
# quiet:  a list whose newest match is older than this is read again no sooner than that match's age: quiet players are
#         read less often, never dropped (it spares 5-9% of the re-reads due on HN1 and HN10). 0: not used.
OTHER_SERVERS = Session(window=0, after=0, gap=HOT_GAP, copy=COPY_SECONDS, share=1 / 2, quiet=0)    # as until Dec 2026
SESSIONS = {platform: Session(window=2 * 3600, after=3600, gap=1800, copy=1200, share=2 / 3, quiet=2 * 86400)
            for platform in ("HN1", "HN10")}


def session(platform):
    """The rules above for a server."""
    return SESSIONS.get(platform, OTHER_SERVERS)

# ---- deeper windows: the places of a list beyond what its first read listed (see take_window)
MAX_DEPTH = 2000                 # no window starts further down a list than this (ten windows of 200 past the first read)
DEEPER_STOP_SHARE = 0.5          # deeper windows stop going out on a server when more than this share of the ones answered
DEEPER_STOP_MIN = 20             # (and at least this many) in the last DEEPER_JUDGE_DAYS days (UTC, today too) did not give
DEEPER_JUDGE_DAYS = 2            # the places asked for: their clients answer from copies, or do not start where asked. Once
                                 # those days have passed with none answered, windows go out again, and the next ones tell.

# ---- how much of the season is held (see season_held): Arena's share of all games on China's servers, on each patch.
# A copy of the website's table (ArenaSweats-webapp backend/china_arena_shares.py, which says where the numbers come
# from). Change both together, with a new version: the health dashboard warns when they differ (see shares_fingerprint).
SHARES_VERSION = "shares-2026-11-30"
PATCH_STARTS = ("2026-10-06", "2026-10-22", "2026-11-05", "2026-11-19")      # the first day (UTC) of each patch ...
MEASURED_SHARES = {              # ... and its shares, in percent: best, low, high (a high share gives a low share held)
    "HN1": ((0.529, 0.487, 0.585), (0.347, 0.333, 0.375), (0.330, 0.325, 0.340), (0.294, 0.285, 0.306)),
    "HN10": ((0.305, 0.265, 0.335), (0.226, 0.213, 0.240), (0.222, 0.215, 0.230), (0.205, 0.203, 0.210))}
ASSUMED_SHARES = tuple(          # China's other servers were not measured: between HN10's and HN1's
    (best, hn10[0], hn1[0]) for best, hn1, hn10 in zip((0.417, 0.287, 0.276, 0.250), MEASURED_SHARES["HN1"],
                                                       MEASURED_SHARES["HN10"]))
NEXT_PATCH = "2026-12-03"        # from this day on (a guess) the last patch's share is provisional, and its range is
NEW_PATCH_WIDER = 0.35           # this much wider, until the new patch's has been measured
LEAD_IN_MS = 3 * 86400000        # matches from this long before the season do not count, but show where the ids stood
MAX_DAY_END_GAP = 6 * 3600       # how far apart the held matches either side of a day's end may be to measure the day
MIN_SPAN = 86400                 # with less than this from the first held match to the last, there is no estimate
OVER = 0.9                       # the estimate is not exact enough to say more than "over 90%" above this

# ---- an install that reads the same list again (see note_read), and the trial of such reads (see trial_read): is the
#      client's copy of a list gone soon enough to ask the same install for the list's next deeper window?
KEEP_REPEAT_DAYS = 14            # ordinary repeats are kept this long (the trial's reads are kept)
RESTART_MARGIN = 300             # a read is reported up to a few minutes after it: a restart this long before counts too
RESTART_STATES = ("starting", "waiting_for_client", "client_unreachable", "client_failing", "closed", "stopped", "error")
                                 # states that may mean the League client restarted, which clears its copies. (A quick
                                 # restart need not show: after the start, installs check in every 10 minutes.)
TRIAL_WAITS = (6, 10, 15)        # minutes after the report of an install's read when it may be handed the next window of
                                 # that list. Each list has one of them (by its hash), and is tried once
TRIAL_SPREAD = 240               # ... for this many seconds from then on
TRIAL_READS = 30                 # reads for each wait (answered, or still out)
TRIAL_HANDED = 30                # ... and at most this many handed out, so 90 in all: one that gets no answer is not replaced
TRIAL_INSTALL = 30               # reads handed to any one install at most, all waits together
TRIAL_COPIES = 3                 # a wait stops at this many answers from the client's copy
TRIAL_OTHER_MIN = 12             # all waits stop when, of at least this many answers,
TRIAL_OTHER_SHARE = 0.25         # ... more than this share are neither the places asked for nor the client's copy
QUICK_PLACE_SECONDS = 0.01       # an answer quicker than this for each match listed was not fetched afresh, as far as we
                                 # can tell (2,450 reads of 200 on HN1 and HN10, 27-30 Nov 2026, each took over 5 s)

# ---- event games the rankings server is waiting for (see relay `urgent`): handed out before anything else
URGENT_GAME_SECONDS = 300        # such a match not held yet is handed out again this often (it may not have ended)
URGENT_LIST_SECONDS = 600        # and each of its players' lists is read from the top again this often
URGENT_KEEP_SECONDS = 3600       # the rankings server sends its list every minute; one it stops sending lapses
MAX_URGENT = 1000                # matches in one list
MAX_URGENT_PLAYERS = 18          # players named for one match

PLATFORM_RE = re.compile(r"[A-Z0-9_]{2,12}")
PUUID_RE = re.compile(r"[0-9A-Za-z_-]{20,100}")

SCHEMA = """
-- Sign-ups of the last day, for the daily limits. The address is stored only as a hash.
CREATE TABLE IF NOT EXISTS signups(at INTEGER NOT NULL, address TEXT NOT NULL);
-- When each install last got in touch, what it said it was doing (collecting, paused, ...) and, when it is not
-- collecting, why, as a short fixed code (paused in the post-game screen, the client's folder hidden, ...).
CREATE TABLE IF NOT EXISTS contributor_seen(
    contributor_id INTEGER PRIMARY KEY, seen_at INTEGER NOT NULL, state TEXT NOT NULL, version TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '');
-- Each install's changes of what it said it was doing (state, detail, version), from when they were first kept: where
-- new installs get stuck (see note_seen; at most HISTORY_PER_INSTALL an install, for HISTORY_DAYS).
CREATE TABLE IF NOT EXISTS contributor_history(
    contributor_id INTEGER NOT NULL, at INTEGER NOT NULL, state TEXT NOT NULL, detail TEXT NOT NULL,
    version TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS contributor_history_by_install ON contributor_history(contributor_id, at);
CREATE INDEX IF NOT EXISTS contributor_history_by_time ON contributor_history(at);
-- What installs say about their own pace, every few minutes while they collect (see note_pace).
CREATE TABLE IF NOT EXISTS contributor_pace(
    contributor_id INTEGER NOT NULL, at INTEGER NOT NULL, version TEXT NOT NULL, report TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS contributor_pace_by_time ON contributor_pace(at);
CREATE TABLE IF NOT EXISTS contributors(
    id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, key_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL, disabled INTEGER NOT NULL DEFAULT 0,
    platform TEXT NOT NULL DEFAULT '');         -- the server it last asked for work on
-- Every match held. The first copy received is the one kept.
CREATE TABLE IF NOT EXISTS games(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL, created_ms INTEGER NOT NULL,
    received_at INTEGER NOT NULL, contributor_id INTEGER NOT NULL, payload BLOB NOT NULL,
    PRIMARY KEY(platform, game_id));
CREATE INDEX IF NOT EXISTS games_by_contributor ON games(contributor_id, received_at);
-- Matches seen in somebody's match list but not held yet.
CREATE TABLE IF NOT EXISTS wanted(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL,
    leased_until INTEGER NOT NULL DEFAULT 0,   -- a collector is fetching it until then
    tries INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(platform, game_id));
-- Matches nobody could fetch after GAME_TRIES tries. Kept apart so they are not asked for again.
CREATE TABLE IF NOT EXISTS given_up(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL, PRIMARY KEY(platform, game_id));
-- Every player seen in a held match, and when their match list was last read.
CREATE TABLE IF NOT EXISTS players(
    platform TEXT NOT NULL, puuid TEXT NOT NULL,
    games INTEGER NOT NULL DEFAULT 0,          -- held matches this player is in
    read_to INTEGER NOT NULL DEFAULT 0,        -- their list has been read up to this time (ms): only newer matches are asked for
    checked_at INTEGER NOT NULL DEFAULT 0,     -- when their list was last read (0 = never)
    due_at INTEGER NOT NULL,                   -- when to read it again (never read: from when on it may be read)
    fails INTEGER NOT NULL DEFAULT 0,          -- reads that failed in a row
    leased_until INTEGER NOT NULL DEFAULT 0,   -- a collector is reading this list until then ...
    job TEXT,                                  -- ... and its report must carry this token
    job_kind INTEGER NOT NULL DEFAULT 0,       -- This column and the five below are no longer used (they were for reading
    walk_newest INTEGER NOT NULL DEFAULT 0,    -- a list page by page, which never got past the first 20). They stay so that
    walk_new INTEGER NOT NULL DEFAULT 0,       -- a database made by an earlier version still fits, and the earlier version
    resume INTEGER,                            -- can still run on this one.
    resume_floor INTEGER NOT NULL DEFAULT 0,
    older_due INTEGER NOT NULL DEFAULT 0,
    back INTEGER NOT NULL DEFAULT 0,           -- 1: the list has been seen back to the season's start; 2: as far back as
                                               -- it goes, or as one request goes (see take_report); 0: not read in one
                                               -- request yet. (3, to be read further back, was until 27 Nov 2026: no
                                               -- client lists more than LIST_CAP, so there is no further back.)
    depth INTEGER NOT NULL DEFAULT 0,          -- the most matches one request has listed of it (0: only ever a page of 20)
    pace INTEGER NOT NULL DEFAULT 0,           -- seconds between two matches in the list, all modes, at its last read (0: unknown)
    want INTEGER NOT NULL DEFAULT 0,           -- no longer used (it was for back 3)
    reader INTEGER NOT NULL DEFAULT 0,         -- the install whose League client read the list last (it may keep a copy) ...
    reader_at INTEGER NOT NULL DEFAULT 0,      -- ... and when
    hot_at INTEGER NOT NULL DEFAULT 0,         -- when the latest match played in the last HOT_SECONDS that showed this
                                               -- player was played (s; 0: none since the list's last read, see games)
    -- (the columns deep ... deep_fails, for the deeper windows, are made in add_columns)
    PRIMARY KEY(platform, puuid));
-- The orders lists are handed out in (see `work`): lists read before, by when they are due again; and players
-- never read, by the held matches they are in. (The others, for lists not read in one request yet and for what has
-- been learned of their pace, are made in add_columns.) The three indexes dropped here are no longer used.
DROP INDEX IF EXISTS players_due;
DROP INDEX IF EXISTS players_older_part;
DROP INDEX IF EXISTS players_unread;
CREATE INDEX IF NOT EXISTS players_again ON players(platform, due_at) WHERE checked_at > 0;
CREATE INDEX IF NOT EXISTS players_never ON players(platform, games) WHERE checked_at = 0;
-- What the list reads of each day (UTC) found, per server.
CREATE TABLE IF NOT EXISTS read_days(
    platform TEXT NOT NULL, day TEXT NOT NULL,
    pages INTEGER NOT NULL DEFAULT 0,          -- lists handed out to be read ...
    places INTEGER NOT NULL DEFAULT 0,         -- ... and how many places were asked for in them
    lists INTEGER NOT NULL DEFAULT 0,          -- reads reported back ...
    failed INTEGER NOT NULL DEFAULT 0,         -- ... of which failed,
    saved INTEGER NOT NULL DEFAULT 0,          -- ... of which the client answered from a saved copy (nothing new in those),
    listed INTEGER NOT NULL DEFAULT 0,         -- ... and how many matches (all modes) the others listed, where the collector says
    back INTEGER NOT NULL DEFAULT 0,           -- lists that reached back to the season's start, or their end, with these reads
    seen INTEGER NOT NULL DEFAULT 0,           -- Arena matches the reads showed that were new to their list ...
    held INTEGER NOT NULL DEFAULT 0,           -- ... of which were held already ...
    new INTEGER NOT NULL DEFAULT 0,            -- ... and of which no list had shown before
    hot INTEGER NOT NULL DEFAULT 0,            -- hot lists handed out (see work) ...
    hot_new INTEGER NOT NULL DEFAULT 0,        -- ... and the matches no list had shown before that their reads showed
    PRIMARY KEY(platform, day));
-- The reads by collectors that ask for a list in one request, by how many places they asked for: this is where to
-- see whether a server's clients give what is asked for.
CREATE TABLE IF NOT EXISTS size_days(
    day TEXT NOT NULL, platform TEXT NOT NULL, asked INTEGER NOT NULL,
    handed INTEGER NOT NULL DEFAULT 0,         -- lists handed out to be read with this many places
    failed INTEGER NOT NULL DEFAULT 0,         -- reads reported back as failed,
    saved INTEGER NOT NULL DEFAULT 0,          -- as answered from the client's saved copy (so nothing new in them),
    fresh INTEGER NOT NULL DEFAULT 0,          -- and as fetched afresh. Of those fetched afresh:
    new INTEGER NOT NULL DEFAULT 0,            --   the matches they showed that no list had shown before
    short INTEGER NOT NULL DEFAULT 0,          --   how many listed fewer matches than asked for
    listed INTEGER NOT NULL DEFAULT 0,         --   the matches they listed, added up (all modes)
    reached INTEGER NOT NULL DEFAULT 0,        --   how many reached back to the season's start
    days_back INTEGER NOT NULL DEFAULT 0,      --   how many days back their oldest match was, added up
    took_1 INTEGER NOT NULL DEFAULT 0, took_2 INTEGER NOT NULL DEFAULT 0, took_5 INTEGER NOT NULL DEFAULT 0,
    took_10 INTEGER NOT NULL DEFAULT 0, took_20 INTEGER NOT NULL DEFAULT 0, took_40 INTEGER NOT NULL DEFAULT 0,
    took_80 INTEGER NOT NULL DEFAULT 0,        --   how many the client answered in up to 1, 2, 5 ... seconds,
    took_more INTEGER NOT NULL DEFAULT 0,      --   or longer,
    took_ms INTEGER NOT NULL DEFAULT 0,        --   and how long it took for them all (ms)
    PRIMARY KEY(day, platform, asked));
-- The same reads' matches that were played SETTLED_SECONDS or longer before the read, by the day they were played:
-- how many turned up and how many of those were held already. That share says how complete a day played is
-- (it leans high: the lists read belong to players found through held matches).
CREATE TABLE IF NOT EXISTS seen_days(
    day TEXT NOT NULL, platform TEXT NOT NULL, played TEXT NOT NULL,     -- day: when the lists were read
    seen INTEGER NOT NULL DEFAULT 0, held INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(day, platform, played));
-- The deeper windows of each day (UTC), per server and place the window began at (see take_window).
CREATE TABLE IF NOT EXISTS deep_days(
    day TEXT NOT NULL, platform TEXT NOT NULL, begin INTEGER NOT NULL,
    handed INTEGER NOT NULL DEFAULT 0,         -- windows handed out to be read
    failed INTEGER NOT NULL DEFAULT 0,         -- reads reported back as failed,
    copied INTEGER NOT NULL DEFAULT 0,         -- as the client's copy of other places (from an earlier request, at once),
    ignored INTEGER NOT NULL DEFAULT 0,        -- as other places fetched afresh, or the places asked for but no further back
                                               -- than the read before (the client did not start where it was asked to);
    same_first INTEGER NOT NULL DEFAULT 0,     -- (of those two, how many the client said were other places that began at
                                               -- the place asked for: only their last place differed)
    fresh INTEGER NOT NULL DEFAULT 0,          -- and as the places asked for, further back. Of those:
    new INTEGER NOT NULL DEFAULT 0,            --   the Arena matches they showed that no list had shown before
    short INTEGER NOT NULL DEFAULT 0,          --   how many listed fewer than asked for (the list's end)
    listed INTEGER NOT NULL DEFAULT 0,         --   the matches they listed, added up (all modes)
    reached INTEGER NOT NULL DEFAULT 0,        --   how many reached back to the season's start
    days_back INTEGER NOT NULL DEFAULT 0,      --   how many days back their oldest match was, added up
    took_ms INTEGER NOT NULL DEFAULT 0,        --   and how long the client took for them all (ms)
    PRIMARY KEY(day, platform, begin));
-- Which installs' League clients hold a copy of which player's list (they read it, or answered from a copy, in the
-- last COPY_SECONDS): a deeper window is never handed to one of them (it would get that copy back).
CREATE TABLE IF NOT EXISTS copies(
    platform TEXT NOT NULL, puuid TEXT NOT NULL, contributor_id INTEGER NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY(platform, puuid, contributor_id));
CREATE INDEX IF NOT EXISTS copies_by_time ON copies(at);
-- What the read behind each row of `copies` was. (A table of its own: the version before writes `copies` without naming
-- its columns, so it could not run with one more there.) A row counts only while copy_at is its copies row's `at`: the
-- version before moves that on without this one.
CREATE TABLE IF NOT EXISTS copy_reads(
    platform TEXT NOT NULL, puuid TEXT NOT NULL, contributor_id INTEGER NOT NULL, copy_at INTEGER NOT NULL,
    at INTEGER NOT NULL,                       -- when the report of the read arrived ...
    job TEXT,                                  -- ... and its token (the same report may arrive again)
    begin INTEGER NOT NULL,                    -- the first place it asked for
    saved INTEGER NOT NULL,                    -- 1: the client answered from its copy, so that is older than `at`
    following INTEGER NOT NULL,                -- fetched afresh, and all it asked for: the place after it, and when its
    oldest INTEGER NOT NULL,                   -- oldest match was played (ms). 0 otherwise.
    PRIMARY KEY(platform, puuid, contributor_id)) WITHOUT ROWID;       -- (one page less to write for each report)
CREATE INDEX IF NOT EXISTS copy_reads_by_time ON copy_reads(at, contributor_id);
-- Each time an install read a list that it had read in the last COPY_SECONDS, for KEEP_REPEAT_DAYS (see note_read):
-- nothing about whose list it was. The reads of the trial are in repeat_trial instead.
CREATE TABLE IF NOT EXISTS repeats(
    at INTEGER NOT NULL, platform TEXT NOT NULL, contributor_id INTEGER NOT NULL,
    gap INTEGER NOT NULL,                      -- seconds between the two reports
    earlier INTEGER,                           -- the first place the earlier read asked for (NULL: not known) ...
    earlier_saved INTEGER,                     -- ... and 1 when the client answered that one from its copy
    begin INTEGER NOT NULL,                    -- the first place this one asked for
    first INTEGER, last INTEGER,               -- the places the client said it gave (NULL: it did not say)
    cached INTEGER NOT NULL,                   -- 1: the collector says those are other places than the ones asked for
    took_ms INTEGER, listed INTEGER,           -- how long the client took and the matches it listed (NULL: not said)
    failed INTEGER NOT NULL,
    new INTEGER NOT NULL,                      -- the Arena matches it showed that no list had shown before
    restarted INTEGER NOT NULL,                -- 1: the install said something in between that may mean a restart
    outcome TEXT NOT NULL);                    -- fresh, copy or other (see answer_kind)
CREATE INDEX IF NOT EXISTS repeats_by_time ON repeats(at);
-- The reads of the trial (see trial_read): kept after it ends, at most TRIAL_HANDED for each wait.
CREATE TABLE IF NOT EXISTS repeat_trial(
    list TEXT PRIMARY KEY,                     -- a hash of the server and the player: each list is tried once
    job TEXT NOT NULL,                         -- the token its report must carry
    platform TEXT NOT NULL, contributor_id INTEGER NOT NULL,
    wait INTEGER NOT NULL,                     -- minutes (see TRIAL_WAITS)
    earlier INTEGER NOT NULL, earlier_at INTEGER NOT NULL,   -- the install's earlier read: its first place, its report
    older_than INTEGER NOT NULL,               -- when the oldest match of the earlier read was played (ms)
    begin INTEGER NOT NULL, handed_at INTEGER NOT NULL,      -- this read
    answered_at INTEGER, outcome TEXT,         -- its answer (NULL: none yet): fresh, copy or other (see trial_kind)
    first INTEGER, last INTEGER, cached INTEGER, took_ms INTEGER, listed INTEGER, failed INTEGER, new INTEGER,
    restarted INTEGER,                         -- (as in repeats)
    instead TEXT NOT NULL DEFAULT '');         -- the list whose window it took the place of, as a hash too (see kept_out)
                                               -- (add_columns adds it where 767a027 made the table; that one can run on)
CREATE INDEX IF NOT EXISTS games_by_time ON games(created_ms);
CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY, value TEXT NOT NULL);
-- Collectors' tests of the game's own match-history server (0.3.14 on, fast mode only; see `direct`), as they sent them.
CREATE TABLE IF NOT EXISTS direct_tests(
    contributor_id INTEGER NOT NULL, at INTEGER NOT NULL, version TEXT NOT NULL, platform TEXT NOT NULL,
    report TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS direct_tests_by_install ON direct_tests(contributor_id, at);
-- Players to look up the way the League client's search does (0.4.2 on; see `lookup`): handed to one install with its
-- work, and what its client answered kept as it was sent.
CREATE TABLE IF NOT EXISTS lookups(
    id INTEGER PRIMARY KEY AUTOINCREMENT, contributor_id INTEGER NOT NULL, asked_at INTEGER NOT NULL,
    platform TEXT NOT NULL, riot_id TEXT NOT NULL, puuid TEXT NOT NULL DEFAULT '', handed_at INTEGER NOT NULL DEFAULT 0,
    answered_at INTEGER NOT NULL DEFAULT 0, report TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS games_by_arrival ON games(received_at, platform, contributor_id);
-- Matches not passed on to the rankings server yet, in the order they arrived. A trigger on games fills it
-- (see add_outbox), so every match is queued whatever version of this program received it. seq is never reused.
CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT, platform TEXT NOT NULL, game_id INTEGER NOT NULL);
-- Matches the rankings server confirmed it holds. After KEEP_SHIPPED_DAYS their record here is emptied; the row
-- in games stays, so the match is still known and never asked for again.
CREATE TABLE IF NOT EXISTS shipped(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL, shipped_at INTEGER NOT NULL, PRIMARY KEY(platform, game_id));
CREATE INDEX IF NOT EXISTS shipped_by_time ON shipped(shipped_at);
-- ArenaSweats Events games the rankings server is waiting for, and their players. Only the rankings server's relay
-- key sets them (relay `urgent`, which replaces the whole list); collectors cannot.
CREATE TABLE IF NOT EXISTS urgent_games(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL,
    until INTEGER NOT NULL,                    -- asked for until then, unless the rankings server asks again
    handed_at INTEGER NOT NULL DEFAULT 0,      -- last handed out to a collector
    PRIMARY KEY(platform, game_id));
CREATE TABLE IF NOT EXISTS urgent_players(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL, puuid TEXT NOT NULL,
    handed_at INTEGER NOT NULL DEFAULT 0,      -- their list was last handed out to be read from the top
    PRIMARY KEY(platform, game_id, puuid));
-- Messages between helpers and ArenaSweats: a helper's message (from_us 0, with the collector's log when they attached
-- it), a reply to one install (from_us 1), or an announcement to every install (from_us 1, contributor_id NULL). One
-- sequence of ids for all of them, never reused, so the newest from us is one number (/v1/me newest_from_us).
CREATE TABLE IF NOT EXISTS messages(
    id INTEGER PRIMARY KEY AUTOINCREMENT, contributor_id INTEGER, at INTEGER NOT NULL, from_us INTEGER NOT NULL,
    text TEXT NOT NULL, log TEXT);
CREATE INDEX IF NOT EXISTS messages_by_install ON messages(contributor_id, id);
-- The held matches of another queue than Arena's (ARENA_QUEUE): Arena Bravery's (1740), or none named. Filled as they
-- arrive (see `games`); `ingest.py queues` adds those received before this table was. Arena's shares of games were
-- measured when no other queue was collected, so these do not count as held (see held_since); they still show where the
-- match ids stood (see season_held), as on the website.
CREATE TABLE IF NOT EXISTS other_queues(
    platform TEXT NOT NULL, game_id INTEGER NOT NULL, queue INTEGER, PRIMARY KEY(platform, game_id)) WITHOUT ROWID;
"""


def db_path():
    return os.environ.get("INGEST_DB") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "ingest.db")


prepared = set()     # database files this process has already set up


def connect():
    path = os.path.abspath(db_path())
    db = sqlite3.connect(path, timeout=10) if path in prepared else None
    if db is None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        db = sqlite3.connect(path, timeout=10)
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
        add_seen_detail(db)
        add_columns(db)
        add_outbox(db)
        add_history(db)
        add_contributor_days(db)
        prepared.add(path)
    db.execute("PRAGMA synchronous=NORMAL")
    return db


def connect_read_only():
    """The database for a command that only looks: nothing in it is changed, and it is not brought up to date either."""
    return sqlite3.connect(pathlib.Path(os.path.abspath(db_path())).as_uri() + "?mode=ro", uri=True, timeout=10)


def add_contributor_days(db):
    """Count each install's matches by the day (UTC) they arrived, for /v1/me: the ones held already (once), and from
    now on each new one, by a trigger on games, so every match is counted whatever version of this program received
    it. Done in one transaction with the trigger, like add_outbox. (From the index on games alone: no record is read.)"""
    db.execute("BEGIN IMMEDIATE")
    with db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = 'games_to_contributor_days'").fetchone():
            return
        db.execute("CREATE TABLE IF NOT EXISTS contributor_days(contributor_id INTEGER NOT NULL, day TEXT NOT NULL, "
                   "matches INTEGER NOT NULL, PRIMARY KEY(contributor_id, day))")
        db.execute("INSERT INTO contributor_days SELECT contributor_id, date(received_at, 'unixepoch'), COUNT(*) "
                   "FROM games INDEXED BY games_by_contributor GROUP BY 1, 2")
        db.execute("CREATE TRIGGER games_to_contributor_days AFTER INSERT ON games BEGIN "
                   "INSERT INTO contributor_days VALUES(NEW.contributor_id, date(NEW.received_at, 'unixepoch'), 1) "
                   "ON CONFLICT(contributor_id, day) DO UPDATE SET matches = matches + 1; END")


def add_history(db):
    """Start an empty contributor_history (a database made before it existed) from what each install said last, at
    the time it was last seen."""
    db.execute("BEGIN IMMEDIATE")
    with db:
        if db.execute("SELECT 1 FROM contributor_history LIMIT 1").fetchone() is None:
            db.execute("INSERT INTO contributor_history(contributor_id, at, state, detail, version) "
                       "SELECT contributor_id, seen_at, state, detail, version FROM contributor_seen")


def add_seen_detail(db):
    """The `detail` column of contributor_seen, in a database made before it existed. Two workers starting at
    once may both try; the second finds the column there."""
    if "detail" in {row[1] for row in db.execute("PRAGMA table_info(contributor_seen)")}:
        return
    try:
        db.execute("ALTER TABLE contributor_seen ADD COLUMN detail TEXT NOT NULL DEFAULT ''")
    except sqlite3.OperationalError as error:
        if "duplicate column" not in str(error):
            raise


def add_columns(db):
    """Give a database made by an earlier version the columns this one keeps about a player, then the indexes on them.
    (Adding a column does not rewrite the table; each new index takes a pass over it, once: about a second in all for
    370,000 players.)"""
    db.execute("BEGIN IMMEDIATE")       # so two workers starting together do not both add them
    with db:
        have = {row[1] for row in db.execute("PRAGMA table_info(players)")}
        for name in ("back", "depth", "pace", "want", "reader", "reader_at", "hot_at") + DEEP_COLUMNS:
            if name not in have:
                db.execute("ALTER TABLE players ADD COLUMN %s INTEGER NOT NULL DEFAULT 0" % name)
        if "want" not in have:
            # Until then a read that went as far as it was asked to and no further was left at that (2). The ones
            # asked for less than collectors may ask for are read again in one request.
            read_again(db, depth_below=block_limit(db))
        days = {row[1] for row in db.execute("PRAGMA table_info(read_days)")}
        for name in ("hot", "hot_new"):
            if name not in days:
                db.execute("ALTER TABLE read_days ADD COLUMN %s INTEGER NOT NULL DEFAULT 0" % name)
        if "took_ms" not in {row[1] for row in db.execute("PRAGMA table_info(size_days)")}:
            db.execute("ALTER TABLE size_days ADD COLUMN took_ms INTEGER NOT NULL DEFAULT 0")
        if "instead" not in {row[1] for row in db.execute("PRAGMA table_info(repeat_trial)")}:
            db.execute("ALTER TABLE repeat_trial ADD COLUMN instead TEXT NOT NULL DEFAULT ''")
        if "platform" not in {row[1] for row in db.execute("PRAGMA table_info(contributors)")}:
            db.execute("ALTER TABLE contributors ADD COLUMN platform TEXT NOT NULL DEFAULT ''")
        db.execute("CREATE INDEX IF NOT EXISTS players_back ON players(platform, games) WHERE back = 0")
        db.execute("CREATE INDEX IF NOT EXISTS players_top ON players(platform, due_at) WHERE back IN (1, 2)")
        # (kept so that the version of 26 Nov can still run on this file; nothing here uses it now)
        db.execute("CREATE INDEX IF NOT EXISTS players_deeper ON players(platform, want) WHERE back = 3")
        db.execute("CREATE INDEX IF NOT EXISTS players_paced ON players(platform, games, pace) WHERE pace > 0")
        db.execute("CREATE INDEX IF NOT EXISTS players_hot ON players(platform, hot_at) WHERE hot_at > 0")
        # Lists the version of 26 Nov left to be read further back (3): there is no further back than LIST_CAP. The
        # ones a request listed fewer of than that are read again in one request (by another install), the rest are
        # as far back as one request goes. (Found through their own index: no pass over every player.)
        db.execute("UPDATE players INDEXED BY players_deeper SET back = CASE WHEN depth < ? THEN 0 ELSE 2 END "
                   "WHERE back = 3", (LIST_CAP,))
        db.execute("CREATE INDEX IF NOT EXISTS players_deep ON players(platform, deep_key, deep_pace, games, deep) "
                   "WHERE deep > 0")
        if "deep" not in have:
            # Lists read in one request as far as it went (2) whose read listed all a client gives: their next window
            # starts where that read ended. When its oldest match was played is not kept, so it is judged from the
            # list's pace, after the season's start (deep_to stays 0: not known). (Found through their own index: no
            # pass over every player.)
            season = get_policy(db)["season_start"]
            start = [(depth, pace, deep_key(max(season, (checked_at - pace * depth) * 1000), pace, games), rowid)
                     for rowid, checked_at, pace, depth, games in db.execute(
                         "SELECT rowid, checked_at, pace, depth, games FROM players INDEXED BY players_top "
                         "WHERE back IN (1, 2) AND back = 2 AND depth >= ? AND pace > 0", (LIST_CAP,))]
            db.executemany("UPDATE players SET deep = ?, deep_pace = ?, deep_key = ? WHERE rowid = ?", start)


DEEP_COLUMNS = ("deep", "deep_to", "deep_pace", "deep_key", "deep_due", "deep_fails")
# deep: the place the list's next deeper window starts at (0: none to read); deep_to: when the oldest match seen in the
# list so far was played (ms; 0: not known); deep_pace: seconds between two matches (all modes) in the deepest part read;
# deep_key: what the next window is judged by (see deep_key); deep_due: from when on it may be handed out; deep_fails:
# its reads that failed, or did not give the places asked for, in a row.


def deep_key(deep_to, pace, games):
    """What a deeper window is judged by (see worths): the day its places end at (that of the oldest match seen so far,
    `deep_to` ms), how many matches a day the list holds there (from `pace`, seconds between two: 1, 2-3, 4-7, ...) and
    the band of held matches its player is in (see band). One number, so windows alike are found in one look-up."""
    rate = max(1, int(86400 / max(pace, 1)))
    return max(0, deep_to // 86400000) * 256 + min(15, rate.bit_length()) * 16 + band(games)


def read_again(db, depth_below):
    """Lists read in one request as far as it went (2) that it listed fewer than `depth_below` matches of are to be
    read in one request again (0), by another install (see back_fill): with more allowed now, that goes further back.
    (Some of them are that short because the list ends there: a read for nothing each.) Returns how many."""
    return db.execute("UPDATE players SET back = 0 WHERE back = 2 AND depth < ?", (depth_below,)).rowcount


def add_outbox(db):
    """Queue every match for the rankings server: the ones held already (once), and from now on each new one.

    Done in one transaction with the trigger, so no match is queued twice or missed, even while an older
    version of this program is still receiving uploads.
    """
    db.execute("BEGIN IMMEDIATE")
    with db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = 'games_to_outbox'").fetchone():
            return
        db.execute("INSERT INTO outbox(platform, game_id) SELECT platform, game_id FROM games ORDER BY rowid")
        db.execute("CREATE TRIGGER games_to_outbox AFTER INSERT ON games BEGIN "
                   "INSERT INTO outbox(platform, game_id) VALUES(NEW.platform, NEW.game_id); END")


def hash_key(key):
    return hashlib.sha256(key.encode()).hexdigest()


def date_ms(text):
    """'2026-10-06' (UTC midnight) as milliseconds."""
    return calendar.timegm(time.strptime(text, "%Y-%m-%d")) * 1000


def get_policy(db):
    """What collectors are told: whether to collect, the slowest pace we ask for, whether fast mode is allowed,
    its shortest gap (collectors whose user turned it on wait a fifth as long, a tenth since 0.3.9, never under
    fast_delay, nor under their own floor: 0.4 s up to 0.3.8, 0.2 s since) and how many requests it may have on their way at once (never more
    than their own 4), whether fast mode tests the game's match-history server ("direct", 0.3.14 on: see `direct`)
    and reads match lists from it (0.3.15 on: see take_report),
    a short message, the season, and the memory limits for match lists that were changed."""
    values = dict(db.execute("SELECT name, value FROM settings"))
    return {**{name: int(values[name]) for name in MEMORY_LIMITS if name in values},
            "enabled": values.get("enabled", "1") == "1",
            "delay": float(values.get("delay", "2")),
            "fast": values.get("fast", "1") == "1",
            "fast_delay": float(values.get("fast_delay", DEFAULT_FAST_DELAY)),
            "fast_flight": int(values.get("fast_flight", DEFAULT_FAST_FLIGHT)),
            "direct": values.get("direct", "1") == "1",
            "message": values.get("message", ""),
            "season_start": int(values.get("season_start", date_ms(DEFAULT_SEASON_START)))}


def block_limit(db):
    """The most matches of a list a collector is asked for in one request (see `work`). Changed with policy --block,
    and in force from the next request for work; never more than LIST_CAP (a setting made before 27 Nov may say more)."""
    row = db.execute("SELECT value FROM settings WHERE name = 'block'").fetchone()
    return min(int(row[0]), LIST_CAP) if row else DEFAULT_BLOCK


# ---------------------------------------------------------------------------
# Checking the shape of what collectors send
# ---------------------------------------------------------------------------
def is_int(value, low, high):
    return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high


def validate_game(game, now):
    """Return None when the record is acceptable, otherwise the reason it is refused."""
    if not isinstance(game, dict):
        return "not an object"
    if not is_int(game.get("gameId"), 1, 2 ** 53):
        return "bad gameId"
    if not isinstance(game.get("platformId"), str) or not PLATFORM_RE.fullmatch(game["platformId"]):
        return "bad platformId"
    if not CHINA_PLATFORM_RE.fullmatch(game["platformId"]):
        return "not a China server"
    if not isinstance(game.get("gameMode"), str) or game["gameMode"] not in ARENA_MODES:
        return "not an Arena match"
    created = game.get("gameCreation")
    if not is_int(created, 1, 2 ** 53):
        return "bad gameCreation"
    if created > (now + 86400) * 1000:
        return "match is in the future"
    if not is_int(game.get("gameDuration"), 0, 3 * 3600):
        return "bad gameDuration"
    participants, identities = game.get("participants"), game.get("participantIdentities")
    if not isinstance(participants, list) or not isinstance(identities, list):
        return "missing participants"
    if not 2 <= len(participants) <= 32 or len(participants) != len(identities):
        return "bad participant count"
    seats, players, humans = set(), set(), 0
    for identity in identities:
        player = identity.get("player") if isinstance(identity, dict) else None
        if not isinstance(player, dict) or not is_int(identity.get("participantId"), 0, 64):
            return "bad participant identity"
        puuid = player.get("puuid")
        if not isinstance(puuid, str) or not PUUID_RE.fullmatch(puuid):
            return "bad player id"
        seats.add(identity["participantId"])
        if puuid.strip("0-"):           # computer players all share an all-zero id
            players.add(puuid)
            humans += 1
    if len(seats) != len(identities) or len(players) != humans:
        return "repeated participant"
    taken = set()
    for participant in participants:
        if not isinstance(participant, dict) or not is_int(participant.get("participantId"), 0, 64):
            return "bad participant"
        if participant["participantId"] not in seats or participant["participantId"] in taken:
            return "participant without identity"
        taken.add(participant["participantId"])
        if not is_int(participant.get("championId"), 0, 100000) or not isinstance(participant.get("stats"), dict):
            return "bad participant"
        placement = participant["stats"].get("subteamPlacement")
        if placement is not None and not is_int(placement, 0, 32):
            return "bad placement"
    return None


def human_players(game):
    return [i["player"]["puuid"] for i in game["participantIdentities"] if i["player"]["puuid"].strip("0-")]


def teams(game):
    """The human players of a match by team (Arena's playerSubteamId): lists of ids. One whose team is not said is a team
    alone."""
    team = {participant["participantId"]: participant["stats"].get("playerSubteamId") for participant in game["participants"]}
    by = defaultdict(list)
    for identity in game["participantIdentities"]:
        puuid, number = identity["player"]["puuid"], team.get(identity["participantId"])
        if puuid.strip("0-"):
            by[number if is_int(number, 1, 64) else puuid].append(puuid)
    return list(by.values())


def clean_report(report, now):
    """One match-list report from a collector, or None when it is not usable.

    A report says: for the read handed out with this token, these Arena matches were in the part
    of the list I read, the newest match I saw was at this time, and the list goes on from this place
    (0 = I reached the end or the date I was given), or I failed.
    """
    if not isinstance(report, dict):
        return None
    puuid, ids, job = report.get("puuid"), report.get("ids"), report.get("job")
    if not isinstance(puuid, str) or not PUUID_RE.fullmatch(puuid) or not puuid.strip("0-"):
        return None
    if not isinstance(ids, list) or len(ids) > MAX_REPORT_IDS or not all(is_int(i, 1, 2 ** 53) for i in ids):
        return None
    newest, following = report.get("newest"), report.get("next")
    newest = min(newest, now * 1000) if is_int(newest, 0, 2 ** 53) else 0        # never beyond the present
    begin, window = report.get("begin"), report.get("window")
    cleaned = {"puuid": puuid, "ids": sorted(set(ids)), "job": job if isinstance(job, str) else None,
               "newest": newest, "next": following if is_int(following, 0, MAX_INDEX) else 0,
               "failed": report.get("failed") is True, "block": False, "cached": False,
               "begin": begin if is_int(begin, 0, MAX_DEPTH) else 0,
               "window": tuple(window) if isinstance(window, list) and len(window) == 2 and all(
                   is_int(place, -1, 10 ** 6) for place in window) else None, "direct": None}
    # From 0.3.15 on, in fast mode: read from the game's own match-history server (see take_report), with whether the
    # list ended and when the oldest Arena match it listed was played.
    direct = report.get("direct")
    if isinstance(direct, dict):
        oldest = direct.get("oldest")
        cleaned["direct"] = {"end": direct.get("end") is True, "hidden": direct.get("outcome") == "hidden",
                             "oldest": min(oldest, now * 1000) if is_int(oldest, 1, 2 ** 53) else 0}
    # A collector that reads a list as one block also says how many places it asked for, how many matches the client
    # listed (all modes), when the oldest of them was played, and how long the client took to answer. From 0.3.11 on,
    # also whether the client's answer was its copy of other places than the ones asked for ("cached": the places it
    # said it holds, "window", were not those): then what it listed is not those places.
    asked, listed, oldest, took = (report.get(name) for name in ("asked", "listed", "oldest", "took"))
    timed = isinstance(took, (int, float)) and not isinstance(took, bool) and 0 <= took < 3600
    if is_int(asked, 1, MAX_INDEX) and is_int(listed, 0, MAX_INDEX) and timed:
        oldest = min(oldest, now * 1000) if is_int(oldest, 1, 2 ** 53) and listed else 0
        cleaned.update(block=True, asked=asked, listed=listed, oldest=oldest, took=float(took),
                       cached=report.get("cached") is True)
    return cleaned


# ---------------------------------------------------------------------------
# Web application
# ---------------------------------------------------------------------------
app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = MAX_BODY     # larger bodies are refused before being read
recent = defaultdict(deque)                     # contributor id -> times of recent requests
recent_lock = threading.Lock()
seen_written = {}                               # contributor id -> (state, detail, version, when this worker stored it)
SEEN_EVERY = 60                                 # store an unchanged "last seen" at most this often


def note_seen(db, contributor, now):
    """Remember when an install last got in touch, what it said it was doing and why (X-Collector-Detail, a short
    fixed code; collectors after 0.3.7 send it), for health checks; and each change of that in contributor_history."""
    state = request.headers.get("X-Collector-State", "")
    state = state if re.fullmatch(r"[a-z_]{1,32}", state) else "unknown"     # "_fast" at the end: fast mode is on
    detail = request.headers.get("X-Collector-Detail", "")
    detail = detail if re.fullmatch(r"[a-z0-9_.]{0,64}", detail) else "unknown"
    agent = request.headers.get("User-Agent", "")
    version = agent.split("/", 1)[1] if agent.startswith("arenasweats-collector/") else ""
    version = version if re.fullmatch(r"[0-9A-Za-z.+-]{1,20}", version) else ""
    said = (state, detail, version)
    with recent_lock:
        last = seen_written.get(contributor)
        if last and last[:3] == said and now - last[3] < SEEN_EVERY:
            return
        seen_written[contributor] = said + (now,)
    db.execute("BEGIN IMMEDIATE")       # so two workers cannot both take the same change for new
    with db:
        before = db.execute("SELECT state, detail, version FROM contributor_seen WHERE contributor_id = ?",
                            (contributor,)).fetchone()
        db.execute("INSERT OR REPLACE INTO contributor_seen(contributor_id, seen_at, state, version, detail) "
                   "VALUES(?, ?, ?, ?, ?)", (contributor, int(now), state, version, detail))
        if before != said:
            db.execute("INSERT INTO contributor_history VALUES(?, ?, ?, ?, ?)", (contributor, int(now), state, detail, version))
            db.execute("DELETE FROM contributor_history WHERE at < ?", (int(now) - HISTORY_DAYS * 86400,))
            db.execute("DELETE FROM contributor_history WHERE contributor_id = ? AND at < (SELECT at FROM "
                       "contributor_history WHERE contributor_id = ? ORDER BY at DESC LIMIT 1 OFFSET ?)",
                       (contributor, contributor, HISTORY_PER_INSTALL - 1))


def fail(status, message, **headers):
    response = jsonify({"error": message})
    response.status_code = status
    response.headers.update(headers)
    return response


def admin_token():
    """The admin API's token: the file admin-token beside the database, made by hand and readable by its owner only, or ""
    while there is none. Read on each request, so it is made or changed without a restart (and without root, which a
    setting in the service's environment would need)."""
    try:
        with open(os.path.join(os.path.dirname(db_path()), "admin-token"), encoding="utf-8") as file:
            return file.read().strip()
    except FileNotFoundError:
        return ""


def is_admin_request():
    """The request is for the admin API: its path, or the route it matched, is under /admin/."""
    return request.path.startswith("/admin/") or (request.url_rule is not None and
                                                  request.url_rule.rule.startswith("/admin/"))


def admin_refusal():
    """Why this request may not use the admin API, as the response to send, or None when it may. The admin API is for
    the Discord bot on this machine: it is off until there is a token (admin_token, MIN_ADMIN_TOKEN characters or more),
    answers only requests made on this machine (nginx adds X-Real-IP to everything it passes on from the internet),
    and needs that token, compared in constant time. An install's key never opens it."""
    if (request.remote_addr not in ("127.0.0.1", "::1") or "X-Real-IP" in request.headers
            or "X-Forwarded-For" in request.headers):
        return fail(403, "the admin API answers only on this machine")
    token = admin_token()
    if not token:
        return fail(503, "the admin API is off: there is no admin-token file")
    if len(token) < MIN_ADMIN_TOKEN:
        return fail(503, "the admin API is off: its token is shorter than %d characters" % MIN_ADMIN_TOKEN)
    header = request.headers.get("Authorization", "")
    given = header[7:] if header.startswith("Bearer ") else ""
    if not hmac.compare_digest(given.encode(), token.encode()):
        return fail(401, "unknown admin token")
    return None


def admin_only(view):
    """An admin API view. It runs only for a request check_key let through as admin (see admin_refusal)."""
    @functools.wraps(view)
    def guarded(*args, **kwargs):
        if g.get("admin") is not True:
            return fail(403, "admin only")
        return view(*args, **kwargs)
    return guarded


@app.before_request
def check_key():
    """Every request except the health check needs a valid key: an install's, or for the admin API (/admin/...) the
    admin token and nothing else. Runs before any body is read."""
    if request.path in ("/healthz", "/check", "/latest", "/download/" + PROGRAM) or request.path.startswith("/dancers/"):
        return None
    if request.path == "/v1/register":       # a new install asking for its own key
        g.db = connect()
        return None
    if is_admin_request():
        refusal = admin_refusal()
        if refusal:
            return refusal
        g.db, g.admin = connect(), True
        return None
    header = request.headers.get("Authorization", "")
    key = header[7:] if header.startswith("Bearer ") else ""
    g.db = connect()
    row = g.db.execute("SELECT id, disabled FROM contributors WHERE key_hash = ?", (hash_key(key),)).fetchone()
    if not key or row is None:
        return fail(401, "unknown key")
    if row[1]:
        return fail(403, "this key has been switched off")
    g.contributor = row[0]
    now = clock()
    with recent_lock:
        times = recent[row[0]]
        while times and times[0] < now - 60:
            times.popleft()
        if len(times) >= REQUESTS_PER_MINUTE:
            return fail(429, "too many requests", **{"Retry-After": "60"})
        times.append(now)
    note_seen(g.db, row[0], now)
    return None


PACE_COUNTS = ("seconds", "requests", "failed", "refused", "paused", "rested", "idle", "expired", "fast", "flight", "most",
               "new",     # (on Windows: the matches in "client" that no list had given since it connected to that client)
               "direct_matches")      # (0.3.16 on) matches fetched from the game's match-history server
PACE_GROUPS = {"match": 3, "calls": 3,    # each: [how many, the middle answer time, a slow one], in ms
               "off": 2,         # (after 0.3.11) [seconds of collecting without match lists, for want of memory; the limits
                                 # that did it: 1 LeagueClient's memory, 2 the PC's, 3 both]
               # From collectors after 0.3.11, on Windows (whole MB; see collector.py, pace_report):
               "memory": 3,      # private memory of [the collector, LeagueClient, its window programs]
               "peak": 2,        # the most of it at a look since the last report: [the collector, LeagueClient]
               "ended": 6,       # [how often a LeagueClient ended since the last report; and as the look before the latest
                                 # ending showed it: the minutes it had run, its private memory, the PC's memory left, the
                                 # matches its lists gave and how many of those were new]
               "cpu": 2,         # processor time since the last report in ms: [the collector, LeagueClient]
               "client": 4,      # [minutes LeagueClient has run; since the collector connected to it: match lists it
                                 # fetched afresh, the matches they listed, the matches it gave in full]
               "pc": 4,          # [RAM in use in %, RAM, the most all programs together may take, the least left of that]
               "nomem": 2,       # times there was no memory to read the list of programs: [for the log, to find the client]
               # From 0.3.15 on: match lists from the game's match-history server (fast mode): [1 when they come from
               # there now, how many were read, hidden, failed, and stopped it for an hour, the pages read; how many
               # read, the middle and a slow time of one in ms]
               "direct": 9}
PACE_LISTS = 8                   # "lists": at most this many rows, one for each size of match list asked for: [the size,
                                 # how many answers, their middle time and a slow one in ms, the matches they listed in
                                 # all, how many more answers came from the client's saved copy]


def clean_pace(text):
    """A collector's numbers about its own pace (collector.py, pace_report) as a dict, or None when they are not
    usable. Only the names above are kept, and only whole numbers."""
    if len(text) > MAX_PACE_BYTES:
        return None
    try:
        sent = json.loads(text)
    except (ValueError, RecursionError):
        return None
    if not isinstance(sent, dict):
        return None
    report = {name: sent[name] for name in PACE_COUNTS if is_int(sent.get(name), 0, 10 ** 9)}
    for name, length in PACE_GROUPS.items():
        numbers = sent.get(name)
        if isinstance(numbers, list) and len(numbers) == length and all(is_int(number, 0, 10 ** 9) for number in numbers):
            report[name] = numbers
    lists = sent.get("lists")
    if (isinstance(lists, list) and len(lists) <= PACE_LISTS and all(
            isinstance(row, list) and len(row) == 6 and all(is_int(number, 0, 10 ** 9) for number in row) for row in lists)):
        report["lists"] = lists
    return report or None


@app.before_request
def note_pace():
    """Keep the numbers a collector sends about its own pace with one request every few minutes
    (X-Collector-Pace), so we can see where its time goes: `ingest.py pace` shows them."""
    text = request.headers.get("X-Collector-Pace")
    report = clean_pace(text) if text and "contributor" in g else None
    if report is None:
        return None
    agent = request.headers.get("User-Agent", "")
    version = agent.split("/", 1)[1] if agent.startswith("arenasweats-collector/") else ""
    version = version if re.fullmatch(r"[0-9A-Za-z.+-]{1,20}", version) else ""
    now = int(clock())
    with g.db:
        g.db.execute("DELETE FROM contributor_pace WHERE at < ?", (now - KEEP_PACE_DAYS * 86400,))
        g.db.execute("INSERT INTO contributor_pace VALUES(?, ?, ?, ?)",
                     (g.contributor, now, version, json.dumps(report, sort_keys=True)))
    return None


@app.teardown_request
def close_db(_error):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def read_body():
    """The request body as parsed JSON. Returns (data, None) or (None, an error response)."""
    raw = request.get_data(cache=False)
    if request.headers.get("Content-Encoding") == "gzip":
        try:
            unpacker = zlib.decompressobj(16 + zlib.MAX_WBITS)
            raw = unpacker.decompress(raw, MAX_RAW)
            if unpacker.unconsumed_tail:
                return None, fail(413, "body is too large after decompression")
        except zlib.error:
            return None, fail(400, "body is not valid gzip")
    if len(raw) > MAX_RAW or raw.count(b"{") + raw.count(b"[") > MAX_PARTS:
        return None, fail(413, "body is too large")
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        return None, fail(400, "body is not valid JSON")
    if not isinstance(data, dict):
        return None, fail(400, "expected a JSON object")
    return data, None


CHECK_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools", "client-check.ps1")
PROGRAM = "ArenaSweatsCollector.exe"


def downloads_dir():
    """Where deploy/fetch_download.sh keeps the newest release (beside this repository's folder)."""
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.environ.get("COLLECTOR_DOWNLOADS") or os.path.join(os.path.dirname(repo), "arenasweats-collector-downloads")


@app.get("/latest")
def latest():
    """The newest collector, for collectors that offer to update themselves at start."""
    try:
        with open(os.path.join(downloads_dir(), "latest.json"), encoding="utf-8") as handle:
            info = json.load(handle)
    except (OSError, ValueError):
        return fail(404, "no release known")
    return jsonify({"version": info.get("version"), "sha256": info.get("sha256"), "size": info.get("size"),
                    "path": "/download/" + PROGRAM})


@app.get("/download/" + PROGRAM)
def download():
    """The newest collector. In production nginx serves this file itself; this is the fallback."""
    path = os.path.join(downloads_dir(), PROGRAM)
    if not os.path.isfile(path):
        return fail(404, "no release known")
    with open(path, "rb") as handle:
        body = handle.read()
    return app.response_class(body, mimetype="application/octet-stream",
                              headers={"Content-Disposition": 'attachment; filename="%s"' % PROGRAM})


DANCER_FILE = re.compile(r"[A-Za-z0-9_]{1,64}\.dancer|manifest\.json")


def dancers_dir():
    """Where the collector's dancers are kept (manifest.json and the files it names), beside the downloads folder. They
    are never in this repository."""
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.environ.get("COLLECTOR_DANCERS") or os.path.join(os.path.dirname(repo), "arenasweats-collector-dancers")


@app.get("/dancers/<name>")
def dancer_file(name):
    """A file for the collector's dancer. No key needed. Only names of that one shape, from that one folder. A dancer
    keeps for a week (the collector asks for it with the start of its SHA-256), the manifest for 5 minutes."""
    path = os.path.join(dancers_dir(), name)
    if not DANCER_FILE.fullmatch(name) or not os.path.isfile(path):
        return fail(404, "no such file")
    with open(path, "rb") as handle:
        body = handle.read()
    if name == "manifest.json":
        return app.response_class(body, mimetype="application/json", headers={"Cache-Control": "max-age=300"})
    return app.response_class(body, mimetype="application/octet-stream",
                              headers={"Cache-Control": "public, max-age=604800"})


@app.get("/check")
def client_check():
    """A read-only PowerShell check a tester runs with one line: irm https://arenasweats.lol/collector/check | iex"""
    with open(CHECK_SCRIPT, "rb") as handle:
        body = handle.read()
    return app.response_class(body, mimetype="text/plain", headers={"Cache-Control": "no-cache"})


@app.get("/healthz")
def healthz():
    return "ok\n"


def client_address():
    """The sender's internet address. nginx on this machine passes it on in X-Real-IP."""
    if request.remote_addr in ("127.0.0.1", "::1"):
        return request.headers.get("X-Real-IP", "")[:64] or request.remote_addr
    return request.remote_addr or ""


def signups_open(db):
    return dict(db.execute("SELECT name, value FROM settings")).get("signups", "1") == "1"


@app.post("/v1/register")
def register():
    """A new install asks for its own upload key. No key is needed for this; it is limited per
    internet address and per day, and can be closed with: policy --signups off."""
    body, error = read_body() if request.content_length else ({}, None)
    if error:
        return error
    db, now = g.db, int(clock())
    # The region its League client named (from 0.4.1, which signs up only once it has found a client on China's servers,
    # whose region is CHINA_REGION; earlier versions do not say, and their work and matches from other servers are
    # refused instead).
    region = body.get("region")
    if region is not None and region != CHINA_REGION:
        return fail(403, CHINA_ONLY % ("%.20s" % region))
    if not signups_open(db):
        return fail(403, "ArenaSweats is not taking new collectors right now")
    address = hashlib.sha256(("signup:" + client_address()).encode()).hexdigest()[:32]
    with db:
        db.execute("DELETE FROM signups WHERE at < ?", (now - 86400,))
        mine = db.execute("SELECT COUNT(*) FROM signups WHERE address = ?", (address,)).fetchone()[0]
        total = db.execute("SELECT COUNT(*) FROM signups").fetchone()[0]
        if mine >= SIGNUPS_PER_ADDRESS or total >= SIGNUPS_PER_DAY:
            return fail(429, "too many new collectors today", **{"Retry-After": "3600"})
        key, name = "as_" + secrets.token_urlsafe(24), "auto-" + secrets.token_hex(4)
        db.execute("INSERT INTO contributors(name, key_hash, created_at) VALUES(?, ?, ?)", (name, hash_key(key), now))
        db.execute("INSERT INTO signups VALUES(?, ?)", (now, address))
    return jsonify({"key": key, "name": name}), 201


@app.get("/v1/policy")
def policy():
    platform = g.db.execute("SELECT platform FROM contributors WHERE id = ?", (g.contributor,)).fetchone()[0]
    rules = get_policy(g.db)
    return jsonify(china_only(rules, platform) if platform and not CHINA_PLATFORM_RE.fullmatch(platform) else rules)


def china_only(rules, platform):
    """The policy for a collector on a server that is not China's (up to 0.4.0 they collected on any server): it is
    switched off, and told why."""
    return {**rules, "enabled": False, "message": CHINA_ONLY % platform}


@app.post("/v1/direct")
def direct():
    """A collector's test of the game's own match-history server (collector.py, Probe; 0.3.14 on, in fast mode, while
    policy --direct is on): what the League client's settings and that server said, as host names, statuses, sizes,
    times, counts and days. Kept as it was sent, for `ingest.py direct`: the latest DIRECT_PER_INSTALL of each install,
    for KEEP_DIRECT_DAYS."""
    body, error = read_body()
    if error:
        return error
    platform = body.get("platform")
    if not isinstance(platform, str) or not PLATFORM_RE.fullmatch(platform):
        return fail(400, "bad platform")
    text = json.dumps(body, sort_keys=True, separators=(",", ":"))
    if len(text) > MAX_DIRECT_BYTES:
        return fail(413, "too large")
    agent = request.headers.get("User-Agent", "")
    version = agent.split("/", 1)[1] if agent.startswith("arenasweats-collector/") else ""
    version = version if re.fullmatch(r"[0-9A-Za-z.+-]{1,20}", version) else ""
    now, db = int(clock()), g.db
    with db:
        db.execute("INSERT INTO direct_tests VALUES(?, ?, ?, ?, ?)", (g.contributor, now, version, platform, text))
        db.execute("DELETE FROM direct_tests WHERE at < ?", (now - KEEP_DIRECT_DAYS * 86400,))
        db.execute("DELETE FROM direct_tests WHERE contributor_id = ? AND rowid NOT IN (SELECT rowid FROM direct_tests "
                   "WHERE contributor_id = ? ORDER BY at DESC, rowid DESC LIMIT ?)",
                   (g.contributor, g.contributor, DIRECT_PER_INSTALL))
    return jsonify({"kept": True})


def first_held(db, platform, game_id):
    """The first held match of a server from this id on: (id, when it was played in ms), or None."""
    return db.execute("SELECT game_id, created_ms FROM games WHERE platform = ? AND game_id >= ? ORDER BY game_id LIMIT 1",
                      (platform, game_id)).fetchone()


def either_side(db, platform, moment, before, after):
    """The two held matches either side of `moment` (ms), as in first_held, between two others: `before`, played before
    it, and `after`, not. Ids go up with time on a server (see played_at), so the range of ids between them is halved
    until no held match is left in it, without reading a record."""
    low, high = before[0], after[0]
    while high - low > 1:
        middle = (low + high) // 2
        found = first_held(db, platform, middle)
        if found[1] < moment:
            before, low = found, found[0]
        else:
            after, high = found, middle
    return before, after


def first_and_last(db, platform, since):
    """A server's first held match played since `since` (ms) and the one with the highest id, or None with none.
    (Each is looked up on its own: for MIN and MAX together, SQLite goes through all of them.)"""
    first = first_held(db, platform, 0)
    last = db.execute("SELECT game_id, created_ms FROM games WHERE platform = ? ORDER BY game_id DESC LIMIT 1",
                      (platform,)).fetchone()
    if first is None or last[1] < since:
        return None
    return first if first[1] >= since else either_side(db, platform, since, first, last)[1], last


def held_since(db, platform, season):
    """Arena matches (ARENA_QUEUE) held of a server that were played since `season` (ms), counted from the indexes alone:
    the matches held, less those of other queues (see other_queues)."""
    ends = first_and_last(db, platform, season)
    if ends is None:
        return 0
    return db.execute("SELECT (SELECT COUNT(*) FROM games WHERE platform = :platform AND game_id >= :first) - "
                      "(SELECT COUNT(*) FROM other_queues WHERE platform = :platform AND game_id >= :first)",
                      {"platform": platform, "first": ends[0][0]}).fetchone()[0]


def queue_of(game):
    """A match record's queue (queueId), or None when it names none."""
    queue = game.get("queueId")
    return queue if is_int(queue, 0, 2 ** 31) else None


def shares_fingerprint():
    """A short fingerprint of the table of shares, worked out as the website does (china_arena_shares.fingerprint)."""
    table = [SHARES_VERSION, PATCH_STARTS, MEASURED_SHARES, ASSUMED_SHARES, NEXT_PATCH, NEW_PATCH_WIDER]
    return hashlib.sha256(json.dumps(table, sort_keys=True).encode()).hexdigest()[:16]


def arena_share(platform, day):
    """Arena's share of the games played on one of China's servers on a day of the table: best, low and high, 0 to 1."""
    best, low, high = MEASURED_SHARES.get(platform, ASSUMED_SHARES)[sum(start <= day for start in PATCH_STARTS) - 1]
    if day >= NEXT_PATCH:
        low, high = low * (1 - NEW_PATCH_WIDER), high * (1 + NEW_PATCH_WIDER)
    return best / 100, low / 100, high / 100


def id_counter(points):
    """The function counter(moment): how far a server's match ids had come at a moment (s), from `points` [(s, id)] in
    time order. As the website works it out (china_season_held.counter_curve): on a straight line between two points;
    before the first and after the last, at the server's own daily growth on weekdays and weekends."""
    times, ids = [at for at, _ in points], [game_id for _, game_id in points]

    def between(moment):
        after = bisect.bisect_right(times, moment)
        if after == len(times):
            return ids[-1]
        share = (moment - times[after - 1]) / (times[after] - times[after - 1])
        return ids[after - 1] + (ids[after] - ids[after - 1]) * share

    def measured(midnight):
        after = bisect.bisect_right(times, midnight)
        return 0 < after < len(times) and times[after] - times[after - 1] <= MAX_DAY_END_GAP

    def weekend(midnight):           # (a UTC day is 08:00 to 08:00 in China, the day people play on)
        return time.gmtime(midnight).tm_wday >= 5

    days = {True: [], False: []}
    for midnight in range(int(times[0]) // 86400 * 86400 + 86400, int(times[-1]) - 86400 + 1, 86400):
        if measured(midnight) and measured(midnight + 86400):
            days[weekend(midnight)].append(between(midnight + 86400) - between(midnight))
    overall = (ids[-1] - ids[0]) / (times[-1] - times[0]) * 86400
    rates = {kind: statistics.median(grown) if grown else overall for kind, grown in days.items()}

    def growth(start, end):
        return sum(rates[weekend(midnight)] * (min(end, midnight + 86400) - max(start, midnight)) / 86400
                   for midnight in range(int(start) // 86400 * 86400, math.ceil(end), 86400))

    def counter(moment):
        if moment < times[0]:
            return ids[0] - growth(moment, times[0])
        if moment > times[-1]:
            return ids[-1] + growth(times[-1], moment)
        return between(moment)
    return counter


def season_held(db, platform, now, season, held):
    """The share (0 to 1) of the Arena matches played on one of China's servers since `season` (ms) that is held:
    {"best", "low", "high", "measured" (False: a rough estimate, as Arena's share of games there is only assumed),
    "provisional" (a new patch is not measured yet)}. None where there is no estimate: outside China, with too few
    matches, or for a season that began before the table of shares. `held`: the matches held (see held_since).

    An estimate, worked out as the website does (ArenaSweats-webapp backend/china_season_held.py: change both). A match
    of any game mode takes the server's next id. So how far the ids went up on a day, times Arena's share of that day's
    games, is the number of Arena matches played. Where the ids were at each midnight is read off the held matches
    either side of it, about 1,500 look-ups in all. The website reads it off the middle match of
    each hour instead, as ids follow the time a match began only roughly. In 127 comparisons on the real matches of
    15-30 Nov 2026 the two differed by at most 0.06 points."""
    if not held or platform not in CHINA_SERVERS or utc_day(season // 1000) < PATCH_STARTS[0]:
        return None
    before, last = first_and_last(db, platform, season - LEAD_IN_MS)
    points = {before, last}
    for midnight in range((before[1] // 86400000 + 1) * 86400000, last[1] + 1, 86400000):
        before, after = either_side(db, platform, midnight, before, last)
        points |= {before, after}
    points = sorted((created / 1000, game_id) for game_id, created in points)
    if points[-1][0] - points[0][0] < MIN_SPAN:
        return None
    counter, played = id_counter(points), [0.0, 0.0, 0.0]
    for day in range(season // 1000, now, 86400):
        growth = counter(min(day + 86400, now)) - counter(day)
        played = [total + growth * share for total, share in zip(played, arena_share(platform, utc_day(day)))]
    if min(played) <= 0:
        return None
    best, high, low = (round(min(1.0, held / matches), 4) for matches in played)     # (a low share of games: more held)
    return {"best": best, "low": low, "high": high, "measured": platform in MEASURED_SHARES,
            "provisional": utc_day(now - 1) >= NEXT_PATCH}


server_numbers = {}     # (database, server or None) -> (when worked out, what server_now gives)


def server_now(db, platform, now, season):
    """A server's matches held of this season and the share of the season held there (see season_held); with no server,
    how many installs sent matches of each server in the last day. Worked out again every ME_CACHE_SECONDS."""
    key = (os.path.abspath(db_path()), platform)
    if key not in server_numbers or now - server_numbers[key][0] >= ME_CACHE_SECONDS:
        if platform is None:
            numbers = dict(db.execute(
                "SELECT platform, COUNT(DISTINCT contributor_id) FROM games INDEXED BY games_by_arrival WHERE "
                "received_at > ? GROUP BY platform", (now - 86400,)))
        else:
            held = held_since(db, platform, season)
            numbers = held, season_held(db, platform, now, season, held)
        server_numbers[key] = (now, numbers)
    return server_numbers[key][1]


@app.get("/v1/me")
def me():
    """What this install has done, for the collector's own window: its matches a day (UTC) for the last ME_DAYS days,
    oldest first, in all and on its best day ever; its server (the last it asked for work on), that server's matches held
    of this season, the best estimate of the share of the season held there (see season_held; null when there is none), and how many
    installs sent matches of it in the last day; and China's servers by how many installs sent matches of each in the
    last day, the fewest first; and the id of the newest message from us it can see (see newest_from_us). Nothing about
    any other install. Cheap enough to be asked once a minute by every install."""
    db, now = g.db, int(clock())
    rules = get_policy(db)
    first = utc_day(now - (ME_DAYS - 1) * 86400)
    days = dict(db.execute("SELECT day, matches FROM contributor_days WHERE contributor_id = ? AND day >= ?",
                           (g.contributor, first)))
    total, best = db.execute("SELECT COALESCE(SUM(matches), 0), COALESCE(MAX(matches), 0) FROM contributor_days "
                             "WHERE contributor_id = ?", (g.contributor,)).fetchone()
    server, created = db.execute("SELECT platform, created_at FROM contributors WHERE id = ?", (g.contributor,)).fetchone()
    server = server or None
    helpers = server_now(db, None, now, rules["season_start"])
    held, estimate = server_now(db, server, now, rules["season_start"]) if server else (0, None)
    return jsonify({
        "days": [{"day": day, "matches": days.get(day, 0)}
                 for day in (utc_day(now - back * 86400) for back in range(ME_DAYS - 1, -1, -1))],
        "total": total, "best_day": best, "server": server,
        "season_start": time.strftime("%Y-%m-%d", time.gmtime(rules["season_start"] / 1000)),
        "server_held": held, "server_held_share_estimate": estimate["best"] if estimate else None,
        "server_helpers": helpers.get(server, 0),
        "servers": sorted(({"server": platform, "helpers": helpers.get(platform, 0)} for platform in CHINA_SERVERS),
                          key=lambda entry: entry["helpers"]),
        "newest_from_us": newest_from_us(db, g.contributor, created)})


# ---------------------------------------------------------------------------
# Messages between helpers and ArenaSweats. A helper writes from the collector's window (POST /v1/messages); the
# Discord bot on this machine relays it to the admin (GET /admin/v1/messages) and sends back the admin's replies and
# announcements (POST /admin/v1/replies, /admin/v1/announcements). The collector sees that there is something new
# in /v1/me (newest_from_us) and reads it with GET /v1/messages.
# ---------------------------------------------------------------------------
def message_text(value, most):
    """`value` with the spaces at either end taken off, when it is text of 1 to `most` characters that can be stored
    (no lone surrogates); otherwise None."""
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= most:
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return value.strip()


def newest_from_us(db, contributor, created):
    """The highest id among the replies to this install and the announcements made since it was created (`created`,
    s): those are the messages from us it can see. 0 with none."""
    return db.execute("SELECT MAX((SELECT COALESCE(MAX(id), 0) FROM messages WHERE contributor_id = ? AND from_us = 1), "
                      "(SELECT COALESCE(MAX(id), 0) FROM messages WHERE contributor_id IS NULL AND at >= ?))",
                      (contributor, created)).fetchone()[0]


@app.post("/v1/messages")
def send_message():
    """A helper's message to ArenaSweats, {"text", "log" (optional: the collector's log, when they ticked "Attach my
    log")}: at most MESSAGES_PER_DAY a day (UTC) from one install. Answers {"id", "at"}."""
    body, error = read_body()
    if error:
        return error
    text, log = message_text(body.get("text"), MAX_MESSAGE_CHARS), body.get("log")
    if text is None:
        return fail(400, "text must be 1 to %d characters" % MAX_MESSAGE_CHARS)
    if isinstance(log, str) and not log.strip():
        log = None                      # an empty log (a new install's may be) is no log
    if log is not None:
        log = message_text(log, MAX_LOG_CHARS)
        if log is None:
            return fail(400, "log must be text of at most %d characters, or left out" % MAX_LOG_CHARS)
    now, db = int(clock()), g.db
    midnight = now - now % 86400
    db.execute("BEGIN IMMEDIATE")       # so two messages at once cannot both pass the day's limit
    with db:
        sent = db.execute("SELECT COUNT(*) FROM messages WHERE contributor_id = ? AND from_us = 0 AND at >= ?",
                          (g.contributor, midnight)).fetchone()[0]
        if sent >= MESSAGES_PER_DAY:
            return fail(429, "at most %d messages a day" % MESSAGES_PER_DAY,
                        **{"Retry-After": str(midnight + 86400 - now)})
        message_id = db.execute("INSERT INTO messages(contributor_id, at, from_us, text, log) VALUES(?, ?, 0, ?, ?)",
                                (g.contributor, now, text, log)).lastrowid
    return jsonify({"id": message_id, "at": now})


@app.get("/v1/messages")
def install_messages():
    """This install's messages and the messages from us it can see (see newest_from_us), oldest first: the newest
    MESSAGES_SHOWN. Each {"id", "at", "from": "you" or "us", "text"}; never a log."""
    db = g.db
    created = db.execute("SELECT created_at FROM contributors WHERE id = ?", (g.contributor,)).fetchone()[0]
    rows = db.execute("SELECT id, at, from_us, text FROM messages WHERE contributor_id = ? OR "
                      "(contributor_id IS NULL AND at >= ?) ORDER BY id DESC LIMIT ?",
                      (g.contributor, created, MESSAGES_SHOWN)).fetchall()
    return jsonify({"messages": [{"id": message_id, "at": at, "from": "us" if from_us else "you", "text": text}
                                 for message_id, at, from_us, text in reversed(rows)]})


@app.get("/admin/v1/messages")
@admin_only
def admin_messages():
    """Helpers' messages with ids above `after` (0 when left out), oldest first, at most ADMIN_BATCH: {"id", "at",
    "install" (the contributor's id), "name", "server" (the server it last asked for work on), "version" and "state"
    (what it said last), "text", "has_log"}. Fields not known are null."""
    after = request.args.get("after", "0")
    if not re.fullmatch(r"[0-9]{1,18}", after):
        return fail(400, "after must be a message id (a whole number)")
    rows = g.db.execute(
        "SELECT m.id, m.at, m.contributor_id, c.name, c.platform, s.version, s.state, m.text, m.log IS NOT NULL "
        "FROM messages m LEFT JOIN contributors c ON c.id = m.contributor_id "
        "LEFT JOIN contributor_seen s ON s.contributor_id = m.contributor_id "
        "WHERE m.from_us = 0 AND m.id > ? ORDER BY m.id LIMIT ?", (int(after), ADMIN_BATCH)).fetchall()
    return jsonify({"messages": [
        {"id": message_id, "at": at, "install": install, "name": name, "server": platform or None,
         "version": version or None, "state": state or None, "text": text, "has_log": bool(has_log)}
        for message_id, at, install, name, platform, version, state, text, has_log in rows]})


@app.get("/admin/v1/messages/<int:message_id>/log")
@admin_only
def admin_message_log(message_id):
    """The log a helper sent with a message, as plain text (UTF-8)."""
    row = g.db.execute("SELECT log FROM messages WHERE id = ? AND from_us = 0", (message_id,)).fetchone()
    if row is None or row[0] is None:
        return fail(404, "no such message, or it has no log")
    return app.response_class(row[0], mimetype="text/plain")


def keep_from_us(install, text):
    """Keep a message from us: to one install, or with `install` None to every install (an announcement). Answers
    {"id", "at"}."""
    now, db = int(clock()), g.db
    with db:
        message_id = db.execute("INSERT INTO messages(contributor_id, at, from_us, text) VALUES(?, ?, 1, ?)",
                                (install, now, text)).lastrowid
    return jsonify({"id": message_id, "at": now})


@app.post("/admin/v1/replies")
@admin_only
def admin_reply():
    """A reply to one install, {"install", "text"}: it shows in that install's collector."""
    body, error = read_body()
    if error:
        return error
    install, text = body.get("install"), message_text(body.get("text"), MAX_REPLY_CHARS)
    if not is_int(install, 1, 2 ** 62):
        return fail(400, "install must be an install's id (a whole number)")
    if text is None:
        return fail(400, "text must be 1 to %d characters" % MAX_REPLY_CHARS)
    if g.db.execute("SELECT 1 FROM contributors WHERE id = ?", (install,)).fetchone() is None:
        return fail(404, "no such install")
    return keep_from_us(install, text)


@app.post("/admin/v1/announcements")
@admin_only
def admin_announce():
    """An announcement, {"text"}: it shows in every collector installed before now, and in none installed later."""
    body, error = read_body()
    if error:
        return error
    text = message_text(body.get("text"), MAX_REPLY_CHARS)
    if text is None:
        return fail(400, "text must be 1 to %d characters" % MAX_REPLY_CHARS)
    return keep_from_us(None, text)


def backlog_full(db):
    """Why uploads must wait, or None. Matches pile up here only while the rankings server is not taking
    them; this keeps that pile (and the disk it shares with the website) bounded. Collectors keep what
    they hold and send it later."""
    first, last = db.execute("SELECT MIN(seq), MAX(seq) FROM outbox").fetchone()
    if first is not None and last - first + 1 > MAX_BACKLOG:
        return "ArenaSweats is catching up; matches are kept and sent later"
    if shutil.disk_usage(os.path.dirname(os.path.abspath(db_path()))).free < MIN_FREE_BYTES:
        return "ArenaSweats is low on space; matches are kept and sent later"
    return None


@app.post("/v1/games")
def games():
    """Receive match records. New ones are kept; their players join the list of players to read."""
    body, error = read_body()
    if error:
        return error
    batch = body.get("games")
    if not isinstance(batch, list):
        return fail(400, "expected {\"games\": [...]}")
    if len(batch) > MAX_GAMES:
        return fail(413, "too many matches in one request")

    now = int(clock())
    accepted = duplicates = skipped = 0
    rejected, ready = [], []
    db = g.db
    rules = get_policy(db)
    busy = backlog_full(db)
    if busy:
        return fail(503, busy, **{"Retry-After": "1800"})
    # Checked and packed before the write lock is taken, so other requests wait only for the inserts.
    for game in batch:
        reason = validate_game(game, now)
        if reason is None:
            try:
                payload = json.dumps(game, separators=(",", ":"), sort_keys=True).encode()
            except (ValueError, RecursionError):
                reason = "record cannot be stored"
            else:
                if len(payload) > MAX_GAME_BYTES:
                    reason = "record is too large"
        if reason:
            game_id = game.get("gameId") if isinstance(game, dict) else None
            rejected.append({"gameId": game_id if is_int(game_id, 0, 2 ** 53) else None, "reason": reason})
            continue
        ready.append((game["platformId"], game["gameId"], game["gameCreation"], human_players(game), teams(game),
                      zlib.compress(payload), queue_of(game)))
    db.execute("BEGIN IMMEDIATE")       # one writer at a time, one transaction for the whole batch
    with db:
        today = db.execute("SELECT COUNT(*) FROM games WHERE contributor_id = ? AND received_at > ?",
                           (g.contributor, now - 86400)).fetchone()[0]
        if today + len(batch) > GAMES_PER_DAY:      # refuse the whole batch, so the collector keeps it and waits
            return fail(429, "daily limit reached", **{"Retry-After": "3600"})
        for platform, game_id, created, players, sides, packed, queue in ready:
            key = (platform, game_id)
            db.execute("DELETE FROM wanted WHERE platform = ? AND game_id = ?", key)
            if created < rules["season_start"]:
                skipped += 1            # from before this season: not kept
                continue
            new = db.execute("INSERT OR IGNORE INTO games VALUES(?, ?, ?, ?, ?, ?)",
                             key + (created, now, g.contributor, packed)).rowcount
            if not new:
                duplicates += 1         # already held: the first copy stays
                continue
            accepted += 1
            if queue != ARENA_QUEUE:
                db.execute("INSERT INTO other_queues VALUES(?, ?, ?)", key + (queue,))
            # Everyone in the match becomes a player whose list is worth reading. Of the players not read
            # yet, the ones in the most held matches are read first (see `work`).
            db.executemany("""
                INSERT INTO players(platform, puuid, games, due_at) VALUES(?, ?, 1, ?)
                ON CONFLICT(platform, puuid) DO UPDATE SET games = games + 1""",
                           [(platform, puuid, now) for puuid in players])
            if created > (now - HOT_SECONDS) * 1000:
                # Played lately: its players are likely to have played more since, which would otherwise be found only
                # when their lists are due again. The lists read before that are read from the top for what is new go
                # first (see work), unless one was read in the last HOT_GAP. (A list not read in one request yet is
                # left to back_fill: that read is all one request gives, the season back.)
                follow = session(platform)
                if not follow.window:
                    db.executemany("UPDATE players SET hot_at = MAX(hot_at, ?) WHERE platform = ? AND puuid = ? "
                                   "AND back IN (1, 2) AND checked_at > 0 AND checked_at < ?",
                                   [(created // 1000, platform, puuid, now - HOT_GAP) for puuid in players])
                    continue
                # A server that follows sessions (see Session): one list of each team, the same one each time (the
                # lowest player id of the team's lists read in one request), and for a match started within the window
                # however lately it was read: work holds it back until its follow-up is due.
                lately = created > (now - follow.window) * 1000
                for side in sides:
                    db.execute("UPDATE players SET hot_at = MAX(hot_at, ?) WHERE platform = ? AND puuid = (SELECT puuid "
                               "FROM players WHERE platform = ? AND puuid IN (%s) AND back IN (1, 2) AND checked_at > 0 "
                               "AND checked_at < ? ORDER BY puuid LIMIT 1)" % ", ".join("?" * len(side)),
                               (created // 1000, platform, platform, *side, now + 1 if lately else now - HOT_GAP))
    other = next((game["platformId"] for game in batch if isinstance(game, dict) and isinstance(game.get("platformId"), str)
                  and PLATFORM_RE.fullmatch(game["platformId"]) and not CHINA_PLATFORM_RE.fullmatch(game["platformId"])),
                 None)
    return jsonify({"accepted": accepted, "duplicates": duplicates, "skipped": skipped, "rejected": rejected,
                    "policy": china_only(rules, other) if other else rules})


@app.post("/v1/work")
def work():
    """Take a collector's match-list reports, and give it the next match lists to read and matches to fetch."""
    body, error = read_body()
    if error:
        return error
    platform, reports = body.get("platform"), body.get("reports", [])
    if not isinstance(platform, str) or not PLATFORM_RE.fullmatch(platform):
        return fail(400, "bad platform")
    if not isinstance(reports, list) or len(reports) > MAX_REPORTS:
        return fail(400, "bad reports")
    if not CHINA_PLATFORM_RE.fullmatch(platform):
        # Nothing is handed out or kept, and the collector is switched off. Its server is noted, so /v1/policy says the
        # same. (Up to 0.4.0 collectors worked on any server; later ones never ask from one that is not China's.)
        with g.db:
            g.db.execute("UPDATE contributors SET platform = ? WHERE id = ? AND platform != ?",
                         (platform, g.contributor, platform))
        return jsonify({"games": [], "players": [], "wait": 600, "lease": LEASE_SECONDS,
                        "policy": china_only(get_policy(g.db), platform)})

    now = int(clock())
    db = g.db
    rules = get_policy(db)
    season = rules["season_start"]
    # A collector that is stopping, or any collector while collection is switched off, is handed nothing.
    more = body.get("more") is not False and rules["enabled"]
    # How many matches of a list this collector is asked for in one request: what it says it can ask its client for
    # ("block"), but no more than the policy allows. None: a collector up to 0.3.7, which reads one page of 20.
    # And how many lists it has room for now.
    block, lists = body.get("block"), body.get("lists")
    block = min(block, block_limit(db)) if is_int(block, PAGE, 10 ** 6) else None
    lists = min(lists, MAX_LISTS) if is_int(lists, 0, 10 ** 6) else PLAYERS_PER_ROUND
    deep = bool(block and block > PAGE)         # it can read a list further back than a page
    # Which lists never read in one request on this server are worth reading first, and which deeper windows (judged
    # outside the write lock). A deeper window goes only to a collector that reads a list from the place it is told
    # ("windows", from 0.3.11 on; earlier ones read from the top whatever the place), while they are on for the server.
    judged = worths(db, platform, now) if deep else None
    # None for one that reads lists from the game's match-history server ("direct", from 0.3.15 on): it reads all of a
    # list there, down to the date it is given.
    windows = (deep and is_int(body.get("windows"), 1, 10 ** 6) and body.get("direct") != 1
               and deeper_state(db, platform, now) == "on")
    order = list(heapq.merge(((worth, FIRST, games, players) for worth, games, players in judged["order"]),
                             ((worth, DEEPER, key, players) for worth, key, players in
                              (judged["deeper"] if windows else [])),
                             key=lambda entry: -entry[0])) if deep else None
    fetch, handed = [], []
    trials = set()                              # the token of this answer's read of the trial, if it has one

    def pick(sql, *values):
        return db.execute(sql, values).fetchall() if values[-1] > 0 else []

    def hand(rows, top=False):
        """Give this collector these lists, each with a token its report must carry, for as long as their places fit in
        one answer. `top`: only what is new at the top of each list is wanted. A row with a place to begin at is a
        deeper window: all one request gives from there. Returns the lists handed out."""
        given = []
        for puuid, read_to, checked_at, back, pace, games, *window in rows:
            count, since, begin = PAGE, max(read_to, season), window[0] if window else 0
            if begin:
                count, since = block, season
            elif block and not top and back in (1, 2):
                # Seen back to the season's start before (or as far as it goes): what came since, with places to spare.
                count = (now - checked_at) / pace * SPARE + 5 if pace else PAGE
            elif block and not top:
                # Not read in one request yet: all that one request gives (LIST_CAP at most), since the season began.
                count, since = block, season
            count = min(block or PAGE, PAGE * max(1, -int(-count // PAGE)))      # whole pages of 20
            if handed and sum(item.get("count", PAGE) for item in handed) + count > PLACES_PER_ROUND:
                break
            job = secrets.token_hex(8)
            db.execute("UPDATE players SET leased_until = ?, job = ? WHERE platform = ? AND puuid = ?",
                       (now + LEASE_SECONDS, job, platform, puuid))
            handed.append({"puuid": puuid, "job": job, "since": since, "begin": begin, "pages": 1})
            if block:
                handed[-1]["count"] = count
            given.append(puuid)
        return given

    def back_fill(limit):
        """Hand out up to `limit` lists never read in one request, and deeper windows, the most valuable first: the
        ones that should show the most Arena matches not held yet (see worths). Lists never read in one request are
        judged by the held matches their player is in, so they are looked up by that number; deeper windows by their
        key (see deep_key); both in the order of worth, one indexed look-up each. Players in a number not judged yet
        (it is judged again every FIT_SECONDS) come after, the ones in the most held matches first. Never to the
        install that read the list last within COPY_SECONDS: its client may answer from its saved copy; and a deeper
        window never to any install whose client holds a copy of that list (see `copies`), except the trial's: while it
        is on, at most one window of an answer is swapped for one of the trial's (see trial_read)."""
        copied, enough, looked = now - COPY_SECONDS, len(handed) + limit, False
        out = kept_out(db, platform, g.contributor, now) if windows else set()
        for _, kind, value, _ in order:
            if len(handed) >= enough or sum(item["count"] for item in handed) + block > PLACES_PER_ROUND:
                return
            if kind == FIRST:
                hand(pick(FIRST_READS_OF, platform, value, now, now, g.contributor, copied, enough - len(handed)))
            else:
                rows, place = pick(DEEPER_OF, platform, value, now, now, g.contributor, copied, g.contributor, copied,
                                   enough - len(handed) + len(out)), len(handed)
                if out:
                    rows = [row for row in rows if list_hash(platform, row[0]) not in out]
                rows = rows[:enough - len(handed)]
                trial = trial_read(db, platform, g.contributor, now) if rows and not looked else None
                looked = looked or bool(rows)
                if trial:
                    instead, rows[0] = rows[0][0], trial["window"]      # (the first one always goes out: there is room)
                hand(rows)
                if trial:
                    start_trial(db, platform, g.contributor, now, trial, handed[place]["job"], instead)
                    trials.add(handed[place]["job"])
        hand(pick(FIRST_READS, platform, now, now, g.contributor, copied, enough - len(handed)))

    db.execute("BEGIN IMMEDIATE")       # so two collectors are never handed the same work
    with db:
        if reports:
            db.execute("DELETE FROM copies WHERE at < ?", (now - COPY_SECONDS,))
        for report in reports:
            cleaned = clean_report(report, now)
            if cleaned:
                take_report(db, platform, now, season, cleaned, g.contributor)
        db.execute("UPDATE contributors SET platform = ? WHERE id = ? AND platform != ?", (platform, g.contributor, platform))
        # A collector names its own account once, so that a server with no players yet has one to start from.
        start = body.get("start")
        if isinstance(start, str) and PUUID_RE.fullmatch(start) and start.strip("0-"):
            db.execute("INSERT OR IGNORE INTO players(platform, puuid, due_at) VALUES(?, ?, ?)", (platform, start, now))

        if more:
            # 0. Event games the rankings server is waiting for (relay `urgent`) and not held yet, however many
            #    tries they took: one may not have ended yet. Each goes out again after URGENT_GAME_SECONDS.
            fetch = [game_id for (game_id,) in db.execute(
                "SELECT u.game_id FROM urgent_games u WHERE u.platform = ? AND u.until > ? AND u.handed_at <= ? "
                "AND NOT EXISTS (SELECT 1 FROM games g WHERE g.platform = u.platform AND g.game_id = u.game_id) "
                "ORDER BY u.handed_at, u.game_id LIMIT ?", (platform, now, now - URGENT_GAME_SECONDS, GAMES_PER_ROUND))]
            db.executemany("UPDATE urgent_games SET handed_at = ? WHERE platform = ? AND game_id = ?",
                           [(now, platform, game_id) for game_id in fetch])
            # (not handed out a second time from the wanted list, and not counted as one of its tries)
            db.executemany("UPDATE wanted SET leased_until = ? WHERE platform = ? AND game_id = ?",
                           [(now + LEASE_SECONDS, platform, game_id) for game_id in fetch])
            # 1. Matches known to exist but not held yet, newest first. One that nobody could fetch after
            #    GAME_TRIES tries is moved aside instead, so it is not asked for (or looked at) again.
            for _ in range(3):
                rows = db.execute("SELECT game_id, tries FROM wanted WHERE platform = ? AND leased_until < ? "
                                  "ORDER BY game_id DESC LIMIT ?", (platform, now, GAMES_PER_ROUND - len(fetch)))
                rows = rows.fetchall()
                spent = [(platform, game_id) for game_id, tries in rows if tries >= GAME_TRIES]
                taken = [game_id for game_id, tries in rows if tries < GAME_TRIES]
                fetch += taken
                # Leased at once, so the next look (after some were moved aside) does not take them again.
                db.executemany("UPDATE wanted SET leased_until = ?, tries = tries + 1 WHERE platform = ? AND game_id = ?",
                               [(now + LEASE_SECONDS, platform, game_id) for game_id in taken])
                db.executemany("INSERT OR IGNORE INTO given_up VALUES(?, ?)", spent)
                db.executemany("DELETE FROM wanted WHERE platform = ? AND game_id = ?", spent)
                if not spent:
                    break
            # The top of the lists of the players in those event games, ahead of every other list. Each goes out
            # again after URGENT_LIST_SECONDS, whether its last read worked or not, until the game is held.
            urgent = hand(pick(
                "SELECT p.puuid, p.read_to, p.checked_at, p.back, p.pace, p.games FROM urgent_players up "
                "JOIN urgent_games u ON u.platform = up.platform AND u.game_id = up.game_id "
                "JOIN players p ON p.platform = up.platform AND p.puuid = up.puuid "
                "WHERE up.platform = ? AND u.until > ? AND up.handed_at <= ? AND p.leased_until < ? "
                "AND NOT EXISTS (SELECT 1 FROM games g WHERE g.platform = u.platform AND g.game_id = u.game_id) "
                "GROUP BY p.puuid ORDER BY MIN(up.handed_at), p.puuid LIMIT ?",
                platform, now, now - URGENT_LIST_SECONDS, now, lists), top=True)
            db.executemany("UPDATE urgent_players SET handed_at = ? WHERE platform = ? AND puuid = ?",
                           [(now, platform, puuid) for puuid in urgent])
            # 1b. Hot lists (see games): of players in matches played in the last HOT_SECONDS, the latest played first,
            #     ahead of the lists due again: those are many on a busy server (on HN1 in Dec 2026, days overdue), and
            #     a match played lately would otherwise wait for one of its players' lists to come round. At most half
            #     of this answer's lists, so the lists due again keep moving. Never to the install that read the list
            #     last within COPY_SECONDS, whose client may answer from its saved copy, unless it reads lists from the
            #     game's match-history server ("direct"), which keeps no copy. Lists hot too long ago are hot no more.
            #     A server that follows sessions has its own share and wait for the last reader (see Session), and a
            #     list hot from a match started within its window goes out only once that match started `after` ago
            #     and the list was not read for `gap`; one hot from an older match HOT_GAP after its last read, and
            #     only if not read since that match began. (There are far more of them than reads on HN1 and HN10, so
            #     the latest first is what decides which go out.)
            db.execute("UPDATE players INDEXED BY players_hot SET hot_at = 0 WHERE platform = ? AND hot_at > 0 "
                       "AND hot_at <= ?", (platform, now - HOT_SECONDS))
            reader = -1 if body.get("direct") == 1 else g.contributor       # (-1: no install, so none is kept out)
            follow = session(platform)         # (not `rules`: that is the policy, sent with the answer)
            hot = hand(pick(HOT, platform, now - HOT_SECONDS, now - follow.after, now, reader, now - follow.copy,
                            now - follow.window, now - follow.gap, 0 if follow.window else HOT_SECONDS, now - HOT_GAP,
                            min(int(lists * follow.share), lists - len(handed))))
            if hot:
                count_reads(db, platform, now, hot=len(hot))
            # 2. Lists read before that are due again, the most overdue first. They show what was played since their
            #    last read, and the newest matches are fetched first: so new matches keep arriving while older ones
            #    are caught up on. One place is kept for a list of step 3. For a collector that can read a list further
            #    back than a page, these are the lists seen back to the season's start (or as far as they go): the
            #    others are read back in step 3, which shows what is new at their top as well.
            # While there is a full load of matches to fetch, no list of step 3 is started: finding more
            # matches would only lengthen the queue.
            room = lists if len(fetch) < GAMES_PER_ROUND else 0
            due = DUE_TOP if deep else DUE_AGAIN
            hand(pick(due, platform, now, now, lists - (1 if room else 0) - len(handed)))
            # 3. Lists not read in one request yet, the most valuable first (see back_fill). A collector up to 0.3.7
            #    cannot see further back than a page: it gets the players never read, the ones in the most held
            #    matches first, and of those the latest found.
            if deep:
                back_fill(room - len(handed))
            else:
                hand(pick(NEVER_READ, platform, now, now, room - len(handed)))
            # 4. With places left: more of the lists that are due again.
            hand(pick(due, platform, now, now, room - len(handed)))
            lists_handed = [item for item in handed if not item["begin"]]
            if lists_handed:
                count_reads(db, platform, now, pages=len(lists_handed),
                            places=sum(item.get("count", PAGE) for item in lists_handed))
            for item in handed:
                if item["begin"]:
                    if item["job"] not in trials:       # (the trial's are counted in repeat_trial only)
                        count_deep(db, platform, now, item["begin"], handed=1)
                elif "count" in item:
                    count_size(db, platform, now, item["count"], handed=1)
    return jsonify({"games": fetch, "players": handed, "wait": 0 if fetch or handed else 60,
                    "lease": LEASE_SECONDS, "policy": rules, "lookups": hand_lookups(db, platform, now)})


def hand_lookups(db, platform, now):
    """The players this install is asked to look up (see `lookup`) on the server its client is on now, and has not
    answered for, unless handed out in the last LEASE_SECONDS. A collector before 0.4.2 leaves them, and they are
    handed out again."""
    rows = db.execute("SELECT id, riot_id, puuid FROM lookups WHERE contributor_id = ? AND platform = ? AND answered_at = 0 "
                      "AND handed_at < ? ORDER BY id LIMIT 8", (g.contributor, platform, now - LEASE_SECONDS)).fetchall()
    if rows:
        with db:
            db.executemany("UPDATE lookups SET handed_at = ? WHERE id = ?", [(now, row[0]) for row in rows])
    return [{"job": str(number), "name": riot_id.rsplit("#", 1)[0], "tag": riot_id.rsplit("#", 1)[1],
             "puuid": puuid or None} for number, riot_id, puuid in rows]


@app.post("/v1/lookup")
def lookup():
    """What an install's League client answered when it looked players up (collector.py, Lookup; 0.4.2 on): each
    player's answers kept as sent, for `ingest.py lookup --show`. Only the players handed to this install count."""
    body, error = read_body()
    if error:
        return error
    entries = body.get("lookups")
    if not isinstance(entries, list) or len(entries) > 8:
        return fail(400, "bad lookups")
    now, db, kept = int(clock()), g.db, 0
    with db:
        for entry in map(as_dict, entries):
            text = json.dumps({**entry, "version": body.get("version"), "platform": body.get("platform"),
                               "stopped": body.get("stopped")}, ensure_ascii=False, sort_keys=True)
            if len(text.encode()) > MAX_LOOKUP_BYTES:
                return fail(413, "too large")
            job = entry.get("job")
            if isinstance(job, str) and job.isdigit():
                kept += db.execute("UPDATE lookups SET answered_at = ?, report = ? WHERE id = ? AND contributor_id = ? "
                                   "AND answered_at = 0", (now, text, int(job), g.contributor)).rowcount
    return jsonify({"kept": kept})


# Each names its index, so a missing one is an error at once and never a slow search of every player.
COLUMNS = "puuid, read_to, checked_at, back, pace, games"
DUE_AGAIN = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_again WHERE platform = ? AND checked_at > 0 "
             "AND due_at <= ? AND leased_until < ? ORDER BY due_at LIMIT ?")
DUE_TOP = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_top WHERE platform = ? AND back IN (1, 2) "
           "AND due_at <= ? AND leased_until < ? ORDER BY due_at LIMIT ?")
# Hot lists (see work): within the hot time, not newer than the follow-up allows; then a list hot from a match within the
# session window not read lately, or one hot from an older match not read since it began (on a server that does not
# follow sessions every list hot is due: its match's hot time is never passed then) nor for HOT_GAP.
HOT = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_hot WHERE platform = ? AND hot_at > 0 AND hot_at > ? "
       "AND hot_at <= ? AND back IN (1, 2) AND fails = 0 AND leased_until < ? AND NOT (reader = ? AND reader_at > ?) "
       "AND (hot_at > ? AND checked_at <= ? OR checked_at < hot_at + ? AND checked_at <= ?) ORDER BY hot_at DESC LIMIT ?")
FIRST_READS_OF = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_back WHERE platform = ? AND back = 0 "
                  "AND games = ? AND (fails = 0 OR due_at <= ?) AND leased_until < ? AND NOT (reader = ? AND reader_at > ?) "
                  "ORDER BY rowid DESC LIMIT ?")
FIRST_READS = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_back WHERE platform = ? AND back = 0 "
               "AND (fails = 0 OR due_at <= ?) AND leased_until < ? AND NOT (reader = ? AND reader_at > ?) "
               "ORDER BY games DESC, rowid DESC LIMIT ?")
NEVER_READ = ("SELECT " + COLUMNS + " FROM players INDEXED BY players_never WHERE platform = ? AND checked_at = 0 "
              "AND due_at <= ? AND leased_until < ? ORDER BY games DESC, rowid DESC LIMIT ?")
DEEPER_OF = ("SELECT " + COLUMNS + ", deep FROM players INDEXED BY players_deep WHERE platform = ? AND deep > 0 "
             "AND deep_key = ? AND deep_due <= ? AND leased_until < ? AND NOT (reader = ? AND reader_at > ?) "
             "AND NOT EXISTS (SELECT 1 FROM copies c WHERE c.platform = players.platform AND c.puuid = players.puuid "
             "AND c.contributor_id = ? AND c.at > ?) LIMIT ?")
# The trial (see trial_read): the lists whose waiting window follows on from this install's own read of a few minutes
# ago. (CROSS JOIN: in this order.)
TRIAL_NEXT = ("SELECT r.at, r.begin, p.deep_to, p.puuid, p.read_to, p.checked_at, p.back, p.pace, p.games, p.deep "
              "FROM copy_reads r INDEXED BY copy_reads_by_time "
              "CROSS JOIN copies c ON c.platform = r.platform AND c.puuid = r.puuid AND c.contributor_id = r.contributor_id "
              "AND c.at = r.copy_at "
              "CROSS JOIN players p ON p.platform = r.platform AND p.puuid = r.puuid "
              "WHERE r.at > ? AND r.at <= ? AND r.contributor_id = ? AND r.platform = ? AND r.following > 0 "
              "AND p.deep = r.following AND p.deep_to = r.oldest AND p.deep <= ? AND p.deep_due <= ? AND p.deep_fails = 0 "
              "AND p.fails = 0 AND p.leased_until < ? ORDER BY r.at")
FIRST, DEEPER = 0, 1     # what an entry of the order of worth (see worths) is: lists never read in one request, or windows


def band(games):
    """Players are judged by others in about as many held matches: 1, 2-3, 4-7, ... 256-511, 512 and more."""
    return min(max(games, 1).bit_length(), 10)


fits = {}       # (what, database, server) -> (when judged, what list_rates or worths gives)


def fitted(what, platform, now, judge):
    """What `judge()` gives, judged again every FIT_SECONDS (per worker)."""
    key = (what, os.path.abspath(db_path()), platform)
    if key not in fits or now - fits[key][0] >= FIT_SECONDS:
        fits[key] = (now, judge())
    return fits[key][1]


def list_rates(db, platform, now):
    """How many matches a day (all modes) to expect in the list of a player never read in one request on this server,
    by band of held matches (see band): the middle of the paces that the lists read in one request there showed, of
    players in the same band; for a band with fewer than FIT_MIN of them, the nearest band's that has as many (lighter
    players' lists reach further back: on HN1 on 27 Nov 200 matches went back 50 days for players in 32-63 held matches,
    39 for 64-127, 35 for 128-255, 18 for 256-511, 12 for more); with no such band, of all the server's lists, else all
    servers', else DEFAULT_RATE. (Players are banded by the held matches they are in now, which their own read has
    added to: a little more than before it.)"""
    def judge():
        here, everywhere = defaultdict(list), []
        for server, games, pace in db.execute("SELECT platform, games, pace FROM players INDEXED BY players_paced "
                                              "WHERE pace > 0"):
            everywhere.append(86400 / pace)
            if server == platform:
                here[band(games)].append(86400 / pace)
                here[0].append(86400 / pace)
        middle = lambda rates: sorted(rates)[len(rates) // 2]
        known = {number: middle(here[number]) for number in range(1, 11) if len(here[number]) >= FIT_MIN}
        whole = (middle(here[0]) if len(here[0]) >= FIT_MIN else
                 middle(everywhere) if len(everywhere) >= FIT_MIN else DEFAULT_RATE)
        return {number: known[min(known, key=lambda other: (abs(other - number), other))] if known else whole
                for number in range(1, 11)}
    return fitted("rates", platform, now, judge)


def held_shares(db, platform, now, season):
    """For each day (UTC) of the season so far, the first first, the share of its matches held, as this week's list
    reads judged it (see seen_days): a day they showed fewer than SEEN_MIN matches of, or one too recent to judge, takes
    the share of the nearest judged day before it, else after it; with no day judged, 0."""
    first, days = season // 86400000, int(now // 86400) - season // 86400000 + 1
    judged = {}
    for played, seen, held in db.execute("SELECT played, SUM(seen), SUM(held) FROM seen_days WHERE platform = ? AND "
                                         "day > ? GROUP BY played", (platform, utc_day(now - 7 * 86400))):
        if seen >= SEEN_MIN and 0 <= date_ms(played) // 86400000 - first < days:
            judged[date_ms(played) // 86400000 - first] = held / seen
    shares, last = [], judged[min(judged)] if judged else 0.0
    for day in range(days):
        last = judged.get(day, last)
        shares.append(last)
    return shares


def latest_days(values, days, now):
    """The sum of `values` (one a day, the season's first day first, today last) over the latest `days` days: today
    counts for as much of it as has gone."""
    total, left, weight = 0.0, days, (now % 86400) / 86400
    for value in reversed(values):
        if left <= 0:
            break
        total, left, weight = total + min(left, weight) * value, left - weight, 1.0
    return total


def worths(db, platform, now):
    """Which lists never read in one request on this server to read first. A read shows a list's latest LIST_CAP
    matches at most, so what it can find is the Arena matches not held yet among those: for a player in `games` held
    matches, with the matches a day (all modes) of their band (see list_rates), the read reaches back LIST_CAP / that
    many days (to the season's start at most); their Arena matches a day are judged as `games` spread over the season
    as it is held (see held_shares), but at most ARENA_SHARE of all their matches; and of the days it reaches back, each
    counts for the share of it not held. Checked on the reads of 25-27 Nov 2026 (HN1, HN10), from each read player's
    own pace: 6-41 new Arena matches a read where 5-39 were found; from their held matches alone, up to twice that.
    (How far back a read reaches is what moves it: a heavy player's 200 matches reached back 12-18 days, which were
    91-100% held on 27 Nov.)
    Deeper windows (see take_window) are judged the same way, by their key (see deep_key): a window reaches back
    LIST_CAP matches from the oldest match seen in the list so far, at the pace the list's deepest part read had, and
    each day in it counts for the share of it not held; times the player's Arena matches a day as above. (Judged
    from the middle of the windows alike: their average pace and held matches.)
    Returns {"order": [(worth, games, players)], the most worth first; "deeper": [(worth, key, windows)], the same;
    "held_days": the season's days as held}, judged again every FIT_SECONDS: one pass over the index of these players
    (about 0.1 s for 350,000) and one over that of the deeper windows."""
    def judge():
        season = get_policy(db)["season_start"]
        shares, rates = held_shares(db, platform, now, season), list_rates(db, platform, now)
        held_days = latest_days(shares, len(shares), now)
        missing = [1 - share for share in shares]
        order = []
        for games, players in db.execute("SELECT games, COUNT(*) FROM players INDEXED BY players_back WHERE platform = ? "
                                         "AND back = 0 GROUP BY games", (platform,)):
            rate = rates[band(games)]
            arena = min(games / max(held_days, 1.0), ARENA_SHARE * rate)
            order.append((arena * latest_days(missing, LIST_CAP / rate, now), games, players))
        deeper = []
        for key, windows, pace, games in db.execute(
                "SELECT deep_key, COUNT(*), AVG(deep_pace), AVG(games) FROM players INDEXED BY players_deep "
                "WHERE platform = ? AND deep > 0 GROUP BY deep_key", (platform,)):
            rate = 86400 / max(pace, 1)
            arena = min(games / max(held_days, 1.0), ARENA_SHARE * rate)
            deeper.append((arena * days_before(missing, key // 256 - season // 86400000, LIST_CAP / rate), key, windows))
        return {"order": sorted(order, reverse=True), "deeper": sorted(deeper, reverse=True), "held_days": held_days}
    return fitted("worths", platform, now, judge)


def days_before(values, last, days):
    """The sum of `values` (one a day, the season's first day first) over `days` days back from day `last` (counted
    whole; a day of the season not reached yet counts as today), none before the season."""
    total, day, left = 0.0, min(last, len(values) - 1), days
    while left > 0 and day >= 0:
        total, day, left = total + min(left, 1.0) * values[day], day - 1, left - 1
    return total


def deeper_state(db, platform, now):
    """Whether deeper windows go out on this server: "off" (policy --deeper off, for every server), "stopped" (more
    than DEEPER_STOP_SHARE of the ones answered in the last DEEPER_JUDGE_DAYS days, and at least DEEPER_STOP_MIN, did
    not give the places asked for: see take_window), or "on"."""
    if deeper_off(db):
        return "off"
    fresh, missed = db.execute("SELECT COALESCE(SUM(fresh), 0), COALESCE(SUM(copied + ignored), 0) FROM deep_days "
                               "WHERE platform = ? AND day > ?",
                               (platform, utc_day(now - DEEPER_JUDGE_DAYS * 86400))).fetchone()
    answered = fresh + missed
    return "stopped" if answered >= DEEPER_STOP_MIN and missed > DEEPER_STOP_SHARE * answered else "on"


def utc_day(seconds):
    return time.strftime("%Y-%m-%d", time.gmtime(seconds))


def count_reads(db, platform, now, **counts):
    """Add to today's row of read_days: what the list reads of a day found."""
    names = sorted(counts)
    db.execute("INSERT INTO read_days(platform, day, %s) VALUES(?, ?, %s) ON CONFLICT(platform, day) DO UPDATE SET %s" % (
        ", ".join(names), ", ".join("?" * len(names)),
        ", ".join("%s = %s + excluded.%s" % (name, name, name) for name in names)),
        [platform, utc_day(now)] + [counts[name] for name in names])


def played_at(db, platform, game_id):
    """When a match was played (ms), judged by the nearest match held: on one server, ids go up with time
    (measured on HN1: within 4 minutes for half the matches, within an hour for 99 in 100). None with nothing held."""
    row = db.execute("SELECT created_ms FROM games WHERE platform = ? AND game_id <= ? ORDER BY game_id DESC LIMIT 1",
                     (platform, game_id)).fetchone() or db.execute(
        "SELECT created_ms FROM games WHERE platform = ? AND game_id > ? ORDER BY game_id LIMIT 1",
        (platform, game_id)).fetchone()
    return row[0] if row else None


def count_size(db, platform, now, asked, **counts):
    """Add to today's row of size_days for lists of `asked` places."""
    names = sorted(counts)
    db.execute("INSERT INTO size_days(day, platform, asked, %s) VALUES(?, ?, ?, %s) ON CONFLICT(day, platform, asked) "
               "DO UPDATE SET %s" % (", ".join(names), ", ".join("?" * len(names)),
                                     ", ".join("%s = %s + excluded.%s" % (name, name, name) for name in names)),
               [utc_day(now), platform, asked] + [counts[name] for name in names])


def take_report(db, platform, now, season, report, reader):
    """A collector (the install `reader`) read one player's match list: as many places from its top as it was told to
    ask for.

    The matches not held yet become wanted, whoever reports them. The list's own progress is only
    taken from the report of the read currently handed out (its token must match): a report that
    arrives after its read was handed to someone else is out of date and changes nothing. Nor is
    an answer the client gave from its saved copy a read: nothing new can be in that.
    """
    ids = report["ids"]
    held = {}                           # match -> when it was played (ms); None for one given up on
    for start in range(0, len(ids), 500):
        chunk = ids[start:start + 500]
        marks = ",".join("?" * len(chunk))
        held.update(db.execute(
            "SELECT game_id, NULL FROM given_up WHERE platform = ? AND game_id IN (%s) UNION ALL "
            "SELECT game_id, created_ms FROM games WHERE platform = ? AND game_id IN (%s)" % (marks, marks),
            [platform] + chunk + [platform] + chunk))
    missing = [game_id for game_id in ids if game_id not in held]
    new = db.executemany("INSERT OR IGNORE INTO wanted(platform, game_id) VALUES(?, ?)",
                         [(platform, game_id) for game_id in missing]).rowcount
    where = (platform, report["puuid"])
    trial = db.execute("SELECT begin, older_than, earlier_at, contributor_id, outcome FROM repeat_trial WHERE list = ? "
                       "AND job = ?", (list_hash(*where), report["job"])).fetchone()
    if not report["direct"]:            # (the League client keeps no copy of a list read from the match-history server)
        note_read(db, platform, now, report, reader, new, trial is not None)
    if trial:
        take_trial(db, platform, now, season, report, reader, held, missing, new, *trial)
        return
    if report["block"] and report["begin"]:
        take_window(db, platform, now, season, report, reader, held, missing, new)
        return
    # A list with nothing in it counts as failed: everyone handed out has played at least the match that made them known.
    failed = report["failed"] or (report["block"] and not report["listed"])
    # The client's saved copy: answered at once, with SAVED_COPY_PLACES or more listed or (as a collector from 0.3.11 on
    # says) as a copy of other places. (A slow answer is fetched afresh whatever places it names: how a Tencent client
    # names them is not measured.)
    saved = (report["block"] and not failed and report["took"] < SAVED_COPY_SECONDS
             and (report["listed"] >= SAVED_COPY_PLACES or report["cached"]))
    row = db.execute("SELECT job, read_to, checked_at, fails, back, depth, hot_at FROM players WHERE platform = ? "
                     "AND puuid = ?", where).fetchone()
    # A saved copy of a list nobody has read before is news all the same (a collector looks at its own list when it
    # starts): it counts as a read of what it shows. Of a list read before it shows nothing new, and is no read. (A copy
    # of other places than the ones asked for is never a read of them.)
    fresh = not failed and (not saved or (row is not None and not row[2] and not report["cached"]))
    # What this read found, for the daily counts. Its matches played long enough ago that they should be held
    # by now are also counted by the day they were played.
    count_reads(db, platform, now, lists=1, failed=int(failed), saved=int(saved),
                **({"seen": len(ids), "held": len(ids) - len(missing), "new": new,
                    "listed": report["listed"] if report["block"] else 0} if fresh else {}))
    if fresh:
        count_seen(db, platform, now, ids, held, missing)
    if report["block"]:
        asked, listed, oldest = report["asked"], report["listed"], report["oldest"]
        # Back to the season's start: only when the oldest match listed says so. (Fewer matches than asked for may
        # be the list's own end, but may also be all the client would give: see `back` below.)
        ended = bool(oldest and oldest <= season)
        took = next((seconds for seconds in ANSWER_SECONDS if report["took"] <= seconds), "more")
        count_size(db, platform, now, asked, failed=int(failed), saved=int(saved), **({
            "fresh": 1, "new": new, "short": int(listed < asked), "listed": listed, "reached": int(ended),
            "days_back": (now - oldest // 1000) // 86400 if oldest else 0, "took_%s" % took: 1,
            "took_ms": int(report["took"] * 1000)} if fresh and not saved else {}))

    if row is None or row[0] is None or row[0] != report["job"]:
        return                          # not the read currently handed out: out of date
    _, read_to, checked_at, fails, back, depth, hot_at = row
    # Read (or tried): hot no more, until a match played lately shows the player again (see games). On a server that
    # follows sessions, a list hot from a match started within the window stays hot: it is read again while that lasts
    # (see work).
    follow = session(platform)
    db.execute("UPDATE players SET job = NULL, leased_until = 0, hot_at = CASE WHEN hot_at > ? THEN hot_at ELSE 0 END "
               "WHERE platform = ? AND puuid = ?", (now - follow.window if follow.window else 2 ** 62,) + where)  # (else never)
    if hot_at and fresh:
        count_reads(db, platform, now, hot_new=new)

    if not fresh:
        # Failed, or only the client's saved copy of a list read before: try again later, waiting longer each time
        # (a copy is gone some time; when is not known). Nothing that was not read is marked as read. A client that
        # answered from its copy still holds one: it is not handed this list to read further back for a while.
        later = now + min(MAX_INTERVAL, RETRY_SECONDS * 2 ** min(fails, 10))
        if report["direct"] and report["direct"]["hidden"]:
            later = now + HIDDEN_SECONDS        # the player hid their match history: handed to nobody for a while
        db.execute("UPDATE players SET fails = fails + 1, due_at = ? WHERE platform = ? AND puuid = ?", (later,) + where)
        if saved:
            db.execute("UPDATE players SET reader = ?, reader_at = ? WHERE platform = ? AND puuid = ?",
                       (reader, now) + where)
        return
    if not report["block"] and not report["direct"] and checked_at and not report["newest"]:
        # A collector that cannot say how long its client took, and nothing newer than at the last read: that is
        # also what the client's saved copy looks like. Not counted as a read; tried again after as long again.
        again = now + min(MAX_INTERVAL, max(MIN_INTERVAL, now - checked_at))
        db.execute("UPDATE players SET due_at = ? WHERE platform = ? AND puuid = ?", (again,) + where)
        return

    # How far back the list has been seen now, and how fast it fills.
    whole = not checked_at or (report["block"] and back == 0)       # this read was asked for everything since the season began
    deeper = None
    pace, turned = None, report["next"] and checked_at              # turned: every place was newer than the last read
    if report["block"]:
        pace = max(1, (now - oldest // 1000) // listed) if listed and oldest else None
        depth, turned = max(depth, listed), not whole and not ended and listed >= asked and oldest > read_to
        if ended:
            back = 1                    # back to the season's start
        elif whole and not (saved and listed < asked):
            # As far back as one request goes (2): the client listed what it gives (LIST_CAP at most, whatever was
            # asked for), or fewer (the list's end). No request from the top can see further back.
            # Not so for a copy that lists fewer than asked for: it goes only as far as the request that made it. A
            # collector looks at the latest 20 of its own account when it starts, to learn its server, so its client
            # answers with those 20 when handed its own list. What they show counts, but the list is still to be read
            # in one request (0): by any other install, or by this one after COPY_SECONDS (see back_fill).
            back = 2
        if (whole or (turned and asked >= LIST_CAP)) and not ended and listed >= asked and pace:
            # It listed all it was asked for: the places after them are the list's next deeper window (see
            # take_window), which a client that has not read this list yet can be asked for. (After a read whose
            # places were all newer than the read before, the windows also show the matches in between.)
            deeper = (listed, oldest, pace)
    elif whole and not report["next"]:
        back = 1                        # one page of 20, and it got to the season's start (or the list's end)
    direct = report["direct"]
    if direct:
        # Read from the game's own match-history server: all its Arena matches from the top down to the date handed
        # out, so none in between were missed. Back to the season's start when the oldest it listed says so, or the
        # list ended; otherwise as far as one read goes (2: it reads 1,000 Arena matches at most). No deeper window is
        # left to read after it (see below).
        back = 1 if direct["end"] or 0 < direct["oldest"] <= season else back if back == 1 else 2
    if turned and not (report["block"] and asked >= LIST_CAP):
        # Matches were missed in between: to be read in one request again (from another install, see back_fill), which
        # goes further back than this read did. (After a read of LIST_CAP no read could reach them.)
        back = 0
    if back == 1 and row[4] != 1:
        count_reads(db, platform, now, back=1)

    # Read it again when about TARGET_SEEN more Arena matches are expected in it, judging by how many this read
    # showed and the time they came in: since the last read, or, when it showed more than what came since then
    # (a first read, one back to the season's start, one that came too late to see everything), since the oldest
    # of them was played.
    if ids and (whole or turned):
        played = played_at(db, platform, ids[0])
        elapsed = now - played // 1000 if played else UNKNOWN_SPAN
    else:
        elapsed = now - max(checked_at, season // 1000)
    interval = min(MAX_INTERVAL, max(MIN_INTERVAL, max(60, elapsed) * TARGET_SEEN / max(len(ids), 0.5)))
    # A player whose newest match is long past is read again no sooner than its age, on a server with `quiet` (see
    # Session): neither dropped nor read as often as an active one.
    newest = max(read_to, report["newest"]) // 1000
    if follow.quiet and newest and now - newest > follow.quiet:
        interval = min(MAX_INTERVAL, max(interval, now - newest))
    db.execute("UPDATE players SET read_to = ?, checked_at = ?, due_at = ?, fails = 0, back = ?, depth = ?, "
               "pace = COALESCE(?, pace), reader = ?, reader_at = ? WHERE platform = ? AND puuid = ?",
               (max(read_to, report["newest"]), now, now + int(interval), back, depth, pace, reader, now) + where)
    if whole or back == 0 or deeper or direct:
        # A read of everything since the season began starts the deeper windows again after it (the places further
        # down have moved by the matches played since), or ends them; so does one whose places were all newer than the
        # read before, and a list to be read in one request again.
        begin, oldest, pace = deeper or (0, 0, 0)
        games = db.execute("SELECT games FROM players WHERE platform = ? AND puuid = ?", where).fetchone()[0]
        db.execute("UPDATE players SET deep = ?, deep_to = ?, deep_pace = ?, deep_key = ?, deep_due = ?, deep_fails = 0 "
                   "WHERE platform = ? AND puuid = ?",
                   (begin, oldest, pace, deep_key(oldest, pace, games) if begin else 0, now) + where)


def answer_kind(report):
    """How a client answered a read of a list: "fresh" (fetched afresh, the places asked for as far as it says), "copy"
    (from its copy: at once, and of other places or with SAVED_COPY_PLACES matches or more) or "other" (failed, nothing
    listed, other places fetched afresh, too quick to tell, or not told: collectors up to 0.3.7)."""
    if report["failed"] or not report["block"] or not report["listed"]:
        return "other"
    if report["took"] < SAVED_COPY_SECONDS:
        return "copy" if report["cached"] or report["listed"] >= SAVED_COPY_PLACES else "other"
    return "other" if report["cached"] or report["took"] < QUICK_PLACE_SECONDS * report["listed"] else "fresh"


def maybe_restarted(db, contributor, since):
    """When an install last said something, since `since`, that may mean its League client restarted (its copies are
    gone then, so what it reads says nothing about how long they are kept). None: it did not."""
    return db.execute("SELECT MAX(at) FROM contributor_history WHERE contributor_id = ? AND at > ? AND "
                      "replace(state, '_fast', '') IN (%s)" % ", ".join("?" * len(RESTART_STATES)),
                      (contributor, since) + RESTART_STATES).fetchone()[0]


def answer_columns(report):
    """What a report says of its answer, as repeats and repeat_trial keep it."""
    block = report["block"]
    return (report["window"] or (None, None)) + (
        int(report["cached"]), int(report["took"] * 1000) if block else None, report["listed"] if block else None,
        int(report["failed"]))


def note_read(db, platform, now, report, reader, new, trial):
    """The install `reader` read a list. Its client keeps a copy of it now (or had one): `copies` says so, and no deeper
    window of it goes to this install for COPY_SECONDS (except the trial's). And when this install read the same list in
    the last COPY_SECONDS, that is a row of `repeats` (a read of the trial is kept in repeat_trial instead): how long
    Tencent's clients keep a copy is judged from those."""
    where = (platform, report["puuid"], reader)
    earlier = db.execute("SELECT c.at, r.at, r.job, r.begin, r.saved FROM copies c LEFT JOIN copy_reads r ON "
                         "r.platform = c.platform AND r.puuid = c.puuid AND r.contributor_id = c.contributor_id AND "
                         "r.copy_at = c.at WHERE c.platform = ? AND c.puuid = ? AND c.contributor_id = ?", where).fetchone()
    # (A collector sends a report again when it did not get our answer to it: that is not another read.)
    again = earlier is not None and report["job"] is not None and earlier[2] == report["job"]
    kind = answer_kind(report)
    if earlier and not again and not trial:
        copied_at, read_at, _, begin, saved = earlier
        before = copied_at if read_at is None else read_at
        db.execute("DELETE FROM repeats WHERE at < ?", (now - KEEP_REPEAT_DAYS * 86400,))
        db.execute("INSERT INTO repeats VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   (now, platform, reader, now - before, begin, saved, report["begin"]) + answer_columns(report) + (
                       new, int(maybe_restarted(db, reader, before - RESTART_MARGIN) is not None), kind))
    if report["failed"]:
        db.execute("UPDATE copy_reads SET job = ? WHERE platform = ? AND puuid = ? AND contributor_id = ?",
                   (report["job"],) + where)
        return
    db.execute("INSERT OR REPLACE INTO copies VALUES(?, ?, ?, ?)", where + (now,))
    if again:
        db.execute("UPDATE copy_reads SET copy_at = ? WHERE platform = ? AND puuid = ? AND contributor_id = ?",
                   (now,) + where)
        return
    full = kind == "fresh" and report["listed"] >= report["asked"] and report["oldest"]
    following, oldest = (report["begin"] + report["listed"], report["oldest"]) if full else (0, 0)
    db.execute("INSERT OR REPLACE INTO copy_reads VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
               where + (now, now, report["job"], report["begin"], int(kind == "copy"), following, oldest))


def list_hash(platform, puuid):
    """A list, as repeat_trial knows it."""
    return hashlib.sha256(("repeat:%s:%s" % (platform, puuid)).encode()).hexdigest()[:32]


def kept_out(db, platform, reader, now):
    """The lists (see list_hash) whose ordinary windows the install `reader` is not handed because of its reads of the
    trial: for a day, the list whose window each of them took the place of, as if it had read that; and for two days,
    the list it read instead. Without the trial that list's window would have waited a day for this install, and its
    next one a day more. So a helper alone on a server never has more windows than without the trial, however long it
    collects (see README.md; one run of a client can be very long). Others can have both lists all the while, so on a
    server with several helpers who reads which window changes: one can get a few more, another fewer. (It holds when
    the trial is off, too: what it did before still counts.)"""
    reads = db.execute("SELECT list, instead, handed_at FROM repeat_trial WHERE platform = ? AND contributor_id = ? AND "
                       "handed_at > ?", (platform, reader, now - 2 * COPY_SECONDS)).fetchall()
    return {name for name, _, _ in reads} | {instead for _, instead, at in reads if at > now - COPY_SECONDS}


def trial_counts(db, now):
    """For each wait of the trial, its reads: handed out, answered (fresh, copy, other), still out (they may yet be
    answered) and expired (they got no answer in time)."""
    counts = {wait: {"handed": 0, "fresh": 0, "copy": 0, "other": 0, "out": 0, "expired": 0} for wait in TRIAL_WAITS}
    for wait, state, number in db.execute(
            "SELECT wait, COALESCE(outcome, CASE WHEN handed_at > ? THEN 'out' ELSE 'expired' END), COUNT(*) "
            "FROM repeat_trial GROUP BY 1, 2", (now - LEASE_SECONDS,)):
        if wait in counts:                      # (not a wait this version no longer tries)
            counts[wait][state] = number
            counts[wait]["handed"] += number
    return counts


def wait_open(count):
    """Whether a wait of the trial takes another read (`count`: its line of trial_counts)."""
    return (count["fresh"] + count["copy"] + count["other"] + count["out"] < TRIAL_READS
            and count["handed"] < TRIAL_HANDED and count["copy"] < TRIAL_COPIES)


def trial_unclear(counts):
    """Whether too many of the trial's answers are unclear for it to go on."""
    other = sum(count["other"] for count in counts.values())
    answered = other + sum(count["fresh"] + count["copy"] for count in counts.values())
    return answered >= TRIAL_OTHER_MIN and other > TRIAL_OTHER_SHARE * answered


def stop_unclear_trial(db, now):
    """Stop the trial when too many of its answers are unclear. It stays stopped until it is switched on again (which
    does nothing while they still are)."""
    if trial_unclear(trial_counts(db, now)):
        db.execute("UPDATE settings SET value = 'stopped' WHERE name = 'repeat_trial' AND value = '1'")


def trial_setting(db):
    """What policy --repeat-trial was last set to: "1" (on) or "0" (off, as until it is first set), or "stopped" since
    the trial stopped by itself (see trial_unclear)."""
    return dict(db.execute("SELECT name, value FROM settings WHERE name = 'repeat_trial'")).get("repeat_trial", "0")


def trial_state(db, counts):
    """Whether the trial hands out reads: "off" (policy --deeper off switches it off too), "stopped" (by itself),
    "done" (every wait has ended: see wait_open) or "on"."""
    setting = trial_setting(db)
    if setting != "1" or deeper_off(db):
        return "stopped" if setting == "stopped" else "off"
    return "on" if any(wait_open(count) for count in counts.values()) else "done"


def trial_read(db, platform, reader, now):
    """The trial of repeat reads: after how many minutes does a client answer its next request for a player afresh, so
    that the install that read one block of a list can be asked for the next one? (On one OC1 client, 30 Nov 2026,
    copies were gone 5 to 6 minutes after they were fetched; on Tencent's clients a later block has never been asked of
    the install that read the one before.) While it is on, an install that is being handed an ordinary deeper window
    gets one of the trial's in its place, at most one in an answer: the window that follows on from this install's own
    read of a list (fetched afresh, all it was asked for), whose report arrived TRIAL_WAITS minutes before (and
    TRIAL_SPREAD seconds at most). What it takes the place of is kept back for that install (see kept_out).
    Each list has one of the waits, by its hash, and is tried once; none is tried when the install may have restarted
    League since its read. How the answers count: see take_trial. This is all decided inside `work`'s write lock, from
    what the database holds, so it holds for all of gunicorn's workers together.
    Returns the window to hand out (as `hand` takes one) and what repeat_trial keeps of it, or None."""
    if trial_setting(db) != "1":
        return None
    counts = trial_counts(db, now)
    waits = [wait for wait in TRIAL_WAITS if wait_open(counts[wait])]
    if trial_state(db, counts) != "on" or db.execute(
            "SELECT COUNT(*) FROM repeat_trial WHERE contributor_id = ?", (reader,)).fetchone()[0] >= TRIAL_INSTALL:
        return None
    longest = max(waits) * 60 + TRIAL_SPREAD
    restarted = maybe_restarted(db, reader, now - longest - RESTART_MARGIN) or 0
    for read_at, earlier, older_than, *window in db.execute(
            TRIAL_NEXT, (now - longest, now - min(waits) * 60, reader, platform, MAX_DEPTH, now, now)).fetchall():
        name = list_hash(platform, window[0])
        wait = TRIAL_WAITS[int(name[:8], 16) % len(TRIAL_WAITS)]
        if (wait in waits and wait * 60 <= now - read_at < wait * 60 + TRIAL_SPREAD and read_at - RESTART_MARGIN > restarted
                and not db.execute("SELECT 1 FROM repeat_trial WHERE list = ?", (name,)).fetchone()):
            return {"window": window, "kept": (name, wait, earlier, read_at, older_than, window[-1])}
    return None


def start_trial(db, platform, reader, now, trial, job, instead):
    """Keep that this read of the trial (see trial_read) went out to the install `reader` with this token, in place of a
    window of the player `instead`'s list."""
    name, wait, earlier, read_at, older_than, begin = trial["kept"]
    db.execute("INSERT INTO repeat_trial(list, job, platform, contributor_id, wait, instead, earlier, earlier_at, older_than, "
               "begin, handed_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
               (name, job, platform, reader, wait, list_hash(platform, instead), earlier, read_at, older_than, begin, now))


def trial_kind(report, begin, older_than):
    """How a client answered a read of the trial (the window from place `begin` on; the install's earlier read of the
    list went back to `older_than`, ms): "fresh": the client says its answer begins there, and it is not its copy, took
    as long as an answer does, and goes further back than the earlier read; "copy": its copy of other places, at once;
    "other": anything else (failed, nothing listed, or not clear)."""
    if report["failed"] or not report["block"] or report["begin"] != begin or not report["listed"]:
        return "other"
    if report["cached"]:
        return "copy" if report["took"] < SAVED_COPY_SECONDS else "other"
    if (report["window"] and report["window"][0] == begin and 0 < report["oldest"] < older_than
            and report["took"] >= max(SAVED_COPY_SECONDS, QUICK_PLACE_SECONDS * report["listed"])):
        return "fresh"
    return "other"


def take_trial(db, platform, now, season, report, reader, held, missing, new, begin, older_than, earlier_at, given, outcome):
    """The answer to a read of the trial (see trial_read; `given`: the install it went to). It counts once, in
    repeat_trial and not in deep_days, so it neither stops a server's windows nor hides that they should stop. A fresh
    answer (see trial_kind) is the window's read, as any other. Any other answer leaves the list just as it was (no end,
    no progress, no wait, nothing held against it), so its window goes to another install at once. A wait stops by
    itself (see wait_open), and so does the whole trial, for good, when too many answers are unclear."""
    if outcome is not None:
        return                          # the same report again
    kind = trial_kind(report, begin, older_than) if reader == given else "other"
    db.execute("UPDATE repeat_trial SET answered_at = ?, outcome = ?, first = ?, last = ?, cached = ?, took_ms = ?, "
               "listed = ?, failed = ?, new = ?, restarted = ? WHERE list = ?",
               (now, kind) + answer_columns(report) + (
                   new, int(maybe_restarted(db, given, earlier_at - RESTART_MARGIN) is not None),
                   list_hash(platform, report["puuid"])))
    stop_unclear_trial(db, now)
    if kind == "fresh":
        take_window(db, platform, now, season, report, reader, held, missing, new, trial=True)
        return
    db.execute("UPDATE players SET job = NULL, leased_until = 0 WHERE platform = ? AND puuid = ? AND job = ?",
               (platform, report["puuid"], report["job"]))


def count_seen(db, platform, now, ids, held, missing):
    """Count a read's matches played long enough ago that they should be held by now (SETTLED_SECONDS) by the day they
    were played, and how many of those are held (see seen_days). `held`: match -> when it was played (ms), for the held
    ones; `missing`: the ones not held."""
    settled = defaultdict(lambda: [0, 0])           # day played -> [matches seen, of which held]
    # When a match not held was played is judged by its neighbours (see played_at). In a long list that is looked
    # up for 20 of them, evenly spread, and the ones in between take the time of the match before them.
    played, since_looked, look_every = None, 0, max(1, len(missing) // 20)
    for game_id in ids:
        if held.get(game_id):
            played = held[game_id]
        elif played is None or since_looked >= look_every:
            played, since_looked = played_at(db, platform, game_id), 1
        else:
            since_looked += 1
        if played and played <= (now - SETTLED_SECONDS) * 1000:
            counts = settled[utc_day(played // 1000)]
            counts[0] += 1
            counts[1] += held.get(game_id) is not None
    db.executemany("INSERT INTO seen_days(day, platform, played, seen, held) VALUES(?, ?, ?, ?, ?) ON CONFLICT"
                   "(day, platform, played) DO UPDATE SET seen = seen + excluded.seen, held = held + excluded.held",
                   [(utc_day(now), platform, played, seen, of_them) for played, (seen, of_them) in settled.items()])


def count_deep(db, platform, now, begin, **counts):
    """Add to today's row of deep_days for windows beginning at place `begin`."""
    names = sorted(counts)
    db.execute("INSERT INTO deep_days(day, platform, begin, %s) VALUES(?, ?, ?, %s) ON CONFLICT(day, platform, begin) "
               "DO UPDATE SET %s" % (", ".join(names), ", ".join("?" * len(names)),
                                     ", ".join("%s = %s + excluded.%s" % (name, name, name) for name in names)),
               [utc_day(now), platform, begin] + [counts[name] for name in names])


def take_window(db, platform, now, season, report, reader, held, missing, new, trial=False):
    """A collector from 0.3.11 on (the install `reader`) read a deeper window of a player's list: the places from
    `begin` on, beyond what the list's first read in one request listed (see take_report). A client's first request
    for a player may start at any place, and every later request for that player gets the copy it made then (measured
    on OC1, 27 Nov 2026). So the window was handed to an install whose client holds no copy of this list (see
    `copies`), and its answer is one of:
      - the places asked for, further back than the read before: a read. The next window starts where it ended, until
        one reaches back to the season's start (the list is then seen back to it: back 1) or lists fewer than asked
        for, none at all included (the list's end), or would start beyond MAX_DEPTH;
      - the client's copy of other places, answered at once ("cached", in under SAVED_COPY_SECONDS): its client had a
        copy after all. No read, and nothing held against the list: another install is handed it;
      - other places fetched afresh, or the places asked for but no further back than the read before: the client did
        not start where it was asked to (or the list moved down by as many matches as were asked for since). No read;
        it is tried again after a wait, like a failure.
    The last two are counted apart (deep_days): if they are most of a server's answers, its windows stop going out
    (see deeper_state). The matches any of them shows are wanted all the same. `trial`: a fresh answer to a read of the
    trial, which is not counted there (see take_trial)."""
    where = (platform, report["puuid"])
    asked, listed, oldest, begin = report["asked"], report["listed"], report["oldest"], report["begin"]
    row = db.execute("SELECT job, deep, deep_to, deep_pace, deep_fails, games FROM players WHERE platform = ? AND "
                     "puuid = ?", where).fetchone()
    failed = report["failed"]
    copied = not failed and report["cached"] and report["took"] < SAVED_COPY_SECONDS
    ignored = not failed and not copied and (report["cached"] or bool(
        row and row[2] and listed and oldest >= row[2]))
    fresh = not (failed or copied or ignored)
    reached = bool(fresh and oldest and oldest <= season)
    said = report["window"]             # the places the client said it gave
    same_first = bool((copied or ignored) and report["cached"] and said and said[0] == begin)
    found = {"fresh": 1, "new": new, "short": int(listed < asked), "listed": listed, "reached": int(reached),
             "days_back": (now - oldest // 1000) // 86400 if oldest else 0,
             "took_ms": int(report["took"] * 1000)} if fresh else {}
    if not trial:
        count_deep(db, platform, now, begin, failed=int(failed), copied=int(copied), ignored=int(ignored),
                   same_first=int(same_first), **found)
    if fresh:
        count_seen(db, platform, now, report["ids"], held, missing)
    if row is None or row[0] is None or row[0] != report["job"] or row[1] != begin:
        return                          # not the read currently handed out: out of date
    _, _, deep_to, deep_pace, fails, games = row
    db.execute("UPDATE players SET job = NULL, leased_until = 0 WHERE platform = ? AND puuid = ?", where)
    if copied or (trial and not fresh):
        return                          # due as it was, to another install
    if not fresh:
        later = now + min(MAX_INTERVAL, RETRY_SECONDS * 2 ** min(fails, 10))
        db.execute("UPDATE players SET deep_fails = deep_fails + 1, deep_due = ? WHERE platform = ? AND puuid = ?",
                   (later,) + where)
        return
    following = begin + listed
    if reached:
        following = 0
        db.execute("UPDATE players SET back = 1 WHERE platform = ? AND puuid = ?", where)
    elif listed < asked or following > MAX_DEPTH:
        following = 0                   # the list's end, or as deep as windows go
    if listed and oldest:
        # How fast the list filled in these places, for the next window: from the read before's oldest match, or
        # (when that is not known) over every place down to here.
        span, places = (deep_to - oldest, listed) if deep_to else (now * 1000 - oldest, begin + listed)
        deep_pace = max(1, span // places // 1000)
    db.execute("UPDATE players SET deep = ?, deep_to = ?, deep_pace = ?, deep_key = ?, deep_due = ?, deep_fails = 0 "
               "WHERE platform = ? AND puuid = ?",
               (following, oldest or deep_to, deep_pace, deep_key(oldest, deep_pace, games) if following else 0, now)
               + where)


@app.errorhandler(413)
def too_large(_error):
    return fail(413, "body is too large")


@app.errorhandler(404)
def not_found(_error):
    return fail(404, "not found")


@app.errorhandler(405)
def wrong_method(_error):
    return fail(405, "method not allowed")


# ---------------------------------------------------------------------------
# Admin commands (run on the server by the operator)
# ---------------------------------------------------------------------------
SIZE_BANDS = (20, 100, 200, 500, 1000)     # stats: lists asked for up to these many places are shown together


def sizes(db, platform, since, banded=False):
    """The reads of collectors that ask for a list in one request, by places asked for, over the days after `since`:
    what they came back as, and for the ones fetched afresh the matches listed, how far back the oldest was and
    how long the client took (the middle answer: up to that many seconds, None: longer than the last step).
    `banded`: by SIZE_BANDS instead (lists are asked for by the page, up to 50 sizes), with the smallest and the
    largest number asked for in each."""
    times = ["took_%s" % seconds for seconds in ANSWER_SECONDS] + ["took_more"]
    names = ["handed", "failed", "saved", "fresh", "new", "short", "listed", "reached", "days_back"]
    size = ("CASE %s ELSE asked END" % " ".join("WHEN asked <= %d THEN %d" % (band, band) for band in SIZE_BANDS)
            if banded else "asked")
    out = []
    for row in db.execute("SELECT %s AS size, MIN(asked), MAX(asked), %s FROM size_days WHERE platform = ? AND day > ? "
                          "GROUP BY size ORDER BY size" % (size, ", ".join("SUM(%s)" % name for name in names + times)),
                          (platform, since)):
        entry = dict(zip(["asked", "smallest", "largest"] + names, row))
        if not banded:
            del entry["smallest"], entry["largest"]
        passed, entry["seconds"] = 0, None
        for seconds, count in zip(ANSWER_SECONDS, row[3 + len(names):]):
            passed += count
            if entry["fresh"] and passed * 2 >= entry["fresh"]:
                entry["seconds"] = seconds
                break
        out.append(entry)
    return out


def progress(db, platform, now):
    """How far the server's lists are from being read: lists seen back to the season's start, lists as far back as
    one request goes (a client lists LIST_CAP at most), and lists not read in one request yet (of those, how many
    belong to players in REGULAR or more held matches). Then how many places collectors would be asked for to read
    those once each (as `hand` would ask now), what a listed place took the clients in the last 3 days, and so how many
    hours of client time that is, and how many days at the hours lists took in those 3 days; and the Arena matches not
    held yet that the next WORTH_NEXT of those lists in the order they are handed out should show, a list, and all of
    them together (an estimate: see worths). None where nothing was measured."""
    ceiling = block_limit(db)
    season = get_policy(db)["season_start"]
    counts = dict(db.execute("SELECT back, COUNT(*) FROM players INDEXED BY players_top WHERE platform = ? "
                             "AND back IN (1, 2) GROUP BY back", (platform,)))
    order = worths(db, platform, now)["order"]
    not_back = sum(players for _, _, players in order)
    regulars = sum(players for _, games, players in order if games >= REGULAR)
    places = {"all": not_back * ceiling, "regulars": regulars * ceiling}
    next_worth, taken = 0.0, 0
    for worth, _, players in order:
        number = min(players, WORTH_NEXT - taken)
        next_worth, taken = next_worth + worth * number, taken + number
    # The days timed (reads are timed from this version on), today as far as it has gone.
    timed = db.execute("SELECT day, SUM(took_ms), SUM(listed) FROM size_days WHERE platform = ? AND day >= ? "
                       "GROUP BY day HAVING SUM(took_ms) > 0", (platform, utc_day(now - 2 * 86400))).fetchall()
    took_ms, listed = sum(row[1] for row in timed), sum(row[2] for row in timed)
    days = sum(min(1, (now - date_ms(day) // 1000) / 86400) for day, _, _ in timed)
    a_place = took_ms / 1000 / listed if took_ms and listed else None
    a_day = took_ms / 3600 / 1000 / days if took_ms else None
    hours = {name: round(number * a_place / 3600, 1) if a_place else None for name, number in places.items()}
    return {"reached": counts.get(1, 0), "as_far": counts.get(2, 0),
            "not_back": not_back, "not_back_regulars": regulars,
            "places_left": round(places["all"]), "places_left_regulars": round(places["regulars"]),
            "seconds_a_place": round(a_place, 4) if a_place else None,
            "hours_left": hours["all"], "hours_left_regulars": hours["regulars"],
            "list_hours_a_day": round(a_day, 1) if a_day else None,
            "days_left_regulars": round(hours["regulars"] / a_day, 1) if a_day and hours["regulars"] is not None else None,
            "worth_next": round(next_worth / taken, 1) if taken else None,
            "worth_left": round(sum(worth * players for worth, _, players in order)),
            "season_held": season_held(db, platform, now, season, held_since(db, platform, season))}


def held_text(estimate):
    """season_held's result in words."""
    if not estimate:
        return "not known (too few matches, or not one of China's servers)"
    best, low, high = ("over %.0f%%" % (100 * OVER) if share > OVER else "%.1f%%" % (100 * share) if share < 0.1 else
                       "%.0f%%" % (100 * share) for share in (estimate["best"], estimate["low"], estimate["high"]))
    return "%s%s, an estimate with %s%s%s" % (
        best, " (%s to %s)" % (low, high) if estimate["low"] <= OVER else "", SHARES_VERSION,
        "" if estimate["measured"] else ": a rough one, Arena's share of games is only assumed here",
        "; a new patch's share is provisional" if estimate["provisional"] else "")


def deeper_progress(db, platform, now):
    """Where the deeper windows of a server stand: whether they go out (see deeper_state), how many are waiting, and
    what the next WORTH_NEXT of them in the order they are handed out should show, a window, and all of them (an
    estimate: see worths). None where nothing is waiting."""
    order = worths(db, platform, now)["deeper"]
    waiting = sum(windows for _, _, windows in order)
    next_worth, taken = 0.0, 0
    for worth, _, windows in order:
        number = min(windows, WORTH_NEXT - taken)
        next_worth, taken = next_worth + worth * number, taken + number
    return {"state": deeper_state(db, platform, now), "waiting": waiting,
            "worth_next": round(next_worth / taken, 1) if taken else None,
            "worth_left": round(sum(worth * windows for worth, _, windows in order))}


def deep_windows(db, platform, since):
    """The deeper windows of the days after `since`, by the place they began at: how they came back (see deep_days)."""
    names = ("handed", "failed", "copied", "ignored", "same_first", "fresh", "new", "short", "listed", "reached",
             "days_back", "took_ms")
    return [dict(zip(("begin",) + names, row)) for row in db.execute(
        "SELECT begin, %s FROM deep_days WHERE platform = ? AND day > ? GROUP BY begin ORDER BY begin" % ", ".join(
            "SUM(%s)" % name for name in names), (platform, since))]


def cmd_add_key(db, args):
    key = "as_" + secrets.token_urlsafe(24)
    with db:
        db.execute("INSERT INTO contributors(name, key_hash, created_at) VALUES(?, ?, ?)",
                   (args.name, hash_key(key), int(time.time())))
    print("Key for %s (shown once, only its hash is stored):\n%s" % (args.name, key))


def cmd_set_key(db, args, disabled):
    with db:
        changed = db.execute("UPDATE contributors SET disabled = ? WHERE name = ?", (disabled, args.name)).rowcount
    print("%s: %s" % (args.name, ("switched off" if disabled else "switched on") if changed else "no such contributor"))


COLLECTING = ("collecting", "lists_paused")    # the start of the states an install says while it collects (lists_paused:
                                                # only matches, as League or the PC is short of memory)
ADMIN_ANSWERS = ("admin", "admin_no", "admin_declined")    # the end of a detail: the administrator question's answer
STOPS = ("closed", "stopped", "error")                       # states an install says as it stops


def newcomer(db, contributor, created):
    """How far one install got (see newcomers)."""
    steps = db.execute("SELECT at, state, detail FROM contributor_history WHERE contributor_id = ? ORDER BY at, rowid",
                       (contributor,)).fetchall()
    seen = db.execute("SELECT seen_at, state, detail, version FROM contributor_seen WHERE contributor_id = ?",
                      (contributor,)).fetchone()
    first_match, matches = db.execute("SELECT MIN(received_at), COUNT(*) FROM games WHERE contributor_id = ?",
                                      (contributor,)).fetchone()
    said = [detail.split(".") for _, _, detail in steps]
    answers = [word for words in said for word in words if word in ADMIN_ANSWERS]
    found = next((word for words in said for word in words if word.startswith("found_")), None)
    # When it began collecting, and whether it was still collecting COLLECTING_HOURS later: each time it said it was
    # collecting lasts until it said something else, or, for the last thing it said, until it was last seen.
    began, lasted = None, False
    for number, (at, state, _) in enumerate(steps):
        if state.startswith(COLLECTING):
            began = at if began is None else began
            until = steps[number + 1][0] if number + 1 < len(steps) else (seen[0] if seen else at)
            lasted = lasted or until - began >= COLLECTING_HOURS * 3600
    last = steps[-1] if steps else None
    stopped = last is not None and last[1].replace("_fast", "") in STOPS
    before = next((step for step in reversed(steps) if step[1].replace("_fast", "") not in STOPS), None)
    return {"signed_up": created, "version": seen[3] if seen else "", "admin": answers[-1] if answers else None,
            "found": found, "first_match": first_match, "matches": matches, "began": began, "lasted": lasted,
            "last": last[1:] if last else None, "stopped": stopped, "before": before[1:] if before else None,
            "last_seen": seen[0] if seen else None}


def newcomers(db, now, days):
    """How far the installs that signed up in the last `days` days got: whether they answered the administrator
    question (the last answer they told), found the League client (and by which step), sent a first match, and were
    still collecting COLLECTING_HOURS after they began; what they said last, and before they stopped. By name."""
    return {name: newcomer(db, contributor, created) for contributor, name, created in db.execute(
        "SELECT id, name, created_at FROM contributors WHERE created_at > ? ORDER BY created_at", (now - days * 86400,))}


def funnel(installs):
    """The counts of newcomers (see newcomers), for `relay status` and the top of `ingest.py newcomers`: and of the
    ones that did not last, where they stopped (what they said before they stopped, or last), most common first."""
    gave_up = defaultdict(int)
    for install in installs.values():
        if not install["lasted"]:
            step = install["before"] if install["stopped"] and install["before"] else install["last"]
            gave_up[" ".join(part for part in step if part) if step else "never seen"] += 1
    count = lambda test: sum(1 for install in installs.values() if test(install))
    return {"signed_up": len(installs),
            "admin": {answer: count(lambda install, answer=answer: install["admin"] == answer) for answer in ADMIN_ANSWERS},
            "found_client": count(lambda install: install["found"]),
            "first_match": count(lambda install: install["first_match"]),
            "collecting_an_hour": count(lambda install: install["lasted"]),
            "gave_up_at": dict(sorted(gave_up.items(), key=lambda item: (-item[1], item[0]))[:8])}


def cmd_newcomers(db, args):
    now = int(clock())
    installs = newcomers(db, now, args.days)
    counts = funnel(installs)
    when = lambda moment: time.strftime("%m-%d %H:%M", time.localtime(moment)) if moment else "-"
    print("Installs that signed up in the last %d days: %d" % (args.days, counts["signed_up"]))
    print("  answered the administrator question: yes %d, no or no answer %d, yes but the Windows box was declined %d; "
          "no answer told %d" % (counts["admin"]["admin"], counts["admin"]["admin_no"], counts["admin"]["admin_declined"],
                                 counts["signed_up"] - sum(counts["admin"].values())))
    print("  found the League client: %d" % counts["found_client"])
    print("  sent a first match: %d" % counts["first_match"])
    print("  still collecting %d hour after they began: %d" % (COLLECTING_HOURS, counts["collecting_an_hour"]))
    if counts["gave_up_at"]:
        print("  the others, by what they said last (before closing):")
        for step, number in counts["gave_up_at"].items():
            print("    %3d  %s" % (number, step))
    for name, install in installs.items():
        print("%-16s signed up %s  %-6s admin: %-14s %-15s first match: %s (%d)  collecting from %s%s  last: %s%s, seen %s"
              % (name, when(install["signed_up"]), install["version"] or "-", install["admin"] or "-",
                 install["found"] or "not found", when(install["first_match"]), install["matches"], when(install["began"]),
                 " (an hour and more)" if install["lasted"] else "",
                 " ".join(part for part in install["last"] if part) if install["last"] else "-",
                 " after " + " ".join(part for part in install["before"] if part)
                 if install["stopped"] and install["before"] else "", when(install["last_seen"])))


def cmd_keys(db, args):
    if args.history:
        who = db.execute("SELECT id FROM contributors WHERE name = ?", (args.history,)).fetchone()
        if who is None:
            print("%s: no such contributor" % args.history)
            return
        rows = db.execute("SELECT at, state, detail, version FROM contributor_history WHERE contributor_id = ? "
                          "ORDER BY at, rowid", who).fetchall()
        for at, state, detail, version in rows:
            print("%s  %-24s %-8s %s" % (time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(at)), state, version, detail))
        if not rows:
            print("%s: no changes kept" % args.history)
        return
    rows = db.execute("""
        SELECT c.name, c.disabled, COUNT(m.game_id), MAX(m.received_at), s.seen_at, s.state, s.version, s.detail
        FROM contributors c LEFT JOIN games m ON m.contributor_id = c.id
        LEFT JOIN contributor_seen s ON s.contributor_id = c.id GROUP BY c.id ORDER BY c.name""").fetchall()
    when = lambda moment: time.strftime("%Y-%m-%d %H:%M", time.localtime(moment)) if moment else "never"
    for name, disabled, count, last, seen, state, version, detail in rows:
        print("%-24s %-4s %8d matches   last upload: %-16s   last seen: %-16s %s %s%s" % (
            name, "OFF" if disabled else "on", count, when(last), when(seen), state or "", version or "",
            "   why: " + detail if detail else ""))


def cmd_pace(db, args):
    """Print the newest numbers installs sent about their own pace, newest first."""
    rows = db.execute("SELECT p.at, c.name, p.version, p.report FROM contributor_pace p "
                      "JOIN contributors c ON c.id = p.contributor_id WHERE ? IS NULL OR c.name = ? "
                      "ORDER BY p.at DESC, p.rowid DESC LIMIT ?", (args.name, args.name, args.last)).fetchall()
    for at, name, version, text in rows:
        report = json.loads(text)
        count = lambda field: report.get(field, 0)
        times = lambda field: "%d x %d ms (slow %d)" % tuple(report.get(field, [0, 0, 0]))
        lists = "; ".join("lists of %d: %d x %d ms (slow %d), %.3f s a match listed, %d more from the saved copy" % (
            size, answers, middle, slow, middle / 1000 * answers / max(listed, 1), saved)
            for size, answers, middle, slow, listed, saved in report.get("lists", [])) or "no lists"
        print("%s %-16s %-7s %s  %d s: %d requests (%d failed, %d refused), %d at once (most %d); "
              "%s; matches %s; calls to ArenaSweats %s; "
              "paused %d s, at the normal pace after pushback %d s, nothing to read %d s, %d dropped as too old" % (
                  time.strftime("%Y-%m-%d %H:%M", time.localtime(at)), name, version, "fast  " if count("fast") else "normal",
                  count("seconds"), count("requests"), count("failed"), count("refused"), count("flight"), count("most"),
                  lists, times("match"), times("calls"),
                  count("paused"), count("rested"), count("idle"), count("expired")))
        memory = []
        if "memory" in report:
            memory.append("private MB: collector %d, LeagueClient %d, its windows %d" % tuple(report["memory"]))
        if "peak" in report:
            memory.append("at most since the report before: collector %d, LeagueClient %d" % tuple(report["peak"]))
        if "client" in report:
            memory.append("LeagueClient up %d min, and since this collector connected to it %d lists (%d matches listed) "
                          "and %d matches" % tuple(report["client"]))
        if "new" in report:
            memory.append("%d of the matches listed were new" % report["new"])
        if "cpu" in report:
            memory.append("processor time: collector %.1f s, LeagueClient %.1f s" % tuple(ms / 1000 for ms in report["cpu"]))
        if "pc" in report:
            memory.append("PC: %d%% of %d MB RAM in use, at least %d MB left of the %d MB all programs may take" % (
                report["pc"][0], report["pc"][1], report["pc"][3], report["pc"][2]))
        if report.get("ended", [0])[0]:
            memory.append("LeagueClient ENDED %d times (an ending can be a normal close); the look before the latest "
                          "showed: up %d min, %d MB, %d MB left to the PC, %d matches listed, %d of them new" % tuple(
                              report["ended"]))
        if report.get("off", [0, 0])[1]:
            memory.append("%d s of collecting without match lists, for want of memory: %s" % (
                report["off"][0], limits_shown(report["off"][1])))
        if any(report.get("nomem", [])):
            memory.append("NO MEMORY for the program list: %d times for the log, %d to find the client" % tuple(report["nomem"]))
        if memory:
            print("    " + "; ".join(memory))
    if not rows:
        print("No pace numbers received%s." % (" from %s" % args.name if args.name else ""))


def plain(value, most=120):
    """A value from a collector's test, as text that is safe to print."""
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return "".join(c if c.isprintable() else "?" for c in text)[:most]


def cmd_lookup(db, args):
    """Ask one install to look players up by Riot ID, the way its League client's search does (and by PUUID, given
    or found), or print what came back. A one-off test (17 Dec 2026: can the client find a banned account?)."""
    if args.ask:
        who = db.execute("SELECT id FROM contributors WHERE name = ? OR CAST(id AS TEXT) = ?",
                         (args.install, args.install)).fetchone()
        if who is None:
            raise SystemExit("No such install: %s" % args.install)
        puuids = args.puuid or []
        if len(puuids) > len(args.ask) or any(not re.fullmatch(r"[0-9A-Za-z_-]{20,100}", p) for p in puuids):
            raise SystemExit("--puuid: at most one for each --ask, in the same order")
        for number, riot_id in enumerate(args.ask):
            if not re.fullmatch(r"[^#]{1,64}#[^#]{1,16}", riot_id):
                raise SystemExit("Not a Riot ID (name#tag): %s" % riot_id)
        with db:
            db.executemany("INSERT INTO lookups(contributor_id, asked_at, platform, riot_id, puuid) VALUES(?, ?, ?, ?, ?)",
                           [(who[0], int(clock()), args.platform, riot_id, puuids[number] if number < len(puuids) else "")
                            for number, riot_id in enumerate(args.ask)])
        print("Asked install %s to look up %d players on %s with its next work there." % (who[0], len(args.ask),
                                                                                        args.platform))
        return
    for number, install, asked, riot_id, handed, answered, text in db.execute(
            "SELECT id, contributor_id, asked_at, riot_id, handed_at, answered_at, report FROM lookups ORDER BY id"):
        when = lambda at: time.strftime("%Y-%m-%d %H:%M", time.gmtime(at)) + " UTC" if at else "-"
        print("%d install %d %s: asked %s, handed %s, answered %s" % (number, install, riot_id, when(asked), when(handed),
                                                                      when(answered)))
        report = json.loads(text) if text else {}
        if report:
            print("    version %s, server %s, PUUID %s%s" % (plain(report.get("version")), plain(report.get("platform")),
                                                           plain(report.get("puuid")),
                                                           ", stopped: " + plain(report["stopped"])
                                                           if report.get("stopped") else ""))
        for answer in map(as_dict, as_list(report.get("answers"))):
            print("    %s %s in %s s: %s" % (answer.get("status"), str(answer.get("path")).split("?")[0],
                                             answer.get("seconds"), answer.get("body") if args.full else
                                             plain(answer.get("body"), 300)))


def cmd_direct(db, args):
    """Print the latest test of the game's match-history server (see `direct`) of each install and server in the last
    days, newest first, with how many it sent. Reads only (also a database made before tests were kept)."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'direct_tests'").fetchone():
        print("No tests of the game's match-history server received.")
        return
    rows = db.execute(
        "SELECT t.at, c.name, t.version, t.platform, t.report, n.tests FROM direct_tests t "
        "JOIN contributors c ON c.id = t.contributor_id "
        "JOIN (SELECT contributor_id, platform, MAX(at) AS last, COUNT(*) AS tests FROM direct_tests WHERE at > ? "
        "GROUP BY contributor_id, platform) n ON n.contributor_id = t.contributor_id AND n.platform = t.platform "
        "AND n.last = t.at ORDER BY t.at DESC, t.rowid DESC", (int(clock()) - args.days * 86400,)).fetchall()
    for at, name, version, platform, text, tests in rows:
        report = json.loads(text)
        get = lambda part, field: as_dict(report.get(part)).get(field)
        config = "; ".join("%s %s %s%s" % (plain(entry.get("name")), plain(entry.get("status")),
                                           plain(entry.get("host") or "-"),
                                           ":%s" % plain(entry.get("port")) if entry.get("port") else "")
                           + (" (in the table)" if entry.get("in_table") else "")
                           for entry in map(as_dict, as_list(report.get("config")))) or "-"
        print("%s %-16s %-7s %s (%d tests in %d days): region %s %s; the client's settings name: %s; login token %s, "
              "issuer %s, %s characters, %s min left; hosts asked: %s%s" % (
                  time.strftime("%Y-%m-%d %H:%M", time.localtime(at)), name, version, platform, tests, args.days,
                  plain(get("region", "region")), plain(get("region", "locale")), config, plain(get("token", "status")),
                  plain(get("token", "issuer")), plain(get("token", "length")), plain(get("token", "minutes_left")),
                  plain(report.get("hosts")), "; STOPPED: " + plain(report["stopped"]) if report.get("stopped") else ""))
        for entry in map(as_dict, as_list(report.get("requests"))):
            found = ("%s games, queues %s, servers %s, %s players a game, %s fields a player, %s to %s" % tuple(
                plain(entry.get(field)) for field in ("games", "queues", "platforms", "players", "fields", "oldest",
                                                      "newest")) if "games" in entry else "")
            print("    %s %s: %s in %s s, %s bytes (%s unpacked%s)%s%s%s" % (
                plain(entry.get("host")), plain(entry.get("request")), plain(entry.get("status")),
                plain(entry.get("seconds")), plain(entry.get("wire")), plain(entry.get("unpacked")),
                ", " + plain(entry["encoding"]) if entry.get("encoding") else "", ": " + found if found else "",
                " [%s]" % plain(entry["problem"]) if entry.get("problem") else "",
                ": " + plain(json.dumps(entry["body"], ensure_ascii=False), 220) if "body" in entry else ""))
    if not rows:
        print("No tests of the game's match-history server received in the last %d days." % args.days)


def as_dict(value):
    return value if isinstance(value, dict) else {}


def as_list(value):
    return value if isinstance(value, list) else []


def limits_shown(number):
    """The limits that stopped match lists, as "off" in a report gives them."""
    return "+".join(name for bit, name in ((1, "League"), (2, "PC")) if number & bit) or "-"


def pc_reports(db, since):
    """Each install's reports (see note_pace) that arrived after `since`, oldest first: {install: [(arrived, report)]}.
    The same one twice is one: a collector sends a report again when its request got no answer, though it may have
    arrived."""
    reports, seen = defaultdict(list), set()
    for contributor, at, text in db.execute(
            "SELECT contributor_id, at, report FROM contributor_pace INDEXED BY contributor_pace_by_time WHERE at > ? "
            "ORDER BY at, rowid", (since,)):
        if (contributor, text) not in seen:
            seen.add((contributor, text))
            reports[contributor].append((at, json.loads(text)))
    return reports


def mb_per_entry(reports):
    """How many MB LeagueClient's private memory grew for each new match its lists gave, or None. Only reports that
    follow each other about one run of one client are compared, the first with the last, and all such stretches added
    up: the client started at the same time (within SAME_START_SECONDS) and has not run for less time than before, it
    gave no less than before (else the collector was started again), none ended in between, and its lists had given
    something (the first lists take more). None
    with fewer than ENTRY_MIN new matches in them. What else took memory meanwhile, such as its owner using the client,
    is in it."""
    stretches = [[]]
    for at, report in reports:
        if report.get("ended", [0])[0]:
            stretches.append([])
        if all(name in report for name in ("memory", "client", "new")) and report["memory"][1] and report["new"]:
            numbers = report["client"] + [report["new"]]        # (the first: the minutes it has run)
            point = (at - 60 * numbers[0], numbers, report["memory"][1])
            before = stretches[-1][-1] if stretches[-1] else point
            if abs(point[0] - before[0]) > SAME_START_SECONDS or any(now < then for now, then in zip(numbers, before[1])):
                stretches.append([])
            stretches[-1].append(point)
    ends = [(stretch[0], stretch[-1]) for stretch in stretches if stretch]
    entries = sum(last[1][-1] - first[1][-1] for first, last in ends)
    return sum(last[2] - first[2] for first, last in ends) / entries if entries >= ENTRY_MIN else None


def pc_numbers(reports):
    """What an install's reports (see pc_reports) say about its PC (see cmd_pcs). None: not sent, or not known."""
    sent = lambda name: [report[name] for _, report in reports if name in report]
    newest = lambda name, place: sent(name)[-1][place] if sent(name) else None
    most = lambda name, place, choose: choose((numbers[place] for numbers in sent(name)), default=None)
    latest = next((report for _, report in reversed(reports) if "memory" in report), {})
    timed = [report for _, report in reports if "cpu" in report and report.get("seconds")]
    seconds = sum(report["seconds"] for report in timed)
    met = 0
    for _, number in sent("off"):
        met |= number
    matches = [numbers for numbers in sent("match") if numbers[0]]
    ended = [(at, report) for at, report in reports if report.get("ended", [0])[0]]
    last_at, last = ended[-1] if ended else (None, {})
    return {
        "collector": newest("memory", 0), "collector_peak": most("peak", 0, max),
        "client": newest("memory", 1), "client_peak": most("peak", 1, max),
        "ram": newest("pc", 1), "left": most("pc", 3, min),
        "new": latest.get("new") if latest and latest["memory"][1] else None,     # (League is closed: no run of it)
        "mb_per_entry": mb_per_entry(reports),
        "endings": [(at, report["ended"][0]) for at, report in ended] if sent("ended") else None,
        # The latest ending: when it was told, the minutes it had run, its MB, the PC's MB left, listed, new.
        "ending": (last_at, *last["ended"][1:3], last["ended"][3] if "pc" in last else None, *last["ended"][4:])
        if ended else None,
        "no_memory": sum(map(sum, sent("nomem"))) if sent("nomem") else None,
        "off": (sum(seconds for seconds, _ in sent("off")), met) if sent("off") else None,
        "cpu": [sum(report["cpu"][place] for report in timed) / 10 / seconds if seconds else None for place in (0, 1)],
        "match": [statistics.median(numbers[place] for numbers in matches) if matches else None for place in (1, 2)]}


def pc_warnings(numbers):
    """What to look at in an install's pc_numbers, in words."""
    highest = lambda *names: max((numbers[name] for name in names if numbers[name] is not None), default=0)
    endings = numbers["endings"] or []
    most = max((sum(count for at, count in endings if 0 <= at - start < WARN_ENDINGS_HOURS * 3600)
                for start, _ in endings), default=0)
    return [text for wrong, text in (
        (numbers["left"] is not None and numbers["left"] < WARN_PC_LEFT_MB,
         "only %s MB of PC memory left (under %d)" % (numbers["left"], WARN_PC_LEFT_MB)),
        (highest("client", "client_peak") > WARN_CLIENT_MB,
         "LeagueClient used %d MB (over %d)" % (highest("client", "client_peak"), WARN_CLIENT_MB)),
        (highest("collector", "collector_peak") > WARN_COLLECTOR_MB,
         "the collector used %d MB (over %d)" % (highest("collector", "collector_peak"), WARN_COLLECTOR_MB)),
        ((numbers["no_memory"] or 0) >= WARN_NO_MEMORY,
         "no memory to read the list of programs, %s times" % numbers["no_memory"]),
        (most >= WARN_ENDINGS, "LeagueClient ended %d times within %d hours (an ending can be a normal close)" % (
            most, WARN_ENDINGS_HOURS))) if wrong]


PC_ROW = "%-16s %-8s %9s %12s %7s %6s %7s %6s %6s %6s %11s %11s %9s  %s"


def cmd_pcs(db, args):
    """Print how the PCs and League clients of the installs heard from lately are doing, and what to look at."""
    if args.days < 1:
        raise ValueError("--days must be 1 or more")
    now = int(clock())
    since = now - args.days * 86400
    reports, warnings = pc_reports(db, since), []
    shown = lambda *values: "/".join("-" if value is None else value if isinstance(value, str) else "%d" % round(value)
                                     for value in values)
    part = lambda value, digits: None if value is None else "%.*f" % (digits, value)
    when = lambda moment: time.strftime("%m-%d %H:%M", time.localtime(moment))
    installs = db.execute("SELECT c.id, c.name, s.version FROM contributor_seen s JOIN contributors c "
                          "ON c.id = s.contributor_id WHERE s.seen_at > ? ORDER BY c.name", (since,)).fetchall()
    print("Installs heard from in the last %d days: %d. Memory in MB; -: not sent (an older version), or not known." % (
        args.days, len(installs)))
    if installs:
        print(PC_ROW % ("", "", "collector", "LeagueClient", "PC", "least", "new", "MB a", "League", "no", "lists off",
                        "processor %", "match ms", ""))
        print(PC_ROW % ("install", "version", "now/peak", "now/peak", "RAM", "left", "matches", "new", "ended", "memory",
                        "min:limit", "coll/League", "mid/slow", "the latest ending"))
    for contributor, name, version in installs:
        numbers = pc_numbers(reports[contributor])
        ending = numbers["ending"]
        print((PC_ROW % (
            name, version or "-", shown(numbers["collector"], numbers["collector_peak"]),
            shown(numbers["client"], numbers["client_peak"]), shown(numbers["ram"]), shown(numbers["left"]),
            shown(numbers["new"]), shown(part(numbers["mb_per_entry"], 2)),
            shown(None if numbers["endings"] is None else sum(count for _, count in numbers["endings"])),
            shown(numbers["no_memory"]), shown(numbers["off"] and "%d:%s" % (
                numbers["off"][0] // 60, limits_shown(numbers["off"][1]))),
            shown(*(part(share, 1) for share in numbers["cpu"])), shown(*numbers["match"]),
            "%s: had run %d min, %d MB, %s MB of PC memory left, %d matches listed, %d new" % (
                (when(ending[0]),) + ending[1:3] + (shown(ending[3]),) + ending[4:]) if ending else "")).rstrip())
        warnings += ["%s: %s" % (name, warning) for warning in pc_warnings(numbers)]
    print("An ending can be a normal close: nobody can tell a crash from somebody closing League.")
    print("Warnings:" if warnings else "Warnings: none")
    for warning in warnings:
        print("  " + warning)


def cmd_purge(db, args):
    """Remove every match one contributor sent. They become wanted again, so other collectors re-fetch them."""
    with db:
        who = db.execute("SELECT id FROM contributors WHERE name = ?", (args.name,)).fetchone()
        if who is None:
            print("%s: no such contributor" % args.name)
            return
        db.execute("INSERT OR IGNORE INTO wanted(platform, game_id) SELECT platform, game_id FROM games "
                   "WHERE contributor_id = ?", who)
        db.execute("DELETE FROM other_queues WHERE (platform, game_id) IN (SELECT platform, game_id FROM games "
                   "WHERE contributor_id = ?)", who)
        removed = db.execute("DELETE FROM games WHERE contributor_id = ?", who).rowcount
        db.execute("DELETE FROM contributor_days WHERE contributor_id = ?", who)
    print("Removed %d matches that %s sent. They will be fetched again by other collectors." % (removed, args.name))


def cmd_queues(db, _args):
    """Add to other_queues the held matches of another queue than Arena's that arrived before it was there, from the
    records still held here (each record is emptied KEEP_SHIPPED_DAYS after the rankings server confirmed it), then
    show how many of each queue are held. Running it again changes nothing."""
    checked, found = 0, []
    for platform, game_id, payload in db.execute("SELECT platform, game_id, payload FROM games WHERE length(payload) > 0"):
        checked += 1
        queue = queue_of(json.loads(zlib.decompress(payload)))
        if queue != ARENA_QUEUE:
            found.append((platform, game_id, queue))
    with db:
        added = sum(db.execute("INSERT OR IGNORE INTO other_queues VALUES(?, ?, ?)", row).rowcount for row in found)
    print("Checked the %d records still held here: %d of another queue than Arena's (%d), %d of them added now."
          % (checked, len(found), ARENA_QUEUE, added))
    rows = db.execute("SELECT platform, queue, COUNT(*) FROM other_queues GROUP BY 1, 2 ORDER BY 1, 2").fetchall()
    print("Held, not counted as held of the season: " + (", ".join(
        "%s queue %s: %d" % (platform, "none" if queue is None else queue, count) for platform, queue, count in rows)
        or "none"))


def cmd_stats(db, _args):
    now = int(clock())
    platforms = [row[0] for row in db.execute(
        "SELECT DISTINCT platform FROM players UNION SELECT DISTINCT platform FROM wanted "
        "UNION SELECT DISTINCT platform FROM given_up ORDER BY 1")]
    for platform in platforms:
        def one(sql, *args):
            return db.execute(sql, (platform,) + args).fetchone()[0] or 0
        print("%s" % platform)
        print("  matches held:      %d (%d received in the last 24 hours)" % (
            one("SELECT COUNT(*) FROM games WHERE platform = ?"),
            one("SELECT COUNT(*) FROM games WHERE platform = ? AND received_at > ?", now - 86400)))
        print("  matches to fetch:  %d (%d given up on)" % (
            one("SELECT COUNT(*) FROM wanted WHERE platform = ?"),
            one("SELECT COUNT(*) FROM given_up WHERE platform = ?")))
        print("  players known:     %d (%d never read; of the others, %d due to be read again now)" % (
            one("SELECT COUNT(*) FROM players WHERE platform = ?"),
            one("SELECT COUNT(*) FROM players WHERE platform = ? AND checked_at = 0"),
            one("SELECT COUNT(*) FROM players WHERE platform = ? AND checked_at > 0 AND due_at <= ?", now)))
        state = progress(db, platform, now)
        print("  lists read in one request: %d back to the season's start, %d as far back as one request goes (a client "
              "lists %d at most); %d not read in one request yet (%d of them of players in %d or more held matches)" % (
                  state["reached"], state["as_far"], LIST_CAP, state["not_back"], state["not_back_regulars"], REGULAR))
        if state["seconds_a_place"]:
            print("  to read those once each: about %.0f client hours at %.3f s a listed match; %.0f for those players, "
                  "%.1f days at the %.1f client hours a day lists took in the last 3 days" % (
                      state["hours_left"], state["seconds_a_place"], state["hours_left_regulars"],
                      state["days_left_regulars"], state["list_hours_a_day"]))
        else:
            print("  to read those once each: %d listed matches at most, %d for those players (no list read in the "
                  "last 3 days was timed)" % (state["places_left"], state["places_left_regulars"]))
        if state["worth_next"] is not None:
            print("  what they should show (an estimate): about %.1f Arena matches not held yet a list for the next %d "
                  "handed out, %d in all of them" % (state["worth_next"], WORTH_NEXT, state["worth_left"]))
        print("  the season held: %s" % held_text(state["season_held"]))
        for day, pages, places, lists, failed, saved, back, seen, held, new in db.execute(
                "SELECT day, pages, places, lists, failed, saved, back, seen, held, new FROM read_days "
                "WHERE platform = ? AND day >= ? ORDER BY day", (platform, utc_day(now - 2 * 86400))):
            print("  lists read %s: %d (%d failed, %d answered from a saved copy) for %d asked with %d places; "
                  "%d reached the season's start; Arena matches they showed: %d, %d held already, %d not seen before"
                  % (day, lists, failed, saved, pages, places, back, seen, held, new))
        deeper = deeper_progress(db, platform, now)
        print("  deeper windows (the places of a list after what its first read listed): %s; %d waiting%s" % (
            {"on": "on", "off": "off for every server (policy --deeper off)",
             "stopped": "STOPPED on this server: most of those answered in the last %d days did not give the places "
                        "asked for (more than %d%% of %d or more); they go out again once those days have passed" % (
                            DEEPER_JUDGE_DAYS, 100 * DEEPER_STOP_SHARE, DEEPER_STOP_MIN)}[deeper["state"]],
            deeper["waiting"], "; what they should show (an estimate): about %.1f Arena matches not held yet a window "
            "for the next %d handed out, %d in all of them" % (deeper["worth_next"], WORTH_NEXT, deeper["worth_left"])
            if deeper["worth_next"] is not None else ""))
        for window in deep_windows(db, platform, utc_day(now - 3 * 86400)):
            fresh = max(window["fresh"], 1)
            print("  windows from place %d (3 days): %d handed out, %d failed, %d the client's copy of other places, %d "
                  "not the places asked for (%d of those two said they began there), %d read; those listed %.0f matches "
                  "each (%d fewer than asked: the list's end), back %.0f days (%d to the season's start), with %.1f new "
                  "Arena matches each, %.1f s each" % (
                      window["begin"], window["handed"], window["failed"], window["copied"], window["ignored"],
                      window["same_first"], window["fresh"], window["listed"] / fresh, window["short"],
                      window["days_back"] / fresh, window["reached"], window["new"] / fresh,
                      window["took_ms"] / 1000 / fresh))
        for size in sizes(db, platform, utc_day(now - 3 * 86400), banded=True):
            fresh = max(size["fresh"], 1)
            print("  lists of %s places (3 days): %d handed out, %d failed, %d from the client's saved copy, %d fetched "
                  "afresh; those listed %.0f matches each (%d fewer than asked), back %.0f days (%d to the season's "
                  "start), with %.1f new Arena matches each; the middle answer took %s" % (
                      size["largest"] if size["smallest"] == size["largest"] else "%d-%d" % (
                          size["smallest"], size["largest"]),
                      size["handed"], size["failed"], size["saved"], size["fresh"], size["listed"] / fresh,
                      size["short"], size["days_back"] / fresh, size["reached"], size["new"] / fresh,
                      "up to %d s" % size["seconds"] if size["seconds"] else "over %d s" % ANSWER_SECONDS[-1]))
    if not platforms:
        print("Nothing received yet.")
    relay = relay_status(db, now)
    print("Relay: %d matches waiting for the rankings server; last pull %s, last confirmed %s%s" % (
        relay["waiting"], *(time.strftime("%Y-%m-%d %H:%M", time.localtime(relay[name])) if relay[name] else "never"
                            for name in ("last_export_at", "last_ack_at")),
        "; UPLOADS PAUSED: " + relay["uploads_paused"] if relay["uploads_paused"] else ""))
    print("Event games asked for first: %d not received yet; list last sent %s" % (
        relay["urgent_not_held"], time.strftime("%Y-%m-%d %H:%M", time.localtime(relay["last_urgent_at"]))
        if relay["last_urgent_at"] else "never"))
    rules = get_policy(db)
    print("Policy: %s, season starts %s UTC" % (
        {name: rules[name] for name in ("enabled", "delay", "fast", "fast_delay", "fast_flight", "direct", "message")},
        time.strftime("%Y-%m-%d", time.gmtime(rules["season_start"] / 1000))))
    print("Collectors that read a list in one request are asked for up to %d matches of it (policy --block); deeper "
          "windows are %s (policy --deeper)" % (block_limit(db), "off" if deeper_off(db) else "on"))


TRIAL_STATES = {"off": "off", "on": "on", "done": "done (every wait has ended)",
                "stopped": "STOPPED by itself (more than %d%% of its answers were unclear)" % (100 * TRIAL_OTHER_SHARE)}
REPEAT_GAPS = (5, 6, 7, 8, 10, 15, 20, 30, 60, 360, COPY_SECONDS // 60)    # repeats: up to these many minutes together


def show_answers(rows):
    """Print how clients answered these repeats: rows of (outcome, gap in s, took_ms, listed, new, failed, restarted).
    Those after a possible restart of League are only counted: its copies were gone then, so they say nothing."""
    def spread(numbers, unit):
        numbers = sorted(number / unit for number in numbers if number is not None)
        return "%.1f-%.1f (middle %.1f)" % (numbers[0], numbers[-1], numbers[len(numbers) // 2]) if numbers else "?"
    for outcome, label in (("fresh", "fresh"), ("copy", "from the copy"), ("other", "other")):
        of = [row for row in rows if row[0] == outcome]
        clear = [row for row in of if not row[6]]
        line = "    %-13s %4d" % (label, len(of))
        if clear:
            line += ": gaps %s min, answers %s s" % (spread([row[1] for row in clear], 60), spread([row[2] for row in clear], 1000))
        if outcome == "fresh" and clear:
            line += "; %d entries, %d matches no list had shown" % (sum(row[3] for row in clear), sum(row[4] for row in clear))
        if outcome == "other" and of:
            line += "; %d failed" % sum(row[5] for row in of)
        if len(of) > len(clear):
            line += "; %d after a possible restart of League (not in the other numbers)" % (len(of) - len(clear))
        print(line)


def cmd_repeats(db):
    """Print how clients answered when an install read a list again (see note_read), and the trial (see trial_read)."""
    now = int(clock())
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'repeat_trial'").fetchone():
        print("Nothing kept yet: the service has not been restarted on this version.")
        return
    counts, columns = trial_counts(db, now), "took_ms, listed, new, failed, restarted"
    print("The trial of repeat reads (policy --repeat-trial) is %s.\nGaps are from report to report. A read is reported "
          "up to a few minutes after it, so the client's own gap may be a little shorter or longer; in the trial it is "
          "always longer than the wait." % TRIAL_STATES[trial_state(db, counts)])
    for wait, count in counts.items():
        print("  %d minutes: %d handed out: %d fresh, %d from the copy, %d other, %d still out, %d expired with no "
              "answer%s" % (wait, count["handed"], count["fresh"], count["copy"], count["other"], count["out"],
                            count["expired"], "" if wait_open(count) else " (ended)"))
        show_answers(db.execute("SELECT outcome, answered_at - earlier_at, %s FROM repeat_trial WHERE wait = ? AND "
                                "outcome IS NOT NULL" % columns, (wait,)).fetchall())
    for name, reads in db.execute("SELECT c.name, COUNT(*) FROM repeat_trial t JOIN contributors c ON "
                                  "c.id = t.contributor_id GROUP BY c.id ORDER BY 2 DESC, 1"):
        print("  %s: %d reads of the trial" % (name, reads))
    rows = db.execute("SELECT outcome, gap, %s FROM repeats WHERE earlier_saved = 0 AND at >= ?" % columns,
                      (now - KEEP_REPEAT_DAYS * 86400,)).fetchall()
    left_out = db.execute("SELECT COUNT(*) FROM repeats WHERE earlier_saved IS NOT 0").fetchone()[0]
    print("Other repeats in the last %d days: %d, and %d not shown (their earlier read is not known, or came from the "
          "copy, which is older than the gap says)" % (KEEP_REPEAT_DAYS, len(rows), left_out))
    least = 0
    for most in REPEAT_GAPS:
        of = [row for row in rows if least * 60 <= row[1] < most * 60 or (most == REPEAT_GAPS[-1] and row[1] >= most * 60)]
        if of:
            print("  gaps of %d-%d minutes: %d" % (least, most, len(of)))
            show_answers(of)
        least = most


def deeper_off(db):
    """Whether policy --deeper off has switched deeper windows off for every server."""
    return dict(db.execute("SELECT name, value FROM settings WHERE name = 'deeper'")).get("deeper", "1") != "1"


def cmd_policy(db, args):
    if args.repeat_trial == "on" and (args.deeper == "off" or (args.deeper is None and deeper_off(db))):
        raise ValueError("the trial of repeat reads needs deeper windows, which are off (policy --deeper on)")
    if args.block is not None and not PAGE <= args.block <= LIST_CAP:
        raise ValueError("--block must be between %d and %d (no client lists more)" % (PAGE, LIST_CAP))
    season = date_ms(args.season_start) if args.season_start else None
    if args.fast_delay is not None and not 0 <= args.fast_delay <= 60:
        raise ValueError("--fast-delay must be between 0 and 60 seconds")
    if args.fast_flight is not None and not 1 <= args.fast_flight <= 100:
        raise ValueError("--fast-flight must be between 1 and 100")
    for name, (_, least, most) in MEMORY_LIMITS.items():
        if getattr(args, name) is not None and not least <= getattr(args, name) <= most:
            raise ValueError("--%s must be between %d and %d (MB)" % (name.replace("_", "-"), least, most))
    with db:
        before, block = get_policy(db)["season_start"], block_limit(db)
        signups, fast = {"on": 1, "off": 0}.get(args.signups), {"on": 1, "off": 0}.get(args.fast)
        deeper, direct_on = {"on": 1, "off": 0}.get(args.deeper), {"on": 1, "off": 0}.get(args.direct)
        for name, value in (("enabled", args.enabled), ("delay", args.delay), ("message", args.message),
                            ("season_start", season), ("signups", signups), ("fast", fast), ("direct", direct_on),
                            ("fast_delay", args.fast_delay), ("fast_flight", args.fast_flight), ("deeper", deeper),
                            *((name, getattr(args, name)) for name in MEMORY_LIMITS)):
            if value is not None:
                db.execute("INSERT OR REPLACE INTO settings VALUES(?, ?)", (name, str(value)))
        if args.block is not None and args.block != block:
            # In force from the next request for work. Lists whose reads failed are tried again at once, with the
            # new number. With more allowed, the lists that one request listed fewer of than that are read in one
            # request again, which goes further back.
            db.execute("INSERT OR REPLACE INTO settings VALUES('block', ?)", (str(args.block),))
            db.execute("UPDATE players SET fails = 0 WHERE fails > 0 AND back != 1")
            again = read_again(db, depth_below=args.block) if args.block > block else 0
            print("Collectors are now asked for up to %d matches of a list in one request%s." % (
                args.block, "; %d match lists will be read again in one request" % again if again else ""))
        trial = 0 if deeper == 0 else {"on": 1, "off": 0}.get(args.repeat_trial)      # (off with the windows it reads)
        if trial is not None:
            db.execute("INSERT OR REPLACE INTO settings VALUES('repeat_trial', ?)", (str(trial),))
            stop_unclear_trial(db, int(clock()))
        print("The trial of repeat reads is %s." % TRIAL_STATES[trial_state(db, trial_counts(db, int(clock())))])
        if season is not None and season < before:
            # Lists were only read back to the old date. Every list read so far is due again at once, and is
            # asked for everything since the new date.
            changed = db.execute("UPDATE players SET read_to = 0, back = 0, deep = 0, due_at = MIN(due_at, ?) "
                                 "WHERE checked_at > 0", (int(clock()),)).rowcount
            print("The season now starts earlier: %d match lists will be read again back to the new date." % changed)
        if season is not None and season > before:
            # A window that begins at or before the new date can show nothing of the season: its list has been read
            # back to the date (as in take_window). The ones handed out now end the same way when they are reported.
            now = int(clock())
            ended = db.execute("UPDATE players SET back = 1, deep = 0, deep_key = 0, deep_due = ?, deep_fails = 0 "
                               "WHERE deep > 0 AND deep_to > 0 AND deep_to <= ? AND leased_until < ?",
                               (now, season, now)).rowcount
            print("The season now starts later: %d match lists have already been read back to the new date." % ended)
    print("Policy: %s, new installs %s; up to %d matches of a list in one request; deeper windows %s; match lists stop "
          "when LeagueClient uses %d MB, or less than %d MB is left to the PC" % ((
              get_policy(db), "can sign up" if signups_open(db) else "cannot sign up", block_limit(db),
              "off" if deeper_off(db) else "on") + tuple(
                  get_policy(db).get(name, default) for name, (default, _, _) in MEMORY_LIMITS.items())))


def cmd_export(db, args):
    """Write the held matches as JSON lines, oldest first. Records already passed on to the rankings server
    and emptied here are not included: the rankings server keeps every match (ClickHouse collector_matches)."""
    count = emptied = 0
    sql, values = "SELECT payload FROM games", []
    if args.platform:
        sql, values = sql + " WHERE platform = ?", [args.platform]
    with gzip.open(args.out, "wt", encoding="ascii") as out:
        for (payload,) in db.execute(sql + " ORDER BY created_ms", values):
            if not payload:
                emptied += 1
                continue
            out.write(zlib.decompress(payload).decode() + "\n")
            count += 1
    print("Wrote %d matches to %s" % (count, args.out) +
          (" (%d more are held only by the rankings server)" % emptied if emptied else ""))


def relay_export(db, limit, out, now):
    """Write the next `limit` matches waiting for the rankings server, oldest first, one JSON object a line.
    Nothing is taken off the queue here: that waits for the rankings server's `ack`."""
    rows = db.execute("SELECT o.seq, o.platform, o.game_id, g.created_ms, g.received_at, g.contributor_id, g.payload "
                      "FROM outbox o JOIN games g ON g.platform = o.platform AND g.game_id = o.game_id "
                      "ORDER BY o.seq LIMIT ?", (limit,))
    count = 0
    for seq, platform, game_id, created, received, contributor, payload in rows:
        if not payload:
            raise RuntimeError("queued match %s %s has no record" % (platform, game_id))
        out.write(json.dumps({"seq": seq, "platform": platform, "game_id": game_id, "created_ms": created,
                              "received_at": received, "contributor": contributor,
                              "payload": base64.b64encode(payload).decode("ascii")}) + "\n")
        count += 1
    with db:
        db.execute("INSERT OR REPLACE INTO settings VALUES('relay_export_at', ?)", (str(now),))
    return count


def relay_ack(db, seqs, now):
    """The rankings server holds these matches (it checked them after storing them). Take them off the queue,
    then empty the records confirmed more than KEEP_SHIPPED_DAYS ago. Returns (taken off, emptied)."""
    taken = 0
    db.execute("BEGIN IMMEDIATE")
    with db:
        for start in range(0, len(seqs), 500):
            chunk = seqs[start:start + 500]
            marks = ",".join("?" * len(chunk))
            keys = db.execute("SELECT platform, game_id FROM outbox WHERE seq IN (%s)" % marks, chunk).fetchall()
            db.executemany("INSERT OR REPLACE INTO shipped VALUES(?, ?, ?)", [key + (now,) for key in keys])
            taken += db.execute("DELETE FROM outbox WHERE seq IN (%s)" % marks, chunk).rowcount
        if seqs:
            # Queued matches whose record was purged since (see `purge`) can never be sent; drop them too.
            db.execute("DELETE FROM outbox WHERE seq <= ? AND NOT EXISTS (SELECT 1 FROM games g "
                       "WHERE g.platform = outbox.platform AND g.game_id = outbox.game_id)", (max(seqs),))
        db.execute("INSERT OR REPLACE INTO settings VALUES('relay_ack_at', ?)", (str(now),))
    emptied = 0
    while True:
        db.execute("BEGIN IMMEDIATE")   # in small steps, so uploads never wait long
        with db:
            keys = db.execute("SELECT platform, game_id FROM shipped WHERE shipped_at < ? LIMIT 2000",
                              (now - KEEP_SHIPPED_DAYS * 86400,)).fetchall()
            db.executemany("UPDATE games SET payload = x'' WHERE platform = ? AND game_id = ?", keys)
            db.executemany("DELETE FROM shipped WHERE platform = ? AND game_id = ?", keys)
        emptied += len(keys)
        if len(keys) < 2000:
            return taken, emptied


def valid_urgent(game):
    return (isinstance(game, dict) and isinstance(game.get("platform"), str) and PLATFORM_RE.fullmatch(game["platform"])
            and is_int(game.get("game_id"), 1, 2 ** 53) and isinstance(game.get("players"), list)
            and len(game["players"]) <= MAX_URGENT_PLAYERS
            and all(isinstance(puuid, str) and PUUID_RE.fullmatch(puuid) and puuid.strip("0-") for puuid in game["players"]))


def relay_urgent(db, games, now):
    """The rankings server's list of ArenaSweats Events games it is waiting for, with their players. It replaces the
    last list. Until a game is held here it is handed out before any other match, and its players' lists before any
    other list (see `work`). Returns (matches, players) on the list."""
    keys = {(game["platform"], game["game_id"]) for game in games}
    players = {(game["platform"], game["game_id"], puuid) for game in games for puuid in game["players"]}
    db.execute("BEGIN IMMEDIATE")
    with db:
        # Matches and players still on the list keep when they were last handed out.
        db.executemany("DELETE FROM urgent_games WHERE platform = ? AND game_id = ?",
                       set(db.execute("SELECT platform, game_id FROM urgent_games")) - keys)
        db.executemany("DELETE FROM urgent_players WHERE platform = ? AND game_id = ? AND puuid = ?",
                       set(db.execute("SELECT platform, game_id, puuid FROM urgent_players")) - players)
        db.executemany("INSERT INTO urgent_games(platform, game_id, until) VALUES(?, ?, ?) "
                       "ON CONFLICT(platform, game_id) DO UPDATE SET until = excluded.until",
                       [key + (now + URGENT_KEEP_SECONDS,) for key in sorted(keys)])
        db.executemany("INSERT OR IGNORE INTO urgent_players(platform, game_id, puuid) VALUES(?, ?, ?)", sorted(players))
        db.executemany("INSERT OR IGNORE INTO players(platform, puuid, due_at) VALUES(?, ?, ?)",
                       sorted({(platform, puuid, now) for platform, _, puuid in players}))
        db.execute("INSERT OR REPLACE INTO settings VALUES('relay_urgent_at', ?)", (str(now),))
    return len(keys), len(players)


def relay_status(db, now):
    """How the relay and the collectors are doing, for the health check."""
    values = dict(db.execute("SELECT name, value FROM settings WHERE name LIKE 'relay_%'"))
    first = db.execute("SELECT g.received_at FROM outbox o JOIN games g ON g.platform = o.platform "
                       "AND g.game_id = o.game_id ORDER BY o.seq LIMIT 1").fetchone()
    # Only from indexes: the matches themselves are far more than the server keeps in memory, and reading them all took
    # minutes (9 Dec 2026, 1.6 million matches, 8 GB), longer than the health check and the rankings server wait.
    hourly, senders = defaultdict(lambda: [0] * 24), defaultdict(lambda: (set(), set()))
    for platform, received_at, contributor in db.execute(
            "SELECT platform, received_at, contributor_id FROM games INDEXED BY games_by_arrival WHERE received_at > ?",
            (now - 86400,)):
        hourly[platform][min(23, max(0, (now - received_at) // 3600))] += 1     # (0: one that arrived since `now`)
        senders[platform][1].add(contributor)
        if received_at > now - 3600:
            senders[platform][0].add(contributor)
    platforms = {}
    for platform, held in db.execute("SELECT platform, COUNT(*) FROM games GROUP BY platform").fetchall():
        newest = db.execute("SELECT MAX(received_at) FROM games INDEXED BY games_by_arrival WHERE platform = ?",
                            (platform,)).fetchone()[0]
        platforms[platform] = {"held": held, "last_received_at": newest, "hourly_newest_first": hourly[platform],
                               "senders_last_hour": len(senders[platform][0]),
                               "senders_last_day": len(senders[platform][1])}
    # What list reads found: the last 7 days' counts; for each day played how many of its matches turned up in lists
    # read in those 7 days (at least SETTLED_SECONDS after they were played) and how many of those were held; and the
    # reads of those 7 days by how many places were asked for (see `sizes`).
    since = utc_day(now - 7 * 86400)
    reads = defaultdict(lambda: {"days": [], "played": [], "sizes": []})
    names = ("day", "pages", "places", "lists", "failed", "saved", "listed", "back", "seen", "held", "new")
    for row in db.execute("SELECT platform, %s FROM read_days WHERE day > ? ORDER BY day" % ", ".join(names), (since,)):
        reads[row[0]]["days"].append(dict(zip(names, row[1:])))
    for (platform,) in db.execute("SELECT DISTINCT platform FROM deep_days WHERE day > ?", (since,)).fetchall():
        reads[platform]                 # (a server with deeper windows read is shown even without other reads)
    for platform in list(reads):
        reads[platform]["sizes"] = sizes(db, platform, since)
        reads[platform]["progress"] = progress(db, platform, now)
        reads[platform]["deeper"] = dict(deeper_progress(db, platform, now), windows=deep_windows(db, platform, since))
    for platform, played, seen, held in db.execute(
            "SELECT platform, played, SUM(seen), SUM(held) FROM seen_days WHERE day > ? GROUP BY platform, played "
            "ORDER BY played", (since,)):
        reads[platform]["played"].append({"day": played, "seen": seen, "held": held})
    policy = get_policy(db)
    return {"now": now, "season_start": policy["season_start"], "collecting": policy["enabled"], "fast": policy["fast"],
            "signups": signups_open(db), "waiting": db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0],
            "oldest_waiting_received_at": first[0] if first else None,
            "last_export_at": int(values["relay_export_at"]) if "relay_export_at" in values else None,
            "last_ack_at": int(values["relay_ack_at"]) if "relay_ack_at" in values else None,
            "last_urgent_at": int(values["relay_urgent_at"]) if "relay_urgent_at" in values else None,
            "urgent_not_held": db.execute(
                "SELECT COUNT(*) FROM urgent_games u WHERE u.until > ? AND NOT EXISTS "
                "(SELECT 1 FROM games g WHERE g.platform = u.platform AND g.game_id = u.game_id)", (now,)).fetchone()[0],
            "uploads_paused": backlog_full(db), "platforms": platforms, "reads": reads,
            "arena_shares": {"version": SHARES_VERSION, "fingerprint": shares_fingerprint()},
            "installs_seen": {label: dict(db.execute(
                "SELECT state, COUNT(*) FROM contributor_seen WHERE seen_at > ? GROUP BY state", (now - seconds,)))
                for label, seconds in (("last_hour", 3600), ("last_day", 86400))},
            "newcomers": dict(funnel(newcomers(db, now, NEWCOMER_DAYS)), days=NEWCOMER_DAYS)}


def cmd_relay(db, args):
    """The rankings server pulls matches with this, over SSH, using a key that may run nothing else
    (see server/README.md). The request is the arguments, or else SSH_ORIGINAL_COMMAND:
      export N   the next N matches waiting (at most RELAY_BATCH), oldest first, one JSON object a line
      ack        standard input is {"seqs": [...]}: those matches are safely held by the rankings server
      status     how the relay and the collectors are doing, as JSON
      urgent     standard input is {"games": [{"platform", "game_id", "players": [PUUIDs]}, ...]}: the ArenaSweats
                 Events games the rankings server is waiting for, replacing the last list; collectors are asked
                 for them, and their players' lists, before anything else
    """
    words = args.request or os.environ.get("SSH_ORIGINAL_COMMAND", "").split()
    now = int(clock())
    if len(words) == 2 and words[0] == "export" and words[1].isdigit() and 1 <= int(words[1]) <= RELAY_BATCH:
        relay_export(db, int(words[1]), sys.stdout, now)
    elif words == ["ack"]:
        seqs = json.loads(sys.stdin.read(10 * 1024 * 1024)).get("seqs")
        if not isinstance(seqs, list) or len(seqs) > RELAY_BATCH or not all(is_int(seq, 1, 2 ** 62) for seq in seqs):
            raise ValueError("ack expects {\"seqs\": [up to %d numbers]}" % RELAY_BATCH)
        taken, emptied = relay_ack(db, sorted(set(seqs)), now)
        print(json.dumps({"taken": taken, "emptied": emptied}))
    elif words == ["status"]:
        print(json.dumps(relay_status(db, now)))
    elif words == ["urgent"]:
        body = json.loads(sys.stdin.read(10 * 1024 * 1024))
        games = body.get("games") if isinstance(body, dict) else None
        if not isinstance(games, list) or len(games) > MAX_URGENT or not all(valid_urgent(game) for game in games):
            raise ValueError("urgent expects {\"games\": [up to %d {\"platform\", \"game_id\", \"players\": "
                             "[up to %d PUUIDs]}]}" % (MAX_URGENT, MAX_URGENT_PLAYERS))
        matches, players = relay_urgent(db, games, now)
        print(json.dumps({"games": matches, "players": players}))
    else:
        raise ValueError("relay expects: export N | ack | status | urgent")


def main(argv=None):
    parser = argparse.ArgumentParser(description="ArenaSweats collector ingest: admin commands.")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="run a development server (use gunicorn in production)")
    serve.add_argument("--port", type=int, default=8870)
    for name, text in (("add-key", "create a contributor and print their upload key"),
                       ("disable-key", "stop accepting a contributor's uploads"),
                       ("enable-key", "accept a contributor's uploads again"),
                       ("purge", "delete every match a contributor sent")):
        commands.add_parser(name, help=text).add_argument("name")
    keys_parser = commands.add_parser("keys", help="list contributors")
    keys_parser.add_argument("--history", metavar="NAME", help="what one install said it was doing, each change")
    newcomers_parser = commands.add_parser("newcomers", help="how far the installs that signed up lately got")
    newcomers_parser.add_argument("--days", type=int, default=NEWCOMER_DAYS, help="signed up in the last N days "
                                  "(default %d)" % NEWCOMER_DAYS)
    commands.add_parser("stats", help="show what is held and what is waiting to be read")
    commands.add_parser("queues", help="note the held matches of other queues than Arena's (1750) that arrived before "
                                       "this version, and count them: they are not counted as held of the season")
    commands.add_parser("repeats", help="show how clients answered when an install read a list again, and the trial of "
                                        "such reads (reads only: changes nothing)")
    pace_parser = commands.add_parser("pace", help="show the numbers installs sent about their own pace")
    pace_parser.add_argument("name", nargs="?", help="only this contributor's")
    pace_parser.add_argument("--last", type=int, default=20, help="how many of the newest to show (default 20)")
    pcs_parser = commands.add_parser("pcs", help="how helpers' PCs and League clients are doing, and what to look at "
                                     "(only reads the database)")
    lookup_parser = commands.add_parser("lookup", help="ask an install to look players up the way its League client's "
                                        "search does (--ask), or print what came back")
    lookup_parser.add_argument("install", nargs="?", help="the install's name or number (with --ask)")
    lookup_parser.add_argument("--ask", action="append", metavar="NAME#TAG", help="a Riot ID to look up (repeat)")
    lookup_parser.add_argument("--puuid", action="append", help="the PUUID of each --ask in turn, if known (repeat)")
    lookup_parser.add_argument("--platform", default="HN1", help="the server the players are on (default HN1)")
    lookup_parser.add_argument("--full", action="store_true", help="print the answers whole (as kept)")
    direct_parser = commands.add_parser("direct", help="the latest test of the game's match-history server of each "
                                        "install and server (only reads the database)")
    direct_parser.add_argument("--days", type=int, default=7, help="tests from the last N days (default 7)")
    pcs_parser.add_argument("--days", type=int, default=2, help="installs heard from in the last N days (default 2; the "
                            "numbers are kept for %d)" % KEEP_PACE_DAYS)
    policy_parser = commands.add_parser("policy", help="show or change what collectors are told")
    policy_parser.add_argument("--on", dest="enabled", action="store_const", const=1, help="collectors may collect")
    policy_parser.add_argument("--off", dest="enabled", action="store_const", const=0, help="all collectors pause")
    policy_parser.add_argument("--delay", type=float, help="slowest pace to ask for, in seconds per request")
    policy_parser.add_argument("--fast", choices=("on", "off"),
                               help="whether collectors whose user turned fast mode on may use it (off: normal pace)")
    policy_parser.add_argument("--fast-delay", type=float, metavar="SECONDS",
                               help="fast mode's shortest gap between requests (default %g; collectors never go "
                                    "under their own floor whatever this says: 0.4 s up to 0.3.8, 0.2 s since)" % DEFAULT_FAST_DELAY)
    policy_parser.add_argument("--fast-flight", type=int, metavar="N",
                               help="how many requests fast mode may have on their way at once (default %d; "
                                    "collectors never go above 4 whatever this says)" % DEFAULT_FAST_FLIGHT)
    policy_parser.add_argument("--league-memory", type=int, metavar="MB",
                               help="collectors after 0.3.11 stop reading match lists when LeagueClient uses this much "
                                    "private memory (default %d, from %d to %d)" % MEMORY_LIMITS["league_memory"])
    policy_parser.add_argument("--pc-memory", type=int, metavar="MB",
                               help="... or when less than this is left of the memory all programs on the PC may take "
                                    "(default %d, from %d to %d)" % MEMORY_LIMITS["pc_memory"])
    policy_parser.add_argument("--direct", choices=("on", "off"),
                               help="whether collectors in fast mode test the game's match-history server now and "
                                    "then (0.3.14 on; see `direct`) and read match lists from it (0.3.15 on); on "
                                    "until switched off")
    policy_parser.add_argument("--message", help="short message shown to every collector ('' to clear)")
    policy_parser.add_argument("--signups", choices=("on", "off"),
                               help="whether new installs can get their own key automatically")
    policy_parser.add_argument("--season-start", metavar="YYYY-MM-DD",
                               help="nothing from before this UTC date is asked for or kept")
    policy_parser.add_argument("--deeper", choices=("on", "off"),
                               help="whether collectors from 0.3.11 on are handed deeper windows of lists (the places "
                                    "after what a list's first read listed); off: none, for every server")
    policy_parser.add_argument("--repeat-trial", choices=("on", "off"),
                               help="the trial of repeat reads: an install may be handed a list's next deeper window a "
                                    "few minutes after it read the one before, in place of another window (see "
                                    "repeats; off until it is switched on, and with --deeper off)")
    policy_parser.add_argument("--block", type=int, metavar="N",
                               help="the most matches of a list a collector is asked for in one request (default and "
                                    "most %d: no client lists more; %d: one page, as before 0.3.8)" % (LIST_CAP, PAGE))
    relay_parser = commands.add_parser("relay", help="for the rankings server's SSH key: export N | ack | status | urgent")
    relay_parser.add_argument("request", nargs="*")
    export_parser = commands.add_parser("export", help="write the held matches to a .jsonl.gz file")
    export_parser.add_argument("out")
    export_parser.add_argument("--platform", help="only this server's matches, for example OC1")
    args = parser.parse_args(argv)

    if args.command == "repeats":
        with contextlib.closing(connect_read_only()) as db:
            cmd_repeats(db)
        return 0

    if args.command == "serve":
        app.run(host="127.0.0.1", port=args.port)
        return 0
    db = connect_read_only() if args.command in ("pcs", "direct") else connect()
    handlers = {"add-key": cmd_add_key, "keys": cmd_keys, "newcomers": cmd_newcomers, "purge": cmd_purge,
                "stats": cmd_stats, "queues": cmd_queues, "pace": cmd_pace, "pcs": cmd_pcs, "direct": cmd_direct,
                "lookup": cmd_lookup,
                "policy": cmd_policy, "export": cmd_export, "relay": cmd_relay,
                "disable-key": lambda d, a: cmd_set_key(d, a, 1), "enable-key": lambda d, a: cmd_set_key(d, a, 0)}
    try:
        handlers[args.command](db, args)
    except sqlite3.IntegrityError:
        print("A contributor with that name already exists.")
        return 1
    except ValueError as error:
        print("Not understood: %s" % error)
        return 1
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
