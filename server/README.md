# Collector ingest

`ingest.py` tells collectors what to read and receives the matches they send. It is a
separate process with its own SQLite file, so load here cannot slow the website.

Live at `https://arenasweats.lol/collector/` on the website server.

## How it works

- **Collectors are trusted.** Each install has its own key, which it gets from
  `POST /v1/register` the first time it runs (at most 10 a day per internet address, as many homes
  in China share one, and 500 a day in all; `policy --signups off` closes sign-ups). Keys can also be made by hand with
  `add-key`. The first copy of a match is kept and the match is never asked for again. There
  is no second opinion.
- **No match is fetched twice.** A collector reports which Arena matches it saw in a
  player's match list. Those not held go on a "wanted" list and are handed out, each to one
  collector at a time for 15 minutes. If that collector disappears, the match goes to
  another. A collector never takes on work while its owner is playing, sends what it has
  the moment a game starts, and drops work it held past the 15 minutes. A match nobody
  could fetch after 6 tries is set apart and not asked for again.
- **Nothing from before the season.** Lists are read back to the season's start only, and
  an older match that is sent anyway is not kept. The start is 2026-10-09 UTC until
  changed with `policy --season-start`. Moving it earlier makes every list read so far due
  again at once, back to the new date.
- **A list is read in one request, and the first request decides how much of it a client
  gives.** Measured on a real League client (OC1, 25 Nov 2026): the first request for a
  player's match list decides how many of their latest matches (all modes together) that
  client will give. Asked for 20, 50, 100 or 200, it listed 20, 50, 100 and 200, going back
  to mid-October for 100. It keeps a copy and answers every later request for that player
  from the copy, in under 0.2 s, whatever places are asked for, also minutes later. A list
  fetched afresh took about 0.25 s for each match listed. So reading a page of 20 and then
  the next page, as collectors did up to 0.3.7, never got past the first 20: on HN1, of the
  51,865 reads that went on past the first page, 51,619 found nothing there, and the extra
  pages were 31% of all client requests until 25 Nov (156,600 of 510,000).
  - **A Tencent client lists 200 at most.** Measured on 27 Nov 2026 from the live endpoint:
    asked for 540-1,000, every read fetched afresh listed 200 at most (HN1 asked for 740: 131
    reads, 26,200 listed; HN10 asked for 1,000: 97 reads, 19,400; TJ100 asked for 540: 39
    reads, 7,592). With the first request fixing the client's copy, no request from the top
    of a list reads further back than its latest 200 matches (all modes). So nobody is asked
    for more (`LIST_CAP`), and no list is handed out again to be read further back from the
    top (the `back` 3 of 26 Nov is gone; the lists left at it became 2, or 0 when their read
    listed fewer than 200). Further back, see the deeper windows below.
  - A collector from 0.3.8 on says the most it can ask for in one request (`block`: 200;
    1,000 from 0.3.9) and how many lists it has room for (`lists`). Each list it is handed
    says how many matches to ask for (`count`). A collector up to 0.3.7 is handed one page
    of 20, as before.
  - `policy --block N` sets the most any collector is asked for (200, which is also the
    most it can be; a setting made before 27 Nov above that counts as 200). It is in force
    from the next request for work, with no restart: `--block 20` is one page for everybody
    again. Raising it has the lists that one request listed fewer matches of read in one
    request again (by another install), which goes further back.
  - How many are asked for. Every listed match costs the volunteer's client about 0.08 s,
    whatever its mode:
    - a list never read in one request: all one request gives (the block: 200);
    - a list read in one request before: what should have come in since its last read and
      half as many again, 20 at least.
  - Only a read whose oldest match is from before the season counts as back to the
    season's start (`back` 1). Any other read in one request is as far back as one request
    goes (`back` 2, with how many it listed in `depth`), except one answered from the client's
    copy with fewer matches than asked for. That is how a helper's own list is answered: at
    start the collector asks for the latest 20 of its own account, to learn its server, and the
    client keeps those 20. Their matches count, but the list is still to be read in one request
    (`back` 0), by any other install at once and by this one after a day. (Before, it was taken
    for read, 20 deep; on 30 Nov 2026 one list was recorded like that, on TJ100, and it stays
    so.) A helper who is alone on a server still gets no further than those 20, as each start
    asks for them again. A read of 200 whose matches are all newer than the last read stays at
    2 too: no request reaches the ones in between. A shorter one is read in one request again
    (`back` 0), by another install. A client
    answers every later request for a list from the copy it made at the first, so a list
    is not handed for a read in one request to the install that read it last for a day
    (`COPY_SECONDS`: that also keeps a list a collector up to 0.3.7 read as a page of 20 off
    that install's client). A failed read, an empty list, or an answer from the client's
    saved copy (10 matches or more in under 0.3 s) is no read at all: it is tried again
    after 10 minutes, then 20, 40 and so on (and that install keeps away from it for a day).
  - While a client keeps its copy of a list it cannot fetch that list again, not even for
    what is new; only another collector can. How long it keeps it is not known (at least 7
    minutes on OC1; a copy of 25 Nov was gone on 27 Nov, after League had restarted).
    `size_days` (below) shows what clients give, how long they take and how often a copy
    answers.
- **Deeper windows: the places of a list after its latest 200.** Measured on one OC1 client
  (27 Nov 2026), the first request for a player may start at any place: a first request for
  places 200-399 gave that player's matches 200-399 (July to September), 400-599 gave
  February to July, 100-299 September to November; asked for 0-399 it gave 200. The answer
  names the places it holds (`gameIndexBegin`, `gameIndexEnd`: those of the request that
  made the copy, 0-399 there). Every later request for that player got that same copy
  (asked for 0-199 after 200-399: 200-399 again). **Whether a Tencent client starts where it
  is asked to has not been measured**; the counts below show it once windows go out.
  - A first read in one request that listed all it was asked for (200) and did not reach
    the season's start gives the list a deeper window: the next 200 places (200-399). Its
    read gives the next (400-599), and so on, until one reaches the season's start (the list
    is then seen back to it, `back` 1), lists fewer than asked for (the list's end) or would
    start past place 2,000 (`MAX_DEPTH`). A read from the top whose places were all newer
    than the read before (200 asked for) starts them again after it, as the places further
    down have moved by the matches played since; so does a first read done again.
  - Only collectors from 0.3.11 on are handed windows: they say so (`"windows": 1`) and read
    from the place they are told (`begin`); 0.3.10 and earlier read from the top whatever the
    place, and are handed what they were before.
  - A window never goes to an install whose League client holds a copy of that list: every
    install that reported a read of it, or an answer from its copy, in the last day
    (`COPY_SECONDS`; the `copies` table), nor to its last reader. So with few installs on a
    server a list's next window can wait a day for one whose client has not read it.
    (The trial of repeat reads, below, is the one exception, and it is off until switched on.)
  - Windows are ranked with first reads, by what they should show (`worths`, below), in step
    3; lists due again still go first.
  - The collector says which places its client said its answer holds (`window`) and whether
    they are other places than the ones asked for (`cached`): the client's copy from an
    earlier request (another first place, or more places). Its Arena matches are wanted all
    the same. The endpoint takes an answer as:
    - a read: the places asked for, and further back than the read before;
    - the client's copy of other places, answered at once: no read, nothing held against the
      list, and another install is handed it;
    - not the places asked for: other places fetched afresh (the client did not start where
      it was asked to), or the places asked for but no further back than the read before. No
      read; it is tried again after 10 minutes, 20, 40 and so on, like a failure.
  - **Windows stop by themselves** on a server where, of the windows answered in the last 2
    days (UTC, today too), at least 20 and more than half were the client's copy or not the
    places asked for (`DEEPER_STOP_MIN`, `DEEPER_STOP_SHARE`, `DEEPER_JUDGE_DAYS`). Once
    those days have passed with none answered, windows go out again, and the next answers
    tell again. `policy --deeper off` stops them on every server at once (and `on` brings
    them back), with no release.
  - A top read the collector flags as a copy counts as one only when it was answered at once
    (in under 0.3 s): a slow answer was fetched afresh, whatever places it names.
- **Whose list to read next:**
  0. ArenaSweats Events games that the rankings server is waiting for go out before anything
     else, until they are held here, every 5 minutes (one may not have ended yet), however
     many tries that takes. The top of the lists of the players in them is read before
     any other list, each every 10 minutes, until the game is held. Only the rankings
     server's relay key can name these games (`relay urgent`, below); collectors cannot.
  1. Matches on the wanted list go out first, newest first.
     Then hot lists: of players in a match played in the last day that a held match shows, the
     latest played first, at most half of the lists of a request; not read in the last 6 hours
     (`HOT_GAP`), nor by the install that read the list last within a day (unless it reads from
     the game's match-history server, which keeps no copy).
     **HN1 and HN10 follow players through a session** (`SESSIONS`; the other servers keep the
     rules above). Measured there on 16-18 Dec 2026: an Arena match takes 22-30 minutes, 66% of
     its players start another within 5 minutes of its end, and teams are of 3 (36% three who
     play together, 40% two). So:
     - a held match started in the last 2 hours makes one list of each team hot (the lowest player
       id among the team's lists read in one request: the same one each time), however lately it
       was read; it goes out once that match started an hour ago (it and the next one have ended)
       and the list was not read for half an hour, and stays hot after a read while those 2 hours
       last. A match the read shows makes it hot again, so a player who plays on is followed;
     - a list hot from an older match goes out 6 hours after its last read, and only if it was not
       read since that match began;
     - hot lists may fill two thirds of the lists of a request (they found 1.2-1.9 new matches a
       read on 17-18 Dec, the others 0.1-0.4), and may go back to the install that read them last
       after 20 minutes: 44 of 44 reads of the repeat trial, 9.6-15 minutes after the same
       install's read, were fetched afresh;
     - a list whose newest match is more than 2 days old is due again no sooner than that match's
       age (step 4), so quiet players are read less often, never dropped.
     There are far more hot lists on these servers than reads (HN1 reads 300-650 lists an hour;
     its new matches bring about 2,300 players' places an hour), so these rules order the reads
     rather than promise each list its half hour. A replay of the held matches of 16-18 Dec
     (lists read as on those days, same number of reads) put the median from a match's start to
     its arrival at 47 minutes on HN1 (96 before) and 98 on HN10 (130 before); with a fifth fewer
     reads, 83 and 110. The replay leaves out much (outages within an hour, failed reads, the
     matches never held): what was seen on those days was longer (122 and 201 minutes).
  2. Then lists read before that are due again, the most overdue first. They show what was
     played since their last read, so with step 1 new matches keep arriving while older
     ones are caught up on. One place of the 10 handed out per request is kept for step 3,
     and while there is a full load of matches to fetch, only these lists go out. For a
     collector from 0.3.8 on these are the lists read in one request before; the others are
     read in step 3, which shows what is new at their top as well.
  3. Then lists not read in one request yet (never read, or only as a page of 20), and deeper
     windows for collectors from 0.3.11 on, the ones that should show the most Arena matches
     not held yet first (`worths`, judged again every 10 minutes for each server). For a list
     not read in one request yet, what its latest 200 matches should show:
     - how far back 200 matches reach: 200 over the matches a day of the lists read in one
       request of players in about as many held matches (1, 2-3, 4-7, ... 512 or more; the
       middle of 30 or more, else the nearest such band's, else the server's, all servers',
       8 a day), to the season's start at most. Lighter players' lists reach further back:
       on HN1 on 27 Nov 200 matches went back 50 days for players in 32-63 held matches, 39
       for 64-127, 35 for 128-255, 18 for 256-511 and 12 for more;
     - each day in that reach counts for the share of its matches not held yet (from
       `seen_days`, this week's reads; a day not judged takes the nearest judged day
       before it). On HN1 on 27 Nov 6-15 Oct were 12-18% held, 16-31 Oct 23-66%, 1-9 Nov
       71-96% and the days since 91-100%;
     - times the player's Arena matches a day: their held matches spread over the season
       as it is held, but at most 80% of their matches a day (of the matches reads of 200
       listed on HN1 and HN10 on 25-27 Nov, 74-85% were Arena).
     Players are looked up by their held matches, in that order, one index look-up each;
     players in a number of held matches not judged yet come after, the ones in the most
     first. A deeper window is judged the same way: 200 matches back from the oldest match
     its list has shown so far (`deep_to`; for the lists read before 28 Nov, judged from the
     list's pace), at the pace of the deepest part read, each day for its share not held,
     times the player's Arena matches a day as above. Windows alike (the same day, matches a
     day 1, 2-3, 4-7, ..., band of held matches: `deep_key`) are judged together and looked up
     together. Played on a copy of the live players table of 27 Nov (5,808 windows waiting on
     HN1 and HN10 after the change-over), the next 1,000 windows should show about 83 (HN1)
     and 84 (HN10) Arena matches not held yet each, against 38 and 25 for the next 1,000
     first reads; all 2,938 of HN1's about 47 each (139,000 in all). That rests on the share
     of early October held (12-18% on HN1), on 80% of a list being Arena, and on the clients
     giving the places asked for. The first reads judged this way were checked at 6-41 a read
     where 5-39 were found; windows have not been checked: expect fewer.
     A collector up to 0.3.7 cannot see further back than a page and gets the players never
     read, the ones in the most held matches first.
     Until 27 Nov the order was the most held matches first. Under the cap of 200 those are
     the worst first reads: they play the most, so their 200 reach back only 12-17 days,
     which are held already. On 27 Nov such reads found 4.6 (HN1) and 6.2 (HN10) new Arena
     matches each. Played on that day's players table (480,000 players), this order puts
     players in about 60-130 held matches first on HN1 (their 200 reach back 40-52 days),
     where the old one put players in 254-374. Judged the same way, the next 1,000 reads
     hold about 38 (HN1) and 23 (HN10) new matches each, against about 5 under the old order
     on HN1. Checked on the reads of 25-27 Nov, whose paces are known, the way of judging
     gave 6-41 new matches a read where 5-39 were found; judged from held matches alone
     (as for players never read) it gave up to twice what was found. So expect fewer than
     38, but several times what the old order found.
  4. A list is due again when about 10 more Arena matches are expected in it
     (`TARGET_SEEN`), judging by how many its last read showed and how long those took to
     come in: between 1 hour and 30 days later. One that showed no Arena match comes back
     after 30 days. A collector up to 0.3.7 that finds nothing newer than at the last read
     cannot tell whether its client answered from a saved copy: that is not counted as a
     read, and the list is tried again after as long again as since its last read.
- **What the reads found is counted.**
  - `deep_days`, per server, day and the place windows began at: windows handed out, failed,
    answered with the client's copy of other places (`copied`), not the places asked for
    (`ignored`; of those two, `same_first`: the ones whose answer named the place asked for
    as its first, so only its last place differed: if those are many, the client names its
    places otherwise than OC1's does), and read (`fresh`); of those read, the new Arena
    matches they showed, how many listed fewer than asked for (`short`: the list's end), the
    matches listed, how many reached the season's start, how many days back they went and
    how long the client took. `stats` prints three days of it in one line a first place, with
    whether windows go out on that server and how many are waiting; `relay status` gives seven
    days under `reads`, `deeper` (`state`: on, off or stopped; `waiting`; `worth_next`,
    `worth_left` as for first reads; `windows`: one entry a first place).
  - `size_days`, per server, day and number of matches asked for (collectors from 0.3.8
    on): lists handed out, failed, answered from a saved copy, fetched afresh; and of the
    ones fetched afresh how many listed fewer than asked, how many matches they listed, how
    many reached the season's start, how many days back their oldest match was, and how
    long the client took (answers of up to 1, 2, 5, 10, 20, 40, 80 seconds, and longer;
    and all of them together, `took_ms`). They also count the Arena matches those reads
    showed that no list had shown before. `stats` prints three days of it in one line a
    size (sizes up to 20, 100, 200, 500 and 1,000 together, as "lists of 60-100 places"),
    `relay status` seven days under `reads`, `sizes`, one entry a size. Whether a server's
    clients give more than 20 is read off it at once:
    "lists of 200 places: ... 950 fetched afresh; those listed 196 matches each (40 fewer
    than asked), back 31 days" is a client that gives what it is asked for; "listed 20
    matches each (950 fewer than asked)" is one that does not, and then `policy --block 20`
    saves the asking. Many failed: it refuses or times out at that size. Many from the
    saved copy: copies live long, and lists come back to collectors that read them before.
    Once a server is caught up, long lists show few new matches each: then a smaller
    block (60) spares the clients.
  - How far each server's lists are from being read, in `stats` (four lines a server) and
    in `relay status` under `reads`, `progress`: lists seen back to the season's start
    (`reached`), as far back as one request goes (`as_far`), and not read in one request
    yet (`not_back`; of them `not_back_regulars`, of players in 20 or more held matches).
    Then the places collectors would be asked for to read those once each (`places_left`,
    `places_left_regulars`: 200 each at most), what a listed match took the clients in the
    last 3 days (`seconds_a_place`), so the client hours (`hours_left`,
    `hours_left_regulars`), the client hours a day lists took in those 3 days
    (`list_hours_a_day`; only the days with timed reads count, today as far as it has
    gone) and the days the regulars' lists take at that (`days_left_regulars`). Then what
    those reads should show, as step 3 above judges it: the Arena matches not held yet a
    list for the next 1,000 handed out (`worth_next`) and in all of them (`worth_left`). And
    `season_held`, for China's servers: an estimate of the share held of the season's
    Arena matches (`best`, `low` and `high`, 0 to 1), whether Arena's share of games there
    was `measured` (if not, it is a rough estimate), and whether a new patch makes it
    `provisional` (see "How much of the season is held" below). Where nothing was measured
    the value is null.
  - `read_days`, per server and day: lists handed out and the places asked for in them,
    reads reported, failed and from a saved copy, matches listed, lists that reached the
    season's start, the Arena matches shown, and how many of those were held already or
    had not been seen in any list.
  - `seen_days` splits the matches that were at least two days old when a list showed them
    by the day they were played: the share of them held already says how complete that day
    is (it leans high, as the lists read belong to players found through held matches).
- **Out-of-date reports change nothing.** Each list is handed out with a token, and its
  progress is only taken from the report carrying the current token. A report that arrives
  after the list went to someone else still adds the matches it saw to the wanted list,
  but cannot move the list's progress backwards or forwards.

### When a collector stops reading lists for want of memory

A collector after 0.3.11 reads no more match lists when LeagueClient's private memory is 6,144 MB or more
(`league_memory`) or less than 3,072 MB is left to the PC (`pc_memory`: what is left of the memory all programs may take
together, RAM and page file). It checks before each list, by a look at most 5 seconds old. A number it does not have
stops nothing. (Private memory is what Task Manager's Details page calls the commit size. The memory on its Processes
page can be much less.)

- **Matches go on**, the waiting ones and new ones. The next requests for work say there is room for no list
  (`"lists": 0`, which collectors in fast mode have always said when theirs are full), so only matches are handed out, by
  this endpoint and by the ones before it. With none waiting, it asks again after a minute, as always.
- **Lists handed out before that are dropped, and nothing is reported about them**, so nothing counts as read, failed or
  ended. Only their lease is left (15 minutes from when they were handed out); their due times are unchanged, so
  another install gets them once it runs out. (With one install on a server nobody else can, until it reads lists
  again.) A list on its way is finished and reported. One that a server handed out all the same would be dropped too,
  and with no matches beside it the next request waits a minute, so that it cannot take more and more of them.
- **Lists start again** when neither limit is reached and, after `league_memory`, another LeagueClient runs (another
  start time: it was never seen to give memory back while it ran); after `pc_memory`, at least 4,096 MB (and 1,024 MB
  more than the limit) was left at every look for 2 minutes; after both, both. A new limit does not itself end a stop.
- The list of the account's own latest 20 matches, which shows its server, is read whatever the limits.
- It says so in its state (below), in `off` of its 5-minute report, and in `ingest.py pcs`.
- **Changing them without a release:** `policy --league-memory MB` (3,072-8,192) and `policy --pc-memory MB`
  (2,048-8,192) reach collectors with their next answer (10 minutes at most). A collector uses its own number for a
  missing or wrong one, or one outside these ranges, so nothing here can turn a limit off. Until a limit is changed it is
  not sent. To go back, set the default again. Only collectors after 0.3.11 look at them.

### What the order and the sizes were tried on

`python server/tools/simulate.py` (about half an hour; `--quick` for fewer cases) plays
`ingest.py` itself with made-up collectors on a made-up world of players shaped like HN1's:
how much they play, who queues together, lists that fill with all modes. Each made-up
collector has a League client that behaves as the real one measured on 25 Nov: it gives as
many matches as the first request for a player asks for, answers from its copy after that,
and takes as long as the list is long. Before that it replays the rules until 25 Nov on the
requests HN1's collectors really made on 13-24 Nov and prints the result beside what was
measured, which is how the world was fitted. A small run of it is one of the tests.

#### How many places a read asks for

From 26 Nov first reads were sized to reach back to the season's start, up to 1,000 (played
with `server/tools/sizing.py`, now removed). A Tencent client lists 200 at most (27 Nov, see
above), so a first read asks for all one request gives and there is nothing left to size.

In the made-up world (below; `server/tools/compare.py`, which also plays an older ingest.py:
14 days from 25 Nov, two collectors in fast mode, one request at a time, 0.08 s a match), the
rules until 26 Nov (ingest.py at 6f146eb) against the rules now. Two worlds: the one
fitted on 25 Nov, and one whose regulars play more other modes (15% play only Arena, not 40%),
so that its lists of players in 100 or more Arena matches hold 150, 212, 338, 572 and 936
places back to the season's start (10th to 90th percentile; HN1's measured: 148, 235, 338,
498, 700). Its client gives as many as it is asked for; a Tencent client gives 200 at most, so
the rows of 1,000 do not hold there. (The order of first reads of 27 Nov, step 3 above, was
not played in this table.)

| | client s a new match | season held after 3, 7, 14 days | a new match held after: half, 9 in 10 |
| --- | --- | --- | --- |
| up to 200, until 26 Nov | 4.43 / 4.34 | 55, 72, 97% / 53, 69, 96% | 16 h, 52 h / 18 h, 53 h |
| up to 200, now | 4.29 / 4.15 | 88, 99, 99% / 80, 98, 99% | 6 h, 19 h / 5 h, 20 h |
| up to 1,000, until 26 Nov | 8.79 / 8.79 | 48, 55, 65% / 45, 52, 63% | 39 h, 116 h / 36 h, 117 h |
| up to 1,000, now | 4.34 / 4.19 | 85, 97, 99% / 85, 96, 99% | 12 h, 45 h / 11 h, 38 h |

What it says: the order (the most valuable lists first, lists not read back yet only in step
3) is most of the gain at 200. Raising the policy to 1,000 under the rules until 26 Nov would
have asked nearly every regular for 1,000 places, most of them from before the season. Under
the rules now 1,000 costs about what 200 does per new match and fills the season about as fast;
in this world matches of early October are also in enough shorter lists that reach that far.
Whether the real servers are like that is not known: on HN1, early October was 7-16% held on
26 Nov after 1,400 reads of 200.

#### The tables until 26 Nov

At HN1's size, from 25 Nov, when 42% of the season was held. Four collectors at the normal
pace unless said; a client keeps its copies for an hour unless said (these were played with the
rules until 26 Nov):

| | days until 50%, 80%, 95% of the season is held | held after 30 days | a new match is held after: half of them, 9 in 10 |
| --- | --- | --- | --- |
| rules until 25 Nov | 1.8, 9.5, never | 88% | 11 h, 41 h |
| one page of 20 (collectors up to 0.3.7) | 1.2, 7.5, never | 89% | 3 h, 13 h |
| up to 200 in one request (0.3.8) | 1.5, 6.8, 9.8 | 99% | 7 h, 29 h |
| the same, clients keep copies until restarted, every 3 days | 1.5, 6.8, 9.8 | 99% | 7 h, 29 h |
| the same, and they are never restarted | 1.2, 5.8, 8.2 | 98% | 11 h, 43 h |
| up to 100 | 1.0, 5.0, 9.0 | 99% | 5 h, 20 h |
| up to 60 | 1.2, 5.2, 9.0 | 99% | 4 h, 18 h |
| up to 200, 12 collectors | 0.5, 1.5, 2.0 | 100% | 3 h, 17 h |
| a new server like HN10, one collector in fast mode, one page of 20 | 5.0, 10.0, never | 87% | 3 h, 13 h |
| the same, up to 200 | 4.5, 8.0, 10.2 | 100% | 6 h, 20 h |
| the same, its client never restarted | 4.5, 7.8, 10.0 | 95% | 23 h, 85 h |
| the same, three collectors in fast mode | 1.5, 2.5, 3.0 | 100% | 3 h, 16 h |

What it says, and how far to trust it:

- With one page of 20, a match can only be had while it is among the latest 20 of one of
  its 18 players: 84% of the season on 25 Nov, which is why those lines stop under 90%.
  With 100 or more, every match of the season was still among the latest matches of one of
  its players. That is the made-up world. How much players play other modes was fitted to
  reads of 20 only, so how far back a real list of 200 goes is not known until `size_days`
  shows it (the days back and how many reached the season's start).
- Fetching the matches is most of the work, so the number asked for decides how far back a
  read sees, not how fast the season fills: 60, 100 and 200 fill it about as fast here, and
  1,000 (if a client gave that many) more slowly, with nothing gained. 200 is asked for
  because it is what collectors can ask for and nobody knows yet how far 100 goes back.
- Long lists delay new matches a little while a server is being caught up on, and keep
  collectors busy after that, reading players whose matches are held by then (28 client
  seconds for each new match at the end, against 14 with pages). Then `policy --block 60`
  spares the clients.
- A client that keeps its copies until restarted costs nothing if it restarts every few
  days. One that never restarts cannot read a list twice: with a single collector on a
  server, 93% of the new matches were held, most of them a day late.
- The times are the weakest part. A page of 20 was taken to cost a client 1.7 s (inferred
  from how fast collectors went on the Chinese servers), a match 1.5 s. If a client there
  takes as long for a list as the one measured on OC1 (0.25 s for each match listed, so
  50 s for 200), reading lists becomes most of the work: with lists of 200 the four
  collectors on HN1 need 19 days to 80% and 28 to 95%, and new matches come a day and a
  half late; with lists of 100, 9.5 and 22 days, and 10 hours. One collector in fast mode
  (three lists at once) on a new server is hardly slowed: 14 days to 95%. The middle
  answer time in `size_days` says which it is on the first day; if lists of 200 take over
  20 seconds, `policy --block 100`. (`simulate.py --place-seconds 0.25` plays that.)
- HN1 has about 10,000-11,000 Arena matches a day (0.3% of its match-id counter), not the
  30,000-39,000 that 1% of the counter gives. Only near 11,000 does the replay give the fall
  in new matches per list (4.0 to 1.1) and the age of the matches received (22 days on
  24 Nov) that were measured; at 20,000 it gives 2.5 per list and 2 days. The days of
  12-18 Nov, of which lists read a week later showed 96-100% as held, have 8,500-12,800
  held each. Those lists were pages of 20, so this leans on players who play little; the
  share held in `seen_days`, once lists of 200 are read, is the better measure.

## When an install reads a list again, and the trial of that

A window is not handed to an install whose client may hold a copy of that list, for a day
(`COPY_SECONDS`). On one OC1 client (30 Nov 2026) a copy was gone 5 to 6 minutes after it was
**fetched**, and asking again did not keep it longer. If Tencent's clients do the same, an install
can read a list's blocks one after the other a few minutes apart. That has not been measured: no
install has been handed the block after one it read that day.

**What is kept, always** (it adds no reads):

- `repeats`: one row each time an install reports a list it had reported in the last day: the
  install, its server, the seconds between the two reports, the first places asked for, the places
  the client named, `cached`, how long it took, the matches listed, whether it failed, the matches
  no list had shown, and whether the install said anything in between that may mean League
  restarted (a restart clears the copies). Nothing about whose list it was. Kept for 14 days. A
  report sent again (its token is the same) is not a second read. `earlier_saved` is 1 when the
  earlier answer itself came from the copy, which is then older than the gap says.
- `copy_reads`: what the read behind each row of `copies` was. **It is not a column of `copies`:**
  the version before (5a9d594) writes that table without naming its columns, so with one more it would
  answer every list report with an error, also while it still runs after `git pull`. A row of
  `copy_reads` counts only while its `copy_at` is its `copies` row's `at`. The version before moves
  only that one on, so once it has, the older row is not used.

**The trial** (`policy --repeat-trial on`; off until then). An install that is being handed an
ordinary deeper window is handed one of the trial's **in its place**:

- It is the window that follows on from this install's own read of that list, which was fetched
  afresh, listed all it was asked for, and is what the list's waiting window was set by. Its report
  arrived 6, 10 or 15 minutes ago (`TRIAL_WAITS`), and no more than 4 minutes before that
  (`TRIAL_SPREAD`). Each list has one of these waits, by its hash, and is tried once.
- Never one more read: at most one in an answer, and only instead of a window that was going out.
  **Over time, too, however long a client runs** (`kept_out`): for a day, that install is not handed
  the window the trial read took the place of, as if it had read that. For two days it gets no
  other window of the list it read instead: without the trial, that window would have waited a day
  for this install, and the next one a day more. Others can have both lists all the while.
  - **One helper alone on a server** was never handed more windows than without the trial, at any
    request, in six days with 24 lists of every length tried, nor in 7 random setups with 46
    trial reads (a test, not a proof). With neither rule it got up to 20 more, and with the first
    alone up to 8 more.
  - **With several helpers** the window that is left goes to another of them, so one can get a few
    more windows and another fewer. In 29 random setups with 2-4 helpers on small servers (246
    trial reads), the most any helper was ever ahead was 6 windows (1,200 entries), and the most all
    helpers together were ever ahead was 5.

  This holds when the trial is off as well. (Until 30 Nov it rested on a guess at how many windows
  one run of a client can use up. Production showed that it can be far more: one client listed
  about 100,000 entries or more in one run.)
- Every other limit holds: places a request, the season's start, `MAX_DEPTH`, leases, due times,
  `--deeper`, a server's own stop, collectors that send `windows`, and one server only. Lists that
  are being read or are failing are left out. So is everything an install read since 5 minutes
  before something it said that may mean a restart. (A quick restart does not show: an install
  that has collected checks in every 10 minutes.)
- Limits, counted from the database inside `work`'s write lock, so gunicorn's four workers share
  them: 30 reads handed out for each wait, so 90 in all, and 30 to an install in all. One that got
  no answer counts too: it is not replaced.

What an answer does:

| answer | counted as | the list |
| --- | --- | --- |
| it names the place asked for as its first, not `cached`, took at least 0.3 s and 0.01 s a match listed, and goes further back than the earlier read | `fresh` | read, like any window: its next one waits, or it ends |
| `cached`, in under 0.3 s | `copy` | unchanged; another install can have the window at once |
| anything else (failed, nothing listed, other places, not clear) | `other` | unchanged; another install can have the window at once |

The matches any answer shows are wanted, as always. The trial's reads are never counted in
`deep_days`: they can neither stop a server's windows nor hide that those should stop. An answer
sent twice counts once. An answer that comes after the trial was switched off, or after another
install was handed the list, is still counted, but then changes nothing about the list.

It stops by itself: each wait after 30 answers or 3 copies. All of it stops when more than 25% of
at least 12 answers are `other`. It then stays stopped until it is switched on again (which does
nothing while that is still so). `policy --deeper off` switches it off too, and it does not come
back with `--deeper on`. Its results stay in `repeat_trial` (at most 90 rows, with a hash in
place of the player).

`ingest.py repeats` opens the database read-only. For each wait it shows how many were handed out,
fresh, from the copy, other, still out and expired, with the gaps, answer times, entries and new
matches. It shows the same for the other repeats by gap, and the trial's reads for each install.
Answers after a possible restart are counted but left out of the gaps and times: they say nothing
about the copy.

To switch it on, look, and switch it off:

```
python server/ingest.py policy --repeat-trial on
python server/ingest.py repeats
python server/ingest.py policy --repeat-trial off    # in force from the next request for work
```

`python server/tools/repeat_waits.py` plays the collector and this file with a made-up client that
behaves as the one measured on OC1 (`--help` says how, and what it leaves out): what an unattended
night brings under a limit on list entries, by the order of work and the wait. Nothing it finds is
in force here.

**Before the wait is changed for everyone:** `COPY_SECONDS` is also how long `copies` rows are kept,
and `repeats` only sees a repeat while that row is there. A shorter `COPY_SECONDS` would hide the
longer gaps from the log that has to show whether the new wait is safe. The wait needs a setting of
its own first.

To go back to the version before, first switch it off and **wait 15 minutes** (until no read is
"still out"). The version before does not know the trial's reads: it would take an answer that is
still to come for an ordinary window's, and count it in `deep_days`. Its own tables need nothing
else. To remove the new ones, once the version before runs (they hold nothing else):

```
DROP TABLE copy_reads; DROP TABLE repeats; DROP TABLE repeat_trial;
DELETE FROM settings WHERE name = 'repeat_trial';
```

## What is still checked

Trust covers what a match says, not its size or shape:

- The key is checked before the body is read. Keys are stored only as hashes.
- Limits: 2 MB per request (4 MB after decompression), 50 matches per upload, 300 KB per
  match, 60 requests a minute and 220,000 matches a day per key (a fast-mode collector reads about
  100,000 a day and can never pass 216,000; one at the normal pace about 30,000).
- Uploads wait (503, collectors keep their matches and retry) while more than 300,000 matches are
  waiting for the rankings server or the disk has less than 5 GB free, so a stalled relay or a
  flood cannot fill the disk the website uses.
- Every match must be an Arena record with sane ids, times and participant lists. Others
  are refused with a reason; the collector keeps them and offers them again on its next run.
- `disable-key` stops a contributor. `purge` deletes everything they sent and puts those
  matches back on the wanted list, so other collectors fetch them again.

## Download and last seen

- `https://arenasweats.lol/collector/download/ArenaSweatsCollector.exe` serves the newest release
  straight from the web server (GitHub downloads are unreliable in China). `deploy/fetch_download.sh`
  keeps it equal to the newest GitHub release, checking the release's SHA-256, from the normal
  user's cron every 30 minutes.
- The packaged program asks `GET /latest` (no key) at every start, for its update question. A collector
  after 0.3.11 that shows the administrator question asks just before that question, earlier ones only
  once it was answered. So a `/latest` that nothing follows is a copy somebody closed at one of the
  questions at start. After a yes, the copy started as administrator asks again: two requests.
  (A collector with a window also asks for `GET /dancers/manifest.json` as it opens, while its dancer is
  on: that answers no question either.)
- Nothing makes an update required: there is no oldest version that still works. If a version ever must
  stop collecting, this server has to refuse it, not count on the update.
- Every request records when that install was last seen and what it was doing
  (`X-Collector-State`: starting (signed up, no League client found yet; collectors up to 0.3.7
  say collecting here), collecting, lists_paused (0.3.12 only: collecting matches but no match lists, for want of
  memory; 0.3.13 and later never stop lists for memory, but still report it), paused, waiting_for_client, client_unreachable,
  client_failing, switched_off, after an unexpected error retrying (until it starts over by itself: after
  0.3.11, at most three times a run, after 2, 10 and 30 minutes), and as it stops error or stopped; with `_fast` added when its
  user turned the beta fast mode on, such as collecting_fast). Collectors after 0.3.7 also say
  why they are not collecting (`X-Collector-Detail`), as a short fixed code, never a path, a
  name or an error message:
  - paused: `phase_` and the client's state, such as `phase_endofgame` or `phase_inprogress`,
    or `phase_status_` and the status when the client would not say (0: no answer).
  - waiting_for_client: `no_client` (no LeagueClient program running), with `.launcher` when
    WeGame, TCLS or the Riot Client is running, and `.lock_` and a result when a lockfile was
    found anyway.
  - client_unreachable: `path_seen` or `path_hidden` (whether Windows says where the client
    runs from; hidden when it runs as administrator), then `lock_` and the result for the first
    lockfile found and `cmd_` and the result for the client's command line. Results: `none`
    (nothing found), `login` and the client's status (it answered, nobody logged in yet, such
    as `login404`), `forbidden` (it answered 403: something refuses this program; China's
    anti-cheat may do that to programs it does not know, unconfirmed), `empty` (an empty
    lockfile: the Tencent client leaves it so), `riotclient` (the Riot Client's lockfile, not
    the League client's), `badfile` (another lockfile without a port and password), `refused`
    (nothing listening: a lockfile left from an earlier start), `reset`, `tls`, `denied`,
    `gone`, `oserror`, `failed`. `path_hidden.lock_none.cmd_none` or
    `path_seen.lock_empty.cmd_none` means Windows does not let a normal program reach the
    client: the collector has to run as administrator.
  - collecting: `found_` and the step of the collector's own search that found the client in
    use: `running` (the running client's folder), `installer` (Windows' list of installed
    programs), `usual` (Riot's or Tencent's records of the install, or a usual place:
    `英雄联盟...`, `LOL` or `League of Legends` in a drive's top, `WeGameApps`, `腾讯游戏`,
    `Program Files`, ...), `scan` (the drives searched), `cmdline` (the client's command line),
    `typed` (only the folder the person typed in led to it). Never the folder itself.
  - lists_paused: the limits that stopped match lists (see "When a collector stops reading lists"): `league_memory`,
    `pc_memory` or both, as `league_memory.pc_memory`.
  - Administrator rights (asked at start), at the end of the waiting_for_client and
    client_unreachable codes and as the detail of starting: `admin` (this copy runs as
    administrator), `admin_no` (asked, and answered no or nothing; or started with
    `--no-admin`), `admin_declined` (answered yes, but Windows' permission box was declined or
    failed). A yes is remembered, so that install's next copies report `admin`.
  - error (the run ended) and retrying (it starts over): `error.`, the kind of error and the collector's
    function it happened in (after 0.3.11, after the one that called it, and with the line there), such as
    `error.keyerror.step.work_round.2431` (the details are in the volunteer's collector.log); stopped:
    `ctrl_c`; closed: `window`, `logoff` or `shutdown` (sent in the seconds Windows gives a
    program whose window is closed).

  Until an install has collected anything, a change is sent at once (at most every 10 seconds),
  so an install that is closed within a minute still shows why. After that, collectors check in
  every 10 minutes, also while paused. `ingest.py keys` shows the last state and detail
  (`why: ...`), and `relay status` reports installs seen in the last hour and day by state.
- Each change of what an install says (state, detail or version) is also kept, with its time, in
  `contributor_history`: the latest 100 changes an install, for 30 days (it was started from what
  each install said last, at the time it was last seen). `ingest.py keys --history NAME` prints one
  install's. `ingest.py newcomers [--days 7]` shows how far the installs that signed up in those
  days got: whether they answered the administrator question (the last answer they told: `admin`,
  `admin_no` or `admin_declined`), found the League client (`found_` and the step), sent a first
  match, and were still collecting an hour after they began (lists_paused counts as
  collecting); and for the others what they said
  last, or before they closed (`closed window` after `waiting_for_client no_client.admin_no`
  is somebody who closed the collector while it waited for a League client it never found).
  `relay status` gives the counts of the last 7 days under `newcomers`: `signed_up`, `admin`
  (each answer), `found_client`, `first_match`, `collecting_an_hour` and `gave_up_at` (what the
  others said last, or before closing, with how many said it; the 8 most common; `never seen`:
  signed up and never got in touch again).
- Every 5 minutes while it collects, a collector newer than 0.3.7 sends a few numbers about its own pace with
  one of its requests (`X-Collector-Pace`): how many requests it made to the League client, how many
  failed or were answered 429, how long the client took to answer (matches, and match lists by the
  number of matches asked for, with how many matches they listed and how many answers came from the
  client's saved copy), how long requests to ArenaSweats took, the seconds it was paused (up to
  0.3.11 without those when League was closed or not answering, so take a report of much more than 300
  seconds as mostly that), at the normal
  pace after the client pushed back in fast mode, or had nothing to read, and how many requests fast mode
  has on their way at once. Nothing but numbers. They are kept for 14 days; `ingest.py pace` shows them.
  A collector after 0.3.11 also sends `off`: the seconds it collected without match lists for want of memory, and the
  limits that did it (1 the League client's, 2 the PC's, 3 both; 0 none), also when that was while it was paused.
  A collector after 0.3.11 makes no new report while one still waits for a request, and sends one whose request got no
  answer once more, after a request without it was answered. (So the same report can arrive twice.) While it waits for
  League it makes a report only after a LeagueClient ended, which goes with its next check-in: 10 minutes at most.
- **What uses up the memory.** A collector after 0.3.11 on Windows adds numbers about the PC to that report (memory in
  whole MB), because ten runs on three installs ended with MemoryError on 26-29 Nov 2026
  (`error.memoryerror.process_table`) and the cause was not proven. They come from the looks it takes every 5 seconds
  at Windows' list of programs and its memory figures. On admin's client (OC1, 30 Nov 2026, not measured on a Tencent
  one) LeagueClient's private memory grew by about 0.45 MB for each match in a list that was new to it, and was never
  seen to fall; matches listed again and full match records added nothing.
  - `memory`: private memory of the collector, of LeagueClient and of its window programs;
  - `peak`: the most private memory of the collector and of LeagueClient at a look since the last report;
  - `new`: of the matches listed (in `client`), the different ones, that no list had given since the collector
    connected to that client: what takes memory. Counted in a fixed 1 MB, so a little too few (0.2% of 30,000, 0.6%
    of 100,000, 1.8% of 300,000, 5.8% of a million), never too many. It starts again when `client` does;
  - `ended`: how often a LeagueClient ended since the last report (also when another had started by the next look),
    and what the look before the latest ending showed: the minutes it had run, its private memory, what was left to the
    PC (as in `pc`; 0 in a report without `pc` is not known), the matches its lists gave and how many were new (0 for
    one the collector never connected to). **An ending can be a normal close:** nobody can tell it from a crash here;
  - `cpu`: processor time of the collector and of LeagueClient since the last report, in ms (1,000 is one core for a
    second). LeagueClient's includes what its owner does in it;
  - `client`: the minutes LeagueClient has run and, since the collector connected to that client, the match lists it
    fetched afresh, the matches they listed and the matches it gave in full. The minutes tell whether two runs of a
    collector used the same client: the second run counts from 0 again, the client does not;
  - `pc`: RAM in use (%), RAM, Windows' commit limit (the most all programs together may take: RAM and page file;
    when something limits the collector to less, such as security software, that limit instead) and the least that
    was left of it at a look (every 5 seconds) since the last report;
  - `nomem`: how often there was no memory to read the list of running programs, for the log (every 5 seconds while
    it runs) and to find the client (only while it is not connected to one). From this version on that no longer ends
    the run, so `memoryerror.process_table` is not reported any more: look for `nomem` instead. This limits the
    damage and is not a fix: whatever used the memory up is still there, and if the PC is out of memory, going on can
    use up more and make the League client or other programs fail too.

  A collector sends these numbers once more at an unexpected error, as they are then (state retrying or error). How to read them,
  over a client's life: if the memory of LeagueClient (or its window programs) grows with the matches listed while
  `pc` left falls to nothing, the client uses the memory up and the collector is a bystander. If the collector's own
  grows, it is the collector. If only what is left falls, it is another program. If much is left while `nomem`
  counts, it is none of these: something else stops the collector from getting memory. If the limit itself is far
  below the PC's RAM, something limits the collector.

### Fast mode and the game's match-history server: `ingest.py direct`

From 0.3.15 a collector in fast mode reads its match lists from the game's own match-history server (SGP) instead of
the League client, whose memory every list fills until League is closed, while `policy --direct` is on (collector.py,
`DirectRead`). From 0.3.16 it fetches the matches it is handed from there too, one at a time by id
(`/match-history-query/v1/products/lol/{PLATFORM}_{gameId}/SUMMARY`, at fast mode's pace), as each one the client gives
also fills its memory on China's servers (about 0.8 MB). From 0.3.17 it does both at the normal pace too (normal mode's
League reached 17-55 GB on China's servers); only fast mode still tests the server (`Probe`). They are turned into the client's shape (`lcu_shape`: each
player's numbers in `stats`, who played in `participantIdentities`); on OC1 every number ArenaSweats uses was the same as
the client's for 21 Arena and Arena Bravery matches (4 Dec 2026), and the server's records also hold numbers the client's
lack (such as `totalHealsOnTeammates`).

- First it asks the client whether the player's match history is public
  (`/lol-summoner/v2/summoners/puuid/{puuid}`, `privacy`). Nothing of a hidden one is read; its report says failed
  (`direct.outcome` "hidden"), and the list then goes to nobody for 7 days (`HIDDEN_SECONDS`).
- Then the player's Arena list (queue 1750), and from 0.4.3 in only about one read in 50 (`BRAVERY_READS`) the Arena
  Bravery list (1740) too: no China list read has had a match of it since the season began,
  each 50 a page from the latest, down to the date handed out, the list's end or 1,000 matches; one request at a time
  and at least 2 s apart, never while a game, queue or champion select is on.
- It says `"direct": 1` in `/v1/work`, which then hands it no deeper windows. Its reports carry `direct` (the Arena
  matches it listed; whether every list read ended, or else the oldest match's time in the one it read least far): `take_report` marks the list read back to the season's
  start (`back` 1) when the oldest says so or the list ended, otherwise `back` 2, and ends its deeper windows. A
  League client keeps no copy of such a list, so it is not in `copies` or `repeats`.
- When the server refuses (429, or the login twice), the client gives no login or does not say whether a history is
  hidden, or 3 reads in a row fail, it reads lists through the client again for an hour. From 0.3.17 it goes at the
  normal pace meanwhile (at fast mode's pace through the client, League grew by 8-13 GB on China's servers), and only
  for 5 minutes (`DIRECT_REST`), or an hour after a 429 (`DIRECT_REFUSED_REST`).
- Its pace reports carry `direct` (see `PACE_GROUPS`) and, from 0.3.16, `direct_matches`.

The test below goes on as before.

From 0.3.14 a collector in fast mode tests the game's own match-history server (SGP), which League's lists come from,
in the background: once a run and again at most every 6 hours, while `policy --direct` is on (it is until switched off;
older collectors ignore it). It changes nothing about how it collects. It is to learn how that server answers on
China's servers before a later version reads lists from it (on OC1, 3 Dec 2026, a list read from there took nothing of
League's memory).

- From the League client: the region, the hosts its settings name (`league_edge`, `player_platform_edge`: host names
  and ports only, and whether each is one of the eight Tencent hosts in collector.py's `SGP_HOSTS`), and of the login
  token only whether it was given, its issuer's host, its length and the minutes until it expires.
- Then at most 6 requests, one at a time and at least 2 s apart, never while a game, queue or champion select is on,
  to the table's host for the account's server and to the one the client names if that is another of the eight
  (nothing else): the account's latest 20 matches, the same Arena only, and 50 Arena matches of a player this
  endpoint handed it to list (and the next 50 when that gave 50); from 0.3.15 only when the client says that player's
  match history is public (`other_privacy`). An expired token is read again once.
- Of each answer: the status, seconds, bytes sent and unpacked, the encoding, and of a page the number of matches,
  the queues and servers seen, players a match, fields a player and the days of its oldest and newest match; of an
  error its first 200 characters, with anything like a token or an id taken out. Never the token, a player id or a
  match id.

It goes to `POST /v1/direct`, which keeps the latest 50 of each install for 30 days (`direct_tests`). `ingest.py direct
[--days 7]` prints the latest of each install and server, with each request on a line of its own (it only reads).

### How helpers' PCs are doing: `ingest.py pcs`

`ingest.py pcs [--days 2]` prints one line for each install heard from in those days, then what to look at. It opens
the database for reading only, and also reads one made by an earlier version. It shows no keys, addresses or player
IDs, only install names. A `-` is a number that install's version does not send, or that is not known.

| column | |
| --- | --- |
| collector, LeagueClient | Private memory (MB) in the newest report, and the most at any look in those days. LeagueClient 0: League was closed. |
| PC RAM, least left | RAM, and the least that was left in those days of the memory all programs together may take (RAM and page file). |
| new matches | What `new` says of the current run of LeagueClient; `-` when League was closed at the newest report. |
| MB a new | How much LeagueClient's private memory grew for each new match. Only reports that follow each other about one run of one client (told by its start, by the minutes it has run and by its endings), and one start of the collector (its counts never go down), are compared, the first with the last; all such stretches are added up. Left out (`-`) with fewer than 1,000 new matches in them. Anything else that took memory meanwhile, such as its owner using the client, is in it. |
| League ended | How often LeagueClient ended. The last column says when the latest ending was told, and what the look before it showed. |
| no memory | How often there was no memory to read the list of programs. |
| lists off | The minutes it collected without match lists, and the limits that did it: `League`, `PC` or both (`-`: none). |
| processor % | Processor time of the collector and of LeagueClient: 100 is one core all the time. |
| match ms | How quickly League answered matches: the middle of the reports' middle times, and of their slow ones. |

The warnings are limits at the top of `ingest.py` (`WARN_...`): less than 3,072 MB of PC memory left, LeagueClient above
6,144 MB, the collector above 200 MB, any time there was no memory for the list of programs, and 2 or more endings of
LeagueClient within 24 hours. They change nothing for any collector.

## Endpoints

| | |
| --- | --- |
| `POST /v1/register` | No key needed. A new install gets its own key (201 `{"key", "name"}`). |
| `GET /v1/policy` | Whether to collect, the pace, whether fast mode is allowed, its shortest gap and how many requests it may have on their way at once, whether fast mode tests and reads lists from the game's match-history server (`direct`), a short message, the season's start. |
| `POST /v1/work` | Takes match-list reports; answers with matches to fetch and lists to read. |
| `POST /v1/games` | `{"games": [...]}`, gzip allowed. Answers with accepted / duplicates / skipped / rejected. |
| `GET /v1/me` | What this install has done, for the collector's own window (below). |
| `GET /dancers/NAME` | No key needed. The collector's dancers: `manifest.json` and the files it names (letters, digits and `_`, then `.dancer`), from `~/arenasweats-collector-dancers` (or `COLLECTOR_DANCERS`). They are never in this repository. |
| `POST /v1/direct` | Fast mode's test of the game's match-history server (above). |
| `POST /v1/messages` | A helper's message to ArenaSweats, with their log if they attached it (see "Messages" below). |
| `GET /v1/messages` | This install's messages and the replies and announcements it can see (below). |
| `/admin/v1/...` | The admin API, for the Discord bot on this machine only, with the admin token (below). |
| `GET /healthz` | No key needed. |

`GET /v1/me` answers, about the install whose key it carries and nobody else's:

| field | |
| --- | --- |
| `days` | 30 entries, oldest first, the last one today (UTC days): `{"day": "2026-11-26", "matches": 412}`, the matches this install sent that day (each counted once, on the day it arrived). |
| `total` | All the matches this install has sent. |
| `best_day` | The most matches this install sent in one day (UTC days), today included. 0 when it sent none. |
| `server` | The server it last asked for work on, a platform code such as `"HN1"`; `null` until it has asked. |
| `season_start` | The season's first day, `"2026-10-09"`. |
| `server_held` | Arena matches (queue 1750) held of that server played since the season began, from every install. Arena Bravery's are held but not counted (see "How much of the season is held"). |
| `server_held_share_estimate` | The best estimate, from 0 to 1, of the share held of that server's Arena matches since the season began (see "How much of the season is held" below). `null` while there are too few matches, and outside China. |
| `server_helpers` | Installs that sent matches of that server in the last 24 hours (this one included). |
| `servers` | China's eight servers, the fewest helpers first: `{"server": "GZ100", "helpers": 0}`, helpers as in `server_helpers`. Platform codes only; the collector names them. |
| `newest_from_us` | The highest id among the replies to this install and the announcements made since it was installed; 0 with none. When it is above the newest the collector has shown, there is something new to read with `GET /v1/messages` (below). |

The install's own numbers come from a count kept as matches arrive (`contributor_days`); the server's
are worked out again every 5 minutes. It may be asked once a minute. The collector's
window shows `total` and `best_day`, and asks no more often than that. What is missing there (an older
server has no `best_day`) is shown as not known.

### Messages

Helpers write to ArenaSweats from the collector's window (MESSAGE ARENASWEATS, up to 1,000 characters, with
"Attach my log"). The ArenaSweats Discord bot, on this machine, posts each message in a private channel only the
admin sees, one thread per install, and sends back what the admin writes in that thread (a reply) or in a second
private channel (an announcement to every collector). All three are rows of `messages`, with ids from one sequence
that is never reused. The bot's side is `systems/collector_messages.py` in ArenaSweats-discord.

For installs, with their own key:

| | |
| --- | --- |
| `POST /v1/messages` | `{"text", "log"}`. `text`: 1 to 1,000 characters once the spaces at either end are taken off (it is kept that way). `log` (optional): at most 60,000 characters; left out, `null` or only spaces means no log. 200 `{"id", "at"}` (`at`: Unix seconds). 400 `{"error"}` for text or a log out of those bounds or not text. At most 10 messages an install a day (UTC): the 11th gets 429 `{"error"}`, with `Retry-After` the seconds to midnight UTC. |
| `GET /v1/messages` | `{"messages": [{"id", "at", "from": "you" or "us", "text"}]}`, oldest first, the newest 50: this install's own messages, the replies to it, and the announcements made since it was installed (its key's `created_at`). Never a log. |

`GET /v1/me` gives `newest_from_us` (above), so a collector asks for `GET /v1/messages` only when that is new.

The admin API is for the Discord bot only. It is off (503 `{"error"}`, which says why) until the file `admin-token`
beside the database holds a token of 32 characters or more (see Deployment). It answers only requests made on
this machine: a request that came through nginx (which adds `X-Real-IP`), or from another address, gets 403. Each
request needs `Authorization: Bearer <token>`, compared in constant time; anything else, an install's
key included, gets 401. An install's key opens nothing under `/admin/`, and the admin token opens nothing else.

| | |
| --- | --- |
| `GET /admin/v1/messages?after=ID` | Helpers' messages with ids above `ID` (0 when left out), oldest first, at most 100: `{"messages": [{"id", "at", "install" (the contributor's id), "name" (the key's name, for `keys --history`), "server" (the server it last asked for work on), "version", "state" (what it said last: `contributor_seen`), "text", "has_log"}]}`; fields not known are `null`. Replies and announcements are never in it. |
| `GET /admin/v1/messages/ID/log` | That message's log, `text/plain; charset=utf-8`. 404 when there is no such helper's message or it has no log. |
| `POST /admin/v1/replies` | `{"install", "text"}`, text 1 to 4,000 characters: shown in that install's collector. 200 `{"id", "at"}`; 400 for a bad install id or text; 404 for an install that does not exist. |
| `POST /admin/v1/announcements` | `{"text"}`, 1 to 4,000 characters: shown in every collector installed before it, none installed later. 200 `{"id", "at"}`. |

Nothing is ever deleted from `messages`. At its limits one install adds at most about 2 MB a day (10 logs of
60,000 characters, up to 3 bytes each).

### How much of the season is held

`season_held` is worked out as on the website (ArenaSweats-webapp `backend/china_season_held.py`),
from this server's own matches, so `GET /v1/me`, the website's China banner and the health
dashboard agree. Every game on a server, of any mode, takes the next match id. So how far the ids
went up on a day, times Arena's share of that day's games, is about how many Arena matches were
played. The share held is the matches held divided by the sum of those days, since the season began.

- **Only Arena's queue (1750) counts as held.** Arena's shares were measured when no other queue was
  collected, and from 0.3.17 (7 Dec 2026) collectors also send Arena Bravery's matches (queue 1740, also
  game mode CHERRY). Those, and any record that names no queue, are listed in `other_queues` as they
  arrive and left out of the count (`held_since`); they still show where the ids stood. The website
  does the same since 8 Dec 2026 (ArenaSweats-webapp 0d80baed: `uniqExactIf(m.game_id, m.queue_id =
  1750)`). The shares, their version and fingerprint did not change. `ingest.py queues` lists them
  per server and queue, and adds the ones that arrived before this version from the records still
  held here (a record is emptied 3 days after the rankings server confirmed it). On 8 Dec 2026 the
  rankings server held 1,305,813 collector records, received 12 Nov to 8 Dec 01:43 UTC, every one of
  queue 1750, so none from before needs adding unless Bravery arrived before this version was live.

- **Arena's share of games** differs by server and patch. It was measured only for HN1 and HN10
  (30 Nov 2026). China's other servers are assumed to be between the two, so their estimate is rough.
  The table here is a copy of the website's `backend/china_arena_shares.py`. Change both together,
  with a new version. `relay status` gives the copy's version and fingerprint (`arena_shares`), and
  the health dashboard's China tab warns when they differ from the website's. A test on each side
  also holds the fingerprint.
- **A new patch:** from `NEXT_PATCH` on (3 Dec 2026, a guess) the last share is used as provisional,
  with a range 35% wider for those days, until the new one has been measured.
- **Ids between matches:** where the ids were at each midnight is read off the held matches either
  side of it, and extrapolated before the first and after the last. The website uses the middle match
  of each hour instead. In 127 comparisons on the real matches (five servers, three times a day,
  15-30 Nov 2026) the two differed by at most 0.06 points, so the rounded figures can differ: 4
  of them did. Matches of the 3 days before the season only help to find where it began.
- **Cost:** on the live database on 30 Nov 2026 (read-only, at a low priority), 33 ms for HN1, plus
  39 ms to count its matches: 72 ms, where it was 120 ms before. (The count asked for MIN and MAX
  together, which went through all its matches.) For the other servers it is 22 to 48 ms, where it was
  2 to 46 ms. On a local copy of the 685,000 matches in memory it is 16 ms for HN1 in all. Only index
  entries and the start of single rows are read, and nothing is locked. `GET /v1/me` works it out
  again every 5 minutes, for each server and process.
- **Until 30 Nov 2026** it was judged by what list reads showed, which lean towards the matches
  already held.

## Commands

```
python server/ingest.py add-key NAME          # prints the key once
python server/ingest.py keys                  # contributors and how much each sent
python server/ingest.py keys --history NAME   # each change of what one install said it was doing
python server/ingest.py newcomers --days 7    # how far the installs that signed up in 7 days got, and where the others stopped
python server/ingest.py disable-key NAME
python server/ingest.py purge NAME
python server/ingest.py policy --season-start 2026-10-09
python server/ingest.py policy --off          # every collector pauses within 10 minutes
python server/ingest.py policy --fast off     # fast-mode collectors go back to the normal pace (--delay)
python server/ingest.py policy --fast-delay 1 # fast mode keeps at least 1 s between requests (default 0.4)
python server/ingest.py policy --fast-flight 2 # fast mode has at most 2 requests on their way at once (default 4, 1 = one at a time)
python server/ingest.py policy --league-memory 5120 --pc-memory 4096 # stop match lists at these limits (MB; see above)
python server/ingest.py policy --signups off  # new installs can no longer get a key
python server/ingest.py policy --block 100    # collectors are asked for at most 100 matches of a list at once (20: a page)
python server/ingest.py policy --deeper off   # no deeper windows of lists for anybody (on: again, unless stopped per server)
python server/ingest.py policy --repeat-trial on   # the trial of repeat reads (off: from the next request for work)
python server/ingest.py repeats               # how clients answered lists they had read before, and the trial (read-only)
python server/ingest.py policy --on --delay 3 --message "thanks!"
python server/ingest.py stats                 # per server: matches held, still to fetch, players to read
python server/ingest.py queues                # held matches of other queues than Arena's (not counted as held)
python server/ingest.py pace                  # the newest pace numbers installs sent (pace NAME --last 50: one install's)
python server/ingest.py pcs --days 2          # memory, processor time and League's endings on helpers' PCs, with warnings
python server/ingest.py direct --days 7       # the latest test of the game's match-history server of each install and server
python server/ingest.py policy --direct off   # fast mode no longer reads lists from or tests that server (on: again)
python server/ingest.py export out.jsonl.gz --platform HN1   # records still held here
python server/ingest.py relay status          # what is waiting for the rankings server, uploads per hour
python server/ingest.py serve                 # development only
```

The database is `server/data/ingest.db`, or the path in `INGEST_DB`.

## Deployment

On the website server, as the normal user:

```
git clone https://github.com/BelugaWhale/arenasweats-collector.git ~/arenasweats-collector
python3.10 -m venv ~/arenasweats-collector-venv        # the server's python3.12 has no venv support installed
~/arenasweats-collector-venv/bin/pip install -r ~/arenasweats-collector/server/requirements.txt
mkdir -m 700 ~/arenasweats-collector-data
```

Then once as root: `sudo bash ~/arenasweats-collector/server/deploy/install.sh`. It installs the
`arenasweats-collector` service (gunicorn on 127.0.0.1:8870, capped at 600 MB and one CPU core),
adds an nginx rate limit and a `/collector/` location, and adds one `include` line to the site
config, which it backs up first and restores if `nginx -t` fails.

Admin commands on the server need the database path:

```
export INGEST_DB=~/arenasweats-collector-data/ingest.db
~/arenasweats-collector-venv/bin/python ~/arenasweats-collector/server/ingest.py stats
```

Updating: `git pull --ff-only` in `~/arenasweats-collector`, then
`sudo bash ~/arenasweats-collector/server/deploy/update.sh` (reinstalls the service and nginx files,
restarts the service, reloads nginx, and puts the nginx files back if nginx rejects them).

Collectors send to `https://arenasweats.lol/collector` unless their `config.json` says otherwise.

The admin API (see "Messages") stays off until there is a token in `~/arenasweats-collector-data/admin-token`
(beside the database). It is read on each request, so making it needs no restart and no root. Once, as the normal
user (it never shows the token):

```
umask 077
python3 -c 'import secrets; print(secrets.token_urlsafe(32))' > ~/arenasweats-collector-data/admin-token
```

The Discord bot needs it as `COLLECTOR_ADMIN_TOKEN` in its own `.env`:
`printf 'COLLECTOR_ADMIN_TOKEN=%s\n' "$(cat ~/arenasweats-collector-data/admin-token)" >> ~/ArenaSweats-discord/.env`.
Without the token the rest works as before.

The per-key request limit is counted per gunicorn worker, so the nginx limit is the real ceiling.

## Certificate

The site's certificate is from Let's Encrypt (certbot, nginx plugin, `/etc/letsencrypt/renewal/arenasweats.lol.conf`;
names arenasweats.lol, www and euw-api; no CAA records). Collectors check it against the roots they carry (0.3.6:
ISRG Root X1 and X2; 0.3.7 adds Root YE and YR and Google's GTS Root R1 and R4) plus the roots Windows holds. Up to 0.3.4 they had
only Windows' roots, and a Windows that has never updated its roots holds none for websites at all (checked on
fresh Windows Server 2019 and 2022 images, the Windows 10 1809 and 21H2 code): only Microsoft's own roots and
old VeriSign ones that no longer issue. So no certificate from any CA is sure to reach a stuck 0.3.4.

**Optional gamble for stuck 0.3.4 installs:** a Google Trust Services certificate whose chain ends at the old
GlobalSign Root CA: of the roots a free certificate can lead to, the one a Chinese PC is most likely to hold
(Baidu's and Taobao's certificates lead to it too). It helps only PCs whose Windows happens to hold it; nobody can
tell how many. Steps, as root:

1. First release 0.3.7 and wait until `ingest.py keys` shows every install seen in the last days on 0.3.7 or
   later. Older collectors on a PC without GlobalSign's or Google's roots would lose the connection.
2. With gcloud, in any Google Cloud project: `gcloud services enable publicca.googleapis.com`, then
   `gcloud publicca external-account-keys create` (gives keyId and b64MacKey; use within 7 days).
3. On the web server:
   ```
   certbot certonly --nginx --non-interactive --agree-tos -m ADMIN_EMAIL --cert-name arenasweats.lol \
     -d arenasweats.lol -d www.arenasweats.lol -d euw-api.arenasweats.lol --key-type ecdsa --force-renewal \
     --server https://dv.acme-v02.api.pki.goog/directory --eab-kid KEY_ID --eab-hmac-key B64_MAC_KEY \
     --preferred-chain "GlobalSign Root CA" --deploy-hook "systemctl reload nginx"
   systemctl reload nginx
   certbot renew --dry-run --cert-name arenasweats.lol
   ```
   The paths in the nginx config stay the same. Check the chain with
   `echo | openssl s_client -connect arenasweats.lol:443 -servername arenasweats.lol -showcerts | grep -E ' s:| i:'`:
   leaf, WE1, then GTS Root R4 issued by GlobalSign Root CA.
4. Watch the nginx access log for `POST /collector/v1/register` answered 201 to `arenasweats-collector/0.3.4`.
   To go back: the same command with `--server https://acme-v02.api.letsencrypt.org/directory` and without the
   `--eab-*` and `--preferred-chain` options.

Risks: that chain ends by 2028-01-28 (the cross-signature and GlobalSign Root CA expire; Google may stop offering
it sooner), after which it ends at GTS Root R4, which 0.3.7 carries. Renewals keep coming from Google with the
stored account (90-day certificates, renewed by the certbot timer). Google's revocation addresses (o.pki.goog,
c.pki.goog) may be unreachable in mainland China; browsers do not need them, a few Windows programs may wait on
them. HSTS (one year, includeSubDomains, preload) only needs a valid certificate, so it is unaffected. If CAA
records are ever added they must name both `letsencrypt.org` and `pki.goog`. bot.arenasweats.lol keeps its own
certificate. Before switching to any other CA, release a collector that carries its root first.

## Relay to the rankings server

This server is only a buffer. The rankings server (Eagle) pulls every match from here and keeps it;
its address is never given to collectors.

- Every match received goes into the `outbox` table, filled by a trigger on `games` (the matches held
  before the relay existed were queued once, when it was added).
- Eagle logs in over SSH with a key that may only run `ingest.py relay` (the `command=`, `from=` and
  `restrict` options on its line in `~/.ssh/authorized_keys`). It asks for `export N`, stores the
  matches, reads them back to check them, then sends `ack` with their numbers. Only then do they
  leave the queue. A match handed out but never confirmed is simply handed out again.
- A confirmed match's record is emptied here 3 days later. The row in `games` stays (with an empty
  record), so the match is still known, never asked for again, and duplicates are still recognised.
- `relay status` gives what is waiting, the last pull and confirmation, and uploads per hour per
  server, for the health check.
- `relay urgent` takes `{"games": [{"platform", "game_id", "players": [PUUIDs]}]}` on standard input:
  the ArenaSweats Events games Eagle is waiting for (they have a result deadline), each with the
  players whose lists may show it. Each list replaces the last. Eagle sends it every minute, and a
  list it stops sending lapses after an hour. `relay status` gives when it was last sent
  (`last_urgent_at`) and how many of its games are not held yet (`urgent_not_held`).

The code on Eagle is `collector_ingest.py` in ArenaSweats-database.

## Size

A real match record is about 6 KB compressed (54 KB raw). Records are emptied 3 days after Eagle
confirmed them, so `games` holds about 3 days of records plus a small row per match ever received.
The freed space is reused by SQLite; the file does not shrink.
