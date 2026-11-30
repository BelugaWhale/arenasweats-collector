# ArenaSweats collector

A small, open-source program that pulls **Arena match data** from the League client on
your computer and shares it with ArenaSweats.

## Download

Get `ArenaSweatsCollector.exe` from the
[latest release](https://github.com/BelugaWhale/arenasweats-collector/releases/latest).
Open the League client and log in, then double-click it.

Windows may warn that the program is from an unknown publisher. Choose "More info", then
"Run anyway".

## Safe by design

- **Read-only.** It only reads match history, the same history you can browse in the client
  yourself. It never changes anything in the client and never touches the game. It refuses
  any request that isn't on its short list of allowed reads.
- **Never while you play.** It pauses the moment you queue up, and starts again only once
  you're back in the client and not in a match.
- **Gentle.** It sends one request about two seconds after the client's last answer (never
  more than one a second), one at a time, and slows down further if the client is busy. A
  request is for one match, or for part of one player's match history: their latest matches,
  or (when ArenaSweats asks) older ones further down the history. ArenaSweats asks for up to
  200 matches at once, the most a League client gives, and the program itself never asks for
  more than 1,000. The client usually answers 200 within a minute.
  ArenaSweats can tell it to slow down or stop, and can move its two memory limits within
  the ranges below, but can never make it go faster or do anything else. Only you can make
  it go faster, with fast mode.
- **Stops reading match lists when memory runs low.** Each new match in a list takes memory
  in the League client (about 0.45 MB on the one client we measured, a Riot one, not a
  Chinese one), which it was not seen to give back until it was closed. Single matches took
  none. So the collector reads no more match lists when
  - the League client uses 6,144 MB of memory (6 GB) or more, or
  - your PC has less than 3,072 MB (3 GB) of memory left, page file included.

  It tells you why, and keeps fetching and sending the matches that are waiting. When none
  are, it keeps asking ArenaSweats for some at its normal pace (a test run waits until its
  time is up). A list it is already reading is finished. Lists start again by themselves
  when neither limit is reached any more and, after the first, you have restarted League;
  after the second, at least 4,096 MB, and 1,024 MB more than the limit, has been left for
  two minutes. If Windows does not give one of these numbers, that limit stops nothing, but
  lists it has already stopped wait until the number is there again. The collector never
  closes or restarts League or any other program.
  **ArenaSweats can change both limits**, but only between 3,072 and 8,192 MB for the League
  client, and between 2,048 and 8,192 MB for what is left to your PC. Neither ArenaSweats nor
  the collector can turn them off.
  One short list is read even then: your own latest 20 matches, when the collector has to
  learn which server your account is on. Without it nothing can be uploaded. (A test run
  uploads nothing and does not read it.)
- **Fast mode is off unless you turn it on.** Fast mode collects about 2-3 times faster: it
  starts up to five requests a second, each at least 0.2 seconds after it started the one
  before, not after its answer. **BETA: Please only use with unimportant accounts for now.**
  On real clients it collected about 2.2 times as many matches an hour as the normal pace
  (version 0.3.7, which kept 0.4 seconds between requests); with 0.2 seconds we estimate
  about 3 times. Up to four requests can be on their way at once, as many as ArenaSweats
  allows, and at most three of them match lists, which take the client longest. The Chinese
  client answers one request at a time, so there that gains nothing.
  It starts with one request at a time and allows more only while the client keeps answering
  as quickly as before. Two failed requests within a hundred, or slower answers, mean fewer
  at once again. An answer of "too many requests", or three failures in a row, bring back
  the normal pace for an hour. It still never runs while you play: when you queue up it
  sends nothing more, and drops the requests that are still on their way. ArenaSweats can
  still slow it down, allow fewer requests at once or switch it off, but can never allow
  more than four at once, or less than 0.2 seconds between starting one and the next.
- **Your account stays private.** It never reads or sends your password or login, and never
  sends a file or folder name or an error message. It sends:
  - **Matches:** the full records of Arena matches (with the names and IDs of the players in
    them), and, for each match list it reads, whose it is, its Arena matches, and how long
    and how old it is; your own player ID, which is in your match records too, and your
    server.
  - **How it is running**, only as numbers and short fixed codes: its version, what it is
    doing or why it is not collecting, how it found the League client, whether it runs as
    administrator, how many requests it made and how long the answers took, and how long
    it was paused, had nothing to read, or read no lists for want of memory.
  - **How your PC copes** (on Windows), only as numbers: how much memory the PC has, uses and
    has left; how much the collector, the League client and its window use, with the most
    the first two used; how much processor time the collector and the client used (how much
    work they gave your processor); how long the client has run, how many lists and matches
    it gave and how many of those in lists were new; and, when it ends, how often and these
    numbers from just before. They cannot show whether it crashed or you closed it.

  As with any website, our server also sees the internet address you connect from, and its
  logs record it.
- **Nothing to install.** No background service. Close the window and it stops. Delete its
  folder and it's gone. It runs as administrator only if you say yes when it asks (see
  below).
- **Open source.** The download is built by GitHub straight from the code in this
  repository, so what you run is exactly what you can read here.

Riot doesn't officially approve any third-party tool, but read-only tools that use the
client like this are common. Decide for yourself whether you're comfortable running it.

## What happens when you run it

It sends the Arena matches it reads to ArenaSweats and keeps going until you close the
window. After an unexpected error it waits a few minutes and starts over by itself, at most
three times, and says so; after one more it stops. While it runs it keeps your PC from going to sleep; the screen can still turn off. The first time, it gets its own upload key from ArenaSweats and saves it in
`config.json` next to the program.

When a new version is out, it asks whether to update before it starts, counting down
10 seconds; with no answer, it updates. A download that is not complete after 60 seconds is
dropped: the collector carries on with the version you have and tries again at the next
start. Then it asks whether to turn on fast mode, again
counting down 10 seconds; pressing Enter, or no answer, keeps it off. So it still starts by itself when nobody is at
the PC. To skip the fast mode question, add `--fast` or `--no-fast` to the end of a
shortcut's target. While fast mode is on, it says so every time it starts.

Before those questions it asks whether to run as administrator, which League on Chinese
servers needs (it runs as administrator, and Windows then hides it from other programs),
counting down 30 seconds; no answer means no, and it asks again at the next start. Just
before it asks, it starts looking up the newest version at ArenaSweats, for the update
question. A yes is remembered in `config.json`, and from then on it starts as administrator
by itself (Windows asks your permission each time); to undo that, start it once with
`--no-admin`, or delete the `"admin"` line from `config.json`. As administrator it makes
exactly the same read-only requests, and nothing else.

MIT licence; see [`LICENSE`](LICENSE).
