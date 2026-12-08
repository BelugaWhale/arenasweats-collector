"""Tests for the dancer: the files ArenaSweats serves for it (server/ingest.py), how the collector gets and keeps them,
and the window on the desktop (collector.py).  Run:  python -m unittest discover tests"""

import argparse
import contextlib
import ctypes
import gzip
import hashlib
import json
import logging
import lzma
import os
import queue
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "server"))

import collector  # noqa: E402
import ingest  # noqa: E402
from werkzeug.serving import make_server  # noqa: E402


def packed_dancer(width=420, height=300, frames=3, size=(120, 150), **wrong):
    """A .dancer file: a solid box (of this size) at the bottom middle of an otherwise clear one."""
    scene = {"fps": 30, "hold": 0, "frames": [[(width - size[0]) // 2, height - size[1], *size, 0] for _ in range(frames)]}
    head = dict({"version": 1, "width": width, "height": height, "scenes": {"dance": scene, "death": scene}}, **wrong)
    colours = bytes((0, 0, 0, 0)) + bytes((40, 80, 200, 255)) * 255
    return lzma.compress(json.dumps(head).encode() + b"\n" + colours + b"\1" * (size[0] * size[1]))


class Folder(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.folder = os.path.join(self.tmp.name, "arenasweats-collector-dancers")
        os.makedirs(self.folder)
        os.environ["COLLECTOR_DANCERS"] = self.folder
        self.addCleanup(os.environ.pop, "COLLECTOR_DANCERS", None)

    def publish(self, *names, folder=None, **changes):
        """Put these champions' files and the manifest in the folder. Returns what is in the manifest."""
        champions = []
        for name in names:
            data = packed_dancer(**changes)
            champions.append({"id": name, "name_en": name, "name_zh": name, "file": name + ".dancer", "bytes": len(data),
                              "sha256": hashlib.sha256(data).hexdigest()})
            with open(os.path.join(folder or self.folder, name + ".dancer"), "wb") as handle:
                handle.write(data)
        with open(os.path.join(folder or self.folder, "manifest.json"), "w", encoding="utf-8") as handle:
            json.dump({"version": 2, "champions": champions}, handle, ensure_ascii=False)
        return champions


class Route(Folder):
    def test_only_the_dancers_files_are_served_and_without_a_key(self):
        # Why: this is the one route that reads files from the server's disk for anybody; a looser name would hand
        # out other files there, such as the database beside it.
        self.publish("Teemo")
        for name in ("secret.txt", "ingest.db"):
            with open(os.path.join(self.folder, name), "w") as handle:
                handle.write("not for collectors")
        client = ingest.app.test_client()
        dancer = client.get("/dancers/Teemo.dancer?v=12")
        self.assertEqual((dancer.status_code, dancer.mimetype, dancer.headers["Cache-Control"], dancer.data),
                         (200, "application/octet-stream", "public, max-age=604800", packed_dancer()))
        manifest = client.get("/dancers/manifest.json")
        self.assertEqual((manifest.status_code, manifest.mimetype, manifest.headers["Cache-Control"]),
                         (200, "application/json", "max-age=300"))
        self.assertEqual(manifest.get_json()["champions"][0]["id"], "Teemo")
        for name in ("secret.txt", "ingest.db", "Missing.dancer", "Teemo-x.dancer", "Teemo.DANCER", ".dancer",
                     "manifest.json.bak", "..%2Fsecret.txt", "../secret.txt", "%2E%2E/secret.txt", "a/../secret.txt"):
            self.assertEqual(client.get("/dancers/" + name).status_code, 404, name)


class Download(Folder):
    def setUp(self):
        super().setUp()
        logging.getLogger("werkzeug").setLevel(logging.ERROR)          # (not a line for every request)
        self.http = make_server("127.0.0.1", 0, ingest.app, threaded=True)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.addCleanup(self.http.shutdown)
        self.base, self.kept = "http://127.0.0.1:%d" % self.http.server_port, os.path.join(self.tmp.name, "data", "dancers")
        self.asked = []
        served = ingest.app.view_functions["dancer_file"]

        def counted(name):
            self.asked.append(name)
            return served(name)
        ingest.app.view_functions["dancer_file"] = counted
        self.addCleanup(ingest.app.view_functions.__setitem__, "dancer_file", served)

    def get(self, name, folder=None, base=True):
        """What the window does: ([Champion], the champion's path). `asked` is what was asked of the server for it."""
        del self.asked[:]
        base = self.base if base else None
        champions = collector.dancers_on_offer(folder, base, self.kept)
        champion = next(one for one in champions if one.id == name)
        path = collector.dancer_path(champion, folder, base, self.kept)
        self.assertEqual(collector.read_dancer(path, champion).width, 420)
        return champions, path

    def test_only_the_chosen_one_is_downloaded_once_and_again_when_it_changes_or_is_damaged(self):
        # Why: helpers' lines are slow, so each file may be downloaded only once; but a kept one that is old or damaged
        # must not stay.
        self.publish("Teemo", "Ahri")
        champions, path = self.get("Ahri")
        self.assertEqual(([one.id for one in champions], path), (["Teemo", "Ahri"], os.path.join(self.kept, "Ahri.dancer")))
        self.assertEqual((self.asked, sorted(os.listdir(self.kept))),
                         (["manifest.json", "Ahri.dancer"], ["Ahri.dancer", "manifest.json"]))
        self.get("Ahri")                                                # the next start, the same day: nothing
        self.assertEqual(self.asked, [])
        self.publish("Teemo", "Ahri", frames=5)                         # a new one under the same name
        self.get("Ahri")
        self.assertEqual(self.asked, [])                                # (it is known of the next day)
        self.a_day_later()
        self.get("Ahri")
        self.assertEqual(self.asked, ["manifest.json", "Ahri.dancer"])
        with open(path, "r+b") as handle:                               # damaged on the disk
            handle.seek(60)
            handle.write(b"\0\0\0")
        with self.assertRaises(ValueError):
            collector.read_dancer(path, collector.dancers_on_offer(None, None, self.kept)[1])
        with self.assertRaises(ValueError):
            self.get("Ahri", base=False)
        self.get("Ahri")
        self.assertEqual(self.asked, ["Ahri.dancer"])
        self.http.shutdown()                                            # out of reach (or the demo): what is kept
        self.a_day_later()
        for base in (True, False):
            self.assertEqual([one.id for one in self.get("Ahri", base=base)[0]], ["Teemo", "Ahri"])
            with self.assertRaises(OSError):
                self.get("Teemo", base=base)
        self.assertEqual(self.asked, [])

    def a_day_later(self):
        kept = os.path.join(self.kept, "manifest.json")
        os.utime(kept, (time.time() - collector.MANIFEST_SECONDS, time.time() - collector.MANIFEST_SECONDS))

    def test_a_large_manifest_comes_packed_once_a_day_and_a_bad_one_keeps_the_last_good_one(self):
        # Why: with thousands of dancers and skins the manifest is large and every helper asks for it; and one that
        # comes cut off or damaged must not take away the dancers there are.
        one = self.publish("Teemo")[0]
        entries = [dict(one, id="Teemo_skin%d" % number, champion="Teemo") for number in range(300)]
        with open(os.path.join(self.folder, "manifest.json"), "w", encoding="utf-8") as handle:
            json.dump({"version": 2, "champions": [one] + entries}, handle)
        with open(os.path.join(self.folder, "manifest.json"), "rb") as handle:
            plain = handle.read()
        answers, request_url = [], collector.request_url

        def packed(url, *args, **kwargs):               # (as a web server that packs what it sends)
            status, body, headers = request_url(url, *args, **kwargs)
            answers.append(kwargs["headers"].get("Accept-Encoding"))
            headers = dict(headers, **{"Content-Encoding": "gzip"})
            return status, answer(gzip.compress(body)), headers
        answer = lambda body: body                      # noqa: E731
        with unittest.mock.patch.object(collector, "request_url", packed):
            champions = collector.dancers_on_offer(None, self.base, self.kept)
            self.assertEqual((len(champions), champions[-1].id, answers), (301, "Teemo_skin299", ["gzip"]))
            with open(os.path.join(self.kept, "manifest.json"), "rb") as handle:
                self.assertEqual(handle.read(), plain)                  # (kept unpacked)
            self.assertEqual(len(collector.dancers_on_offer(None, self.base, self.kept)), 301)
            self.assertEqual(len(answers), 1)                           # (the same day: not asked again)
            for answer in (lambda body: body[:len(body) // 2], lambda body: body[:30] + b"\0" * 20 + body[50:],
                           lambda body: gzip.compress(b'{"version": 2, "champions": []}'),
                           lambda body: gzip.compress(b"x" * (collector.MAX_MANIFEST_BYTES + 1))):
                self.a_day_later()
                self.assertEqual(len(collector.dancers_on_offer(None, self.base, self.kept)), 301)
        self.assertEqual(len(answers), 5)
        with open(os.path.join(self.kept, "manifest.json"), "rb") as handle:
            self.assertEqual(handle.read(), plain)

    def test_a_download_that_is_not_what_the_manifest_names_is_never_kept(self):
        # Why: the file is unpacked on every helper's PC; only the exact bytes the manifest names may get that far, and
        # nothing larger than they are may be taken in.
        champion = self.publish("Teemo")[0]
        path = os.path.join(self.folder, "Teemo.dancer")
        with open(path, "rb") as handle:
            good = handle.read()
        limits, request_url = [], collector.request_url

        def noted(url, *args, **kwargs):
            limits.append((url.rsplit("/", 1)[1], kwargs.get("limit")))
            return request_url(url, *args, **kwargs)
        for body in (good[:-1], good + b"x", good[:60] + b"\0\0\0" + good[63:], b"", b"<html>not found</html>", b"x" * (9 << 20)):
            with open(path, "wb") as handle:
                handle.write(body)
            with unittest.mock.patch.object(collector, "request_url", noted), self.assertRaises(ValueError):
                self.get("Teemo")
            self.assertEqual(os.listdir(self.kept), ["manifest.json"])
        self.assertEqual(limits[-1], ("Teemo.dancer?v=" + champion["sha256"][:12], len(good) + 1))
        os.remove(path)
        with self.assertRaises(ValueError):
            self.get("Teemo")                                           # a 404

    def test_a_local_folder_is_used_as_it_is(self):
        # Why: admin tries new dancers from a folder before they are published; a kept one or a download would show
        # something else.
        self.publish("Teemo")
        local = os.path.join(self.tmp.name, "out")
        os.makedirs(local)
        self.publish("Rengar", folder=local)
        self.assertEqual(self.get("Rengar", folder=local)[1], os.path.join(local, "Rengar.dancer"))
        self.assertEqual((self.asked, os.path.exists(self.kept)), ([], False))

    def test_manifests_and_dancers_that_cannot_be_right_are_refused(self):
        # Why: the manifest names the files written into the data folder, so a name with a path in it must never get
        # that far; and a file must not make the collector take up the PC's memory or read beyond its picture.
        one = self.publish("Teemo")[0]
        self.assertEqual(collector.read_manifest({"version": 2, "champions": [one], "more": 1})[0].bytes, one["bytes"])
        for change in ({"id": "../x"}, {"name_zh": ""}, {"name_en": None}, {"file": "../../x.dancer"}, {"file": "x.exe"},
                       {"file": "C:\\\\x.dancer"}, {"bytes": 0}, {"bytes": 9 << 20}, {"bytes": True}, {"sha256": "0" * 63},
                       {"sha256": one["sha256"].upper()}):
            with self.assertRaises(ValueError, msg=change):
                collector.read_manifest({"version": 2, "champions": [dict(one, **change)]})
        for manifest in (None, [], {"version": 2}, {"version": 1, "champions": [one]}, {"version": 2, "champions": []}):
            with self.assertRaises(ValueError, msg=manifest):
                collector.read_manifest(manifest)
        frame = [0, 0, 120, 150, 0]
        wrongs = [{"version": 2}, {"width": 5000}, {"scenes": {}}]
        for fps, frames in ((0, [frame]), (30, []), (30, [[400, 0, 120, 150, 0]]), (30, [[0, 0, 120, 150, -1]]),
                            (30, [[0, 0, 120, 150, 60 << 20]]), (30, [[0, 0, 120, 150, 1000]])):
            scene = {"fps": fps, "hold": 0, "frames": frames}
            wrongs.append({"scenes": {"dance": scene, "death": scene}})
        for wrong in wrongs:
            data = packed_dancer(**wrong)
            champion = collector.Champion("T", "T", "T", "T.dancer", len(data), hashlib.sha256(data).hexdigest())
            path = os.path.join(self.tmp.name, "T.dancer")
            with open(path, "wb") as handle:
                handle.write(data)
            with self.assertRaises((ValueError, KeyError), msg=wrong):
                collector.read_dancer(path, champion)


class Rest(unittest.TestCase):
    """How the dancer's thread waits (DesktopDancer.rest), with a Windows that is made up."""

    def rest(self, answers, seconds):
        """The flags it waits with each time, when Windows answers like this: (what woke it, the messages to take out)."""
        dancer, flags, left = object.__new__(collector.DesktopDancer), [], list(answers)

        def wait(count, handles, limit, wake, flag):
            self.assertEqual((count, limit, wake), (1 if seconds is None else 2, 0xFFFFFFFF, 0x1CFF))
            flags.append(flag)
            return left[0][0]
        dancer.news, dancer.pace, dancer.round = 5, 6, None
        dancer.kernel = argparse.Namespace(SetWaitableTimer=lambda *given: True)
        dancer.user = argparse.Namespace(MsgWaitForMultipleObjectsEx=wait)
        dancer.take_messages = lambda: left.pop(0)[1]
        dancer.rest(seconds)
        self.assertEqual(left, [])
        self.assertIsNotNone(dancer.round)
        return flags

    def test_input_that_cannot_be_taken_out_is_not_asked_for_again_without_end(self):
        # Why: Windows may say that there is input and then keep it to itself; asked in the same way again and again, the
        # dancer would use a whole processor core for nothing.
        self.assertEqual(self.rest([(2, 0), (1, 0)], 60), [4, 0])
        self.assertEqual(self.rest([(2, 3), (2, 0), (2, 1), (0, 0)], 60), [4, 4, 0, 4])
        self.assertEqual(self.rest([(1, 0), (0, 2)], None), [4, 0])     # (without an end only news ends it: 0)
        self.assertEqual(self.rest([(1, 0)], 0.5), [4])                 # (its time is up)
        self.assertEqual(self.rest([(2, 5)], 0), [4])                   # (also when messages keep coming)


class Hint(unittest.TestCase):
    def test_the_dots_that_say_the_next_one_is_coming_stay_in_the_picture_and_are_right_for_windows(self):
        # Why: a dot outside the picture would write over other memory, and a pixel with more colour than alpha shows as
        # a light or dark box.
        for zoom in (4, 5, 6, 8, 12):
            for frame in ([10, 40, 50, 30, 0], [0, 0, 100, 70, 0], [96, 1, 4, 4, 0], [0, 69, 1, 1, 0]):
                across, down = (100 + 3) // 4 * zoom, (70 + 3) // 4 * zoom
                canvas = bytearray(4 * across * down)
                sheet = argparse.Namespace(size=(across, down), zoom=zoom, canvas=memoryview(canvas))
                collector.DesktopDancer.dots(None, sheet, frame)
                self.assertEqual(len(canvas), 4 * across * down)
                blue, green, red, alpha = (canvas[channel::4] for channel in range(4))
                self.assertTrue(all(max(colour) <= clear for *colour, clear in zip(blue, green, red, alpha)))
                self.assertEqual(sum(pixel == 255 for pixel in canvas[3::4]), 3 * (zoom + 1) * min(zoom + 1, down), frame)


@unittest.skipUnless(os.name == "nt", "the dancer is for Windows")
class OnTheDesktop(Folder):
    """The real dancer, on a desktop of its own that is never shown, so that nothing of it is seen. The mouse is only
    messages posted to its own window: nothing here moves or clicks the real one."""

    def setUp(self):
        super().setUp()
        self.user = user = ctypes.WinDLL("user32", use_last_error=True)
        handle = collector.wintypes.HANDLE
        user.CreateDesktopW.restype = user.CreateWindowExW.restype = handle
        user.SetThreadDesktop.argtypes = user.CloseDesktop.argtypes = (handle,)
        user.PostMessageW.argtypes = (handle, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t)
        user.GetWindowRect.argtypes = (handle, ctypes.c_void_p)
        self.desktop = user.CreateDesktopW("collector-tests-%d" % os.getpid(), None, None, 0, 0x10000000, None)
        self.assertTrue(self.desktop)
        self.addCleanup(user.CloseDesktop, self.desktop)
        test = self

        class Hidden(collector.DesktopDancer):
            AWAY = ()           # (on a desktop that is not shown, Windows always says that the user is busy)

            def prepare(self):
                if not test.user.SetThreadDesktop(test.desktop):
                    raise ctypes.WinError(ctypes.get_last_error())
                super().prepare()
        self.Hidden, self.said, self.allowed, self.game = Hidden, [], True, False
        champion = self.publish("Test", size=(420, 300))[0]             # (solid all over: nothing is seen through it)
        self.champion = collector.Champion(*(champion[name] for name in collector.Champion._fields))
        self.path = os.path.join(self.folder, "Test.dancer")

    def dancer(self, kind=None, show=True, **given):
        made = (kind or self.Hidden)(self.said.append, lambda: self.allowed, lambda: self.game, **given)
        self.addCleanup(made.close)
        if show:
            made.show(self.path, self.champion)
        return made

    def until(self, true, seconds=6):
        end = time.monotonic() + seconds
        while not true():
            self.assertLess(time.monotonic(), end, self.said)
            time.sleep(0.01)

    @contextlib.contextmanager
    def fullscreen(self):
        """A fullscreen window without a title bar, as a game has, in a thread of its own, under the dancer."""
        ready, done = queue.Queue(), threading.Event()

        def show():
            user = self.user
            user.SetThreadDesktop(self.desktop)
            size = user.GetSystemMetrics(0), user.GetSystemMetrics(1)
            window = user.CreateWindowExW(0x8000000, "Static", "fullscreen", 0x90000100, 0, 0, *size, None, None, None, None)
            ready.put(window)
            message = collector.wintypes.MSG()
            while not done.is_set():
                while user.PeekMessageW(ctypes.byref(message), None, 0, 0, 1):
                    user.DispatchMessageW(ctypes.byref(message))
                time.sleep(0.01)
            user.DestroyWindow(collector.wintypes.HANDLE(window))
        thread = threading.Thread(target=show, daemon=True)
        thread.start()
        self.assertTrue(ready.get(timeout=5))
        try:
            yield
        finally:
            done.set()
            thread.join(5)

    def in_real_pixels(self, work):
        """What `work` gives back in a thread that counts as the dancer's own does (Windows converts places otherwise)."""
        results = []

        def run():
            if hasattr(self.user, "SetThreadDpiAwarenessContext"):
                self.user.SetThreadDpiAwarenessContext(ctypes.c_void_p(-4))
            results.append(work())
        thread = threading.Thread(target=run)
        thread.start()
        thread.join()
        return results[0]

    def corner_on_screen(self, dancer):
        """Where its window really is, as Windows says."""
        place = collector.wintypes.RECT()
        self.in_real_pixels(lambda: self.user.GetWindowRect(dancer.window, ctypes.byref(place)))
        return place.left, place.top

    def post(self, dancer, kind, buttons, x, y):
        self.in_real_pixels(lambda: self.user.PostMessageW(dancer.window, kind, buttons, (y & 0xFFFF) << 16 | (x & 0xFFFF)))

    def grab(self, dancer, dx, dy):
        """Take hold of the champion, and move the mouse by (dx, dy)."""
        (wide, high), before = dancer.sheet.size, dancer.where
        x, y = wide // 2, high - 60
        self.post(dancer, 0x201, 1, x, y)
        self.until(lambda: dancer.grip == (0, -60))
        self.post(dancer, 0x200, 1, x + dx, y + dy)
        self.until(lambda: dancer.where == (before[0] + dx, before[1] + dy))

    def test_it_hides_over_a_fullscreen_window_wherever_it_is_and_in_the_middle_of_a_drag(self):
        # Why: the dancer must never be over a game. It looks for one behind itself, where its own window is in the way
        # since it catches the mouse: if that ever fails unseen, it dances on over helpers' games.
        dancer = self.dancer()
        self.until(lambda: dancer.window and dancer.where)
        corner = dancer.where
        places = [None, (corner[0], corner[1]), (200, 300), (corner[0], 300)]
        for place in places:
            dancer.place = place
            expected = self.in_real_pixels(lambda: dancer.spot(dancer.sheet.dancer)[0])
            self.until(lambda: dancer.window and dancer.where == expected)
            with self.fullscreen():
                self.until(lambda: not dancer.window)
                drawn = dancer.drawn_frames
                time.sleep(1.5)
                self.assertEqual((dancer.window, dancer.drawn_frames), (None, drawn))
            self.until(lambda: dancer.window)
        dancer.place = None
        self.until(lambda: dancer.where == corner)
        self.post(dancer, 0x201, 1, 210, 240)               # a click, with the move Windows sends after it: not a drag
        self.post(dancer, 0x200, 1, 210, 240)
        self.until(lambda: dancer.grip)
        self.post(dancer, 0x202, 0, 210, 240)
        self.until(lambda: not dancer.grip)
        self.assertEqual((dancer.place, dancer.where), (None, corner))
        self.grab(dancer, -120, -90)
        self.post(dancer, 0x202, 0, 0, 0)
        self.until(lambda: dancer.place)
        place = dancer.place
        (wide, high) = dancer.sheet.size
        self.assertEqual(place, (corner[0] - 120 + wide // 2, corner[1] - 90 + high))

        @contextlib.contextmanager
        def told(name, value):
            before = getattr(self, name)
            setattr(self, name, value)
            yield
            setattr(self, name, before)
        for hide in (self.fullscreen, lambda: told("allowed", False), lambda: told("game", True)):
            self.until(lambda: dancer.window and dancer.where)
            self.grab(dancer, -50, -20)                     # held, and somewhere else, as it has to go
            with hide():
                self.until(lambda: not dancer.window)
                self.assertEqual((dancer.grip, dancer.dragged, dancer.place), (None, None, place))
            # (back where it was dropped, from the moment its window exists: it is made there, and never anywhere else)
            self.until(lambda: dancer.window)
            self.assertEqual(self.corner_on_screen(dancer), (place[0] - wide // 2, place[1] - high))
            self.until(lambda: dancer.where == (place[0] - wide // 2, place[1] - high))
            self.assertEqual(self.corner_on_screen(dancer), dancer.where)
        self.assertEqual(self.said, [])

    def test_a_bad_place_is_the_corner_and_it_can_never_be_dragged_out_of_reach(self):
        # Why: a dancer that stands where nobody sees it, such as on a monitor that is gone, could never be moved back.
        dancer = self.dancer(place=(50000, 50000))
        self.until(lambda: dancer.window and dancer.where)
        corner, screens, zoom = dancer.where, self.user.GetSystemMetrics(80), dancer.sheet.zoom
        (wide, high), beside, above = dancer.sheet.size, 200 * zoom // 4, 300 * zoom // 4
        dancer.place = (-50000, 300)
        time.sleep(0.2)
        self.assertEqual(dancer.where, corner)
        dancer.place = (3, 3)                               # (on the screen, but hardly)
        self.until(lambda: dancer.where == (beside - wide // 2, above - high))
        self.grab(dancer, 60, 60)
        x, y = dancer.grip[0] + wide // 2, dancer.grip[1] + high
        for _ in range(30):                                 # up and to the left, as far as the mouse goes
            self.post(dancer, 0x200, 1, max(x - 30, 1 - dancer.where[0]), max(y - 30, 1 - dancer.where[1]))
            time.sleep(0.01)
        self.post(dancer, 0x1F, 0, 0, 0)                    # (WM_CANCELMODE, as when another window needs the mouse)
        self.until(lambda: not dancer.grip)
        if screens == 1:
            self.assertEqual(dancer.place, (beside, above))
        self.assertTrue(dancer.window)

    def second(self, size):
        """Another champion, also solid all over."""
        box = {"width": size[0], "height": size[1]}
        champion = self.publish("Other", size=size, **box)[-1]
        return os.path.join(self.folder, "Other.dancer"), collector.Champion(*(champion[name] for name in
                                                                               collector.Champion._fields))

    def test_another_champion_comes_without_an_empty_moment_and_one_that_fails_changes_nothing(self):
        # Why: the one that dances must go on until the next one is ready. A download or file that fails must never
        # leave people without a dancer, or with an empty or unfinished window.
        started, finish, read, made = threading.Event(), threading.Event(), collector.read_dancer, []

        class Watched(self.Hidden):
            def open(self, *given):
                sheet = super().open(*given)
                made.append((sheet.window, bool(test.user.IsWindowVisible(collector.wintypes.HANDLE(sheet.window)))))
                return sheet
        test, other = self, self.second((300, 240))

        def slow(path, champion):
            if champion.id == "Other":
                started.set()
                finish.wait(5)
            return read(path, champion)
        dancer = self.dancer(Watched)
        self.until(lambda: dancer.window and dancer.where)
        (wide, high), first, where = dancer.sheet.size, dancer.window, dancer.where
        place = (where[0] + wide // 2, where[1] + high)
        dancer.place = place
        with unittest.mock.patch.object(collector, "read_dancer", slow):
            dancer.change(*other)
            self.assertTrue(started.wait(5))
            drawn = dancer.drawn_frames
            self.until(lambda: dancer.drawn_frames > drawn + 5)             # (it dances on while the next one is read)
            self.assertEqual((dancer.window, dancer.good), (first, (self.path, self.champion)))
            finish.set()
            self.until(lambda: dancer.good == other and dancer.window != first)
            self.until(lambda: not dancer.leaving)
        self.assertEqual([visible for _, visible in made], [False, False])      # (each only shown with a frame in it)
        self.assertEqual(len(made), 2)
        self.assertFalse(self.user.IsWindow(collector.wintypes.HANDLE(first)))
        (wide, high), where = dancer.sheet.size, dancer.where
        self.assertEqual((where[0] + wide // 2, where[1] + high), place)        # (it stands where the other one stood)
        window = dancer.window
        for path in (os.path.join(self.folder, "nowhere.dancer"), __file__):    # (not there, and not a dancer)
            del self.said[:]
            dancer.change(path, other[1])
            self.until(lambda: self.said)
            drawn = dancer.drawn_frames
            self.until(lambda: dancer.drawn_frames > drawn + 5)
            dancer.show(path, other[1], "death")                                # (nor when the scene changes after it)
            time.sleep(0.5)
            self.assertEqual((dancer.window, dancer.good, len(self.said)), (window, other, 1))
        dancer.show(None)                       # (after a pause it is back, too)
        self.until(lambda: not dancer.window)
        dancer.show(path, other[1])
        self.until(lambda: dancer.window)
        self.assertEqual(dancer.good, other)

    def test_a_click_on_it_is_one_change_and_never_gets_in_the_way_of_a_game(self):
        # Why: the click must end here, or the menu of what is behind opens; and one that is half done must not keep
        # the dancer over a game.
        clicks = []
        dancer = self.dancer(clicked=lambda: clicks.append(1))
        self.until(lambda: dancer.window and dancer.where)
        wide, high = dancer.sheet.size

        def button(kind, buttons, x=wide // 2, y=high // 2):
            self.post(dancer, kind, buttons, x, y)
        for kind, buttons in ((0x201, 1), (0x202, 0)):                         # a left click: one change
            button(kind, buttons)
        self.until(lambda: len(clicks) == 1, 2)
        for kind, buttons in ((0x207, 16), (0x208, 0), (0x20A, 0)):             # the middle button and the wheel: none
            button(kind, buttons)
        button(0x205, 0)                                                        # a right one that did not begin here
        time.sleep(0.3)
        self.assertEqual((clicks, dancer.place), ([1], None))
        for end, expected in (((wide // 2 + 2, high // 2), 2), ((wide // 2 + 40, high // 2), 3), ((-30, high // 2), 3),
                              ((wide // 2, high + 30), 3)):                     # on it, on it, beside it, below it
            button(0x204, 2)
            self.until(lambda: dancer.held)
            button(0x205, 0, *end)
            self.until(lambda: not dancer.held)
            self.until(lambda: len(clicks) == expected, 2)              # (it lets go of the button just before)
        for hide in ("allowed", "game"):
            button(0x204, 2)
            self.until(lambda: dancer.held)
            before = getattr(self, hide)
            setattr(self, hide, hide == "game")
            self.until(lambda: not dancer.window)
            self.assertEqual((dancer.held, len(clicks)), (None, 3))
            setattr(self, hide, before)
            self.until(lambda: dancer.window and dancer.where)
        button(0x201, 1)                                        # (the left button holds it: the right one does nothing)
        self.until(lambda: dancer.grip)
        button(0x204, 3)
        button(0x205, 1)
        button(0x202, 0)
        self.until(lambda: not dancer.grip)
        self.until(lambda: len(clicks) == 4, 2)                 # (and the left one's click counts once)
        self.grab(dancer, -120, -90)                            # a drag is no click
        button(0x202, 0, 0, 0)
        self.until(lambda: dancer.place)
        self.assertEqual((len(clicks), self.said), (4, []))

    def test_windows_never_takes_it_for_a_window_that_does_not_respond(self):
        # Why: Windows then shows "not responding" and a copy of the window, which is a black or white box.
        self.user.IsHungAppWindow.argtypes = (collector.wintypes.HANDLE,)
        self.user.SendMessageTimeoutW.argtypes = (collector.wintypes.HANDLE, ctypes.c_uint, ctypes.c_size_t,
                                                  ctypes.c_ssize_t, ctypes.c_uint, ctypes.c_uint, ctypes.c_void_p)
        finish, read, other, seen = threading.Event(), collector.read_dancer, self.second((300, 240)), []

        def slow(path, champion):
            if champion.id == "Other":
                finish.wait(20)
            return read(path, champion)

        def look(seconds):                      # (and nothing is sent to it meanwhile: that alone would keep it from it)
            end = time.monotonic() + seconds
            while time.monotonic() < end:
                window = dancer.window
                if window:
                    seen.append(bool(self.user.IsHungAppWindow(window)))
                time.sleep(0.1)
        dancer = self.dancer()
        self.until(lambda: dancer.window and dancer.where)
        look(7)
        with unittest.mock.patch.object(collector, "read_dancer", slow):
            dancer.change(*other)               # (while another champion is being read)
            look(7)
            longest, done = 0.0, ctypes.c_size_t()
            for _ in range(20):                 # ... it also answers at once
                began = time.perf_counter()
                self.assertTrue(self.user.SendMessageTimeoutW(dancer.window, 0, 0, 0, 0, 3000, ctypes.byref(done)))
                longest = max(longest, time.perf_counter() - began)
                time.sleep(0.05)
            finish.set()
            self.until(lambda: dancer.good == other)
        for _ in range(6):                      # (and while windows are swapped)
            self.post(dancer, 0x7E, 32, 1920, 1080)
            look(1)
        self.assertGreater(len(seen), 150)
        self.assertFalse(any(seen))
        self.assertLess(longest, 1)
        self.assertEqual(self.said, [])

    def test_no_wake_up_is_lost_and_its_waits_end_in_time(self):
        # Why: a lost one leaves a dancer on the screen that was switched off, or over a game, or none that was asked for;
        # and waits that end late make it dance unevenly.
        dancer = self.dancer()
        self.until(lambda: dancer.window and dancer.where)
        for number in range(60):
            dancer.show(None)
            if number % 3 == 0:                 # (at once again, or only after it has noticed)
                self.until(lambda: not dancer.window)
            dancer.show(self.path, self.champion, "dance" if number % 2 else "death")
            if number % 2 == 0:
                self.until(lambda: dancer.window and dancer.sheet)
        self.until(lambda: dancer.window and dancer.sheet)
        dancer.show(None)
        self.until(lambda: not dancer.window, 1)
        dancer.close()
        self.assertEqual((dancer.thread.is_alive(), self.said, dancer.news), (False, [], None))
        dancer.show(self.path, self.champion)               # (after its end, nothing happens, and nothing fails)
        took = []

        class Resting(self.Hidden):
            def dance(self):
                for seconds in (0.005, 0.02, 0.033, 0.05):
                    began = time.perf_counter()
                    self.rest(seconds)
                    took.append(time.perf_counter() - began - seconds)
                self.tell()                                 # (news from before it rests, however often: it ends at once)
                self.tell()
                began = time.perf_counter()
                self.rest(5)
                took.append(time.perf_counter() - began)
                began = time.perf_counter()
                self.rest(0.2)                              # (and that news was only for one rest)
                took.append(0.2 - (time.perf_counter() - began))
        made = self.dancer(Resting, show=False)
        made.thread.join(10)
        self.assertEqual((len(took), self.said), (6, []))
        self.assertTrue(all(-0.002 < late < 0.015 for late in took[:4]), took)
        self.assertTrue(took[4] < 0.1 and took[5] < 0.002, took)

    def test_a_dead_champion_lies_still_for_six_seconds_and_is_only_drawn_now_and_then(self):
        # Why: one that died again at once, as some files say, would look broken; and one drawn 30 times a second while
        # nothing moves would use the PC for nothing, all the time the collector does not collect.
        painted = []

        class Counted(self.Hidden):
            def paint(self, sheet, frame):
                frames = sheet.dancer.scenes["death"].frames
                painted.append((time.perf_counter(), next(number for number, one in enumerate(frames) if one is frame)))
                super().paint(sheet, frame)
        self.assertEqual(collector.DesktopDancer.DEAD_SECONDS, 6)
        made = self.dancer(Counted, show=False)
        made.show(self.path, self.champion, "death")                    # (its file says: 3 frames at 30 a second, no hold)
        self.until(lambda: len(painted) > 2)
        time.sleep(13)
        starts = [at for (at, number), (_, before) in zip(painted[1:], painted) if number == 0 and before == 2]
        self.assertEqual(len(starts), 2, painted)
        self.assertAlmostEqual(starts[1] - starts[0], 6 + 3 / 30, delta=0.15)
        still = [at for at, number in painted if starts[0] < at < starts[1] and number == 2]
        self.assertTrue(5 <= len(still) <= 8, still)                    # (the last frame, and then once a second)
        self.assertEqual(self.said, [])

    def test_the_next_one_on_its_way_is_shown_and_goes_again(self):
        # Why: a right-click that waits for a download must be seen to have worked, and the dots must not stay.
        made = self.dancer()
        self.until(lambda: made.drawn_frames)
        made.hint(True)
        self.until(lambda: made.hinted and b"\xff\xff\xff\xff" in bytes(made.sheet.canvas))
        made.hint(False)
        self.until(lambda: not made.hinted and b"\xff\xff\xff\xff" not in bytes(made.sheet.canvas))
        self.assertEqual(self.said, [])

    def test_windows_asking_its_window_to_close_is_passed_on_and_ends_nothing_by_itself(self):
        # Why: taskkill and Task Manager's End task ask each of a program's windows to close (WM_CLOSE); the dancer's
        # window must not go on its own, leaving the collector without it, but tell the collector's window, which then
        # closes everything (Window.tick).
        made = self.dancer()
        self.until(lambda: made.drawn_frames)
        window = made.sheet.window
        self.user.PostMessageW(window, 0x10, 0, 0)                      # WM_CLOSE (as taskkill, without /F)
        self.until(lambda: made.asked_to_close)
        drawn = made.drawn_frames
        self.until(lambda: made.drawn_frames > drawn + 10)              # (and it goes on dancing meanwhile)
        self.assertTrue(self.user.IsWindow(window))
        self.assertEqual(self.said, [])

    def test_every_pixel_it_hands_to_windows_is_right_at_every_scaling(self):
        # Why: Windows shows a pixel with more colour than alpha, or a clear one with colour, as a light or dark box or
        # fringe around the champion.
        colours = bytearray(1024)
        for number in range(1, 256):
            alpha = (number * 37) % 256
            colours[4 * number:4 * number + 4] = bytes((alpha, alpha * number // 255, alpha // 3, alpha))
        wide, high = 97, 61                     # (nothing here divides by 4)
        pixels = bytes((x * y * 7 + x) % 256 for y in range(high) for x in range(wide))
        frame, whole = [5, 3, wide, high, 0], [0, 0, 110, 70, len(pixels)]
        dancer = collector.Dancer(110, 70, {"dance": collector.Scene(30, 0, [frame, whole])}, bytes(colours),
                                  bytearray(pixels + b"\x20" * (110 * 70)))
        real, seen = self.Hidden, {}

        class Painted(real):
            def prepare(self):
                super().prepare()
                for zoom in (4, 5, 6, 7, 8, 9, 12):
                    size = ((110 + 3) // 4 * zoom, (70 + 3) // 4 * zoom)
                    sheet = self.open(dancer, (50, 50), size, zoom)
                    self.paint(sheet, whole)
                    self.paint(sheet, frame)            # (over a frame that fills its box: nothing of that may be left)
                    seen[zoom] = size, bytes(sheet.canvas)
                    self.shut(sheet)
        made = self.dancer(Painted, show=False)
        self.until(lambda: len(seen) == 7 or self.said)
        made.close()
        self.assertEqual(self.said, [])
        for zoom, ((across, down), data) in seen.items():
            blue, green, red, alpha = (data[channel::4] for channel in range(4))
            self.assertTrue(all(max(colour) <= clear for *colour, clear in zip(blue, green, red, alpha)), zoom)
            edge = (5 * zoom // 4 - zoom, 3 * zoom // 4 - zoom, (5 + wide) * zoom // 4 + zoom, (3 + high) * zoom // 4 + zoom)
            outside = [4 * (y * across + x) for y in range(down) for x in range(across)
                       if not (edge[0] <= x < edge[2] and edge[1] <= y < edge[3])]
            self.assertTrue(outside and all(data[at:at + 4] == b"\0\0\0\0" for at in outside), zoom)
            self.assertGreater(max(alpha), 200, zoom)
        (across, _), data = seen[4]             # (at 100% each pixel is the file's own)
        for x, y in ((0, 0), (50, 30), (96, 60)):
            at, colour = 4 * ((3 + y) * across + 5 + x), pixels[y * wide + x]
            self.assertEqual(data[at:at + 4], bytes(colours[4 * colour:4 * colour + 4]))

    def test_whatever_fails_it_says_so_once_and_is_not_there(self):
        # Why: it runs on every kind of PC; an error in it must end in one line in the log, not in the collector.
        class NoClass(self.Hidden):
            def prepare(self):
                super().prepare()
                raise AttributeError("function 'MonitorFromPoint' not found")       # an old Windows

        class NoWindow(self.Hidden):
            def open(self, *given):
                raise OSError("no window can be made")

        class NoMouse(self.Hidden):
            def mouse(self, *given):
                raise RuntimeError("a mistake")
        for kind, why in ((NoClass, "MonitorFromPoint"), (NoWindow, "no window can be made")):
            del self.said[:]
            dancer = self.dancer(kind)
            self.until(lambda: self.said)
            for _ in range(3):
                dancer.show(None)
                time.sleep(0.05)
                dancer.show(self.path, self.champion)
                time.sleep(0.3)
            self.assertEqual((len(self.said), why in self.said[0], dancer.window), (1, True, None))
            began = time.monotonic()
            dancer.close()
            self.assertLess(time.monotonic() - began, 2)
        del self.said[:]
        dancer = self.dancer(NoMouse)
        self.until(lambda: dancer.window and dancer.where)
        self.post(dancer, 0x201, 1, 200, 250)
        self.until(lambda: self.said)
        drawn = dancer.drawn_frames
        self.until(lambda: dancer.drawn_frames > drawn + 5)              # (it goes on dancing)
        dancer.close()
        del self.said[:]
        dancer = self.dancer(show=False)
        with open(self.path, "r+b") as handle:                          # damaged since it was checked
            handle.seek(60)
            handle.write(b"\0\0\0")
        dancer.show(self.path, self.champion)
        self.until(lambda: self.said)
        self.assertIn("is not the file its manifest names", self.said[0])
        dancer.close()
        self.assertFalse(dancer.thread.is_alive())

    def test_a_click_never_takes_the_focus_and_switched_off_nothing_is_left(self):
        # Why: somebody who types or plays must never lose the keyboard to it, and off must mean gone.
        dancer = self.dancer()
        self.until(lambda: dancer.window and dancer.where)
        window, kind = dancer.window, dancer.kind
        self.user.SendMessageW.argtypes = self.user.PostMessageW.argtypes
        self.user.GetWindowLongW.argtypes = (collector.wintypes.HANDLE, ctypes.c_int)
        self.assertEqual(self.user.SendMessageW(window, 0x21, 0, 1 | 0x201 << 16), 3)       # WM_MOUSEACTIVATE: MA_NOACTIVATE
        style = self.user.GetWindowLongW(window, -20)
        self.assertEqual(style & 0x8080088, 0x8080088)      # NOACTIVATE, LAYERED, TOOLWINDOW, TOPMOST
        dancer.show(None)
        self.until(lambda: not dancer.window)
        self.assertFalse(self.user.IsWindow(collector.wintypes.HANDLE(window)))
        dancer.close()
        with self.assertRaises(OSError):                    # its window class is gone, too
            if not self.user.UnregisterClassW(kind, collector.wintypes.HANDLE(dancer.program)):
                raise ctypes.WinError(ctypes.get_last_error())


if __name__ == "__main__":
    unittest.main()
