"""Tests for messages between helpers and ArenaSweats in server/ingest.py: /v1/messages and the admin API the Discord bot
uses. Run:  cd tests && python -m unittest test_server_messages"""

import contextlib
import json
import os
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "server"))

import ingest  # noqa: E402

TOKEN = "t" * 40


class MessagesCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        os.environ["INGEST_DB"] = os.path.join(self.tmp.name, "ingest.db")
        self.addCleanup(os.environ.pop, "INGEST_DB", None)
        self.token_file = os.path.join(self.tmp.name, "admin-token")
        self.set_token(TOKEN)
        ingest.recent.clear()
        ingest.seen_written.clear()
        self.now = 1796000000.0                      # the server's clock, moved by hand in these tests
        ingest.clock = lambda: self.now
        self.addCleanup(setattr, ingest, "clock", time.time)
        self.client = ingest.app.test_client()
        self.names = {}
        self.alice = self.add_key("alice")

    def set_token(self, token):
        """The admin token, as the file beside the database holds it (None: no file)."""
        if token is None:
            os.remove(self.token_file)
        else:
            with open(self.token_file, "w", encoding="utf-8") as file:
                file.write(token + "\n")

    def add_key(self, name):
        """A new install, signed up as collectors do (at the server's clock), known here as `name`."""
        answer = self.client.post("/v1/register").get_json()
        self.names[name] = answer["name"]
        return answer["key"]

    def install_id(self, name):
        with contextlib.closing(ingest.connect()) as db:
            return db.execute("SELECT id FROM contributors WHERE name = ?", (self.names[name],)).fetchone()[0]

    def as_install(self, method, path, key, body=None, headers=None):
        headers = dict({"Authorization": "Bearer " + key}, **(headers or {}))
        return self.client.open(path, method=method, headers=headers,
                                data=None if body is None else json.dumps(body), content_type="application/json")

    def as_admin(self, method, path, body=None, token=TOKEN, headers=None):
        return self.as_install(method, path, token, body, headers)

    def write(self, key, text, **extra):
        return self.as_install("POST", "/v1/messages", key, dict({"text": text}, **extra))

    def read(self, key):
        answer = self.as_install("GET", "/v1/messages", key)
        self.assertEqual(answer.status_code, 200)
        return [(entry["from"], entry["text"]) for entry in answer.get_json()["messages"]]

    def newest(self, key):
        return self.as_install("GET", "/v1/me", key).get_json()["newest_from_us"]


class AdminAccess(MessagesCase):
    ADMIN_CALLS = (("GET", "/admin/v1/messages?after=0", None), ("GET", "/admin/v1/messages/1/log", None),
                   ("POST", "/admin/v1/replies", {"install": 1, "text": "hi"}),
                   ("POST", "/admin/v1/announcements", {"text": "hi"}))

    def test_only_the_admin_token_on_this_machine_opens_the_admin_api(self):
        # Why: whoever opens the admin API reads every helper's messages and logs and can write to every collector, so an
        # install's key, a wrong token, a request from the internet or a server without a token must all be refused.
        self.write(self.alice, "hello", log="line 1")
        for method, path, body in self.ADMIN_CALLS:
            self.assertEqual(self.as_install(method, path, self.alice, body).status_code, 401, path)    # an install's key
            self.assertEqual(self.as_admin(method, path, body, token=TOKEN + "x").status_code, 401, path)
            self.assertEqual(self.as_admin(method, path, body, token="").status_code, 401, path)
            through_nginx = self.as_admin(method, path, body, headers={"X-Real-IP": "203.0.113.5"})
            self.assertEqual(through_nginx.status_code, 403, path)
            self.assertEqual(self.as_admin(method, "/collector" + path, body).status_code, 401, path)  # (not a route)
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages?after=0").status_code, 200)
        self.assertEqual(self.as_admin("GET", "/v1/messages").status_code, 401)       # the token is no install's key
        self.assertEqual(self.as_admin("GET", "/v1/me").status_code, 401)
        self.set_token("short")
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages?after=0", token="short").status_code, 503)
        self.set_token(None)
        off = self.as_admin("GET", "/admin/v1/messages?after=0", token="")
        self.assertEqual((off.status_code, off.get_json()["error"]),
                         (503, "the admin API is off: there is no admin-token file"))
        # Every admin route is under /admin/, so check_key sees all of them.
        self.assertEqual([rule.rule for rule in ingest.app.url_map.iter_rules() if "admin" in rule.endpoint],
                         [rule.rule for rule in ingest.app.url_map.iter_rules() if rule.rule.startswith("/admin/")])


class Messages(MessagesCase):
    def test_a_helper_and_the_admin_write_to_each_other_and_nobody_else_sees_it(self):
        # Why: a reply shown in the wrong collector would put one helper's private conversation, or a log with their PC's
        # details, in front of another, and a message the relay misses is never answered.
        bob = self.add_key("bob")
        collector = {"User-Agent": "arenasweats-collector/0.4.0", "X-Collector-State": "collecting"}
        self.as_install("POST", "/v1/work", self.alice, {"platform": "HN1", "reports": []}, headers=collector)
        self.assertEqual(self.newest(self.alice), 0)
        sent = self.as_install("POST", "/v1/messages", self.alice,
                               {"text": "  收集器一直显示等待客户端  ", "log": "日志 line\n"}, headers=collector)
        self.assertEqual(sent.status_code, 200)
        self.assertEqual(sent.get_json(), {"id": 1, "at": int(self.now)})
        self.write(bob, "bob here")
        relayed = self.as_admin("GET", "/admin/v1/messages?after=0").get_json()["messages"]
        self.assertEqual(relayed[0], {"id": 1, "at": int(self.now), "install": self.install_id("alice"),
                                      "name": self.names["alice"],
                                      "server": "HN1", "version": "0.4.0", "state": "collecting",
                                      "text": "收集器一直显示等待客户端", "has_log": True})
        self.assertEqual((relayed[1]["install"], relayed[1]["server"], relayed[1]["has_log"]),
                         (self.install_id("bob"), None, False))
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages?after=1").get_json()["messages"][0]["id"], 2)
        log = self.as_admin("GET", "/admin/v1/messages/1/log")
        self.assertEqual((log.status_code, log.mimetype, log.get_data(as_text=True)), (200, "text/plain", "日志 line"))
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages/2/log").status_code, 404)

        self.now += 60
        reply = self.as_admin("POST", "/admin/v1/replies", {"install": self.install_id("alice"), "text": "请重启 League"})
        self.assertEqual(reply.get_json(), {"id": 3, "at": int(self.now)})
        self.assertEqual(self.as_admin("POST", "/admin/v1/replies", {"install": 999, "text": "x"}).status_code, 404)
        self.assertEqual((self.newest(self.alice), self.newest(bob)), (3, 0))
        self.assertEqual(self.read(self.alice), [("you", "收集器一直显示等待客户端"), ("us", "请重启 League")])
        self.assertEqual(self.read(bob), [("you", "bob here")])
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages?after=2").get_json()["messages"], [])   # (ours: not relayed)

        # An announcement reaches every install made before it, and none made after.
        self.now += 60
        self.assertEqual(self.as_admin("POST", "/admin/v1/announcements", {"text": "新版本 0.4"}).get_json()["id"], 4)
        self.now += 1
        carol = self.add_key("carol")
        self.assertEqual((self.newest(self.alice), self.newest(bob), self.newest(carol)), (4, 4, 0))
        self.assertEqual(self.read(bob), [("you", "bob here"), ("us", "新版本 0.4")])
        self.assertEqual(self.read(carol), [])
        self.assertNotIn("日志", self.as_install("GET", "/v1/messages", self.alice).get_data(as_text=True)
                         .encode().decode("unicode_escape"))                      # the log is never shown to an install

    def test_messages_are_checked_and_limited_per_day(self):
        # Why: these limits are all that stops one install filling the shared disk or the admin's phone.
        self.assertEqual(self.write(self.alice, "").status_code, 400)
        self.assertEqual(self.write(self.alice, "   ").status_code, 400)
        self.assertEqual(self.write(self.alice, "x" * (ingest.MAX_MESSAGE_CHARS + 1)).status_code, 400)
        self.assertEqual(self.write(self.alice, 5).status_code, 400)
        self.assertEqual(self.write(self.alice, "\ud800").status_code, 400)            # cannot be stored
        self.assertEqual(self.write(self.alice, "x", log="y" * (ingest.MAX_LOG_CHARS + 1)).status_code, 400)
        self.assertEqual(self.write(self.alice, "x", log=["not text"]).status_code, 400)
        no_log = self.write(self.alice, "x" * ingest.MAX_MESSAGE_CHARS, log="  ").get_json()["id"]
        self.assertFalse(self.as_admin("GET", "/admin/v1/messages").get_json()["messages"][0]["has_log"])
        self.assertEqual(no_log, 1)
        self.now = self.now - self.now % 86400 + 2 * 86400 - 10                       # the last seconds of the next UTC day
        for _ in range(ingest.MESSAGES_PER_DAY):
            self.assertEqual(self.write(self.alice, "x", log="y" * ingest.MAX_LOG_CHARS).status_code, 200)
        over = self.write(self.alice, "x")
        self.assertEqual((over.status_code, over.headers["Retry-After"]), (429, "10"))
        self.assertEqual(self.write(self.add_key("bob"), "x").status_code, 200)           # others are unaffected
        self.now += 10                                                                # the next UTC day
        self.assertEqual(self.write(self.alice, "x").status_code, 200)
        self.assertEqual(self.as_admin("POST", "/admin/v1/announcements", {"text": " "}).status_code, 400)
        self.assertEqual(self.as_admin("POST", "/admin/v1/replies", {"install": "1", "text": "x"}).status_code, 400)
        self.assertEqual(self.as_admin("GET", "/admin/v1/messages?after=-1").status_code, 400)


if __name__ == "__main__":
    unittest.main()
