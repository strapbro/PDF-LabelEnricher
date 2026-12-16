"""Exercise the real sync path using two local databases and an in-memory Drive."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from app import drive_sync as api
from app.drive_sync import DriveError, DriveFile, DriveSync, _request as real_request
from app.item_db import ItemDB

CLIENT = b'{"installed":{"client_id":"test.apps.googleusercontent.com","client_secret":"mock-client"}}'
CALLBACK = "http://127.0.0.1:8080/"
ORIGINAL = b"amazon_sku,location\nSKU-1,A\n"
HOME = ORIGINAL.replace(b",A", b",Home")
WORK = ORIGINAL.replace(b",A", b",Work")


class FakeDrive:
    def __init__(self):
        self.data = ORIGINAL
        self.editable = True
        self.writes = 0
        self.tokens = []
        self.grants = []
        self.change_on_update = False

    def request(self, host, path, *, method="GET", body=None, headers=None):
        if host == "oauth2.googleapis.com":
            assert path == "/token" and method == "POST"
            grant = parse_qs(body)
            self.grants.append(grant)
            if grant["grant_type"] == ["authorization_code"]:
                refresh = "refresh-" + grant["code"][0]
            else:
                refresh = grant["refresh_token"][0]
            return json.dumps({"access_token": "access-" + refresh, "refresh_token": refresh,
                               "scope": api.SCOPE}).encode()
        assert host == "www.googleapis.com"
        assert path.split("?")[0] == ("/upload" if method == "PUT" else "") + "/drive/v2/files/shared"
        self.tokens.append(headers["Authorization"])
        if method == "PUT":
            if self.change_on_update:
                self.data = WORK
            if headers["If-Match"] != self.etag():
                raise DriveError("The Drive file changed during sync.")
            self.writes += 1
            self.data = body
        if "alt=media" in path:
            return self.data
        return json.dumps({"sha256Checksum": hashlib.sha256(self.data).hexdigest(),
                           "etag": self.etag(), "title": "items.csv", "fileSize": str(len(self.data)),
                           "capabilities": {"canEdit": self.editable}, "mimeType": "text/csv",
                           "modifiedDate": "2026-12-16T04:00:00Z"}).encode()

    def etag(self):
        return '"' + hashlib.sha256(self.data).hexdigest() + '"'


class SyncTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.cloud = FakeDrive()
        self.enterContext(patch.object(api, "_request", self.cloud.request))
        if os.name != "nt":
            self.enterContext(patch.object(api, "_protect", lambda data, **_: data))

    def connect(self, name="home", data=ORIGINAL):
        root = self.root / name
        root.mkdir()
        csv = root / "items.csv"
        csv.write_bytes(data)
        sync = DriveSync(ItemDB(csv, {}), root / "test.bin")
        url, state = sync.begin(CLIENT, CALLBACK)
        params = parse_qs(urlsplit(url).query)
        self.assertEqual(params["scope"], [api.SCOPE])
        self.assertEqual(params["trigger_onepick"], ["true"])
        self.assertEqual(params["state"], [state])
        self.assertNotIn("mock-client", url)
        sync.finish(state, state, name, "shared")
        verifier = self.cloud.grants[-1]["code_verifier"][0]
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        self.assertEqual(params["code_challenge"], [challenge])
        self.assertEqual(sync.title(), "items.csv")
        self.assertEqual(csv.read_bytes(), data)
        return sync

    def test_two_accounts_both_directions_restart_noop_backups_and_cache(self):
        a, b = self.connect(), self.connect("work")
        a.db.csv_path.write_bytes(HOME)
        self.assertEqual(a.sync()["action"], "local")
        self.assertEqual(self.cloud.data, HOME)
        self.assertEqual(next(a.db.backups_dir.glob("items_drive_*.csv")).read_bytes(), ORIGINAL)
        self.assertEqual(b.db.load_rows()[0]["location"], "A")
        self.assertEqual(b.sync()["action"], "drive")
        self.assertEqual(b.db.load_rows()[0]["location"], "Home")
        self.assertEqual(next(b.db.backups_dir.glob("items_*.csv")).read_bytes(), ORIGINAL)
        b.db.csv_path.write_bytes(WORK)
        self.assertEqual(b.sync()["action"], "local")
        restarted = DriveSync(a.db, a.path)
        self.assertEqual(restarted.sync()["action"], "drive")
        self.assertEqual(a.db.csv_path.read_bytes(), WORK)
        self.assertEqual(restarted.sync()["action"], "equal")
        self.assertEqual(self.cloud.writes, 2)
        self.assertEqual(set(self.cloud.tokens), {"Bearer access-refresh-work", "Bearer access-refresh-home"})

    def test_first_difference_needs_an_explicit_choice_and_rechecks_both_copies(self):
        a = self.connect(data=HOME)
        prompt = a.sync()
        self.assertFalse(prompt["conflict"])
        self.assertEqual(self.cloud.writes, 0)
        self.cloud.data = WORK
        with self.assertRaises(DriveError):
            a.sync("local", prompt["snapshot"])
        self.assertEqual(self.cloud.data, WORK)
        self.assertEqual(a.db.csv_path.read_bytes(), HOME)
        self.assertEqual(a.sync("drive", a.sync()["snapshot"])["action"], "drive")
        self.assertEqual(a.db.csv_path.read_bytes(), WORK)

    def test_both_changed_stops_until_review_and_backs_up_overwritten_drive_copy(self):
        a = self.connect()
        a.db.csv_path.write_bytes(HOME)
        self.cloud.data = WORK
        prompt = a.sync()
        self.assertTrue(prompt["conflict"])
        self.assertEqual(a.db.csv_path.read_bytes(), HOME)
        self.assertEqual(self.cloud.data, WORK)
        self.assertEqual(a.sync("local", prompt["snapshot"])["action"], "local")
        self.assertEqual(next(a.db.backups_dir.glob("*.csv")).read_bytes(), WORK)
        self.assertEqual(a.sync()["action"], "equal")

    def test_newer_timestamp_cannot_overwrite_another_pcs_edits(self):
        original = ORIGINAL + b"SKU-2,B\n"
        self.cloud.data = original
        home = self.connect(data=original)
        work = self.connect("work", data=original)
        first = original.replace(b"SKU-1,A", b"SKU-1,New")
        second = original.replace(b"SKU-2,B", b"SKU-2,New")
        home.db.csv_path.write_bytes(first)
        self.assertEqual(home.sync()["action"], "local")
        work.db.csv_path.write_bytes(second)
        # An offline edit can have a newer timestamp and still lack the first change.
        for stamp in (1893456000, 1577836800):
            os.utime(work.db.csv_path, (stamp, stamp))
            self.assertTrue(work.sync()["conflict"])
            self.assertEqual(work.db.csv_path.read_bytes(), second)
            self.assertEqual(self.cloud.data, first)
            self.assertEqual(self.cloud.writes, 1)

    def test_no_upload_on_invalid_local_or_failed_backup(self):
        a = self.connect()
        a.db.csv_path.write_bytes(b"amazon_sku,location\nIncomplete")
        with self.assertRaises(DriveError):
            a.sync()
        a.db.csv_path.write_bytes(HOME)
        a.db.backups_dir.parent.write_bytes(b"blocked")
        with self.assertRaises(OSError):
            a.sync()
        self.assertEqual(self.cloud.writes, 0)

    def test_invalid_readonly_or_unbacked_download_cannot_replace_items(self):
        a = self.connect()
        for data in (b"", b"quantity\n12", b"amazon_sku,location\nbad", b"amazon_sku\tlocation\nSKU\tA"):
            self.cloud.data = data
            with self.assertRaises(DriveError):
                a.sync()
        self.cloud.data = WORK
        self.cloud.editable = False
        with self.assertRaises(DriveError):
            a.sync()
        self.cloud.editable = True
        with patch.object(a.db, "create_backup_now", return_value=None), self.assertRaises(OSError):
            a.sync()
        self.assertEqual(a.db.csv_path.read_bytes(), ORIGINAL)
        self.assertEqual(a.sync()["action"], "drive")

    def test_simultaneous_change_on_drive_or_this_pc(self):
        a = self.connect()
        a.db.csv_path.write_bytes(HOME)
        self.cloud.change_on_update = True
        with self.assertRaises(DriveError):
            a.sync()
        self.assertEqual(self.cloud.data, WORK)
        self.assertTrue(a.sync()["conflict"])
        a.db.csv_path.write_bytes(ORIGINAL)
        original_read = DriveFile.read

        def changed_during_download(remote):
            a.db.csv_path.write_bytes(HOME)
            return original_read(remote)

        with patch.object(DriveFile, "read", changed_during_download), self.assertRaises(DriveError):
            a.sync()
        self.assertEqual(a.db.csv_path.read_bytes(), HOME)

    def test_cancel_wrong_state_and_reused_callback_leave_link_unchanged(self):
        a = self.connect()
        before = a.path.read_bytes()
        with self.assertRaises(DriveError):
            a.begin(b'{"web": {}}', CALLBACK)
        _, state = a.begin(CLIENT, CALLBACK)
        for cookie, file in (("wrong", "shared"), (state, ""), (state, "shared")):
            with self.assertRaises(DriveError):
                a.finish(state, cookie, "work", file)
        self.assertEqual(a.path.read_bytes(), before)
        if os.name == "nt":
            self.assertNotIn(b"refresh-home", before)
            self.assertNotIn(b"mock-client", before)
        a.disconnect()
        self.assertFalse(a.path.exists())
        with self.assertRaises(DriveError):
            a.sync()
        self.assertEqual(a.db.csv_path.read_bytes(), self.cloud.data)

    def test_first_use_on_empty_pc_only_accepts_a_valid_copy(self):
        a = self.connect(data=b"amazon_sku,location\n")
        prompt = a.sync()
        self.assertEqual((prompt["local_count"], prompt["drive_count"]), (0, 1))
        with self.assertRaises(DriveError):
            a.sync("local", prompt["snapshot"])
        self.assertEqual(self.cloud.writes, 0)
        self.assertEqual(a.sync("drive", prompt["snapshot"])["action"], "drive")
        self.assertEqual(a.db.csv_path.read_bytes(), ORIGINAL)

    def test_expired_callback_and_missing_permission_do_not_replace_connection(self):
        a = self.connect()
        before = a.path.read_bytes()
        with patch.object(api.time, "monotonic", return_value=123):
            _, state = a.begin(CLIENT, CALLBACK)
        with patch.object(api.time, "monotonic", return_value=724), self.assertRaises(DriveError):
            a.finish(state, state, "work", "shared")
        self.cloud.editable = False
        _, state = a.begin(CLIENT, CALLBACK)
        with self.assertRaises(DriveError):
            a.finish(state, state, "work", "shared")
        self.assertEqual(before, a.path.read_bytes())

    def test_offline_expired_and_version_conflict_do_not_expose_credentials(self):
        a = self.connect()
        a.db.csv_path.write_bytes(HOME)
        with patch.object(api, "HTTPSConnection") as connection:
            for status in (400, 403, 412, 503):
                connection.return_value.getresponse.return_value.status = status
                with self.assertRaises(DriveError) as caught:
                    real_request("oauth2.googleapis.com", "/token", method="POST", body="mock-client")
                self.assertNotIn("mock-client", str(caught.exception))
            connection.return_value.request.side_effect = TimeoutError()
            with patch.object(api, "_request", real_request), self.assertRaises(DriveError):
                a.sync()
        self.assertEqual(self.cloud.writes, 0)
        self.assertEqual(a.db.csv_path.read_bytes(), HOME)
