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
        self.title = "items.csv"
        self.modified = "2026-12-16T04:00:00Z"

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
            self.modified = "2026-12-17T01:23:45Z"
        if "alt=media" in path:
            return self.data
        return json.dumps({"sha256Checksum": hashlib.sha256(self.data).hexdigest(),
                           "etag": self.etag(), "title": self.title, "fileSize": str(len(self.data)),
                           "capabilities": {"canEdit": self.editable}, "mimeType": "text/csv",
                           "modifiedDate": self.modified}).encode()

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

    def test_startup_only_checks_previously_linked_pcs_once_and_skips_matching_media(self):
        unlinked = DriveSync(ItemDB(self.root / "items.csv", {}), self.root / "missing.bin")
        self.assertIsNone(unlinked.startup_check())
        self.assertEqual(self.cloud.grants, [])
        linked = self.connect()
        self.assertIsNone(linked.startup_check())
        restarted = DriveSync(linked.db, linked.path)
        before = restarted.path.read_bytes()
        self.cloud.tokens.clear()
        self.cloud.grants.clear()
        with patch.object(DriveFile, "read", side_effect=AssertionError("unexpected media download")):
            self.assertIsNone(restarted.startup_check())
            self.assertIsNone(restarted.startup_check())
        self.assertEqual((len(self.cloud.grants), len(self.cloud.tokens), self.cloud.writes), (1, 1, 0))
        self.assertEqual(restarted.path.read_bytes(), before)
        self.assertEqual(restarted.db.csv_path.read_bytes(), ORIGINAL)
        self.assertFalse(restarted.db.backups_dir.exists())

    def test_disconnect_or_explicit_sync_supersedes_the_launch_check(self):
        linked = self.connect()
        restarted = DriveSync(linked.db, linked.path)
        restarted.sync()
        self.assertFalse(restarted.startup_pending)
        self.cloud.grants.clear()
        self.assertIsNone(restarted.startup_check())
        restarted = DriveSync(linked.db, linked.path)
        restarted.disconnect()
        self.assertIsNone(restarted.startup_check())
        self.assertEqual(self.cloud.grants, [])

    def test_startup_two_pc_handoff_previews_each_direction_before_backup_and_transfer(self):
        home, work = self.connect(), self.connect("work")
        edited = HOME + b"SKU-2,B\n"
        home.db.csv_path.write_bytes(edited)
        for linked, choice, here, there, writes in (
            (home, "local", edited, ORIGINAL, 0), (work, "drive", ORIGINAL, edited, 1)
        ):
            with self.subTest(choice=choice):
                restarted = DriveSync(linked.db, linked.path)
                state = linked.path.read_bytes()
                self.cloud.tokens.clear()
                prompt = restarted.startup_check()
                self.assertIsNone(restarted.startup_check())
                self.assertEqual(len(self.cloud.tokens), 2)
                self.assertEqual(prompt["changed"], choice)
                self.assertFalse(prompt["conflict"])
                self.assertEqual(prompt[choice + "_changes"], {"added": 1, "updated": 1, "removed": 0})
                other = "drive" if choice == "local" else "local"
                self.assertEqual(prompt[other + "_changes"], {"added": 0, "updated": 1, "removed": 1})
                self.assertEqual(linked.db.csv_path.read_bytes(), here)
                self.assertEqual((self.cloud.data, self.cloud.writes), (there, writes))
                self.assertEqual(linked.path.read_bytes(), state)
                self.assertFalse(linked.db.backups_dir.exists())
                result = restarted.sync(choice, prompt["snapshot"])
                self.assertEqual(result["action"], choice)
                self.assertEqual(linked.details()[1][0]["changes"], prompt[choice + "_changes"])
                self.assertEqual(linked.db.csv_path.read_bytes(), edited)
                self.assertEqual(self.cloud.data, edited)
                self.assertEqual([p.read_bytes() for p in linked.db.backups_dir.glob("*.csv")], [ORIGINAL])
        self.assertEqual(self.cloud.writes, 1)

    def test_startup_conflict_and_stale_choices_leave_changes_intact(self):
        linked = self.connect()
        for side in ("local", "drive"):
            linked.db.csv_path.write_bytes(HOME)
            self.cloud.data = WORK
            restarted = DriveSync(linked.db, linked.path)
            prompt = restarted.startup_check()
            self.assertTrue(prompt["conflict"])
            self.assertEqual(prompt["changed"], "")
            if side == "local":
                linked.db.csv_path.write_bytes(ORIGINAL)
            else:
                self.cloud.data = ORIGINAL
            with self.assertRaisesRegex(DriveError, "changed since"):
                restarted.sync("drive" if side == "local" else "local", prompt["snapshot"])
            self.assertEqual(linked.db.csv_path.read_bytes(), ORIGINAL if side == "local" else HOME)
            self.assertEqual(self.cloud.data, WORK if side == "local" else ORIGINAL)
            self.assertEqual(self.cloud.writes, 0)
            self.assertFalse(linked.db.backups_dir.exists())

    def test_startup_rejects_invalid_or_changed_media_and_manual_sync_can_retry(self):
        linked = self.connect()
        self.cloud.data = b"not an item export"
        with self.assertRaisesRegex(DriveError, "Invalid or empty"):
            DriveSync(linked.db, linked.path).startup_check()

        def interrupted(host, path, **kwargs):
            if "alt=media" in path:
                if side == "local":
                    linked.db.csv_path.write_bytes(HOME)
                else:
                    self.cloud.data = HOME
            return self.cloud.request(host, path, **kwargs)

        for side in ("drive", "local"):
            self.cloud.data = WORK
            restarted = DriveSync(linked.db, linked.path)
            with patch.object(api, "_request", interrupted), self.assertRaises(DriveError):
                restarted.startup_check()
            self.assertIsNone(restarted.startup_check())
            self.assertEqual(linked.db.csv_path.read_bytes(), HOME if side == "local" else ORIGINAL)
            self.assertEqual(self.cloud.writes, 0)
        self.assertTrue(restarted.sync()["conflict"])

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

    def test_receipt_counts_changes_on_the_receiving_side_and_uses_new_drive_time(self):
        self.cloud.data = b"amazon_sku,walmart_sku,ebay_item_number,location,last_seen\nA,,,1,old\n,W,,2,old\n,,E,3,old\n"
        home = self.connect(data=self.cloud.data)
        work = self.connect("work", self.cloud.data)
        self.cloud.title = "New name.csv"
        home.db.csv_path.write_bytes(
            b"amazon_sku,walmart_sku,ebay_item_number,location,last_seen\n"
            b",,E,3,new\n,W,,4,old\nB,,,5,today\nC,,,6,today\n")
        for sync, direction in [(home, "local"), (work, "drive")]:
            key = sync.sync()["receipt"]
            self.assertIsNone(sync.take_receipt("wrong-key"))
            receipt = sync.take_receipt(key)
            self.assertIsNone(sync.take_receipt(key))
            self.assertEqual(receipt["action"], direction)
            self.assertEqual(receipt["title"], self.cloud.title)
            self.assertEqual(receipt["modified"], "2026-12-17T01:23:45Z")
            self.assertEqual(receipt["changes"], {"added": 2, "updated": 1, "removed": 1})
            self.assertEqual(DriveSync(sync.db, sync.path).details(), (self.cloud.title, [receipt]))
            match = sync.take_receipt(sync.sync()["receipt"])
            self.assertEqual(match["action"], "equal")
            self.assertIsNone(match["changes"])
            self.assertEqual(sync.details()[1], [receipt])

    def test_history_is_bounded_and_does_not_record_failures_or_store_item_details(self):
        sync = self.connect()
        for i in range(7):
            self.cloud.data = ORIGINAL.replace(b",A", f",PRIVATE-{i}".encode())
            sync.sync()
        history = sync.details()[1]
        self.assertEqual(len(history), 5)
        self.assertNotIn("PRIVATE-", json.dumps(history))
        self.assertNotIn("SKU-1", json.dumps(history))
        sync.db.csv_path.write_bytes(HOME)
        with self.assertRaises(DriveError):
            sync.sync(expected_local=hashlib.sha256(WORK).hexdigest())
        self.cloud.change_on_update = True
        with self.assertRaises(DriveError):
            sync.sync()
        self.assertEqual(sync.details()[1], history)
        self.assertTrue(sync.sync()["conflict"])
        self.assertEqual(sync.details()[1], history)
        sync.disconnect()
        self.assertFalse(sync.path.exists())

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

    def test_zero_byte_file_does_not_claim_a_backup(self):
        sync = self.connect(data=b"")
        result = sync.sync("drive", sync.sync()["snapshot"])
        receipt = sync.take_receipt(result["receipt"])
        self.assertFalse(receipt["backed_up"])
        self.assertEqual(receipt["changes"]["added"], 1)
        self.assertEqual(sync.db.csv_path.read_bytes(), ORIGINAL)

    def test_restore_previous_drive_file_then_sync_it_back_to_another_pc(self):
        home, work = self.connect(), self.connect("work")
        home.db.csv_path.write_bytes(HOME)
        home.sync()
        work.sync()
        self.assertEqual(work.db.csv_path.read_bytes(), HOME)
        previous = next(home.db.backups_dir.glob("items_drive_*.csv"))
        with previous.open("rb") as source:
            undo = home.db.replace_from_upload(source)
        self.assertEqual(undo.read_bytes(), HOME)
        self.assertEqual(home.db.csv_path.read_bytes(), ORIGINAL)
        self.assertEqual(self.cloud.data, HOME)
        self.assertEqual(home.sync()["action"], "local")
        self.assertEqual(work.sync()["action"], "drive")
        self.assertEqual(self.cloud.data, ORIGINAL)
        self.assertEqual(work.db.csv_path.read_bytes(), ORIGINAL)
        self.assertEqual(work.sync()["action"], "equal")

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
