"""Workflow regressions. Use temporary app data and never open or print files."""
from __future__ import annotations

import asyncio
import io
import json
import os
import time
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlencode, urlparse

import fitz
from starlette.requests import Request

from app import ui_server as ui
from app import drive_sync
from app.batch_manager import BatchManager
from test_drive_sync import CLIENT, CALLBACK, FakeDrive
from test_label_inputs import ID1, bulk_zip, label_pdf, order, settings_for, write_orders
from test_walmart_and_duplicates import walmart_report


def endpoint(url: str):
    return next(route.endpoint for route in ui.app.routes if route.path == url)


def request(url: str, data=None) -> Request:
    async def receive():
        return {"type": "http.request", "body": urlencode(data or {}, doseq=True).encode()}

    return Request({
        "type": "http", "path": url, "method": "POST" if data else "GET",
        "headers": [(b"content-type", b"application/x-www-form-urlencoded")],
        "query_string": b"", "scheme": "http", "server": ("localhost", 80),
    }, receive)


class WorkspaceTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.settings = settings_for(self.root)
        self.manager = BatchManager(self.settings)
        self.db = self.manager.item_db
        self.enterContext(patch.multiple(ui, settings=self.settings, batch_manager=self.manager, item_db=self.db))
        self.print_file = self.enterContext(patch.object(ui, "_print_file"))
        self.addCleanup(ui._templates.cache_clear)

    def assert_redirect(self, response, path):
        self.assertEqual(response.status_code, 303)
        location = urlparse(response.headers["location"])
        self.assertEqual(location.path, path)
        self.assertNotIn("open_pdf=", location.query)
        self.print_file.assert_not_called()

    def seed_review(self):
        self.db.save_rows([
            dict(platform="amazon", amazon_sku=sku, custom_label=sku, needs_review="1",
                 needs_review_reason="Auto-added from batch")
            for sku in ("Red", "Blue")
        ])

    def test_marketplace_names_show_real_links_without_rewriting_the_csv(self):
        self.db.save_rows([
            dict(ebay_item_number="123456789012", amazon_sku="A1", amazon_asin="B000TEST01",
                 walmart_sku="W1", custom_label="Hose", needs_review="1"),
            dict(amazon_asin="B000TEST02", walmart_sku="W2", custom_label="Filter", needs_review="1"),
            dict(ebay_item_number="123456789013", custom_label="Filter", needs_review="1"),
            dict(amazon_sku="A3", ebay_item_number="123456789014", needs_review="1"),
            dict(walmart_sku="W4", ebay_item_number="123456789015", needs_review="1"),
        ])
        original = self.db.csv_path.read_bytes()
        for path in ("/items", "/items/review", "/"):
            with self.subTest(path=path):
                page = endpoint(path)(request(path)).body.decode()
                self.assertIn("Amazon · eBay · Walmart", page)
                self.assertIn("Amazon · Walmart", page)
                self.assertIn("Amazon · eBay", page)
                self.assertIn("eBay · Walmart", page)
                if path != "/":
                    self.assertIn("Amazon · Walmart | Filter | same custom label", page)
                    self.assertNotIn("Filter | Filter", page)
        self.assertEqual(self.db.csv_path.read_bytes(), original)

    def test_dashboard_uses_one_snapshot_and_cached_templates_respect_ui_changes(self):
        self.seed_review()
        with patch.object(self.db, "load_rows", wraps=self.db.load_rows) as load, \
                patch.object(self.manager, "latest_batch_reprocess_candidates") as preview:
            dashboard = endpoint("/")(request("/"))
            self.assertEqual(dashboard.context["auto_added_review_count"], 2)
            self.assertEqual(dashboard.context["needs_review_count"], 2)
            self.assertEqual(load.call_count, 1)
            preview.assert_not_called()
        self.settings.config["ui"].update(language_mode="ko", theme_mode="light", font_mode="comic")
        second = endpoint("/")(request("/"))
        self.assertIs(dashboard.template, second.template)
        self.assertIn('lang="ko"', second.body.decode())
        self.assertIn("theme-light ui-font-comic", second.body.decode())
        self.assertIn(ui.translate_ui("Dashboard", lang="ko"), second.body.decode())

    def test_log_tail_keeps_unicode_and_long_lines_across_block_boundaries(self):
        log = self.root / "test.log"
        self.assertEqual(ui._tail_log(log), [])
        lines = [str(index) + " 언어" * 55 for index in range(230)] + ["長" * 9000]
        for end in ("", "\n"):
            log.write_text("\n".join(lines) + end, encoding="utf-8")
            self.assertEqual(ui._tail_log(log), lines[-50:])

    def test_review_filter_preserves_other_flags_and_still_saves_edits(self):
        self.seed_review()
        rows = ui._rows_with_keys(self.db.load_rows())
        data = {"source_page": "review", "row_0_row_key": rows[0]["_row_key"],
                "row_1_row_key": rows[1]["_row_key"], "row_1_keep_review": "1",
                "row_0_custom_label": "Checked", "row_1_location": "Bin 2"}
        response = asyncio.run(endpoint("/items/save")(request("/items/save", data)))
        self.assert_redirect(response, "/items/review")
        checked, hidden = self.db.load_rows()
        self.assertEqual((checked["needs_review"], checked["custom_label"]), ("0", "Checked"))
        self.assertEqual((hidden["needs_review"], hidden["location"]), ("1", "Bin 2"))
        self.assertEqual(self.db.auto_added_review_count(), 1)

    def test_empty_review_submission_cannot_clear_new_arrivals(self):
        self.seed_review()
        asyncio.run(endpoint("/items/save")(request("/items/save", {"source_page": "review"})))
        self.assertEqual(self.db.auto_added_review_count(), 2)

    def test_unresolved_then_review_before_print_even_with_force_open(self):
        self.seed_review()
        self.manager._save_unresolved_queue([{"label_pdf": "missing.pdf"}])
        action = endpoint("/batch/open-combined-latest")
        self.assert_redirect(action("1", None), "/unprocessed")
        self.manager.clear_unresolved_queue()
        self.assert_redirect(action("1", None), "/items/review")
        self.db.clear_needs_review_with_mode("clear_flags")
        self.assertIsNone(ui._queue_guard_redirect())
        self.assertEqual(len(self.db.load_rows()), 2)

    def test_quick_and_standard_processing_do_not_print_or_open_with_queues(self):
        self.seed_review()
        with patch.object(self.manager, "process_batch", return_value={"ok": True, "report": {"summary": {"matched": 1}}}), \
                patch.object(self.manager, "combine_latest_output_pdfs") as combine:
            for quick in ("process", "upload_process_open"):
                for queue, expected in (([{"label_pdf": "dummy.pdf"}], "/unprocessed"), ([], "/items/review")):
                    self.manager._save_unresolved_queue(queue)
                    response = asyncio.run(endpoint("/process")(request("/process"), "include", quick, "1"))
                    self.assert_redirect(response, expected)
            combine.assert_not_called()

    def test_selected_reprocess_cannot_open_a_partial_pdf(self):
        self.seed_review()
        with patch.object(self.manager, "reprocess_selected_from_latest", return_value={
            "ok": True, "combined": {"ok": True, "path": "partial.pdf"},
        }):
            path = "/process/reprocess-selected"
            response = asyncio.run(endpoint(path)(request(path, {"selected_labels": ["a"]})))
            self.assert_redirect(response, "/items/review")

    def test_blank_history_cannot_block_upload_stale_open_or_selected_replay(self):
        self.db.save_rows([dict(platform="amazon", amazon_sku="SKU-0", custom_label="Pouch")])
        incoming = self.settings.incoming_batch_folder
        write_orders(incoming / "orders.txt", (ID1,))
        (incoming / (ID1 + ".pdf")).write_bytes(label_pdf(order_id=ID1))
        old = self.settings.processed_root_folder / (datetime.now() - timedelta(days=28)).strftime("batch_%Y%m%d_%H%M%S_%f")
        old.mkdir()
        report = old / "batch_report.json"
        report.write_text('{"timestamp":"","results":[]}')
        fresh = self.manager.process_batch()
        self.assertTrue(fresh["ok"], fresh)
        report.write_text('{"results":[]}')
        # A restored older folder may have a newer filesystem modification time.
        touched = time.time() + 60
        os.utime(old, (touched, touched))
        self.assertEqual(self.manager._latest_batch_dir(), Path(fresh["batch_dir"]))
        self.assertEqual(endpoint("/batch-table")(request("/batch-table")).context["selected_batch"],
                         Path(fresh["batch_dir"]).name)
        self.settings.config["print_layout"]["font_size"] += 1
        action = endpoint("/batch/open-combined-latest")
        self.assertIn("stale_open=1", action(None, None).headers["location"])
        self.assertIn("open_pdf=", action(None, "1").headers["location"])
        selected = self.manager.reprocess_selected_from_latest([ID1])
        self.assertEqual(selected["combined"]["count"], 1)
        self.assertEqual(report.read_text(), '{"results":[]}')
        self.print_file.assert_not_called()

    def test_queue_resolution_restores_date_and_preserves_damaged_report(self):
        batch = self.settings.processed_root_folder / "batch_20240102_030405_678900"
        batch.mkdir()
        report = batch / "batch_report.json"
        source = self.root / "sample.pdf"
        source.write_bytes(label_pdf(order_id=ID1))
        entry = {"label_pdf": str(source), "order": order()}
        self.manager._save_unresolved_queue([entry])
        report.write_text('{"results":')
        self.assertFalse(self.manager.resolve_unmatched(str(source), ID1)["ok"])
        self.assertEqual(report.read_text(), '{"results":')
        self.assertEqual(len(self.manager._load_unresolved_queue()), 1)
        self.assertFalse((batch / "output_pdfs").exists())
        report.unlink()
        self.assertTrue(self.manager.resolve_unmatched(str(source), ID1)["ok"])
        self.assertEqual(json.loads(report.read_text())["timestamp"], "20240102_030405_678900")
        self.assertEqual(self.manager._load_unresolved_queue(), [])

    def test_cancel_and_clear_after_duplicate_zip_preserve_other_work(self):
        incoming = self.settings.incoming_batch_folder
        write_orders(incoming / "orders.txt", (ID1,))
        archive = bulk_zip(ids=(ID1,))
        (incoming / "a.zip").write_bytes(archive)
        (incoming / "b.zip").write_bytes(archive)
        self.seed_review()
        self.manager._save_unresolved_queue([{"label_pdf": "pending.pdf"}])
        manual = self.settings.manual_incoming_folder / "manual.pdf"
        manual.write_bytes(label_pdf())
        processed = self.settings.processed_root_folder / "kept.pdf"
        processed.write_bytes(label_pdf())
        protected = [self.db.csv_path, self.manager.unresolved_queue_path, manual, processed]
        before = [path.read_bytes() for path in protected]
        warning = asyncio.run(endpoint("/process")(request("/process"), "confirm", "upload_process_open", "1"))
        self.assertEqual(len(warning.context["duplicates"]), 1)
        self.assertIn('action="/staged/clear"', warning.body.decode())
        dashboard = endpoint("/")(request("/"))
        self.assertEqual(dashboard.context["status"]["staged_file_count"], 3)
        self.assertIn('id="clearStagedFilesBtn"', dashboard.body.decode().split('class="card latest"')[0])
        self.assertEqual((incoming / "a.zip").read_bytes(), archive)
        cleared = endpoint("/staged/clear")()
        self.assert_redirect(cleared, "/")
        self.assertIn("Cleared+3+", cleared.headers["location"])
        self.assertFalse(any(p.is_file() for p in incoming.rglob("*")))
        self.assertEqual([path.read_bytes() for path in protected], before)

    def test_locked_staging_stops_rerun_before_it_can_mix_batches(self):
        incoming = self.settings.incoming_batch_folder
        write_orders(incoming / "orders.txt", (ID1,))
        (incoming / (ID1 + ".pdf")).write_bytes(label_pdf(order_id=ID1))
        self.assertTrue(self.manager.process_batch()["ok"])
        locked = incoming / "next.txt"
        locked.write_text("pending")
        with patch.object(Path, "unlink", side_effect=PermissionError), \
                patch.object(self.manager, "process_batch") as process:
            response = endpoint("/staged/clear")()
            self.assertIn("Could+not+clear", response.headers["location"])
            self.assertFalse(self.manager.reprocess_latest_batch()["ok"])
            self.assertFalse(self.manager.reprocess_selected_from_latest([ID1])["ok"])
            process.assert_not_called()
        self.assertEqual(locked.read_text(), "pending")
        self.assertFalse((incoming / "_source_manifest.json").exists())

    def test_stale_output_rerun_rechecks_new_unresolved_labels(self):
        def rerun():
            self.manager._save_unresolved_queue([{"label_pdf": "new.pdf"}])
            return {"ok": True, "report": {"summary": {"matched": 1}}}

        with patch.object(ui, "_settings_changed_since_latest_batch", return_value=True), \
                patch.object(self.manager, "reprocess_latest_batch", side_effect=rerun), \
                patch.object(self.manager, "combine_latest_output_pdfs") as combine:
            self.assert_redirect(endpoint("/batch/open-combined-latest")(None, "1"), "/unprocessed")
            combine.assert_not_called()

    def test_saved_variation_then_review_then_open_and_reprocess(self):
        self.seed_review()
        self.db.save_rows(self.db.load_rows() + [dict(
            platform="amazon", amazon_sku="SKU-0", custom_label="Pouch",
            variation_options='Small | Large "XL"', location="A1")])
        incoming = self.settings.incoming_batch_folder
        write_orders(incoming / "orders.txt", (ID1,))
        (incoming / (ID1 + ".pdf")).write_bytes(label_pdf(order_id=ID1))
        self.assertTrue(self.manager.process_batch()["ok"])
        row, = self.manager._load_unresolved_queue()
        self.assertEqual(row["reason"], "multi_variation_choice_required")
        path = "/resolve/save-process-all-variations"
        response = asyncio.run(endpoint(path)(request(path, {
            "label_pdf": row["label_pdf"], "order_id": ID1, "variant_choice": 'Large "XL"',
        })))
        self.assert_redirect(response, "/items/review")
        self.assertEqual(self.manager._load_unresolved_queue(), [])
        self.db.clear_needs_review_with_mode("clear_flags")
        self.assertIn("open_pdf=", endpoint("/batch/open-combined-latest")("1", None).headers["location"])
        self.assertTrue(self.manager.reprocess_latest_batch()["ok"])
        self.assertEqual(self.manager.latest_batch_snapshot()["summary"]["matched"], 1)
        self.assertEqual(self.manager._load_unresolved_queue(), [])

    def test_walmart_ups_usps_handoff_uses_final_address_through_output(self):
        incoming = self.settings.incoming_batch_folder
        walmart_report(incoming / "PO_Data.xlsx")
        with fitz.open() as document:
            page = document.new_page(width=288, height=432)
            page.insert_text((20, 40), "WALMART\nUPS GROUND SAVER\nSHIP TO: ALEX EXAMPLE\n"
                             "10 HANDOFF AVE\nHANDOFF CITY CA 90210\nUSPS PARCEL SELECT\n"
                             "USPS Deliver To:\nJANE SAMPLE\n10 EXAMPLE AVE\nTEST CITY TX 01234", fontsize=10)
            document.save(incoming / "combo.pdf")
        result = self.manager.process_batch()
        self.assertTrue(result["ok"])
        match, = self.manager.latest_batch_snapshot()["matched"]
        self.assertEqual(match["order_id"], "200000000000001")
        self.assertEqual(match["platform"], "walmart")
        with fitz.open(match["output_pdf"]) as document:
            self.assertIn("WM-SKU", document[0].get_text())
        self.assert_redirect(ui._queue_guard_redirect(), "/items/review")

    def test_drive_sign_in_explains_access_before_connecting_in_all_languages(self):
        with patch.object(ui, "drive") as drive:
            drive.path.is_file.return_value = False
            for lang in ("en", "ko", "zh_cn", "zh_tw"):
                with self.subTest(lang=lang):
                    self.settings.config["ui"]["language_mode"] = lang
                    page = endpoint("/items/drive")(request("/items/drive")).body.decode()
                    for slug in ("privacy", "terms"):
                        url = f"https://strapbro.github.io/PDF-LabelEnricher/{slug}.html"
                        self.assertLess(page.index(url), page.index('action="/items/drive/connect"'))
                    for key in ("Setup file from your team (.json)", "Privacy policy", "Terms of service",
                                "The app checks the selected CSV at startup. Only syncing can replace a copy. Backups stay on this PC."):
                        label = ui.translate_ui(key, lang=lang)
                        self.assertIn(label, page)
                        if lang != "en":
                            self.assertNotEqual(label, key)
            drive.sync.assert_not_called()
            drive.begin.assert_not_called()

    def test_drive_setup_requires_local_origin_and_no_account_for_manual_transfers(self):
        action = endpoint("/items/drive/{action}")
        with patch.object(ui, "drive") as drive:
            drive.path.is_file.return_value = False
            page = endpoint("/items")(request("/items"))
            self.assertIn('href="/items/drive"', page.body.decode())
            self.assertIn('action="/items/replace"', page.body.decode())
            self.assertIn('href="/items/export"', page.body.decode())
            self.assertNotIn('action="/items/drive/sync"', page.body.decode())
            drive.path.is_file.return_value = True
            dashboard = endpoint("/")(request("/"))
            self.assertIn('action="/items/drive/sync"', dashboard.body.decode())
            for origin in (b"https://example.invalid", b"http://127.0.0.1:8081"):
                req = request("/items/drive/sync")
                req.scope.update(server=("127.0.0.1", 8080), headers=[
                    (b"host", b"127.0.0.1:8080"), (b"origin", origin)])
                self.assert_redirect(action(req, "sync", None, "", "", "dashboard"), "/items/drive")
            drive.sync.assert_not_called()
            req = request("/items/drive/sync")
            req.scope.update(server=("127.0.0.1", 8080), headers=[
                (b"host", b"127.0.0.1:8080"), (b"origin", b"http://127.0.0.1:8080")])
            drive.sync.return_value = {"action": "equal", "receipt": "test"}
            self.assert_redirect(action(req, "sync", None, "", "", "dashboard"), "/")
            drive.sync.assert_called_once_with("", "")

    def link_drive(self):
        self.seed_review()
        self.cloud = FakeDrive()
        self.cloud.data = self.db.csv_path.read_bytes()
        self.enterContext(patch.object(drive_sync, "_request", self.cloud.request))
        if os.name != "nt":
            self.enterContext(patch.object(drive_sync, "_protect", lambda data, **_: data))
        sync = drive_sync.DriveSync(self.db, self.root / "sync.bin")
        self.enterContext(patch.object(ui, "drive", sync))
        _, state = sync.begin(CLIENT, CALLBACK)
        sync.finish(state, state, "test", "shared")

    def startup_request(self, origin=b"http://127.0.0.1:8080", host=b"127.0.0.1:8080"):
        path = "/items/drive/startup"
        req = request(path, {"check": "1"})
        req.scope.update(server=("127.0.0.1", 8080), headers=[(b"host", host), (b"origin", origin)])
        return endpoint(path)(req)

    def test_dashboard_startup_is_read_only_and_requires_a_local_post(self):
        self.link_drive()
        self.assertNotIn("driveStartup", endpoint("/")(request("/")).body.decode())
        ui.drive = drive_sync.DriveSync(self.db, ui.drive.path)
        self.cloud.tokens.clear()
        self.assertIn("driveStartup", endpoint("/")(request("/")).body.decode())
        self.assertEqual(self.startup_request(origin=b"https://example.invalid").status_code, 403)
        self.assertEqual(self.startup_request(host=b"example.invalid").status_code, 403)
        self.assertEqual(self.cloud.tokens, [])
        response = self.startup_request()
        self.assertEqual((response.status_code, response.body), (204, b""))
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertNotIn("driveStartup", endpoint("/")(request("/")).body.decode())
        self.assertEqual(self.startup_request().status_code, 204)
        self.assertEqual(len(self.cloud.tokens), 1)

    def test_startup_preview_escapes_titles_and_preserves_review_until_confirmed(self):
        self.link_drive()
        self.cloud.title = "<img src=x>.csv"
        self.cloud.data = b"amazon_sku,location\nNew,B\n"
        for lang in ("en", "ko", "zh_cn", "zh_tw"):
            self.settings.config["ui"]["language_mode"] = lang
            ui.drive = drive_sync.DriveSync(self.db, ui.drive.path)
            response = self.startup_request()
            page = response.body.decode()
            self.assertEqual(response.headers["cache-control"], "no-store")
            self.assertNotIn("<img", page)
            self.assertIn("&lt;img src=x&gt;.csv", page)
            self.assertNotIn("refresh-test", page)
            self.assertEqual(page.count('action="/items/drive/sync"'), 2)
            self.assertEqual(page.count('name="back" value="dashboard"'), 2)
            self.assertEqual(page.count('name="snapshot"'), 2)
            self.assertEqual(page.count("data-confirm="), 2)
            self.assertEqual(page.count("btn-primary"), 1)
            self.assertIn("data-dismiss-check", page)
            self.assertIn(self.cloud.modified, page)
            self.assertIn(ui._ui("Only Google Drive changed"), page)
            self.assertIn(ui._ui("If applied to this PC"), page)
            self.assertIn(ui._ui("1 item"), page)
            self.assertNotIn("1 items", page)
            self.assertIn(ui._ui("{count} removed", count=2), page)
            self.assertEqual(ui._needs_review_count(), 2)
            self.assertEqual(ui.drive.details()[1], [])
            self.assertEqual(self.cloud.writes, 0)

    def test_startup_empty_pc_and_conflicts_have_no_default_winner(self):
        self.link_drive()
        self.db.save_rows([])
        self.cloud.data = b"amazon_sku,location\nNew,B\n"
        ui.drive = drive_sync.DriveSync(self.db, ui.drive.path)
        page = self.startup_request().body.decode()
        self.assertIn("Both copies changed", page)
        self.assertNotIn("btn-primary", page)
        self.assertIn("disabled>Use this PC", page)
        _, state = ui.drive.begin(CLIENT, CALLBACK)
        ui.drive.finish(state, state, "test", "shared")
        ui.drive = drive_sync.DriveSync(self.db, ui.drive.path)
        page = self.startup_request().body.decode()
        self.assertIn("Choose your starting copy", page)
        self.assertNotIn("btn-primary", page)
        self.assertEqual(self.cloud.writes, 0)

    def test_failed_startup_check_keeps_local_work_and_manual_retry_available(self):
        self.link_drive()
        for error in (drive_sync.DriveError("Could not reach Google Drive. Check your connection and sync again."),
                      OSError("private data")):
            ui.drive = drive_sync.DriveSync(self.db, ui.drive.path)
            with patch.object(drive_sync, "_request", side_effect=error):
                page = self.startup_request().body.decode()
                self.assertIn("Working on this PC", page)
                self.assertIn('href="/items/drive"', page)
                self.assertNotIn("private data", page)
                self.assertNotIn("<form", page)
                self.assertEqual(self.startup_request().status_code, 204)
        self.assertEqual(self.db.csv_path.read_bytes(), self.cloud.data)
        self.assertEqual(ui.drive.sync()["action"], "equal")

    def edit_form(self, page="items", *, sync=True):
        path = "/items/review" if page == "review" else "/items"
        context = endpoint(path)(request(path)).context
        form = {"items_version": context["items_version"], "source_page": page,
                "row_0_row_key": context["rows"][0]["_row_key"], "row_0_location": "Bin 4"}
        if sync:
            form["save_action"] = "sync"
        return form

    def submit_edits(self, form, origin=b"http://127.0.0.1:8080"):
        req = request("/items/save", form)
        req.scope.update(server=("127.0.0.1", 8080))
        req.scope["headers"].extend([(b"host", b"127.0.0.1:8080"), (b"origin", origin)])
        return asyncio.run(endpoint("/items/save")(req))

    def test_save_and_sync_displays_one_receipt_and_keeps_backup_and_history(self):
        self.link_drive()
        original = self.cloud.data
        self.cloud.title = "Team <Q>.csv"
        response = self.submit_edits(self.edit_form())
        self.assert_redirect(response, "/items")
        self.assertEqual(self.cloud.writes, 1)
        self.assertIn(b"Bin 4", self.cloud.data)
        self.assertEqual(self.db.csv_path.read_bytes(), self.cloud.data)
        self.assertEqual([f.read_bytes() for f in self.db.backups_dir.glob("*.csv")], [original, original])
        url = urlparse(response.headers["location"])
        self.assertNotIn("Team", url.query)
        req = request(url.path)
        req.scope["query_string"] = url.query.encode()
        body = endpoint(url.path)(req).body.decode()
        self.assertIn("Saved Team &lt;Q&gt;.csv on this PC and Drive", body)
        self.assertIn("Backup saved", body)
        self.assertIn("1 updated", body)
        self.assertIn(self.cloud.modified, body)
        self.assertIn("On the next PC", body)
        self.assertNotIn('class="sync-receipt"', endpoint(url.path)(req).body.decode())
        for lang in ("en", "ko", "zh_cn", "zh_tw"):
            self.settings.config["ui"]["language_mode"] = lang
            history = endpoint("/items/drive")(request("/items/drive")).body.decode()
            self.assertIn('class="sync-history"', history)
            self.assertIn(ui.drive.details()[1][0]["completed"], history)
            self.assertIn("Team &lt;Q&gt;.csv", history)
            self.assertNotIn("mock-client", history)
            if lang != "en":
                self.assertNotIn("1 updated", history)

    def test_save_and_sync_handles_offline_and_retains_local_only_button(self):
        self.link_drive()
        with patch.object(drive_sync, "_request", side_effect=drive_sync.DriveError("Offline")):
            response = self.submit_edits(self.edit_form())
        self.assert_redirect(response, "/items/drive")
        msg = parse_qs(urlparse(response.headers["location"]).query)["msg"][0]
        self.assertIn("Saved on this PC. Drive sync unconfirmed.", msg)
        self.assertEqual(self.db.load_rows()[0]["location"], "Bin 4")
        self.assertEqual(ui.drive.details()[1], [])
        response = self.submit_edits({**self.edit_form(sync=False), "row_0_location": "Local"})
        self.assert_redirect(response, "/items")
        self.assertIn("Saved on this PC only", parse_qs(urlparse(response.headers["location"]).query)["msg"][0])
        self.assertEqual(self.db.load_rows()[0]["location"], "Local")
        self.assertEqual(self.cloud.writes, 0)

    def test_save_and_sync_blocks_foreign_requests_backup_failure_and_stale_forms(self):
        self.link_drive()
        form = self.edit_form()
        self.assert_redirect(self.submit_edits(form, b"https://example.invalid"), "/items/drive")
        with patch.object(self.db, "create_backup_now", return_value=None):
            self.assert_redirect(self.submit_edits(form), "/items")
        self.assertEqual(self.db.csv_path.read_bytes(), self.cloud.data)
        self.db.save_rows([dict(amazon_sku="other", location="New")])
        self.assert_redirect(self.submit_edits(form), "/items")
        self.assertEqual(self.db.load_rows()[0]["location"], "New")
        self.assertEqual(self.cloud.writes, 0)

    def test_save_and_sync_conflict_saves_locally_and_waits_for_review(self):
        self.link_drive()
        self.cloud.data = self.cloud.data.replace(b"Blue", b"Green")
        response = self.submit_edits(self.edit_form())
        self.assertTrue(response.context["comparison"]["conflict"])
        self.assertIn("Saved on this PC. Drive is unchanged.", response.body.decode())
        self.assertEqual(self.db.load_rows()[0]["location"], "Bin 4")
        self.assertEqual(self.cloud.writes, 0)
        self.assertIn(b"Green", self.cloud.data)
        self.assertNotIn(b"Green", self.db.csv_path.read_bytes())

    def test_review_sync_preserves_filters_and_checks_unprocessed_queue(self):
        self.link_drive()
        form = self.edit_form("review")
        form.update(row_1_row_key=ui._rows_with_keys(self.db.load_rows())[1]["_row_key"], row_1_keep_review="1")
        self.assert_redirect(self.submit_edits(form), "/items/review")
        self.assertEqual(self.db.auto_added_review_count(), 1)
        self.manager._save_unresolved_queue([{"label_pdf": "missing.pdf"}])
        self.assert_redirect(self.submit_edits(self.edit_form("review")), "/unprocessed")
        self.assertEqual(self.db.auto_added_review_count(), 0)
        self.assertEqual(self.cloud.writes, 2)

    def test_invalid_or_unbacked_transfer_leaves_original_bytes_intact(self):
        self.seed_review()
        original = self.db.csv_path.read_bytes()
        for content in (b"", b"label,qty\nbox,1", b"amazon_sku,location\n", b"amazon_sku,location\nmissing"):
            with self.subTest(content=content), self.assertRaises(ValueError):
                self.db.replace_from_upload(io.BytesIO(content))
            self.assertEqual(self.db.csv_path.read_bytes(), original)
        with patch.object(self.db, "create_backup_now", return_value=None), self.assertRaises(OSError):
            self.db.replace_from_upload(io.BytesIO(b"amazon_sku,location\nBlue,C"))
        self.assertEqual(self.db.csv_path.read_bytes(), original)
        self.assertEqual(self.db.auto_added_review_count(), 2)

    def test_transfers_keep_distinct_recoverable_backups_and_refresh_cache(self):
        self.seed_review()
        original = self.db.csv_path.read_bytes()
        old = time.time() - 100 * 86400
        os.utime(self.db.csv_path, (old, old))
        replacement = b"platform,item_id,custom_label\namazon,New,Hat\n"
        first = self.db.replace_from_upload(io.BytesIO(replacement))
        self.assertEqual(self.db.csv_path.read_bytes(), replacement)
        self.assertEqual(self.db.load_rows()[0]["amazon_sku"], "New")
        second = self.db.replace_from_upload(io.BytesIO(b"walmart_sku\tcustom_label\nWM-1\tBag\n"))
        self.assertEqual(self.db.load_rows()[0]["walmart_sku"], "WM-1")
        self.assertNotEqual(first, second)
        self.assertEqual(first.read_bytes(), original)
        self.assertEqual(second.read_bytes(), replacement)

    def test_approval_and_theme_do_not_invalidate_output_but_item_and_layout_do(self):
        self.db.save_rows([dict(platform="amazon", amazon_sku="SKU-0", custom_label="Pouch", needs_review="1")])
        incoming = self.settings.incoming_batch_folder
        write_orders(incoming / "orders.txt", (ID1,))
        (incoming / (ID1 + ".pdf")).write_bytes(label_pdf(order_id=ID1))
        self.assertTrue(self.manager.process_batch()["ok"])
        self.db.clear_needs_review_with_mode("clear_flags")
        endpoint("/theme/mode-toggle")(request("/theme/mode-toggle"))
        self.assertFalse(ui._settings_changed_since_latest_batch())
        layout = self.settings.config["print_layout"]
        layout["font_size"] += 1
        self.assertTrue(ui._settings_changed_since_latest_batch())
        layout["font_size"] -= 1
        self.db.save_rows([dict(self.db.load_rows()[0], location="Next bin")])
        self.assertTrue(ui._settings_changed_since_latest_batch())

    def test_counts_never_run_recipient_ocr_but_queue_detail_still_can(self):
        pdf = self.root / "test.pdf"
        pdf.write_bytes(label_pdf())
        self.manager._save_unresolved_queue([{"label_pdf": str(pdf), "reason": "ambiguous_or_low_confidence"}])
        with patch("app.batch_manager.extract_label_signals", return_value={"recipient_name": "Jane"}) as extract:
            self.assertEqual(endpoint("/")(request("/")).context["status"]["unresolved_count"], 1)
            self.assert_redirect(ui._queue_guard_redirect(), "/unprocessed")
            extract.assert_not_called()
            self.assertIn("Jane", endpoint("/unprocessed")(request("/unprocessed")).body.decode())
            extract.assert_called_once()

    def test_failed_rerun_does_not_reapply_overrides_to_previous_batch(self):
        with patch.object(self.manager, "_latest_input_archive_dir", return_value=self.root), \
                patch.object(self.manager, "_restage_from_archive", return_value=1), \
                patch.object(self.manager, "process_batch", return_value={"ok": False}), \
                patch.object(self.manager, "_reapply_resolution_overrides") as reapply:
            self.assertFalse(self.manager.reprocess_latest_batch()["ok"])
            reapply.assert_not_called()

    def test_tied_merge_choices_use_stable_keys_after_scoring(self):
        rows = [dict(platform="amazon", amazon_sku="SKU", custom_label="Bag")]
        rows += [dict(platform="ebay", ebay_item_number=str(123456789000 + i), custom_label="Bag") for i in range(8)]
        rows = ui._rows_with_keys(rows)
        key = rows[0]["_row_key"]
        candidates = ui._build_items_assist(rows, [])[1][key]
        self.assertEqual(len(candidates), 5)
        self.assertEqual(candidates, ui._build_items_assist(list(reversed(rows)), [])[1][key])
        self.assertEqual([x["score"] for x in candidates], [140] * 5)
