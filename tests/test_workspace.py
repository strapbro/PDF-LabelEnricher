"""Workflow regressions. Use temporary app data and never open or print files."""
from __future__ import annotations

import asyncio
import io
import os
import time
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode, urlparse

import fitz
from starlette.requests import Request

from app import ui_server as ui
from app.batch_manager import BatchManager
from test_label_inputs import ID1, label_pdf, settings_for, write_orders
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
