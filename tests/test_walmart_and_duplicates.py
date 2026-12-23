from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
import zipfile

import fitz
from openpyxl import Workbook

from app.batch_manager import BatchManager
from app.label_duplicates import find_duplicate_labels, label_fingerprint
from app.item_db import ItemDB, ItemRecord
from app.overlay_renderer import build_compact_overlay_lines, build_overlay_lines
from app import ui_server
from app.label_text_extractor import _recipient_address_from_lines
from test_label_inputs import settings_for, bulk_zip, write_orders, ID1


def walmart_report(path: Path) -> None:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Po Details"
    sheet.append(["PO#", "Order#", "Customer Name", "Zip", "SKU", "Item Description", "Qty",
                  "Item Cost", "Shipping Cost", "Tax", "Tracking Number", "Order Date", "Line#", "Status"])
    sheet.append(["129000000000001", "200000000000001", "Jane Sample", "01234", "WM-SKU", "Test item",
                  1, 12.5, 0, 1, "", "2026-11-16", 1, "LabelCreated"])
    sheet.append(["129000000000001", "200000000000001", "Jane Sample", "01234", "WM-SECOND", "Second item",
                  1, 5, 2, .5, "", "2026-11-16", 2, "LabelCreated"])
    workbook.save(path)


def shipping_pdf(path: Path, names=("Jane Sample",), tracking="9400123456781234567890") -> None:
    with fitz.open() as document:
        for name in names:
            page = document.new_page(width=288, height=432)
            page.insert_text((20, 40), "WALMART\nUSPS GROUND ADVANTAGE", fontsize=10)
            page.insert_text((20, 140), f"SHIP TO:\n{name}\n10 EXAMPLE AVE\nTEST CITY TX 01234", fontsize=10)
            page.insert_text((20, 340), tracking, fontsize=10)
        document.save(path)


class WalmartTests(unittest.TestCase):
    def test_reprocess_uses_custom_label_after_linking_new_walmart_item(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            db = manager.item_db
            db.save_rows([dict(amazon_sku="WM-SKU", ebay_item_number="123456789012",
                               custom_label="Vacuum hose", location="A1")])
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "label.pdf")
            original = manager.process_batch()
            with fitz.open(original["report"]["results"][0]["output_pdf"]) as pdf:
                self.assertIn("1) WM-SKU", "\n".join(page.get_text() for page in pdf))

            index = db.index()
            target = db._row_identity(index[("amazon", "WM-SKU")])
            source = db._row_identity(index[("walmart", "WM-SKU")])
            self.assertNotEqual(target, source)
            result = db.update_rows_from_form({"source_page": "items", "row_0_row_key": source,
                                               "row_0_merge_target_key": target})
            self.assertEqual(result["merged"], 1)
            repeated = manager.reprocess_latest_batch()
            with fitz.open(repeated["report"]["results"][0]["output_pdf"]) as pdf:
                text = "\n".join(page.get_text() for page in pdf)
            self.assertIn("1) Vacuum hose", text)
            self.assertNotIn("WM-SKU", text)
            self.assertIn("2) WM-SECOND", text)

    def test_linked_walmart_items_print_saved_labels_and_locations_in_combined_pdf(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            settings.config["print_layout"].update(line_groups_csv="qty,label;total,location")
            manager = BatchManager(settings)
            manager.item_db.save_rows([
                dict(walmart_sku="WM-SKU", amazon_sku="WM-SECOND", ebay_item_number="123456789012",
                     custom_label="Vacuum hose", location="Bin-2"),
                dict(walmart_sku="WM-SECOND", ebay_item_number="987654321012",
                     custom_label="Motor", location="Bin-9"),
            ])
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "label.pdf")
            result = manager.process_batch()
            self.assertEqual(result["report"]["summary"]["matched"], 1)
            combined = manager.combine_latest_output_pdfs()
            with fitz.open(combined["path"]) as document:
                text = "\n".join(page.get_text() for page in document)
            for value in ("1) Vacuum hose", "2) Motor", "Bin-2", "Bin-9"):
                self.assertIn(value, text)
            self.assertNotIn("WM-SKU", text)
            self.assertNotIn("WM-SECOND", text)

    def test_linked_item_and_missing_line_stay_aligned_in_both_layouts(self):
        with tempfile.TemporaryDirectory() as temporary:
            manager = BatchManager(settings_for(Path(temporary)))
            manager.item_db.save_rows([
                dict(amazon_sku="AMZ-1", amazon_asin="B000TEST01", ebay_item_number="123456789012",
                     walmart_sku="WM-1", custom_label="Filter", location="Bin-2"),
            ])
            for platform, key in (("walmart", "WM-1"), ("ebay", "123456789012"),
                                  ("amazon", "AMZ-1"), ("amazon", "B000TEST01")):
                order = {"platform": platform, "items": [
                    {"item_id": "MISSING"}, {"item_id": key},
                    {"item_id": key, "_manual_row": {"item_id": key, "custom_label": "Blue filter"}},
                ]}
                rows = manager._resolve_item_rows(order, manager.item_db.index(), auto_add_missing_items=False)
                for render in (build_overlay_lines, build_compact_overlay_lines):
                    with self.subTest(platform=platform, key=key, render=render.__name__):
                        text = "\n".join(render(order, rows, manager.settings.config))
                        for value in ("1) MISSING", "2) Filter", "3) Blue filter"):
                            self.assertIn(value, text)

    def test_walmart_can_merge_into_amazon_and_ebay_item(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = ItemDB(Path(temporary) / "items.csv", {})
            database.save_rows([
                ItemRecord(platform="ebay", ebay_item_number="123456789012", custom_label="Vacuum hose", location="A-01").as_dict(),
                ItemRecord(platform="amazon", amazon_sku="AMZ-HOSE", amazon_asin="B000TEST01", custom_label="Vacuum hose").as_dict(),
                ItemRecord(platform="walmart", walmart_sku="WM-HOSE", custom_label="Vacuum hose").as_dict(),
            ])
            rows = ui_server._rows_with_keys(database.load_rows())
            _, candidates = ui_server._build_items_assist(rows, [])
            self.assertIn(rows[0]["_row_key"], [candidate["row_key"] for candidate in candidates[rows[2]["_row_key"]]])
            result = database.update_rows_from_form({"source_page": "items", "row_0_row_key": rows[0]["_row_key"],
                "row_1_row_key": rows[1]["_row_key"], "row_1_merge_target_key": rows[0]["_row_key"],
                "row_2_row_key": rows[2]["_row_key"], "row_2_merge_target_key": rows[0]["_row_key"]})
            self.assertEqual(result["merged"], 2)
            self.assertEqual(len(database.load_rows()), 1)
            merged = database.load_rows()[0]
            self.assertEqual(merged["walmart_sku"], "WM-HOSE")
            for platform, identifier in (("ebay", "123456789012"), ("amazon", "AMZ-HOSE"),
                                         ("amazon", "B000TEST01"), ("walmart", "WM-HOSE")):
                self.assertEqual(database.index()[(platform, identifier)], merged)
            self.assertEqual(merged["custom_label"], "Vacuum hose")
            self.assertEqual(merged["location"], "A-01")
            self.assertNotIn(("ebay", "AMZ-HOSE"), database.index())
            self.assertNotIn(("ebay", "WM-HOSE"), database.index())
            database.ensure_item("walmart", "WM-HOSE", "New report title")
            self.assertEqual(len(database.load_rows()), 1)
            self.assertEqual(database.index()[("walmart", "WM-HOSE")]["custom_label"], "Vacuum hose")

    def test_amazon_and_walmart_share_a_manual_sku_suggestion(self):
        rows = ui_server._rows_with_keys([
            ItemRecord(platform="amazon", amazon_sku="SAME-SKU", custom_label="Internal label").as_dict(),
            ItemRecord(platform="walmart", walmart_sku="SAME-SKU", custom_label="SAME-SKU").as_dict(),
        ])
        _, candidates = ui_server._build_items_assist(rows, [])
        self.assertIn(rows[0]["_row_key"], [candidate["row_key"] for candidate in candidates[rows[1]["_row_key"]]])

    def test_walmart_linked_to_amazon_does_not_create_an_ebay_lookup(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = ItemDB(Path(temporary) / "items.csv", {})
            database.save_rows([ItemRecord(platform="both", amazon_sku="AMZ-SKU", walmart_sku="WM-SKU").as_dict()])
            self.assertNotIn(("ebay", "AMZ-SKU"), database.index())

    def test_linked_rows_with_different_walmart_ids_remain_distinct(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = ItemDB(Path(temporary) / "items.csv", {})
            database.save_rows([ItemRecord(platform="both", amazon_sku="AMZ-SKU", walmart_sku=sku).as_dict()
                                for sku in ("WM-FIRST", "WM-SECOND")])
            rows = ui_server._rows_with_keys(database.load_rows())
            self.assertEqual(len(rows), 2)
            self.assertNotEqual(rows[0]["_row_key"], rows[1]["_row_key"])
            self.assertTrue(all(database._row_identity(row) == row["_row_key"] for row in rows))

    def test_quantity_two_multiplies_item_cost_in_printed_subtotal(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            settings.config["print_layout"].update({"total_display_mode": "subtotal",
                "field_order": ["qty", "label", "subtotal"], "line_groups_csv": "qty,label;subtotal"})
            workbook = Workbook()
            sheet = workbook.active
            sheet.title = "Po Details"
            sheet.append(["PO#", "Order#", "Customer Name", "Zip", "SKU", "Qty", "Item Cost", "Shipping Cost", "Tax", "Item Description"])
            sheet.append(["129000000000001", "200000000000001", "Jane Sample", "01234", "WM-SKU", 2, 12.5, 3, 2, "Test item"])
            workbook.save(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "label.pdf")
            manager = BatchManager(settings)
            orders, _ = manager._build_orders(manager._all_batch_files(), [])
            order = orders["200000000000001"]
            self.assertEqual(order["item_subtotal_paid"], 25)
            self.assertEqual(order["shipping_subtotal_paid"], 3)
            self.assertEqual(order["subtotal_paid"], 28)
            self.assertEqual(order["total_paid"], 30)
            result = manager.process_batch()
            self.assertEqual(result["report"]["summary"]["matched"], 1)
            with fitz.open(result["report"]["results"][0]["output_pdf"]) as document:
                text = "\n".join(page.get_text() for page in document)
            self.assertIn("QTY 2", text)
            self.assertIn("SUBTOTAL $28.00", text)

    def test_report_import_groups_lines_and_preserves_ids(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            settings = settings_for(root)
            path = settings.incoming_batch_folder / "PO_Data.xlsx"
            walmart_report(path)
            manager = BatchManager(settings)
            orders, _ = manager._build_orders([path], [])
            self.assertEqual(len(orders), 1)
            order = orders["200000000000001"]
            self.assertEqual(order["platform"], "walmart")
            self.assertEqual(order["ship_postal"], "01234")
            self.assertEqual([item["item_sku"] for item in order["items"]], ["WM-SKU", "WM-SECOND"])
            self.assertEqual(order["subtotal_paid"], 19.5)
            self.assertEqual(order["total_paid"], 21)

    def test_new_walmart_item_uses_sku_as_editable_label(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = ItemDB(Path(temporary) / "items.csv", {})
            row = database.ensure_item("walmart", "WM-SKU", "Long item title")
            self.assertEqual(row["custom_label"], "WM-SKU")
            self.assertEqual(row["needs_review"], "1")
            self.assertEqual(database.index()[("walmart", "WM-SKU")]["custom_label"], "WM-SKU")
            self.assertNotIn(("amazon", "WM-SKU"), database.index())

    def test_unanchored_walmart_usps_recipient_excludes_sender(self):
        lines = ["WALMART", "USPS GROUND ADVANTAGE", "SOCAL ESSENTIAL PARTS",
                 "20291 PASEO DEL PRADO,", "WALNUT CA, 91789 US",
                 "CARRIER -- LEAVE IF NO RESPONSE", "DENISE BAILEY", "112 STONEGATE VLG",
                 "QUAKERTOWN PA, 18951", "9200 1903 6307 2228 9506 08"]
        self.assertEqual(_recipient_address_from_lines(lines), ("DENISE BAILEY", "18951"))
        self.assertEqual(_recipient_address_from_lines(lines[:5]), ("", ""))

    def test_review_save_keeps_walmart_sku_and_custom_label(self):
        with tempfile.TemporaryDirectory() as temporary:
            database = ItemDB(Path(temporary) / "items.csv", {})
            row = database.ensure_item("walmart", "WM-SKU", "Test item")
            database.update_rows_from_form({"source_page": "review", "row_0_row_key": database._row_identity(row),
                                            "row_0_custom_label": "Warehouse label", "row_0_walmart_sku": "WM-SKU"})
            saved = database.index()[("walmart", "WM-SKU")]
            self.assertEqual(saved["custom_label"], "Warehouse label")
            self.assertEqual(saved["needs_review"], "0")

    def test_export_with_incorrect_used_range_still_imports_all_rows(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            path = settings.incoming_batch_folder / "PO_Data.xlsx"
            walmart_report(path)
            with zipfile.ZipFile(path) as archive:
                entries = {name: archive.read(name) for name in archive.namelist()}
            entries["xl/worksheets/sheet1.xml"] = entries["xl/worksheets/sheet1.xml"].replace(b'A1:N3', b'A1')
            with zipfile.ZipFile(path, "w") as archive:
                for name, data in entries.items():
                    archive.writestr(name, data)
            orders, _ = BatchManager(settings)._build_orders([path], [])
            self.assertEqual(len(orders["200000000000001"]["items"]), 2)


class DuplicateTests(unittest.TestCase):
    def test_amazon_pngs_in_separate_archives_are_checked(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            write_orders(settings.incoming_batch_folder / "orders.txt", ids=(ID1,))
            for name in ("amznbulklabels.zip", "amznbulklabels-copy.zip"):
                (settings.incoming_batch_folder / name).write_bytes(bulk_zip(ids=(ID1,)))
            result = BatchManager(settings).process_batch()
            self.assertTrue(result["needs_duplicate_confirmation"])
            self.assertEqual(len(result["duplicates"]), 1)

    def test_duplicate_pages_require_confirmation_and_can_be_skipped(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "labels.pdf", names=("Jane Sample", "Jane Sample"))
            blocked = manager.process_batch()
            self.assertTrue(blocked.get("needs_duplicate_confirmation"))
            self.assertEqual(len(blocked["duplicates"]), 1)
            self.assertIsNone(manager._latest_batch_dir())
            result = manager.process_batch(duplicate_action="skip")
            self.assertTrue(result["ok"])
            self.assertEqual(result["report"]["summary"]["duplicates_skipped"], 1)
            self.assertEqual(len(result["report"]["results"]), 1)

    def test_include_repeated_pages_keeps_two_printed_labels(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "labels.pdf", names=("Jane Sample", "Jane Sample"))
            included = manager.process_batch(duplicate_action="include")
            self.assertEqual(included["report"]["summary"]["matched"], 2)
            combined = manager.combine_latest_output_pdfs()
            with fitz.open(combined["path"]) as document:
                self.assertEqual(len(document), 2)

    def test_renamed_file_warns_across_batches_and_override_works(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            report = settings.incoming_batch_folder / "PO_Data.xlsx"
            label = settings.incoming_batch_folder / "first.pdf"
            walmart_report(report)
            shipping_pdf(label)
            first = manager.process_batch()
            self.assertEqual(first["report"]["summary"]["matched"], 1)
            manager.clear_staged_files()
            walmart_report(report)
            shipping_pdf(settings.incoming_batch_folder / "renamed.pdf")
            blocked = manager.process_batch()
            self.assertTrue(blocked.get("needs_duplicate_confirmation"))
            self.assertEqual(blocked["duplicates"][0]["previous_file"], "first.pdf")
            self.assertTrue(blocked["duplicates"][0]["processed_at"])
            included = manager.process_batch(duplicate_action="include")
            self.assertEqual(included["report"]["summary"]["matched"], 1)

    def test_tracking_detects_different_artwork_and_skip_all_keeps_latest_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "first.pdf")
            first = manager.process_batch()
            manager.clear_staged_files()
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "new.pdf", names=("Different Name",))
            self.assertTrue(manager.process_batch().get("needs_duplicate_confirmation"))
            skipped = manager.process_batch(duplicate_action="skip")
            self.assertTrue(skipped["all_duplicates_skipped"])
            self.assertEqual(str(manager._latest_batch_dir()), first["batch_dir"])

    def test_recent_history_uses_folder_date_for_fingerprint_and_tracking(self):
        now = datetime(2026, 12, 16, 15, 30)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            label = root / "renamed.pdf"
            shipping_pdf(label)
            src = {"pdf": str(label), "original_source": label.name}
            for folder in ("batch_20261215_153000", "batch_20261215_153000_000001", "batch_undated"):
                history = root / folder / "batch_report.json"
                history.parent.mkdir()
                for stamp in ("", "  ", None, 123, "20260230_120000"):
                    for identity in ({"fingerprint": label_fingerprint(label, src)}, {"tracking_number": "1Z-123"}):
                        with self.subTest(folder=folder, stamp=stamp, identity=list(identity)):
                            history.write_text(json.dumps({"timestamp": stamp, "results": [
                                {"status": "matched", "source": {**identity, "original_source": "first.pdf"}}]}))
                            hits = find_duplicate_labels([src], lambda _: {"tracking_number": "1z 123"}, root, now)
                            self.assertEqual([hit["previous_file"] for hit in hits], ["first.pdf"])
                            expected = "Unknown time" if folder == "batch_undated" else "2026-12-15 15:30:00"
                            self.assertEqual(hits[0]["processed_at"], expected)
                history.unlink()

    def test_expired_history_cannot_block_checks_but_recent_corruption_is_reported(self):
        now = datetime(2026, 12, 16, 15, 30)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            label = root / "label.pdf"
            shipping_pdf(label)
            src = {"pdf": str(label), "original_source": label.name}
            history = root / "batch_20261215_152959_999999" / "batch_report.json"
            history.parent.mkdir()
            history.write_text(json.dumps({"results": [{"status": "matched", "label_pdf": str(label)}]}))
            self.assertEqual(find_duplicate_labels([src], lambda _: {}, root, now), [])
            history.write_text("{")
            self.assertEqual(find_duplicate_labels([src], lambda _: {}, root, now), [])
            recent = root / "batch_20261216_150000" / history.name
            recent.parent.mkdir()
            for content in ("{", "[]", '{"results":[null]}'):
                recent.write_text(content)
                with self.assertRaisesRegex(ValueError, "batch_20261216_150000"):
                    find_duplicate_labels([src], lambda _: {}, root, now)

    def test_history_expires_after_24_hours(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings = settings_for(Path(temporary))
            manager = BatchManager(settings)
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "label.pdf")
            first = manager.process_batch()
            path = Path(first["batch_dir"]) / "batch_report.json"
            report = json.loads(path.read_text())
            report["timestamp"] = (datetime.now() - timedelta(hours=25)).strftime("%Y%m%d_%H%M%S_%f")
            path.write_text(json.dumps(report))
            manager.clear_staged_files()
            walmart_report(settings.incoming_batch_folder / "PO_Data.xlsx")
            shipping_pdf(settings.incoming_batch_folder / "label.pdf")
            self.assertEqual(manager.process_batch()["report"]["summary"]["matched"], 1)


if __name__ == "__main__":
    unittest.main()
