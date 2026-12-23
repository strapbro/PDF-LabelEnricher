# Label Enricher workspace update

Based on [main at 6818845](https://github.com/strapbro/PDF-LabelEnricher/commit/6818845722d7a4008b0a4151d0ec960925c1178b), including its UPS-to-USPS recipient fix. The Windows launchers and runtime dependencies are unchanged.

## Design brief

Redesign the local Windows label workflow for someone processing shipments between home and work. Make the next safe action obvious, especially when a batch has unresolved labels or incomplete item records. Keep every existing business action, output format, supported marketplace and recovery path. Make exceptions visible without surrounding the routine workflow with maintenance instructions. Measure screen load and search time. Verify order assignment and rendered label output against the current release, document every deliberate behavior change, and never silently replace either computer’s records.

Reference material included the [saved dashboard example](https://x.com/rileyralmuto/status/2047605416675209347?s=12) and [motion reference](https://x.com/emilkowalski/status/2110429909160264027) in [link-library](https://github.com/strapbro/link-library), plus [Linear’s interface redesign](https://linear.app/now/how-we-redesigned-the-linear-ui). The sidebar, compact actions and restrained transitions draw on those references. Icons and upload artwork are local SVGs. The app loads no external design assets.

## What operators should know

- **Home to work.** [Connect Drive once on each PC](README.md#moving-between-pcs). At launch the dashboard checks Drive and asks you to choose a copy only if the files differ. Choose **Save & sync** after edits. Click **Sync items.csv** before switching PCs if you processed another batch or saved locally. **Open Drive Link** remains a separate shortcut. Save-copy, download and manual replacement are still available.
- **Conflicting edits.** On first use with different copies, or when both changed, compare the copies and confirm which to keep. Cancel to reconcile edits manually. The app backs up the file it replaces. No background uploads or startup replacements occur.
- **Process once.** Use the main button to upload and process together, or stage several groups with **Upload only** and then use **Process Batch**. The checkbox changes the quick action to print. If interrupted for review, printing stays paused. Return to the dashboard and open the PDF explicitly after checking the queues.
- **Read the counts correctly.** Latest Batch counts belong to that batch. Queue counts include outstanding work across batches. Removing an unprocessed entry skips it without producing a label. Its historical result stays in the report. Check errors and page counts before printing.
- **Review carefully.** Save Changes in the review table saves edits and approves all currently filtered-in rows, including ones below the visible scroll area. With no filter, this approves the entire review list. Hidden rows keep their flags. Explicitly marked deletions, merges and edits are still submitted even when filtered out. Clear flags affects the entire database.
- **Reprints.** A rerun replaces the staged inputs from the latest archive. Selected reprocessing makes the chosen subset the latest batch. Verify the selection before confirming. Older batches remain available in Batch Table.

## Change inventory

### Workspace and navigation

- Replaced the shared layout, styling, icon set and page hierarchy across the dashboard, database, review, batch table, manual entry, duplicate warning, queue, reprocessing, settings and preview templates.
- Grouped the five main destinations, incoming and processed folders, theme, comic mode and close action in one responsive navigation area. Kept the personalized morning, afternoon and evening greeting, existing font choices and light/dark preferences.
- Added an original barcode label mark, folder illustration, consistent controls, keyboard focus, selected and pending row styles, restrained hover and dialog transitions, reduced motion and first-paint colors. Added Korean, Simplified Chinese and Traditional Chinese strings for new controls. Existing untranslated strings still use the app’s English fallback.
- Folder and theme actions now leave the current page and its edits intact. Standard form submissions remain available. Added submitting feedback and repeat-submit protection on ordinary POST forms. The confirmation dialog focuses Cancel, supports Escape, restores focus and temporarily disables the surrounding controls.
- Removed the pointer-following spotlight, duplicate confirmation code, repeated navigation prompts, separate page styling overrides and unused hidden merge dialog. Kept the merge preview API, row choices, bulk confirmation and merge endpoints.

### Dashboard, queues and processing

- Put the drop area, staged file checks by marketplace, latest output and both queues first. Moved file breakdowns, paths, the last 50 log lines, and the first 15 flagged records behind expandable sections. Clear actions now sit beside the staging and queue counts.
- Consolidated dashboard and manual file selection into one component. Added per-file removal, keyboard activation, type and count feedback, safe text rendering for filenames and an action label that reflects auto-print. The manual and standard staging areas stay separate.
- Consolidated quick and staged processing, duplicate confirmation, spreadsheet-format warnings, report counts and packing-slip updates. Kept skip, include and cancel. Removed the misleading zero-file upload message after duplicate confirmation and most redundant zero counts.
- Applied the same priority when the app offers batch output. Resolve unmatched labels and variations first, then review flagged items. Once both are clear, check whether the output is stale. An explicit override bypasses only the stale warning. Reruns recheck both queues. Full reruns defer combination until review clears when needed. Internal PDF generation can still occur during resolution and selected reruns. The guard governs automatic opening and printing.
- Saved choices with quotes and special characters now use DOM field values. A completed resolution routes to remaining work. A failed replay stops before applying old overrides. Summary counts after a rerun are read after restoring saved resolutions. Exposed the existing shared-tracking eBay merge behavior and tucked long file paths behind filenames.
- A new batch report records a digest of normalized item data and non-UI settings. Approval flags, review reasons, last-seen timestamps and display preferences alone no longer invalidate new output. Print-relevant changes prompt for a rerun even when made in the same second. An external configuration edit triggers a warning. Older archives use file timestamps. Restart after editing configuration outside the app.
- Kept the existing parsers, matching thresholds, carrier detection, OCR routine, overlay renderer, sort implementation, output page composition, archive inputs, duplicate rules, manual workflow and all 55 route/method pairs.

### Item database and transfer

- Put replace, download, save-copy and the stored Drive shortcut together. Grouped backup, folder, link, staged import and hint tools. Auto-expand staged imports. Collapse transfer controls during item review. Removed the duplicate staged-clear button and repeated empty-cell messages.
- Blocked save-copy with unsaved edits and added a discard check for replacement. Validate an uploaded file in a temporary directory before touching the live file. Reject missing identifiers, malformed row widths, invalid encodings and empty or unreadable item sets. Support tab-separated transfers by converting to CSV. Preserve standard CSV bytes.
- Require a backup before replacing nonempty data. Use a same-volume atomic file replacement and refresh the cache. Use subsecond backup filenames and the backup creation time, so copying an old source does not immediately age out its backup. Retained the 90-day and 200-file limits.
- Prioritized label, location, title and status in review when there is no saved order. Added a filtered count, stable-key submissions and explicit keep-review markers. An empty review submission cannot approve newly arrived records. Ordinary database saves leave review flags intact.
- Combined flag-only clearing and optional deletion of auto-added rows in a single choice. Deletion has a second confirmation. Cancel makes no change. Kept copy, clear label, vertical editing, sorting, resizing, reordering, width preferences, sticky scrolling, mark/delete/undo, hint apply/undo and queued merges.
- Search indexes live fields and relevant row text lazily. Edits invalidate affected rows. Filtering stays stable while typing into an edited cell. Sorting uses the current column position after drag and drop. Resizing no longer triggers a sort. Clarified that a hint can replace a label and fill blank IDs and locations.

### Batch table, manual entry and settings

- Retained history selection, current-sort order links, filtering, select-all, individual selection, Ctrl and Shift ranges. Changed tab opening to detach the opener before navigation and avoid false popup-blocker warnings.
- Grouped manual order fields and item cards. Kept the dedicated staging area, label lookup, text parsing, multiple items, quantity, speed prefixes, title fallback, optional write-back, combined output and independent clear action.
- Added sticky settings navigation, section jumps, Save Changes and a persistent live preview on wide screens. Kept placement, margins, overflow, summary pages, fonts, totals, line building, output sorting and retention options. The preview selector shows filenames with full paths on hover.
- Allowed saved legacy margin thickness values above the previous form limit so users can save unrelated settings without silently clamping existing layouts. Preserve custom sorting choices when another sort mode is active. The app does not recalibrate existing margins.

### Performance and maintenance

- Reuse the Jinja environment and inject preferences per request. Read one dashboard item snapshot, avoid building an unused replay preview, skip recipient OCR when only a queue count is needed, and read the log tail in blocks.
- Reused item-page rendering, delegated row actions, reduced repeated markup and moved combination and print calls out of the async processing handler’s event loop.
- Removed fuzzy-only candidate enumeration. A fuzzy title with matching location and variations can score at most 115, below the required 120. Matching SKU, label, exact title and hint groups still generate eligible pairs. Fuzzy scoring still applies to those pairs. An item key breaks exact ties so the five displayed choices stay consistent.
- Updated README usage and the theme first-paint test. Added 16 regression tests covering transfer, backup, counts, caching, filtered approval, stale output, replay, queue routing, merge ranking and the dual-carrier example.

## Measured performance

Local Windows tests used the same 1,300 synthetic items on both versions, including similar titles. The browser times are medians of five Chromium navigations through two animation frames. The filter measurement times six input events in one script. Server measurements are median local HTTP times for seven warm requests after the first request, with no staged labels.

| Measure | Main | Updated |
| --- | ---: | ---: |
| Dashboard in Chromium | 92 ms | 33 ms |
| Item Database in Chromium | 2,221 ms | 769 ms |
| Six filter changes | 63 ms | 13 ms |
| Item page HTML | 5,078,744 bytes | 3,728,166 bytes |
| Dashboard, warm server | 23.8 ms | 2.3 ms |
| Item Database, warm server | 616.9 ms | 72.2 ms |
| Settings, warm server | 40.7 ms | 3.4 ms |
| Manual Entry, warm server | 21.8 ms | 2.8 ms |
| Batch Table, warm server | 13.0 ms | 1.1 ms |

The first dashboard HTTP request was 43.5 ms on the already running comparison server and 67.9 ms on a newly restarted development server. Those two requests had different cache states. These results do not establish a Windows startup, PDF processing or OCR speedup.

## Verification

The original 73 checks passed on the baseline. The updated suite passed all 89 checks in an isolated copy using the existing environment. Run `.venv\Scripts\python.exe -m unittest discover -s tests -v` on a disposable checkout to repeat the automated suite. The additional private sample and browser runs used temporary data and separate local servers.

### Label replay

Seven batches ran against both versions with identical input files, item data, config and duplicate inclusion. Compared ordered matched order IDs, unresolved reason counts and the rasterized pixels of each combined PDF page. All matched across versions. Counts include overlapping material across the replay sets. The comparison combined matched output directly for inspection even when a user-facing queue would pause opening.

| Input set | Matched | Unresolved | Output pages | Coverage |
| --- | ---: | ---: | ---: | --- |
| Shared eBay export A | 23 | 2 | 23 | USPS, repeat buyers |
| Shared eBay export B | 14 | 0 | 14 | 13 USPS, 1 UPS |
| Shared multi-page set | 3 | 0 | 4 | eBay USPS, extra page |
| Shared mixed batch | 35 | 0 | 35 | 8 eBay USPS, 23 Amazon USPS, 4 Amazon UPS |
| Local mixed PDF archive | 27 | 2 | 27 | 23 eBay USPS, 4 Walmart USPS |
| Local Amazon PDF archive | 13 | 0 | 13 | 6 USPS, 2 UPS, 5 unclassified |
| Local Amazon ZIP and PDFs | 68 | 2 | 68 | 64 PNGs plus 6 PDFs, 6 USPS matches, 62 unclassified |
| **Total** | **183** | **6** | **184** | **0 processing errors** |

Four unresolved occurrences were ambiguous repeat buyers and two had Amazon IDs missing from the report. In a separate disposable copy, exercising the two repeat-buyer choices in export A produced 25 matches and 25 pages. Reprocessing restored both choices. That exercise checks persistence without verifying which shipment a human should select.

A synthetic Walmart UPS-to-USPS PDF matched the final address and produced the expected SKU overlay. An image-only version exercised real Windows OCR and recovered the final recipient and leading-zero ZIP. Text and OCR screening found no confirmed real handoff sample. Carrier fields left unclassified by the baseline stayed unclassified.

### Other checks

- Compared the full eligible merge pairs, scores and hints on 1,307 actual records and ten generated sets of 200. All matched before the five-choice cutoff. Equal-score, equal-name ties may display in a different order.
- Chromium exercised staged and quick uploads, repeated file selection, dropping and removing pending files, clear cancellation, duplicate skip/include/cancel, send-to-printer dispatch, PDF downloads, replay and stale choices, and the two queues in sequence. Checked variation undo, a quoted selection, saved choices, removal, clearing, repeat-buyer assignment and replay.
- Exercised edit/filter/save, a 1,300-row save, clipboard, sorting, resizing and reorder persistence, hint apply and undo, merge cancel and apply, row deletion undo, both flag-clear modes, backup, replacement, invalid-file rejection, download, picker success and cancellation, link persistence, import preview, clear and add-only application.
- Checked manual staging, lookup, add/remove, text parsing, prefix selection, output, write-back and clearing. Checked live PNG preview, section navigation, line editing, sorting mode persistence, theme and font toggles, four language selections, opening folders with edits pending, batch filter and range selection, and order-tab destinations.
- Checked nine screens in Chromium and Firefox at 390, 1,100 and 1,440 CSS pixels with reduced motion. No uncaught page errors or whole-document horizontal overflow in those checks. Wide tables intentionally scroll. Verified Firefox’s download fallback.
- Exercised the older direct merge, undo, single manual creation, separate variation and combine routes. Archive cleanup ran against recent disposable batches and removed zero. The native file picker was simulated, and printer, folder, external tab, PDF viewer and app shutdown calls were intercepted. No live shipment, physical printer, destructive archive cleanup, two-PC Drive propagation, installer or native executable was tested. Every possible input combination and operator decision has not been verified.

A clean comparison against the previous release establishes parity on these samples. It cannot establish that a preexisting carrier inference, address match, clipping decision or printer setup is correct for every label. Check a first physical print after a layout or printer change.

## Follow-up verification

- Reproduced a duplicate-history failure with a blank date in an older report. The duplicate check now uses the batch folder date when the report date is missing or invalid. Resolving a queued label restores a missing report date. Unreadable recent reports stop the check with a recovery message. Batch Table and reprints use the same batch date ordering.
- Moved all three dashboard clear actions beside their counts and added confirmed staging cleanup on the duplicate screen. Clearing staging leaves manual uploads, archived output, item records and queues intact. Reprocessing warns before replacing staged inputs. A locked file stops the replay. ZIP contents and generated pages no longer inflate the upload count.
- A six-file replay matched 17 Amazon, four eBay and one Walmart label. Initial processing and full replay had the same ordered IDs and rendered pages as a clean run. Repeating the upload identified 22 duplicates. Checked cancel, clear, skip all, include all, stale output after a layout edit, review blocking and a one-order rerun.
- Added optional Google Drive sync with individual sign-in, selected-file access, local backups and conflict review. Tested the two-account flow with simulated Google responses, including mismatch on first use, both directions, changed files during sync, rejection of damaged data, backup failures, disconnect and retry. Tested Windows protection locally. Live Google consent, file permissions and simultaneous updates on two physical PCs still need a trial with a shared test CSV.
