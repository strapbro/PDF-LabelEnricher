# Label Enricher

Label Enricher is a local Windows app for processing shipping labels and adding warehouse-friendly overlay text such as internal labels, locations, quantities, totals, and overflow notes.

It is designed for teams that print marketplace labels in batches and need fast in-house picking context without relying on marketplace APIs or browser automation.

## What It Does

- Processes eBay, Amazon and Walmart label batches locally
- Reads order data from uploaded marketplace exports when available
- Matches label files to item records in `items.csv`
- Prints overlay text into configured label margins or onto follow-up pages
- Supports manual-entry batches for one-off labels or incomplete order data
- Keeps unprocessed and needs-review queues for anything that needs confirmation
- Lets you tune layout settings with a live preview in the Settings page

## Core Areas In The App

- **Dashboard**: upload, process, reprocess, and open combined output PDFs
- **Unprocessed Queue**: resolve unmatched labels and save variation choices
- **Items Database**: edit `items.csv`, review auto-added items, and manage staged imports
- **Manual Entry**: build labels directly when you already have the PDF and want to enter order details yourself
- **Layout & Settings**: configure line builder, spacing, overflow behavior, summary fallback pages, sorting, and preview options

## First-Time Setup

1. Install Python 3.11 or newer on Windows.
2. During install, enable **Add Python to PATH**.
3. Open this app folder.
4. Run `SETUP_FIRST_TIME.bat`.
5. When setup finishes, run `START_LABEL_ENRICHER.bat`.
6. Your browser should open automatically to the app.

## Starting And Stopping

- Start with `START_LABEL_ENRICHER.bat`
- Stop with `STOP_LABEL_ENRICHER.bat`

The start script automatically looks for an open local port and uses the first free one from:

- `8080`
- `8081`
- `8082`
- `8083`
- `8090`
- `9000`
- `10080`

The app runs only on `127.0.0.1`, so it stays local to that computer.

## Fresh Install Data Expectations

This repo is set up so fresh installs bring their own business data.

Not included by default:

- `items.csv`
- `config.yaml`
- `label_location_hints.csv`
- incoming customer label files

What that means:

- `config.yaml` is created automatically on first run if missing
- each install should import or create its own `items.csv`
- optional hint/location files should be created locally if used
- incoming and processed batch data stay local to the machine

## Typical Batch Workflow

1. Drop label PDFs, Amazon PNGs or ZIPs and their order exports onto the Dashboard. Use the eBay CSV, Amazon TXT or Walmart XLSX export.
2. Select **Upload, process & open PDF** for a single pass. To stage multiple groups, use **Upload only**, check **Staged Files**, then **Process Batch**. The quick action changes to print when auto-print is on.
3. Check any duplicate warning. Skip repeats, include them or cancel to leave uploads staged. **Clear Staged Files** on the warning or the dashboard removes the batch uploads after confirmation. Manual staging, archives, the item database and both queues stay intact. Each queue has its own **Clear** button beside its count.
4. Resolve **Unprocessed Queue** first. Confirm the order or choose a variation. Removing a label from the queue skips it without creating output.
5. Check **Items Needing Review**. **Save Changes** saves your edits and approves the rows currently shown by the filter. Clear the filter to review every row. Clearing flags is a separate action that affects all flagged rows.
6. Select **Open Combined PDF**. Reprocess if the app detects changed print inputs. The choice to open an older PDF still checks both queues. Auto-print does not resume after a review interruption.

The latest batch shows its own results. The two queues can include work from earlier batches. An entry removed from the queue can still appear as unresolved in the batch history.

## Amazon 4x6 Labels And Reprints

Upload the Amazon bulk ZIP and its order report TXT through the normal Dashboard
workflow. The app automatically uses the individual order-ID PNGs and ignores
their companion `0_MergedLabelDoc.pdf`. Nested ZIPs, including Drive downloads,
are supported. Individual PNGs with Amazon order IDs also work.

Each 4x6 label becomes one US Letter page at its original physical size, with
original image pixels retained. The default placement centers the complete label
in the top half-sheet, clear of the narrow enrichment margins: a counterclockwise
90-degree rotation into a 6x4-inch rectangle at x=90, y=54 points from the page's
top-left. Bottom-half printing shifts that placement by 396 points. Amazon Letter
labels that crowd a side enrichment margin get a small horizontal shift when
the artwork fits safely between the configured margins, with an 18-point gap.
The shift preserves native image pixels, vector barcodes and physical size; it
uses a lightweight ink-bounds check, without OCR or new dependencies. Labels
that already have clearance, touch the page edge, or cannot fit without scaling
stay in their existing positions. Reprocessing always starts with the saved
source so shifts do not accumulate. Existing eBay rendering, output sorting,
and overflow pages retain their existing behavior.

Standalone 4x6 merged PDFs are also supported. Purchase summary pages and their
headingless continuation pages are excluded. For anonymous or image-only labels,
the app uses local Windows OCR when filename and embedded-text signals are
insufficient. OCR requires an identifiable destination block and a unique exact
recipient name plus ZIP to match automatically; duplicate destinations or
uncertain readings go to Unprocessed. This runs offline and requires a Windows
OCR language installed. Tracking only helps matching when the order report also
contains that tracking number.

Canonical source PDFs and source provenance are saved with each processed batch.
They remain available for preview, manual assignment, and full or selected
reprocessing after staging cleanup. Reprocessing rebuilds 4x6 placement using the
current settings, including for batches created before the centering fix.
Original uploads remain in `input_archive`.

An optional `input_normalization.amazon_4x6_letter_rect` setting in `config.yaml`
can adjust placement. Its four top-left-coordinate values default to
`[90, 54, 522, 342]`; the rectangle must stay exactly 432x288 points and inside
the Letter page. This does not change the image scale or require a format mode.

Run regression checks with `python -m unittest discover -s tests -v`. Tests create
synthetic labels and reports in temporary directories; customer data should
remain in ignored local runtime folders.

## Walmart Orders And Duplicate Labels

Upload Walmart's original `PO_Data*.xlsx` order export alongside the combined
label PDF through the Dashboard. The `Po Details` sheet supplies order IDs,
recipient details, SKU, quantities and amounts. Each new Walmart item starts
with its SKU as the editable **Custom Label**. Check the label and location in
**Items Needing Review**, then save. To refresh an existing print PDF, use
**Reprocess all** or **Reprocess selected** on the dashboard.

For one product sold on all three marketplaces, open **Item Database** and
find the row with the label and location you want to keep. In the other two
rows, choose that same destination under **Merge Into** and save once.
If Amazon and eBay are already linked, only the Walmart row needs to merge.
Check the product IDs before confirming. Similar items can share a label.
Suggestions never merge items automatically.

The Platform column shows the linked marketplaces, such as **Amazon · eBay · Walmart**.
The CSV keeps its existing `both` marker for linked rows. Each marketplace uses
its own identifiers to find the shared label and location.

Image-only Walmart USPS labels use offline Windows OCR. Matching requires a unique
exact recipient and ZIP; uncertain matches stay in Unprocessed. The supplied USPS
format also gets a focused recipient read to avoid adjacent barcode interference.
Full 4x6 labels are placed at their original physical size on Letter paper, leaving
the existing margins for enrichment. The legacy
`input_normalization.amazon_4x6_letter_rect` setting controls all 4x6 placement,
including Walmart.

Dashboard processing checks individual label artwork and readable tracking numbers
for duplicates within the staged batch and against successful processing in the
last 24 hours. A confirmation screen lists file/page, recipient, tracking, previous
batch and processing time. Choose **Skip duplicates and continue** or **Include
duplicates and continue**; Cancel leaves staging intact. A renamed or overlapping
PDF can still contain duplicates. The check also covers Amazon PNG/ZIP inputs.
A missing or invalid report timestamp falls back to the date in the batch folder name.
The app still checks undated matches. An unreadable report blocks processing
unless its folder shows it is older than 24 hours. Keep the archive and restore
the damaged report from a backup. Clearing staged files does not repair history.
The latest batch follows the batch date even after a folder is copied.
Processing history is local to this app's processed folder and does not prove a
label was physically printed. Failed or unresolved labels are not counted as
previously processed. The existing explicit reprocess actions remain available
for intentional regeneration after item/layout changes or a printer problem.
Unchanged staged labels reuse extracted text/OCR during duplicate confirmation
and reprocessing in the same app session. Changed uploads are read again.

Walmart amounts assume `Item Cost` is the unit price: item subtotal is
`Qty × Item Cost`, with reported shipping and tax each added once per row.
This follows Walmart's supplier order-interface convention for unit item cost
(https://developer.walmart.com/suppliers/docs/order-flow). The initial Marketplace
XLSX sample has only quantity-one rows, so applying that convention to this export
is an assumption pending a real multi-quantity example. A synthetic quantity-two
regression check verifies the calculation through the printed label.

## Manual Entry Workflow

Manual Entry is for cases where you already have the exact label PDF and want to key in the matching order/item details yourself.

Current manual-entry features include:

- label ZIP/PDF staging
- platform auto-detection from the selected label
- multi-label view
- multi-item sections within a label card
- item lookup suggestions based on item number, SKU, or ASIN
- autofill for internal label and location when a match is found

Manual entry is separate from the main batch queues so you can work on manual labels without clearing unrelated dashboard items first.

## Overlay And Overflow Features

The overlay system supports several label-layout behaviors:

- configurable line builder fields and ordering
- compact/secondary overflow regions
- spill text into other margins when space runs out
- `CONT BELOW` warnings when text continues into another region
- optional summary fallback page for larger overflows
- per-layout live preview from Settings

## Item Database Notes

The app is built around `items.csv`.

Typical uses:

- maintain item number, SKU, ASIN, internal label, and location data
- review auto-added items that need cleanup
- preview additions and updates with **Stage Import** before applying them
- use hints and item matching to reduce manual corrections over time

### Moving between PCs

Each connected PC checks Drive once when you launch the app. Wait on the dashboard for the check to finish. If the copies match, you can start work without clicking anything. If they differ, compare the changes before choosing a copy. **Cancel** leaves both files alone.

After editing items, choose **Save & sync**. If you process more batches or choose **Save on this PC**, click **Sync items.csv** before switching PCs. Wait for a Drive confirmation before you leave. Closing the app does not sync. Everyone signs in with their own Google account. Drive for desktop is optional. You can keep using [manual transfers](#manual-transfers) without Google setup.

#### One-time Google Drive setup

If your team already has a setup file, follow the [guide for each Windows PC](https://strapbro.github.io/PDF-LabelEnricher/#connect). Only the person setting up Google Cloud for the team needs to create a client. See the [privacy policy](https://strapbro.github.io/PDF-LabelEnricher/privacy.html) and [terms of service](https://strapbro.github.io/PDF-LabelEnricher/terms.html).

1. Save the current database and choose **Item Database → Download items.csv**. Upload that file to Drive once. Keep the CSV format. Share the single file with each operator as an **Editor**. Start with a disposable copy to verify the handoff. Everyone must pick the same file. A new upload can have a different file ID.
2. Enable the [Drive API](https://console.cloud.google.com/apis/library/drive.googleapis.com) and [Google Picker API](https://console.cloud.google.com/apis/library/picker.googleapis.com) in the same Google Cloud project. In [Google Auth Platform](https://console.cloud.google.com/auth/overview), set up the audience and add test users if required. Select only the [drive.file scope](https://developers.google.com/workspace/drive/api/guides/api-specific-auth).
3. Under [Clients](https://console.cloud.google.com/auth/clients), create a **Desktop app** client. Download its JSON and provide it privately to each PC. Keep it outside the repository. External apps left in [Testing](https://developers.google.com/identity/protocols/oauth2#expiration) normally require another sign-in after seven days.
4. On each Windows PC use the normal launcher. Open **Item Database → Connect Google Drive**, choose the JSON, then **Sign in and choose a CSV**. Select the shared file in [Google’s desktop picker](https://developers.google.com/workspace/drive/picker/guides/desktop-mobile-picker). Connecting leaves both copies unchanged.
5. Click **Sync items.csv**. If the initial copies differ, compare their item counts and times, inspect the files if necessary, and choose which to keep. On a new PC with an empty database, choose **Use Drive copy**.

#### What sync does

- The startup check compares the local file with Drive’s checksum. If they differ, it reads the selected CSV and previews how each choice would affect the other copy. The highlighted button follows the only copy that changed since the last sync. When both changed or there is no common version yet, neither button is highlighted. Dates are for reference. A transfer requires your choice and confirmation. If you missed the check, went offline or left the app open between shifts, use **Sync items.csv**.
- **Save & sync** backs up the local file, saves the form on this PC, then runs the same two-way check as **Sync items.csv**. On the review page, either save button approves visible items. Sync alone leaves approvals alone. If Drive is unavailable, your saved edits stay on this PC. Retry **Sync items.csv** when connected.
- The confirmation names the shared file and shows the Drive version time in your local time zone. If the files match, it shows the check time. **Manage sync** lists the last five transfers on this PC for the current connection. Counts compare item identifiers and fields in the receiving copy. A changed identifier counts as a removal and an addition. Row order and automatic last-seen timestamps do not count.
- **Sync items.csv** compares both files with the last common version by content. If just this PC changed, the app uploads. If only Drive changed, the app downloads. If both changed independently, it stops for a choice and rechecks both files before applying it. The choice replaces the whole file. Cancel to reconcile changes manually. Avoid editing in other tabs or running a batch during a handoff.
- Only the item database transfers, including review flags. Labels, order reports, settings, unresolved labels and batch history stay local.
- The app saves the prior copy under `backups/items_csv` on the PC performing the sync. Files starting with `items_drive_` are pre-upload Drive copies. Use **Replace main items.csv** to restore a backup. If the network drops, sync again to compare the copies. Drive sync accepts nonempty CSV exports up to 5 MB.
- **Item Database → Drive link, imports & backups → Manage sync** lets you reconnect or disconnect this PC. The app protects saved sign-in data with [Windows DPAPI](https://learn.microsoft.com/en-us/windows/win32/api/dpapi/nf-dpapi-cryptprotectdata) under `%LOCALAPPDATA%\LabelEnricher` for this Windows profile and database path. Disconnect removes the local connection. You can also [revoke access at Google](https://myaccount.google.com/connections) and remove access to the shared file.

#### Recover an earlier copy

Pause edits and syncing on every PC. On the PC that made the change, open **Item Database → Drive link, imports & backups → Open Backups Folder**. Check the backup first. Choose or drop it under **Item Database**, then click **Replace main items.csv**. Verify the restored items before syncing again. If both copies changed, compare them before replacing the shared file. Use **Create Backup Now** before major local-only edits. Keep a separate backup outside the app folder for long-term recovery.

#### Manual transfers

1. On the PC you are leaving, save any edits in **Item Database**. Choose **Save a copy…** and select a folder that syncs between both PCs, or use **Download items.csv**. Wait for the file to finish syncing or transfer the download yourself.
2. On the other PC, select or drop the latest saved file, then choose **Replace main items.csv**. The app validates the replacement and backs up the previous file under `backups/items_csv`. Restore a backup through the same replacement control.
3. If both PCs were edited independently, keep a copy from each before reconciling them. Replacement swaps the whole database. The separate staged import tool adds or updates product information.

Without a Drive connection the app skips the startup check. **Open Drive Link** is a saved shortcut per browser and local address. The native save dialog is available in supported browsers such as Chrome and Edge on localhost.

See the [workspace update and verification notes](WORKSPACE_UPDATE.md) for design changes, benchmarks and limitations.

## Optional Native Launcher

If you want a Windows EXE launcher for the app, run:

```powershell
BUILD_NATIVE_LAUNCHER.bat
```

That builds a small native launcher and copies the finished EXE into the app folder.

## Troubleshooting

- If the browser does not open automatically, check the console output for the chosen local port and open that `http://127.0.0.1:<port>` address manually.
- If a combined PDF looks outdated after item or layout edits, reprocess the latest batch before opening it.
- If labels do not match automatically, check the **Unprocessed** queue or use **Manual Entry**.
- If fresh installs look empty, that is expected until local `items.csv` and config data are added.

## Privacy And Security

Label Enricher is intended to run locally on Windows.

- no marketplace APIs
- no browser automation
- no cloud sync required for core use
- customer label files and processed output can stay on the local machine
