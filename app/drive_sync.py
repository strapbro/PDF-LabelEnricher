"""Read-only launch check and user-initiated transfers of one Google Drive CSV."""
from __future__ import annotations

import base64
import csv
import ctypes
import hashlib
import io
import json
import os
import re
import secrets
import tempfile
import threading
import time
from datetime import datetime, timezone
from http.client import HTTPSConnection, HTTPException
from pathlib import Path
from urllib.parse import urlencode

from .item_db import ItemDB, item_changes

SCOPE = "https://www.googleapis.com/auth/drive.file"
MAX_BYTES = 5 * 1024 * 1024  # Drive simple media upload limit
FIELDS = "id,title,etag,sha256Checksum,fileSize,capabilities(canEdit),labels(trashed),modifiedDate,mimeType"


class DriveError(Exception):
    """Safe to display. Never include request data or credentials."""


def _protect(data: bytes, *, decrypt: bool = False) -> bytes:
    """Windows DPAPI in current-user mode. Never fall back to plaintext."""
    if os.name != "nt":
        raise DriveError("Google Drive sync needs Windows. Manual transfers are still available.")

    class Blob(ctypes.Structure):
        _fields_ = [("length", ctypes.c_uint32), ("data", ctypes.c_void_p)]

    buffer = ctypes.create_string_buffer(data)
    source = Blob(len(data), ctypes.addressof(buffer))
    result = Blob()
    crypt = ctypes.windll.crypt32
    operation = crypt.CryptUnprotectData if decrypt else crypt.CryptProtectData
    if not operation(ctypes.byref(source), None, None, None, None, 1, ctypes.byref(result)):
        raise DriveError("Windows could not access the saved sign-in. Reconnect Google Drive.")
    try:
        return ctypes.string_at(result.data, result.length)
    finally:
        ctypes.windll.kernel32.LocalFree(ctypes.c_void_p(result.data))


def _request(host: str, path: str, *, method="GET", body=None, headers=None) -> bytes:
    connection = HTTPSConnection(host, timeout=20)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        if response.status in (409, 412):
            raise DriveError("The Drive file changed during sync. Check both copies and try again.")
        if response.status in (400, 401) and host == "oauth2.googleapis.com":
            raise DriveError("Sign-in expired or was declined. Reconnect Google Drive.")
        if response.status in (401, 403, 404):
            raise DriveError("Check your Google account, API setup and Editor access to the shared CSV.")
        if response.status != 200:
            raise DriveError("Google Drive could not confirm the request. Sync again to check both copies.")
        data = response.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise DriveError("The file exceeds 5 MB. Use a manual transfer.")
        return data
    except (OSError, HTTPException) as error:
        raise DriveError("Could not reach Google Drive. Check your connection and sync again.") from error
    finally:
        connection.close()


def _tokens(client: dict, **grant) -> dict:
    payload = urlencode({"client_id": client["client_id"], "client_secret": client["client_secret"], **grant})
    data = json.loads(_request("oauth2.googleapis.com", "/token", method="POST", body=payload,
                               headers={"Content-Type": "application/x-www-form-urlencoded"}))
    if not data.get("access_token") or data.get("scope", SCOPE) != SCOPE:
        raise DriveError("Reconnect with access to the selected file only.")
    return data


class DriveFile:
    """The desktop Google Picker grants access to the selected file ID."""

    def __init__(self, file_id: str, token: str):
        self.path = "/drive/v2/files/" + file_id
        self.headers = {"Authorization": "Bearer " + token}

    def metadata(self) -> dict:
        # Drive v2 exposes the file ETag for conditional media updates.
        params = urlencode({"fields": FIELDS, "supportsAllDrives": "true"})
        meta = json.loads(_request("www.googleapis.com", self.path + "?" + params, headers=self.headers))
        if (not meta.get("title", "").lower().endswith(".csv") or meta.get("labels", {}).get("trashed")
                or meta.get("mimeType", "").startswith("application/vnd.google-apps.")
                or not meta.get("capabilities", {}).get("canEdit") or not meta.get("etag")):
            raise DriveError("Select a shared CSV file you can edit. Google Sheets files are unsupported.")
        if int(meta.get("fileSize", 0)) > MAX_BYTES:
            raise DriveError("The file exceeds 5 MB. Use a manual transfer.")
        if not meta.get("sha256Checksum"):
            raise DriveError("Drive could not verify the file contents. Wait for the upload and try again.")
        return meta

    def read(self, meta: dict | None = None) -> tuple[dict, bytes]:
        if meta is None:
            meta = self.metadata()
        content = _request("www.googleapis.com", self.path + "?alt=media&supportsAllDrives=true",
                           headers=self.headers)
        if hashlib.sha256(content).hexdigest() != meta.get("sha256Checksum"):
            raise DriveError("Drive could not verify the file contents. Wait for the upload and try again.")
        return meta, content

    def update(self, content: bytes, etag: str) -> dict:
        params = urlencode({"uploadType": "media", "supportsAllDrives": "true", "newRevision": "true",
                            "fields": "sha256Checksum,modifiedDate,title"})
        response = _request("www.googleapis.com", "/upload" + self.path + "?" + params,
                            method="PUT", body=content,
                            headers={**self.headers, "Content-Type": "text/csv", "If-Match": etag})
        saved = json.loads(response)
        if saved.get("sha256Checksum") != hashlib.sha256(content).hexdigest():
            raise DriveError("Drive did not confirm the saved copy. Sync again to check both copies.")
        return saved


class DriveSync:
    def __init__(self, db: ItemDB, state_path: Path | None = None):
        self.db = db
        identity = hashlib.sha256(str(db.csv_path.resolve()).casefold().encode()).hexdigest()
        directory = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "LabelEnricher"
        self.path = state_path or directory / f"drive-{identity}.bin"
        self.lock = threading.Lock()
        self.pending = None
        self._receipt = None
        self.startup_pending = self.path.is_file()

    def _save(self, state: dict) -> None:
        protected = _protect(json.dumps(state).encode())
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_bytes(protected)
        temporary.replace(self.path)

    def _load(self) -> dict:
        if not self.path.exists():
            raise DriveError("Connect Google Drive first.")
        return json.loads(_protect(self.path.read_bytes(), decrypt=True))

    def title(self) -> str:
        return self._load()["title"]

    def details(self) -> tuple[str, list[dict]]:
        state = self._load()
        return state["title"], state.get("transfers", [])

    def take_receipt(self, key: str) -> dict | None:
        # Only the redirect following a successful sync can display its confirmation.
        with self.lock:
            if self._receipt and key == self._receipt[0]:
                _, receipt = self._receipt
                self._receipt = None
                return receipt
        return None

    def disconnect(self) -> None:
        with self.lock:
            self.startup_pending = False
            self.pending = None
            self._receipt = None
            self.path.unlink(missing_ok=True)

    def begin(self, config: bytes, callback: str) -> tuple[str, str]:
        try:
            client = json.loads(config)["installed"]
            client_id, secret = client["client_id"], client["client_secret"]
            if (not re.fullmatch(r"[\w.-]+\.apps\.googleusercontent\.com", client_id)
                    or not isinstance(secret, str) or not secret):
                raise ValueError()
        except (KeyError, TypeError, ValueError) as error:
            raise DriveError("Choose the Desktop app JSON downloaded from Google Cloud.") from error
        state = secrets.token_urlsafe(32)
        verifier = secrets.token_urlsafe(64)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        with self.lock:
            self.pending = (state, time.monotonic(), verifier, callback,
                            {"client_id": client_id, "client_secret": secret})
        options = {"client_id": client_id, "redirect_uri": callback, "response_type": "code",
                   "scope": SCOPE, "prompt": "consent", "trigger_onepick": "true", "access_type": "offline",
                   "state": state, "code_challenge": challenge, "code_challenge_method": "S256"}
        return "https://accounts.google.com/o/oauth2/v2/auth?" + urlencode(options), state

    def finish(self, state: str, cookie: str, code: str, file_id: str) -> None:
        with self.lock:
            if (not self.pending or self.pending[0] != state or state != cookie
                    or time.monotonic() - self.pending[1] > 600):
                raise DriveError("Sign-in expired. Start again from Item Database.")
            _, _, verifier, callback, client = self.pending
            self.pending = None
            if not code or not re.fullmatch(r"[A-Za-z0-9_-]+", file_id):
                raise DriveError("No CSV selected. The previous connection is unchanged.")
            tokens = _tokens(client, code=code, code_verifier=verifier, redirect_uri=callback,
                             grant_type="authorization_code")
            if not tokens.get("refresh_token"):
                raise DriveError("Google did not grant offline access. Reconnect Google Drive.")
            meta, data = DriveFile(file_id, tokens["access_token"]).read()
            self._validate(data)
            local = self.db.csv_path.read_bytes()
            baseline = meta["sha256Checksum"] if data == local else None
            self._save({**client, "refresh_token": tokens["refresh_token"], "file_id": file_id,
                        "title": meta["title"], "baseline": baseline})
            self.startup_pending = False
            self._receipt = None

    def _validate(self, data: bytes) -> list[dict[str, str]]:
        if len(data) > MAX_BYTES:
            raise DriveError("The file exceeds 5 MB. Use a manual transfer.")
        with tempfile.TemporaryDirectory(dir=self.db.csv_path.parent) as folder:
            candidate = Path(folder) / "items.csv"
            candidate.write_bytes(data)
            try:
                return self.db.read_transfer_rows(candidate, csv_only=True)
            except (ValueError, csv.Error) as error:
                raise DriveError("Invalid or empty item file. Choose an exported items.csv. Your data is unchanged.") from error

    @staticmethod
    def _remote(state: dict) -> DriveFile:
        token = _tokens(state, grant_type="refresh_token", refresh_token=state["refresh_token"])
        return DriveFile(state["file_id"], token["access_token"])

    @staticmethod
    def _snapshot(state: dict, here: str, there: str) -> str:
        return hashlib.sha256((state["file_id"] + here + there).encode()).hexdigest()

    def _comparison(self, state: dict, meta: dict, local: bytes, drive_rows: list[dict]) -> dict:
        here = hashlib.sha256(local).hexdigest()
        there = meta["sha256Checksum"]
        baseline = state["baseline"]
        changed = "drive" if here == baseline else "local" if there == baseline else ""
        with self.db.write_lock:
            if self.db.csv_path.read_bytes() != local:
                raise DriveError("Items changed on this PC. Save your work and sync again.")
            modified = datetime.fromtimestamp(self.db.csv_path.stat().st_mtime).astimezone()
        local_rows = self.db.read_rows(io.StringIO(local.decode("utf-8-sig"), newline=""))
        changes = item_changes(local_rows, drive_rows)
        return {"snapshot": self._snapshot(state, here, there), "file_id": state["file_id"],
                "title": meta["title"], "changed": changed, "conflict": baseline is not None and not changed,
                "local_time": modified.isoformat(timespec="seconds"), "drive_time": meta.get("modifiedDate", ""),
                "local_count": len(local_rows), "drive_count": len(drive_rows),
                "drive_changes": changes,
                "local_changes": {"added": changes["removed"], "removed": changes["added"],
                                  "updated": changes["updated"]}}

    def startup_check(self) -> dict | None:
        """Compare once per app launch. Only an explicit sync may replace either file."""
        with self.lock:
            if not self.startup_pending:
                return None
            self.startup_pending = False
            if not self.path.is_file():
                return None
            state = self._load()
            remote = self._remote(state)
            meta = remote.metadata()
            local = self.db.csv_path.read_bytes()
            if hashlib.sha256(local).hexdigest() == meta["sha256Checksum"]:
                return None
            _, shared = remote.read(meta)
            return self._comparison(state, meta, local, self._validate(shared))

    def sync(self, choice: str = "", snapshot: str = "", *, expected_local: str = "") -> dict:
        with self.lock:
            self.startup_pending = False
            self._receipt = None
            state = self._load()
            local = self.db.csv_path.read_bytes()
            here = hashlib.sha256(local).hexdigest()
            if expected_local and here != expected_local:
                raise DriveError("Items changed on this PC. Save your work and sync again.")
            remote = self._remote(state)
            meta, shared = remote.read()
            drive_rows = self._validate(shared)
            there = meta["sha256Checksum"]
            baseline = state["baseline"]
            # A choice applies only to the two copies shown on the comparison page.
            current = self._snapshot(state, here, there)
            if choice and (choice not in ("local", "drive") or current != snapshot):
                raise DriveError("A copy changed since you reviewed it. Sync again.")
            if here == there:
                action = "equal"
            elif choice:
                action = choice
            elif here == baseline:
                action = "drive"
            elif there == baseline:
                action = "local"
            else:
                return self._comparison(state, meta, local, drive_rows)

            changes = None
            if action == "local":
                changes = item_changes(drive_rows, self._validate(local))
            elif action == "drive":
                # Compare the exact bytes being replaced, including on an empty PC.
                try:
                    previous = self.db.read_rows(io.StringIO(local.decode("utf-8-sig"), newline=""))
                    changes = item_changes(previous, drive_rows)
                except (ValueError, csv.Error):
                    pass  # An unreadable local file must not block a valid restore.
            with self.db.write_lock:
                if self.db.csv_path.read_bytes() != local:
                    raise DriveError("Items changed on this PC. Save your work and sync again.")
                backup = None
                if action == "drive":
                    backup = self.db.replace_from_upload(io.BytesIO(shared))
                elif action == "local":
                    # Keep a separate recoverable copy even if the upload times out.
                    self.db.backups_dir.mkdir(parents=True, exist_ok=True)
                    backup = self.db.backups_dir / datetime.now().strftime("items_drive_%Y%m%d_%H%M%S_%f.csv")
                    with backup.open("xb") as stream:
                        stream.write(shared)
                    meta = remote.update(local, meta["etag"])
                state["baseline"] = here if action == "local" else there
                state["title"] = meta.get("title") or state["title"]
                receipt = {"action": action, "title": state["title"], "changes": changes,
                           "backed_up": backup is not None,
                           "completed": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                           "modified": meta.get("modifiedDate") or ""}
                if action != "equal":
                    state["transfers"] = [receipt, *state.get("transfers", [])[:4]]
                self._save(state)
            key = secrets.token_urlsafe(16)
            self._receipt = (key, receipt)
            return {"action": action, "receipt": key}
