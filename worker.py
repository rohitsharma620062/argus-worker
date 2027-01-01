"""Argus Worker: polls Google Sheet Queue, bridges Drive -> Dropbox -> Instagram Reels."""

from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import random
import re
import tempfile
import time
from typing import Any
from zoneinfo import ZoneInfo

import httpx

IST = ZoneInfo("Asia/Kolkata")
QUEUE_HEADERS = [
    "Queue_ID",
    "Account_Key",
    "Series_Part",
    "Drive_Video_ID",
    "Drive_Thumb_ID",
    "Caption",
    "Scheduled_IST",
    "Status",
    "IG_Media_ID",
    "Log",
]
UPLOAD_SESSION_THRESHOLD = 100 * 1024 * 1024  # 100 MB
UPLOAD_CHUNK_SIZE = 8 * 1024 * 1024  # 8 MB
MAX_CONCURRENT_ACCOUNTS = 5
STALE_LOCK_MINUTES = 20
_CLAIMED_RE = re.compile(r"Claimed at (\d{4}-\d{2}-\d{2} \d{2}:\d{2}) IST")


def sanitize_error(exc: Exception | str, secrets: list[str] | None = None) -> str:
    msg = str(exc or "Unknown error")
    for s in secrets or []:
        if s and len(s) >= 4:
            msg = msg.replace(s, "[REDACTED]")
    return msg[:300]


def public_error_summary(exc: Exception) -> str:
    """Return a non-sensitive error code/type for public GitHub Actions logs."""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP_{exc.response.status_code}"
    return type(exc).__name__


def parse_ist_datetime(value: str) -> datetime | None:
    raw = (value or "").strip()
    if not raw:
        return None
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(raw[:19], fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt.astimezone(IST) if dt.tzinfo else dt.replace(tzinfo=IST)
    except ValueError:
        return None


def parse_claim_timestamp(log_text: str) -> datetime | None:
    match = _CLAIMED_RE.search(log_text or "")
    if not match:
        return None
    return parse_ist_datetime(match.group(1))


def select_due_rows(
    rows: list[dict[str, Any]],
    now_ist: datetime | None = None,
    include_future_for_dry_run: bool = False,
) -> list[dict[str, Any]]:
    curr = (now_ist or datetime.now(IST)).astimezone(IST)
    queued = [r for r in rows if (r.get("Status") or "").strip().upper() == "QUEUED"]
    due = []
    for r in queued:
        dt = parse_ist_datetime(r.get("Scheduled_IST") or "")
        if dt is not None and dt <= curr:
            due.append(r)
    if due:
        return due
    if include_future_for_dry_run and queued:
        return [queued[0]]
    return []


def load_ig_accounts(env: dict[str, str] | None = None) -> dict[str, dict[str, str]]:
    source = env if env is not None else os.environ
    merged: dict[str, dict[str, str]] = {}
    keys = ["IG_ACCOUNTS_JSON"] + sorted(
        k for k in source.keys() if k.startswith("IG_ACCOUNTS_JSON_")
    )
    for k in keys:
        raw = (source.get(k) or "").strip()
        if not raw:
            continue
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError(f"{k} must be a JSON object keyed by Account_Key.")
        for acct_key, cfg in parsed.items():
            if isinstance(cfg, dict):
                merged[str(acct_key).strip()] = {
                    "ig_user_id": str(cfg.get("ig_user_id") or "").strip(),
                    "access_token": str(cfg.get("access_token") or "").strip(),
                    "api_host": str(cfg.get("api_host") or "graph.instagram.com").strip(),
                }
    return merged


def collect_known_secrets(accounts: dict[str, dict[str, str]], env: dict[str, str] | None = None) -> list[str]:
    source = env if env is not None else os.environ
    secrets = [
        source.get("DROPBOX_APP_KEY", ""),
        source.get("DROPBOX_APP_SECRET", ""),
        source.get("DROPBOX_REFRESH_TOKEN", ""),
    ]
    for cfg in accounts.values():
        secrets.append(cfg.get("access_token", ""))
    return [s for s in secrets if s]


def _quoted_tab(tab: str) -> str:
    clean = (tab or "Queue").strip() or "Queue"
    return "'" + clean.replace("'", "''") + "'"


class GoogleBackend:
    def __init__(self, sa_json: str, sheet_id: str, sheet_tab: str = "Queue"):
        from google.oauth2 import service_account
        from googleapiclient.discovery import build

        info = json.loads(sa_json)
        creds = service_account.Credentials.from_service_account_info(
            info,
            scopes=[
                "https://www.googleapis.com/auth/drive.readonly",
                "https://www.googleapis.com/auth/spreadsheets",
            ],
        )
        self.drive = build("drive", "v3", credentials=creds, cache_discovery=False)
        self.sheets = build("sheets", "v4", credentials=creds, cache_discovery=False)
        self.sheet_id = sheet_id.strip()
        self.sheet_tab = (sheet_tab or "Queue").strip() or "Queue"

    def read_rows(self) -> list[dict[str, Any]]:
        resp = (
            self.sheets.spreadsheets()
            .values()
            .get(spreadsheetId=self.sheet_id, range=f"{_quoted_tab(self.sheet_tab)}!A2:J")
            .execute()
        )
        raw_rows = resp.get("values") or []
        parsed: list[dict[str, Any]] = []
        for idx, row in enumerate(raw_rows):
            padded = list(row) + [""] * max(0, len(QUEUE_HEADERS) - len(row))
            item = {col: str(padded[i] or "") for i, col in enumerate(QUEUE_HEADERS)}
            item["_row_num"] = idx + 2
            if item["Queue_ID"] or item["Drive_Video_ID"]:
                parsed.append(item)
        return parsed

    def update_status(self, row_num: int, status: str, ig_media_id: str | None = None, log: str | None = None) -> None:
        tab = _quoted_tab(self.sheet_tab)
        if ig_media_id is not None or log is not None:
            curr_id = ig_media_id if ig_media_id is not None else ""
            curr_log = log if log is not None else ""
            self.sheets.spreadsheets().values().update(
                spreadsheetId=self.sheet_id,
                range=f"{tab}!H{row_num}:J{row_num}",
                valueInputOption="RAW",
                body={"values": [[status, curr_id, curr_log]]},
            ).execute()
        else:
            self.sheets.spreadsheets().values().update(
                spreadsheetId=self.sheet_id,
                range=f"{tab}!H{row_num}",
                valueInputOption="RAW",
                body={"values": [[status]]},
            ).execute()

    def download_file(self, file_id: str, dest_dir: Path, fallback_name: str) -> Path:
        from googleapiclient.http import MediaIoBaseDownload

        meta = self.drive.files().get(fileId=file_id, fields="name", supportsAllDrives=True).execute()
        name = Path(str(meta.get("name") or fallback_name)).name
        out_path = dest_dir / name
        request = self.drive.files().get_media(fileId=file_id, supportsAllDrives=True)
        with out_path.open("wb") as fh:
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                _, done = downloader.next_chunk()
        return out_path


class DropboxBridge:
    def __init__(self, app_key: str, app_secret: str, refresh_token: str, client: httpx.Client | None = None):
        self.app_key = app_key.strip()
        self.app_secret = app_secret.strip()
        self.refresh_token = refresh_token.strip()
        self._client = client or httpx.Client(timeout=60.0)
        self._access_token: str | None = None

    def get_access_token(self) -> str:
        if self._access_token:
            return self._access_token
        resp = self._client.post(
            "https://api.dropboxapi.com/oauth2/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": self.refresh_token,
                "client_id": self.app_key,
                "client_secret": self.app_secret,
            },
        )
        resp.raise_for_status()
        token = str(resp.json().get("access_token") or "").strip()
        if not token:
            raise RuntimeError("Dropbox OAuth response did not include access_token.")
        self._access_token = token
        return token

    def upload_and_link(self, local_path: Path, dropbox_path: str) -> str:
        token = self.get_access_token()
        size = local_path.stat().st_size
        if size <= UPLOAD_SESSION_THRESHOLD:
            resp = self._client.post(
                "https://content.dropboxapi.com/2/files/upload",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Dropbox-API-Arg": json.dumps({"path": dropbox_path, "mode": "overwrite", "mute": True}),
                    "Content-Type": "application/octet-stream",
                },
                content=local_path.read_bytes(),
            )
            resp.raise_for_status()
        else:
            with local_path.open("rb") as fh:
                first = fh.read(UPLOAD_CHUNK_SIZE)
                start = self._client.post(
                    "https://content.dropboxapi.com/2/files/upload_session/start",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Dropbox-API-Arg": json.dumps({"close": False}),
                        "Content-Type": "application/octet-stream",
                    },
                    content=first,
                )
                start.raise_for_status()
                session_id = start.json()["session_id"]
                offset = len(first)
                while True:
                    chunk = fh.read(UPLOAD_CHUNK_SIZE)
                    if not chunk:
                        break
                    app = self._client.post(
                        "https://content.dropboxapi.com/2/files/upload_session/append_v2",
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Dropbox-API-Arg": json.dumps({
                                "cursor": {"session_id": session_id, "offset": offset},
                                "close": False,
                            }),
                            "Content-Type": "application/octet-stream",
                        },
                        content=chunk,
                    )
                    app.raise_for_status()
                    offset += len(chunk)
                fin = self._client.post(
                    "https://content.dropboxapi.com/2/files/upload_session/finish",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Dropbox-API-Arg": json.dumps({
                            "cursor": {"session_id": session_id, "offset": offset},
                            "commit": {"path": dropbox_path, "mode": "overwrite", "mute": True},
                        }),
                        "Content-Type": "application/octet-stream",
                    },
                    content=b"",
                )
                fin.raise_for_status()

        link_resp = self._client.post(
            "https://api.dropboxapi.com/2/files/get_temporary_link",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"path": dropbox_path},
        )
        link_resp.raise_for_status()
        link = str(link_resp.json().get("link") or "").strip()
        if not link:
            raise RuntimeError("Dropbox get_temporary_link returned an empty URL.")
        return link

    def delete_folder(self, folder_path: str) -> None:
        token = self.get_access_token()
        resp = self._client.post(
            "https://api.dropboxapi.com/2/files/delete_v2",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"path": folder_path},
        )
        if resp.status_code not in (200, 409):
            resp.raise_for_status()


class InstagramPublisher:
    def __init__(self, client: httpx.Client | None = None):
        self._client = client or httpx.Client(timeout=30.0)

    def _request_with_retry(self, method: str, url: str, max_attempts: int = 3, **kwargs) -> httpx.Response:
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            try:
                resp = self._client.request(method, url, **kwargs)
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < max_attempts - 1:
                    time.sleep((2 ** attempt) + random.uniform(0.1, 0.5))
                    continue
                return resp
            except httpx.HTTPError as exc:
                last_exc = exc
                if attempt < max_attempts - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise
        raise last_exc  # pragma: no cover

    def check_token(self, acct: dict[str, str]) -> dict[str, Any]:
        host = acct.get("api_host") or "graph.instagram.com"
        target = acct["ig_user_id"] if "facebook.com" in host else "me"
        resp = self._request_with_retry(
            "GET",
            f"https://{host}/v21.0/{target}",
            params={"fields": "id,username", "access_token": acct["access_token"]},
        )
        resp.raise_for_status()
        return resp.json()

    def list_recent_media(self, acct: dict[str, str], limit: int = 5) -> list[dict[str, Any]]:
        host = acct.get("api_host") or "graph.instagram.com"
        ig_user_id = acct["ig_user_id"]
        resp = self._request_with_retry(
            "GET",
            f"https://{host}/v21.0/{ig_user_id}/media",
            params={
                "fields": "id,caption,timestamp",
                "limit": limit,
                "access_token": acct["access_token"],
            },
        )
        resp.raise_for_status()
        return list(resp.json().get("data") or [])

    def publish_reel(
        self,
        acct: dict[str, str],
        video_url: str,
        caption: str,
        cover_url: str | None = None,
        poll_interval: float = 4.0,
        max_polls: int = 30,
    ) -> str:
        host = acct.get("api_host") or "graph.instagram.com"
        ig_user_id = acct["ig_user_id"]
        token = acct["access_token"]
        base = f"https://{host}/v21.0"

        payload: dict[str, Any] = {
            "media_type": "REELS",
            "video_url": video_url,
            "caption": caption,
            "access_token": token,
        }
        if cover_url:
            payload["cover_url"] = cover_url

        create_resp = self._request_with_retry("POST", f"{base}/{ig_user_id}/media", data=payload)
        create_resp.raise_for_status()
        creation_id = str(create_resp.json().get("id") or "").strip()
        if not creation_id:
            raise RuntimeError("Instagram container creation did not return an id.")

        for _ in range(max_polls):
            st_resp = self._request_with_retry(
                "GET",
                f"{base}/{creation_id}",
                params={"fields": "status_code,status", "access_token": token},
            )
            st_resp.raise_for_status()
            body = st_resp.json()
            code = str(body.get("status_code") or "").upper()
            if code == "FINISHED":
                break
            if code in ("ERROR", "EXPIRED"):
                raise RuntimeError(f"Instagram container failed with status_code={code}")
            time.sleep(poll_interval)
        else:
            raise RuntimeError("Instagram container polling timed out before FINISHED.")

        pub_resp = self._request_with_retry(
            "POST",
            f"{base}/{ig_user_id}/media_publish",
            data={"creation_id": creation_id, "access_token": token},
        )
        pub_resp.raise_for_status()
        media_id = str(pub_resp.json().get("id") or "").strip()
        if not media_id:
            raise RuntimeError("Instagram media_publish did not return an id.")
        return media_id


def recover_stale_locks(
    rows: list[dict[str, Any]],
    google: GoogleBackend,
    ig: InstagramPublisher,
    accounts: dict[str, dict[str, str]],
    secrets: list[str],
    now_ist: datetime | None = None,
) -> list[dict[str, Any]]:
    """Recover rows stuck in POSTING for >20 minutes without double-posting."""
    curr = (now_ist or datetime.now(IST)).astimezone(IST)
    recovered: list[dict[str, Any]] = []
    for row in rows:
        if (row.get("Status") or "").strip().upper() != "POSTING":
            continue
        log_text = row.get("Log") or ""
        claim_dt = parse_claim_timestamp(log_text)
        if claim_dt is None or (curr - claim_dt) <= timedelta(minutes=STALE_LOCK_MINUTES):
            continue

        qid = row["Queue_ID"]
        row_num = int(row["_row_num"])
        acct_key = row["Account_Key"].strip()
        acct = accounts.get(acct_key)
        matched_id = ""

        if acct and acct.get("ig_user_id") and acct.get("access_token"):
            try:
                recent = ig.list_recent_media(acct, limit=5)
                row_caption = (row.get("Caption") or "").strip()
                for post in recent:
                    post_dt = parse_ist_datetime(str(post.get("timestamp") or ""))
                    post_cap = str(post.get("caption") or "").strip()
                    if post_dt and post_dt >= claim_dt - timedelta(minutes=1) and post_cap == row_caption:
                        matched_id = str(post.get("id") or "").strip()
                        break
            except Exception:
                matched_id = ""

        if matched_id:
            google.update_status(row_num, "POSTED", matched_id, "Recovered published post after timeout")
            row["Status"] = "POSTED"
            recovered.append({"Queue_ID": qid, "status": "RECOVERED"})
        elif "retry=1" not in log_text:
            google.update_status(row_num, "QUEUED", "", "Stale lock recovered; retry=1")
            row["Status"] = "QUEUED"
            row["Log"] = "Stale lock recovered; retry=1"
            recovered.append({"Queue_ID": qid, "status": "REQUEUED"})
        else:
            google.update_status(row_num, "FAILED", "", "Timed out twice while POSTING")
            row["Status"] = "FAILED"
            recovered.append({"Queue_ID": qid, "status": "FAILED", "error": "StaleLockTimeout"})
    return recovered


def process_row(
    row: dict[str, Any],
    google: GoogleBackend,
    dropbox: DropboxBridge,
    ig: InstagramPublisher,
    accounts: dict[str, dict[str, str]],
    secrets: list[str],
    dry_run: bool = False,
) -> dict[str, Any]:
    started = time.monotonic()
    qid = row["Queue_ID"]
    row_num = int(row["_row_num"])
    acct_key = row["Account_Key"].strip()
    acct = accounts.get(acct_key)
    if not acct or not acct.get("ig_user_id") or not acct.get("access_token"):
        if not dry_run:
            google.update_status(row_num, "FAILED", "", "Missing Instagram credentials for account")
        return {
            "Queue_ID": qid,
            "status": "FAILED" if not dry_run else "DRY_RUN_FAIL",
            "elapsed_ms": int((time.monotonic() - started) * 1000),
            "error": "MissingAccountCredentials",
        }

    if not dry_run:
        claim_ts = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
        retry_tag = " | retry=1" if "retry=1" in (row.get("Log") or "") else ""
        google.update_status(row_num, "POSTING", "", f"Claimed at {claim_ts}{retry_tag}")

    dbx_folder = f"/argus_temp/{qid}"
    try:
        with tempfile.TemporaryDirectory(prefix=f"argus_{qid}_") as tmp_str:
            tmp_dir = Path(tmp_str)
            video_path = google.download_file(row["Drive_Video_ID"], tmp_dir, f"{qid}.mp4")
            thumb_path = None
            if (row.get("Drive_Thumb_ID") or "").strip():
                thumb_path = google.download_file(row["Drive_Thumb_ID"], tmp_dir, f"{qid}.jpg")

            video_url = dropbox.upload_and_link(video_path, f"{dbx_folder}/{video_path.name}")
            cover_url = None
            if thumb_path is not None:
                cover_url = dropbox.upload_and_link(thumb_path, f"{dbx_folder}/{thumb_path.name}")

            if dry_run:
                head_resp = httpx.head(video_url, timeout=15.0, follow_redirects=True)
                head_resp.raise_for_status()
                if cover_url:
                    head_thumb = httpx.head(cover_url, timeout=15.0, follow_redirects=True)
                    head_thumb.raise_for_status()
                ig.check_token(acct)
                return {
                    "Queue_ID": qid,
                    "status": "DRY_RUN_OK",
                    "elapsed_ms": int((time.monotonic() - started) * 1000),
                }

            published_id = ig.publish_reel(acct, video_url, row.get("Caption") or "", cover_url=cover_url)
            ts = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
            google.update_status(row_num, "POSTED", published_id, f"Published at {ts}")
            return {
                "Queue_ID": qid,
                "status": "POSTED",
                "elapsed_ms": int((time.monotonic() - started) * 1000),
            }
    except Exception as exc:
        if not dry_run:
            google.update_status(row_num, "FAILED", "", sanitize_error(exc, secrets))
        return {
            "Queue_ID": qid,
            "status": "FAILED" if not dry_run else "DRY_RUN_FAIL",
            "elapsed_ms": int((time.monotonic() - started) * 1000),
            "error": public_error_summary(exc),
        }
    finally:
        try:
            dropbox.delete_folder(dbx_folder)
        except Exception:
            pass


def run_worker(dry_run: bool = False) -> list[dict[str, Any]]:
    sa_json = os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"]
    sheet_id = os.environ["GOOGLE_SHEET_ID"]
    sheet_tab = os.environ.get("GOOGLE_SHEET_TAB", "Queue")

    google = GoogleBackend(sa_json, sheet_id, sheet_tab)
    dropbox = DropboxBridge(
        os.environ["DROPBOX_APP_KEY"],
        os.environ["DROPBOX_APP_SECRET"],
        os.environ["DROPBOX_REFRESH_TOKEN"],
    )
    ig = InstagramPublisher()
    accounts = load_ig_accounts()
    secrets = collect_known_secrets(accounts)

    all_rows = google.read_rows()
    recovered: list[dict[str, Any]] = []
    if not dry_run:
        recovered = recover_stale_locks(all_rows, google, ig, accounts, secrets)

    due_rows = select_due_rows(all_rows, include_future_for_dry_run=dry_run)
    if not due_rows and not recovered:
        print("No due QUEUED rows found.")
        return []

    by_account: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in due_rows:
        by_account[r["Account_Key"].strip()].append(r)

    def _run_account_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for item in batch[:5]:
            out.append(process_row(item, google, dropbox, ig, accounts, secrets, dry_run=dry_run))
        return out

    results: list[dict[str, Any]] = list(recovered)
    if by_account:
        with ThreadPoolExecutor(max_workers=min(MAX_CONCURRENT_ACCOUNTS, len(by_account))) as pool:
            for batch_res in pool.map(_run_account_batch, by_account.values()):
                results.extend(batch_res)

    print("WORKER_RESULTS:", json.dumps(results))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Argus Studio GitHub Actions Worker")
    parser.add_argument("--dry-run", action="store_true", help="Verify Drive, Dropbox bridge, and IG token without publishing")
    args = parser.parse_args()
    res = run_worker(dry_run=args.dry_run)
    if any(r.get("status") in ("FAILED", "DRY_RUN_FAIL") for r in res):
        raise SystemExit(1)
