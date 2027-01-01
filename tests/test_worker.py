"""Unit tests for argus-worker."""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import worker


class FakeGoogle:
    def __init__(self, video_file: Path, thumb_file: Path | None = None):
        self.video_file = video_file
        self.thumb_file = thumb_file
        self.updates: list[tuple] = []

    def update_status(self, row_num: int, status: str, ig_media_id: str | None = None, log: str | None = None):
        self.updates.append((row_num, status, ig_media_id, log))

    def download_file(self, file_id: str, dest_dir: Path, fallback_name: str) -> Path:
        src = self.video_file if file_id.startswith("vid") else self.thumb_file
        target = dest_dir / src.name
        target.write_bytes(src.read_bytes())
        return target


class FakeDropbox:
    def __init__(self, fail_on_link: bool = False):
        self.fail_on_link = fail_on_link
        self.uploaded: list[str] = []
        self.deleted: list[str] = []

    def upload_and_link(self, local_path: Path, dropbox_path: str) -> str:
        self.uploaded.append(dropbox_path)
        if self.fail_on_link:
            raise RuntimeError("Dropbox temp link error with secret_tok_999")
        return f"https://dl.dropboxusercontent.com/temp/{local_path.name}"

    def delete_folder(self, folder_path: str) -> None:
        self.deleted.append(folder_path)


class FakeIG:
    def __init__(self, status_sequence: list[str] | None = None):
        self.status_sequence = list(status_sequence or ["IN_PROGRESS", "FINISHED"])
        self.calls = 0

    def check_token(self, acct: dict[str, str]) -> dict:
        return {"id": acct["ig_user_id"], "username": "test_user"}

    def publish_reel(self, acct, video_url, caption, cover_url=None, poll_interval=0.0, max_polls=5):
        for st in self.status_sequence:
            self.calls += 1
            if st == "FINISHED":
                return "ig_pub_12345"
            if st in ("ERROR", "EXPIRED"):
                raise RuntimeError(f"status_code={st}")
        raise RuntimeError("timed out")


class WorkerTests(unittest.TestCase):
    def test_ist_parsing_and_due_row_filtering(self):
        now_ist = datetime(2027, 1, 1, 10, 30, tzinfo=ZoneInfo("Asia/Kolkata"))
        rows = [
            {"Queue_ID": "q1", "Status": "QUEUED", "Scheduled_IST": "2027-01-01 10:00"},
            {"Queue_ID": "q2", "Status": "QUEUED", "Scheduled_IST": "2027-01-01 11:00"},
            {"Queue_ID": "q3", "Status": "POSTED", "Scheduled_IST": "2027-01-01 09:00"},
        ]
        due = worker.select_due_rows(rows, now_ist=now_ist)
        self.assertEqual([r["Queue_ID"] for r in due], ["q1"])

        dry_due = worker.select_due_rows([rows[1]], now_ist=now_ist, include_future_for_dry_run=True)
        self.assertEqual([r["Queue_ID"] for r in dry_due], ["q2"])

    def test_load_ig_accounts_merges_shards(self):
        env = {
            "IG_ACCOUNTS_JSON": json.dumps({"acct1": {"ig_user_id": "1", "access_token": "t1"}}),
            "IG_ACCOUNTS_JSON_2": json.dumps({"acct2": {"ig_user_id": "2", "access_token": "t2", "api_host": "graph.facebook.com"}}),
        }
        loaded = worker.load_ig_accounts(env)
        self.assertEqual(loaded["acct1"]["api_host"], "graph.instagram.com")
        self.assertEqual(loaded["acct2"]["api_host"], "graph.facebook.com")

    def test_claim_lock_publish_and_dropbox_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            v = p / "Part 1.mp4"
            t = p / "Part 1.jpg"
            v.write_bytes(b"video")
            t.write_bytes(b"thumb")
            google = FakeGoogle(v, t)
            dbx = FakeDropbox()
            ig = FakeIG(["IN_PROGRESS", "FINISHED"])
            accts = {"test_account": {"ig_user_id": "111", "access_token": "tok_abc", "api_host": "graph.instagram.com"}}
            row = {
                "_row_num": 2,
                "Queue_ID": "q_1",
                "Account_Key": "test_account",
                "Drive_Video_ID": "vid_1",
                "Drive_Thumb_ID": "th_1",
                "Caption": "Cap",
            }
            res = worker.process_row(row, google, dbx, ig, accts, ["tok_abc"], dry_run=False)
            self.assertEqual(res["status"], "POSTED")
            self.assertEqual(google.updates[0], (2, "POSTING", None, None))
            self.assertEqual(google.updates[1][1], "POSTED")
            self.assertEqual(google.updates[1][2], "ig_pub_12345")
            self.assertEqual(dbx.deleted, ["/argus_temp/q_1"])

    def test_dropbox_cleanup_on_error_and_secret_sanitization(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            v = p / "Part 1.mp4"
            v.write_bytes(b"video")
            google = FakeGoogle(v)
            dbx = FakeDropbox(fail_on_link=True)
            ig = FakeIG()
            accts = {"test_account": {"ig_user_id": "111", "access_token": "tok_abc", "api_host": "graph.instagram.com"}}
            row = {
                "_row_num": 3,
                "Queue_ID": "q_err",
                "Account_Key": "test_account",
                "Drive_Video_ID": "vid_1",
                "Drive_Thumb_ID": "",
                "Caption": "Cap",
            }
            res = worker.process_row(row, google, dbx, ig, accts, ["secret_tok_999"], dry_run=False)
            self.assertEqual(res["status"], "FAILED")
            self.assertNotIn("secret_tok_999", res["error"])
            self.assertIn("[REDACTED]", res["error"])
            self.assertEqual(dbx.deleted, ["/argus_temp/q_err"])


if __name__ == "__main__":
    unittest.main()
