"""Unit tests for argus-worker."""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import tempfile
import unittest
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
    def __init__(self, status_sequence: list[str] | None = None, recent_media: list[dict] | None = None):
        self.status_sequence = list(status_sequence or ["IN_PROGRESS", "FINISHED"])
        self.recent_media = list(recent_media or [])
        self.calls = 0

    def check_token(self, acct: dict[str, str]) -> dict:
        return {"id": acct["ig_user_id"], "username": "sensitive_ig_handle"}

    def list_recent_media(self, acct: dict[str, str], limit: int = 5) -> list[dict]:
        return self.recent_media[:limit]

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

    def test_claim_lock_publish_and_public_safe_logs(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            v = p / "Part 1.mp4"
            t = p / "Part 1.jpg"
            v.write_bytes(b"video")
            t.write_bytes(b"thumb")
            google = FakeGoogle(v, t)
            dbx = FakeDropbox()
            ig = FakeIG(["IN_PROGRESS", "FINISHED"])
            accts = {"sensitive_acct": {"ig_user_id": "111", "access_token": "tok_abc", "api_host": "graph.instagram.com"}}
            row = {
                "_row_num": 2,
                "Queue_ID": "q_1",
                "Account_Key": "sensitive_acct",
                "Drive_Video_ID": "vid_secret_123",
                "Drive_Thumb_ID": "th_1",
                "Caption": "Secret documentary caption",
                "Log": "",
            }
            res = worker.process_row(row, google, dbx, ig, accts, ["tok_abc"], dry_run=False)
            self.assertEqual(res["status"], "POSTED")
            self.assertEqual(google.updates[0][1], "POSTING")
            self.assertIn("Claimed at ", google.updates[0][3])
            self.assertEqual(google.updates[1][1], "POSTED")
            self.assertEqual(google.updates[1][2], "ig_pub_12345")
            self.assertEqual(dbx.deleted, ["/argus_temp/q_1"])

            serialized = json.dumps(res)
            for forbidden in ("sensitive_ig_handle", "sensitive_acct", "vid_secret_123", "Secret documentary caption", "tok_abc"):
                self.assertNotIn(forbidden, serialized)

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
                "Log": "",
            }
            res = worker.process_row(row, google, dbx, ig, accts, ["secret_tok_999"], dry_run=False)
            self.assertEqual(res["status"], "FAILED")
            self.assertEqual(res["error"], "RuntimeError")
            self.assertNotIn("secret_tok_999", google.updates[1][3])
            self.assertIn("[REDACTED]", google.updates[1][3])
            self.assertEqual(dbx.deleted, ["/argus_temp/q_err"])

    def test_stale_lock_recovery_paths(self):
        now_ist = datetime(2027, 1, 1, 11, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
        accts = {"acct_a": {"ig_user_id": "111", "access_token": "tok_a", "api_host": "graph.facebook.com"}}

        # 1. Already published after claim timestamp -> POSTED
        google_1 = FakeGoogle(Path("x"))
        ig_1 = FakeIG(recent_media=[{"id": "ig_999", "caption": "My Cap", "timestamp": "2027-01-01T05:10:00+0000"}])
        rows_1 = [{"_row_num": 2, "Queue_ID": "q_pub", "Account_Key": "acct_a", "Status": "POSTING", "Caption": "My Cap", "Log": "Claimed at 2027-01-01 10:30 IST"}]
        rec_1 = worker.recover_stale_locks(rows_1, google_1, ig_1, accts, [], now_ist=now_ist)
        self.assertEqual(rec_1[0]["status"], "RECOVERED")
        self.assertEqual(google_1.updates[0], (2, "POSTED", "ig_999", "Recovered published post after timeout"))

        # 2. First timeout, no match -> re-QUEUED with retry=1
        google_2 = FakeGoogle(Path("x"))
        ig_2 = FakeIG(recent_media=[])
        rows_2 = [{"_row_num": 3, "Queue_ID": "q_retry", "Account_Key": "acct_a", "Status": "POSTING", "Caption": "My Cap", "Log": "Claimed at 2027-01-01 10:30 IST"}]
        rec_2 = worker.recover_stale_locks(rows_2, google_2, ig_2, accts, [], now_ist=now_ist)
        self.assertEqual(rec_2[0]["status"], "REQUEUED")
        self.assertEqual(google_2.updates[0], (3, "QUEUED", "", "Stale lock recovered; retry=1"))

        # 3. Second timeout (already has retry=1) -> FAILED
        google_3 = FakeGoogle(Path("x"))
        rows_3 = [{"_row_num": 4, "Queue_ID": "q_fail", "Account_Key": "acct_a", "Status": "POSTING", "Caption": "My Cap", "Log": "Claimed at 2027-01-01 10:30 IST | retry=1"}]
        rec_3 = worker.recover_stale_locks(rows_3, google_3, ig_2, accts, [], now_ist=now_ist)
        self.assertEqual(rec_3[0]["status"], "FAILED")
        self.assertEqual(google_3.updates[0], (4, "FAILED", "", "Timed out twice while POSTING"))


if __name__ == "__main__":
    unittest.main()
