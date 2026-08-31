from __future__ import annotations

import subprocess
import sys
import json
from pathlib import Path
import os
import requests
import time
from datetime import datetime
import random
import shutil


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


# Find the newest backup folder based on a timestamp embedded in the folder name.
def newest_folder_by_name(base_dir: str | Path) -> Path:
    base: Path = Path(base_dir)

    candidates: list[tuple[datetime, Path]] = []
    for p in base.iterdir():
        if not p.is_dir():
            continue
        parts = p.name.split("_")
        if len(parts) < 2:
            continue

        # Expect ..._YYYYMMDD_HHMMSS at the end.
        date_part, time_part = parts[-2], parts[-1]
        try:
            ts = datetime.strptime(f"{date_part}_{time_part}", "%Y%m%d_%H%M%S")
        except ValueError:
            continue
        candidates.append((ts, p))

    if not candidates:
        print("No folders matching *_YYYYMMDD_HHMMSS found")
        raise FileNotFoundError("No folders matching *_YYYYMMDD_HHMMSS found")

    return max(candidates, key=lambda x: x[0])[1]


def build_notification_text(timestamp_str: str, rc: int, manifest: dict | None) -> str:
    if not manifest:
        return (
            f"The ClickUp backup script FAILED in production environment - {timestamp_str}\n"
            f"Child process return code: {rc}\n"
            "No valid manifest.json was found."
        )

    status = manifest.get("run_status", "UNKNOWN")
    lines = [
        f"The ClickUp backup script finished with status {status} - {timestamp_str}",
        f"Child process return code: {rc}",
        f"Spaces: {manifest.get('spaces_ok')}/{manifest.get('spaces_planned')} ok",
        f"Tasks: {manifest.get('tasks')}",
    ]

    if "attachments_found" in manifest:
        lines.append(
            f"Attachments: {manifest.get('attachments_downloaded')}/"
            f"{manifest.get('attachments_found')} downloaded; "
            f"failed={manifest.get('attachments_failed')}; "
            f"failure_ratio={manifest.get('attachment_failure_ratio'):.2%}"
            if isinstance(manifest.get("attachment_failure_ratio"), (int, float))
            else f"Attachments: {manifest.get('attachments_downloaded')}/"
                 f"{manifest.get('attachments_found')} downloaded; "
                 f"failed={manifest.get('attachments_failed')}"
        )
        lines.append(
            "Attachment failure breakdown: "
            f"auth={manifest.get('attachment_auth_failures')}, "
            f"not_found={manifest.get('attachment_not_found')}, "
            f"http={manifest.get('attachment_http_failures')}, "
            f"html={manifest.get('attachment_html_responses')}, "
            f"redirect={manifest.get('attachment_redirect_failures')}, "
            f"size_mismatch={manifest.get('attachment_size_mismatches')}, "
            f"network={manifest.get('attachment_network_failures')}"
        )

    lines.extend([
        f"Errors: total={manifest.get('errors_total')}, "
        f"critical={manifest.get('critical_errors')}, "
        f"noncritical={manifest.get('noncritical_errors')}",
        f"Log errors path: {manifest.get('path_to_log_errors')}",
    ])

    return "\n".join(lines)


def run_backup_and_notify() -> int:
    this_dir = Path(__file__).resolve().parent
    backup_script_path = this_dir / "backup_cloud.py"

    if not backup_script_path.exists():
        print(
            f"Backup script not found: {backup_script_path}",
            flush=True,
        )
        return 1

    process = subprocess.Popen(
        [sys.executable, "-u", str(backup_script_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    print(f"Started backup, PID={process.pid}", flush=True)

    assert process.stdout is not None

    # Forward the child process output to Cloud Logging immediately.
    for line in process.stdout:
        print(line, end="", flush=True)

    rc = process.wait()

    print(
        f"Backup process finished with exit code {rc}.",
        flush=True,
    )

    manifest = None
    manifest_status = "NO_MANIFEST"

    try:
        newest_folder = newest_folder_by_name(this_dir)
    except FileNotFoundError:
        print("Backup folder not found.", flush=True)
        newest_folder = None

    if newest_folder is not None:
        manifest_path = newest_folder / "manifest.json"

        if manifest_path.exists():
            try:
                manifest = json.loads(
                    manifest_path.read_text(encoding="utf-8")
                )
                manifest_status = str(
                    manifest.get("run_status", "UNKNOWN")
                )
            except (OSError, json.JSONDecodeError) as exc:
                print(
                    f"Could not read manifest {manifest_path}: {exc}",
                    flush=True,
                )
                manifest_status = "INVALID_MANIFEST"
        else:
            print(
                f"Manifest not found: {manifest_path}",
                flush=True,
            )

    success = rc == 0 and manifest_status == "SUCCESS"

    timestamp_str = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    send_success_emails = env_bool("SEND_SUCCESS_EMAILS", False)

    mail_sent = True

    if success and send_success_emails:
        mail_sent = send_mailjet(
            "ClickUp backup SUCCESS",
            build_notification_text(timestamp_str, rc, manifest),
        )
    elif not success:
        mail_sent = send_mailjet(
            f"ClickUp backup FAILURE ({manifest_status})",
            build_notification_text(timestamp_str, rc, manifest),
        )

    if not mail_sent:
        print(
            "Warning: notification email failed to send.",
            flush=True,
        )

    return 0 if success else 1

# Send a notification email through the Mailjet API with retry logic.
def send_mailjet(subject: str, text: str, *, max_retries: int = 5, timeout_s: int = 20) -> bool:
    url = "https://api.mailjet.com/v3.1/send"

    mailjet_api_key = os.getenv("MAILJET_API_KEY")
    mailjet_secret_key = os.getenv("MAILJET_SECRET_KEY")
    from_email = os.getenv("MAIL_FROM")
    to_email = os.getenv("MAIL_TO")

    if not all([mailjet_api_key, mailjet_secret_key, from_email, to_email]):
        return False

    payload = {
        "Messages": [{
            "From": {"Email": from_email, "Name": "ClickUp Backup"},
            "To": [{"Email": to_email}],
            "Subject": subject,
            "TextPart": text,
        }]
    }

    for attempt in range(1, max_retries + 1):
        try:
            r = requests.post(
                url,
                auth=(mailjet_api_key, mailjet_secret_key),
                json=payload,
                timeout=timeout_s,
            )

            if 200 <= r.status_code < 300:
                return True

            if r.status_code in (429, 500, 502, 503, 504):
                backoff = min(60, 2 ** (attempt - 1))
                jitter = random.uniform(0, 0.5)
                time.sleep(backoff + jitter)
                continue

            return False

        except requests.RequestException:
            backoff = min(60, 2 ** (attempt - 1))
            jitter = random.uniform(0, 0.5)
            time.sleep(backoff + jitter)

    return False


# Remove temporary backup artifacts created during the run.
def cleanup_run_artifacts(export_dir: Path, archive_path: Path | None = None) -> None:
    try:
        if archive_path and archive_path.exists():
            archive_path.unlink()
            print("deleted temp archive")
    except Exception as e:
        print(f"error deleting archive: {e}")

    try:
        if export_dir.exists():
            shutil.rmtree(export_dir)
            print("deleted temp folder")
    except Exception as e:
        print(f"error deleting folder: {e}")


def main() -> int:
    rc = 1

    try:
        rc = run_backup_and_notify()
    except Exception as e:
        print(f"error: {e}")
        rc = 1

    cleanup_failed = env_bool("CLEANUP_FAILED_ARTIFACTS", False)

    # Clean successful runs by default. Keep failed/partial artifacts unless the
    # environment explicitly opts into cleanup. This protects debugging evidence
    # when the main script crashes before it can upload diagnostics.
    if rc == 0 or cleanup_failed:
        try:
            this_dir = Path(__file__).resolve().parent
            export_dir = newest_folder_by_name(this_dir)
            zip_path = Path(f"{export_dir}.zip")
            cleanup_run_artifacts(export_dir, zip_path)
        except Exception as e:
            print(f"cleanup error: {e}")
            if rc == 0:
                rc = 1
    else:
        print("Backup was not successful; keeping local artifacts for debugging.")

    return rc


if __name__ == "__main__":
    raise SystemExit(main())
