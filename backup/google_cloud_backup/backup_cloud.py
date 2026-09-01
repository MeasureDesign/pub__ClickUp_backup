from __future__ import annotations

import os
import sys
import json
import time
import logging
import traceback
import shutil
import re
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse
import requests
from requests.exceptions import RequestException
from tqdm import tqdm
import shutil
import tempfile
from dataclasses import dataclass
from typing import Any, Optional, Tuple, List
import calendar
from collections import defaultdict
from google.cloud import storage


# API key loaded from environment variables in Google Cloud.
API_TOKEN = os.getenv("API_TOKEN_MAIN")

# Validate that the API token is available before continuing.
if not API_TOKEN:
    print("❌ CHYBA: API token není nastaven!")
    sys.exit(1)

# Authorization header used only for ClickUp API calls.
# Do not reuse this header for attachment CDN URLs.
HEADERS = {"Authorization": API_TOKEN, "accept": "application/json"}

# Attachment URLs are served from ClickUp's CDN, not from api.clickup.com.
# Sending the ClickUp API token to the CDN currently causes 401 responses.
ATTACHMENT_DOWNLOAD_HEADERS = {
    "User-Agent": os.getenv("CLICKUP_BACKUP_USER_AGENT", "clickup-backup/1.0"),
}

def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


# Fail the run if too many actionable attachment failures occur. Auth failures,
# HTML responses, private-link redirects, and size mismatches are always critical.
# 404/410 stale attachment references are counted, but are noncritical by default.
ATTACHMENT_FAILURE_MIN_COUNT = int(os.getenv("CLICKUP_ATTACHMENT_FAILURE_MIN_COUNT", "10"))
ATTACHMENT_NOT_FOUND_CRITICAL = _env_bool("CLICKUP_ATTACHMENT_NOT_FOUND_CRITICAL", False)
UPLOAD_ZIP_FOR_FAILED_RUNS = _env_bool("UPLOAD_ZIP_FOR_FAILED_RUNS", True)
ATTACHMENT_MIN_DOWNLOAD_RATIO = float(os.getenv(
    "CLICKUP_ATTACHMENT_MIN_DOWNLOAD_RATIO",
    "0.80",
))

ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT = float(os.getenv(
    "CLICKUP_ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT",
    "0.30",
))

ATTACHMENT_SIZE_MISMATCH_LIMIT = int(os.getenv(
    "CLICKUP_ATTACHMENT_SIZE_MISMATCH_LIMIT",
    "10",
))

ATTACHMENT_SIZE_MISMATCH_RATIO_LIMIT = float(os.getenv(
    "CLICKUP_ATTACHMENT_SIZE_MISMATCH_RATIO_LIMIT",
    "0.01",
))

NOW = datetime.now()
SCRIPT_DIR = Path(__file__).resolve().parent

month_prefix = f"{calendar.month_name[NOW.month]}_" if NOW.day == 1 else ""
EXPORT_DIR = SCRIPT_DIR / f"{month_prefix}ClickUp_Backup_Complete_{NOW:%Y%m%d_%H%M%S}"
os.makedirs(EXPORT_DIR, exist_ok=True)

# If empty, all spaces will be downloaded. These are useful for short debug runs.
TARGET_SPACE_NAME = os.getenv("TARGET_SPACE_NAME", "").strip()
TARGET_SPACE_ID = os.getenv("TARGET_SPACE_ID", "").strip()
MAX_RETRIES = int(os.getenv("CLICKUP_MAX_RETRIES", "12"))

# Network and pagination safety limits. A connect timeout limits how long the
# client waits to establish a connection. A read timeout limits how long it
# waits between bytes received from the server; it is not a total download
# duration limit, so large attachments can still complete normally.
HTTP_CONNECT_TIMEOUT_SECONDS = float(os.getenv(
    "CLICKUP_HTTP_CONNECT_TIMEOUT_SECONDS",
    "10",
))
HTTP_READ_TIMEOUT_SECONDS = float(os.getenv(
    "CLICKUP_HTTP_READ_TIMEOUT_SECONDS",
    "60",
))
ATTACHMENT_READ_TIMEOUT_SECONDS = float(os.getenv(
    "CLICKUP_ATTACHMENT_READ_TIMEOUT_SECONDS",
    "60",
))
MAX_RETRY_SLEEP_SECONDS = int(os.getenv(
    "CLICKUP_MAX_RETRY_SLEEP_SECONDS",
    "120",
))
MAX_PAGINATION_PAGES = int(os.getenv(
    "CLICKUP_MAX_PAGINATION_PAGES",
    "10000",
))
GCS_OPERATION_TIMEOUT_SECONDS = float(os.getenv(
    "GCS_OPERATION_TIMEOUT_SECONDS",
    "300",
))

API_TIMEOUT = (
    HTTP_CONNECT_TIMEOUT_SECONDS,
    HTTP_READ_TIMEOUT_SECONDS,
)
ATTACHMENT_TIMEOUT = (
    HTTP_CONNECT_TIMEOUT_SECONDS,
    ATTACHMENT_READ_TIMEOUT_SECONDS,
)

# HTTP status codes that should trigger retry behavior.
RETRY_STATUS_CODES = [429, 500, 502, 503, 504]

# Progress tracking counters used for summary reporting.
total_tasks_processed = 0
total_attachments_found = 0
total_attachments_downloaded = 0
total_attachments_failed = 0
total_attachment_auth_failures = 0
total_attachment_not_found = 0
total_attachment_http_failures = 0
total_attachment_html_responses = 0
total_attachment_redirect_failures = 0
total_attachment_size_mismatches = 0
total_attachment_network_failures = 0
total_size_mb = 0

# In-memory logs used to collect successful operations and errors during the run.
success_log = []
error_log = []

# ClickUp API performance and rate-limit metrics.
clickup_api_request_attempts = 0
clickup_api_elapsed_seconds = 0.0
clickup_rate_limit_events = 0
clickup_rate_limit_sleep_seconds = 0

clickup_api_attempts_by_operation = defaultdict(int)
clickup_api_elapsed_by_operation = defaultdict(float)
clickup_rate_limit_events_by_operation = defaultdict(int)
clickup_rate_limit_sleep_by_operation = defaultdict(int)
clickup_rate_limit_limits_seen = defaultdict(int)


def _operation_group(operation: str) -> str:
    # Removes task IDs and other parameters:
    # "get_task_details task_id=123" becomes "get_task_details".
    return (operation or "unknown").split(maxsplit=1)[0]


def get_clickup_api_metrics() -> dict:
    average_seconds = (
        clickup_api_elapsed_seconds / clickup_api_request_attempts
        if clickup_api_request_attempts
        else 0.0
    )

    return {
        "request_attempts": clickup_api_request_attempts,
        "elapsed_seconds": round(clickup_api_elapsed_seconds, 3),
        "average_request_seconds": round(average_seconds, 4),
        "rate_limit_events": clickup_rate_limit_events,
        "rate_limit_sleep_seconds": clickup_rate_limit_sleep_seconds,
        "rate_limit_limits_seen": dict(clickup_rate_limit_limits_seen),
        "attempts_by_operation": dict(clickup_api_attempts_by_operation),
        "elapsed_seconds_by_operation": {
            key: round(value, 3)
            for key, value in clickup_api_elapsed_by_operation.items()
        },
        "rate_limit_events_by_operation": dict(
            clickup_rate_limit_events_by_operation
        ),
        "rate_limit_sleep_seconds_by_operation": dict(
            clickup_rate_limit_sleep_by_operation
        ),
    }


def _url_for_log(url: str) -> str:
    """Return a useful URL identifier without query strings or fragments."""
    parsed = urlparse(url or "")
    return parsed._replace(query="", fragment="").geturl()


def _params_for_log(params) -> str:
    """Serialize request parameters consistently for operation logs."""
    if not params:
        return "{}"
    try:
        return json.dumps(params, sort_keys=True, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return repr(params)


def _bounded_retry_sleep(seconds: int | float) -> int:
    """Prevent malformed server retry headers from sleeping indefinitely."""
    return max(1, min(int(seconds), MAX_RETRY_SLEEP_SECONDS))


# Sanitize file and directory names so they can be safely created on disk.
# This helps avoid filesystem errors caused by invalid characters, trailing dots,
# overly long names, or empty filenames.
def sanitize_filename(filename, max_length=200) -> str:
    # Remove problematic characters.
    sanitized = re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', filename)

    # Remove trailing dots and spaces (Windows compatibility).
    sanitized = sanitized.strip('. ')

    # Shorten the filename if it exceeds the allowed maximum length.
    if len(sanitized) > max_length:
        name, ext = os.path.splitext(sanitized)
        sanitized = name[:max_length-len(ext)] + ext

    return sanitized if sanitized else "unnamed"


# Configure application logging to both a file inside the export directory
# and standard output. This ensures the backup run can be monitored live
# and also reviewed later if troubleshooting is needed.
def setup_logging() -> None:
    # Logging setup.
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = os.path.join(EXPORT_DIR, f"backup_{timestamp}.log")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler(log_file, encoding='utf-8'),
            logging.StreamHandler()
        ]
    )

    print(f"📝 Log file: {log_file}")
    return timestamp


# Check available free disk space at the target path.
# This is mainly used to avoid running out of local storage while downloading
# attachments or writing backup artifacts.
def get_free_space_mb(path: Path) -> float | None:
    try:
        total, used, free = shutil.disk_usage(path)
        return free / (1024 * 1024)
    except Exception as e:
        logging.warning(f"Unable to check free disk space for {path}: {e}")
        return None


# Verify that there is at least a minimum amount of free local disk space.
# This acts as a safety check before large downloads or file writes happen,
# reducing the chance of partial or corrupted backups.
def ensure_min_free_space(path: Path, required_mb: int = 1024) -> bool:
    free_mb = get_free_space_mb(path)

    if free_mb is None:
        # In Cloud Run, treat inability to check as non-fatal unless you want strict behavior.
        return True

    if free_mb < required_mb:
        logging.error(
            f"Low disk space. Available: {free_mb:.1f} MB, required: {required_mb} MB"
        )
        return False

    logging.info(f"Available local space: {free_mb:.1f} MB")
    return True


# Perform a GET request with retry behavior for rate limiting and temporary
# server-side failures. This centralizes resilient API access so the rest
# of the backup logic can rely on a safer request helper.
def safe_get(
    url,
    params=None,
    *,
    operation: str = "clickup_api_get",
) -> requests.Response:
    """Perform a bounded, fully logged ClickUp API GET request."""

    global clickup_api_request_attempts
    global clickup_api_elapsed_seconds
    global clickup_rate_limit_events
    global clickup_rate_limit_sleep_seconds

    last_exception: RequestException | None = None
    log_url = _url_for_log(url)
    params_log = _params_for_log(params)
    operation_group = _operation_group(operation)

    for attempt in range(1, MAX_RETRIES + 1):
        started = time.monotonic()
        response_received = False

        clickup_api_request_attempts += 1
        clickup_api_attempts_by_operation[operation_group] += 1

        logging.info(
            "HTTP GET start operation=%s attempt=%d/%d url=%s params=%s "
            "connect_timeout=%.1fs read_timeout=%.1fs",
            operation,
            attempt,
            MAX_RETRIES,
            log_url,
            params_log,
            HTTP_CONNECT_TIMEOUT_SECONDS,
            HTTP_READ_TIMEOUT_SECONDS,
        )

        try:
            resp = requests.get(
                url,
                headers=HEADERS,
                params=params,
                timeout=API_TIMEOUT,
            )
            response_received = True

            elapsed = time.monotonic() - started
            clickup_api_elapsed_seconds += elapsed
            clickup_api_elapsed_by_operation[operation_group] += elapsed

            logging.info(
                "HTTP GET response operation=%s attempt=%d/%d status=%d "
                "elapsed=%.2fs url=%s",
                operation,
                attempt,
                MAX_RETRIES,
                resp.status_code,
                elapsed,
                log_url,
            )

            if resp.status_code == 404:
                return resp

            if resp.status_code in RETRY_STATUS_CODES:
                is_last_attempt = attempt >= MAX_RETRIES

                if resp.status_code == 429:
                    limit = resp.headers.get("X-RateLimit-Limit")
                    remaining = resp.headers.get("X-RateLimit-Remaining")
                    reset_ts = resp.headers.get("X-RateLimit-Reset")
                    retry_after = resp.headers.get("Retry-After")

                    reset_in_seconds = None

                    if reset_ts:
                        try:
                            reset_in_seconds = max(
                                0,
                                int(float(reset_ts)) - int(time.time()),
                            )
                            requested_sleep = reset_in_seconds + 1
                        except ValueError:
                            requested_sleep = 5
                    else:
                        try:
                            requested_sleep = int(float(retry_after or "5"))
                        except ValueError:
                            requested_sleep = 5

                    sleep_s = _bounded_retry_sleep(requested_sleep)

                    clickup_rate_limit_events += 1
                    clickup_rate_limit_events_by_operation[
                        operation_group
                    ] += 1

                    if limit:
                        clickup_rate_limit_limits_seen[str(limit)] += 1

                    logging.warning(
                        "CLICKUP_RATE_LIMIT operation=%s attempt=%d/%d "
                        "limit=%s remaining=%s reset_epoch=%s "
                        "reset_in_seconds=%s retry_after=%s "
                        "sleep_seconds=%d will_retry=%s",
                        operation,
                        attempt,
                        MAX_RETRIES,
                        limit,
                        remaining,
                        reset_ts,
                        reset_in_seconds,
                        retry_after,
                        sleep_s,
                        not is_last_attempt,
                    )

                else:
                    try:
                        requested_sleep = int(float(
                            resp.headers.get(
                                "Retry-After",
                                str(min(2 ** attempt, 60)),
                            )
                        ))
                    except ValueError:
                        requested_sleep = min(2 ** attempt, 60)

                    sleep_s = _bounded_retry_sleep(requested_sleep)

                    logging.warning(
                        "HTTP GET retry operation=%s status=%d "
                        "sleep=%ds attempt=%d/%d url=%s",
                        operation,
                        resp.status_code,
                        sleep_s,
                        attempt,
                        MAX_RETRIES,
                        log_url,
                    )

                if is_last_attempt:
                    resp.raise_for_status()

                if resp.status_code == 429:
                    clickup_rate_limit_sleep_seconds += sleep_s
                    clickup_rate_limit_sleep_by_operation[
                        operation_group
                    ] += sleep_s

                resp.close()
                time.sleep(sleep_s)
                continue

            resp.raise_for_status()
            return resp

        except RequestException as exc:
            last_exception = exc

            # If requests.get() failed before returning a response, its elapsed
            # time has not yet been recorded.
            if not response_received:
                elapsed = time.monotonic() - started
                clickup_api_elapsed_seconds += elapsed
                clickup_api_elapsed_by_operation[operation_group] += elapsed
            else:
                elapsed = time.monotonic() - started

            response_status = (
                exc.response.status_code
                if exc.response is not None
                else None
            )

            logging.warning(
                "HTTP GET exception operation=%s attempt=%d/%d status=%s "
                "elapsed=%.2fs url=%s error=%s",
                operation,
                attempt,
                MAX_RETRIES,
                response_status,
                elapsed,
                log_url,
                exc,
            )

            if (
                response_status is not None
                and response_status not in RETRY_STATUS_CODES
            ):
                raise

            if attempt < MAX_RETRIES:
                sleep_s = _bounded_retry_sleep(min(2 ** attempt, 30))

                logging.info(
                    "HTTP GET retrying operation=%s sleep=%ds url=%s",
                    operation,
                    sleep_s,
                    log_url,
                )

                time.sleep(sleep_s)

    message = (
        f"HTTP GET failed operation={operation} url={log_url} "
        f"after {MAX_RETRIES} attempts"
    )
    logging.error(message)

    if last_exception is not None:
        raise last_exception

    raise RuntimeError(message)

# Retrieve all ClickUp spaces across all teams accessible to the API token.
# This is the entry point for discovering what content needs to be backed up
# during the run.
def get_spaces() -> list:
    # Get all spaces with detailed info.
    try:
        print("🔍 Získávám seznam všech teamů a spaces...")
        r = safe_get(
            "https://api.clickup.com/api/v2/team",
            operation="list_teams",
        )
        teams = r.json().get("teams", [])
        spaces = []

        print(f"📋 Nalezeno {len(teams)} teamů:")

        for team in teams:
            try:
                team_name = team.get('name', 'Unknown Team')
                team_id = team['id']
                print(f"  🏢 Team: {team_name} (ID: {team_id})")

                r2 = safe_get(
                    f"https://api.clickup.com/api/v2/team/{team_id}/space",
                    operation=f"list_spaces team_id={team_id}",
                )
                team_spaces = r2.json().get("spaces", [])

                print(f"    📂 Spaces v tomto teamu ({len(team_spaces)}):")
                for space in team_spaces:
                    space_name = space.get('name', 'Unknown Space')
                    space_id = space.get('id', 'Unknown ID')
                    print(f"      - {space_name} (ID: {space_id})")

                spaces.extend(team_spaces)

            except Exception as e:
                logging.error(f"Error fetching spaces for team {team['id']}: {e}")
                error_log.append({"get_team_spaces": f"{team['id']}: {str(e)}"})

        print(f"\n✅ Celkem nalezeno {len(spaces)} spaces k zálohování")
        return spaces
    except Exception as e:
        logging.error(f"Critical error při načítání spaces: {e}")
        error_log.append({"get_spaces": str(e)})
        return []


# Deduplicate a list of dictionaries by their "id" field.
# This is useful because archived and non-archived API calls may return
# overlapping items that should only be processed once.
def _dedupe_by_id(items):
    d = {}
    for it in items or []:
        iid = it.get("id")
        if iid:
            d[iid] = it
    return list(d.values())


# Retrieve all folders from a space, including archived and non-archived ones.
# This ensures the backup captures both active and archived folder content.
def get_folders(space_id) -> list:
    out = []
    for archived in ("false", "true"):
        r = safe_get(
            f"https://api.clickup.com/api/v2/space/{space_id}/folder",
            params={"archived": archived},
            operation=f"list_folders space_id={space_id} archived={archived}",
        )
        if r.status_code == 404:
            continue
        out.extend(r.json().get("folders", []))
    return _dedupe_by_id(out)


# Retrieve all lists inside a given folder, including archived and active lists.
# This supports complete folder-level traversal of ClickUp data.
def get_lists_from_folder(folder_id) -> list:
    out = []
    for archived in ("false", "true"):
        r = safe_get(
            f"https://api.clickup.com/api/v2/folder/{folder_id}/list",
            params={"archived": archived},
            operation=f"list_folder_lists folder_id={folder_id} archived={archived}",
        )
        if r.status_code == 404:
            continue
        out.extend(r.json().get("lists", []))
    return _dedupe_by_id(out)


# Retrieve all root-level lists that belong directly to a space rather than
# to a folder. This is necessary because ClickUp spaces can contain lists
# both inside folders and directly at the root.
def get_lists_from_space(space_id) -> list:
    out = []
    for archived in ("false", "true"):
        r = safe_get(
            f"https://api.clickup.com/api/v2/space/{space_id}/list",
            params={"archived": archived},
            operation=f"list_root_lists space_id={space_id} archived={archived}",
        )
        if r.status_code == 404:
            continue
        out.extend(r.json().get("lists", []))
    return _dedupe_by_id(out)


# Fetch full metadata for a single list.
# This supplements the basic list discovery payload with richer information
# needed for a more complete backup export.
def get_list_details(list_id) -> object:
    try:
        r = safe_get(
            f"https://api.clickup.com/api/v2/list/{list_id}",
            operation=f"get_list_details list_id={list_id}",
        )
        if r.status_code == 404:
            return None
        return r.json()
    except Exception as e:
        logging.warning(f"Error fetching list details for {list_id}: {e}")
        error_log.append({"get_list_details": f"{list_id}: {e}"})
        return None


# Retrieve all tasks from a list with pagination and include both archived
# and non-archived tasks. The results are deduplicated by task ID so tasks
# are not processed twice.
def get_tasks(list_id) -> list:
    # Get all tasks from a list with pagination protection.
    tasks_by_id = {}

    # Progress bar.
    with tqdm(desc="Loading tasks", unit="tasks", leave=False) as pbar:
        for archived in ("false", "true"):
            page = 0
            seen_page_signatures: set[tuple[str, ...]] = set()

            while True:
                if page >= MAX_PAGINATION_PAGES:
                    raise RuntimeError(
                        f"Task pagination exceeded {MAX_PAGINATION_PAGES} pages "
                        f"for list_id={list_id}, archived={archived}"
                    )

                params = {
                    "page": page,
                    "subtasks": "true",
                    "include_closed": "true",
                    "include_timl": "true",
                    "archived": archived,
                }
                logging.info(
                    "Task page start list_id=%s archived=%s page=%d",
                    list_id,
                    archived,
                    page,
                )
                r = safe_get(
                    f"https://api.clickup.com/api/v2/list/{list_id}/task",
                    params=params,
                    operation=(
                        f"list_tasks list_id={list_id} archived={archived} page={page}"
                    ),
                )
                if r.status_code == 404:
                    logging.info(
                        "Task pagination finished list_id=%s archived=%s page=%d reason=404",
                        list_id,
                        archived,
                        page,
                    )
                    break

                batch = r.json().get("tasks", [])
                if not batch:
                    logging.info(
                        "Task pagination finished list_id=%s archived=%s page=%d reason=empty",
                        list_id,
                        archived,
                        page,
                    )
                    break

                page_signature = tuple(str(t.get("id", "")) for t in batch)
                if not any(page_signature):
                    raise RuntimeError(
                        f"Task page contained no usable task IDs for "
                        f"list_id={list_id}, archived={archived}, page={page}"
                    )
                if page_signature in seen_page_signatures:
                    raise RuntimeError(
                        f"Repeated task page detected for list_id={list_id}, "
                        f"archived={archived}, page={page}, "
                        f"first_task_id={page_signature[0]}, "
                        f"last_task_id={page_signature[-1]}"
                    )
                seen_page_signatures.add(page_signature)

                new_tasks = 0
                for t in batch:
                    tid = t.get("id")
                    if tid:
                        if tid not in tasks_by_id:
                            new_tasks += 1
                        tasks_by_id[tid] = t

                pbar.update(new_tasks)
                logging.info(
                    "Task page complete list_id=%s archived=%s page=%d "
                    "batch_count=%d new_unique_tasks=%d total_unique_tasks=%d",
                    list_id,
                    archived,
                    page,
                    len(batch),
                    new_tasks,
                    len(tasks_by_id),
                )

                if len(batch) < 100:
                    logging.info(
                        "Task pagination finished list_id=%s archived=%s page=%d "
                        "reason=partial_page batch_count=%d",
                        list_id,
                        archived,
                        page,
                        len(batch),
                    )
                    break
            
                page += 1

    return list(tasks_by_id.values())


# Retrieve all comments for a task, following ClickUp pagination through
# start_id and start timestamp values. This captures discussion history
# that belongs to the task backup.
def get_comments(task_id) -> list:
    all_comments = []
    params = None
    page = 0
    seen_request_cursors: set[tuple[str, str] | None] = set()
    seen_page_signatures: set[tuple[str, ...]] = set()

    while True:
        if page >= MAX_PAGINATION_PAGES:
            raise RuntimeError(
                f"Comment pagination exceeded {MAX_PAGINATION_PAGES} pages "
                f"for task_id={task_id}"
            )

        request_cursor = None
        if params is not None:
            request_cursor = (
                str(params.get("start_id", "")),
                str(params.get("start", "")),
            )
        if request_cursor in seen_request_cursors:
            raise RuntimeError(
                f"Repeated comment cursor detected for task_id={task_id}, "
                f"page={page}, cursor={request_cursor}"
            )
        seen_request_cursors.add(request_cursor)

        logging.info(
            "Comment page start task_id=%s page=%d cursor=%s",
            task_id,
            page,
            request_cursor,
        )
        r = safe_get(
            f"https://api.clickup.com/api/v2/task/{task_id}/comment",
            params=params,
            operation=f"list_comments task_id={task_id} page={page}",
        )
        if r.status_code == 404:
            logging.info(
                "Comment pagination finished task_id=%s page=%d reason=404",
                task_id,
                page,
            )
            break

        batch = r.json().get("comments", [])
        if not batch:
            logging.info(
                "Comment pagination finished task_id=%s page=%d reason=empty",
                task_id,
                page,
            )
            break

        page_signature = tuple(str(comment.get("id", "")) for comment in batch)
        if not any(page_signature):
            raise RuntimeError(
                f"Comment page contained no usable comment IDs for "
                f"task_id={task_id}, page={page}"
            )
        if page_signature in seen_page_signatures:
            raise RuntimeError(
                f"Repeated comment page detected for task_id={task_id}, "
                f"page={page}, first_comment_id={page_signature[0] if page_signature else ''}, "
                f"last_comment_id={page_signature[-1] if page_signature else ''}"
            )
        seen_page_signatures.add(page_signature)

        all_comments.extend(batch)
        logging.info(
            "Comment page complete task_id=%s page=%d "
            "batch_count=%d total_comments=%d",
            task_id,
            page,
            len(batch),
            len(all_comments),
        )

        if len(batch) < 25:
            logging.info(
                "Comment pagination finished task_id=%s page=%d "
                "reason=partial_page batch_count=%d",
                task_id,
                page,
                len(batch),
            )
            break

        last = batch[-1]
        last_id = last.get("id")
        last_date = last.get("date")
        if not last_id or not last_date:
            break

        params = {"start_id": last_id, "start": last_date}
        page += 1

    return all_comments


# Fetch full metadata for a single task.
# This is used to enrich task data beyond the lighter list endpoint response,
# ensuring the backup contains detailed task content and relationships.
def get_task_details(task_id) -> object:
    try:
        r = safe_get(
            f"https://api.clickup.com/api/v2/task/{task_id}",
            operation=f"get_task_details task_id={task_id}",
        )
        if r.status_code == 404:
            return None
        return r.json()
    except Exception as e:
        logging.warning(f"Error fetching task details for {task_id}: {e}")
        error_log.append({"get_task_details": f"{task_id}: {e}"})
        return None


# Retrieve attachment metadata for a task.
# This is a lightweight helper used when only the attachment information
# is needed without processing the full task object elsewhere.
def get_attachments(task_id) -> list:
    try:
        r = safe_get(
            f"https://api.clickup.com/api/v2/task/{task_id}",
            operation=f"get_attachments task_id={task_id}",
        )
        if r.status_code == 404:
            return []
        task_data = r.json()
        return task_data.get("attachments", [])
    except Exception as e:
        logging.warning(f"Error fetching attachments metadata for task {task_id}: {e}")
        error_log.append({"get_attachments": f"{task_id}: {e}"})
        return []


# Determine how long the code should wait before retrying a failed request
# for an attachment. It prefers server-provided retry hints and falls back
# to exponential backoff if no explicit guidance exists.
def _retry_sleep_seconds(resp, attempt: int) -> int:
    # Compute how long to sleep on retry-worthy responses.

    # Prefer server guidance.
    ra = resp.headers.get("Retry-After")
    if ra:
        try:
            return _bounded_retry_sleep(float(ra))
        except ValueError:
            pass

    # ClickUp rate limit reset header (when present).
    reset_ts = resp.headers.get("X-RateLimit-Reset")
    if reset_ts:
        try:
            return _bounded_retry_sleep(int(reset_ts) - int(time.time()) + 1)
        except ValueError:
            pass

    # Fallback: exponential backoff (capped).
    return _bounded_retry_sleep(min(2 ** min(attempt, 6), 60))


# Download a single attachment file to disk with retry support, temporary
# file handling, disk-space checks, and progress reporting. This function
# is designed to make file downloads safer and less likely to leave corrupt
# partial files behind.
def _attachment_failure_ratio() -> float:
    if total_attachments_found <= 0:
        return 0.0
    return total_attachments_failed / total_attachments_found


def _actionable_attachment_failures() -> int:
    # Stale ClickUp references are common: task metadata may still contain URLs
    # for deleted/expired files. Keep those visible in the manifest, but do not
    # let them dominate the failure ratio unless explicitly requested.
    actionable = (
        total_attachment_auth_failures
        + total_attachment_http_failures
        + total_attachment_html_responses
        + total_attachment_redirect_failures
        + total_attachment_size_mismatches
        + total_attachment_network_failures
    )
    if ATTACHMENT_NOT_FOUND_CRITICAL:
        actionable += total_attachment_not_found
    return actionable


def _actionable_attachment_failure_ratio() -> float:
    if total_attachments_found <= 0:
        return 0.0
    return _actionable_attachment_failures() / total_attachments_found


def _record_attachment_failure(
    kind: str,
    url: str,
    *,
    status: int | None = None,
    message: str = "",
) -> None:
    """Increment attachment failure counters without flooding log_errors.json."""
    global total_attachments_failed
    global total_attachment_auth_failures
    global total_attachment_not_found
    global total_attachment_http_failures
    global total_attachment_html_responses
    global total_attachment_redirect_failures
    global total_attachment_size_mismatches
    global total_attachment_network_failures

    total_attachments_failed += 1

    if kind == "auth":
        total_attachment_auth_failures += 1
    elif kind == "not_found":
        total_attachment_not_found += 1
    elif kind == "html":
        total_attachment_html_responses += 1
    elif kind == "redirect":
        total_attachment_redirect_failures += 1
    elif kind == "size_mismatch":
        total_attachment_size_mismatches += 1
    elif kind == "network":
        total_attachment_network_failures += 1
    else:
        total_attachment_http_failures += 1

    status_part = f" HTTP {status}" if status is not None else ""
    message_part = f" - {message}" if message else ""
    logging.warning(
        "Attachment download failed [%s]%s: %s%s",
        kind,
        status_part,
        _url_for_log(url),
        message_part,
    )


def _is_clickup_attachment_url(url: str) -> bool:
    return urlparse(url).netloc.endswith("clickup-attachments.com")


def _is_non_file_response(content_type: str) -> bool:
    content_type = (content_type or "").lower()
    return "text/html" in content_type or "text/plain" in content_type


def _is_text_like_attachment_allowed(expected_mimetype, extension) -> bool:
    expected_mimetype = (expected_mimetype or "").lower()
    extension = (extension or "").lower().lstrip(".")

    allowed_mimetypes = {
        "text/plain",
        "text/html",
        "text/csv",
        "application/json",
        "application/xml",
        "text/xml",
        "image/svg+xml",
    }

    allowed_extensions = {
        "txt",
        "html",
        "htm",
        "csv",
        "md",
        "json",
        "xml",
        "svg",
        "log",
    }

    return (
        expected_mimetype in allowed_mimetypes
        or extension in allowed_extensions
    )

# Download a single attachment file to disk with retry support, temporary
# file handling, content validation, and progress reporting. Attachment CDN
# downloads deliberately do not include the ClickUp API Authorization header.
def download_attachment(
    url,
    dest_path,
    desc="Downloading",
    expected_size=None,
    expected_mimetype=None,
    extension=None,
):
    # Returns a tuple containing success state and downloaded size in MB.
    global total_attachments_downloaded, total_size_mb

    url = (url or "").strip()
    if not url:
        _record_attachment_failure("missing_url", "", message="attachment metadata has no URL")
        return False, 0.0

    os.makedirs(os.path.dirname(dest_path), exist_ok=True)

    tmp_path = dest_path + ".part"
    last_exception = None
    log_url = _url_for_log(url)

    for attempt in range(1, MAX_RETRIES + 1):
        r = None
        started = time.monotonic()
        logging.info(
            "Attachment download start attempt=%d/%d url=%s dest=%s "
            "expected_size=%s connect_timeout=%.1fs read_timeout=%.1fs",
            attempt,
            MAX_RETRIES,
            log_url,
            dest_path,
            expected_size,
            HTTP_CONNECT_TIMEOUT_SECONDS,
            ATTACHMENT_READ_TIMEOUT_SECONDS,
        )

        try:
            # Do not send HEADERS here. HEADERS contains ClickUp API auth and
            # currently causes 401 responses from p.clickup-attachments.com.
            r = requests.get(
                url,
                headers=ATTACHMENT_DOWNLOAD_HEADERS,
                stream=True,
                timeout=ATTACHMENT_TIMEOUT,
                allow_redirects=True,
            )
            status = r.status_code
            logging.info(
                "Attachment response attempt=%d/%d status=%d elapsed=%.2fs "
                "url=%s final_url=%s",
                attempt,
                MAX_RETRIES,
                status,
                time.monotonic() - started,
                log_url,
                _url_for_log(r.url),
            )

            # Handle retryable HTTP statuses.
            if status in RETRY_STATUS_CODES:
                if attempt >= MAX_RETRIES:
                    last_exception = RequestException(
                        f"Attachment HTTP {status} after {MAX_RETRIES} attempts"
                    )
                    break

                sleep_s = _retry_sleep_seconds(r, attempt)
                if status == 429:
                    logging.warning(f"Attachment rate-limited, sleeping {sleep_s}s ({attempt}/{MAX_RETRIES})")
                else:
                    logging.warning(f"Attachment server error {status}, sleeping {sleep_s}s ({attempt}/{MAX_RETRIES})")
                r.close()
                time.sleep(sleep_s)
                continue

            # Non-retryable cases.
            if status in (401, 403):
                _record_attachment_failure("auth", url, status=status)
                r.close()
                return False, 0.0

            if status in (404, 410):
                _record_attachment_failure("not_found", url, status=status)
                r.close()
                return False, 0.0

            if status >= 400:
                _record_attachment_failure("http", url, status=status)
                r.close()
                return False, 0.0

            r.raise_for_status()

            final_host = urlparse(r.url).netloc
            if _is_clickup_attachment_url(url) and not final_host.endswith("clickup-attachments.com"):
                _record_attachment_failure(
                    "redirect",
                    url,
                    status=status,
                    message=f"redirected to {_url_for_log(r.url)}",
                )
                r.close()
                return False, 0.0

            content_type = r.headers.get("content-type", "")
            if _is_non_file_response(content_type) and not _is_text_like_attachment_allowed(
                expected_mimetype,
                extension,
            ):
                _record_attachment_failure(
                    "html",
                    url,
                    status=status,
                    message=(
                        f"content-type={content_type}; "
                        f"final_url={_url_for_log(r.url)}"
                    ),
                )
                r.close()
                return False, 0.0

            total_size = int(r.headers.get("content-length", 0))

            # Stream to a temporary file first.
            with open(tmp_path, "wb") as f, tqdm(
                desc=desc,
                total=total_size if total_size > 0 else None,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                leave=False
            ) as pbar:
                for chunk in r.iter_content(chunk_size=1024 * 256):
                    if not chunk:
                        continue
                    f.write(chunk)
                    pbar.update(len(chunk))

            r.close()

            # Atomically move the finished file into place.
            os.replace(tmp_path, dest_path)

            actual_size = os.path.getsize(dest_path)
            if expected_size is not None:
                try:
                    expected_size_int = int(expected_size)
                except (TypeError, ValueError):
                    expected_size_int = 0

                if expected_size_int > 0 and actual_size != expected_size_int:
                    try:
                        os.remove(dest_path)
                    except Exception:
                        pass
                    _record_attachment_failure(
                        "size_mismatch",
                        url,
                        status=status,
                        message=f"expected {expected_size_int} bytes, got {actual_size} bytes",
                    )
                    return False, 0.0

            size_mb = actual_size / (1024 * 1024)
            total_size_mb += size_mb
            total_attachments_downloaded += 1

            logging.info(
                "Attachment download complete attempt=%d/%d elapsed=%.2fs "
                "size_mb=%.2f dest=%s",
                attempt,
                MAX_RETRIES,
                time.monotonic() - started,
                size_mb,
                dest_path,
            )
            return True, size_mb

        except RequestException as e:
            last_exception = e
            logging.warning(
                "Attachment network exception attempt=%d/%d elapsed=%.2fs "
                "url=%s error=%s",
                attempt,
                MAX_RETRIES,
                time.monotonic() - started,
                log_url,
                e,
            )

            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass

            if attempt < MAX_RETRIES:
                time.sleep(_bounded_retry_sleep(min(2 ** min(attempt, 6), 60)))
                continue

        except Exception as e:
            last_exception = e
            logging.error(
                "Attachment exception attempt=%d/%d elapsed=%.2fs "
                "url=%s dest=%s error=%s",
                attempt,
                MAX_RETRIES,
                time.monotonic() - started,
                log_url,
                dest_path,
                e,
            )

            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass

            if attempt < MAX_RETRIES:
                time.sleep(_bounded_retry_sleep(min(2 ** min(attempt, 6), 60)))
                continue

        finally:
            if r is not None:
                r.close()

    _record_attachment_failure(
        "network",
        url,
        message=f"failed after {MAX_RETRIES} attempts: {last_exception}",
    )
    return False, 0.0


# Safely write JSON data to disk using a temporary backup file and atomic rename.
# This reduces the chance of leaving a half-written JSON file if the process
# fails during the write operation.
def safe_file_write(file_path, data) -> bool:
    # Write JSON file.
    backup_path = f"{file_path}.backup"
    started = time.monotonic()
    logging.info("File write start path=%s", file_path)
    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with open(backup_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(backup_path, file_path)
        logging.info(
            "File write complete path=%s elapsed=%.2fs size_bytes=%d",
            file_path,
            time.monotonic() - started,
            os.path.getsize(file_path),
        )
        return True
    except Exception as e:
        logging.error(f"Error writing to {file_path}: {e}")
        if os.path.exists(backup_path):
            try:
                os.remove(backup_path)
            except:
                pass
        return False


# Process a single ClickUp list by fetching its metadata, tasks, comments,
# and attachments, then building the backup structure for that list.
# This function performs the main per-list export work.
def process_list(lst, space_dir) -> dict:
    global total_tasks_processed, total_attachments_found

    list_id = lst.get("id")
    list_name = sanitize_filename(lst.get("name", "Unknown"))

    logging.info(f"    » Processing list '{list_name}' (ID: {list_id})")

    list_details = get_list_details(list_id)

    tasks = get_tasks(list_id)
    logging.info(f"      Found {len(tasks)} tasks")

    list_data = {
        "name": list_name,
        "id": list_id,
        "tasks": [],
        "processed_at": datetime.now().isoformat(),
        "task_count": len(tasks),
        "metadata": {
            "content": list_details.get("content") if list_details else None,
            "order_index": list_details.get("orderindex") if list_details else None,
            "status": list_details.get("status") if list_details else None,
            "priority": list_details.get("priority") if list_details else None,
            "assignee": list_details.get("assignee") if list_details else None,
            "due_date": list_details.get("due_date") if list_details else None,
            "start_date": list_details.get("start_date") if list_details else None,
            "folder": list_details.get("folder") if list_details else None,
            "space": list_details.get("space") if list_details else None,
            "archived": list_details.get("archived") if list_details else None,
            "override_statuses": list_details.get("override_statuses") if list_details else None,
            "statuses": list_details.get("statuses") if list_details else [],
        }
    }
    total_attachments_size = 0

    with tqdm(tasks, desc=f"Processing {list_name[:30]}", unit="tasks", leave=False) as pbar:
        for task_index, task in enumerate(pbar, 1):
            tid = "unknown"
            try:
                tid = task.get("id")
                task_name = task.get("name", "Unnamed Task")
                pbar.set_postfix_str(f"Current: {task_name[:20]}...")

                logging.info(
                    "Task processing start list_id=%s task=%d/%d task_id=%s name=%r",
                    list_id,
                    task_index,
                    len(tasks),
                    tid,
                    task_name,
                )

                total_tasks_processed += 1

                task_full = get_task_details(tid)
                if not task_full:
                    task_full = task

                comments = get_comments(tid)

                attachments_meta = task_full.get("attachments", [])
                att_data = []
                logging.info(
                    "Task content fetched task_id=%s comments=%d attachments=%d",
                    tid,
                    len(comments),
                    len(attachments_meta),
                )

                if attachments_meta:
                    att_dir = os.path.join(space_dir, "attachments", str(tid))
                    for att in attachments_meta:
                        total_attachments_found += 1
                        url = (
                            att.get("url")
                            or att.get("url_w_host")
                            or att.get("thumbnail_large")
                        )
                        if not url:
                            _record_attachment_failure(
                                "missing_url",
                                "",
                                message=f"task_id={tid}; attachment_id={att.get('id', 'unknown')}",
                            )
                            continue

                        att_id = att.get("id", "unknown")
                        original_name = att.get("title") or str(att_id)

                        fname = f"{att_id}__{sanitize_filename(original_name)}"
                        dest = os.path.join(att_dir, fname)

                        if os.path.exists(dest):
                            name, ext = os.path.splitext(fname)
                            fname = f"{name}_{int(time.time())}{ext}"
                            dest = os.path.join(att_dir, fname)

                        logging.info(
                            "Attachment processing start task_id=%s attachment_id=%s "
                            "name=%r expected_size=%s",
                            tid,
                            att_id,
                            original_name,
                            att.get("size"),
                        )

                        success, size_mb = download_attachment(
                            url,
                            dest,
                            f"DL: {fname[:15]}",
                            expected_size=att.get("size"),
                            expected_mimetype=att.get("mimetype"),
                            extension=att.get("extension"),
                        )
                        rel_path = os.path.relpath(dest, space_dir)
                        att_data.append({
                            "id": att.get("id"),
                            "title": att.get("title"),
                            "url": att.get("url"),
                            "local_file": rel_path if success else None,
                            "size": att.get("size"),
                            "extension": att.get("extension"),
                            "date": att.get("date"),
                            "user": att.get("user"),
                            "downloaded": success
                        })

                        if success:
                            total_attachments_size += size_mb

                        logging.info(
                            "Attachment processing complete task_id=%s attachment_id=%s "
                            "downloaded=%s size_mb=%.2f",
                            tid,
                            att_id,
                            success,
                            size_mb,
                        )

                task_backup = {
                    "id": tid,
                    "name": task_name,
                    "text_content": task_full.get("text_content"),
                    "description": task_full.get("description"),
                    "status": task_full.get("status"),
                    "orderindex": task_full.get("orderindex"),
                    "date_created": task_full.get("date_created"),
                    "date_updated": task_full.get("date_updated"),
                    "date_closed": task_full.get("date_closed"),
                    "date_done": task_full.get("date_done"),
                    "archived": task_full.get("archived"),
                    "creator": task_full.get("creator"),
                    "assignees": task_full.get("assignees", []),
                    "watchers": task_full.get("watchers", []),
                    "checklists": task_full.get("checklists", []),
                    "tags": task_full.get("tags", []),
                    "parent": task_full.get("parent"),
                    "priority": task_full.get("priority"),
                    "due_date": task_full.get("due_date"),
                    "start_date": task_full.get("start_date"),
                    "points": task_full.get("points"),
                    "time_estimate": task_full.get("time_estimate"),
                    "time_spent": task_full.get("time_spent"),
                    "custom_fields": task_full.get("custom_fields", []),
                    "dependencies": task_full.get("dependencies", []),
                    "linked_tasks": task_full.get("linked_tasks", []),
                    "team_id": task_full.get("team_id"),
                    "url": task_full.get("url"),
                    "sharing": task_full.get("sharing"),
                    "permission_level": task_full.get("permission_level"),
                    "list": task_full.get("list"),
                    "project": task_full.get("project"),
                    "folder": task_full.get("folder"),
                    "space": task_full.get("space"),
                    "comments": comments,
                    "attachments": att_data
                }

                list_data["tasks"].append(task_backup)
                logging.info(
                    "Task processing complete list_id=%s task=%d/%d task_id=%s",
                    list_id,
                    task_index,
                    len(tasks),
                    tid,
                )

            except Exception as ex:
                logging.error(f"Error processing task {tid}: {ex}")
                error_log.append({
                    "severity": "critical",
                    "scope": "task",
                    "where": "process_task",
                    "task_id": tid,
                    "error": str(ex),
                    "trace": traceback.format_exc(),
                })

    logging.info(f"      ✅ List '{list_name}' completed: {len(tasks)} tasks, {total_attachments_size:.2f} MB attachments")
    return list_data


# Fetch full metadata for a single space.
# This is used to enrich the exported space structure with additional settings
# and configuration information.
def get_space_details(space_id) -> object | None:
    try:
        r = safe_get(
            f"https://api.clickup.com/api/v2/space/{space_id}",
            operation=f"get_space_details space_id={space_id}",
        )
        if r.status_code == 404:
            return None
        return r.json()
    except Exception as e:
        logging.warning(f"Error fetching space details for {space_id}: {e}")
        error_log.append({"get_space_details": f"{space_id}: {e}"})
        return None


# Fetch full metadata for a single folder.
# This supplements folder discovery with detailed properties needed in the backup.
def get_folder_details(folder_id) -> object | None:
    try:
        r = safe_get(
            f"https://api.clickup.com/api/v2/folder/{folder_id}",
            operation=f"get_folder_details folder_id={folder_id}",
        )
        if r.status_code == 404:
            return None
        return r.json()
    except Exception as e:
        logging.warning(f"Error fetching folder details for {folder_id}: {e}")
        error_log.append({"get_folder_details": f"{folder_id}: {e}"})
        return None


# Back up a single space by exporting its folders, lists, tasks, comments,
# attachments, and metadata into a dedicated directory and JSON file.
# This is the main unit of work for each ClickUp space.
def backup_space(space) -> None:
    # Main function for backing up spaces.
    space_id = space.get("id")
    space_name = sanitize_filename(space.get("name", "Unknown_Space"))

    if TARGET_SPACE_ID and str(space_id) != TARGET_SPACE_ID:
        return
    if TARGET_SPACE_NAME and space_name != TARGET_SPACE_NAME:
        return

    print(f"\n🚀 Starting backup of space: {space_name} (ID: {space_id})")
    logging.info(f"🚀 Starting backup of space: {space_name} (ID: {space_id})")

    space_details = get_space_details(space_id)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    space_dir = os.path.join(EXPORT_DIR, f"{space_name}_{space_id}_{timestamp}")
    os.makedirs(space_dir, exist_ok=True)

    space_data = {
        "name": space_name,
        "id": space_id,
        "folders": [],
        "lists": [],
        "backup_timestamp": timestamp,
        "backup_date": datetime.now().isoformat(),
        "metadata": {
            "private": space_details.get("private") if space_details else None,
            "statuses": space_details.get("statuses") if space_details else [],
            "multiple_assignees": space_details.get("multiple_assignees") if space_details else None,
            "features": space_details.get("features") if space_details else {},
            "archived": space_details.get("archived") if space_details else None,
        },
        "backup_stats": {
            "total_folders": 0,
            "total_lists": 0,
            "total_tasks": 0,
            "total_attachments": 0
        }
    }

    folders = get_folders(space_id)
    print(f"  📂 Found {len(folders)} folders")
    logging.info(f"  Found {len(folders)} folders")

    for folder in tqdm(folders, desc="Processing folders", leave=False):
        folder_name = folder.get("name", "Unknown_Folder")
        folder_id = folder.get("id")
        print(f"  📂 Processing folder: {folder_name}")
        logging.info(f"  📂 Processing folder: {folder_name}")

        folder_details = get_folder_details(folder_id)

        folder_data = {
            "name": folder_name,
            "id": folder_id,
            "lists": [],
            "metadata": {
                "orderindex": folder_details.get("orderindex") if folder_details else None,
                "override_statuses": folder_details.get("override_statuses") if folder_details else None,
                "hidden": folder_details.get("hidden") if folder_details else None,
                "space": folder_details.get("space") if folder_details else None,
                "task_count": folder_details.get("task_count") if folder_details else None,
                "archived": folder_details.get("archived") if folder_details else None,
                "statuses": folder_details.get("statuses") if folder_details else [],
            }
        }

        folder_lists = get_lists_from_folder(folder_id)
        for lst in folder_lists:
            list_data = process_list(lst, space_dir)
            folder_data["lists"].append(list_data)
            space_data["backup_stats"]["total_tasks"] += list_data["task_count"]

        space_data["folders"].append(folder_data)
        space_data["backup_stats"]["total_folders"] += 1
        space_data["backup_stats"]["total_lists"] += len(folder_lists)

    root_lists = get_lists_from_space(space_id)
    print(f"  📋 Found {len(root_lists)} root lists")
    logging.info(f"  Found {len(root_lists)} root lists")

    for lst in tqdm(root_lists, desc="Processing root lists", leave=False):
        list_data = process_list(lst, space_dir)
        space_data["lists"].append(list_data)
        space_data["backup_stats"]["total_tasks"] += list_data["task_count"]

    space_data["backup_stats"]["total_lists"] += len(root_lists)
    space_data["backup_stats"]["total_attachments"] = total_attachments_downloaded

    json_path = os.path.join(space_dir, f"backup_{space_name}_{space_id}_{timestamp}.json")
    if safe_file_write(json_path, space_data):
        success_log.append(f"Backup completed for space: {space_name}")
        print(f"✅ Space '{space_name}' backup completed successfully")
        logging.info(f"✅ Space '{space_name}' backup completed successfully")
    else:
        error_log.append({
            "severity": "critical",
            "scope": "space",
            "space_name": space_name,
            "space_id": space_id,
            "where": "write_space_backup",
            "error": f"Failed to write main backup file for space: {space_name}",
        })
        print(f"❌ Failed to write main backup file for space: {space_name}")
        logging.error(f"❌ Failed to write main backup file for space: {space_name}")


# Generate a backup summary containing totals, success entries, and errors,
# then write it to disk. This gives a compact overview of the whole run.
def generate_summary_report() -> dict:
    summary = {
        "backup_summary": {
            "timestamp": datetime.now().isoformat(),
            "total_spaces_processed": len(success_log),
            "total_tasks_processed": total_tasks_processed,
            "total_attachments_found": total_attachments_found,
            "total_attachments_downloaded": total_attachments_downloaded,
            "total_attachments_failed": total_attachments_failed,
            "attachment_failure_ratio": round(_attachment_failure_ratio(), 4),
            "actionable_attachment_failures": _actionable_attachment_failures(),
            "actionable_attachment_failure_ratio": round(_actionable_attachment_failure_ratio(), 4),
            "attachment_auth_failures": total_attachment_auth_failures,
            "attachment_not_found": total_attachment_not_found,
            "attachment_http_failures": total_attachment_http_failures,
            "attachment_html_responses": total_attachment_html_responses,
            "attachment_redirect_failures": total_attachment_redirect_failures,
            "attachment_size_mismatches": total_attachment_size_mismatches,
            "attachment_network_failures": total_attachment_network_failures,
            "total_size_mb": round(total_size_mb, 2),
            "total_errors": len(error_log)
        },
        "success_log": success_log,
        "error_log": error_log
    }

    summary_path = os.path.join(EXPORT_DIR, "backup_summary.json")
    safe_file_write(summary_path, summary)
    return summary


# Write plain text atomically by using a temporary file and then replacing
# the target. This helps prevent half-written files if the process crashes.
def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> None:
    started = time.monotonic()
    logging.info("Atomic text write start path=%s", path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", delete=False, dir=str(path.parent), encoding=encoding) as tf:
        tf.write(text)
        tmp_name = tf.name
    os.replace(tmp_name, path)  # Atomic rename on the same filesystem.
    logging.info(
        "Atomic text write complete path=%s elapsed=%.2fs size_bytes=%d",
        path,
        time.monotonic() - started,
        path.stat().st_size,
    )


# Serialize data as JSON and write it atomically.
# This is used for important backup artifacts such as manifests and logs,
# where partial writes would make recovery or validation harder.
def atomic_write_json(path: Path, data: Any, encoding: str = "utf-8") -> None:
    text = json.dumps(data, indent=2, ensure_ascii=False)
    atomic_write_text(path, text, encoding=encoding)


# Represent a validation problem found in the exported backup directory.
# The severity field distinguishes critical issues from noncritical ones
# so final run status can be decided more accurately.
@dataclass
class ValidationIssue:
    severity: str       # "critical" or "noncritical"
    where: str          # e.g. "validate"
    file: str
    error: str


# Check whether a file exists, is a regular file, can be opened, and is not empty.
# This is a generic integrity helper reused by the validation layer.
def _is_readable_file(p: Path) -> Tuple[bool, str]:
    if not p.exists():
        return False, "missing"
    if not p.is_file():
        return False, "not a file"
    try:
        # Basic permission check; still try open because ACLs can lie.
        if not os.access(p, os.R_OK):
            return False, "not readable (os.access)"
        with p.open("rb") as f:
            chunk = f.read(64)
        if len(chunk) == 0:
            return False, "empty file"
        return True, ""
    except Exception as e:
        return False, f"open/read failed: {e}"


# Validate that a JSON file is present and structurally valid.
# Smaller files are fully parsed, while very large files get a cheaper
# structural check to avoid excessive memory usage.
def _validate_json_file(p: Path, max_parse_bytes: int = 50_000_000) -> Tuple[bool, str]:
    # Returns a tuple containing validation state and an error message.
    # If the file is huge, do a cheap structural check to avoid loading
    # a multi-GB JSON file into memory.
    ok, err = _is_readable_file(p)
    if not ok:
        return False, err

    try:
        size = p.stat().st_size
        if size <= max_parse_bytes:
            with p.open("r", encoding="utf-8") as f:
                json.load(f)
            return True, ""

        # Cheap check for very large JSON: starts and ends with a JSON container.
        with p.open("rb") as f:
            head = f.read(256).lstrip()
            f.seek(max(0, size - 256))
            tail = f.read(256).rstrip()

        if not head:
            return False, "empty file"
        if head[:1] not in (b"{", b"["):
            return False, "does not start with '{' or '['"
        if tail[-1:] not in (b"}", b"]"):
            return False, "does not end with '}' or ']'"
        return True, ""
    except Exception as e:
        return False, f"json validation failed: {e}"


# Validate the export directory after the backup finishes.
# This makes sure the expected key artifacts exist and are readable, so the
# run can be marked failed if the output is incomplete or corrupted.
def validate_export_dir(export_dir: Path, *, skip_names: set[str] | None = None) -> list[ValidationIssue]:
    skip_names = skip_names or set()

    issues: list[ValidationIssue] = []

    required_text = [export_dir / "log_success.txt"]
    required_json = [
        export_dir / "backup_summary.json",
    ]

    for p in required_text:
        if p.name in skip_names:
            continue
        ok, err = _is_readable_file(p)
        if not ok:
            issues.append(ValidationIssue("critical", "validate", str(p), err))

    for p in required_json:
        if p.name in skip_names:
            continue
        ok, err = _validate_json_file(p)
        if not ok:
            issues.append(ValidationIssue("critical", "validate", str(p), err))

    return issues


def append_attachment_health_issue_if_needed() -> None:
    """Add a critical error only when attachment failures suggest systemic backup breakage."""
    if total_attachments_found <= 0:
        return

    download_ratio = total_attachments_downloaded / total_attachments_found

    actionable_failures = (
        total_attachment_auth_failures
        + total_attachment_http_failures
        + total_attachment_html_responses
        + total_attachment_redirect_failures
        + total_attachment_size_mismatches
        + total_attachment_network_failures
    )

    actionable_failure_ratio = actionable_failures / total_attachments_found

    size_mismatch_ratio = total_attachment_size_mismatches / total_attachments_found

    critical_reasons: list[str] = []
    warning_reasons: list[str] = []

    # Systemic failure: we found attachments but downloaded none.
    if total_attachments_downloaded == 0:
        critical_reasons.append(
            "zero attachments downloaded despite attachments being found"
        )

    # Systemic failure: too few attachments downloaded overall.
    if download_ratio < ATTACHMENT_MIN_DOWNLOAD_RATIO:
        critical_reasons.append(
            f"attachment download ratio {download_ratio:.2%} is below "
            f"minimum {ATTACHMENT_MIN_DOWNLOAD_RATIO:.2%}"
        )

    # Systemic failure: too many actionable failures.
    if (
        actionable_failures >= ATTACHMENT_FAILURE_MIN_COUNT
        and actionable_failure_ratio > ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT
    ):
        critical_reasons.append(
            f"actionable attachment failure ratio {actionable_failure_ratio:.2%} exceeds "
            f"limit {ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT:.2%}"
        )

    # Integrity failure: too many size mismatches.
    if (
        total_attachment_size_mismatches > ATTACHMENT_SIZE_MISMATCH_LIMIT
        or size_mismatch_ratio > ATTACHMENT_SIZE_MISMATCH_RATIO_LIMIT
    ):
        critical_reasons.append(
            f"{total_attachment_size_mismatches} size mismatch(es), "
            f"ratio {size_mismatch_ratio:.2%}"
        )

    # Warnings: visible in logs/manifest, but not backup-failing by themselves.
    if total_attachment_auth_failures > 0:
        warning_reasons.append(f"{total_attachment_auth_failures} auth failure(s)")
    if total_attachment_html_responses > 0:
        warning_reasons.append(f"{total_attachment_html_responses} HTML/text response(s)")
    if total_attachment_redirect_failures > 0:
        warning_reasons.append(f"{total_attachment_redirect_failures} private/auth redirect(s)")
    if total_attachment_size_mismatches > 0:
        warning_reasons.append(f"{total_attachment_size_mismatches} size mismatch(es)")
    if total_attachment_not_found > 0:
        warning_reasons.append(f"{total_attachment_not_found} not found/gone attachment(s)")
    if total_attachment_network_failures > 0:
        warning_reasons.append(f"{total_attachment_network_failures} network failure(s)")

    # Avoid duplicates if called more than once.
    for existing in error_log:
        if isinstance(existing, dict) and existing.get("where") == "attachment_integrity":
            return

    if critical_reasons:
        error_log.append({
            "severity": "critical",
            "scope": "global",
            "where": "attachment_integrity",
            "error": "; ".join(critical_reasons),
            "warnings": "; ".join(warning_reasons),
            "attachments_found": total_attachments_found,
            "attachments_downloaded": total_attachments_downloaded,
            "attachments_failed": total_attachments_failed,
            "attachment_download_ratio": download_ratio,
            "attachment_failure_ratio": _attachment_failure_ratio(),
            "actionable_attachment_failures": actionable_failures,
            "actionable_attachment_failure_ratio": actionable_failure_ratio,
            "attachment_auth_failures": total_attachment_auth_failures,
            "attachment_not_found": total_attachment_not_found,
            "attachment_http_failures": total_attachment_http_failures,
            "attachment_html_responses": total_attachment_html_responses,
            "attachment_redirect_failures": total_attachment_redirect_failures,
            "attachment_size_mismatches": total_attachment_size_mismatches,
            "attachment_network_failures": total_attachment_network_failures,
        })
    elif warning_reasons:
        error_log.append({
            "severity": "noncritical",
            "scope": "global",
            "where": "attachment_integrity",
            "error": "; ".join(warning_reasons),
            "attachments_found": total_attachments_found,
            "attachments_downloaded": total_attachments_downloaded,
            "attachments_failed": total_attachments_failed,
            "attachment_download_ratio": download_ratio,
            "attachment_failure_ratio": _attachment_failure_ratio(),
            "actionable_attachment_failures": actionable_failures,
            "actionable_attachment_failure_ratio": actionable_failure_ratio,
            "attachment_auth_failures": total_attachment_auth_failures,
            "attachment_not_found": total_attachment_not_found,
            "attachment_http_failures": total_attachment_http_failures,
            "attachment_html_responses": total_attachment_html_responses,
            "attachment_redirect_failures": total_attachment_redirect_failures,
            "attachment_size_mismatches": total_attachment_size_mismatches,
            "attachment_network_failures": total_attachment_network_failures,
        })

# Create a ZIP archive from the given source directory.
# This is used to package the final backup into a single uploadable artifact.
def make_zip_from_dir(source_dir: str) -> Path:
    source = Path(source_dir)
    zip_base = source.parent / source.name
    started = time.monotonic()
    logging.info("ZIP creation start source=%s", source)
    zip_path = shutil.make_archive(str(zip_base), "zip", root_dir=str(source))
    result = Path(zip_path)
    logging.info(
        "ZIP creation complete source=%s path=%s elapsed=%.2fs size_bytes=%d",
        source,
        result,
        time.monotonic() - started,
        result.stat().st_size,
    )
    return result


# Upload a local file to Google Cloud Storage under the specified remote path.
# This is used to push the final backup ZIP and manifest into the bucket.
def upload_file(bucket_name: str, local_path: str, remote_path: str) -> None:
    started = time.monotonic()
    local_size = os.path.getsize(local_path)
    logging.info(
        "GCS upload start local_path=%s remote_path=gs://%s/%s "
        "size_bytes=%d timeout=%.1fs",
        local_path,
        bucket_name,
        remote_path,
        local_size,
        GCS_OPERATION_TIMEOUT_SECONDS,
    )
    try:
        client = storage.Client(project=os.getenv("GCLOUD_PROJECT"))
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(remote_path)
        blob.upload_from_filename(
            local_path,
            timeout=GCS_OPERATION_TIMEOUT_SECONDS,
        )
        logging.info(
            "GCS upload complete local_path=%s remote_path=gs://%s/%s "
            "elapsed=%.2fs size_bytes=%d",
            local_path,
            bucket_name,
            remote_path,
            time.monotonic() - started,
            local_size,
        )
    except Exception as e:
        logging.error(
            f"Error uploading {local_path} to gs://{bucket_name}/{remote_path}: {e}"
        )
        raise


# Describe one uploaded backup run in Google Cloud Storage.
# This makes retention handling simpler by keeping parsed metadata together
# in a structured immutable record.
@dataclass(frozen=True)
class GCSRunInfo:
    prefix: str              # e.g. "daily/ClickUp_Backup_Complete_20260306_102054/"
    status: str
    sort_ts: float
    monthly_key: str | None  # e.g. "2026-03" for monthly runs
    manifest_blob: str       # Full blob name.
    kind: str                # "daily" or "monthly"


# Convert a run timestamp into a YYYY-MM key for monthly grouping.
# This supports retention rules that keep one representative run per month.
def _derive_monthly_key(sort_ts: float) -> str:
    return datetime.fromtimestamp(sort_ts).strftime("%Y-%m")


# Parse manifest.json bytes downloaded from GCS and extract the backup status
# and sort timestamp used by retention logic.
def _parse_manifest_bytes(data: bytes) -> tuple[str, float]:
    status = "UNKNOWN"
    sort_ts = datetime.now().timestamp()

    m = json.loads(data.decode("utf-8"))
    status = str(m.get("run_status", "UNKNOWN"))

    ended_iso = m.get("ended_at_iso")
    if ended_iso:
        sort_ts = datetime.fromisoformat(ended_iso).timestamp()
    else:
        ended_ts = m.get("ended_at_ts")
        if isinstance(ended_ts, (int, float)):
            sort_ts = float(ended_ts)

    return status, sort_ts


# List all manifest.json objects stored under the daily/ and monthly/
# prefixes in the GCS bucket. Manifests are used as the source of truth
# for retention decisions.
def _list_manifest_blobs(bucket: storage.Bucket) -> list[str]:
    manifest_blobs: list[str] = []

    for root in ("daily/", "monthly/"):
        started = time.monotonic()
        logging.info("GCS manifest listing start prefix=%s", root)
        root_count = 0
        for blob in bucket.list_blobs(
            prefix=root,
            timeout=GCS_OPERATION_TIMEOUT_SECONDS,
        ):
            if blob.name.endswith("/manifest.json"):
                manifest_blobs.append(blob.name)
                root_count += 1
        logging.info(
            "GCS manifest listing complete prefix=%s manifests=%d elapsed=%.2fs",
            root,
            root_count,
            time.monotonic() - started,
        )

    return manifest_blobs


# Derive the backup prefix directory from a manifest object path.
# This allows retention logic to delete the whole backup folder instead
# of only the manifest file.
def _prefix_from_manifest_name(manifest_name: str) -> str:
    return manifest_name.removesuffix("manifest.json")


# Determine whether a backup prefix belongs to daily or monthly storage.
# This is used to apply the appropriate retention rule set.
def _kind_from_prefix(prefix: str) -> str:
    if prefix.startswith("daily/"):
        return "daily"
    if prefix.startswith("monthly/"):
        return "monthly"
    return "unknown"


# Load and parse all backup runs from GCS into structured records.
# This builds the in-memory view used later by the retention algorithm.
def _load_runs_from_gcs(bucket: storage.Bucket) -> list[GCSRunInfo]:
    runs: list[GCSRunInfo] = []

    for manifest_name in _list_manifest_blobs(bucket):
        blob = bucket.blob(manifest_name)

        status = "UNKNOWN"
        sort_ts = datetime.now().timestamp()

        try:
            logging.info("GCS manifest download start blob=%s", manifest_name)
            started = time.monotonic()
            data = blob.download_as_bytes(timeout=GCS_OPERATION_TIMEOUT_SECONDS)
            status, sort_ts = _parse_manifest_bytes(data)
            logging.info(
                "GCS manifest download complete blob=%s status=%s elapsed=%.2fs",
                manifest_name,
                status,
                time.monotonic() - started,
            )
        except Exception as e:
            logging.warning(f"Retention: failed to parse manifest {manifest_name}: {e}")

        prefix = _prefix_from_manifest_name(manifest_name)
        kind = _kind_from_prefix(prefix)
        monthly_key = _derive_monthly_key(sort_ts) if kind == "monthly" else None

        runs.append(
            GCSRunInfo(
                prefix=prefix,
                status=status,
                sort_ts=sort_ts,
                monthly_key=monthly_key,
                manifest_blob=manifest_name,
                kind=kind,
            )
        )

    runs.sort(key=lambda r: r.sort_ts, reverse=True)
    return runs


# Delete all objects under a given GCS prefix, or log what would be deleted
# if dry-run mode is enabled. This is the low-level delete helper for retention.
def _delete_prefix(bucket: storage.Bucket, prefix: str, *, dry_run: bool = False) -> None:
    started = time.monotonic()
    logging.info("GCS prefix deletion scan start prefix=%s dry_run=%s", prefix, dry_run)
    blobs = list(bucket.list_blobs(
        prefix=prefix,
        timeout=GCS_OPERATION_TIMEOUT_SECONDS,
    ))

    if dry_run:
        logging.info(f"[DRY RUN] Would delete {len(blobs)} blob(s) under {prefix}")
        return

    for blob in blobs:
        logging.info("GCS blob delete start blob=%s", blob.name)
        blob.delete(timeout=GCS_OPERATION_TIMEOUT_SECONDS)
        logging.info("GCS blob delete complete blob=%s", blob.name)

    logging.info(
        "Retention: deleted %d blob(s) under %s elapsed=%.2fs",
        len(blobs),
        prefix,
        time.monotonic() - started,
    )


# Apply retention rules to backups stored in GCS.
# It keeps a configured number of recent successful and non-successful daily
# runs, and for monthly backups it keeps the newest successful run per month
# or the newest run overall if no success exists.
def enforce_retention_gcs(
    bucket_name: str,
    project_id: str,
    current_run_prefix: str,
    keep_success: int = 3,
    keep_non_success: int = 2,
    dry_run: bool = False,
) -> None:
    started = time.monotonic()
    logging.info(
        "Retention start bucket=%s current_run_prefix=%s keep_success=%d "
        "keep_non_success=%d dry_run=%s",
        bucket_name,
        current_run_prefix,
        keep_success,
        keep_non_success,
        dry_run,
    )
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    runs = _load_runs_from_gcs(bucket)

    keep_set: set[str] = {current_run_prefix}

    # Daily retention.
    daily_runs = [r for r in runs if r.kind == "daily"]
    daily_successes = [r for r in daily_runs if r.status == "SUCCESS"]
    daily_nons = [r for r in daily_runs if r.status != "SUCCESS"]

    keep_set |= {r.prefix for r in daily_successes[:keep_success]}
    keep_set |= {r.prefix for r in daily_nons[:keep_non_success]}

    # Monthly retention.
    # Keep newest SUCCESS per month; otherwise keep the newest run for that month.
    monthly_groups: dict[str, list[GCSRunInfo]] = defaultdict(list)

    for r in runs:
        if r.kind == "monthly" and r.monthly_key is not None:
            monthly_groups[r.monthly_key].append(r)

    for month_key, group in monthly_groups.items():
        group.sort(key=lambda r: r.sort_ts, reverse=True)
        keep_candidate = next((r for r in group if r.status == "SUCCESS"), group[0])
        keep_set.add(keep_candidate.prefix)

    # Deletion pass.
    for r in runs:
        if r.prefix in keep_set:
            continue

        try:
            logging.info(
                f"Retention: deleting old backup prefix {r.prefix} "
                f"(status={r.status}, kind={r.kind}, monthly_key={r.monthly_key})"
            )
            _delete_prefix(bucket, r.prefix, dry_run=dry_run)
        except Exception as e:
            logging.error(f"Retention: failed to delete prefix {r.prefix}: {e}")

    logging.info(
        "Retention complete bucket=%s elapsed=%.2fs runs_seen=%d runs_kept=%d",
        bucket_name,
        time.monotonic() - started,
        len(runs),
        len(keep_set),
    )


# Run the full backup process from start to finish.
# This orchestrates setup, space discovery, export, validation, manifest
# creation, upload, and retention handling.
def run_backup():
    # Main function.
    setup_logging()

    print("🚀 Starting COMPLETE ClickUp backup process")
    print(f"📁 Export directory: {os.path.abspath(EXPORT_DIR)}")
    print(f"⏰ Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    logging.info("🚀 Starting ClickUp backup process")
    logging.info(f"📁 Export directory: {os.path.abspath(EXPORT_DIR)}")
    logging.info(
        "Runtime safeguards: max_retries=%d connect_timeout=%.1fs "
        "api_read_timeout=%.1fs attachment_read_timeout=%.1fs "
        "max_retry_sleep=%ds max_pagination_pages=%d gcs_timeout=%.1fs",
        MAX_RETRIES,
        HTTP_CONNECT_TIMEOUT_SECONDS,
        HTTP_READ_TIMEOUT_SECONDS,
        ATTACHMENT_READ_TIMEOUT_SECONDS,
        MAX_RETRY_SLEEP_SECONDS,
        MAX_PAGINATION_PAGES,
        GCS_OPERATION_TIMEOUT_SECONDS,
    )
    logging.info(
        "Attachment policy: min_download_ratio=%s, actionable_failure_ratio_limit=%s, "
        "failure_min_count=%s, size_mismatch_limit=%s, size_mismatch_ratio_limit=%s, "
        "not_found_critical=%s, upload_zip_for_failed_runs=%s",
        ATTACHMENT_MIN_DOWNLOAD_RATIO,
        ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT,
        ATTACHMENT_FAILURE_MIN_COUNT,
        ATTACHMENT_SIZE_MISMATCH_LIMIT,
        ATTACHMENT_SIZE_MISMATCH_RATIO_LIMIT,
        ATTACHMENT_NOT_FOUND_CRITICAL,
        UPLOAD_ZIP_FOR_FAILED_RUNS,
    )
    if TARGET_SPACE_ID or TARGET_SPACE_NAME:
        logging.info(
            "Debug scope active: TARGET_SPACE_ID=%r TARGET_SPACE_NAME=%r",
            TARGET_SPACE_ID,
            TARGET_SPACE_NAME,
        )

    # Disk space check.
    if not ensure_min_free_space(EXPORT_DIR, required_mb=1024):
        return 1

    start_time = time.time()

    # Get the list of spaces.
    spaces = get_spaces()
    if TARGET_SPACE_ID:
        spaces = [space for space in spaces if str(space.get("id")) == TARGET_SPACE_ID]
    if TARGET_SPACE_NAME:
        spaces = [space for space in spaces if sanitize_filename(space.get("name", "Unknown_Space")) == TARGET_SPACE_NAME]

    if not spaces:
        print("❌ No spaces found or failed to fetch spaces!")
        logging.error("❌ No spaces found or failed to fetch spaces!")
        return 1

    print(f"\n📊 BACKUP PLAN:")
    print(f"   📂 Spaces to backup: {len(spaces)}")
    print(f"   📁 Output directory: {EXPORT_DIR}")
    print(f"   ⏰ Estimated time: {len(spaces) * 2}-{len(spaces) * 5} minutes")
    print(f"   📄 Note: Docs will be skipped (not available via API)")
    print(f"   💾 Disk space will be checked automatically")
    print(f"\n⏯️  Starting backup process...")
    time.sleep(1)

    # Back up each space.
    for i, space in enumerate(spaces, 1):
        space_name = space.get("name", "Unknown")

        print(f"\n[{i}/{len(spaces)}] 🎯 Processing space: {space_name}")
        logging.info(f"[{i}/{len(spaces)}] Processing space: {space_name}")

        try:
            backup_space(space)

        except Exception as e:
            print(f"❌ Critical error backing up space {space_name}: {e}")
            logging.error(f"Critical error backing up space {space_name}: {e}")

            error_log.append({
                "severity": "critical",
                "scope": "space",
                "space_name": space_name,
                "space_id": space.get("id"),
                "where": "backup_space",
                "error": str(e),
                "trace": traceback.format_exc(),
            })

        finally:
            metrics = get_clickup_api_metrics()

            logging.info(
                "CLICKUP_API_CHECKPOINT space=%d/%d space_name=%r "
                "request_attempts=%d request_elapsed_seconds=%.3f "
                "rate_limit_events=%d rate_limit_sleep_seconds=%d",
                i,
                len(spaces),
                space_name,
                metrics["request_attempts"],
                metrics["elapsed_seconds"],
                metrics["rate_limit_events"],
                metrics["rate_limit_sleep_seconds"],
            )

    end_time = time.time()
    duration = end_time - start_time

    # Convert attachment health into one critical summary error if needed.
    append_attachment_health_issue_if_needed()

    # Make summary report.
    summary = generate_summary_report()

    print(f"\n🎉 BACKUP COMPLETED!")
    print(f"⏱️  Duration: {duration/60:.1f} minutes")
    print(f"📊 Statistics:")
    print(f"   ✅ Spaces: {len(success_log)}")
    print(f"   📋 Tasks: {total_tasks_processed}")
    print(f"   📎 Attachments: {total_attachments_downloaded}/{total_attachments_found} downloaded")
    print(f"   📎 Attachment failures: {total_attachments_failed} ({_attachment_failure_ratio():.2%})")
    print(f"   💾 Total size: {total_size_mb:.1f} MB")
    print(f"   ❌ Errors: {len(error_log)}")
    print(f"📁 Data saved to: {os.path.abspath(EXPORT_DIR)}")
    print(f"📄 For docs: Use manual export from ClickUp interface")

    logging.info("✅ Backup process completed!")
    logging.info(f"📊 Duration: {duration/60:.1f} minutes")
    logging.info(
        f"📊 Stats: {len(success_log)} spaces, {total_tasks_processed} tasks, "
        f"{total_attachments_downloaded}/{total_attachments_found} attachments downloaded"
    )

    clickup_api_metrics = get_clickup_api_metrics()

    logging.info(
        "CLICKUP_API_SUMMARY %s",
        json.dumps(clickup_api_metrics, sort_keys=True),
    )

    export_dir = Path(EXPORT_DIR)
    log_success_path = export_dir / "log_success.txt"
    log_errors_path = export_dir / "log_errors.json"

    if error_log:
        print(f"⚠️  There were {len(error_log)} errors. Check {log_errors_path} for details.")
        logging.warning(f"⚠️  There were {len(error_log)} errors. Check {log_errors_path} for details.")

    print(f"\n📋 Summary report: backup_summary.json")

    run_status: str = ""

    # Finalization stage:
    # decide final status, validate output, write log artifacts, and apply retention.

    spaces_planned = len(spaces)

    # This is only correct if success_log contains one entry per successful space.
    spaces_ok = len(success_log)
    spaces_failed = spaces_planned - spaces_ok

    # Count total, critical, and noncritical errors for reporting and status decisions.
    def compute_counts() -> tuple[int, int, int]:
        errors_total = len(error_log)
        critical = sum(
            1
            for e in error_log
            if isinstance(e, dict) and e.get("severity") == "critical"
        )
        noncritical = errors_total - critical
        return errors_total, critical, noncritical

    # Decide the overall run status based on completed spaces and critical failures.
    def decide_status(spaces_ok: int, spaces_planned: int, critical_errors: int) -> str:
        if spaces_ok == 0 or critical_errors > 0:
            return "FAILED"
        if spaces_ok < spaces_planned:
            return "PARTIAL"
        return "SUCCESS"

    # Initial status calculation.
    errors_total, critical_errors, noncritical_errors = compute_counts()
    run_status = decide_status(spaces_ok, spaces_planned, critical_errors)

    atomic_write_text(log_success_path, "\n".join(success_log) + "\n")
    atomic_write_json(log_errors_path, error_log)

    # Validate export directory and append any validation issues.
    validation_issues = validate_export_dir(export_dir)
    for issue in validation_issues:
        error_log.append({
            "severity": issue.severity,
            "scope": "global",
            "where": issue.where,
            "file": issue.file,
            "error": issue.error,
        })

    atomic_write_json(log_errors_path, error_log)

    # Recompute counts after validation issues were appended.
    errors_total, critical_errors, noncritical_errors = compute_counts()
    run_status = decide_status(spaces_ok, spaces_planned, critical_errors)

    # If validation found critical issues, force FAILED as a final safety measure.
    if any(i.severity == "critical" for i in validation_issues):
        run_status = "FAILED"

    # Write manifest and final status marker file.
    started_at_iso = datetime.fromtimestamp(start_time).isoformat(timespec="seconds")
    ended_at_iso = datetime.fromtimestamp(end_time).isoformat(timespec="seconds")

    manifest = {
        "started_at_iso": started_at_iso,
        "ended_at_iso": ended_at_iso,
        "started_at_ts": start_time,
        "ended_at_ts": end_time,
        "duration_seconds": duration,
        "run_status": run_status,

        "spaces_planned": spaces_planned,
        "spaces_ok": spaces_ok,
        "spaces_failed": spaces_failed,

        "tasks": total_tasks_processed,
        "attachments_found": total_attachments_found,
        "attachments_downloaded": total_attachments_downloaded,
        "attachments_failed": total_attachments_failed,
        "attachment_failure_ratio": _attachment_failure_ratio(),
        "actionable_attachment_failures": _actionable_attachment_failures(),
        "actionable_attachment_failure_ratio": _actionable_attachment_failure_ratio(),
        "attachment_auth_failures": total_attachment_auth_failures,
        "attachment_not_found": total_attachment_not_found,
        "attachment_http_failures": total_attachment_http_failures,
        "attachment_html_responses": total_attachment_html_responses,
        "attachment_redirect_failures": total_attachment_redirect_failures,
        "attachment_size_mismatches": total_attachment_size_mismatches,
        "attachment_network_failures": total_attachment_network_failures,
        "attachment_min_download_ratio": ATTACHMENT_MIN_DOWNLOAD_RATIO,
        "attachment_actionable_failure_ratio_limit": ATTACHMENT_ACTIONABLE_FAILURE_RATIO_LIMIT,
        "attachment_size_mismatch_limit": ATTACHMENT_SIZE_MISMATCH_LIMIT,
        "attachment_size_mismatch_ratio_limit": ATTACHMENT_SIZE_MISMATCH_RATIO_LIMIT,
        "attachment_download_ratio": (
            total_attachments_downloaded / total_attachments_found
            if total_attachments_found > 0
            else 0.0
        ),
        "attachment_failure_min_count": ATTACHMENT_FAILURE_MIN_COUNT,
        "attachment_not_found_critical": ATTACHMENT_NOT_FOUND_CRITICAL,
        "upload_zip_for_failed_runs": UPLOAD_ZIP_FOR_FAILED_RUNS,
        "total_size_mb": total_size_mb,

        "clickup_api": clickup_api_metrics,

        "errors_total": errors_total,
        "critical_errors": critical_errors,
        "noncritical_errors": noncritical_errors,

        "path_to_log_errors": str(log_errors_path.resolve()),
    }

    atomic_write_json(export_dir / "manifest.json", manifest)
    atomic_write_text(export_dir / run_status, ended_at_iso + "\n")

    logging.info(f"Run status: {run_status}")

    # Zip the whole backup directory for upload.
    zip_path: Path = make_zip_from_dir(export_dir)

    bucket_name: str | None = os.getenv("BUCKET_NAME")
    project_id: str | None = os.getenv("GCLOUD_PROJECT")

    if not bucket_name:
        logging.error("BUCKET_NAME is not set; cannot upload backup artifacts.")
        error_log.append({
            "severity": "critical",
            "scope": "global",
            "where": "upload",
            "error": "BUCKET_NAME is not set",
        })
        atomic_write_json(log_errors_path, error_log)
        return 1

    # Normal successful backups go to daily/monthly.
    # Failed or partial backups go to separate diagnostic prefixes.
    if run_status == "SUCCESS":
        remote_root = "monthly" if NOW.day == 1 else "daily"
    elif run_status == "PARTIAL":
        remote_root = "partial"
    else:
        remote_root = "failed"

    run_folder_name = f"ClickUp_Backup_Complete_{NOW:%Y%m%d_%H%M%S}"
    current_run_prefix = f"{remote_root}/{run_folder_name}/"

    manifest_path = export_dir / "manifest.json"
    summary_path = export_dir / "backup_summary.json"

    # Always upload diagnostics, regardless of run_status.
    upload_file(
        bucket_name,
        str(manifest_path),
        f"{current_run_prefix}manifest.json",
    )

    upload_file(
        bucket_name,
        str(log_errors_path),
        f"{current_run_prefix}log_errors.json",
    )

    if summary_path.exists():
        upload_file(
            bucket_name,
            str(summary_path),
            f"{current_run_prefix}backup_summary.json",
        )

    # Upload ZIP for successful runs, and optionally for failed/partial diagnostic runs.
    # Diagnostics are always uploaded above; the ZIP can be disabled for failed runs
    # if you want to avoid paying for large partial uploads while debugging.
    if run_status == "SUCCESS" or UPLOAD_ZIP_FOR_FAILED_RUNS:
        upload_file(
            bucket_name,
            str(zip_path),
            f"{current_run_prefix}backup.zip",
        )
    else:
        logging.info(
            "Skipped ZIP upload for diagnostic run_status=%s because "
            "UPLOAD_ZIP_FOR_FAILED_RUNS=false",
            run_status,
        )

    logging.info(
        f"Uploaded backup artifacts to gs://{bucket_name}/{current_run_prefix} "
        f"(run_status={run_status})"
    )

    # Only apply normal retention to successful daily/monthly backups.
    if run_status == "SUCCESS":
        enforce_retention_gcs(
            bucket_name=bucket_name,
            project_id=project_id,
            current_run_prefix=current_run_prefix,
            keep_success=3,
            keep_non_success=2,
            dry_run=False,
        )
    else:
        logging.info(f"Retention: skipped for diagnostic run_status={run_status}")

    return 0 if run_status == "SUCCESS" else 1


# Program entry wrapper.
# This ensures the script exits with an appropriate return code and that
# unexpected top-level failures are recorded in the log.
def main():
    try:
        return run_backup()
    except Exception:
        logging.exception("Critical error")
        return 1


# Standard Python entry point.
# Running the file directly executes main() and exits with its return code.
if __name__ == "__main__":
    raise SystemExit(main())
