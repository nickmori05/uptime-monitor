"""Check HTTP endpoints, save each observation to SQLite, and report on the history."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
import ctypes
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import errno
import fcntl
import http.client
import json
import math
import os
from pathlib import Path
import re
import signal
import sqlite3
import sys
import tempfile
import threading
from time import perf_counter, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import alerts
import api
from incidents import ensure_agreement, list_incidents, validate_count
import retention
import routing
import uptime
import webhooks

DEFAULT_DATABASE = Path(__file__).resolve().parent / ".local" / "checks.sqlite3"
LATENCY_PERCENTILES = (50, 95, 99)
ALERT_WEBHOOK_COLUMN = ("TEXT NOT NULL DEFAULT 'default' CHECK(alert_webhook IN ('default', 'none') "
                        "OR alert_webhook LIKE 'http://%' OR alert_webhook LIKE 'https://%')")
FAILURES_COLUMN = "INTEGER CHECK(failures IS NULL OR (failures >= 1 AND failures <= 100))"
RECOVERIES_COLUMN = "INTEGER CHECK(recoveries IS NULL OR (recoveries >= 1 AND recoveries <= 100))"
PAUSED_COLUMN = "INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0, 1))"
OBJECTIVE_COLUMN = "REAL CHECK(objective IS NULL OR (objective > 0 AND objective < 100))"
# A running watcher rewrites its beat this often. A silence this long means it has stopped writing.
PULSE_EVERY = 5.0
STALE_AFTER = 15
# One watch at a time in this process. A file lock beside the database covers the others.
_WATCH_LOCK = threading.Lock()


@dataclass(frozen=True)
class Check:
    """One saved observation of an endpoint."""
    url: str
    checked_at: str
    state: str
    status_code: int | None
    latency_ms: float
    error: str | None


class NoRedirects(HTTPRedirectHandler):
    """Report redirects as responses instead of following them."""

    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def validate_url(value: str) -> str:
    """Return the URL if it is an absolute http(s) URL that can be sent as-is, else raise ValueError."""
    if any(character.isspace() or ord(character) < 32 or ord(character) == 127 for character in value):
        raise ValueError("URLs must not contain whitespace or control characters.")
    try:
        parsed = urlsplit(value)
        port = parsed.port
        value.encode("ascii")
    except (ValueError, UnicodeEncodeError) as error:
        raise ValueError("Use a valid HTTP(S) URL with an encoded hostname and path.") from error
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("Use an http:// or https:// URL with a hostname.")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Usernames and passwords embedded in URLs are not supported.")
    if parsed.fragment:
        raise ValueError("Remove the URL fragment; it is not sent to the server.")
    if port == 0:
        raise ValueError("The port must be between 1 and 65535.")
    return value


def validate_timeout(timeout: float) -> float:
    """Return the socket timeout if it is in (0, 60] seconds, else raise ValueError."""
    if not math.isfinite(timeout) or not 0 < timeout <= 60:
        raise ValueError("Timeout must be greater than 0 and at most 60 seconds.")
    return timeout


def validate_deadline(deadline: float | None) -> float | None:
    """Return the whole-request deadline (or None) if it is in (0, 60] seconds, else raise ValueError."""
    if deadline is None:
        return None
    if isinstance(deadline, bool) or not math.isfinite(deadline) or not 0 < deadline <= 60:
        raise ValueError("Deadline must be greater than 0 and at most 60 seconds.")
    return deadline


def validate_objective(objective: float | None) -> float | None:
    """Return an uptime objective (or None) if it is a percentage above 0 and below 100, else raise ValueError."""
    if objective is None:
        return None
    if isinstance(objective, bool) or not math.isfinite(objective) or not 0 < objective < 100:
        raise ValueError("Objective must be a percentage greater than 0 and less than 100.")
    return objective


def validate_alert_webhook(value: str) -> str:
    """Return a target's alert setting if it is `default`, `none`, or a webhook URL, else raise ValueError."""
    if value in (routing.DEFAULT, routing.NONE):
        return value
    try:
        return validate_url(value)
    except ValueError as error:
        raise ValueError(f"Alert webhook must be default, none, or a webhook URL. {error}") from error


def validate_paused(paused: bool) -> bool:
    """Return the pause flag if it is a boolean, else raise ValueError."""
    if type(paused) is not bool:
        raise ValueError("Paused must be true or false.")
    return paused


def _as_paused(value) -> bool:
    """Return a stored pause flag as a boolean, or raise ValueError if it is not 0 or 1."""
    if type(value) is int and value in (0, 1):
        return bool(value)
    raise ValueError("Paused must be true or false.")


def _target(row: sqlite3.Row) -> dict:
    """Return one saved target, with `paused` as a boolean."""
    target = dict(row)
    target["paused"] = _as_paused(target["paused"])
    return target


def request_status(url: str, timeout: float) -> tuple[int | None, str | None]:
    """Send one GET and return its status code, or None and an error code if it failed."""
    request = Request(url, headers={"User-Agent": "uptime-monitor/0.1"}, method="GET")
    try:
        with build_opener(NoRedirects()).open(request, timeout=timeout) as response:
            return response.status, None
    except HTTPError as response:
        response.close()
        return response.code, None
    except TimeoutError:
        return None, "timeout"
    except URLError as failure:
        return None, "timeout" if isinstance(failure.reason, TimeoutError) else "connection_error"
    except (OSError, http.client.HTTPException):
        return None, "connection_error"


def request_within(url: str, timeout: float, deadline: float) -> tuple[int | None, str | None]:
    # DNS lookups and slow servers can outlast the socket timeout, so the request
    # runs on a daemon thread that is abandoned once the deadline passes.
    """Run `request_status`, giving up with `deadline_exceeded` once the deadline passes."""
    outcome = []

    def attempt():
        try:
            outcome.append(request_status(url, timeout))
        except BaseException as error:
            outcome.append(error)

    worker = threading.Thread(target=attempt, name="probe-request", daemon=True)
    worker.start()
    worker.join(deadline)
    if not outcome:
        return None, "deadline_exceeded"
    if isinstance(outcome[0], BaseException):
        raise outcome[0]
    return outcome[0]


def probe(url: str, timeout: float = 5.0, deadline: float | None = None) -> Check:
    """Check a URL once and classify the result as up (2xx) or down. Nothing is saved."""
    url = validate_url(url)
    timeout = validate_timeout(timeout)
    deadline = validate_deadline(deadline)
    started_at = datetime.now(timezone.utc).isoformat()
    started = perf_counter()
    if deadline is None:
        status, error = request_status(url, timeout)
    else:
        status, error = request_within(url, timeout, deadline)
    healthy = status is not None and 200 <= status < 300
    if not healthy and error is None:
        error = f"http_{status}"
    return Check(
        url=url,
        checked_at=started_at,
        state="up" if healthy else "down",
        status_code=status,
        latency_ms=round((perf_counter() - started) * 1000, 3),
        error=error,
    )


def connect(database: Path) -> sqlite3.Connection:
    """Open the database, creating or upgrading its tables, in WAL mode."""
    database.parent.mkdir(parents=True, exist_ok=True)
    # Wait out a checkpoint's brief lock. WAL lets a reader (the API, or a report
    # in another process) run while a check is committed, and the other way around.
    # synchronous=FULL is SQLite's durable default; WAL does not relax it.
    connection = sqlite3.connect(database, timeout=5.0)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA synchronous=FULL")
    mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
    if mode != "wal":
        raise sqlite3.OperationalError(f"Could not enable WAL journaling (journal_mode is {mode}).")
    connection.execute(
        """CREATE TABLE IF NOT EXISTS checks (
            id INTEGER PRIMARY KEY,
            url TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('up', 'down')),
            status_code INTEGER,
            latency_ms REAL NOT NULL CHECK(latency_ms >= 0),
            error TEXT
        )"""
    )
    connection.execute(
        f"""CREATE TABLE IF NOT EXISTS targets (
            name TEXT PRIMARY KEY,
            url TEXT NOT NULL,
            timeout REAL NOT NULL CHECK(timeout > 0 AND timeout <= 60),
            deadline REAL CHECK(deadline IS NULL OR (deadline > 0 AND deadline <= 60)),
            alert_webhook {ALERT_WEBHOOK_COLUMN},
            failures {FAILURES_COLUMN},
            recoveries {RECOVERIES_COLUMN},
            paused {PAUSED_COLUMN},
            objective {OBJECTIVE_COLUMN}
        )"""
    )
    # Databases created before targets had a saved deadline gain the column empty.
    columns = {row["name"] for row in connection.execute("PRAGMA table_info(targets)")}
    if "deadline" not in columns:
        connection.execute("ALTER TABLE targets ADD COLUMN deadline REAL "
                           "CHECK(deadline IS NULL OR (deadline > 0 AND deadline <= 60))")
    # Targets saved before alert routing send to the watcher's own webhook, as they always did.
    if "alert_webhook" not in columns:
        connection.execute(f"ALTER TABLE targets ADD COLUMN alert_webhook {ALERT_WEBHOOK_COLUMN}")
    # Targets saved before per-target thresholds keep the default of 2 failures and 2 recoveries.
    if "failures" not in columns:
        connection.execute(f"ALTER TABLE targets ADD COLUMN failures {FAILURES_COLUMN}")
    if "recoveries" not in columns:
        connection.execute(f"ALTER TABLE targets ADD COLUMN recoveries {RECOVERIES_COLUMN}")
    # Targets saved before they could be paused stay active, so a watcher still checks them.
    if "paused" not in columns:
        connection.execute(f"ALTER TABLE targets ADD COLUMN paused {PAUSED_COLUMN}")
    # Targets saved before uptime objectives have none.
    if "objective" not in columns:
        connection.execute(f"ALTER TABLE targets ADD COLUMN objective {OBJECTIVE_COLUMN}")
    connection.execute("CREATE INDEX IF NOT EXISTS checks_url_id ON checks(url, id)")
    # One row per incident event, so an alert is never sent twice for the same change.
    connection.execute(
        """CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY,
            url TEXT NOT NULL,
            first_failure_id INTEGER NOT NULL,
            event TEXT NOT NULL CHECK(event IN ('opened', 'resolved')),
            check_id INTEGER NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('sent', 'skipped')),
            recorded_at TEXT NOT NULL,
            UNIQUE(first_failure_id, event)
        )"""
    )
    # A single row saved when alerting is first enabled; incident events after it are owed an alert.
    connection.execute(
        """CREATE TABLE IF NOT EXISTS alerting (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            enabled_at TEXT NOT NULL,
            after_check_id INTEGER NOT NULL CHECK(after_check_id >= 0)
        )"""
    )
    # One row per route an incident event reached, so a failing webhook never holds up or repeats another's.
    connection.execute(
        """CREATE TABLE IF NOT EXISTS deliveries (
            id INTEGER PRIMARY KEY,
            first_failure_id INTEGER NOT NULL,
            event TEXT NOT NULL CHECK(event IN ('opened', 'resolved')),
            route TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            UNIQUE(first_failure_id, event, route)
        )"""
    )
    # One row per webhook route that was ever tried, with its latest outcomes, for the `webhooks` report.
    connection.execute(
        """CREATE TABLE IF NOT EXISTS webhooks (
            route TEXT PRIMARY KEY,
            last_success_at TEXT,
            last_failure_at TEXT,
            last_error TEXT,
            failures INTEGER NOT NULL DEFAULT 0 CHECK(failures >= 0),
            retry_at TEXT
        )"""
    )
    # Webhook health saved before backoff has no retry time, so every webhook is tried next round.
    if "retry_at" not in {row["name"] for row in connection.execute("PRAGMA table_info(webhooks)")}:
        connection.execute("ALTER TABLE webhooks ADD COLUMN retry_at TEXT")
    # One row for the latest watch run. A database from before this reads as absent.
    # The checks tie `waiting` to a due time and `stopped` to that phase, so a beat
    # cannot claim a deadline it does not have.
    connection.execute(
        """CREATE TABLE IF NOT EXISTS watcher (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            state TEXT NOT NULL CHECK(state IN ('running', 'stopped')),
            phase TEXT NOT NULL CHECK(phase IN ('checking', 'waiting', 'stopped')),
            interval REAL NOT NULL CHECK(interval >= 1 AND interval <= 86400),
            started_at TEXT NOT NULL,
            beat_at TEXT NOT NULL,
            rounds INTEGER NOT NULL CHECK(rounds >= 0),
            due_at TEXT,
            pid INTEGER CHECK(pid IS NULL OR pid > 0),
            CHECK((state = 'stopped') = (phase = 'stopped')),
            CHECK((phase = 'waiting') = (due_at IS NOT NULL))
        )"""
    )
    # A beat saved before pids were recorded has a null pid.
    if "pid" not in {row["name"] for row in connection.execute("PRAGMA table_info(watcher)")}:
        connection.execute("ALTER TABLE watcher ADD COLUMN pid INTEGER CHECK(pid IS NULL OR pid > 0)")
    connection.commit()
    return connection


BACKUP_TABLES = ("targets", "checks", "alerts")


def _sqlite_sidecar(path: Path, suffix: str) -> Path:
    """Return the `-wal` or `-shm` file SQLite keeps beside a database path."""
    return Path(str(path) + suffix)


def _remove_sqlite_sidecars(path: Path) -> None:
    """Delete leftover WAL files so a backup is a single standalone database."""
    for suffix in ("-wal", "-shm"):
        _sqlite_sidecar(path, suffix).unlink(missing_ok=True)


def _table_count(connection: sqlite3.Connection, table: str) -> int:
    """Return how many rows `table` has, or 0 if that table is absent."""
    present = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    if present is None:
        return 0
    return connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def backup_database(source: Path, destination: Path, *, force: bool = False) -> dict:
    """Copy a live SQLite database to a standalone file, including uncheckpointed WAL rows.

    The source must already exist. The destination cannot be the source, a directory,
    or an existing file unless `force` is true. The copy is written beside the
    destination, checked, and moved into place.
    """
    if not source.is_file():
        raise ValueError(f"Database does not exist: {source}")
    if destination.exists() and destination.is_dir():
        raise ValueError(f"Destination is a directory: {destination}")
    if destination.exists():
        if os.path.samefile(source, destination):
            raise ValueError("Destination is the source database.")
    elif source.resolve() == destination.resolve():
        raise ValueError("Destination is the source database.")
    if destination.exists() and not force:
        raise ValueError(f"Destination already exists: {destination}. Pass --force to overwrite it.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".backup", dir=destination.parent)
    os.close(handle)
    temporary = Path(temporary_name)
    try:
        with closing(sqlite3.connect(source, timeout=5.0)) as source_connection:
            with closing(sqlite3.connect(temporary, timeout=5.0)) as destination_connection:
                source_connection.backup(destination_connection)
                # A backup is a new file; switch off WAL so closing it leaves one file.
                destination_connection.execute("PRAGMA journal_mode=DELETE")
                integrity = destination_connection.execute("PRAGMA integrity_check").fetchone()[0]
                if integrity != "ok":
                    raise sqlite3.DatabaseError(f"Backup failed integrity_check: {integrity}")
                counts = {table: _table_count(destination_connection, table) for table in BACKUP_TABLES}
        _remove_sqlite_sidecars(temporary)
        os.replace(temporary, destination)
        # An overwritten WAL database can leave sidecars that would apply to the new file.
        _remove_sqlite_sidecars(destination)
    except BaseException:
        temporary.unlink(missing_ok=True)
        _remove_sqlite_sidecars(temporary)
        raise
    return {"source": str(source), "destination": str(destination), "bytes": destination.stat().st_size, **counts}


def save(connection: sqlite3.Connection, result: Check) -> int:
    """Store one observation and return its row ID."""
    with connection:
        cursor = connection.execute(
            """INSERT INTO checks (url, checked_at, state, status_code, latency_ms, error)
               VALUES (:url, :checked_at, :state, :status_code, :latency_ms, :error)""",
            asdict(result),
        )
    return cursor.lastrowid


def history(connection: sqlite3.Connection, limit: int = 20, url: str | None = None) -> list[dict]:
    """Return saved observations newest first, optionally for one exact URL."""
    if not 1 <= limit <= 1000:
        raise ValueError("History limit must be between 1 and 1000.")
    if url is not None:
        url = validate_url(url)
        return [
            dict(row) for row in connection.execute(
                "SELECT * FROM checks WHERE url = ? ORDER BY id DESC LIMIT ?", (url, limit)
            )
        ]
    return [
        dict(row) for row in connection.execute(
            "SELECT * FROM checks ORDER BY id DESC LIMIT ?", (limit,)
        )
    ]


def summarize(connection: sqlite3.Connection, last: int = 100, url: str | None = None,
              *, state: str | None = None, slow_ms: int | None = None) -> list[dict]:
    """Summarize the most recent `last` observations for each URL, counting successes at or over `slow_ms`."""
    if type(last) is not int or not 1 <= last <= 10000:
        raise ValueError("Summary sample size must be between 1 and 10000.")
    if slow_ms is not None and (type(slow_ms) is not int or not 1 <= slow_ms <= 60000):
        raise ValueError("Slow threshold must be a whole number of milliseconds between 1 and 60000.")
    if state is not None and state not in ("up", "down"):
        raise ValueError("Summary state must be up or down.")
    if url is not None:
        url = validate_url(url)
    where = " WHERE url = ?" if url is not None else ""
    values = ((url,) if url is not None else ()) + (last, slow_ms, slow_ms)
    # Percentiles use the nearest rank over the sample's successful checks: the smallest latency that at
    # least p% of them are at or below, so every value reported is one that was actually observed.
    percentiles = "".join(
        f",\n               MAX(CASE WHEN state = 'up' AND latency_rank = ({p} * up_sampled + 99) / 100 "
        f"THEN latency_ms END) AS up_p{p}_latency_ms" for p in LATENCY_PERCENTILES)
    rows = connection.execute(
        """WITH ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY url ORDER BY id DESC) AS position,
                   COUNT(*) OVER (PARTITION BY url) AS stored_checks
            FROM checks""" + where + """
        ), sampled AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY url, state ORDER BY latency_ms, id) AS latency_rank,
                   SUM(state = 'up') OVER (PARTITION BY url) AS up_sampled
            FROM ranked WHERE position <= ?
        )
        SELECT url, MAX(stored_checks) AS stored_checks, COUNT(*) AS sampled_checks,
               SUM(state = 'up') AS up_checks, SUM(state = 'down') AS down_checks,
               MAX(CASE WHEN position = 1 THEN id END) AS latest_id,
               MAX(CASE WHEN position = 1 THEN checked_at END) AS latest_checked_at,
               MAX(CASE WHEN position = 1 THEN state END) AS latest_state,
               MAX(CASE WHEN position = 1 THEN error END) AS latest_error,
               MAX(CASE WHEN position = 1 THEN status_code END) AS latest_status_code,
               ROUND(AVG(CASE WHEN state = 'up' THEN latency_ms END), 3) AS up_avg_latency_ms,
               MIN(CASE WHEN state = 'up' THEN latency_ms END) AS up_min_latency_ms,
               MAX(CASE WHEN state = 'up' THEN latency_ms END) AS up_max_latency_ms""" + percentiles + """,
               CASE WHEN ? IS NOT NULL THEN SUM(state = 'up' AND latency_ms >= ?) END AS slow_checks
        FROM sampled GROUP BY url ORDER BY url""", values,
    ).fetchall()
    return [dict(row) for row in rows if state is None or row["latest_state"] == state]


def _require_agreement(connection: sqlite3.Connection, name: str, url: str,
                       failures: int | None, recoveries: int | None) -> None:
    """Reject a target whose thresholds disagree with another target of the same URL."""
    others = [{"name": row["name"], "failures": row["failures"], "recoveries": row["recoveries"]}
              for row in connection.execute(
                  "SELECT name, failures, recoveries FROM targets WHERE url = ? AND name != ?", (url, name))]
    ensure_agreement(url, [*others, {"name": name, "failures": failures, "recoveries": recoveries}])


def add_target(connection: sqlite3.Connection, name: str, url: str, timeout: float = 5.0,
               deadline: float | None = None, alert_webhook: str = routing.DEFAULT,
               failures: int | None = None, recoveries: int | None = None, paused: bool = False,
               objective: float | None = None) -> dict:
    """Save a new named target without checking it. A paused target is skipped by `watch` and `run-all`."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name):
        raise ValueError("Name must be 1–64 letters, digits, hyphens, or underscores, starting with a letter or digit.")
    url = validate_url(url)
    timeout = validate_timeout(timeout)
    deadline = validate_deadline(deadline)
    alert_webhook = validate_alert_webhook(alert_webhook)
    if failures is not None:
        failures = validate_count("Failures", failures)
    if recoveries is not None:
        recoveries = validate_count("Recoveries", recoveries)
    paused = validate_paused(paused)
    objective = validate_objective(objective)
    try:
        with connection:
            _require_agreement(connection, name, url, failures, recoveries)
            connection.execute(
                """INSERT INTO targets (name, url, timeout, deadline, alert_webhook, failures, recoveries, paused,
                                        objective)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (name, url, timeout, deadline, alert_webhook, failures, recoveries, int(paused), objective))
    except sqlite3.IntegrityError as error:
        raise ValueError(f"A target named '{name}' already exists.") from error
    return {"name": name, "url": url, "timeout": timeout, "deadline": deadline, "alert_webhook": alert_webhook,
            "failures": failures, "recoveries": recoveries, "paused": paused, "objective": objective}


def get_target(connection: sqlite3.Connection, name: str) -> dict:
    """Return a saved target by name, or raise ValueError if it doesn't exist."""
    row = connection.execute("SELECT * FROM targets WHERE name = ?", (name,)).fetchone()
    if row is None:
        raise ValueError(f"Target '{name}' does not exist.")
    return _target(row)


def list_targets(connection: sqlite3.Connection) -> list[dict]:
    """Return every saved target, sorted by name."""
    return [_target(row) for row in connection.execute("SELECT * FROM targets ORDER BY name")]


def update_target(connection: sqlite3.Connection, name: str, *,
                  url: str | None = None, timeout: float | None = None,
                  deadline: float | None = None, clear_deadline: bool = False,
                  alert_webhook: str | None = None,
                  failures: int | None = None, clear_failures: bool = False,
                  recoveries: int | None = None, clear_recoveries: bool = False,
                  paused: bool | None = None, objective: float | None = None,
                  clear_objective: bool = False) -> dict:
    """Change a saved target's URL, timeout, deadline, alert webhook, incident thresholds, pause flag, or objective.

    Settings that aren't given are kept. Clearing a threshold puts that count back
    at the default. Pausing leaves the target's settings and history in place.
    """
    if deadline is not None and clear_deadline:
        raise ValueError("Choose either a new deadline or clearing it, not both.")
    if failures is not None and clear_failures:
        raise ValueError("Choose either a new failure threshold or clearing it, not both.")
    if recoveries is not None and clear_recoveries:
        raise ValueError("Choose either a new recovery threshold or clearing it, not both.")
    if objective is not None and clear_objective:
        raise ValueError("Choose either a new objective or clearing it, not both.")
    if (url is None and timeout is None and deadline is None and not clear_deadline and alert_webhook is None
            and failures is None and not clear_failures and recoveries is None and not clear_recoveries
            and paused is None and objective is None and not clear_objective):
        raise ValueError(
            "Provide a URL, timeout, deadline, alert webhook, incident threshold, pause state, or objective to update.")
    if alert_webhook is not None:
        alert_webhook = validate_alert_webhook(alert_webhook)
    if url is not None:
        url = validate_url(url)
    if timeout is not None:
        timeout = validate_timeout(timeout)
    deadline = validate_deadline(deadline)
    if failures is not None:
        failures = validate_count("Failures", failures)
    if recoveries is not None:
        recoveries = validate_count("Recoveries", recoveries)
    if paused is not None:
        paused = validate_paused(paused)
    objective = validate_objective(objective)
    with connection:
        current = get_target(connection, name)
        new_url = current["url"] if url is None else url
        new_failures = None if clear_failures else current["failures"] if failures is None else failures
        new_recoveries = None if clear_recoveries else current["recoveries"] if recoveries is None else recoveries
        _require_agreement(connection, name, new_url, new_failures, new_recoveries)
        cursor = connection.execute(
            """UPDATE targets SET url = COALESCE(?, url), timeout = COALESCE(?, timeout),
               deadline = CASE WHEN ? THEN NULL ELSE COALESCE(?, deadline) END,
               alert_webhook = COALESCE(?, alert_webhook),
               failures = CASE WHEN ? THEN NULL ELSE COALESCE(?, failures) END,
               recoveries = CASE WHEN ? THEN NULL ELSE COALESCE(?, recoveries) END,
               paused = COALESCE(?, paused),
               objective = CASE WHEN ? THEN NULL ELSE COALESCE(?, objective) END
               WHERE name = ?""",
            (url, timeout, clear_deadline, deadline, alert_webhook,
             clear_failures, failures, clear_recoveries, recoveries,
             None if paused is None else int(paused), clear_objective, objective, name),
        )
        if cursor.rowcount == 0:
            raise ValueError(f"Target '{name}' does not exist.")
        target = get_target(connection, name)
    return target


def remove_target(connection: sqlite3.Connection, name: str) -> dict:
    """Delete a saved target's settings. Its past observations are kept."""
    with connection:
        cursor = connection.execute("DELETE FROM targets WHERE name = ?", (name,))
        if cursor.rowcount == 0:
            raise ValueError(f"Target '{name}' does not exist.")
    return {"removed": name}


def target_deadline(target: dict, override: float | None = None) -> float | None:
    # A deadline given for one run replaces the target's saved default.
    """Return the deadline for one run: the override if given, else the target's saved default."""
    return override if override is not None else target["deadline"]


def run_targets(connection: sqlite3.Connection, workers: int = 4,
                deadline: float | None = None) -> list[dict]:
    """Check every saved target that is not paused once, `workers` at a time, saving each result here."""
    if type(workers) is not int or not 1 <= workers <= 32:
        raise ValueError("Workers must be between 1 and 32.")
    deadline = validate_deadline(deadline)
    targets = list_targets(connection)
    for target in targets:
        validate_url(target["url"])
        validate_timeout(target["timeout"])
        validate_deadline(target["deadline"])
    targets = [target for target in targets if not target["paused"]]
    if not targets:
        return []
    pool = ThreadPoolExecutor(max_workers=workers)
    results = []
    try:
        pending = {
            pool.submit(probe, target["url"], target["timeout"], target_deadline(target, deadline)): target["name"]
            for target in targets
        }
        for future in as_completed(pending):
            result = future.result()
            identifier = save(connection, result)
            results.append({"target": pending[future], "id": identifier, **asdict(result)})
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
    return sorted(results, key=lambda row: row["target"])


def _now() -> datetime:
    """Return the current time in UTC. Tests replace this to pin a beat."""
    return datetime.now(timezone.utc)


def _database_path(connection: sqlite3.Connection) -> Path | None:
    """Return the main database file, or None when it is not a file."""
    for row in connection.execute("PRAGMA database_list"):
        if row["name"] == "main" and row["file"]:
            return Path(row["file"])
    return None


def _watch_lock_path(database: Path) -> Path:
    """Return the lock file beside `database`. The file holds nothing; the kernel lock does."""
    return Path(str(database) + ".watcher.lock")


class _OfdLock(ctypes.Structure):
    """Linux `struct flock` with 64-bit offsets. The layout's padding comes from ctypes."""

    _fields_ = (
        ("l_type", ctypes.c_short),
        ("l_whence", ctypes.c_short),
        ("l_start", ctypes.c_longlong),
        ("l_len", ctypes.c_longlong),
        ("l_pid", ctypes.c_int),
    )


def _ofd_available() -> bool:
    """Return whether this machine can place and query an open-file-description lock."""
    return hasattr(fcntl, "F_OFD_SETLK") and hasattr(fcntl, "F_OFD_GETLK")


def _ofd_bytes(lock_type: int) -> bytes:
    """Describe one whole-file lock. A length of 0 runs to the end of the file."""
    return bytes(_OfdLock(lock_type, os.SEEK_SET, 0, 0, 0))


def _try_watch_lock(database: Path):
    """Take the exclusive lock beside `database`, or return None when another process holds it.

    The returned file stays open until this watch exits. Closing it releases the lock,
    and so does the process exiting, including a kill. The file may be left behind.
    The lock is an open-file-description lock where the machine has one, so another
    container on this machine can see it. Otherwise it is a process-wide flock.
    """
    path = _watch_lock_path(database)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+b")
    try:
        if _ofd_available():
            fcntl.fcntl(handle.fileno(), fcntl.F_OFD_SETLK, _ofd_bytes(fcntl.F_WRLCK))
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        handle.close()
        # EAGAIN and EACCES both mean some other description already holds the lock.
        if error.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
            return None
        raise
    except Exception:
        handle.close()
        raise
    return handle


def _ofd_lock_held(fd: int) -> bool:
    """Return whether an exclusive lock on `fd`'s file would conflict. Does not place one.

    The descriptor must not be the one that holds the lock: a description does not
    conflict with itself.
    """
    reported = fcntl.fcntl(fd, fcntl.F_OFD_GETLK, _ofd_bytes(fcntl.F_WRLCK))
    return _OfdLock.from_buffer_copy(reported).l_type != fcntl.F_UNLCK


def _watch_lock_held(database: Path) -> bool | None:
    """Return whether some process holds the exclusive lock beside `database`.

    False when the lock file is absent or no exclusive lock is held on it.
    None when the file cannot be opened, or when this machine cannot ask without
    taking the lock, so a caller can leave the beat to decide. The ask opens the
    file on its own and does not create it. Another container on this machine can
    see a lock placed here.
    """
    path = _watch_lock_path(database)
    if not _ofd_available():
        return None if path.exists() else False
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_CLOEXEC", 0))
    except FileNotFoundError:
        return False
    except OSError:
        return None
    try:
        return _ofd_lock_held(descriptor)
    except OSError:
        return None
    finally:
        os.close(descriptor)


def _watch_lock_state(connection: sqlite3.Connection) -> bool | None:
    """Return the lock observation for this connection's database, or None if it is not a file."""
    database = _database_path(connection)
    if database is None:
        return None
    return _watch_lock_held(database)


def _watch_busy_message(connection: sqlite3.Connection) -> str:
    """Describe the watcher that holds the lock, when its beat can be read."""
    try:
        status = watcher_status(connection)
    except (ValueError, sqlite3.Error):
        status = None
    if status is not None and status["state"] == "running" and status["pid"]:
        return (f"A watcher is already running on this database (pid {status['pid']}, "
                f"quiet for {status['quiet_seconds']} seconds). "
                "Stop that process before starting another.")
    return "A watcher is already running on this database. Stop that process before starting another."


def _pulse_watcher(database: Path, stop: threading.Event, every: float) -> None:
    """Rewrite `beat_at` until `stop` is set. Uses its own connection, so the watcher keeps one thread.

    The first wait happens before the connection is opened, so a watch that ends
    sooner never opens a second one. A failure to write is retried next time;
    the row is left alone once it is no longer `running`.
    """
    connection = None
    try:
        while not stop.wait(every):
            if connection is None:
                try:
                    connection = connect(database)
                except sqlite3.Error:
                    continue
            try:
                with connection:
                    connection.execute(
                        "UPDATE watcher SET beat_at = ? WHERE id = 1 AND state = 'running'",
                        (_now().isoformat(),),
                    )
            except sqlite3.Error:
                connection.close()
                connection = None
    finally:
        if connection is not None:
            connection.close()


def _save_watcher(connection: sqlite3.Connection, *, state: str, phase: str, interval: float,
                  started_at: str, rounds: int, due_in: float | None) -> None:
    """Replace the single watcher row. `due_in` is the wait, measured from this beat."""
    beat_at = _now()
    due_at = None if due_in is None else (beat_at + timedelta(seconds=due_in)).isoformat()
    with connection:
        connection.execute(
            """INSERT INTO watcher (id, state, phase, interval, started_at, beat_at, rounds, due_at, pid)
               VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                   state = excluded.state, phase = excluded.phase, interval = excluded.interval,
                   started_at = excluded.started_at, beat_at = excluded.beat_at,
                   rounds = excluded.rounds, due_at = excluded.due_at, pid = excluded.pid""",
            (state, phase, interval, started_at, beat_at.isoformat(), rounds, due_at, os.getpid()),
        )


def _parse_time(value, field: str) -> datetime:
    """Return an aware timestamp, or raise ValueError if `field` is not one."""
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Watcher {field} must be a timestamp with a timezone.") from error
    if parsed.tzinfo is None:
        raise ValueError(f"Watcher {field} must be a timestamp with a timezone.")
    return parsed


def watcher_status(connection: sqlite3.Connection, now: datetime | None = None) -> dict:
    """Report the latest watcher beat, and whether a wait or the beat itself has passed.

    `now` defaults to the current time. A database no watcher has written reads as
    `absent`. `late` is true only while `waiting` after `due_at`. `stale` is true
    when a running watcher has been quiet for `STALE_AFTER` seconds. `pid` is the
    process that wrote the row, or null when that row predates pids. `locked` is
    whether some process holds the exclusive lock beside the database: false when
    the file is absent or the lock is not held, and null when that cannot be told.
    The read does not take the lock or create the file. Another container on this
    machine can see it.
    """
    locked = _watch_lock_state(connection)
    if now is None:
        now = _now()
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise ValueError("Watcher time must include a timezone.")
    row = connection.execute(
        "SELECT state, phase, interval, started_at, beat_at, rounds, due_at, pid FROM watcher WHERE id = 1"
    ).fetchone()
    if row is None:
        return {"state": "absent", "phase": None, "interval": None, "started_at": None, "beat_at": None,
                "rounds": None, "due_at": None, "late": False, "stale": False, "quiet_seconds": None,
                "pid": None, "locked": locked}
    beat_at = _parse_time(row["beat_at"], "beat_at")
    _parse_time(row["started_at"], "started_at")
    if row["state"] not in ("running", "stopped") or row["phase"] not in ("checking", "waiting", "stopped"):
        raise ValueError("Watcher state must be running or stopped.")
    if (row["state"] == "stopped") != (row["phase"] == "stopped"):
        raise ValueError("A stopped watcher must be in the stopped phase.")
    pid = row["pid"]
    if pid is not None and (type(pid) is not int or pid <= 0):
        raise ValueError("Watcher pid must be a positive integer.")
    due_at = row["due_at"]
    late = False
    if row["phase"] == "waiting":
        if due_at is None:
            raise ValueError("A waiting watcher must have a due time.")
        late = now > _parse_time(due_at, "due_at")
    elif due_at is not None:
        raise ValueError("Only a waiting watcher has a due time.")
    quiet = (now - beat_at).total_seconds()
    quiet_seconds = 0 if quiet < 0 else int(quiet)
    return {
        "state": row["state"], "phase": row["phase"], "interval": row["interval"],
        "started_at": row["started_at"], "beat_at": row["beat_at"], "rounds": row["rounds"],
        "due_at": due_at, "late": late, "stale": row["state"] == "running" and quiet_seconds >= STALE_AFTER,
        "quiet_seconds": quiet_seconds, "pid": pid, "locked": locked,
    }


def watcher_health(connection: sqlite3.Connection, now: datetime | None = None) -> dict:
    """Say whether a watcher is running, still beating, and still holding its lock.

    `ok` is true only when it is running and not stale, and `locked` is not false.
    A lock this machine cannot see (`locked` null) leaves the decision to the beat.
    A fresh beat whose lock is gone is not ok: a kill releases the lock without
    writing `stopped`, and the row can stay fresh for `STALE_AFTER` seconds.
    A wait past `due_at` stays ok while the beat is fresh and the lock is held.
    That is `late` on `watcher_status`: the next round is overdue, and the process
    is still there. `now` is passed through to `watcher_status`.
    """
    status = watcher_status(connection, now)
    return {
        "ok": status["state"] == "running" and not status["stale"] and status["locked"] is not False,
        "state": status["state"],
        "stale": status["stale"],
        "quiet_seconds": status["quiet_seconds"],
        "locked": status["locked"],
    }


def watch_targets(connection: sqlite3.Connection, *, interval: float = 30.0,
                  count: int | None = None, workers: int = 4, deadline: float | None = None,
                  pulse_every: float = PULSE_EVERY):
    """Yield one batch of results per round, waiting `interval` seconds between rounds.

    Paused targets are left out of each round. The watcher stops when no targets
    remain, and keeps waiting while every remaining target is paused. Starting a
    round, finishing its checks, waiting, and exiting each replace the heartbeat
    that `watcher_status` reads. Until this generator finishes, a second connection
    rewrites `beat_at` every `pulse_every` seconds and leaves the rest of the row
    alone, including through a check, the alert delivery after a yield, and the wait.
    For that whole span it also holds an exclusive lock on a file beside the
    database, so a second watch raises ValueError instead of replacing the row.
    Closing the generator releases the lock. A kill releases it too.
    """
    if (isinstance(interval, bool) or not isinstance(interval, (int, float))
            or not math.isfinite(interval) or not 1 <= interval <= 86400):
        raise ValueError("Interval must be between 1 and 86400 seconds.")
    if count is not None and (type(count) is not int or count < 1):
        raise ValueError("Count must be a positive integer.")
    if type(workers) is not int or not 1 <= workers <= 32:
        raise ValueError("Workers must be between 1 and 32.")
    if (isinstance(pulse_every, bool) or not isinstance(pulse_every, (int, float))
            or not math.isfinite(pulse_every) or not 0 < pulse_every <= PULSE_EVERY):
        raise ValueError(f"Pulse interval must be greater than 0 and at most {PULSE_EVERY:g} seconds.")
    deadline = validate_deadline(deadline)
    if not _WATCH_LOCK.acquire(blocking=False):
        raise ValueError("A watcher is already running in this process.")
    lock = None
    try:
        started_at = _now().isoformat()
        rounds = 0
        running = False
        stop = threading.Event()
        pulse = None
        database = _database_path(connection)

        def beat(state: str, phase: str, due_in: float | None = None) -> None:
            _save_watcher(connection, state=state, phase=phase, interval=interval,
                          started_at=started_at, rounds=rounds, due_in=due_in)

        try:
            # Take the lock before the first beat, so a watcher that cannot start
            # does not replace a row another process still owns.
            if database is not None:
                lock = _try_watch_lock(database)
                if lock is None:
                    raise ValueError(_watch_busy_message(connection))
            beat("running", "checking")
            running = True
            if database is not None:
                pulse = threading.Thread(target=_pulse_watcher, args=(database, stop, pulse_every),
                                         name="watcher-pulse", daemon=True)
                pulse.start()
            while True:
                # Stop only when nothing is saved. A round that checks nothing because every
                # target is paused still waits, so unpausing one is picked up next round.
                remaining = list_targets(connection)
                results = run_targets(connection, workers, deadline)
                rounds += 1
                # Move the beat to the end of the checks. Alerts run after the yield, still
                # `checking`, because a delivery has no promised end. The pulse keeps
                # `beat_at` moving through both, and through the wait.
                beat("running", "checking")
                yield {"cycle": rounds, "results": results}
                if not remaining or (count is not None and rounds >= count):
                    return
                beat("running", "waiting", interval)
                sleep(interval)
                beat("running", "checking")
        finally:
            # Any exit Python unwinds (the count, no targets left, Ctrl+C, SIGTERM, an
            # error) is a stop. A kill that does not unwind leaves the last beat in place
            # and the kernel releases the lock. The pulse only rewrites a running row,
            # so this stopped beat stays put. Release the lock only after that write,
            # so a new watch cannot start and then be marked stopped by this one.
            if running:
                try:
                    beat("stopped", "stopped")
                except sqlite3.Error:
                    pass
            stop.set()
            if pulse is not None:
                pulse.join(timeout=pulse_every + 5)
            if lock is not None:
                lock.close()
    finally:
        _WATCH_LOCK.release()


class ShutdownRequested(BaseException):
    """Raised from the SIGTERM handler to stop the command cleanly."""


def terminate(signum, frame):
    """SIGTERM handler that turns the signal into `ShutdownRequested`."""
    raise ShutdownRequested()


def url_argument(value: str) -> str:
    """Validate a URL option, letting argparse show the reason it was rejected."""
    try:
        return validate_url(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    root = argparse.ArgumentParser(description="Check HTTP endpoints and keep a local history.")
    root.add_argument("--database", type=Path, default=DEFAULT_DATABASE,
                      help="SQLite file to use (default: .local/checks.sqlite3 next to monitor.py)")
    commands = root.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="Check a URL once and save the result")
    check.add_argument("url")
    check.add_argument("--timeout", type=float, default=5.0, help="Socket timeout in seconds (default: 5)")
    check.add_argument("--deadline", type=float, help="Give up on the whole request after this many seconds")
    listing = commands.add_parser("history", help="Show recent saved checks as JSON")
    listing.add_argument("--limit", type=int, default=20, help="Checks to show, 1–1000 (default: 20)")
    listing.add_argument("--url", help="Only show checks for this exact URL")
    summary = commands.add_parser("summary", help="Summarize saved checks per endpoint without making requests")
    summary.add_argument("--last", type=int, default=100, help="Recent checks per URL, 1–10000 (default: 100)")
    summary_target = summary.add_mutually_exclusive_group()
    summary_target.add_argument("--url", help="Only summarize this exact URL")
    summary_target.add_argument("--target", help="Summarize the URL currently saved for this target name")
    summary.add_argument("--state", choices=("up", "down"),
                         help="Only include endpoints whose latest saved check has this state")
    summary.add_argument("--slow-ms", type=int, metavar="MS",
                         help="Count successful checks that took at least this many milliseconds, 1–60000")
    add = commands.add_parser("add", help="Save a named target without making a request")
    add.add_argument("name")
    add.add_argument("url")
    add.add_argument("--timeout", type=float, default=5.0, help="Socket timeout in seconds (default: 5)")
    add.add_argument("--deadline", type=float, help="Default whole-request limit for this target's runs")
    add.add_argument("--alert-webhook", default=routing.DEFAULT, metavar="default|none|URL",
                     help="Where this target's alerts go: the watcher's webhook (default), nowhere, or this URL")
    add.add_argument("--failures", type=int,
                     help="Consecutive failures before this target's incidents open (default: 2)")
    add.add_argument("--recoveries", type=int,
                     help="Consecutive successes before this target's incidents resolve (default: 2)")
    add.add_argument("--paused", action="store_true",
                     help="Save the target paused, so watch and run-all skip it")
    add.add_argument("--objective", type=float, metavar="PERCENT", help="Uptime objective, such as 99.9")
    update = commands.add_parser(
        "update", help="Change a saved target's URL, timeout, deadline, alert webhook, thresholds, pause state, "
                       "or objective")
    update.add_argument("name")
    update.add_argument("--url", help="Save a new URL")
    update.add_argument("--timeout", type=float, help="Save a new socket timeout")
    update_deadline = update.add_mutually_exclusive_group()
    update_deadline.add_argument("--deadline", type=float, help="Save a new default deadline")
    update_deadline.add_argument("--no-deadline", action="store_true", help="Clear the saved deadline")
    update.add_argument("--alert-webhook", metavar="default|none|URL", help="Save where this target's alerts go")
    update_failures = update.add_mutually_exclusive_group()
    update_failures.add_argument("--failures", type=int, help="Save how many consecutive failures open an incident")
    update_failures.add_argument("--no-failures", action="store_true", help="Use the default of 2 consecutive failures")
    update_recoveries = update.add_mutually_exclusive_group()
    update_recoveries.add_argument("--recoveries", type=int,
                                   help="Save how many consecutive successes resolve an incident")
    update_recoveries.add_argument("--no-recoveries", action="store_true",
                                   help="Use the default of 2 consecutive successes")
    update_pause = update.add_mutually_exclusive_group()
    update_pause.add_argument("--pause", action="store_true",
                              help="Skip this target in watch and run-all until it is unpaused")
    update_pause.add_argument("--unpause", action="store_true",
                              help="Check this target in watch and run-all again")
    update_objective = update.add_mutually_exclusive_group()
    update_objective.add_argument("--objective", type=float, metavar="PERCENT", help="Save a new uptime objective")
    update_objective.add_argument("--no-objective", action="store_true", help="Clear the saved objective")
    commands.add_parser("targets", help="List saved targets")
    remove = commands.add_parser("remove", help="Remove a saved target without deleting its history")
    remove.add_argument("name")
    prune = commands.add_parser("prune", help="Delete old checks, keeping what later incidents and alerts need")
    prune.add_argument("--keep-days", type=int, required=True, help="Days of checks to keep, 1–36500")
    prune.add_argument("--dry-run", action="store_true", help="Report what would be deleted without deleting it")
    backup = commands.add_parser("backup", help="Copy the live database to a standalone SQLite file")
    backup.add_argument("destination", type=Path, metavar="DEST", help="File to write the backup to")
    backup.add_argument("--force", action="store_true", help="Overwrite DEST if it already exists")
    run = commands.add_parser("run", help="Check one saved target and record the result, including when it is paused")
    run.add_argument("name")
    run.add_argument("--deadline", type=float, help="Override the target's saved deadline for this run")
    batch = commands.add_parser("run-all", help="Check saved targets that are not paused, with bounded concurrency")
    batch.add_argument("--workers", type=int, default=4, help="Concurrent requests, 1–32 (default: 4)")
    batch.add_argument("--deadline", type=float, help="Per-request limit for every target, overriding saved deadlines")
    watch = commands.add_parser(
        "watch", help="Repeat checks of targets that are not paused; one watcher per database")
    watch.add_argument("--workers", type=int, default=4, help="Concurrent requests, 1–32 (default: 4)")
    watch.add_argument("--interval", type=float, default=30.0, help="Seconds to wait after each batch")
    watch.add_argument("--count", type=int, help="Number of batches; omit to keep watching")
    watch.add_argument("--deadline", type=float, help="Per-request limit for every target, overriding saved deadlines")
    watch.add_argument("--alert-webhook", type=url_argument,
                       help="POST incident openings and resolutions to this URL, unless a target sets its own")
    watch.add_argument("--skip-resolved", action="store_true",
                       help="Skip incidents that resolved before their opening was sent, sending neither event")
    watch.add_argument("--max-backoff", type=float, metavar="SECONDS",
                       help="Wait before retrying a failing webhook: one interval, doubling per failure up to this")
    alert_log = commands.add_parser("alerts", help="Show sent and skipped alerts as JSON")
    alert_log.add_argument("--limit", type=int, default=20, help="Alerts to show, 1–1000 (default: 20)")
    alert_log.add_argument("--pending", action="store_true",
                           help="Show events the next alerting watcher will send instead, oldest first")
    alert_log.add_argument("--skip-resolved", action="store_true",
                           help="With --pending, leave out incidents a watcher with --skip-resolved would skip")
    commands.add_parser("webhooks", help="Show each alert webhook's last success, last failure, and queued alerts")
    commands.add_parser("watcher", help="Show whether the watcher is checking, waiting, late, stale, or stopped")
    commands.add_parser("health", help="Exit 0 when the watcher is running, not stale, and holding its lock")
    incidents = commands.add_parser("incidents", help="Report incidents from saved checks")
    incidents.add_argument("--url", type=url_argument, help="Only report this exact URL")
    incidents.add_argument("--state", choices=("open", "resolved"), help="Only report open or resolved incidents")
    incidents.add_argument("--limit", type=int, default=20, help="Incidents to show, 1–1000 (default: 20)")
    incidents.add_argument("--failures", type=int, help="Reinterpret every URL with this many consecutive failures, "
                           "ignoring saved thresholds")
    incidents.add_argument("--recoveries", type=int, help="Reinterpret every URL with this many consecutive successes, "
                           "ignoring saved thresholds")
    availability = commands.add_parser("uptime", help="Bound each URL's downtime and uptime over a recent window")
    availability_target = availability.add_mutually_exclusive_group()
    availability_target.add_argument("--url", type=url_argument, help="Only report this exact URL")
    availability_target.add_argument("--target", help="Report the URL currently saved for this target name")
    availability.add_argument("--hours", type=int, default=24, help="Window length in hours, 1–8784 (default: 24)")
    availability.add_argument("--until", metavar="TIMESTAMP",
                              help="End the window at this ISO 8601 time with a timezone (default: now)")
    availability.add_argument("--max-gap", type=int, default=300,
                              help="Seconds between checks after which the time between is unobserved (default: 300)")
    availability.add_argument("--failures", type=int, help="Reinterpret every URL with this many consecutive failures, "
                              "ignoring saved thresholds")
    availability.add_argument("--recoveries", type=int, help="Reinterpret every URL with this many consecutive "
                              "successes, ignoring saved thresholds")
    availability.add_argument("--objective", type=float, metavar="PERCENT",
                              help="Judge every URL against this objective instead of its targets' saved ones")
    availability.add_argument("--status", choices=uptime.STATUSES,
                              help="Only report URLs whose objective has this status")
    serve = commands.add_parser("serve", help="Serve a dashboard and read-only JSON API for saved results")
    serve.add_argument("--host", default="127.0.0.1", help="Address to listen on (default: 127.0.0.1)")
    serve.add_argument("--port", type=int, default=8080, help="Port to listen on, 0 for any free port (default: 8080)")
    return root


def serve(database: Path, host: str, port: int) -> None:
    """Serve the dashboard and read-only API until interrupted."""
    if type(port) is not int or not 0 <= port <= 65535:
        raise ValueError("Port must be between 0 and 65535.")
    # Create or upgrade the database once so every request can open it read-only.
    connect(database).close()
    with api.make_server(database, host, port, sys.modules[__name__]) as server:
        print(f"Serving dashboard and read-only API on http://{host}:{server.server_port}", file=sys.stderr, flush=True)
        server.serve_forever()


def main(argv: list[str] | None = None) -> int:
    """Run one command and return its exit code."""
    args = parser().parse_args(argv)
    try:
        if args.command == "backup":
            print(json.dumps(backup_database(args.database, args.destination, force=args.force), indent=2))
            return 0
        if args.command == "serve":
            serve(args.database, args.host, args.port)
            return 0
        with closing(connect(args.database)) as connection:
            if args.command == "watch":
                for option, given in (("--skip-resolved", args.skip_resolved),
                                      ("--max-backoff", args.max_backoff is not None)):
                    if given and args.alert_webhook is None and not routing.has_webhooks(connection):
                        raise ValueError(f"{option} only applies to alerts, so it needs --alert-webhook "
                                         "or a target with its own webhook.")
                backoff = None
                if args.max_backoff is not None:
                    backoff = webhooks.Backoff(args.interval, args.max_backoff)
                alert = alerts.Alerter(connection, args.alert_webhook, skip_resolved=args.skip_resolved,
                                       backoff=backoff)
                alert()
                failed = False
                for batch in watch_targets(connection, interval=args.interval, count=args.count,
                                           workers=args.workers, deadline=args.deadline):
                    failed = failed or any(row["state"] == "down" for row in batch["results"])
                    print(json.dumps(batch), flush=True)
                    alert()
                return 1 if failed else 0
            if args.command == "alerts":
                listed = alerts.list_alerts(connection, args.limit, pending=args.pending,
                                            skip_resolved=args.skip_resolved)
                print(json.dumps(listed, indent=2))
                return 0
            if args.command == "webhooks":
                print(json.dumps(alerts.webhook_health(connection), indent=2))
                return 0
            if args.command == "watcher":
                print(json.dumps(watcher_status(connection), indent=2))
                return 0
            if args.command == "health":
                report = watcher_health(connection)
                print(json.dumps(report, indent=2))
                return 0 if report["ok"] else 1
            if args.command == "incidents":
                results = list_incidents(
                    connection, url=args.url, state=args.state, limit=args.limit,
                    failures=args.failures, recoveries=args.recoveries,
                )
                print(json.dumps(results, indent=2))
                return 0
            if args.command == "uptime":
                url = get_target(connection, args.target)["url"] if args.target is not None else args.url
                report = uptime.uptime_report(
                    connection, url=url, hours=args.hours, until=args.until, max_gap=args.max_gap,
                    failures=args.failures, recoveries=args.recoveries, objective=args.objective,
                    status=args.status)
                print(json.dumps(report, indent=2))
                return 1 if any(row["objective_status"] == "missed" for row in report) else 0
            if args.command == "history":
                print(json.dumps(history(connection, args.limit, args.url), indent=2))
                return 0
            if args.command == "summary":
                url = get_target(connection, args.target)["url"] if args.target is not None else args.url
                rows = summarize(connection, args.last, url, state=args.state, slow_ms=args.slow_ms)
                print(json.dumps(rows, indent=2))
                return 0
            if args.command == "add":
                target = add_target(connection, args.name, args.url, args.timeout, args.deadline,
                                    args.alert_webhook, args.failures, args.recoveries, args.paused,
                                    args.objective)
                print(json.dumps(target, indent=2))
                return 0
            if args.command == "targets":
                print(json.dumps(list_targets(connection), indent=2))
                return 0
            if args.command == "update":
                if args.pause:
                    paused = True
                elif args.unpause:
                    paused = False
                else:
                    paused = None
                target = update_target(connection, args.name, url=args.url, timeout=args.timeout,
                                       deadline=args.deadline, clear_deadline=args.no_deadline,
                                       alert_webhook=args.alert_webhook,
                                       failures=args.failures, clear_failures=args.no_failures,
                                       recoveries=args.recoveries, clear_recoveries=args.no_recoveries,
                                       paused=paused, objective=args.objective,
                                       clear_objective=args.no_objective)
                print(json.dumps(target, indent=2))
                return 0
            if args.command == "remove":
                print(json.dumps(remove_target(connection, args.name), indent=2))
                return 0
            if args.command == "prune":
                print(json.dumps(retention.prune(connection, args.keep_days, dry_run=args.dry_run), indent=2))
                return 0
            if args.command == "run-all":
                results = run_targets(connection, args.workers, args.deadline)
                print(json.dumps(results, indent=2))
                return 1 if any(row["state"] == "down" for row in results) else 0
            if args.command == "run":
                target = get_target(connection, args.name)
                result = probe(target["url"], target["timeout"], target_deadline(target, args.deadline))
            else:
                result = probe(args.url, args.timeout, args.deadline)
            identifier = save(connection, result)
            print(json.dumps({"id": identifier, **asdict(result)}, indent=2))
            return 0 if result.state == "up" else 1
    except (ValueError, OSError, sqlite3.Error) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 2
    except ShutdownRequested:
        print("Stopped.", file=sys.stderr)
        return 143
    except KeyboardInterrupt:
        print("\nCancelled.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
