"""Build the image and check the watcher, alerts, API, and dashboard end to end with Docker Compose."""

from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import quote
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def main():
    project = f"monitor-smoke-{uuid4().hex[:12]}"
    environment = {**os.environ, "MONITOR_IMAGE": f"uptime-monitor-smoke:{project}"}
    compose = ["docker", "compose", "--project-name", project, "--file", str(ROOT / "compose.yml"),
               "--file", str(ROOT / "tests" / "compose.smoke.yml")]

    def run(arguments, expected=0, timeout=120):
        result = subprocess.run(compose + arguments, cwd=ROOT, env=environment,
                                text=True, capture_output=True, timeout=timeout)
        if result.returncode != expected:
            raise RuntimeError(f"{arguments}: expected exit {expected}, got {result.returncode}\n"
                               f"{result.stdout}\n{result.stderr}")
        return result.stdout

    def command(*arguments, expected=0):
        return run(["run", "--rm", "--no-deps", "monitor", *arguments], expected)

    try:
        print("Building the monitor image...", flush=True)
        run(["build", "monitor"], timeout=300)
        run(["up", "--detach", "--wait", "--wait-timeout", "30", "fixture"])
        uid = run(["run", "--rm", "--no-deps", "--entrypoint", "id", "monitor", "-u"]).strip()
        assert uid == "10001", uid
        command("add", "service", "http://fixture:8000/service", "--timeout", "2")
        webhook = "http://fixture:8000/webhook"
        output = command("watch", "--interval", "1", "--count", "4", "--alert-webhook", webhook, expected=1)
        batches = [json.loads(line) for line in output.splitlines()]
        assert [batch["cycle"] for batch in batches] == [1, 2, 3, 4], batches
        assert [batch["results"][0]["state"] for batch in batches] == ["down", "down", "up", "up"], batches
        incident, = json.loads(command("incidents"))
        assert incident["state"] == "resolved", incident
        assert incident["failed_checks"] == 2, incident
        assert incident["resolution_check_id"] == batches[-1]["results"][0]["id"], incident
        # History starts with the outage, so its start (and the longest it could have lasted) is unknown.
        assert incident["previous_success_at"] is None and incident["max_downtime_seconds"] is None, incident
        assert incident["min_downtime_seconds"] >= 1, incident
        assert incident["recovery_started_at"] == batches[2]["results"][0]["checked_at"], incident
        # Nothing was checked before the first round, so almost the whole hour could have been down.
        until = batches[-1]["results"][0]["checked_at"]
        command("update", "service", "--objective", "99")
        availability, = json.loads(command("uptime", "--target", "service", "--hours", "1", "--until", until))
        assert (availability["checks"], availability["incidents"]) == (4, 1), availability
        assert availability["min_downtime_seconds"] == incident["min_downtime_seconds"], availability
        assert 3500 < availability["unobserved_seconds"] < availability["max_downtime_seconds"], availability
        assert availability["min_uptime_percent"] < 1 and 99 < availability["max_uptime_percent"] < 100, availability
        # The unchecked hour could have spent the 36-second budget, but the incident alone didn't.
        assert (availability["objective_percent"], availability["budget_seconds"]) == (99, 36), availability
        assert availability["objective_status"] == "uncertain", availability
        strict, = json.loads(command("uptime", "--target", "service", "--hours", "1", "--until", until,
                                     "--objective", "99.99", expected=1))
        assert strict["objective_status"] == "missed" and strict["max_budget_left_seconds"] < 0, strict
        assert len(json.loads(command("history"))) == 4
        summary, = json.loads(command("summary", "--url", "http://fixture:8000/service"))
        assert (summary["stored_checks"], summary["up_checks"], summary["down_checks"]) == (4, 2, 2), summary
        assert summary["latest_state"] == "up" and summary["latest_error"] is None, summary
        recent, = json.loads(command("summary", "--last", "2"))
        assert recent["sampled_checks"] == 2 and recent["down_checks"] == 0, recent
        assert recent["stored_checks"] == 4, recent
        assert recent["up_min_latency_ms"] <= recent["up_avg_latency_ms"] <= recent["up_max_latency_ms"], recent
        assert len(json.loads(command("history"))) == 4
        print("Failure, recovery, and persistence across containers passed.", flush=True)

        command("watch", "--interval", "1", "--count", "1", "--alert-webhook", webhook)
        received = json.loads(run(["exec", "-T", "fixture", "python", "-c", "import urllib.request; "
                                   "print(urllib.request.urlopen('http://127.0.0.1:8000/alerts').read().decode())"]))
        assert [(alert["event"], alert["url"]) for alert in received] == [
            ("opened", "http://fixture:8000/service"), ("resolved", "http://fixture:8000/service")], received
        assert received[1]["incident"]["resolution_check_id"] == incident["resolution_check_id"], received
        logged = json.loads(command("alerts"))
        assert [(row["event"], row["status"]) for row in logged] == [("resolved", "sent"), ("opened", "sent")], logged
        keys = [alert["idempotency_key"] for alert in received]
        assert keys == [alert["header_key"] for alert in received] and len(set(keys)) == 2, received
        assert [row["idempotency_key"] for row in logged] == keys[::-1], logged
        print("Webhook alerts sent once across restarts, with matching keys, passed.", flush=True)

        run(["up", "--detach", "--no-deps", "monitor"])
        deadline = time.monotonic() + 20
        while True:
            logs = run(["logs", "--no-log-prefix", "monitor"])
            if '"cycle": 1' in logs:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Watcher did not produce its first batch: {logs}")
            time.sleep(0.2)
        alive = json.loads(command("health"))
        assert alive["ok"] is True and alive["state"] == "running" and alive["stale"] is False, alive
        assert alive["locked"] is True, alive
        assert isinstance(alive["quiet_seconds"], int) and alive["quiet_seconds"] < 15, alive
        print("Watcher health while running passed.", flush=True)
        # This container shares the volume, so the lock the service holds must keep it out.
        command("watch", "--interval", "30", "--count", "1", expected=2)
        still = json.loads(command("health"))
        assert still["ok"] is True and still["state"] == "running" and still["stale"] is False, still
        assert still["locked"] is True, still
        print("A second watch is refused while the first holds the lock.", flush=True)
        run(["stop", "--timeout", "5", "monitor"])
        container = run(["ps", "--all", "--quiet", "monitor"]).strip()
        inspected = subprocess.run(["docker", "inspect", container], text=True, capture_output=True,
                                   check=True, timeout=30)
        state = json.loads(inspected.stdout)[0]["State"]
        assert state["ExitCode"] == 143 and not state["Running"], state
        assert len(json.loads(command("history"))) == 6
        assert json.loads(command("incidents")) == [incident]
        print("SIGTERM shutdown and saved history passed.", flush=True)

        # The fixture serves one request at a time, so this runs after the watcher checks.
        slow = json.loads(command("check", "http://fixture:8000/slow", "--timeout", "10", "--deadline", "1",
                                  expected=1))
        assert slow["error"] == "deadline_exceeded" and slow["latency_ms"] < 3000, slow
        print("Request deadline passed.", flush=True)

        run(["run", "--detach", "--no-deps", "--name", f"{project}-api", "monitor",
             "serve", "--host", "0.0.0.0", "--port", "8080"])
        fetch = ("import json, sys, time, urllib.request, urllib.error\n"
                 "for attempt in range(50):\n"
                 "    try:\n"
                 "        response = urllib.request.urlopen(sys.argv[1], timeout=2)\n"
                 "        break\n"
                 "    except urllib.error.URLError:\n"
                 "        time.sleep(0.2)\n"
                 "print(response.read().decode())")
        api = f"http://{project}-api:8080/api"
        served, = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/summary?target=service"]))
        assert (served["stored_checks"], served["latest_state"]) == (6, "up"), served
        assert json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/incidents"])) == [incident]
        window = f"/uptime?target=service&hours=1&until={quote(until, safe='')}"
        assert json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + window])) == [availability]
        page = run(["exec", "-T", "fixture", "python", "-c", fetch, f"http://{project}-api:8080/"])
        assert "<title>Uptime Monitor</title>" in page and "/api/summary" in page and "/api/watcher" in page, page[:200]
        assert len(json.loads(command("history", "--limit", "100"))) == 7
        print("Read-only API and dashboard passed.", flush=True)

        # An incident that opens while no alerting watcher runs is sent when the next one starts.
        command("add", "missing", "http://fixture:8000/missing", "--timeout", "2")
        command("run", "missing", expected=1)
        command("run", "missing", expected=1)
        pending, = json.loads(command("alerts", "--pending"))
        assert (pending["event"], pending["url"]) == ("opened", "http://fixture:8000/missing"), pending
        command("watch", "--interval", "1", "--count", "1", "--alert-webhook", webhook, expected=1)
        received = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, "http://127.0.0.1:8000/alerts"]))
        assert [(alert["event"], alert["url"]) for alert in received[2:]] == [
            ("opened", "http://fixture:8000/missing")], received
        assert received[2]["incident"] == pending["incident"], received
        assert received[2]["idempotency_key"] == received[2]["header_key"] == pending["idempotency_key"], received
        assert json.loads(command("alerts", "--pending")) == []
        print("Alerts missed while no watcher was running passed.", flush=True)

        # An incident that opens and resolves while no watcher runs is skipped with --skip-resolved.
        command("add", "blip", "http://fixture:8000/blip", "--timeout", "2")
        for expected in (1, 1, 0, 0):
            command("run", "blip", expected=expected)
        assert [row["event"] for row in json.loads(command("alerts", "--pending"))] == ["opened", "resolved"]
        assert json.loads(command("alerts", "--pending", "--skip-resolved")) == []
        command("watch", "--interval", "1", "--count", "1", "--alert-webhook", webhook, "--skip-resolved", expected=1)
        received = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, "http://127.0.0.1:8000/alerts"]))
        assert len(received) == 3, received
        logged = json.loads(command("alerts", "--limit", "2"))
        assert [(row["event"], row["status"]) for row in logged] == [("resolved", "skipped"), ("opened", "skipped")]
        assert {row["url"] for row in logged} == {"http://fixture:8000/blip"}, logged
        assert json.loads(command("alerts", "--pending")) == []
        print("Skipping incidents that resolved before a watcher started passed.", flush=True)

        # A target with its own webhook alerts there even from a watcher without one; a muted target never does.
        command("add", "team", "http://fixture:8000/team", "--timeout", "2",
                "--alert-webhook", "http://fixture:8000/team-webhook")
        command("add", "quiet", "http://fixture:8000/quiet", "--timeout", "2", "--alert-webhook", "none")
        command("watch", "--interval", "1", "--count", "2", expected=1)
        received = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, "http://127.0.0.1:8000/alerts"]))
        assert [(alert["event"], alert["url"], alert["path"]) for alert in received[3:]] == [
            ("opened", "http://fixture:8000/team", "/team-webhook")], received
        assert {alert["path"] for alert in received[:3]} == {"/webhook"}, received
        assert received[3]["idempotency_key"] == received[3]["header_key"], received
        logged = {row["url"]: row["status"] for row in json.loads(command("alerts", "--limit", "2"))}
        assert logged == {"http://fixture:8000/team": "sent", "http://fixture:8000/quiet": "skipped"}, logged
        served = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/targets"]))
        routes = {target["name"]: target["alert_webhook"] for target in served}
        assert (routes["team"], routes["quiet"], routes["service"]) == ("webhook", "none", "default"), routes
        print("Per-target alert routing passed.", flush=True)

        # A webhook that refuses alerts shows as failing with its queue, beside the ones that work.
        command("add", "broken", "http://fixture:8000/gone", "--timeout", "2",
                "--alert-webhook", "http://fixture:8000/broken-webhook")
        command("watch", "--interval", "1", "--count", "2", expected=1)
        health = {row["route"]: row for row in json.loads(command("webhooks"))}
        broken = health["http://fixture:8000/broken-webhook"]
        assert (broken["state"], broken["pending"], broken["targets"]) == ("failing", 1, ["broken"]), broken
        assert (broken["last_error"], broken["consecutive_failures"], broken["last_success_at"]) == (
            "http_404", 1, None), broken
        team = health["http://fixture:8000/team-webhook"]
        assert (team["state"], team["pending"], team["consecutive_failures"]) == ("ok", 0, 0), team
        assert health["default"]["state"] == "ok" and health["default"]["pending"] == 0, health["default"]
        served = run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/webhooks"])
        assert "broken-webhook" not in served and "team-webhook" not in served, served
        assert [(row["route"], row["host"], row["state"]) for row in json.loads(served)] == [
            ("default", None, "ok"), ("webhook", "fixture", "failing"), ("webhook", "fixture", "ok")], served
        print("Webhook health report passed.", flush=True)

        # With --max-backoff the starting watcher tries the failing webhook once, then leaves it for
        # two intervals (4 seconds), so neither of the two rounds inside that wait tries it again.
        command("watch", "--interval", "2", "--count", "2", "--max-backoff", "60", expected=1)
        broken, = [row for row in json.loads(command("webhooks"))
                   if row["route"] == "http://fixture:8000/broken-webhook"]
        assert (broken["consecutive_failures"], broken["pending"]) == (2, 1), broken
        waited = (datetime.fromisoformat(broken["retry_at"]) - datetime.fromisoformat(broken["last_failure_at"]))
        assert waited.total_seconds() == 4, broken
        command("watch", "--interval", "1", "--count", "1", expected=1)
        broken, = [row for row in json.loads(command("webhooks"))
                   if row["route"] == "http://fixture:8000/broken-webhook"]
        assert (broken["consecutive_failures"], broken["retry_at"]) == (4, None), broken
        print("Webhook backoff passed.", flush=True)

        # One failed check opens an incident for a target that asked for that, and not for one that
        # left the default of 2. The report, the pending alert, and the API all show that reading.
        # Clearing the override removes the incident from the report and from the alerts still queued.
        command("add", "touchy", "http://fixture:8000/touchy", "--timeout", "2", "--failures", "1")
        command("add", "steady", "http://fixture:8000/steady", "--timeout", "2")
        command("run", "touchy", expected=1)
        command("run", "steady", expected=1)
        touchy, = json.loads(command("incidents", "--url", "http://fixture:8000/touchy"))
        assert (touchy["state"], touchy["failures"], touchy["recoveries"], touchy["failed_checks"]) == (
            "open", 1, 2, 1), touchy
        assert json.loads(command("incidents", "--url", "http://fixture:8000/steady")) == []
        waiting = [row for row in json.loads(command("alerts", "--pending")) if row["url"] == touchy["url"]]
        assert len(waiting) == 1 and waiting[0]["incident"] == touchy, waiting
        assert all(row["url"] != "http://fixture:8000/steady" for row in json.loads(command("alerts", "--pending")))
        served = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/targets"]))
        by_name = {row["name"]: (row["failures"], row["recoveries"]) for row in served}
        assert (by_name["touchy"], by_name["steady"]) == ((1, None), (None, None)), by_name
        command("update", "touchy", "--no-failures")
        assert json.loads(command("incidents", "--url", "http://fixture:8000/touchy")) == []
        assert all(row["url"] != touchy["url"] for row in json.loads(command("alerts", "--pending")))
        listed = {row["name"]: row["failures"] for row in json.loads(command("targets"))}
        assert listed["touchy"] is None, listed
        print("Per-target incident thresholds passed.", flush=True)

        # A paused target is left out of watch and run-all, and run still checks it.
        # Unpausing puts it back in the next round. The check made while it was paused stays.
        hold = "http://fixture:8000/hold"
        added = json.loads(command("add", "hold", hold, "--timeout", "2", "--paused"))
        assert added["paused"] is True and added["timeout"] == 2, added
        command("watch", "--interval", "1", "--count", "1", expected=1)
        command("run-all", expected=1)
        assert json.loads(command("history", "--url", hold, "--limit", "100")) == []
        checked = json.loads(command("run", "hold", expected=1))
        assert (checked["state"], checked["url"], checked["error"]) == ("down", hold, "http_404"), checked
        history = json.loads(command("history", "--url", hold, "--limit", "100"))
        assert [row["id"] for row in history] == [checked["id"]], history
        command("update", "hold", "--unpause")
        command("watch", "--interval", "1", "--count", "1", expected=1)
        history = json.loads(command("history", "--url", hold, "--limit", "100"))
        assert len(history) == 2 and history[-1]["id"] == checked["id"], history
        listed = {row["name"]: row["paused"] for row in json.loads(command("targets"))}
        assert listed["hold"] is False, listed
        command("update", "hold", "--pause")
        served = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/targets"]))
        hold_row = next(row for row in served if row["name"] == "hold")
        assert hold_row["paused"] is True and hold_row["url"] == hold and hold_row["timeout"] == 2, hold_row
        assert [row["id"] for row in json.loads(command("history", "--url", hold, "--limit", "100"))] == [
            row["id"] for row in history], hold_row
        print("Pausing a target passed.", flush=True)

        # That watch was one round and then stopped. The report and the API both say so.
        heartbeat = json.loads(command("watcher"))
        assert (heartbeat["state"], heartbeat["phase"], heartbeat["rounds"], heartbeat["interval"]) == (
            "stopped", "stopped", 1, 1), heartbeat
        assert heartbeat["late"] is False and heartbeat["stale"] is False and heartbeat["due_at"] is None, heartbeat
        assert heartbeat["quiet_seconds"] >= 0, heartbeat
        served = json.loads(run(["exec", "-T", "fixture", "python", "-c", fetch, api + "/watcher"]))
        assert {key: served[key] for key in served if key != "quiet_seconds"} == {
            key: heartbeat[key] for key in heartbeat if key != "quiet_seconds"}, (served, heartbeat)
        assert served["quiet_seconds"] >= heartbeat["quiet_seconds"], served
        print("Watcher heartbeat passed.", flush=True)

        # That watcher has stopped, so the probe fails on the command and on the API.
        stopped_health = json.loads(command("health", expected=1))
        assert (stopped_health["ok"], stopped_health["state"], stopped_health["stale"],
                stopped_health["locked"]) == (False, "stopped", False, False), stopped_health
        assert stopped_health["quiet_seconds"] >= 0, stopped_health
        health_py = (
            "import sys, urllib.error, urllib.request\n"
            "try:\n"
            "    response = urllib.request.urlopen(sys.argv[1], timeout=2)\n"
            "except urllib.error.HTTPError as error:\n"
            "    # The name bound by `except` is cleared when the clause ends.\n"
            "    response = error\n"
            "print(response.status)\n"
            "print(response.read().decode())\n"
        )
        reported = run(["exec", "-T", "fixture", "python", "-c", health_py, api + "/health"]).splitlines()
        assert reported[0] == "503", reported
        body = json.loads("".join(reported[1:]))
        assert (body["ok"], body["state"], body["stale"], body["locked"]) == (
            False, "stopped", False, False), body
        print("Watcher health when stopped passed.", flush=True)
    finally:
        subprocess.run(["docker", "rm", "--force", f"{project}-api"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, check=False)
        run(["down", "--volumes", "--remove-orphans"])
        subprocess.run(["docker", "image", "rm", environment["MONITOR_IMAGE"]],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, check=False)


if __name__ == "__main__":
    main()
