#!/usr/bin/env python3
"""Live demonstration of early synthesis-seat return with interleaved orders.

Drives the booking + license APIs over HTTP using only the Python standard
library, so it runs on the host's system python3 against either:

    docker compose up --build      (ports 9200 / 9101 / 9102)
    ./examples/run_local.sh        (same ports on 127.0.0.1)

Three scenarios are exercised and every invariant is checked:

  A. Normal early return.  Job A runs synthesis then timing (4s + 4s in the
     shipped configuration).  As soon as A's synthesis phase completes the
     booking service early-returns the synthesis seat (detached task, no wait
     on the release receipt).  Job B, synthesis-only, is submitted then and
     starts building while A is still inside its timing phase.

  B. Early-return timeout.  The synthesis release endpoint is injected with a
     3s delay while the booking early-release timeout is 1.5s.  The early
     release times out; the background holder-scoped reconciliation clears
     job C's seat; a later synthesis-only job D uses the freed seat; C's final
     cleanup recovers only holder C and leaves D's lease untouched.

  C. Non-blocking timing return.  A slow synthesis release (4s) outlasts the
     closing cleanup timeout (1.2s in this driver's local pytest-like config;
     5s in the Compose/run_local config).  After job E's process exits the
     timing seat is released immediately while E is still in "cleaning" with
     the synthesis sweep in flight; the closing report still verifies both
     holders absent.

Exit code is 0 iff every checked invariant held.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

BOOKING_DEFAULT = "http://127.0.0.1:9200"
SYN_DEFAULT = "http://127.0.0.1:9101"
TIM_DEFAULT = "http://127.0.0.1:9102"


def stamp() -> str:
    return time.strftime("%H:%M:%S") + f".{int((time.time() % 1) * 1000):03d}"


def log(message: str) -> None:
    print(f"[{stamp()}] {message}", flush=True)


def section(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}", flush=True)


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""


class Api:
    def __init__(self, base: str, timeout: float = 15.0) -> None:
        self.base = base.rstrip("/")
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, Any]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"{self.base}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
                status = resp.status
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            status = exc.code
        try:
            return status, json.loads(raw) if raw else None
        except json.JSONDecodeError:
            return status, {"raw": raw[:500]}

    def get(self, path: str) -> Any:
        status, body = self.request("GET", path)
        if status != 200:
            raise RuntimeError(f"GET {path} -> HTTP {status}: {body}")
        return body

    def post(self, path: str, body: dict[str, Any]) -> tuple[int, Any]:
        return self.request("POST", path, body)

    def wait_health(self, deadline_s: float = 90.0) -> None:
        deadline = time.monotonic() + deadline_s
        last = None
        while time.monotonic() < deadline:
            try:
                status, body = self.request("GET", "/healthz", timeout=2)
                if status == 200 and isinstance(body, dict):
                    return body
                last = f"HTTP {status}"
            except (urllib.error.URLError, OSError) as exc:
                last = str(exc)
            time.sleep(0.5)
        raise RuntimeError(f"{self.base} did not become healthy: {last}")


def event_at(job: dict[str, Any], name: str, **detail: Any) -> str | None:
    for event in job.get("events", []):
        if event.get("event") != name:
            continue
        ed = event.get("detail") or {}
        if all(ed.get(k) == v for k, v in detail.items()):
            return event.get("at")
    return None


def seats_brief(seat_view: dict[str, Any]) -> dict[str, Any]:
    return {
        "occupied": seat_view.get("occupied"),
        "available": seat_view.get("available"),
        "holders": [s.get("holder_id") for s in seat_view.get("seats") or []],
        "fault": seat_view.get("fault"),
    }


class Demo:
    def __init__(self, booking_url: str, syn_url: str, tim_url: str) -> None:
        self.booking = Api(booking_url)
        self.syn = Api(syn_url)
        self.tim = Api(tim_url)
        self.checks: list[Check] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append(Check(name, bool(ok), detail))
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""),
              flush=True)
        return bool(ok)

    # -- helpers -----------------------------------------------------------
    def reset_faults_and_seats(self) -> None:
        for api in (self.syn, self.tim):
            api.post("/admin/fault", {
                "slow_response_ms": 0,
                "drop_receipt_ms": 0,
                "release_delay_ms": 0,
            })
            status, body = api.post("/admin/release_all", {})
            log(f"reset {api.base}: faults cleared, release_all -> {status} "
                f"released={body.get('released') if isinstance(body, dict) else '?'}")

    def create_job(self, features: list[str], name: str) -> dict[str, Any]:
        status, job = self.booking.post("/jobs", {"name": name, "features": features})
        if status != 202 or not isinstance(job, dict) or "job_id" not in job:
            raise RuntimeError(f"POST /jobs {features} -> {status}: {job}")
        log(f"submitted {name}: {job['job_id']} features={features}")
        return job

    def get_job(self, job_id: str) -> dict[str, Any]:
        return self.booking.get(f"/jobs/{job_id}")

    def wait_job(
        self,
        job_id: str,
        predicate: Any,
        timeout: float,
        interval: float = 0.2,
        label: str = "condition",
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        job: dict[str, Any] = {}
        while time.monotonic() < deadline:
            job = self.get_job(job_id)
            if predicate(job):
                return job
            time.sleep(interval)
        raise TimeoutError(f"job {job_id} never reached {label}; last status="
                           f"{job.get('status')}")

    def wait_terminal(self, job_id: str, timeout: float = 45.0) -> dict[str, Any]:
        return self.wait_job(
            job_id,
            lambda j: j.get("status") in {"succeeded", "failed", "cancelled"},
            timeout,
            label="terminal",
        )

    def wait_status(self, job_id: str, status: str, timeout: float = 15.0) -> dict[str, Any]:
        return self.wait_job(job_id, lambda j: j.get("status") == status, timeout,
                             label=f"status={status}")

    def booking_seats(self) -> dict[str, Any]:
        return self.booking.get("/seats")["services"]

    def license_seats(self, feature: str) -> dict[str, Any]:
        api = self.syn if feature == "synthesis" else self.tim
        return api.get("/seats")

    def license_holder_count(self, feature: str, holder_id: str) -> int:
        api = self.syn if feature == "synthesis" else self.tim
        return int(api.get(f"/leases?holder_id={holder_id}")["count"])

    def print_job_timeline(self, job: dict[str, Any], limit: int = 14) -> None:
        for event in job.get("events", [])[-limit:]:
            at = (event.get("at") or "")[11:23]
            detail = {k: v for k, v in (event.get("detail") or {}).items()
                      if k in {"phase", "service", "outcome", "status",
                               "release_outcome", "verified_absent", "pid",
                               "remaining", "awaiting_phases", "exit_code"}}
            print(f"      {at}  {event['event']} {json.dumps(detail, ensure_ascii=False)}",
                  flush=True)

    # -- scenarios ---------------------------------------------------------
    def scenario_a_normal_early_return(self) -> None:
        section("Scenario A: normal early return -> synthesis-only next order "
                "starts during timing")
        self.reset_faults_and_seats()
        health = self.booking.wait_health()
        log(f"booking healthy; early_release="
            f"{health.get('early_release_enabled')} timeout="
            f"{health.get('early_release_timeout_seconds')}s")
        self.check("early release enabled in booking config",
                   health.get("early_release_enabled") is True,
                   f"timeout={health.get('early_release_timeout_seconds')}s")

        a = self.create_job(["synthesis", "timing"], "demo-A-both")
        a_id = a["job_id"]

        early_a = self.wait_job(
            a_id,
            lambda j: (j.get("early_release", {}).get("synthesis") or {}).get("status")
            in {"released", "reconciled", "failed"},
            timeout=30,
            label="A synthesis early release finished",
        )
        rec_a = early_a["early_release"]["synthesis"]
        log(f"A early-release record: status={rec_a['status']} "
            f"release_outcome={rec_a.get('release', {}).get('outcome')} "
            f"verified={rec_a.get('reconcile', {}).get('verified_absent')}")
        self.print_job_timeline(early_a)

        seats = self.booking_seats()
        log(f"seats after A early return: "
            f"synthesis={seats_brief(seats['synthesis'])} "
            f"timing={seats_brief(seats['timing'])}")
        self.check("A normal early return status=released",
                   rec_a["status"] == "released", rec_a["status"])
        self.check("A synthesis seat free while A still holds timing",
                   seats["synthesis"]["occupied"] == 0
                   and seats["timing"]["occupied"] == 1
                   and [s["holder_id"] for s in seats["timing"]["seats"]] == [a_id],
                   json.dumps({"syn": seats_brief(seats["synthesis"]),
                               "tim": seats_brief(seats["timing"])}, ensure_ascii=False))

        b = self.create_job(["synthesis"], "demo-B-synthesis-only")
        b_id = b["job_id"]
        self.wait_status(b_id, "building", timeout=10)

        # Sample the seat API a few times to catch the overlap window.
        overlap = None
        for _ in range(6):
            seats = self.booking_seats()
            syn_holders = [s["holder_id"] for s in seats["synthesis"]["seats"]]
            tim_holders = [s["holder_id"] for s in seats["timing"]["seats"]]
            if syn_holders == [b_id] and tim_holders == [a_id]:
                overlap = (seats["synthesis"]["occupied"], seats["timing"]["occupied"])
                break
            time.sleep(0.25)
        log(f"overlap sample (B synthesis / A timing): {overlap}")
        self.check("INTERLEAVING: B owns synthesis while A owns timing",
                   overlap is not None, f"overlap={overlap}")

        a_done = self.wait_terminal(a_id, timeout=45)
        b_done = self.wait_terminal(b_id, timeout=30)
        log("A timeline (tail):")
        self.print_job_timeline(a_done)
        self.check("A succeeded", a_done["status"] == "succeeded", a_done.get("failure"))
        self.check("B succeeded", b_done["status"] == "succeeded", b_done.get("failure"))
        self.check("A cleanup verified both holders absent",
                   a_done.get("cleanup", {}).get("ok") is True
                   and a_done["cleanup"]["remaining_after_recover"]
                   == {"synthesis": 0, "timing": 0},
                   json.dumps(a_done.get("cleanup", {}).get("remaining_after_recover")))

        phase_done = event_at(a_done, "build_phase_completed", phase="synthesis")
        early_at = event_at(a_done, "seat_early_release_released", service="synthesis")
        a_exited = event_at(a_done, "build_exited")
        b_started = event_at(b_done, "build_started")
        log(f"ordering: synth_phase_done={phase_done} early_released={early_at} "
            f"A_exited={a_exited} B_started={b_started}")
        self.check("early release after synthesis phase and before A exit",
                   bool(phase_done and early_at and a_exited
                        and phase_done <= early_at < a_exited),
                   f"{phase_done} <= {early_at} < {a_exited}")
        self.check("B started before A's timing phase ended (A process exit)",
                   bool(b_started and a_exited and b_started < a_exited),
                   f"B_started={b_started} < A_exited={a_exited}")

        seats = self.booking_seats()
        self.check("both seats free after A+B",
                   seats["synthesis"]["occupied"] == 0
                   and seats["timing"]["occupied"] == 0,
                   json.dumps({k: seats_brief(v) for k, v in seats.items()}))

    def scenario_b_early_timeout(self) -> None:
        section("Scenario B: early release timeout -> reconcile by holder, "
                "next order unaffected")
        self.reset_faults_and_seats()
        health = self.booking.wait_health()
        early_timeout = float(health.get("early_release_timeout_seconds") or 3)
        delay_ms = 3000
        self.check("injected release delay exceeds early-release timeout",
                   delay_ms / 1000 > early_timeout,
                   f"delay={delay_ms}ms timeout={early_timeout}s")
        status, fault = self.syn.post("/admin/fault", {"release_delay_ms": delay_ms})
        log(f"set synthesis release_delay_ms={delay_ms} -> {status} {fault.get('fault') if isinstance(fault, dict) else fault}")

        c = self.create_job(["synthesis", "timing"], "demo-C-timeout")
        c_id = c["job_id"]
        c_rec_job = self.wait_job(
            c_id,
            lambda j: (j.get("early_release", {}).get("synthesis") or {}).get("status")
            in {"released", "reconciled", "failed"},
            timeout=40,
            label="C early release settled",
        )
        rec_c = c_rec_job["early_release"]["synthesis"]
        log("C early-release record:")
        print(json.dumps(rec_c, indent=2, ensure_ascii=False), flush=True)
        self.check("C early release observed TIMEOUT then holder reconciliation",
                   rec_c["status"] == "reconciled"
                   and rec_c.get("release", {}).get("outcome") == "timeout"
                   and rec_c.get("reconcile", {}).get("verified_absent") is True,
                   f"status={rec_c['status']} release={rec_c.get('release', {}).get('outcome')}")

        # Clear the delay now; the in-flight delayed release on the license
        # side keeps sleeping and must later be a no-op.
        self.syn.post("/admin/fault", {"release_delay_ms": 0})
        log("cleared synthesis release_delay_ms (in-flight handler still draining)")

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and self.license_holder_count("synthesis", c_id) != 0:
            time.sleep(0.1)
        self.check("C holder has no synthesis lease after reconciliation",
                   self.license_holder_count("synthesis", c_id) == 0)

        d = self.create_job(["synthesis"], "demo-D-after-timeout")
        d_id = d["job_id"]
        self.wait_status(d_id, "building", timeout=10)
        seats = self.booking_seats()
        self.check("D acquired the freed synthesis seat",
                   [s["holder_id"] for s in seats["synthesis"]["seats"]] == [d_id],
                   json.dumps(seats_brief(seats["synthesis"]), ensure_ascii=False))

        c_done = self.wait_terminal(c_id, timeout=45)
        log("C timeline (tail):")
        self.print_job_timeline(c_done)
        self.check("C still succeeded after early-release timeout",
                   c_done["status"] == "succeeded", str(c_done.get("failure")))
        self.check("C closing cleanup ok with both holders absent",
                   c_done.get("cleanup", {}).get("ok") is True
                   and c_done["cleanup"]["remaining_after_recover"]
                   == {"synthesis": 0, "timing": 0},
                   json.dumps(c_done.get("cleanup", {}).get("remaining_after_recover")))
        self.check("C's own synthesis leases are empty after closing sweep",
                   self.license_holder_count("synthesis", c_id) == 0)

        # D should still be building on synthesis when C's cleanup finishes:
        # C's holder-scoped recovery must not have removed D's lease.
        d_now = self.get_job(d_id)
        seats = self.booking_seats()
        d_holding = [s["holder_id"] for s in seats["synthesis"]["seats"]] == [d_id]
        log(f"after C terminal: D status={d_now['status']} synthesis holders={d_holding}")
        self.check("seat lent to D was not affected by C's cleanup",
                   d_now["status"] in {"building", "cleaning"} and d_holding,
                   f"D={d_now['status']} holders={[s.get('holder_id') for s in seats['synthesis']['seats']]}")

        d_done = self.wait_terminal(d_id, timeout=30)
        self.check("D succeeded", d_done["status"] == "succeeded", str(d_done.get("failure")))
        seats = self.booking_seats()
        self.check("all seats free after B-scenario jobs",
                   seats["synthesis"]["occupied"] == 0 and seats["timing"]["occupied"] == 0,
                   json.dumps({k: seats_brief(v) for k, v in seats.items()}))
        self.syn.post("/admin/fault", {"release_delay_ms": 0})

    def scenario_c_timing_not_blocked(self) -> None:
        section("Scenario C: timing seat returns at exit while synthesis "
                "cleanup is still in flight")
        self.reset_faults_and_seats()
        self.syn.post("/admin/fault", {"release_delay_ms": 4000})
        log("set synthesis release_delay_ms=4000 for closing-sweep drill")

        e = self.create_job(["synthesis", "timing"], "demo-E-cleanup-concurrency")
        e_id = e["job_id"]
        self.wait_status(e_id, "cleaning", timeout=25)
        log("E entered cleaning after process exit; watching timing seat ...")

        timing_freed_while_cleaning = False
        observed_status = None
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            tim_view = self.license_seats("timing")
            e_now = self.get_job(e_id)
            observed_status = e_now.get("status")
            if tim_view.get("occupied") == 0:
                timing_freed_while_cleaning = observed_status == "cleaning"
                log(f"timing seat free; E status at observation={observed_status}")
                break
            time.sleep(0.05)

        self.check("timing seat released while E is still cleaning "
                   "(synthesis sweep not blocking it)",
                   timing_freed_while_cleaning,
                   f"observed_status={observed_status}")

        e_done = self.wait_terminal(e_id, timeout=40)
        cleanup = e_done.get("cleanup") or {}
        per_service = {r["service"]: r for r in cleanup.get("per_service", [])}
        tim_rel = per_service.get("timing", {}).get("release", {})
        syn_rel = per_service.get("synthesis", {}).get("release", {})
        log(f"E terminal={e_done['status']} cleanup_ok={cleanup.get('ok')}")
        log(f"timing release record: {json.dumps(tim_rel, ensure_ascii=False)}")
        log(f"synthesis release record: {json.dumps(syn_rel, ensure_ascii=False)}")
        self.check("E succeeded and closing cleanup verified absent",
                   e_done["status"] == "succeeded" and cleanup.get("ok") is True
                   and cleanup.get("remaining_after_recover")
                   == {"synthesis": 0, "timing": 0},
                   f"status={e_done['status']} remaining={cleanup.get('remaining_after_recover')}")
        self.check("timing token release was fast (not delayed by synthesis fault)",
                   tim_rel.get("outcome") == "released"
                   and float(tim_rel.get("latency_ms", 9999)) < 1000,
                   f"outcome={tim_rel.get('outcome')} latency={tim_rel.get('latency_ms')}ms")
        self.check("synthesis slow release surfaced as timeout/error but sweep recovered",
                   syn_rel.get("outcome") in {"timeout", "error", "not_found", "released"}
                   and per_service.get("synthesis", {}).get("verified_absent") is True,
                   f"release={syn_rel.get('outcome')} verified="
                   f"{per_service.get('synthesis', {}).get('verified_absent')}")

        self.syn.post("/admin/fault", {"release_delay_ms": 0})
        seats = self.booking_seats()
        self.check("all seats free after scenario C",
                   seats["synthesis"]["occupied"] == 0 and seats["timing"]["occupied"] == 0,
                   json.dumps({k: seats_brief(v) for k, v in seats.items()}))

    def run(self) -> int:
        log(f"targets: booking={self.booking.base} syn={self.syn.base} tim={self.tim.base}")
        try:
            self.scenario_a_normal_early_return()
        except Exception as exc:
            self.check("Scenario A completed without driver error", False,
                       f"{type(exc).__name__}: {exc}")
            self.reset_faults_and_seats()
        try:
            self.scenario_b_early_timeout()
        except Exception as exc:
            self.check("Scenario B completed without driver error", False,
                       f"{type(exc).__name__}: {exc}")
            self.syn.post("/admin/fault", {"release_delay_ms": 0})
            self.reset_faults_and_seats()
        try:
            self.scenario_c_timing_not_blocked()
        except Exception as exc:
            self.check("Scenario C completed without driver error", False,
                       f"{type(exc).__name__}: {exc}")
            self.syn.post("/admin/fault", {"release_delay_ms": 0})
            self.reset_faults_and_seats()

        section("DEMO SUMMARY")
        passed = sum(1 for c in self.checks if c.ok)
        failed = sum(1 for c in self.checks if not c.ok)
        for c in self.checks:
            print(f"  [{'PASS' if c.ok else 'FAIL'}] {c.name}"
                  + (f" -- {c.detail}" if (not c.ok and c.detail) else ""))
        print(f"\n{passed} passed, {failed} failed")
        return 0 if failed == 0 else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--booking", default=os_env("BOOKING_URL", BOOKING_DEFAULT))
    parser.add_argument("--syn", default=os_env("SYN_URL", SYN_DEFAULT))
    parser.add_argument("--tim", default=os_env("TIM_URL", TIM_DEFAULT))
    args = parser.parse_args(argv)
    return Demo(args.booking, args.syn, args.tim).run()


def os_env(key: str, default: str) -> str:
    import os

    return os.getenv(key, default)


if __name__ == "__main__":
    raise SystemExit(main())
