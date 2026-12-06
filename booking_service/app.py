"""Chip CI booking service.

A build job declares the license features it needs (``synthesis``,
``timing`` or both).  The job only starts its sample build process after it
holds a seat on every required license service.  Seats are returned as soon
as the process exits.  When a request is refused or its receipt is lost, the
job does not start and this attempt's seats are released/recovered by holder
id on every service it touched.

Seats are acquired one service at a time in a fixed global order.  That keeps
two concurrent jobs from deadlocking with one seat each while still allowing
unrelated services to be used concurrently: a job blocked on a slow service
never holds a global lock that would stop a job needing another service.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import signal
import sys
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

logger = logging.getLogger("booking_service")
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

APP_ROOT = Path(__file__).resolve().parent.parent


def _parse_services() -> dict[str, str]:
    raw = os.getenv("LICENSE_SERVICES")
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:  # pragma: no cover - config error
            raise RuntimeError(f"LICENSE_SERVICES is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict) or not parsed:
            raise RuntimeError("LICENSE_SERVICES must be a non-empty JSON object")
        services = {}
        for name, url in parsed.items():
            if not isinstance(name, str) or not name.strip():
                raise RuntimeError("LICENSE_SERVICES contains an invalid name")
            if not isinstance(url, str) or not url.startswith(("http://", "https://")):
                raise RuntimeError(f"LICENSE_SERVICES[{name}] must be an http(s) URL")
            services[name.strip().lower()] = url.rstrip("/")
        return services
    return {
        "synthesis": "http://127.0.0.1:9101",
        "timing": "http://127.0.0.1:9102",
    }


SERVICES = _parse_services()
SERVICE_ORDER: list[str] = list(SERVICES)

ACQUIRE_TIMEOUT = max(0.1, float(os.getenv("LICENSE_TIMEOUT_SECONDS", "5")))
CLEANUP_TIMEOUT = max(0.1, float(os.getenv("CLEANUP_TIMEOUT_SECONDS", "5")))
CLEANUP_SETTLE_SECONDS = max(0.0, float(os.getenv("CLEANUP_SETTLE_SECONDS", "0.4")))
CLEANUP_VERIFY_ATTEMPTS = max(1, int(os.getenv("CLEANUP_VERIFY_ATTEMPTS", "3")))
CLEANUP_RETRY_DELAY = max(0.0, float(os.getenv("CLEANUP_RETRY_DELAY_SECONDS", "0.2")))
MAX_BUILD_LOG_CHARS = max(1024, int(os.getenv("MAX_BUILD_LOG_CHARS", "20000")))

# Early return of a feature's seat as soon as that feature's build phase is
# done and no later phase needs it (today: the synthesis seat is returned
# while the timing phase is still running).  The release call is fire-and-
# forget from the build's point of view and uses its own short timeout; its
# holder-scoped reconciliation runs in a detached task.
EARLY_RELEASE_ENABLED = os.getenv(
    "EARLY_RELEASE_ENABLED", "true"
).strip().lower() in {"1", "true", "yes", "on"}
EARLY_RELEASE_TIMEOUT = max(
    0.1, float(os.getenv("EARLY_RELEASE_TIMEOUT_SECONDS", "3"))
)

# Must stay in sync with PHASE_MARKER in booking_service/sample_build.py.
PHASE_MARKER = "@@CI_PHASE@@"

JOBS: dict[str, dict[str, Any]] = {}
_TASKS: set[asyncio.Task] = set()
_EARLY_TASKS: set[asyncio.Task] = set()
_RUNNING_PROCS: set[asyncio.subprocess.Process] = set()
_STATE_LOCK = asyncio.Lock()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _duration(start: float) -> float:
    return round(time.monotonic() - start, 3)


class CreateJobRequest(BaseModel):
    name: str | None = Field(default=None, max_length=128)
    features: list[str] = Field(
        ...,
        min_length=1,
        description="License features needed: synthesis, timing, or both.",
    )

    @field_validator("features")
    @classmethod
    def _validate_features(cls, value: list[str]) -> list[str]:
        normalized: list[str] = []
        for item in value:
            if not isinstance(item, str):
                raise ValueError("features must be strings")
            feature = item.strip().lower()
            if feature not in SERVICES:
                raise ValueError(
                    f"unknown feature {item!r}; configured features: {SERVICE_ORDER}"
                )
            if feature not in normalized:
                normalized.append(feature)
        if not normalized:
            raise ValueError("features must contain at least one configured feature")
        return normalized


async def _patch(job_id: str, **fields: Any) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        job.update(fields)
        job["updated_at"] = _now()


async def _event(job_id: str, event: str, **detail: Any) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        job["events"].append({"at": _now(), "event": event, "detail": detail})
        job["updated_at"] = _now()


def _public_snapshot(job: dict[str, Any]) -> dict[str, Any]:
    snapshot = copy.deepcopy(job)
    for entry in snapshot.get("acquisition", {}).values():
        entry.pop("token", None)
    return snapshot


def _summary_snapshot(job: dict[str, Any]) -> dict[str, Any]:
    snapshot = _public_snapshot(job)
    snapshot.pop("events", None)
    build = snapshot.get("build", {})
    build.pop("log", None)
    return snapshot


async def _snapshot_job(job_id: str, *, summary: bool = False) -> dict[str, Any] | None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return None
        return _summary_snapshot(job) if summary else _public_snapshot(job)


def _failure_from_outcome(outcome: dict[str, Any]) -> dict[str, Any]:
    kind = outcome["outcome"]
    reason = {
        "denied": "seat_unavailable",
        "receipt_timeout": "receipt_timeout",
        "unavailable": "license_unavailable",
        "error": "license_error",
    }.get(kind, "license_error")
    return {
        "stage": "acquire",
        "reason": reason,
        "service": outcome.get("service"),
        "outcome": kind,
        "message": outcome.get("message"),
        "http_status": outcome.get("http_status"),
        "detail": outcome.get("detail"),
        "at": _now(),
    }


async def _acquire_one(
    client: httpx.AsyncClient, service: str, holder_id: str, job_id: str
) -> dict[str, Any]:
    url = f"{SERVICES[service]}/leases"
    started = time.monotonic()
    try:
        response = await client.post(
            url,
            json={"holder_id": holder_id, "job_id": job_id},
            timeout=httpx.Timeout(ACQUIRE_TIMEOUT),
        )
        latency = round((time.monotonic() - started) * 1000, 1)
        try:
            body = response.json()
        except ValueError:
            body = {"raw": response.text[:2000]}
        base = {"service": service, "latency_ms": latency, "http_status": response.status_code}
        if response.status_code == 200 and isinstance(body, dict) and body.get("token"):
            return {
                **base,
                "outcome": "granted",
                "token": body["token"],
                "acquired_at": body.get("acquired_at"),
                "lease": {
                    "feature": body.get("feature"),
                    "service_id": body.get("service_id"),
                    "holder_id": body.get("holder_id"),
                    "acquired_at": body.get("acquired_at"),
                },
            }
        if response.status_code == 409:
            return {
                **base,
                "outcome": "denied",
                "message": body.get("code", "seat_unavailable")
                if isinstance(body, dict)
                else "seat_unavailable",
                "detail": body,
            }
        if response.status_code == 504:
            return {
                **base,
                "outcome": "receipt_timeout",
                "message": "license service reported a lost receipt",
                "detail": body,
            }
        return {
            **base,
            "outcome": "error",
            "message": f"unexpected HTTP {response.status_code}",
            "detail": body,
        }
    except httpx.ConnectTimeout as exc:
        return {
            "service": service,
            "outcome": "unavailable",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"connect timeout: {exc}",
        }
    except httpx.TimeoutException as exc:
        return {
            "service": service,
            "outcome": "receipt_timeout",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"no receipt within {ACQUIRE_TIMEOUT}s: {type(exc).__name__}",
        }
    except httpx.TransportError as exc:
        return {
            "service": service,
            "outcome": "unavailable",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"transport error: {exc}",
        }
    except httpx.HTTPError as exc:
        return {
            "service": service,
            "outcome": "error",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"HTTP client error: {exc}",
        }


async def _append_build_output(job_id: str, text: str) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None or not text:
            return
        build = job["build"]
        build["output_bytes"] += len(text)
        combined = build["log"] + text
        if len(combined) > MAX_BUILD_LOG_CHARS:
            build["log"] = combined[-MAX_BUILD_LOG_CHARS:]
            build["log_truncated"] = True
        else:
            build["log"] = combined
        build["last_output_at"] = _now()
        job["updated_at"] = _now()


async def _handle_build_line(
    job_id: str,
    line: str,
    on_phase: Callable[[str, dict[str, Any]], Awaitable[None]] | None,
) -> None:
    """Parse one stdout line for a ``@@CI_PHASE@@`` marker and update the
    job's phase timeline.  Marker lines stay in the build log too."""
    stripped = line.strip()
    if not stripped.startswith(PHASE_MARKER):
        return
    try:
        payload = json.loads(stripped[len(PHASE_MARKER):].strip())
    except (ValueError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return
    phase = payload.get("phase")
    event = payload.get("event")
    if not isinstance(phase, str) or event not in {"started", "completed"}:
        return

    if event == "started":
        async with _STATE_LOCK:
            job = JOBS.get(job_id)
            if job is None:
                return
            job["build"]["phase"] = phase
            job["build"]["phases"].append(
                {
                    "feature": phase,
                    "started_at": _now(),
                    "completed_at": None,
                    "duration_seconds": payload.get("duration_seconds"),
                    "elapsed_seconds": None,
                }
            )
            job["updated_at"] = _now()
        await _event(
            job_id,
            "build_phase_started",
            phase=phase,
            duration_seconds=payload.get("duration_seconds"),
        )
    else:
        async with _STATE_LOCK:
            job = JOBS.get(job_id)
            if job is None:
                return
            for item in reversed(job["build"]["phases"]):
                if item.get("feature") == phase and item.get("completed_at") is None:
                    item["completed_at"] = _now()
                    item["elapsed_seconds"] = payload.get("elapsed_seconds")
                    break
            job["build"]["phase"] = phase
            job["updated_at"] = _now()
        await _event(
            job_id,
            "build_phase_completed",
            phase=phase,
            elapsed_seconds=payload.get("elapsed_seconds"),
        )
        # Early release is only allowed once the phase has actually finished:
        # the seat must stay held for the whole phase.
        if on_phase is not None:
            await on_phase(phase, payload)


async def _run_sample_build(
    job_id: str,
    features: list[str],
    on_phase: Callable[[str, dict[str, Any]], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    cmd = [
        sys.executable,
        "-m",
        "booking_service.sample_build",
        "--job-id",
        job_id,
        "--features",
        ",".join(features),
    ]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(APP_ROOT), env.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)
    started_at = _now()
    started = time.monotonic()

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(APP_ROOT),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        start_new_session=True,
    )
    _RUNNING_PROCS.add(proc)
    await _patch(
        job_id,
        build={
            "started": True,
            "pid": proc.pid,
            "command": cmd,
            "started_at": started_at,
            "finished_at": None,
            "duration_seconds": None,
            "exit_code": None,
            "phase": None,
            "phases": [],
            "log": "",
            "log_truncated": False,
            "output_bytes": 0,
            "last_output_at": None,
        },
    )
    await _event(job_id, "build_started", pid=proc.pid)

    async def pump() -> None:
        assert proc.stdout is not None
        line_buffer = ""
        while True:
            chunk = await proc.stdout.read(4096)
            if not chunk:
                break
            text = chunk.decode("utf-8", "replace")
            await _append_build_output(job_id, text)
            line_buffer += text
            while "\n" in line_buffer:
                line, line_buffer = line_buffer.split("\n", 1)
                await _handle_build_line(job_id, line, on_phase)
        if line_buffer.strip():
            await _handle_build_line(job_id, line_buffer, on_phase)

    pump_task = asyncio.create_task(pump())
    try:
        exit_code = await proc.wait()
        await pump_task
    except asyncio.CancelledError:
        # Service is shutting down while the job holds its seats.  Stop the
        # build and let the lifespan recovery sweep return the seats.
        if proc.returncode is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=2)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
        raise
    finally:
        if pump_task and not pump_task.done():
            pump_task.cancel()
        _RUNNING_PROCS.discard(proc)

    result = {
        "started": True,
        "pid": proc.pid,
        "exit_code": exit_code,
        "duration_seconds": _duration(started),
        "started_at": started_at,
        "finished_at": _now(),
    }
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is not None:
            job["build"].update(result)
            job["updated_at"] = _now()
    await _event(job_id, "build_exited", exit_code=exit_code)
    return result


async def _release_token_once(
    client: httpx.AsyncClient, service: str, token: str, timeout: float
) -> dict[str, Any]:
    """POST one token release.  Never raises; returns a JSON-friendly record."""
    started = time.monotonic()
    try:
        response = await client.post(
            f"{SERVICES[service]}/leases/{token}/release",
            timeout=httpx.Timeout(timeout),
        )
        try:
            body = response.json()
        except ValueError:
            body = {}
        info: dict[str, Any] = {
            "http_status": response.status_code,
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "released": bool(body.get("released")) if isinstance(body, dict) else False,
        }
        if response.status_code == 200 and isinstance(body, dict) and body.get("released"):
            info["outcome"] = "released"
        elif response.status_code == 200:
            info["outcome"] = (
                "not_found"
                if isinstance(body, dict) and body.get("reason") == "not_found"
                else "not_released"
            )
        else:
            info["outcome"] = "error"
            info["detail"] = body if isinstance(body, dict) else response.text[:500]
        return info
    except httpx.TimeoutException as exc:
        return {
            "outcome": "timeout",
            "released": False,
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "timeout_seconds": timeout,
            "error": f"{type(exc).__name__}: {exc}",
        }
    except httpx.HTTPError as exc:
        return {
            "outcome": "error",
            "released": False,
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "error": f"{type(exc).__name__}: {exc}",
        }


async def _recover_and_verify(
    client: httpx.AsyncClient, service: str, holder_id: str
) -> dict[str, Any]:
    """Recover every lease of ``holder_id`` on one service, then verify the
    holder owns nothing, retrying recovery on a non-zero/unknown count."""
    errors: list[str] = []

    recovered: int | None = None
    try:
        response = await client.post(
            f"{SERVICES[service]}/recover",
            json={"holder_id": holder_id},
            timeout=httpx.Timeout(CLEANUP_TIMEOUT),
        )
        body = response.json()
        recovered = int(body.get("count", 0)) if isinstance(body, dict) else 0
        if response.status_code >= 400:
            errors.append(f"{service}: recover returned HTTP {response.status_code}")
    except (httpx.HTTPError, ValueError) as exc:
        recovered = -1
        errors.append(f"{service}: recover failed: {exc}")

    remaining: int | None = None
    attempts_used = 0
    verified = False
    for attempt in range(1, CLEANUP_VERIFY_ATTEMPTS + 1):
        attempts_used = attempt
        try:
            response = await client.get(
                f"{SERVICES[service]}/leases",
                params={"holder_id": holder_id},
                timeout=httpx.Timeout(CLEANUP_TIMEOUT),
            )
            body = response.json()
            if response.status_code >= 400 or not isinstance(body, dict):
                remaining = None
                errors.append(
                    f"{service}: verify returned HTTP {response.status_code}"
                )
            else:
                remaining = int(body.get("count", 0))
        except (httpx.HTTPError, ValueError) as exc:
            remaining = None
            errors.append(f"{service}: verify failed: {exc}")

        if remaining == 0:
            verified = True
            break

        if attempt < CLEANUP_VERIFY_ATTEMPTS:
            try:
                await client.post(
                    f"{SERVICES[service]}/recover",
                    json={"holder_id": holder_id},
                    timeout=httpx.Timeout(CLEANUP_TIMEOUT),
                )
            except httpx.HTTPError as exc:
                errors.append(f"{service}: retry recover failed: {exc}")
            await asyncio.sleep(CLEANUP_RETRY_DELAY)

    seats_after: dict[str, Any] = {}
    try:
        response = await client.get(
            f"{SERVICES[service]}/seats",
            timeout=httpx.Timeout(CLEANUP_TIMEOUT),
        )
        body = response.json()
        seats_after = {
            "http_status": response.status_code,
            "occupied": body.get("occupied") if isinstance(body, dict) else None,
            "capacity": body.get("capacity") if isinstance(body, dict) else None,
            "seats": body.get("seats") if isinstance(body, dict) else None,
        }
    except (httpx.HTTPError, ValueError) as exc:
        seats_after = {"http_status": None, "error": str(exc)}

    return {
        "service": service,
        "recovered": recovered,
        "remaining_after_recover": remaining,
        "verify_attempts": attempts_used,
        "verified_absent": verified,
        "seats_after": seats_after,
        "errors": errors,
    }


async def _cleanup_one_service(
    client: httpx.AsyncClient,
    service: str,
    holder_id: str,
    token: str | None,
) -> dict[str, Any]:
    """Full closing sweep for one service: release the known token (if any),
    then holder-scoped recover + verify.  Never raises."""
    started = time.monotonic()
    if token:
        release_info = await _release_token_once(
            client, service, token, CLEANUP_TIMEOUT
        )
    else:
        release_info = {"attempted": False, "outcome": "skipped", "released": False}

    reconcile = await _recover_and_verify(client, service, holder_id)
    errors = list(reconcile["errors"])
    outcome = release_info.get("outcome")
    http_status = release_info.get("http_status")
    if outcome in {"timeout", "error"} or (
        isinstance(http_status, int) and http_status >= 400
    ):
        errors.append(
            f"{service}: token release did not succeed "
            f"(outcome={outcome}, error={release_info.get('error') or release_info.get('detail')})"
        )

    return {
        **reconcile,
        "release": release_info,
        "errors": errors,
        "duration_seconds": _duration(started),
    }


async def _cleanup_attempt(
    client: httpx.AsyncClient,
    services: list[str],
    holder_id: str,
    acquisition: dict[str, dict[str, Any]],
    failure: dict[str, Any] | None,
) -> dict[str, Any]:
    """Release seats we hold tokens for, then recover by holder id on every
    service this attempt touched and verify the holder owns nothing.

    Per-service sweeps run concurrently: a slow or timed-out release on one
    feature (e.g. synthesis still being reconciled after its early return)
    never blocks returning the other feature's seat (timing) right after the
    build process exits.
    """
    started = time.monotonic()
    settle = 0.0
    if failure and failure.get("reason") in {"receipt_timeout", "license_unavailable"}:
        # A request can time out before its grant is committed.  Give the
        # in-flight request a moment before the first recovery sweep.
        settle = CLEANUP_SETTLE_SECONDS
        if settle:
            await asyncio.sleep(settle)

    async def _sweep(service: str) -> dict[str, Any]:
        token = (acquisition.get(service) or {}).get("token")
        return await _cleanup_one_service(client, service, holder_id, token)

    results = await asyncio.gather(*(_sweep(service) for service in services))
    by_service = {result["service"]: result for result in results}

    releases: dict[str, Any] = {
        service: by_service[service]["release"] for service in services
    }
    recovered: dict[str, int | None] = {
        service: by_service[service]["recovered"] for service in services
    }
    remaining: dict[str, int | None] = {
        service: by_service[service]["remaining_after_recover"]
        for service in services
    }
    seats_after: dict[str, Any] = {
        service: by_service[service]["seats_after"] for service in services
    }
    errors: list[str] = [
        error for result in results for error in result["errors"]
    ]
    verify_attempts = max((result["verify_attempts"] for result in results), default=0)
    verified = all(result["verified_absent"] for result in results)

    ok = verified and all(value == 0 for value in remaining.values())
    return {
        "ok": ok,
        "holder_id": holder_id,
        "services": list(services),
        "settle_seconds": settle,
        "released_tokens": releases,
        "recovered": recovered,
        "remaining_after_recover": remaining,
        "verify_attempts": verify_attempts,
        "verified_absent": verified,
        "seats_after": seats_after,
        "per_service": results,
        "errors": errors,
        "duration_seconds": _duration(started),
        "checked_at": _now(),
    }


async def _patch_early_release(job_id: str, service: str, **fields: Any) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        record = job["early_release"].setdefault(service, {"service": service})
        record.update(fields)
        job["updated_at"] = _now()


async def _early_release_seat(
    job_id: str, service: str, holder_id: str, token: str
) -> None:
    """Background early-return + reconciliation for one finished phase's seat.

    The token release uses the short ``EARLY_RELEASE_TIMEOUT`` so a slow
    release cannot hold anything up; whether the receipt comes back or not,
    a holder-scoped recover + verify loop then makes sure this job owns no
    seat on the service.  The task is detached from the job's build wait, so
    the timing phase and the timing seat's exit cleanup never wait on it.
    """
    await _patch_early_release(
        job_id,
        service,
        holder_id=holder_id,
        status="releasing",
        started_at=_now(),
        timeout_seconds=EARLY_RELEASE_TIMEOUT,
        release=None,
        reconcile=None,
        finished_at=None,
        duration_seconds=None,
    )
    await _event(
        job_id,
        "seat_early_release_started",
        service=service,
        timeout_seconds=EARLY_RELEASE_TIMEOUT,
    )
    started = time.monotonic()

    try:
        async with httpx.AsyncClient() as client:
            release_info = await _release_token_once(
                client, service, token, EARLY_RELEASE_TIMEOUT
            )
            await _patch_early_release(job_id, service, release=release_info)
            reconcile = await _recover_and_verify(client, service, holder_id)
            await _patch_early_release(job_id, service, reconcile=reconcile)
    except Exception as exc:  # defensive: record and let final cleanup sweep
        logger.exception("early release task %s/%s crashed", job_id, service)
        await _patch_early_release(
            job_id,
            service,
            reconcile={"verified_absent": False, "errors": [f"task crashed: {exc}"]},
        )
        release_info = {"outcome": "error", "released": False, "error": str(exc)}
        reconcile = {"verified_absent": False, "remaining_after_recover": None}

    release_ok = release_info.get("outcome") == "released"
    verified_absent = bool(reconcile.get("verified_absent"))
    if release_ok and verified_absent:
        status = "released"
    elif verified_absent:
        # The release receipt failed/timed out, but holder-scoped
        # reconciliation still cleared this job's seat.
        status = "reconciled"
    else:
        status = "failed"

    await _patch_early_release(
        job_id,
        service,
        status=status,
        finished_at=_now(),
        duration_seconds=_duration(started),
    )
    await _event(
        job_id,
        f"seat_early_release_{status}",
        service=service,
        release_outcome=release_info.get("outcome"),
        verified_absent=verified_absent,
        remaining=reconcile.get("remaining_after_recover"),
    )
    logger.info(
        "early release job=%s service=%s status=%s release=%s verified=%s",
        job_id,
        service,
        status,
        release_info.get("outcome"),
        verified_absent,
    )


async def _execute_job(job_id: str) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        features = list(job["features"])
        holder_id = job["holder_id"]

    ordered_services = [service for service in SERVICE_ORDER if service in features]
    acquisition: dict[str, dict[str, Any]] = {}
    touched: list[str] = []
    failure: dict[str, Any] | None = None
    build_result: dict[str, Any] | None = None
    cancelled = False
    early_scheduled: set[str] = set()

    await _patch(job_id, status="acquiring", started_at=_now())
    await _event(job_id, "acquiring", services=ordered_services, holder_id=holder_id)

    async def on_phase_completed(
        phase: str, _payload: dict[str, Any]
    ) -> None:
        """A build phase finished.  Early-return the phase's seat when a
        later phase still runs and therefore no remaining work needs that
        license.  The release task is detached: this callback never waits for
        the release receipt, so the next phase (timing) keeps running."""
        if not EARLY_RELEASE_ENABLED or phase not in ordered_services:
            return
        phase_index = ordered_services.index(phase)
        if phase_index >= len(ordered_services) - 1:
            # Last phase: its seat is returned by the exit cleanup.
            return
        if phase in early_scheduled:
            # Defensive: a duplicate completion marker must not schedule a
            # second release task racing on the same token.
            return
        token = (acquisition.get(phase) or {}).get("token")
        if not token:
            logger.warning(
                "job=%s phase=%s completed but no token on record; skip early release",
                job_id,
                phase,
            )
            return
        early_scheduled.add(phase)
        task = asyncio.create_task(
            _early_release_seat(job_id, phase, holder_id, token),
            name=f"early-release:{job_id}:{phase}",
        )
        _EARLY_TASKS.add(task)
        task.add_done_callback(_EARLY_TASKS.discard)
        await _event(
            job_id,
            "early_release_scheduled",
            service=phase,
            awaiting_phases=ordered_services[phase_index + 1 :],
        )

    async with httpx.AsyncClient() as client:
        try:
            for service in ordered_services:
                touched.append(service)
                outcome = await _acquire_one(client, service, holder_id, job_id)
                acquisition[service] = outcome
                await _patch(job_id, acquisition=copy.deepcopy(acquisition))
                if outcome["outcome"] == "granted":
                    await _event(
                        job_id,
                        "seat_acquired",
                        service=service,
                        latency_ms=outcome.get("latency_ms"),
                    )
                else:
                    failure = _failure_from_outcome(outcome)
                    await _event(
                        job_id,
                        "seat_not_acquired",
                        service=service,
                        outcome=outcome["outcome"],
                        http_status=outcome.get("http_status"),
                        message=outcome.get("message"),
                    )
                    break

            if failure is None:
                await _patch(job_id, status="building")
                await _event(
                    job_id,
                    "all_seats_acquired",
                    services=ordered_services,
                )
                build_result = await _run_sample_build(
                    job_id, ordered_services, on_phase=on_phase_completed
                )
                if build_result["exit_code"] != 0:
                    failure = {
                        "stage": "build",
                        "reason": "build_failed",
                        "message": f"sample build exited with {build_result['exit_code']}",
                        "exit_code": build_result["exit_code"],
                        "at": _now(),
                    }
        except asyncio.CancelledError:
            # Shutdown or explicit cancellation: still return the seats before
            # this coroutine disappears.
            cancelled = True
            failure = failure or {
                "stage": "internal",
                "reason": "cancelled",
                "message": "booking service stopped while the job was running",
                "at": _now(),
            }
            await _event(job_id, "job_cancelled")
        except Exception as exc:  # defensive: cleanup must still run
            logger.exception("job %s crashed during execution", job_id)
            failure = {
                "stage": "internal",
                "reason": "internal_error",
                "message": f"{type(exc).__name__}: {exc}",
                "at": _now(),
            }
            await _event(
                job_id,
                "job_error",
                message=f"{type(exc).__name__}: {exc}",
            )

        await _patch(job_id, status="cleaning")
        cleanup = await _cleanup_attempt(
            client, touched, holder_id, acquisition, failure
        )
        await _event(
            job_id,
            "cleanup_finished",
            ok=cleanup["ok"],
            remaining=cleanup["remaining_after_recover"],
        )

        if not cleanup["ok"] and failure is None:
            failure = {
                "stage": "cleanup",
                "reason": "seat_reclaim_incomplete",
                "message": "seats could not be verified as returned",
                "at": _now(),
            }

    if cancelled:
        final_status = "cancelled"
    elif failure is None:
        final_status = "succeeded"
    else:
        final_status = "failed"

    await _patch(
        job_id,
        status=final_status,
        finished_at=_now(),
        failure=failure,
        cleanup=cleanup,
        build_finished=build_result is not None,
        result={
            "ok": failure is None and not cancelled,
            "build_exit_code": build_result["exit_code"] if build_result else None,
            "cleanup_ok": cleanup["ok"],
        },
    )
    await _event(
        job_id,
        "job_finished",
        status=final_status,
        failure_reason=failure.get("reason") if failure else None,
    )
    logger.info(
        "job=%s status=%s features=%s failure=%s cleanup_ok=%s",
        job_id,
        final_status,
        features,
        failure.get("reason") if failure else None,
        cleanup["ok"],
    )
    if cancelled:
        raise asyncio.CancelledError()


async def _run_job(job_id: str) -> None:
    try:
        await _execute_job(job_id)
    except asyncio.CancelledError:
        # _execute_job records status="cancelled" after returning its seats.
        raise
    except Exception as exc:  # pragma: no cover - _execute_job is defensive
        logger.exception("unhandled job error for %s", job_id)
        await _patch(
            job_id,
            status="failed",
            finished_at=_now(),
            failure={
                "stage": "internal",
                "reason": "internal_error",
                "message": f"{type(exc).__name__}: {exc}",
            },
        )


@asynccontextmanager
async def lifespan(_: FastAPI):
    logger.info(
        "booking service ready: services=%s timeout=%.1fs early_release=%s(%.1fs)",
        SERVICES,
        ACQUIRE_TIMEOUT,
        EARLY_RELEASE_ENABLED,
        EARLY_RELEASE_TIMEOUT,
    )
    yield
    logger.info("booking service stopping: cancelling %d job(s)", len(_TASKS))
    for task in list(_TASKS):
        task.cancel()
    if _TASKS:
        # Shutdown must let each job finish returning its seats.
        await asyncio.gather(*_TASKS, return_exceptions=True)
    # Detached early-release reconciliation tasks: the job cleanups above have
    # already swept every touched service by holder, so cancelling stragglers
    # is safe; give them a moment to finish their own idempotent sweep.
    for task in list(_EARLY_TASKS):
        task.cancel()
    if _EARLY_TASKS:
        await asyncio.gather(*_EARLY_TASKS, return_exceptions=True)
    for proc in list(_RUNNING_PROCS):
        if proc.returncode is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
    logger.info("booking service stopped")


app = FastAPI(
    title="Chip CI booking service",
    description=(
        "Book one seat per required license feature, run the sample build "
        "process, then return the seats.  Seats are recovered on failure."
    ),
    lifespan=lifespan,
)


@app.get("/healthz")
async def healthz() -> dict[str, Any]:
    async with _STATE_LOCK:
        active = [
            job_id
            for job_id, job in JOBS.items()
            if job["status"] in {"queued", "acquiring", "building", "cleaning"}
        ]
    return {
        "status": "ok",
        "services": SERVICES,
        "acquire_timeout_seconds": ACQUIRE_TIMEOUT,
        "early_release_enabled": EARLY_RELEASE_ENABLED,
        "early_release_timeout_seconds": EARLY_RELEASE_TIMEOUT,
        "jobs": len(JOBS),
        "active_jobs": active,
        "checked_at": _now(),
    }


@app.post("/jobs", status_code=202)
async def create_job(request: CreateJobRequest) -> JSONResponse:
    job_id = (
        "job-"
        + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        + "-"
        + uuid.uuid4().hex[:8]
    )
    ordered = [service for service in SERVICE_ORDER if service in request.features]
    record = {
        "job_id": job_id,
        "name": request.name,
        "features": ordered,
        "holder_id": job_id,
        "status": "queued",
        "created_at": _now(),
        "updated_at": _now(),
        "started_at": None,
        "finished_at": None,
        "failure": None,
        "acquisition": {},
        "early_release": {},
        "build": {
            "started": False,
            "pid": None,
            "command": None,
            "started_at": None,
            "finished_at": None,
            "duration_seconds": None,
            "exit_code": None,
            "phase": None,
            "phases": [],
            "log": "",
            "log_truncated": False,
            "output_bytes": 0,
            "last_output_at": None,
        },
        "cleanup": None,
        "result": None,
        "events": [{"at": _now(), "event": "job_created", "detail": {"features": ordered}}],
    }
    async with _STATE_LOCK:
        JOBS[job_id] = record
    task = asyncio.create_task(_run_job(job_id), name=f"job:{job_id}")
    _TASKS.add(task)
    task.add_done_callback(_TASKS.discard)
    snapshot = await _snapshot_job(job_id)
    return JSONResponse(status_code=202, content=snapshot)


@app.get("/jobs")
async def list_jobs(
    status: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
) -> dict[str, Any]:
    async with _STATE_LOCK:
        jobs = list(JOBS.values())
    if status:
        jobs = [job for job in jobs if job["status"] == status]
    jobs.sort(key=lambda job: job["created_at"], reverse=True)
    return {
        "count": len(jobs),
        "returned": min(len(jobs), limit),
        "jobs": [_summary_snapshot(job) for job in jobs[:limit]],
    }


@app.get("/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, Any]:
    snapshot = await _snapshot_job(job_id)
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}")
    return snapshot


async def _fetch_seat_view(
    client: httpx.AsyncClient, service: str
) -> dict[str, Any]:
    url = f"{SERVICES[service]}/seats"
    started = time.monotonic()
    try:
        response = await client.get(url, timeout=httpx.Timeout(ACQUIRE_TIMEOUT))
        latency = round((time.monotonic() - started) * 1000, 1)
        try:
            body = response.json()
        except ValueError:
            body = None
        if response.status_code != 200 or not isinstance(body, dict):
            return {
                "service": service,
                "url": url,
                "reachable": False,
                "http_status": response.status_code,
                "latency_ms": latency,
                "error": "unexpected response",
                "body": body,
            }
        return {
            "service": service,
            "url": url,
            "reachable": True,
            "http_status": response.status_code,
            "latency_ms": latency,
            "service_id": body.get("service_id"),
            "feature": body.get("feature"),
            "capacity": body.get("capacity"),
            "occupied": body.get("occupied"),
            "available": body.get("available"),
            "seats": body.get("seats"),
            "fault": body.get("fault"),
            "checked_at": body.get("checked_at"),
        }
    except httpx.HTTPError as exc:
        return {
            "service": service,
            "url": url,
            "reachable": False,
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "error": f"{type(exc).__name__}: {exc}",
        }


@app.get("/seats")
async def seats() -> dict[str, Any]:
    """Actual seat occupancy as reported by every license service."""
    async with httpx.AsyncClient() as client:
        views = await asyncio.gather(
            *(_fetch_seat_view(client, service) for service in SERVICE_ORDER)
        )
    all_reachable = all(view["reachable"] for view in views)
    total_capacity = sum(
        view["capacity"] for view in views if view.get("capacity") is not None
    )
    total_occupied = sum(
        view["occupied"] for view in views if view.get("occupied") is not None
    )
    return {
        "checked_at": _now(),
        "all_reachable": all_reachable,
        "total_capacity": total_capacity,
        "total_occupied": total_occupied,
        "services": {view["service"]: view for view in views},
    }


@app.get("/services")
async def services() -> dict[str, Any]:
    async def probe(service: str) -> dict[str, Any]:
        url = f"{SERVICES[service]}/healthz"
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    url, timeout=httpx.Timeout(ACQUIRE_TIMEOUT)
                )
            return {
                "service": service,
                "url": url,
                "reachable": response.status_code == 200,
                "http_status": response.status_code,
                "body": response.json() if response.status_code == 200 else None,
            }
        except (httpx.HTTPError, ValueError) as exc:
            return {
                "service": service,
                "url": url,
                "reachable": False,
                "error": f"{type(exc).__name__}: {exc}",
            }

    probes = await asyncio.gather(*(probe(service) for service in SERVICE_ORDER))
    return {
        "checked_at": _now(),
        "all_reachable": all(item["reachable"] for item in probes),
        "services": {item["service"]: item for item in probes},
    }
