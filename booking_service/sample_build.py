"""Stand-in for the real synthesis/timing sample build.

The booking service runs this as a separate process only after it holds every
required license seat, and it waits for this process to exit before the final
seat sweep.  The build runs the requested features as **ordered phases** --
the booking service always passes the fixed global order
(``synthesis`` before ``timing``), so a both-feature job really does run
synthesis first and timing afterwards.

At every phase boundary the script prints a machine-readable marker line::

    @@CI_PHASE@@ {"phase": "synthesis", "event": "completed", ...}

The booking service watches these markers.  When the synthesis phase completes
and no later phase needs the synthesis license any more, it early-returns the
synthesis seat *without* waiting for the timing phase or for the release
receipt; the timing seat is only returned after this process exits.

Phase duration resolution:

* ``--seconds`` overrides the total ``BUILD_SECONDS`` (legacy knob); when no
  per-phase override is set the total is split evenly across phases.
* ``SYNTHESIS_PHASE_SECONDS`` / ``TIMING_PHASE_SECONDS`` pin a single phase's
  duration and are inherited from the booking service environment.

``SAMPLE_BUILD_EXIT_CODE`` lets tests simulate a failing build.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

PHASE_MARKER = "@@CI_PHASE@@"
STEPS_PER_PHASE = 4


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def _emit_marker(phase: str, event: str, **detail: object) -> None:
    payload = {"phase": phase, "event": event, "at": _stamp(), **detail}
    print(f"{PHASE_MARKER} {json.dumps(payload, ensure_ascii=False)}", flush=True)


def _phase_duration(feature: str, index: int, phase_count: int, total_seconds: float) -> float:
    override = os.getenv(f"{feature.upper()}_PHASE_SECONDS")
    if override is not None and override.strip():
        try:
            return max(0.0, float(override))
        except ValueError:
            pass
    # Default: the legacy BUILD_SECONDS is the whole build budget, split
    # evenly across the requested phases.
    return max(0.0, total_seconds) / max(1, phase_count)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sample chip CI build")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--features", default="synthesis")
    parser.add_argument(
        "--seconds", type=float, default=None, help="override total BUILD_SECONDS"
    )
    args = parser.parse_args(argv)

    total_seconds = (
        args.seconds
        if args.seconds is not None
        else float(os.getenv("BUILD_SECONDS", "1.5"))
    )
    exit_code = int(os.getenv("SAMPLE_BUILD_EXIT_CODE", "0"))
    # Preserve order and de-duplicate while keeping the booking-provided
    # fixed order (synthesis -> timing).
    features: list[str] = []
    for part in args.features.split(","):
        feature = part.strip()
        if feature and feature not in features:
            features.append(feature)

    print(f"[{_stamp()}] build {args.job_id} starting", flush=True)
    print(f"[{_stamp()}] licensed features: {', '.join(features)}", flush=True)

    for index, feature in enumerate(features):
        duration = _phase_duration(feature, index, len(features), total_seconds)
        print(
            f"[{_stamp()}] phase {index + 1}/{len(features)}: {feature} "
            f"starting (duration {duration:.2f}s)",
            flush=True,
        )
        if feature == "synthesis":
            print(f"[{_stamp()}] synthesizing netlist ...", flush=True)
        elif feature == "timing":
            print(f"[{_stamp()}] running static timing analysis ...", flush=True)
        else:
            print(f"[{_stamp()}] running {feature} stage ...", flush=True)

        _emit_marker(feature, "started", duration_seconds=round(duration, 3))
        phase_started = time.monotonic()
        step_seconds = duration / STEPS_PER_PHASE
        for step in range(1, STEPS_PER_PHASE + 1):
            time.sleep(step_seconds)
            print(
                f"[{_stamp()}] {feature} step {step}/{STEPS_PER_PHASE} "
                f"({step / STEPS_PER_PHASE:.0%})",
                flush=True,
            )
        elapsed = round(time.monotonic() - phase_started, 3)
        print(f"[{_stamp()}] phase {feature} completed in {elapsed:.2f}s", flush=True)
        _emit_marker(feature, "completed", elapsed_seconds=elapsed)

    if exit_code == 0:
        print(f"[{_stamp()}] build {args.job_id} succeeded", flush=True)
    else:
        print(
            f"[{_stamp()}] build {args.job_id} FAILED with exit code {exit_code}",
            file=sys.stderr,
            flush=True,
        )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
