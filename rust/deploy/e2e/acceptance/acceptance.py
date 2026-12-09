"""Real-model acceptance test of the batch gateway.

Scenarios, run against one base URL with a fresh tenant:

* bulk: a few hundred chat completions complete, each line exactly once, in
  input order, with token usage in every body.
* rejected: lines the model server refuses count as failed, the rest complete.
* invalid-input: malformed and duplicate lines fail the batch with line errors.
* cancel: a batch cancelled mid-flight ends cancelled with partial output.

Writes a JSON report with wall times and per-status counts; exits 1 when any
scenario fails.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import openai
from openai.types import Batch

TERMINAL = frozenset({"completed", "failed", "expired", "cancelled"})
ENDPOINT: Literal["/v1/chat/completions"] = "/v1/chat/completions"
SCENARIOS = ("bulk", "rejected", "invalid-input", "cancel")


@dataclass(frozen=True)
class Settings:
    """Command line settings."""

    base_url: str
    tenant_header: str
    model: str
    lines: int
    cancel_lines: int
    report: Path
    batch_timeout: float
    poll_interval: float
    pass_through_header: str
    cancel_after: float
    scenarios: tuple[str, ...]


@dataclass(frozen=True)
class Usage:
    """Token usage of one response body."""

    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


@dataclass(frozen=True)
class ResultLine:
    """One line of an output or error file."""

    request_id: str
    custom_id: str
    status_code: int | None
    response_request_id: str | None
    error_code: str | None
    usage: Usage | None
    body_object: str | None
    body_model: str | None


@dataclass
class Outcome:
    """The result of one scenario, as written to the report."""

    name: str
    passed: bool = True
    failures: list[str] = field(default_factory=list)
    batch_id: str | None = None
    status: str | None = None
    wall_seconds: float = 0.0
    request_counts: dict[str, int] = field(default_factory=dict)
    output_lines: int = 0
    error_lines: int = 0
    status_codes: dict[str, int] = field(default_factory=dict)
    error_codes: dict[str, int] = field(default_factory=dict)
    batch_errors: list[dict[str, str | int | None]] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)

    def check(self, condition: bool, message: str) -> None:
        """Record `message` as a failure unless `condition` holds."""
        if not condition:
            self.passed = False
            self.failures.append(message)


def as_dict(value: object, what: str) -> dict[str, object]:
    """`value` as a JSON object, or ValueError naming `what`."""
    if not isinstance(value, dict):
        raise ValueError(f"{what} is not a JSON object")
    return {str(key): item for key, item in value.items()}


def as_int(value: object, what: str) -> int:
    """`value` as a JSON integer, or ValueError naming `what`."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{what} is not an integer")
    return value


def optional_str(value: object) -> str | None:
    """`value` if it is a string."""
    return value if isinstance(value, str) else None


def parse_line(raw: str) -> ResultLine:
    """Parse one output or error file line."""
    line = as_dict(json.loads(raw), "line")
    request_id = optional_str(line.get("id"))
    custom_id = optional_str(line.get("custom_id"))
    if request_id is None or custom_id is None:
        raise ValueError(f"line without id or custom_id: {raw[:200]}")
    response = line.get("response")
    error = line.get("error")
    if response is not None:
        response_object = as_dict(response, "response")
        body = response_object.get("body")
        usage: Usage | None = None
        body_object: str | None = None
        body_model: str | None = None
        if isinstance(body, dict):
            body_fields = as_dict(body, "body")
            body_object = optional_str(body_fields.get("object"))
            body_model = optional_str(body_fields.get("model"))
            raw_usage = body_fields.get("usage")
            if isinstance(raw_usage, dict):
                usage_fields = as_dict(raw_usage, "usage")
                usage = Usage(
                    prompt_tokens=as_int(usage_fields.get("prompt_tokens"), "prompt_tokens"),
                    completion_tokens=as_int(usage_fields.get("completion_tokens"), "completion_tokens"),
                    total_tokens=as_int(usage_fields.get("total_tokens"), "total_tokens"),
                )
        return ResultLine(
            request_id=request_id,
            custom_id=custom_id,
            status_code=as_int(response_object.get("status_code"), "status_code"),
            response_request_id=optional_str(response_object.get("request_id")),
            error_code=None,
            usage=usage,
            body_object=body_object,
            body_model=body_model,
        )
    error_object = as_dict(error, "error")
    return ResultLine(
        request_id=request_id,
        custom_id=custom_id,
        status_code=None,
        response_request_id=None,
        error_code=optional_str(error_object.get("code")),
        usage=None,
        body_object=None,
        body_model=None,
    )


def chat_line(custom_id: str, model: str, prompt: str, max_tokens: int, **extra: object) -> str:
    """One chat completion request line."""
    body: dict[str, object] = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
    }
    body.update(extra)
    return json.dumps({"custom_id": custom_id, "method": "POST", "url": ENDPOINT, "body": body})


class Gateway:
    """The batch and file calls the scenarios make, as one tenant."""

    def __init__(self, settings: Settings, tenant: str) -> None:
        self.settings = settings
        self.client = openai.OpenAI(
            base_url=f"{settings.base_url.rstrip('/')}/v1",
            api_key="e2e",
            default_headers={settings.tenant_header: tenant},
            max_retries=3,
            timeout=120.0,
        )

    def close(self) -> None:
        """Release the HTTP client."""
        self.client.close()

    def submit(self, lines: Iterable[str]) -> Batch:
        """Upload `lines` as an input file and create a batch over it."""
        content = "".join(f"{line}\n" for line in lines).encode()
        uploaded = self.client.files.create(file=("input.jsonl", content), purpose="batch")
        return self.client.batches.create(
            input_file_id=uploaded.id,
            endpoint=ENDPOINT,
            completion_window="24h",
            extra_headers={self.settings.pass_through_header: f"e2e-{uuid.uuid4().hex}"},
        )

    def wait(self, batch_id: str, until: Callable[[Batch], bool], timeout: float) -> Batch:
        """Poll the batch until `until` holds, or raise TimeoutError."""
        deadline = time.monotonic() + timeout
        while True:
            batch = self.client.batches.retrieve(batch_id)
            if until(batch):
                return batch
            if time.monotonic() >= deadline:
                raise TimeoutError(f"batch {batch_id} still {batch.status} after {timeout:.0f}s")
            time.sleep(self.settings.poll_interval)

    def finish(self, batch_id: str) -> Batch:
        """Poll the batch until it is terminal."""
        return self.wait(batch_id, lambda batch: batch.status in TERMINAL, self.settings.batch_timeout)

    def lines(self, file_id: str | None) -> list[ResultLine]:
        """The parsed lines of an output or error file; none for no file."""
        if file_id is None:
            return []
        text = self.client.files.content(file_id).text
        return [parse_line(raw) for raw in text.splitlines() if raw.strip()]


def record_batch(outcome: Outcome, batch: Batch) -> None:
    """Copy the batch status and counts into the outcome."""
    outcome.batch_id = batch.id
    outcome.status = batch.status
    if batch.request_counts is not None:
        outcome.request_counts = {
            "total": batch.request_counts.total,
            "completed": batch.request_counts.completed,
            "failed": batch.request_counts.failed,
        }
    if batch.errors is not None and batch.errors.data:
        outcome.batch_errors = [
            {"code": error.code, "line": error.line, "param": error.param, "message": error.message}
            for error in batch.errors.data
        ]


def record_lines(outcome: Outcome, output: list[ResultLine], errors: list[ResultLine]) -> None:
    """Count output and error lines by HTTP status, error code and tokens."""
    outcome.output_lines = len(output)
    outcome.error_lines = len(errors)
    outcome.status_codes = dict(Counter(str(line.status_code) for line in output))
    outcome.error_codes = dict(Counter(str(line.error_code) for line in errors))
    usages = [line.usage for line in output if line.usage is not None]
    outcome.usage = {
        "prompt_tokens": sum(usage.prompt_tokens for usage in usages),
        "completion_tokens": sum(usage.completion_tokens for usage in usages),
        "total_tokens": sum(usage.total_tokens for usage in usages),
    }


def check_exactly_once(outcome: Outcome, expected: list[str], lines: list[ResultLine]) -> None:
    """Every expected custom_id appears exactly once, nothing else appears, and
    request ids are unique."""
    counts = Counter(line.custom_id for line in lines)
    duplicated = sorted(custom_id for custom_id, count in counts.items() if count > 1)
    missing = sorted(set(expected) - set(counts))
    unexpected = sorted(set(counts) - set(expected))
    outcome.check(not duplicated, f"custom_ids repeated: {duplicated[:10]}")
    outcome.check(not missing, f"custom_ids missing: {missing[:10]} ({len(missing)} total)")
    outcome.check(not unexpected, f"unexpected custom_ids: {unexpected[:10]}")
    request_ids = [line.request_id for line in lines]
    outcome.check(len(set(request_ids)) == len(request_ids), "request ids repeat across lines")
    outcome.check(
        all(request_id.startswith("batch_req_") for request_id in request_ids),
        "a line id does not start with batch_req_",
    )


def check_input_order(outcome: Outcome, expected: list[str], lines: list[ResultLine], what: str) -> None:
    """`lines` follow the order of `expected`."""
    position = {custom_id: index for index, custom_id in enumerate(expected)}
    order = [position[line.custom_id] for line in lines if line.custom_id in position]
    outcome.check(order == sorted(order), f"{what} lines are not in input order")


def check_completed_body(outcome: Outcome, line: ResultLine, model: str) -> None:
    """A 200 chat completion with token usage."""
    outcome.check(line.status_code == 200, f"{line.custom_id}: status {line.status_code}")
    outcome.check(line.body_object == "chat.completion", f"{line.custom_id}: body object {line.body_object}")
    outcome.check(line.body_model == model, f"{line.custom_id}: body model {line.body_model}")
    outcome.check(bool(line.response_request_id), f"{line.custom_id}: empty response request_id")
    usage = line.usage
    outcome.check(usage is not None, f"{line.custom_id}: no usage in body")
    if usage is not None:
        outcome.check(
            usage.prompt_tokens > 0 and usage.completion_tokens > 0,
            f"{line.custom_id}: zero token usage {usage}",
        )
        outcome.check(
            usage.total_tokens == usage.prompt_tokens + usage.completion_tokens,
            f"{line.custom_id}: total_tokens is not prompt + completion",
        )


def bulk(gateway: Gateway, outcome: Outcome) -> None:
    """A few hundred chat completions complete exactly once, in order."""
    settings = gateway.settings
    ids = [f"bulk-{index:05d}" for index in range(settings.lines)]
    lines = [
        chat_line(custom_id, settings.model, f"Write one short sentence about the number {index}.", 32)
        for index, custom_id in enumerate(ids)
    ]
    created = gateway.submit(lines)
    outcome.check(created.status in {"validating", "in_progress"}, f"created as {created.status}")
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)

    outcome.check(finished.status == "completed", f"status {finished.status}")
    outcome.check(
        outcome.request_counts == {"total": len(ids), "completed": len(ids), "failed": 0},
        f"request_counts {outcome.request_counts}",
    )
    outcome.check(not errors, f"{len(errors)} error file lines")
    check_exactly_once(outcome, ids, output)
    outcome.check([line.custom_id for line in output] == ids, "output lines are not in input order")
    for line in output:
        check_completed_body(outcome, line, settings.model)
    outcome.check(finished.completed_at is not None, "completed_at is unset")


def rejected(gateway: Gateway, outcome: Outcome) -> None:
    """Lines the model server refuses fail; the others complete."""
    settings = gateway.settings
    good = [f"good-{index:03d}" for index in range(20)]
    negative = [f"negative-max-tokens-{index:03d}" for index in range(5)]
    unknown = [f"unknown-model-{index:03d}" for index in range(5)]
    lines: list[str] = []
    ids: list[str] = []
    for index in range(len(good)):
        ids.append(good[index])
        lines.append(chat_line(good[index], settings.model, f"Name a color, number {index}.", 16))
        if index % 4 == 0:
            bad = negative[index // 4]
            ids.append(bad)
            lines.append(chat_line(bad, settings.model, "This request is invalid.", -5))
        if index % 4 == 2:
            bad = unknown[index // 4]
            ids.append(bad)
            lines.append(chat_line(bad, "no-such-model", "This model does not exist.", 16))

    created = gateway.submit(lines)
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)

    outcome.check(finished.status == "completed", f"status {finished.status}")
    bad_count = len(negative) + len(unknown)
    outcome.check(
        outcome.request_counts == {"total": len(ids), "completed": len(good), "failed": bad_count},
        f"request_counts {outcome.request_counts}",
    )
    check_exactly_once(outcome, ids, output + errors)
    check_input_order(outcome, ids, output, "output")
    check_input_order(outcome, ids, errors, "error")
    by_id = {line.custom_id: line for line in output + errors}
    for custom_id in good:
        line = by_id.get(custom_id)
        if line is not None:
            check_completed_body(outcome, line, settings.model)
    for custom_id in negative + unknown:
        line = by_id.get(custom_id)
        if line is not None:
            refused = line.error_code is not None or (
                line.status_code is not None and 400 <= line.status_code < 500
            )
            outcome.check(refused, f"{custom_id}: not refused (status {line.status_code})")


def invalid_input(gateway: Gateway, outcome: Outcome) -> None:
    """Malformed and duplicate lines fail the batch with line errors."""
    settings = gateway.settings
    lines = [
        chat_line("valid-1", settings.model, "Say hello.", 8),
        "this line is not JSON",
        chat_line("valid-1", settings.model, "Say hello again.", 8),
    ]
    created = gateway.submit(lines)
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    outcome.check(finished.status == "failed", f"status {finished.status}")
    outcome.check(finished.output_file_id is None, "a failed batch has an output file")
    found = [(error["code"], error["line"]) for error in outcome.batch_errors]
    outcome.check(
        found == [("invalid_json_line", 2), ("duplicate_custom_id", 3)],
        f"batch errors {found}",
    )


def cancel(gateway: Gateway, outcome: Outcome) -> None:
    """A batch cancelled mid-flight ends cancelled with partial output."""
    settings = gateway.settings
    ids = [f"cancel-{index:05d}" for index in range(settings.cancel_lines)]
    lines = [
        chat_line(custom_id, settings.model, f"Tell a long story about the number {index}.", 2048, ignore_eos=True)
        for index, custom_id in enumerate(ids)
    ]
    created = gateway.submit(lines)
    in_progress_since: list[float] = []

    def progressed(batch: Batch) -> bool:
        if batch.status in TERMINAL:
            return True
        if batch.status != "in_progress":
            return False
        if not in_progress_since:
            in_progress_since.append(time.monotonic())
        counts = batch.request_counts
        if counts is not None and counts.completed > 0:
            return True
        return time.monotonic() - in_progress_since[0] >= settings.cancel_after

    running = gateway.wait(created.id, progressed, settings.batch_timeout)
    outcome.check(running.status == "in_progress", f"finished before cancel: {running.status}")
    cancelled = gateway.client.batches.cancel(created.id)
    outcome.check(cancelled.status in {"cancelling", "cancelled"}, f"cancel answered {cancelled.status}")
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)

    outcome.check(finished.status == "cancelled", f"status {finished.status}")
    outcome.check(finished.cancelled_at is not None, "cancelled_at is unset")
    completed = [line for line in output if line.status_code == 200]
    outcome.check(0 < len(completed) < len(ids), f"{len(completed)} of {len(ids)} lines completed")
    outcome.check(
        outcome.request_counts.get("completed") == len(completed),
        f"request_counts {outcome.request_counts} but {len(completed)} completed lines",
    )
    seen = output + errors
    counts = Counter(line.custom_id for line in seen)
    outcome.check(all(count == 1 for count in counts.values()), "a custom_id appears twice")
    outcome.check(set(counts) <= set(ids), "unexpected custom_ids")
    check_input_order(outcome, ids, output, "output")
    check_input_order(outcome, ids, errors, "error")
    for line in completed:
        check_completed_body(outcome, line, settings.model)


RUNNERS: dict[str, Callable[[Gateway, Outcome], None]] = {
    "bulk": bulk,
    "rejected": rejected,
    "invalid-input": invalid_input,
    "cancel": cancel,
}


def run_scenario(gateway: Gateway, name: str) -> Outcome:
    """Run one scenario, turning exceptions into failures."""
    outcome = Outcome(name=name)
    started = time.monotonic()
    try:
        RUNNERS[name](gateway, outcome)
    except (openai.OpenAIError, TimeoutError, ValueError, KeyError) as error:
        outcome.check(False, f"{type(error).__name__}: {error}")
    outcome.wall_seconds = round(time.monotonic() - started, 3)
    return outcome


def parse_args(argv: list[str]) -> Settings:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", required=True, help="gateway base URL, without /v1")
    parser.add_argument("--tenant-header", default="x-tenant-id")
    parser.add_argument("--model", default="Qwen/Qwen2.5-32B-Instruct")
    parser.add_argument("--lines", type=int, default=300, help="lines of the bulk batch")
    parser.add_argument("--cancel-lines", type=int, default=400, help="lines of the cancelled batch")
    parser.add_argument(
        "--cancel-after",
        type=float,
        default=30.0,
        help="seconds in_progress before cancelling when request_counts show no progress",
    )
    parser.add_argument("--report", type=Path, default=Path("report.json"))
    parser.add_argument("--batch-timeout", type=float, default=1800.0, help="seconds per batch")
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--pass-through-header", default="x-e2e-pass-through")
    parser.add_argument("--scenario", action="append", choices=SCENARIOS, help="repeatable; default all")
    args = parser.parse_args(argv)
    return Settings(
        base_url=str(args.base_url),
        tenant_header=str(args.tenant_header),
        model=str(args.model),
        lines=int(args.lines),
        cancel_lines=int(args.cancel_lines),
        report=Path(args.report),
        batch_timeout=float(args.batch_timeout),
        poll_interval=float(args.poll_interval),
        pass_through_header=str(args.pass_through_header),
        cancel_after=float(args.cancel_after),
        scenarios=tuple(args.scenario) if args.scenario else SCENARIOS,
    )


def main(argv: list[str]) -> int:
    """Run the scenarios, write the report, return the exit status."""
    settings = parse_args(argv)
    tenant = f"e2e-{uuid.uuid4().hex}"
    started_at = datetime.now(UTC).isoformat()
    started = time.monotonic()
    gateway = Gateway(settings, tenant)
    try:
        outcomes = [run_scenario(gateway, name) for name in settings.scenarios]
    finally:
        gateway.close()
    report = {
        "base_url": settings.base_url,
        "model": settings.model,
        "tenant": tenant,
        "started_at": started_at,
        "wall_seconds": round(time.monotonic() - started, 3),
        "passed": all(outcome.passed for outcome in outcomes),
        "scenarios": [asdict(outcome) for outcome in outcomes],
    }
    settings.report.parent.mkdir(parents=True, exist_ok=True)
    settings.report.write_text(json.dumps(report, indent=2) + "\n")
    for outcome in outcomes:
        verdict = "PASS" if outcome.passed else "FAIL"
        print(f"{verdict} {outcome.name} {outcome.status} {outcome.wall_seconds}s {outcome.request_counts}")
        for failure in outcome.failures[:20]:
            print(f"    {failure}")
    print(f"report: {settings.report}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
