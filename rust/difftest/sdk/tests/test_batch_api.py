"""The batch and files workflow through the official OpenAI Python client."""

import json
import time
from dataclasses import dataclass
from pathlib import Path

import openai
from openai.types import Batch, FileObject

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "vcr-dataset.jsonl"
MODEL = "difftest-model"
TERMINAL = frozenset({"completed", "failed", "expired", "cancelled"})
BATCH_TIMEOUT_SECS = 120.0
POLL_INTERVAL_SECS = 0.5


@dataclass(frozen=True)
class FixtureRow:
    """A prompt and the completion the inference target replays for it."""

    prompt: str
    response: str


@dataclass(frozen=True)
class BatchLine:
    """One request line of a batch input file."""

    custom_id: str
    prompt: str
    max_tokens: int = 400

    def to_json(self) -> str:
        return json.dumps(
            {
                "custom_id": self.custom_id,
                "method": "POST",
                "url": "/v1/completions",
                "body": {"model": MODEL, "prompt": self.prompt, "max_tokens": self.max_tokens},
            }
        )


@dataclass(frozen=True)
class OutputLine:
    """The parts of a batch output line the suite checks."""

    custom_id: str
    status_code: int
    text: str

    @classmethod
    def parse(cls, raw: str) -> "OutputLine":
        line = json.loads(raw)
        response = line["response"]
        return cls(
            custom_id=line["custom_id"],
            status_code=response["status_code"],
            text=response["body"]["choices"][0]["text"],
        )


def load_fixtures() -> list[FixtureRow]:
    rows: list[FixtureRow] = []
    for raw in FIXTURES.read_text().splitlines():
        row = json.loads(raw)
        rows.append(FixtureRow(prompt=row["prompt"], response=row["response"]))
    return rows


def fixture_for(keyword: str) -> FixtureRow:
    return next(row for row in load_fixtures() if row.prompt.startswith(f"Difftest prompt {keyword}."))


def upload_lines(client: openai.OpenAI, lines: list[BatchLine]) -> FileObject:
    content = "".join(f"{line.to_json()}\n" for line in lines).encode()
    return client.files.create(file=("input.jsonl", content), purpose="batch")


def create_batch(client: openai.OpenAI, lines: list[BatchLine]) -> Batch:
    input_file = upload_lines(client, lines)
    return client.batches.create(
        input_file_id=input_file.id,
        endpoint="/v1/completions",
        completion_window="24h",
    )


def wait_for(client: openai.OpenAI, batch_id: str, statuses: frozenset[str]) -> Batch:
    deadline = time.monotonic() + BATCH_TIMEOUT_SECS
    while True:
        batch = client.batches.retrieve(batch_id)
        if batch.status in statuses:
            return batch
        assert time.monotonic() < deadline, f"batch {batch_id} stuck in {batch.status}"
        time.sleep(POLL_INTERVAL_SECS)


def test_batch_runs_to_completion(client: openai.OpenAI) -> None:
    rows = {keyword: fixture_for(keyword) for keyword in ("alpha", "bravo", "charlie")}
    lines = [BatchLine(custom_id=f"c-{keyword}", prompt=row.prompt) for keyword, row in rows.items()]
    created = create_batch(client, lines)
    assert created.status in {"validating", "in_progress"}
    assert created.endpoint == "/v1/completions"

    finished = wait_for(client, created.id, TERMINAL)
    assert finished.status == "completed"
    assert finished.request_counts is not None
    assert (finished.request_counts.total, finished.request_counts.completed) == (3, 3)
    assert finished.output_file_id is not None

    output_file = client.files.retrieve(finished.output_file_id)
    assert output_file.purpose == "batch_output"
    output = [OutputLine.parse(raw) for raw in client.files.content(finished.output_file_id).text.splitlines() if raw]
    assert [line.custom_id for line in output] == [line.custom_id for line in lines]
    for line in output:
        expected = rows[line.custom_id.removeprefix("c-")].response
        assert line.status_code == 200
        assert line.text and expected.startswith(line.text), (line.text, expected)


def test_cancel_running_batch(client: openai.OpenAI) -> None:
    slow = fixture_for("slow")
    created = create_batch(client, [BatchLine(custom_id=f"slow-{index:02}", prompt=slow.prompt) for index in range(20)])
    cancelled = client.batches.cancel(created.id)
    assert cancelled.id == created.id
    assert cancelled.status in {"cancelling", "cancelled"}
    finished = wait_for(client, created.id, TERMINAL)
    assert finished.status == "cancelled"
    assert finished.cancelled_at is not None


def test_file_lifecycle(client: openai.OpenAI) -> None:
    uploaded = upload_lines(client, [BatchLine(custom_id="c-1", prompt=fixture_for("alpha").prompt)])
    assert uploaded.purpose == "batch"
    assert uploaded.filename == "input.jsonl"
    assert client.files.retrieve(uploaded.id).id == uploaded.id
    assert json.loads(client.files.content(uploaded.id).text)["custom_id"] == "c-1"
    deleted = client.files.delete(uploaded.id)
    assert (deleted.id, deleted.deleted) == (uploaded.id, True)
    try:
        client.files.retrieve(uploaded.id)
    except openai.NotFoundError:
        pass
    else:
        raise AssertionError("deleted file is still retrievable")


def test_list_files_auto_paginates(client: openai.OpenAI) -> None:
    line = BatchLine(custom_id="c-1", prompt=fixture_for("alpha").prompt)
    uploaded = {upload_lines(client, [line]).id for _ in range(5)}
    listed = [file.id for file in client.files.list(limit=2)]
    assert len(listed) == len(set(listed))
    assert set(listed) == uploaded
    assert {file.id for file in client.files.list(purpose="batch", limit=3)} == uploaded


def test_list_batches_auto_paginates(client: openai.OpenAI) -> None:
    input_file = upload_lines(client, [BatchLine(custom_id="c-1", prompt=fixture_for("bravo").prompt)])
    created = {
        client.batches.create(input_file_id=input_file.id, endpoint="/v1/completions", completion_window="24h").id
        for _ in range(3)
    }
    listed = [batch.id for batch in client.batches.list(limit=2)]
    assert len(listed) == len(set(listed))
    assert set(listed) == created


def test_other_tenant_sees_nothing(client: openai.OpenAI, other_client: openai.OpenAI) -> None:
    uploaded = upload_lines(client, [BatchLine(custom_id="c-1", prompt=fixture_for("alpha").prompt)])
    try:
        other_client.files.retrieve(uploaded.id)
    except openai.NotFoundError:
        pass
    else:
        raise AssertionError("another tenant can read the file")
    assert [file.id for file in other_client.files.list()] == []
