"""Gateway targets and OpenAI clients for the SDK suite."""

import os
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

import openai
import pytest

DEFAULT_TARGETS = "go=http://127.0.0.1:18080,rust=http://127.0.0.1:18180"
DEFAULT_TENANT_HEADER = "X-MaaS-Username"


@dataclass(frozen=True)
class Target:
    """One gateway the suite runs against."""

    name: str
    base_url: str
    tenant_header: str


def parse_targets(raw: str, tenant_header: str) -> list[Target]:
    """Parse `name=url,name=url` into targets."""
    targets: list[Target] = []
    for item in raw.split(","):
        name, sep, url = item.strip().partition("=")
        if not sep or not name or not url:
            raise ValueError(f"DIFFTEST_SDK_TARGETS entry {item!r} is not name=url")
        targets.append(Target(name=name, base_url=url.rstrip("/"), tenant_header=tenant_header))
    return targets


TARGETS = parse_targets(
    os.environ.get("DIFFTEST_SDK_TARGETS", DEFAULT_TARGETS),
    os.environ.get("DIFFTEST_SDK_TENANT_HEADER", DEFAULT_TENANT_HEADER),
)


def make_client(target: Target, tenant: str) -> openai.OpenAI:
    """An OpenAI client that sends `tenant` in the target's tenant header."""
    return openai.OpenAI(
        base_url=f"{target.base_url}/v1",
        api_key="difftest",
        default_headers={target.tenant_header: tenant},
        max_retries=0,
        timeout=30.0,
    )


@pytest.fixture(params=TARGETS, ids=[target.name for target in TARGETS])
def target(request: pytest.FixtureRequest) -> Target:
    """Each configured gateway, skipped when it is not listening."""
    candidate: Target = request.param
    probe = make_client(candidate, "difftest-sdk-probe")
    try:
        probe.files.list(limit=1)
    except openai.APIConnectionError:
        pytest.skip(f"{candidate.name} gateway is not reachable at {candidate.base_url}")
    finally:
        probe.close()
    return candidate


@pytest.fixture
def client(target: Target) -> Iterator[openai.OpenAI]:
    """A client bound to a fresh tenant on the target gateway."""
    sdk_client = make_client(target, f"difftest-sdk-{uuid.uuid4().hex}")
    yield sdk_client
    sdk_client.close()


@pytest.fixture
def other_client(target: Target) -> Iterator[openai.OpenAI]:
    """A client bound to a second fresh tenant on the same gateway."""
    sdk_client = make_client(target, f"difftest-sdk-other-{uuid.uuid4().hex}")
    yield sdk_client
    sdk_client.close()
