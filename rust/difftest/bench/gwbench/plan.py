"""Quick and full measurement plans."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from gwbench.common import Json
from gwbench.stack import SideName

OPS = (
    "upload_small",
    "upload_large",
    "file_retrieve",
    "file_list",
    "file_content",
    "batch_create",
    "batch_retrieve",
    "batch_list",
    "batch_cancel",
)
MAX_FILE_BYTES = 4 * 1024 * 1024
SMALL_FILE_BYTES = 4 * 1024
LARGE_FILE_BYTES = MAX_FILE_BYTES - 8 * 1024
UPLOAD_LARGE_MAX_CONCURRENCY = 32
K6_STARTUP_OVERHEAD_S = 4.0


@dataclass(frozen=True)
class Plan:
    """Every knob of one benchmark run."""

    mode: str
    startup_starts: int
    idle_settle_s: int
    idle_samples: int
    api_concurrency: tuple[int, ...]
    api_warmup_s: int
    api_duration_s: int
    api_reps: int
    api_seed_files: int
    api_seed_batches: int
    api_list_limit: int
    loadgen_cpus: float
    loadgen_memory: str
    batch_sizes: tuple[int, ...]
    batch_runs: int
    batch_poll_s: float
    ops: tuple[str, ...] = OPS

    def to_json(self) -> dict[str, Json]:
        """The plan as recorded in results.json."""
        raw = asdict(self)
        raw["api_concurrency"] = list(self.api_concurrency)
        raw["batch_sizes"] = list(self.batch_sizes)
        raw["ops"] = list(self.ops)
        raw["max_file_bytes"] = MAX_FILE_BYTES
        raw["small_file_bytes"] = SMALL_FILE_BYTES
        raw["large_file_bytes"] = LARGE_FILE_BYTES
        raw["upload_large_max_concurrency"] = UPLOAD_LARGE_MAX_CONCURRENCY
        return {key: value for key, value in raw.items()}

    def concurrency_for(self, op: str) -> tuple[int, ...]:
        """Concurrency levels measured for `op`."""
        if op == "upload_large":
            return tuple(c for c in self.api_concurrency if c <= UPLOAD_LARGE_MAX_CONCURRENCY)
        return self.api_concurrency

    def api_runs(self) -> int:
        """k6 runs in the api phase, every side."""
        return len(SideName) * self.api_reps * sum(len(self.concurrency_for(op)) for op in self.ops)

    def estimate_api_s(self) -> float:
        """Expected wall time of the api phase."""
        return self.api_runs() * (self.api_warmup_s + self.api_duration_s + K6_STARTUP_OVERHEAD_S)


QUICK = Plan(
    mode="quick",
    startup_starts=3,
    idle_settle_s=5,
    idle_samples=3,
    api_concurrency=(1, 16),
    api_warmup_s=1,
    api_duration_s=3,
    api_reps=1,
    api_seed_files=10,
    api_seed_batches=10,
    api_list_limit=20,
    loadgen_cpus=2.0,
    loadgen_memory="2g",
    batch_sizes=(100, 1000),
    batch_runs=1,
    batch_poll_s=0.1,
)

FULL = Plan(
    mode="full",
    startup_starts=20,
    idle_settle_s=10,
    idle_samples=5,
    api_concurrency=(1, 8, 32, 128),
    api_warmup_s=3,
    api_duration_s=10,
    api_reps=3,
    api_seed_files=50,
    api_seed_batches=50,
    api_list_limit=20,
    loadgen_cpus=2.0,
    loadgen_memory="2g",
    batch_sizes=(100, 1000, 10000),
    batch_runs=5,
    batch_poll_s=0.1,
)
