"""Image and binary sizes."""

from __future__ import annotations

import json
import tarfile
import tempfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import IO

from gwbench.common import Json, log, sh
from gwbench.stack import IMAGE_SIDES, SIDES, SideName

STRIP_IMAGE = "docker.io/library/rust:1-bookworm"
METHOD = (
    "Uncompressed image size is the runtime's image Size (sum of uncompressed layers). Compressed size "
    "is the sum of each layer tar from `docker save` compressed with gzip level 6, the compression a "
    "registry push applies; the image config blob is not counted. Binaries are copied out of the image "
    "with `docker cp`; `stripped_bytes` is the size after `strip --strip-all` (binutils in "
    f"{STRIP_IMAGE}) to compare like with like."
)


@dataclass(frozen=True)
class Binary:
    """One executable or shared library inside an image."""

    name: str
    path: str
    kind: str


BINARIES: dict[SideName, list[Binary]] = {
    SideName.GO: [
        Binary("apiserver", "/app/apiserver", "executable"),
        Binary("batch-processor", "/app/batch-processor", "executable"),
        Binary("batch-gc", "/app/batch-gc", "executable"),
    ],
    SideName.RUST: [
        Binary("batch-gateway", "/usr/local/bin/batch-gateway", "executable"),
        Binary("libssl.so.3", "/usr/lib64/libssl.so.3", "shared_library"),
        Binary("libcrypto.so.3", "/usr/lib64/libcrypto.so.3", "shared_library"),
    ],
}


def gzip_size(stream: IO[bytes]) -> tuple[int, int]:
    """Uncompressed and gzip -6 compressed byte counts of a stream."""
    compressor = zlib.compressobj(6, zlib.DEFLATED, 31)
    raw = 0
    packed = 0
    while chunk := stream.read(1 << 20):
        raw += len(chunk)
        packed += len(compressor.compress(chunk))
    packed += len(compressor.flush())
    return raw, packed


def image_layers(ref: str, work: Path) -> list[tuple[str, int, int]]:
    """Per-layer name, uncompressed and compressed sizes from `docker save`."""
    archive = work / "image.tar"
    sh(["docker", "save", "-o", str(archive), ref], timeout=300)
    layers: list[tuple[str, int, int]] = []
    with tarfile.open(archive) as tar:
        manifest_member = tar.extractfile("manifest.json")
        if manifest_member is None:
            raise ValueError(f"{ref}: docker save archive has no manifest.json")
        manifest = json.load(manifest_member)
        for layer in manifest[0]["Layers"]:
            member = tar.extractfile(layer)
            if member is None:
                raise ValueError(f"{ref}: layer {layer} missing from archive")
            raw, packed = gzip_size(member)
            layers.append((str(layer), raw, packed))
    archive.unlink()
    return layers


@dataclass(frozen=True)
class BinarySize:
    """Measured size of one binary."""

    binary: Binary
    size: int
    stripped_size: int
    description: str

    def to_json(self) -> dict[str, Json]:
        """The results.json row."""
        return {
            "name": self.binary.name,
            "path": self.binary.path,
            "kind": self.binary.kind,
            "bytes": self.size,
            "stripped_bytes": self.stripped_size,
            "file": self.description,
            "shipped_stripped": ", stripped" in self.description,
            "statically_linked": "statically linked" in self.description,
        }


def binaries(side: SideName, ref: str, work: Path) -> list[BinarySize]:
    """Sizes, file(1) description and strip-all size of each binary."""
    out = work / "bin"
    stripped = work / "stripped"
    out.mkdir()
    stripped.mkdir()
    container = sh(["docker", "create", ref]).strip()
    try:
        for binary in BINARIES[side]:
            sh(["docker", "cp", "-L", f"{container}:{binary.path}", str(out / binary.name)])
    finally:
        sh(["docker", "rm", container])
    sh(
        [
            "docker", "run", "--rm", "-v", f"{out}:/in:ro", "-v", f"{stripped}:/out", STRIP_IMAGE,
            "sh", "-c", 'for f in /in/*; do strip --strip-all -o "/out/$(basename "$f")" "$f"; done',
        ],
        timeout=120,
    )
    return [
        BinarySize(
            binary=binary,
            size=(out / binary.name).stat().st_size,
            stripped_size=(stripped / binary.name).stat().st_size,
            description=sh(["file", "-b", str(out / binary.name)]).strip(),
        )
        for binary in BINARIES[side]
    ]


def measure(work_root: Path) -> dict[str, Json]:
    """Size section of results.json; scratch files go under `work_root`."""
    result: dict[str, Json] = {"method": METHOD}
    for name in IMAGE_SIDES:
        side = SIDES[name]
        log(f"size: {side.label}")
        work_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=work_root) as tmp:
            work = Path(tmp)
            layers = image_layers(side.image, work)
            sizes = binaries(name, side.image, work)
        inspect = json.loads(sh(["docker", "image", "inspect", side.image]))[0]
        executables = [row for row in sizes if row.binary.kind == "executable"]
        result[name.value] = {
            "platform": f"{inspect.get('Os')}/{inspect.get('Architecture')}",
            "image_uncompressed_bytes": inspect.get("Size"),
            "image_compressed_bytes": sum(layer[2] for layer in layers),
            "layers": [
                {"layer": layer, "uncompressed_bytes": raw, "compressed_bytes": packed}
                for layer, raw, packed in layers
            ],
            "binaries": [row.to_json() for row in sizes],
            "executables_total_bytes": sum(row.size for row in executables),
            "executables_total_stripped_bytes": sum(row.stripped_size for row in executables),
        }
    return result
