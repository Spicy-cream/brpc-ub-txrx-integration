"""Apply the reviewed 8097e02e integration to a separate ubscomm source tree."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
CORE = Path("src/ubsocket/csrc/core/urma")
PATCH = HERE / "ubscomm.patch"
FILES = [CORE / name for name in (
    "urma_setting.h", "urma_setting.cpp", "tx_rx/urma_data_rx_slot.h",
    "tx_rx/urma_data_rx_slot.cpp", "tx_rx/urma_data_rx_ops.cpp", "tx_rx/urma_data_tx_ops.h")]
HEADERS = [HERE / "ute_heap_slot.h", HERE.parents[1] / "src/ute/ordering/ute_sequence.h"]


def fingerprint(root):
    digest = hashlib.sha256()
    for path in FILES:
        digest.update(path.as_posix().encode() + b"\0")
        digest.update((root / path).read_text(encoding="utf8").encode() + b"\0")
    return digest.hexdigest()


def identify(root):
    value = fingerprint(root)
    known = json.loads((HERE / "baselines.json").read_text())
    return next((commit for commit, expected in known.items() if expected == value), "unrecognized")


def edits(root):
    """Apply only to a disposable copy, even during the differential test."""
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp)
        for path in FILES:
            (target / path).parent.mkdir(parents=True, exist_ok=True)
            (target / path).write_bytes((root / path).read_text(encoding="utf8").encode())
        subprocess.run(["git", "apply", "--no-index", "--whitespace=error", str(PATCH)],
                       cwd=target, check=True)
        data = {root / path: (target / path).read_text(encoding="utf8") for path in FILES}
    rx = data[root / CORE / "tx_rx/urma_data_rx_ops.cpp"]
    if (rx.count("slots_->Publish(") != 3 or rx.count("slots_->Claim(") != 1
            or "rx_state.store(URMA_RX_STS_DATA_READY" in rx):
        raise ValueError("Review RX claim and publication sites before staging")
    return data


def stage(src, dst):
    src, dst = src.resolve(), dst.resolve()
    if dst.exists() or src in dst.parents:
        raise ValueError("use a new destination outside the source tree")
    files = edits(src)
    for header in HEADERS:
        path = src / CORE / "tx_rx" / header.name
        if path.exists() or path.is_symlink():
            raise FileExistsError(path)
    for path in files:
        if path.resolve() != path:
            raise ValueError(f"unexpected symlink {path}")
    shutil.copytree(src, dst, symlinks=True, ignore=shutil.ignore_patterns(".git"))
    for path, data in files.items():
        (dst / path.relative_to(src)).write_bytes(data.encode())
    for header in HEADERS:
        shutil.copyfile(header, dst / CORE / "tx_rx" / header.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path, nargs="?", help="omit for a read-only compatibility check")
    args = parser.parse_args()
    print("Six integration files match:", identify(args.source))
    if args.destination is None:
        edits(args.source)
        print("Patch and publication checks passed")
    else:
        stage(args.source, args.destination)
