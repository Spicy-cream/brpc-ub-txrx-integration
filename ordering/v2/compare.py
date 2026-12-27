"""Compile upstream queue algorithms in a temporary directory, replacing SDK dependencies."""
from pathlib import Path
import argparse
import re
import subprocess
import tempfile
import os
from stage import CORE, HERE, edits


def without_local_includes(source):
    return re.sub(r'^#include ".*?"\s*$', '', source, flags=re.M)


def run(v1, v2, temp, sanitize):
    umq = v1 / CORE.parent / "umq"
    paths = [umq / "../../common/ubsocket_fast_heap.h", umq / "umq_bounded_seq.h",
             umq / "umq_intrusive_buf_queue.h", umq / "umq_buffer_receive_queue.h",
             umq / "umq_buffer_receive_queue.cpp"]
    source = "\n".join(without_local_includes(path.read_text()) for path in paths)
    (temp / "v1.inc").write_text(source)
    tx = v2 / CORE / "tx_rx"
    patched = edits(v2)
    h = patched[tx / "urma_data_rx_slot.h"]
    # Keep the actual DataSlot layout and SlotQueue classes; WR construction uses SDK types.
    h = without_local_includes(h[:h.index("struct BuildReadWrCtx {")] +
                               "struct BuildReadWrCtx;\n" + h[h.index("struct alignas(64) DataSlot"):])
    (temp / "urma_data_rx_slot.h").write_text(h)
    c = patched[tx / "urma_data_rx_slot.cpp"]
    # Keep the factory, ARRAY and LIST. Replace the hardware resource release hooks.
    c = c[c.index("namespace ock {"):c.index("/* ---- SlotQueue:")] + c[c.index("/* ---- ArraySlotQueue:"):]
    (temp / "v2.inc").write_text(c)
    flags = ["-g", "-O1", "-fsanitize=address,undefined", "-no-pie"] if sanitize else ["-O3"]
    cmd = [os.environ.get("CXX", "g++"), "-std=c++17", "-pthread", *flags,
           "-I", str(temp), "-I", str(HERE.parent), str(HERE / "compare.cpp"),
           str(HERE.parent / "ordering.cpp"), "-o", str(temp / "compare")]
    subprocess.run(cmd, check=True)
    subprocess.run([str(temp / "compare")], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("v1", type=Path)
    parser.add_argument("v2", type=Path)
    parser.add_argument("--sanitize", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(args.v1, args.v2, Path(tmp), args.sanitize)
