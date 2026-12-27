"""Create a separate ubscomm V2 source tree with the HEAP adapter enabled as an option."""
import argparse
from pathlib import Path
import shutil

HERE = Path(__file__).resolve().parent
CORE = Path("src/ubsocket/csrc/core/urma")


def edits(root):
    base = root / CORE
    tx = base / "tx_rx"
    files = {}

    def replace(path, old, new, count=1):
        if path not in files:
            files[path] = path.read_text(encoding="utf8")
        if files[path].count(old) != count:
            raise ValueError(f"baseline mismatch in {path}: {old[:70]}")
        files[path] = files[path].replace(old, new)

    h = base / "urma_setting.h"
    c = base / "urma_setting.cpp"
    replace(h, "enum class RxQueueType : uint8_t {", "enum class RxQueueType : uint8_t {\n    HEAP = 2,")
    replace(c, '"array|list"', '"array|list|heap"')
    replace(c, 'UBS_RX_QUEUE_TYPE == RxQueueType::LIST ? "list" : "array"',
            'UBS_RX_QUEUE_TYPE == RxQueueType::HEAP ? "heap" : (UBS_RX_QUEUE_TYPE == RxQueueType::LIST ? "list" : "array")')
    replace(c, '/* StrEnumRule has validated the value is "array" or "list" */\n        UBS_RX_QUEUE_TYPE = (str_env_value == "list") ? RxQueueType::LIST : RxQueueType::ARRAY;',
            '''UBS_RX_QUEUE_TYPE = str_env_value == "heap" ? RxQueueType::HEAP :
                            (str_env_value == "list" ? RxQueueType::LIST : RxQueueType::ARRAY);''')
    h = tx / "urma_data_rx_slot.h"
    c = tx / "urma_data_rx_slot.cpp"
    marker = "    virtual DataSlot *Insert(uint64_t seq_no) noexcept = 0;"
    replace(h, marker, marker + '''
    virtual DataSlot *Claim(uint64_t sn, bool &duplicate) noexcept
    {
        duplicate = false;
        return Insert(sn);
    }
    virtual void Publish(DataSlot &slot) noexcept
    {
        slot.rx_state.store(URMA_RX_STS_DATA_READY, std::memory_order_release);
    }''')
    replace(c, '#include "urma_setting.h"', '#include "urma_setting.h"\n#include "ute_heap_slot.h"')
    marker = "    if (UrmaSetting::UBS_RX_QUEUE_TYPE == RxQueueType::ARRAY) {"
    replace(c, marker, '''    if (UrmaSetting::UBS_RX_QUEUE_TYPE == RxQueueType::HEAP) {
        return new (std::nothrow) HeapSlotQueue();
    }
''' + marker)
    rx = tx / "urma_data_rx_ops.cpp"
    replace(rx, '#include "urma_data_rx_ops.h"', '#include "urma_data_rx_ops.h"\n#include "ute_sequence.h"')
    replace(rx, "    seq_no = RecoverSeqNo(seq_no, consumed);\n    if (seq_no < consumed) {",
            """    const auto gap = ::ute::ForwardGap(seq_no & (URMA_SEQ_WIRE_MOD - 1), consumed, URMA_SEQ_WIRE_MOD);
    if (gap >= URMA_SEQ_WIRE_HALF || gap >= INVALID_SEQ - consumed) {
        dropReceivedPage();
        return UBS_LATER_SEQ;
    }
    seq_no = RecoverSeqNo(seq_no, consumed);
    if (seq_no < consumed) {""")
    replace(rx, 'DataSlot *slot = slots_->Insert(seq_no);', '''bool alreadyClaimed = false;
    DataSlot *slot = slots_->Claim(seq_no, alreadyClaimed);
    if (alreadyClaimed) {
        dropReceivedPage();
        return UBS_LATER_SEQ;
    }''')
    replace(rx, "slot->rx_state.store(URMA_RX_STS_DATA_READY, std::memory_order_release);",
            "slots_->Publish(*slot);", 2)
    replace(rx, "slot.rx_state.store(URMA_RX_STS_DATA_READY, std::memory_order_release);",
            "slots_->Publish(slot);")
    replace(rx, "ReleaseSharedPage(write_imm);\n        return UBS_OK;\n    }\n    auto post_res = PostComposeReads",
            "ReleaseSharedPage(write_imm);\n        return seq_no == consume_seq_no_.load(std::memory_order_acquire) ? UBS_OK : UBS_LATER_SEQ;\n    }\n    auto post_res = PostComposeReads")
    txh = tx / "urma_data_tx_ops.h"
    replace(txh, '#include <cstdint>', '#include <cstdint>\n#include "ute_sequence.h"')
    replace(txh, '''const auto status = post();
        auto advanceOnSuccess = MakeScopeExit([this] { ++seq_gen_; }, status == URMA_SUCCESS);
        return status;''', 'return ::ute::PostOne(seq_gen_, post, static_cast<urma_status_t>(URMA_SUCCESS));')
    return files


def stage(src, dst):
    src, dst = src.resolve(), dst.resolve()
    if dst.exists() or src in dst.parents:
        raise ValueError("use a new destination outside the source tree")
    files = edits(src)
    shutil.copytree(src, dst, symlinks=True, ignore=shutil.ignore_patterns(".git"))
    for path, data in files.items():
        out = dst / path.relative_to(src)
        if out.resolve() != out:
            raise ValueError(f"unexpected symlink {out}")
        out.write_text(data, encoding="utf8")
    for header in [HERE / "ute_heap_slot.h", HERE.parent / "ute_sequence.h"]:
        with (dst / CORE / "tx_rx" / header.name).open("xb") as out:
            out.write(header.read_bytes())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    stage(args.source, args.destination)
