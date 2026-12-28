// Link against the staged V2 static library and use the real pool and factory.
#include "urma_data_rx_slot.h"
#include "urma_setting.h"
#include "ute_sequence.h"
#ifdef UTE_HAS_POSIX_CODES
#include "common/ubsocket_errno.h"
#endif
#include <cstdio>
#include <memory>

using namespace ock::ubs::urma;
int main()
{
#ifdef UTE_HAS_POSIX_CODES
    if (ock::ubs::TransToPosixErrno(ock::ubs::UBS_POSIX_EAGAIN) != EAGAIN ||
        ock::ubs::TransToPosixErrno(ock::ubs::UBS_POSIX_EINVAL) != EINVAL)
        return 7;
    std::puts("PASS: V2 internal EAGAIN/EINVAL translation");
#endif
    constexpr uint64_t mod = URMA_SEQ_WIRE_MOD;
    if (ute::RecoverForward(0, mod - 1, mod) != mod || ute::RecoverForward(mod - 1, mod, mod) ||
        ute::RecoverForward(mod / 2, 0, mod) || ute::RecoverForward(mod - 1, UINT64_MAX - 1, mod))
        return 8;
    if (UrmaDataSlotPool::Instance().Init() != 0)
        return 1;
    UrmaSetting::UBS_RX_QUEUE_TYPE = RxQueueType::HEAP;
    std::unique_ptr<SlotQueue> queue(SlotQueue::Create());
    if (!queue || queue->Init() != 0)
        return 2;
    for (uint64_t base = 0; base < 65536; base += 128)
    {
        for (uint64_t i = 128; i > 0; --i)
        {
            bool duplicate = false;
            auto sn = base + i - 1;
            auto *slot = queue->Claim(sn, duplicate);
            if (!slot || duplicate || slot->seq_no != sn)
                return 3;
            if (queue->Claim(sn, duplicate) || !duplicate)
                return 4;
            queue->Publish(*slot);
            if (sn > base && queue->Find(sn))
                return 5;
        }
        for (uint64_t i = 0; i < 128; ++i)
        {
            auto *slot = queue->Find(base + i);
            if (!slot || !queue->Retire(*slot))
                return 6;
        }
    }
    queue->ReleaseAll();
    queue.reset();
    std::puts("PASS: 65536 messages using V2 pool + factory");
}
