// Link against the staged V2 static library and use the real pool and factory.
#include "urma_data_rx_slot.h"
#include "urma_setting.h"
#include <cstdio>
#include <memory>

using namespace ock::ubs::urma;
int main()
{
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
