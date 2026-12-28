#include "ordering.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <numeric>
#include <random>
#include <thread>
#define CHECK(x)                                                                                                       \
    do                                                                                                                 \
    {                                                                                                                  \
        if (!(x))                                                                                                      \
        {                                                                                                              \
            std::cerr << __LINE__ << " failed " << #x << '\n';                                                         \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (false)
#define ALWAYS_INLINE inline
#define UNLIKELY(x) (x)
#define UBS_VLOG_WARN(...) ((void)0)
#define UBS_VLOG_ERR(...) ((void)0)
#define UBS_VLOG_DEBUG(...) ((void)0)
enum
{
    UBS_OK = 0,
    UBS_ERROR = -1,
    UMQ_BUF_SUCCESS = 0,
    UMQ_FAKE_BUF_FC_UPDATE = 10,
    UBS_RX_FRAGMENT_PAYLOAD = 1
};
constexpr int RM_CTP = 1;
struct GlobalSetting
{
    static constexpr int UBS_RX_DEPTH = 4096;
};
struct UmqSetting
{
    enum : uint32_t
    {
        UMQ_SOCKET_SEQ_NUM_BIT_WIDTH = 24,
        UMQ_SOCKET_SEQ_NUM_MAX = ute::V1 - 1,
        UMQ_PROBE_USER_DATA_ID = ute::V1,
        UMQ_UB_TRANS_MODE = 1,
        UMQ_O3_TIMEOUT_MS = 60000
    };
};
struct MemoryBudget
{
};
struct umq_buf_pro_t
{
    struct
    {
        uint32_t user_data;
    } imm;
    uint64_t rsvd1 = 0;
};
struct umq_buf_t
{
    umq_buf_pro_t *qbuf_ext;
    umq_buf_t *qbuf_next = nullptr;
    int status = 0, rsvd1 = 0;
    void *buf_data = nullptr;
    uint32_t data_size = 0;
};
static bool HasRxCharge(const umq_buf_t *)
{
    return true;
}
static void DiscardRxChain(std::shared_ptr<MemoryBudget>, umq_buf_t *)
{
}
#include "v1.inc"
struct Block
{
};
enum class RxQueueType
{
    ARRAY,
    LIST,
    HEAP
};
struct UrmaSetting
{
    inline static RxQueueType UBS_RX_QUEUE_TYPE = RxQueueType::HEAP;
    static constexpr int UBS_RX_MAX_IN_FLIGHT = 1024;
};
struct UrmaDataSlotPool
{
    static UrmaDataSlotPool &Instance()
    {
        static UrmaDataSlotPool p;
        return p;
    }
    void *Allocate()
    {
        return std::aligned_alloc(64, 64);
    }
    void Free(void *p)
    {
        std::free(p);
    }
};
#include "ute_heap_slot.h"
#include "v2.inc"
using namespace ock::ubs::urma;
void SlotQueue::ReleaseSlot(DataSlot &x) noexcept
{
    x.seq_no = INVALID_SEQ;
    x.rx_state.store(URMA_RX_STS_IDLE);
}

static void WindowEdges()
{
    for (uint64_t mod : {ute::V1, ute::V2, uint64_t{257}})
    {
        const uint64_t half = (mod - 1) / 2;
        CHECK(ute::RecoverForward(0, mod - 1, mod) == mod);
        CHECK(ute::RecoverForward(half, mod, mod) == mod + half);
        CHECK(!ute::RecoverForward(half + 1, mod, mod));
        CHECK(!ute::RecoverForward(mod, 0, mod));
        CHECK(!ute::RecoverForward(mod - 1, mod, mod));
        CHECK(!ute::RecoverForward(UINT64_MAX % mod, UINT64_MAX - 1, mod));
    }
    HeapSlotQueue queue;
    // Keep the first slot parked while the index grows and rehashes colliding SNs.
    auto *first = queue.Insert(0);
    CHECK(first);
    first->rx_state.store(URMA_RX_STS_PARKED);
    for (uint64_t sn = 8; sn <= 128; sn += 8)
    {
        auto *slot = queue.Insert(sn);
        CHECK(slot);
        slot->rx_state.store(URMA_RX_STS_PARKED);
    }
    CHECK(queue.FindParked(0) == first && queue.FindParked(1)->seq_no == 8);
    for (uint64_t sn = 8; sn <= 128; sn += 8)
    {
        auto *slot = queue.Find(sn);
        CHECK(slot && slot->seq_no == sn);
        queue.Remove(*slot);
        CHECK(!queue.Find(sn));
    }
    queue.Publish(*first);
    CHECK(queue.Retire(*first));
    bool duplicate = false;
    CHECK(!queue.Claim(0, duplicate) && duplicate);
    queue.ReleaseAll();
    HeapSlotQueue single;
    CHECK(single.Insert(0));
    single.ReleaseAll();
    CHECK(!single.Insert(1));
}

static void Differential()
{
    using Original = ock::ubs::umq::UmqBufferReceiveQueue;
    Original original;
    ute::Session s{4, 1, false};
    ute::Receiver r(s, {ute::V1});
    HeapSlotQueue heap;
    CHECK(heap.Init() == 0);
    auto data = std::make_shared<uint8_t>(1);
    std::mt19937 rng(91);
    std::vector<unsigned> order(128);
    uint64_t consumed = 0;
    for (unsigned round = 0; round < 300; ++round)
    {
        std::iota(order.begin(), order.end(), 128 * round);
        if (round % 3 == 1)
            std::reverse(order.begin(), order.end());
        if (round % 3 == 2)
            std::shuffle(order.begin(), order.end(), rng);
        std::vector<umq_buf_pro_t> ext(256);
        std::vector<umq_buf_t> buf(256);
        unsigned idx = 0;
        for (auto n : order)
            for (unsigned copy = 0; copy < 2; ++copy)
            {
                ext[idx].imm.user_data = n;
                buf[idx].qbuf_ext = &ext[idx];
                CHECK(original.Enqueue(&buf[idx++]) == Original::OpResult::OK);
                auto a = r.Begin({s, n, 1, n});
                bool dup = false;
                auto *slot = heap.Claim(n, dup);
                CHECK(dup == (copy != 0));
                if (!copy)
                {
                    CHECK(slot && a.status == ute::Status::Ok);
                    CHECK(r.Commit(*a.key, {data, data.get(), 1}, 0) == ute::Status::Ok);
                    heap.Publish(*slot);
                }
                else
                    CHECK(!slot && (a.status == ute::Status::Duplicate || a.status == ute::Status::Stale));
                umq_buf_t *out[256];
                uint32_t count = 0;
                CHECK(original.DequeueBatch(out, 256, &count) == Original::OpResult::OK);
                CHECK(r.Expected() - consumed == count);
                for (unsigned i = 0; i < count; ++i)
                {
                    CHECK(out[i]->qbuf_ext->imm.user_data == consumed);
                    auto *p = heap.Find(consumed);
                    CHECK(p && heap.Retire(*p));
                    CHECK(r.Consume({s, consumed}, 0, 1) == ute::Status::Ok);
                    ++consumed;
                }
                CHECK(!heap.Find(consumed));
            }
        CHECK(consumed == 128 * (round + 1));
    }
    heap.ReleaseAll();
    std::cout << "PASS: V1 vs Receiver vs HEAP: " << consumed << " messages + same number of duplicates\n";
}
static void Race()
{
    uint64_t seq = 0;
    CHECK(ute::PostOne(seq, [] { return -1; }, 0) == -1 && seq == 0);
    CHECK(ute::PostOne(seq, [] { return 0; }, 0) == 0 && seq == 1);
    HeapSlotQueue h;
    std::atomic<int> winners{0};
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i)
        workers.emplace_back([&] {
            bool dup = false;
            if (auto *p = h.Claim(0, dup))
            {
                ++winners;
                p->rx_state.store(URMA_RX_STS_PARKED);
            }
            else
                CHECK(dup);
        });
    for (auto &t : workers)
        t.join();
    CHECK(winners == 1);
    auto *p = h.FindParked(0);
    CHECK(p && !h.FindParked(1));
    p->rx_state.store(URMA_RX_STS_READING);
    auto *q = h.Insert(1);
    h.Publish(*q);
    CHECK(!h.Find(1) && !h.Retire(*q));
    h.Publish(*p);
    CHECK(h.Find(1) == q && h.Retire(*p) && h.Retire(*q));
    auto *pending = h.Insert(2);
    h.Remove(*pending);
    CHECK(!h.Find(2));
    h.ReleaseAll();
}
static void Bench(RxQueueType mode, const char *label, unsigned width)
{
    UrmaSetting::UBS_RX_QUEUE_TYPE = mode;
    std::unique_ptr<SlotQueue> q(SlotQueue::Create());
    CHECK(q && q->Init() == 0);
    std::mt19937 rng(5);
    std::vector<unsigned> order(width);
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), rng);
    using Clock = std::chrono::steady_clock;
    constexpr unsigned count = 65536;
    auto begin = Clock::now();
    for (unsigned base = 0; base < count; base += width)
    {
        for (unsigned off : order)
        {
            bool dup = false;
            auto *p = q->Claim(base + off, dup);
            CHECK(p && !dup);
            q->Publish(*p);
        }
        for (unsigned off = 0; off < width; ++off)
        {
            auto *p = q->Find(base + off);
            CHECK(p && p->seq_no == base + off && q->Retire(*p));
        }
    }
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count();
    std::cout << label << "," << width << "," << double(ns) / count << "\n";
    q->ReleaseAll();
}
int main()
{
    WindowEdges();
    Race();
    Differential();
    std::cout << "queue,width,ns_per_message\n";
    for (unsigned w : {1, 16, 128, 1024})
    {
        Bench(RxQueueType::LIST, "list", w);
        Bench(RxQueueType::ARRAY, "array", w);
        Bench(RxQueueType::HEAP, "heap", w);
    }
}
