// Build the native adapter only in a checkout with TX/RX contracts.
#if __has_include("ute/txrx/contracts/txrx_interfaces.h")
#include "txrx_reorder.h"
#include "ute/txrx/protocol/txrx_wire_frame.h"
#include <array>
#include <mutex>
#include <stdexcept>
#include <unordered_map>
#include "gap_deadline.h"
#include "ute_sequence.h"

namespace ock::ute::ordering {
namespace {
using txrx::RxView;
using txrx::SessionId;
using AcceptStatus = txrx::IReorderWindow::AcceptStatus;
// The largest 24-bit value is reserved for control. Extended RX positions
// count business messages only, so the predecessor of zero is CONTROL_SN - 1.
constexpr uint32_t MODULUS = txrx::UBS_CTRL_CONTROL_SN;
constexpr uint32_t MAX_FORWARD = (MODULUS - 1) / 2;
static_assert(MODULUS == txrx::IMM_USER_DATA_MASK);

uint32_t Successor(uint32_t sn)
{
    return sn + 1 == MODULUS ? 0 : sn + 1;
}

// Descriptors borrow the engine's rxHolds_. Only ProtocolEngine releases pages.
struct Entry {
    std::vector<RxView> views;
    size_t offset = 0;
    uint64_t admittedNs = 0;
};

struct SessionWindow {
    SessionWindow(uint32_t first, uint32_t depth, uint64_t timeout)
        : next(first),
          deliver(first),
          expected(first),
          capacity(depth),
          gapNs(timeout)
    {
    }
    uint32_t next;
    bool canRollback = false;
    uint64_t deliver, expected;
    uint32_t capacity;
    uint64_t gapNs;
    uint64_t deadline = 0;
    bool failed = false;
    std::unordered_map<uint64_t, Entry> entries;
    std::vector<uint64_t> heap;

    void Refresh(uint64_t now, bool advanced)
    {
        // Pending entries beyond a missing head are not in the ready heap yet.
        if (entries.size() == expected - deliver) {
            deadline = 0;
            return;
        }
        const auto head = entries.find(expected);
        const auto since = head == entries.end() ? now : head->second.admittedNs;
        deadline = HeadDeadline(advanced ? 0 : deadline, since, gapNs);
    }

    AcceptStatus Admit(uint32_t wire, uint32_t maxParts, uint64_t now)
    {
        if (failed)
            return AcceptStatus::GAP_EXCEEDED;
        if (wire >= MODULUS)
            return AcceptStatus::GAP_EXCEEDED;
        const auto delta = ::ute::ForwardGap(wire, deliver, MODULUS);
        if (delta > MAX_FORWARD)
            return AcceptStatus::OUT_OF_WINDOW;
        // PR #8 silently drops OUT_OF_WINDOW. A future gap outside the
        // negotiated window requires a terminal response instead.
        if (delta >= capacity || delta >= UINT64_MAX - deliver)
            return AcceptStatus::GAP_EXCEEDED;
        const uint64_t sn = deliver + delta;
        if (entries.count(sn))
            return AcceptStatus::DUPLICATE;
        // Commit is void. Reserve both allocations here, while NO_MEMORY
        // can still be reported. Each pending out-of-order SN can push once.
        try {
            Entry pending;
            pending.admittedNs = now;
            pending.views.reserve(maxParts);
            if (sn != expected && heap.capacity() <= entries.size()) {
                heap.reserve(std::min<size_t>(capacity, std::max<size_t>(entries.size() + 1, 2 * heap.capacity())));
            }
            entries.emplace(sn, std::move(pending));
        } catch (const std::bad_alloc &) {
            return AcceptStatus::NO_MEMORY;
        }
        deadline = HeadDeadline(deadline, now, gapNs);
        return AcceptStatus::ACCEPTED;
    }

    void Publish(uint32_t wire, const RxView *views, size_t n, uint64_t now, uint32_t maxParts)
    {
        if (failed)
            return;
        const auto position = ::ute::RecoverForward(wire, deliver, MODULUS);
        if (!position)
            return;
        const uint64_t sn = *position;
        auto it = entries.find(sn);
        if (it == entries.end() || !views || !n || n > maxParts) {
            // Trigger the existing gap fault path on RefreshGapTimer.
            failed = true;
            return;
        }
        if (!it->second.views.empty())
            return;
        auto &dst = it->second.views;
        dst.assign(views, views + n);
        const auto before = expected;
        ::ute::PublishReady(heap, expected, sn);
        Refresh(now, before != expected);
    }

    size_t Drain(RxView *out, size_t limit)
    {
        size_t used = 0;
        while (!failed && used < limit && deliver < expected) {
            auto it = entries.find(deliver);
            auto &e = it->second;
            const auto n = std::min(limit - used, e.views.size() - e.offset);
            std::copy_n(e.views.data() + e.offset, n, out + used);
            e.offset += n;
            used += n;
            if (e.offset == e.views.size()) {
                entries.erase(it);
                ++deliver;
            }
        }
        return used;
    }
};

// Keep raw references inside a single locked call. No engine callbacks
// or resource releases occur under the shard mutex.
struct Shard {
    std::mutex mutex;
    std::unordered_map<SessionId, SessionWindow> windows;
    SessionWindow *Find(SessionId id)
    {
        auto it = windows.find(id);
        return it == windows.end() ? nullptr : &it->second;
    }
};

class TxRxReorder final : public txrx::IReorderWindow {
    mutable std::array<Shard, 64> shards_;
    const uint32_t maxParts_, first_;
    Shard &For(SessionId id) const
    {
        return shards_[id % shards_.size()];
    }

public:
    TxRxReorder(uint32_t parts, uint32_t first) : maxParts_(parts), first_(first)
    {
        if (first >= MODULUS)
            throw std::invalid_argument("reserved or invalid initial sequence");
        if (!parts || parts > UINT16_MAX)
            throw std::invalid_argument("invalid fragment limit");
    }
    void Init(SessionId id, uint32_t depth, uint64_t timeout) override
    {
        if (!id || !depth || depth > MAX_FORWARD + 1)
            throw std::invalid_argument("invalid session or RX depth");
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        shard.windows.try_emplace(id, first_, depth, timeout);
    }
    void Clear(SessionId id) override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        shard.windows.erase(id);
    }
    uint32_t AllocSn(SessionId id) override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto *s = shard.Find(id);
        // Close(ABORT) can clear the window during vJetty Acquire.
        // SubmitOutbound rechecks ACTIVE before post. Return a disposable
        // value for that abandoned call without resurrecting the session.
        if (!s)
            return 0;
        s->canRollback = true;
        const auto sn = s->next;
        s->next = Successor(sn);
        return sn;
    }
    void RollbackSn(SessionId id, uint32_t sn) override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto *s = shard.Find(id);
        if (s && s->canRollback && sn < MODULUS && s->next == Successor(sn)) {
            s->next = sn;
            s->canRollback = false;
        }
    }
    AcceptStatus Accept(SessionId id, uint32_t sn, uint64_t now) override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto *s = shard.Find(id);
        return s ? s->Admit(sn, maxParts_, now) : AcceptStatus::OUT_OF_WINDOW;
    }
    void Commit(SessionId id, uint32_t sn, const RxView *views, size_t n, uint64_t now) override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        if (auto *s = shard.Find(id))
            s->Publish(sn, views, n, now, maxParts_);
    }
    size_t Fetch(SessionId id, RxView *out, size_t limit) override
    {
        if (!out || !limit)
            return 0;
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto *s = shard.Find(id);
        return s ? s->Drain(out, limit) : 0;
    }
    uint64_t GapDeadlineNs(SessionId id) const override
    {
        auto &shard = For(id);
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto *s = shard.Find(id);
        if (!s)
            return 0;
        return s->failed ? 1 : s->deadline;
    }
};
} // namespace
std::unique_ptr<txrx::IReorderWindow> MakeTxRxReorder(uint32_t maxFragGroups, uint32_t firstSn)
{
    return std::make_unique<TxRxReorder>(maxFragGroups, firstSn);
}
} // namespace ock::ute::ordering
#endif
