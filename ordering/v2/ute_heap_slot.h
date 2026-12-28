#pragma once
#include "urma_data_rx_slot.h"
#include "ute_sequence.h"
#include <mutex>
#include <new>

namespace ock::ubs::urma
{
// Full SN is the lookup key. Each DataSlot still belongs to the V2 pool.
// Readers can see a pending READ, but only the contiguous ready prefix.
// Keep the same quiescent teardown and pointer-lifetime contract as LIST.
class HeapSlotQueue final : public SlotQueue
{
    using Guard = std::lock_guard<std::mutex>;
    std::mutex mutex_;
    // A single active message needs neither a bucket array nor a heap allocation.
    DataSlot *single_ = nullptr;
    // Reuse the existing intrusive link. No hash-node allocation per message.
    std::vector<DataSlot *> buckets_;
    size_t live_ = 0;
    DataSlot **Locate(uint64_t sn) noexcept
    {
        auto **p = buckets_.empty() ? &single_ : &buckets_[sn & (buckets_.size() - 1)];
        while (*p && (*p)->seq_no != sn)
            p = &(*p)->next;
        return p;
    }
    void Grow()
    {
        std::vector<DataSlot *> next(std::max<size_t>(4, buckets_.size() * 2), nullptr);
        if (single_)
        {
            next[single_->seq_no & (next.size() - 1)] = single_;
            single_ = nullptr;
        }
        for (auto *p : buckets_)
        {
            while (p)
            {
                auto *rest = p->next;
                auto &head = next[p->seq_no & (next.size() - 1)];
                p->next = head;
                head = p;
                p = rest;
            }
        }
        buckets_.swap(next);
    }
    std::vector<uint64_t> heap_;
    DataSlot *spare_ = nullptr;
    uint64_t cursor_ = 0, expected_ = 0;
    bool closed_ = false;

    DataSlot *Acquire(uint64_t sn, bool &duplicate) noexcept
    {
        Guard guard(mutex_);
        duplicate = false;
        if (closed_ || sn == INVALID_SEQ)
            return nullptr;
        if (sn < cursor_)
        {
            duplicate = true;
            return nullptr;
        }
        auto *existing = live_ ? *Locate(sn) : nullptr;
        if (existing)
        {
            duplicate = true;
            return existing;
        }
        // Reserve before issuing a READ. Completion must never allocate.
        try
        {
            if (sn > expected_ && heap_.capacity() <= live_)
                heap_.reserve(std::max<size_t>(4, 2 * live_ + 1));
            if (single_ || (live_ && live_ == buckets_.size()))
                Grow();
        }
        catch (const std::bad_alloc &)
        {
            return nullptr;
        }
        DataSlot *p = spare_;
        if (p)
        {
            spare_ = p->next;
            p->next = nullptr;
        }
        else
        {
            void *mem = UrmaDataSlotPool::Instance().Allocate();
            if (!mem)
            {
                return nullptr;
            }
            p = new (mem) DataSlot();
        }
        p->seq_no = sn;
        auto &head = buckets_.empty() ? single_ : buckets_[sn & (buckets_.size() - 1)];
        p->next = head;
        head = p;
        ++live_;
        return p;
    }
    bool Detach(DataSlot &slot, bool retire) noexcept
    {
        {
            Guard guard(mutex_);
            const auto sn = slot.seq_no;
            if (!live_)
                return false;
            auto **link = Locate(sn);
            if (*link != &slot)
                return false;
            if (retire)
            {
                if (sn != cursor_ || sn >= expected_)
                    return false;
                ++cursor_;
            }
            else if (slot.rx_state.load(std::memory_order_acquire) == URMA_RX_STS_DATA_READY)
            {
                // ResetSlot is only for failed preparation / aborted READs.
                return false;
            }
            *link = slot.next;
            slot.next = nullptr;
            --live_;
            if (!live_ && heap_.capacity() > 64)
                std::vector<uint64_t>().swap(heap_);
        }
        ReleaseSlot(slot);
        Guard guard(mutex_);
        slot.next = spare_;
        spare_ = &slot;
        return true;
    }

  public:
    int Init() noexcept override
    {
        return 0;
    }
    DataSlot *Insert(uint64_t sn) noexcept override
    {
        bool dup;
        return Acquire(sn, dup);
    }
    DataSlot *Claim(uint64_t sn, bool &duplicate) noexcept override
    {
        auto *slot = Acquire(sn, duplicate);
        return duplicate ? nullptr : slot;
    }
    DataSlot *Find(uint64_t sn) noexcept override
    {
        Guard guard(mutex_);
        auto *p = live_ ? *Locate(sn) : nullptr;
        if (!p)
            return nullptr;
        auto state = p->rx_state.load(std::memory_order_acquire);
        if (state == URMA_RX_STS_IDLE || (state == URMA_RX_STS_DATA_READY && sn >= expected_))
            return nullptr;
        return p;
    }
    void Publish(DataSlot &slot) noexcept override
    {
        Guard guard(mutex_);
        const auto sn = slot.seq_no;
        if (sn < expected_ || slot.rx_state.load(std::memory_order_acquire) == URMA_RX_STS_DATA_READY)
            return;
        ::ute::PublishReady(heap_, expected_, sn);
        slot.rx_state.store(URMA_RX_STS_DATA_READY, std::memory_order_release);
    }
    DataSlot *FindParked(uint64_t from) noexcept override
    {
        Guard guard(mutex_);
        if (single_ && single_->seq_no >= from &&
            single_->rx_state.load(std::memory_order_acquire) == URMA_RX_STS_PARKED)
            return single_;
        DataSlot *first = nullptr;
        for (auto *head : buckets_)
        {
            for (auto *p = head; p; p = p->next)
                if (p->seq_no >= from && (!first || p->seq_no < first->seq_no) &&
                    p->rx_state.load(std::memory_order_acquire) == URMA_RX_STS_PARKED)
                    first = p;
        }
        return first;
    }
    bool Retire(DataSlot &slot) noexcept override
    {
        return Detach(slot, true);
    }
    void Remove(DataSlot &slot) noexcept override
    {
        (void)Detach(slot, false);
    }
    void ReleaseAll() noexcept override
    {
        DataSlot *p;
        {
            Guard guard(mutex_);
            closed_ = true;
            p = spare_;
            spare_ = nullptr;
            if (single_)
            {
                single_->next = p;
                p = single_;
                single_ = nullptr;
            }
            for (auto *head : buckets_)
            {
                while (head)
                {
                    auto *rest = head->next;
                    head->next = p;
                    p = head;
                    head = rest;
                }
            }
            live_ = 0;
            buckets_.clear();
            heap_.clear();
        }
        while (p)
        {
            auto *next = p->next;
            ReleaseSlot(*p);
            p->~DataSlot();
            UrmaDataSlotPool::Instance().Free(p);
            p = next;
        }
    }
};
} // namespace ock::ubs::urma
