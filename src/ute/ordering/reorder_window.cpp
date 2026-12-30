/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * ubs-comm is licensed under the Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 * http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include <cerrno>
#include <unordered_map>
#include "gap_deadline.h"
#include "i_reorder_window.h"
#include "ute_sequence.h"

namespace ock::ute::ordering {
namespace {
constexpr uint32_t HALF = 1u << 31;

class Window final : public IReorderWindow {
    SessionKey session_{};
    Config cfg_{};
    bool initialized_ = false, closed_ = true;
    uint64_t nextTx_ = 0, attempt_ = 0;
    bool reserved_ = false, frozen_ = false;

    // A null payload is a pending protocol transaction.
    struct Entry {
        uint64_t admittedNs;
        std::shared_ptr<const Message> message;
    };
    std::unordered_map<uint64_t, Entry> entries_;
    std::vector<uint64_t> heap_;
    uint64_t deliver_ = 0, expected_ = 0;
    size_t offered_ = 0;
    std::optional<uint64_t> end_, failure_, deadline_;
    int error_ = 0;

    bool Matches(Key k) const
    {
        return k.session.id == session_.id && k.session.generation == session_.generation &&
               k.session.reverse == session_.reverse;
    }
    bool Current(Ticket t) const
    {
        return !closed_ && reserved_ && Matches(t.key) && t.attempt == attempt_ && t.key.sn == nextTx_;
    }
    // FIN and failure can expose a missing prefix even with an empty heap.
    void UpdateGap(uint64_t now, bool advanced = false)
    {
        const auto head = entries_.find(expected_);
        // Only the contiguous prefix [deliver_, expected_) can wait for Fetch indefinitely.
        const bool waiting = entries_.size() > expected_ - deliver_ || (end_ && *end_ > expected_) ||
                             (failure_ && *failure_ > expected_);
        if (!cfg_.gapNs || !waiting || (failure_ && *failure_ <= expected_)) {
            deadline_.reset();
        } else {
            const auto since = head == entries_.end() ? now : head->second.admittedNs;
            deadline_ = HeadDeadline(advanced ? 0 : deadline_.value_or(0), since, cfg_.gapNs);
        }
    }

public:
    Status Init(SessionKey key, Config c, uint32_t tx, uint32_t rx) override
    {
        if (initialized_)
            return Status::Busy;
        if (!key.id || !key.generation || !c.capacity || c.capacity >= HALF || !c.maxViews)
            return Status::Invalid;
        session_ = key;
        cfg_ = c;
        nextTx_ = tx;
        expected_ = deliver_ = rx;
        initialized_ = true;
        closed_ = false;
        return Status::Ok;
    }
    void Clear() override
    {
        closed_ = true;
        reserved_ = false;
        offered_ = 0;
        deadline_.reset();
        entries_.clear();
        heap_.clear();
    }
    Reservation AllocSn(SessionId id) override
    {
        if (closed_)
            return {Status::Closed};
        if (id != session_.id)
            return {Status::Stale};
        if (frozen_ || nextTx_ == UINT64_MAX || attempt_ == UINT64_MAX)
            return {Status::Fault};
        if (reserved_)
            return {Status::Busy};
        reserved_ = true;
        return {Status::Ok, {{session_, nextTx_}, ++attempt_}};
    }
    Status ConfirmSn(Ticket t) override
    {
        if (!Current(t))
            return Status::Stale;
        reserved_ = false;
        ++nextTx_;
        return Status::Ok;
    }
    Status RollbackSn(Ticket t) override
    {
        if (!Current(t))
            return Status::Stale;
        reserved_ = false;
        return Status::Ok;
    }
    Status Freeze(Ticket t) override
    {
        if (!Current(t))
            return Status::Stale;
        frozen_ = true;
        reserved_ = false;
        return Status::Ok;
    }
    Admission Accept(uint32_t wire, uint64_t now) override
    {
        if (closed_)
            return {Status::Closed};
        const uint32_t delta = wire - static_cast<uint32_t>(deliver_);
        if (delta == HALF)
            return {Status::Ambiguous};
        if (delta > HALF)
            return {Status::Stale};
        if (delta >= cfg_.capacity)
            return {Status::OutOfWindow};
        if (delta >= UINT64_MAX - deliver_)
            return {Status::Fault};
        const auto sn = deliver_ + delta;
        if ((end_ && sn >= *end_) || (failure_ && sn >= *failure_))
            return {Status::Fault};
        try {
            if (!entries_.try_emplace(sn, Entry{now, {}}).second)
                return {Status::Duplicate};
        } catch (const std::bad_alloc &) {
            return {Status::NoMemory};
        }
        UpdateGap(now);
        return {Status::Ok, {session_, sn}};
    }
    Status Commit(Key key, const RxView *views, size_t count, uint64_t now) override
    {
        if (closed_)
            return Status::Closed;
        if (!Matches(key))
            return Status::Stale;
        auto it = entries_.find(key.sn);
        if (it == entries_.end())
            return Status::Stale;
        if (it->second.message)
            return Status::Duplicate;
        if (!views || !count || count > cfg_.maxViews)
            return Status::Invalid;
        size_t total = 0, bytes = 0;
        for (size_t i = 0; i < count; ++i) {
            const auto &v = views[i];
            if (!v.handle || !v.iov || !v.iovcnt || v.iovcnt > cfg_.maxViews - total)
                return Status::Invalid;
            total += v.iovcnt;
            for (size_t j = 0; j < v.iovcnt; ++j) {
                auto s = v.iov[j];
                if (!s.iov_base || !s.iov_len || s.iov_len > SIZE_MAX - bytes)
                    return Status::Invalid;
                bytes += s.iov_len;
            }
        }
        try {
            auto m = std::make_shared<Message>();
            m->key = key;
            m->iov.reserve(total);
            m->owners.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                const auto &v = views[i];
                m->iov.insert(m->iov.end(), v.iov, v.iov + v.iovcnt);
                m->owners.push_back(v.handle);
            }
            const auto before = expected_;
            // PublishReady can allocate only on the out-of-order push.
            ::ute::PublishReady(heap_, expected_, key.sn);
            it->second.message = std::move(m);
            UpdateGap(now, before != expected_);
        } catch (const std::bad_alloc &) {
            return Status::NoMemory;
        }
        return Status::Ok;
    }
    Status Commit(SessionId id, uint64_t sn, const RxView *views, size_t count, uint64_t now) override
    {
        if (id != session_.id)
            return Status::Stale;
        return Commit(Key{session_, sn}, views, count, now);
    }
    Batch Fetch(size_t capacity) override
    {
        if (closed_)
            return {Status::Closed, {}};
        if (!capacity)
            return {Status::Invalid, {}};
        if (failure_ && deliver_ >= *failure_)
            return {Status::Fault, {}, error_};
        if (end_ && deliver_ == *end_)
            return {Status::Eof, {}};
        if (deliver_ == expected_)
            return {Status::Again, {}};
        // Repeat a declined batch without extending its range.
        if (offered_ && capacity < offered_)
            return {Status::Busy, {}};
        const size_t n = offered_ ? offered_ : std::min<uint64_t>(capacity, expected_ - deliver_);
        Batch b{Status::Ok, {}};
        try {
            b.messages.reserve(n);
            for (size_t i = 0; i < n; ++i)
                b.messages.push_back(entries_.at(deliver_ + i).message);
        } catch (const std::bad_alloc &) {
            return {Status::NoMemory, {}};
        }
        offered_ = n;
        return b;
    }
    Status Consume(Key first, size_t count) override
    {
        if (closed_)
            return Status::Closed;
        if (!Matches(first) || first.sn != deliver_)
            return Status::Stale;
        if (!count || count != offered_)
            return Status::Invalid;
        offered_ = 0;
        while (count--)
            entries_.erase(deliver_++);
        return Status::Ok;
    }
    Status Fail(Key k, int error, uint64_t now) override
    {
        if (closed_)
            return Status::Closed;
        if (!Matches(k) || k.sn < deliver_)
            return Status::Stale;
        if (!error || k.sn - deliver_ >= cfg_.capacity || (end_ && k.sn >= *end_))
            return Status::Invalid;
        if (failure_ && k.sn >= *failure_)
            return Status::Duplicate;
        if (k.sn - deliver_ < offered_)
            return Status::Busy;
        failure_ = k.sn;
        error_ = error;
        expected_ = std::min(expected_, k.sn);
        for (auto it = entries_.begin(); it != entries_.end();) {
            if (it->first >= k.sn)
                it = entries_.erase(it);
            else
                ++it;
        }
        heap_.erase(std::remove_if(heap_.begin(), heap_.end(), [k](auto n) { return n >= k.sn; }), heap_.end());
        std::make_heap(heap_.begin(), heap_.end(), std::greater<uint64_t>{});
        UpdateGap(now);
        return Status::Ok;
    }
    Status Fin(uint32_t wire, uint64_t now) override
    {
        if (closed_)
            return Status::Closed;
        const uint32_t delta = wire - static_cast<uint32_t>(deliver_);
        if (delta > cfg_.capacity || delta > UINT64_MAX - deliver_)
            return Status::Invalid;
        const auto end = deliver_ + delta;
        if (end_)
            return *end_ == end ? Status::Ok : Status::Fault;
        if (failure_ && end <= *failure_)
            return Status::Fault;
        for (const auto &item : entries_)
            if (item.first >= end)
                return Status::Fault;
        end_ = end;
        UpdateGap(now);
        return Status::Ok;
    }
    std::optional<uint64_t> GapDeadlineNs() const override
    {
        return deadline_;
    }
    Status CheckTimeout(uint64_t now) override
    {
        if (closed_)
            return Status::Closed;
        if (!deadline_ || now < *deadline_)
            return Status::Again;
        return Fail({session_, expected_}, ETIMEDOUT, now);
    }
};
} // namespace
std::unique_ptr<IReorderWindow> MakeReorderWindow()
{
    return std::make_unique<Window>();
}
} // namespace ock::ute::ordering
