#include "ordering.h"
#include <algorithm>
#include <cstring>
#include <functional>
#include <stdexcept>

namespace ute
{
namespace
{
bool Same(Session a, Session b)
{
    return a.id == b.id && a.generation == b.generation && a.reverse == b.reverse;
}
constexpr std::greater<Sn> earlier{};
bool Valid(const Part &p)
{
    return p.owner && p.data && p.bytes;
}
} // namespace

std::optional<Ticket> Sender::Reserve()
{
    if (busy_ || stopped_ || next_ == UINT64_MAX || attempt_ == UINT64_MAX)
        return {};
    busy_ = true;
    return Ticket{{session_, next_}, ++attempt_};
}
Status Sender::Resolve(Ticket t, Post post)
{
    if (!busy_ || !Same(t.key.session, session_) || t.attempt != attempt_ || t.key.sn != next_)
        return Status::Stale;
    busy_ = false;
    if (post == Post::Unknown)
    {
        stopped_ = true;
        return Status::Fault;
    }
    if (post == Post::Accepted)
        ++next_;
    return Status::Ok;
}

Receiver::Receiver(Session s, Config c, Sn first) : session_(s), cfg_(c), expected_(first), cursor_(first)
{
    if (c.modulus < 3 || c.modulus > UINT32_MAX || c.capacity == 0 || c.capacity - 1 > (c.modulus - 1) / 2 ||
        c.max_gap >= c.capacity || first == UINT64_MAX)
        throw std::invalid_argument("invalid sequence window");
}
Admission Receiver::Begin(Frame f)
{
    if (f.count != 1)
        return {Status::Invalid, {}};
    return Admit(f);
}
Admission Receiver::Admit(Frame f)
{
    if (closed_)
        return {Status::Closed, {}};
    if (!Same(f.session, session_))
        return {Status::Stale, {}};
    if (f.wire >= cfg_.modulus || f.count < 1 || f.count > 3 || f.total < f.count)
        return {Status::Invalid, {}};
    const Sn gap = (f.wire + cfg_.modulus - expected_ % cfg_.modulus) % cfg_.modulus;
    if (gap > (cfg_.modulus - 1) / 2)
        return {Status::Stale, {}};
    if (gap >= UINT64_MAX - expected_)
        return {StopAt(expected_), {}};
    const Sn sn = expected_ + gap;
    if (failure_ && sn >= *failure_)
        return {Status::Fault, {}};
    if (end_ && sn >= *end_)
        return {StopAt(*end_), {}};
    if (gap > cfg_.max_gap)
        return {StopAt(expected_), {}};
    // Bound by sequence span, leaving room for every missing predecessor.
    if (sn - cursor_ >= cfg_.capacity)
        return {Status::Again, {}};
    decltype(entries_)::iterator it;
    bool fresh;
    try
    {
        auto result = entries_.try_emplace(sn, Entry{f.total, f.identity, f.count});
        it = result.first;
        fresh = result.second;
    }
    catch (const std::bad_alloc &)
    {
        return {StopAt(expected_), {}};
    }
    auto &x = it->second;
    if (x.total != f.total || x.identity != f.identity || x.count != f.count)
    {
        StopAt(sn);
        return {Status::Conflict, {}};
    }
    return {fresh ? Status::Ok : Status::Duplicate, Key{session_, sn}};
}

Status Receiver::Commit(Key k, Part p, Sn now)
{
    if (closed_)
        return Status::Closed;
    if (!Same(k.session, session_) || k.sn < expected_)
        return Status::Stale;
    if (failure_ && k.sn >= *failure_)
        return Status::Fault;
    auto it = entries_.find(k.sn);
    if (it == entries_.end() || it->second.count != 1 || !Valid(p))
        return Status::Invalid;
    if (it->second.complete)
        return Status::Duplicate;
    return Store(k, 0, std::move(p), now);
}
Status Receiver::CommitChain(Key k, std::vector<Part> parts, Sn now)
{
    if (closed_)
        return Status::Closed;
    if (!Same(k.session, session_) || k.sn < expected_)
        return Status::Stale;
    if (failure_ && k.sn >= *failure_)
        return Status::Fault;
    auto it = entries_.find(k.sn);
    if (it == entries_.end() || it->second.count != 1)
        return Status::Invalid;
    auto &x = it->second;
    if (x.complete)
        return Status::Duplicate;
    parts.erase(std::remove_if(parts.begin(), parts.end(), [](const Part &part) { return !part.bytes; }), parts.end());
    auto remaining = x.total;
    for (const auto &part : parts)
    {
        if (!Valid(part) || part.bytes > remaining)
            return StopAt(k.sn);
        remaining -= part.bytes;
    }
    if (remaining)
        return StopAt(k.sn);
    try
    {
        x.chain = std::make_shared<const std::vector<Part>>(std::move(parts));
    }
    catch (const std::bad_alloc &)
    {
        return StopAt(k.sn);
    }
    x.complete = true;
    return Publish(k.sn, now);
}
Status Receiver::Fragment(Frame f, unsigned index, Part p, Sn now)
{
    if (f.count < 2 || index >= f.count || !Valid(p))
        return Status::Invalid;
    const auto a = Admit(f);
    if (!a.key)
        return a.status;
    return Store(*a.key, index, std::move(p), now);
}
Status Receiver::Store(Key k, unsigned i, Part p, Sn now)
{
    auto &x = entries_.at(k.sn);
    const unsigned bit = 1u << i;
    if (x.mask & bit)
    {
        const Part &old = x.parts[i];
        if (old.bytes == p.bytes && std::memcmp(old.data, p.data, p.bytes) == 0)
            return Status::Duplicate;
        StopAt(k.sn);
        return Status::Conflict;
    }
    const bool last = (x.mask | bit) == ((1u << x.count) - 1);
    if (p.bytes > x.total - x.bytes || (last != (p.bytes == x.total - x.bytes)))
    {
        StopAt(k.sn);
        return Status::Conflict;
    }
    x.bytes += p.bytes;
    x.parts[i] = std::move(p);
    x.mask |= bit;
    if (!last)
        return Status::Ok;
    x.complete = true;
    return Publish(k.sn, now);
}

Status Receiver::Publish(Sn sn, Sn now)
{
    // Only complete out-of-order messages occupy heap nodes. The ready
    // queue is the contiguous interval [cursor_, expected_) in entries_.
    if (sn != expected_)
    {
        if (CheckTimeout(now) == Status::Fault)
            return Status::Fault;
        try
        {
            heap_.push_back(sn);
        }
        catch (const std::bad_alloc &)
        {
            return StopAt(expected_);
        }
        std::push_heap(heap_.begin(), heap_.end(), earlier);
        if (!gap_since_)
            gap_since_ = now;
        return Status::Ok;
    }
    // V1 accepts a late hole-filler until a timeout has actually fired.
    ++expected_;
    while (!heap_.empty() && heap_.front() == expected_)
    {
        std::pop_heap(heap_.begin(), heap_.end(), earlier);
        heap_.pop_back();
        ++expected_;
    }
    if (heap_.empty())
    {
        gap_since_.reset();
        if (heap_.capacity() > 64)
            std::vector<Sn>().swap(heap_);
    }
    else
        gap_since_ = now;
    return Status::Ok;
}
Status Receiver::CheckTimeout(Sn now)
{
    if (closed_)
        return Status::Closed;
    if (cfg_.timeout_ns && gap_since_ && now >= *gap_since_ && now - *gap_since_ > cfg_.timeout_ns)
        return StopAt(expected_);
    return failure_ && expected_ >= *failure_ ? Status::Fault : Status::Ok;
}
Status Receiver::StopAt(Sn sn)
{
    if (failure_ && *failure_ <= sn)
        return Status::Fault;
    failure_ = sn;
    for (auto i = entries_.begin(); i != entries_.end();)
    {
        if (i->first >= sn)
            i = entries_.erase(i);
        else
            ++i;
    }
    heap_.erase(std::remove_if(heap_.begin(), heap_.end(), [sn](Sn n) { return n >= sn; }), heap_.end());
    std::make_heap(heap_.begin(), heap_.end(), earlier);
    if (heap_.empty())
        gap_since_.reset();
    return Status::Fault;
}
Status Receiver::Fail(Key k)
{
    if (closed_)
        return Status::Closed;
    if (!Same(k.session, session_) || k.sn < expected_)
        return Status::Stale;
    if (failure_ && k.sn >= *failure_)
        return Status::Duplicate;
    if (end_ && k.sn >= *end_)
        return Status::Invalid;
    if (k.sn - expected_ > cfg_.max_gap)
        return Status::Invalid;
    auto i = entries_.find(k.sn);
    if (i != entries_.end() && i->second.complete)
        return Status::Duplicate;
    return StopAt(k.sn);
}
Status Receiver::Fin(Key k)
{
    if (closed_)
        return Status::Closed;
    if (!Same(k.session, session_))
        return Status::Stale;
    if (failure_)
        return Status::Fault;
    if (end_ && *end_ == k.sn)
        return Status::Duplicate;
    if (end_ || k.sn < expected_ || k.sn - cursor_ > cfg_.capacity)
        return StopAt(expected_);
    for (const auto &pair : entries_)
        if (pair.first >= k.sn)
            return StopAt(expected_);
    end_ = k.sn;
    return Status::Ok;
}
Peek Receiver::Front() const
{
    if (closed_)
        return {Status::Closed, {}};
    if (cursor_ == expected_)
    {
        if (failure_ && cursor_ >= *failure_)
            return {Status::Fault, {}};
        if (end_ && cursor_ == *end_)
            return {Status::Eof, {}};
        return {Status::Again, {}};
    }
    const auto &x = entries_.at(cursor_);
    return {Status::Ok, View{{session_, cursor_}, x.parts, x.count, offset_, x.total, x.chain}};
}
std::vector<View> Receiver::Batch(std::size_t limit) const
{
    std::vector<View> out;
    if (closed_ || offset_)
        return out;
    const auto count = std::min<Sn>(limit, expected_ - cursor_);
    out.reserve(count);
    for (Sn i = 0; i < count; ++i)
    {
        const auto &x = entries_.at(cursor_ + i);
        out.push_back(View{{session_, cursor_ + i}, x.parts, x.count, 0, x.total, x.chain});
    }
    return out;
}
Status Receiver::AcceptBatch(Key first, std::size_t count)
{
    if (closed_)
        return Status::Closed;
    if (!Same(first.session, session_) || first.sn != cursor_)
        return Status::Stale;
    if (offset_ || !count || count > expected_ - cursor_)
        return Status::Invalid;
    for (std::size_t i = 0; i < count; ++i)
        entries_.erase(cursor_++);
    return Status::Ok;
}
Status Receiver::Consume(Key k, std::uint32_t offset, std::uint32_t bytes)
{
    if (closed_)
        return Status::Closed;
    if (!Same(k.session, session_) || k.sn != cursor_ || offset != offset_)
        return Status::Stale;
    if (cursor_ == expected_)
        return Status::Again;
    auto it = entries_.find(cursor_);
    if (bytes > it->second.total - offset_)
        return Status::Invalid;
    if (!bytes)
        return Status::Again;
    offset_ += bytes;
    if (offset_ == it->second.total)
    {
        entries_.erase(it);
        ++cursor_;
        offset_ = 0;
    }
    return Status::Ok;
}
void Receiver::Close()
{
    closed_ = true;
    entries_.clear();
    std::vector<Sn>().swap(heap_);
    gap_since_.reset();
}
} // namespace ute
