#pragma once
#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <vector>

namespace ute
{
inline void PublishReady(std::vector<std::uint64_t> &heap, std::uint64_t &expected, std::uint64_t sn)
{
    const std::greater<std::uint64_t> cmp{};
    if (sn != expected)
    {
        heap.push_back(sn);
        std::push_heap(heap.begin(), heap.end(), cmp);
        return;
    }
    ++expected;
    while (!heap.empty() && heap.front() == expected)
    {
        std::pop_heap(heap.begin(), heap.end(), cmp);
        heap.pop_back();
        ++expected;
    }
}

// The caller serializes TX per connection. Preserve the actual post status.
template <class Post, class Status> inline Status PostOne(std::uint64_t &next, Post &&post, Status success) noexcept
{
    const auto result = post();
    if (result == success)
        ++next;
    return result;
}
inline std::uint64_t ForwardGap(std::uint64_t wire, std::uint64_t base, std::uint64_t modulus) noexcept
{
    return (wire + modulus - base % modulus) % modulus;
}
// Arrival only. CQEs may refer to older outstanding work and use V2's original lookup.
inline std::optional<std::uint64_t> RecoverForward(std::uint64_t wire, std::uint64_t base,
                                                   std::uint64_t modulus) noexcept
{
    if (modulus < 3 || modulus > (1ULL << 32) || wire >= modulus)
        return {};
    const auto gap = ForwardGap(wire, base, modulus);
    if (gap > (modulus - 1) / 2 || gap >= UINT64_MAX - base)
        return {};
    return base + gap;
}
} // namespace ute
