#pragma once
#include <algorithm>
#include <cstdint>

namespace ock::ute::ordering {
// Zero disables timing. A Pending head can outlive its protocol reassembly
// group. Keep the earlier of its admission deadline and any existing gap.
inline uint64_t HeadDeadline(uint64_t previous, uint64_t since, uint64_t timeout)
{
    if (!timeout)
        return 0;
    const uint64_t limit = since > UINT64_MAX - timeout ? UINT64_MAX : since + timeout;
    return previous ? std::min(previous, limit) : limit;
}
} // namespace ock::ute::ordering
