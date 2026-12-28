#pragma once
#include <sys/uio.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace ock::ute::ordering {
using SessionId = uint64_t;
struct SessionKey {
    SessionId id;
    uint64_t generation;
    bool reverse = false;
};
struct Key {
    SessionKey session;
    uint64_t sn;
};
struct Ticket {
    Key key;
    uint64_t attempt;
};
struct Config {
    uint32_t capacity = 1024;
    uint64_t gapNs = 0;
    uint32_t maxViews = 256;
};
enum class Status {
    Ok,
    Busy,
    Duplicate,
    Stale,
    OutOfWindow,
    Ambiguous,
    NoMemory,
    Invalid,
    Closed,
    Fault,
    Eof,
    Again
};
struct Admission {
    Status status;
    Key key{};
};
struct Reservation {
    Status status;
    Ticket ticket{};
};

// The protocol supplies a handle with a deleter that retains the payload pages.
using RxHandle = std::shared_ptr<const void>;
struct RxView {
    const iovec *iov;
    size_t iovcnt;
    RxHandle handle;
};
struct Message {
    Key key;
    std::vector<iovec> iov;
    std::vector<RxHandle> owners;
};
struct Batch {
    Status status;
    std::vector<std::shared_ptr<const Message>> messages;
    int error = 0;
};

// One object per session generation. Serialize calls per direction.
// Init/Clear run exclusively. Timestamps are monotonic nanoseconds.
class IReorderWindow {
public:
    virtual ~IReorderWindow() = default;
    virtual Status Init(SessionKey key, Config config = {}, uint32_t firstTx = 0, uint32_t firstRx = 0) = 0;
    virtual void Clear() = 0;
    virtual Reservation AllocSn(SessionId id) = 0;
    virtual Status ConfirmSn(Ticket) = 0;
    virtual Status RollbackSn(Ticket) = 0;
    virtual Status Freeze(Ticket) = 0;
    virtual Admission Accept(uint32_t wireSn, uint64_t nowNs) = 0;
    virtual Status Commit(Key key, const RxView *views, size_t count, uint64_t nowNs) = 0;
    // TX/RX convenience form uses the expanded SN returned by Accept.
    virtual Status Commit(SessionId id, uint64_t sn, const RxView *views, size_t count, uint64_t nowNs) = 0;
    virtual Batch Fetch(size_t capacity) = 0;
    virtual Status Consume(Key first, size_t messageCount) = 0;
    virtual Status Fail(Key key, int error, uint64_t nowNs) = 0;
    virtual Status Fin(uint32_t exclusiveEnd, uint64_t nowNs) = 0;
    virtual std::optional<uint64_t> GapDeadlineNs() const = 0;
    virtual Status CheckTimeout(uint64_t nowNs) = 0;
};
std::unique_ptr<IReorderWindow> MakeReorderWindow();
} // namespace ock::ute::ordering
