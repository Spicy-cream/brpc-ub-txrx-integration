#pragma once
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

namespace ute
{
using Sn = std::uint64_t;
constexpr Sn V1 = (1ULL << 24) - 1, V2 = 1ULL << 23;
struct Session
{
    Sn id, generation;
    bool reverse;
};
struct Key
{
    Session session;
    Sn sn;
};
enum class Status
{
    Ok,
    Duplicate,
    Stale,
    Again,
    Invalid,
    Conflict,
    Fault,
    Eof,
    Closed
};
struct Config
{
    Sn modulus = V2;
    Sn max_gap = 1023;
    Sn capacity = 1024;
    Sn timeout_ns = 0; // 0 disables the gap timer.
};

// Single writer. Keep the ticket across partial posts; a late cancel cannot
// invalidate a second attempt using the same SN.
struct Ticket
{
    Key key;
    Sn attempt;
};
enum class Post
{
    NoneAccepted,
    Accepted,
    Unknown
};
class Sender
{
    Session session_;
    Sn next_, attempt_ = 0;
    bool busy_ = false, stopped_ = false;

  public:
    explicit Sender(Session s, Sn first = 0) : session_(s), next_(first)
    {
    }
    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;
    std::optional<Ticket> Reserve();
    Status Resolve(Ticket, Post);
};

// The owner pins immutable storage. Its deleter releases the application
// reference only; the protocol independently pins outstanding device accesses.
struct Part
{
    std::shared_ptr<const void> owner;
    const std::uint8_t *data = nullptr;
    std::uint32_t bytes = 0;
};
struct Frame
{
    Session session;
    Sn wire;
    std::uint32_t total;
    Sn identity; // stable protocol metadata identifier, same across fragments
    unsigned count = 1;
};
struct Admission
{
    Status status;
    std::optional<Key> key;
};
using Chain = std::shared_ptr<const std::vector<Part>>;
struct View
{
    Key key;
    std::array<Part, 3> parts;
    unsigned count;
    std::uint32_t offset, total;
    Chain chain;
    std::size_t Size() const
    {
        return chain ? chain->size() : count;
    }
    const Part &At(std::size_t i) const
    {
        return chain ? chain->at(i) : parts.at(i);
    }
};
struct Peek
{
    Status status;
    std::optional<View> view;
};

// One serialized RX owner per session/direction. now is monotonic nanoseconds.
// Async completions MUST carry the original full Key, never a recycled wire SN.
class Receiver
{
  public:
    explicit Receiver(Session s, Config config = {}, Sn first = 0);
    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;
    Admission Begin(Frame);
    Status Commit(Key, Part, Sn now);
    Status CommitChain(Key, std::vector<Part>, Sn now);
    Status Fragment(Frame, unsigned index, Part, Sn now);
    Status Fail(Key);
    Status Fin(Key exclusiveEnd);
    Peek Front() const;
    // Push mode starts on a message boundary. The caller retains views
    // through the callback and acknowledges only a successful whole batch.
    std::vector<View> Batch(std::size_t limit) const;
    Status AcceptBatch(Key first, std::size_t count);
    Status Consume(Key, std::uint32_t offset, std::uint32_t bytes);
    Status CheckTimeout(Sn now);
    void Close();
    Sn Expected() const
    {
        return expected_;
    }
    Sn Cursor() const
    {
        return cursor_;
    }
    std::size_t Buffered() const
    {
        return entries_.size();
    }
    std::size_t HeapSize() const
    {
        return heap_.size();
    }
    std::size_t HeapCapacity() const
    {
        return heap_.capacity();
    }
    std::optional<Sn> Failure() const
    {
        return failure_;
    }

  private:
    struct Entry
    {
        std::uint32_t total;
        Sn identity;
        unsigned count;
        std::array<Part, 3> parts{};
        std::uint32_t bytes = 0;
        unsigned mask = 0;
        bool complete = false;
        Chain chain{};
    };
    Session session_;
    Config cfg_;
    Sn expected_, cursor_;
    std::uint32_t offset_ = 0;
    bool closed_ = false;
    std::optional<Sn> failure_, end_, gap_since_;
    std::unordered_map<Sn, Entry> entries_;
    std::vector<Sn> heap_;
    Admission Admit(Frame);
    Status Store(Key, unsigned, Part, Sn);
    Status StopAt(Sn);
    Status Publish(Sn, Sn);
};
} // namespace ute
