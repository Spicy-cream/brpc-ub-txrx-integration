#include "ordering.h"
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <numeric>
#include <random>
#include <string>
using namespace ute;
#define CHECK(e)                                                                                                       \
    do                                                                                                                 \
    {                                                                                                                  \
        if (!(e))                                                                                                      \
        {                                                                                                              \
            std::cerr << __LINE__ << " failed: " << #e << '\n';                                                        \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (false)
namespace
{
constexpr Session s{7, 2, false}, old{7, 1, false}, reverse{7, 2, true};
Part Data(std::string str = "a")
{
    auto v = std::make_shared<const std::string>(std::move(str));
    return {v, reinterpret_cast<const std::uint8_t *>(v->data()), static_cast<std::uint32_t>(v->size())};
}
void Put(Receiver &r, Sn sn, Sn now = 0)
{
    auto a = r.Begin({s, sn, 1, 0});
    CHECK(a.status == Status::Ok);
    CHECK(r.Commit(*a.key, Data(), now) == Status::Ok);
}
void Tx()
{
    Sender t(s);
    auto a = *t.Reserve();
    CHECK(!t.Reserve());
    CHECK(t.Resolve(a, Post::NoneAccepted) == Status::Ok);
    auto b = *t.Reserve();
    CHECK(a.key.sn == b.key.sn);
    CHECK(t.Resolve(a, Post::Accepted) == Status::Stale);
    CHECK(t.Resolve(b, Post::Accepted) == Status::Ok);
    auto c = *t.Reserve();
    CHECK(c.key.sn == 1);
    CHECK(t.Resolve(c, Post::Unknown) == Status::Fault);
    CHECK(!t.Reserve());
}
void Read()
{
    Receiver r(s, {}, 100);
    Frame f{s, 100, 4, 12};
    auto a = r.Begin(f);
    CHECK(a.status == Status::Ok && r.Begin(f).status == Status::Duplicate);
    CHECK(r.Begin({reverse, 100, 4, 12}).status == Status::Stale);
    Put(r, 103);
    Put(r, 101);
    Put(r, 102);
    CHECK(r.HeapSize() == 3 && r.Front().status == Status::Again);
    CHECK(r.Begin({s, 102, 1, 0}).status == Status::Duplicate);
    CHECK(r.Commit({old, 100}, Data("abcd"), 1) == Status::Stale);
    auto p = Data("abcd");
    std::weak_ptr<const void> pin = p.owner;
    CHECK(r.Commit(*a.key, std::move(p), 2) == Status::Ok);
    CHECK(r.Commit(*a.key, Data("abcd"), 3) == Status::Stale);
    CHECK(r.Expected() == 104 && r.Cursor() == 100 && !r.HeapSize());
    CHECK(r.Fin({s, 104}) == Status::Ok);
    CHECK(r.Fin({s, 104}) == Status::Duplicate);
    CHECK(r.Consume(*a.key, 0, 0) == Status::Again);
    CHECK(r.Consume(*a.key, 0, 2) == Status::Ok);
    CHECK(r.Consume(*a.key, 0, 2) == Status::Stale);
    CHECK(r.Front().view->offset == 2);
    CHECK(r.Consume(*a.key, 2, 3) == Status::Invalid);
    CHECK(r.Consume(*a.key, 2, 2) == Status::Ok && pin.expired());
    for (Sn i = 101; i < 104; ++i)
        CHECK(r.Consume({s, i}, 0, 1) == Status::Ok);
    CHECK(r.Front().status == Status::Eof);
}
void Fragments()
{
    Receiver r(s);
    Frame f{s, 0, 6, 8, 3};
    CHECK(r.Fragment(f, 3, Data(), 1) == Status::Invalid);
    CHECK(r.Fragment(f, 2, Data("ef"), 1) == Status::Ok);
    CHECK(r.Fragment(f, 0, Data("ab"), 2) == Status::Ok);
    CHECK(r.Fragment(f, 2, Data("ef"), 3) == Status::Duplicate);
    CHECK(r.Front().status == Status::Again);
    CHECK(r.Fragment(f, 1, Data("cd"), 4) == Status::Ok);
    auto v = *r.Front().view;
    r.Close();
    std::string result;
    for (unsigned i = 0; i < v.count; ++i)
        result.append(reinterpret_cast<const char *>(v.parts[i].data), v.parts[i].bytes);
    CHECK(result == "abcdef" && r.Front().status == Status::Closed);
    Receiver bad(s);
    CHECK(bad.Fragment(f, 0, Data("ab"), 1) == Status::Ok);
    CHECK(bad.Fragment(f, 0, Data("ax"), 2) == Status::Conflict);
    CHECK(bad.Front().status == Status::Fault && !bad.Buffered());
    Receiver size(s);
    CHECK(size.Fragment(f, 1, Data("abcdef"), 1) == Status::Conflict);
}
void Failures()
{
    Receiver r(s);
    Put(r, 0);
    Put(r, 3);
    CHECK(r.Fail({s, 4}) == Status::Fault);
    CHECK(r.Fail({s, 2}) == Status::Fault);
    CHECK(r.Fail({s, 2}) == Status::Duplicate);
    Put(r, 1);
    CHECK(r.Failure() == 2 && r.HeapSize() == 0);
    for (Sn i = 0; i < 2; ++i)
        CHECK(r.Consume({s, i}, 0, 1) == Status::Ok);
    CHECK(r.Front().status == Status::Fault);
    Config c{17, 3, 4, 10};
    Receiver late(s, c);
    Put(late, 1, 0);
    Put(late, 0, 11);
    CHECK(late.Expected() == 2 && late.CheckTimeout(30) == Status::Ok);
    Receiver timeout(s, c);
    Put(timeout, 1, 0);
    CHECK(timeout.CheckTimeout(10) == Status::Ok);
    CHECK(timeout.CheckTimeout(11) == Status::Fault && !timeout.Buffered());
    Receiver gap(s, c);
    CHECK(gap.Begin({s, 4, 1, 0}).status == Status::Fault);
    Receiver full(s, c);
    Put(full, 0);
    Put(full, 3);
    Put(full, 2);
    CHECK(full.Begin({s, 4, 1, 0}).status == Status::Again);
    Put(full, 1);
    CHECK(full.Consume({s, 0}, 0, 1) == Status::Ok);
    Put(full, 4);
    CHECK(full.Fin({s, 4}) == Status::Fault);
}
void Push()
{
    Receiver chain(s);
    auto k = *chain.Begin({s, 1, 6, 77}).key;
    CHECK(chain.CommitChain(k, {Data("ab"), Data("c"), Data("d"), Data("ef"), {}}, 1) == Status::Ok);
    CHECK(chain.HeapSize() == 1);
    Put(chain, 0);
    CHECK(chain.AcceptBatch({s, 0}, 1) == Status::Ok);
    CHECK(chain.Consume(k, 0, 3) == Status::Ok);
    auto view = *chain.Front().view;
    CHECK(view.Size() == 4 && *view.At(2).data == 'd' && view.offset == 3);
    CHECK(chain.Batch(1).empty());
    CHECK(chain.Consume(k, 3, 3) == Status::Ok && chain.Cursor() == 2);
    Receiver r(s);
    Put(r, 1);
    Put(r, 0);
    auto held = r.Batch(5);
    CHECK(held.size() == 2 && held[1].key.sn == 1);
    auto key = held.front().key;
    CHECK(r.AcceptBatch(key, 3) == Status::Invalid);
    CHECK(r.Batch(2).front().key.sn == 0 && r.Cursor() == 0);
    CHECK(r.AcceptBatch(key, 2) == Status::Ok);
    CHECK(r.AcceptBatch(key, 2) == Status::Stale);
    CHECK(!r.Buffered() && *held[1].parts[0].data == 'a');
    CHECK(r.Fail({s, 3}) == Status::Fault);
    CHECK(r.Fin({s, 2}) == Status::Fault);
    Put(r, 2);
    CHECK(r.AcceptBatch({s, 2}, 1) == Status::Ok);
    CHECK(r.Front().status == Status::Fault);
}
void Edges()
{
    Receiver r(s, {V1, 4, 5, 0}, V1 - 1);
    CHECK(r.Begin({s, V1, 1, 0}).status == Status::Invalid);
    Put(r, 0);
    Put(r, V1 - 1);
    CHECK(r.Expected() == V1 + 1);
    CHECK(r.Begin({s, V1 - 1, 1, 0}).status == Status::Stale);
    Receiver even(s, {16, 7, 8, 0});
    CHECK(even.Begin({s, 8, 1, 0}).status == Status::Stale);
    CHECK(even.Begin({s, 7, 1, 0}).status == Status::Ok);
    CHECK(even.Begin({s, 7, 1, 1}).status == Status::Conflict);
    Receiver fin(s);
    CHECK(fin.Fin({s, 2}) == Status::Ok);
    Put(fin, 1);
    CHECK(fin.Front().status == Status::Again);
    Put(fin, 0);
    CHECK(fin.AcceptBatch({s, 0}, 2) == Status::Ok);
    CHECK(fin.Front().status == Status::Eof);
}
void Replay(Sn mod)
{
    constexpr Sn width = 128;
    Sn base = mod - 40;
    Receiver r(s, {mod, width - 1, width, 0}, base);
    std::mt19937 rng(42);
    std::array<Sn, width> order{};
    for (int round = 0; round < 500; ++round)
    {
        std::iota(order.begin(), order.end(), base);
        if (round)
            std::shuffle(order.begin(), order.end(), rng);
        Sn ref = base;
        std::array<bool, width> ready{};
        for (Sn n : order)
        {
            Frame f{s, n % mod, 1, n};
            auto a = r.Begin(f);
            CHECK(a.status == Status::Ok && a.key->sn == n);
            CHECK(r.Begin(f).status == Status::Duplicate);
            CHECK(r.Commit(*a.key, Data(std::string(1, static_cast<char>(n))), 0) == Status::Ok);
            ready[n - base] = true;
            while (ref < base + width && ready[ref - base])
                ++ref;
            CHECK(r.Expected() == ref);
            CHECK(r.Begin(f).status == (n < ref ? Status::Stale : Status::Duplicate));
            if (!round)
                CHECK(r.HeapCapacity() == 0);
        }
        for (Sn n = base; n < base + width; ++n)
        {
            auto v = *r.Front().view;
            CHECK(v.key.sn == n && *v.parts[0].data == static_cast<std::uint8_t>(n));
            CHECK(r.Consume(v.key, 0, 1) == Status::Ok);
        }
        CHECK(!r.Buffered() && !r.HeapSize() && r.HeapCapacity() <= 64);
        base += width;
    }
}
} // namespace
int main()
{
    Tx();
    Push();
    Edges();
    Read();
    Fragments();
    Failures();
    Replay(V1);
    Replay(V2);
    Replay(257);
    Replay(1ULL << 32);
    std::cout << "PASS: TX, READ, fragments, faults and 256000 replayed messages\n";
}
