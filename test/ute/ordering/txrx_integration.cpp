// Reuse only the PR's external fixtures and helpers. The upstream regression
// file has its own main and no exported test support library.
#define main RunUpstreamRegressions
#include "test/ute_txrx_verify/txrx_verify_regressions.cpp"
#undef main
#include <limits>
#include "ute/ordering/txrx_reorder.h"

using ock::ute::ordering::MakeTxRxReorder;
using Accept = IReorderWindow::AcceptStatus;

namespace {
struct Endpoint {
    std::unique_ptr<IReorderWindow> window;
    Harness h;
    std::vector<std::vector<uint8_t>> wire;
    explicit Endpoint(uint32_t first = 1) : window(MakeTxRxReorder(4, first))
    {
        ProtocolConfig cfg{};
        cfg.rxDeliveryBatchMax = 1;
        ProtocolEngineDeps d{};
        d.reorderWindow = window.get();
        d.flowControl = &h.fc;
        d.memPool = &h.mem;
        d.vjettyPool = &h.vjetty;
        d.ubp = &h.ubp;
        d.timers = &h.hub;
        d.txWorker = h.txw.get();
        d.rxWorker = h.rxw.get();
        h.engine = std::make_unique<ProtocolEngine>(cfg, d);
        h.fwd.target = h.engine.get();
        h.OpenSession();
    }
    void Capture(UbpWr *wr)
    {
        auto &bytes = wire.emplace_back();
        for (unsigned i = 0; i < wr->numSges; ++i) {
            auto p = static_cast<const uint8_t *>(wr->sges[i].addr);
            bytes.insert(bytes.end(), p, p + wr->sges[i].len);
        }
        h.ubp.postedCookies.push_back(wr->userCtx);
    }
    void Receive(const std::vector<uint8_t> &bytes)
    {
        auto b = h.mem.Alloc(PoolKind::JFR_DATA_PAGE, bytes.size());
        std::memcpy(b.data, bytes.data(), bytes.size());
        b.used = bytes.size();
        auto result = h.engine->OnFrame(1, {{900, 1}, b, b.used, 0, false, true, 0});
        if (result == FrameDisp::REPOST_PAGE)
            h.mem.Free(b);
    }
    void Complete()
    {
        for (auto ck : h.ubp.postedCookies)
            h.engine->OnComplete({ck, {100, 1}, Outcome::SUCCESS, FaultKind::NONE, true, CqeStatus::SUCCESS, 0});
        h.ubp.postedCookies.clear();
    }
};

void Loopback()
{
    Endpoint tx(UINT32_MAX), rx(UINT32_MAX);
    unsigned attempts = 0;
    tx.h.ubp.onPost = [&](QueueRef, UbpWr *w) -> UbpPostResult {
        if (++attempts == 1)
            return {-EAGAIN, 0, false};
        tx.Capture(w);
        if (attempts == 2) {
            CHECK(w->next);
            return {-EAGAIN, 1, false};
        }
        CHECK(!w->next);
        return {0, 1, false};
    };
    rx.h.ubp.onPost = [&](QueueRef, UbpWr *w) -> UbpPostResult {
        rx.Capture(w);
        return {0, 1, false};
    };
    std::vector<uint8_t> data(6000);
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<uint8_t>(i);
    iovec big{data.data(), data.size()};
    CHECK(tx.h.engine->Send(1, {&big, 1, 0}).status == -EAGAIN);
    tx.h.engine->OnSqAvailable(1, {100, 1});
    CHECK(tx.h.engine->Send(1, {&big, 1, 0}).acceptedBytes == data.size());
    tx.h.engine->OnSqAvailable(1, {100, 1});
    CHECK(tx.wire.size() == 2);
    uint8_t tail = 42;
    iovec small{&tail, 1};
    CHECK(tx.h.engine->Send(1, {&small, 1, 0}).acceptedBytes == 1);
    CHECK(tx.wire.size() == 3);
    tx.Complete();

    rx.Receive(tx.wire[2]);
    CHECK(rx.window->GapDeadlineNs(1) != 0);
    rx.Receive(tx.wire[2]);
    rx.Receive(tx.wire[1]);
    CHECK(rx.h.sink->delivered.empty());
    rx.Receive(tx.wire[0]);
    CHECK(rx.window->GapDeadlineNs(1) == 0);
    rx.Receive(tx.wire[2]);
    auto &result = rx.h.sink->delivered;
    CHECK(result.size() == 3);
    CHECK(result[0].msgSeq == UINT32_MAX && result[1].msgSeq == UINT32_MAX && result[2].msgSeq == 0);
    CHECK((result[0].flags & RX_FLAG_MSG_START) && (result[1].flags & RX_FLAG_MSG_END));
    CHECK(rx.wire.size() == 1);
    rx.Complete();
    tx.Receive(rx.wire.front());
    std::vector<uint8_t> received;
    for (auto &view : result) {
        auto p = static_cast<const uint8_t *>(view.data);
        received.insert(received.end(), p, p + view.len);
        CHECK(rx.h.engine->ReleaseRx(view.releaseHandle, false) == 0);
        CHECK(rx.h.engine->ReleaseRx(view.releaseHandle, false) == -ENOENT);
    }
    data.push_back(tail);
    CHECK(received == data);
    CHECK(tx.h.obs->fatalCalls == 0 && rx.h.obs->fatalCalls == 0);
    CHECK(tx.h.mem.blocks.empty() && rx.h.mem.blocks.empty());
    std::puts("PASS real engine loopback: rollback, suffix retry, reordered fragments, wrap, duplicates, SEND_DONE, "
              "ReleaseRx");
}

void CloseAndTimeout()
{
    Endpoint closing;
    closing.h.vjetty.onAcquire = [&](const AcquireReq &) {
        closing.h.engine->Close(1, CloseMode::ABORT, -EPIPE);
    };
    uint8_t payload = 1;
    iovec one{&payload, 1};
    CHECK(closing.h.engine->Send(1, {&one, 1, 0}).status == -EPIPE);
    CHECK(closing.h.ubp.postedCookies.empty());
    CHECK(closing.h.mem.blocks.empty());
    CHECK(closing.h.fc.acquireOk == closing.h.fc.releaseCalls);
    Endpoint rx;
    for (uint32_t sn : {1u, 3u}) {
        auto b = MakeFrameBuf(rx.h.mem, FrameType::SMALL_DATA, sn, 0, 1, {'X'});
        rx.h.engine->OnFrame(1, {{900, 1}, b, b.used, 0, false, true, 0});
    }
    CHECK(rx.h.sink->delivered.size() == 1);
    auto handle = rx.h.sink->delivered.front().releaseHandle;
    rx.h.engine->Close(1, CloseMode::ABORT, 0);
    CHECK(rx.h.mem.blocks.size() == 1);
    CHECK(rx.h.engine->ReleaseRx(handle, false) == 0 && rx.h.mem.blocks.empty());
    Endpoint gap;
    auto b = MakeFrameBuf(gap.h.mem, FrameType::SMALL_DATA, 2, 0, 2, {'Y'});
    gap.h.engine->OnFrame(1, {{900, 1}, b, b.used, 0, false, true, 0});
    auto deadline = gap.window->GapDeadlineNs(1);
    CHECK(deadline != 0);
    gap.h.clock.now = deadline;
    gap.h.rxw->Timers()->FireExpired(deadline);
    CHECK(gap.h.obs->fatalCalls == 1 && gap.h.obs->lastKind == FaultKind::GAP_TIMEOUT);
    std::puts("PASS engine close ownership and gap timer");
}

// An inconsistent fragment count makes SendOps drop its group and cancel
// the group timer. The ordering admission must still have a finite lifetime.
void ConflictingFragments(bool laterMessageFirst, bool silent = false)
{
    Endpoint ep;
    auto inject = [&](FrameType type, uint32_t sn, uint16_t parts, uint32_t index) {
        auto b = MakeFrameBuf(ep.h.mem, type, sn, parts, index, {'X'});
        auto disp = ep.h.engine->OnFrame(1, {{900, 1}, b, b.used, 0, false, true, 0});
        if (disp == FrameDisp::REPOST_PAGE)
            ep.h.mem.Free(b);
    };
    if (laterMessageFirst)
        inject(FrameType::SMALL_DATA, 2, 0, 2);
    const auto start = ep.h.clock.now.load();
    ep.h.clock.now += 5;
    inject(FrameType::SEND_FRAGMENT, 1, 2, 0);
    const auto deadline = ep.window->GapDeadlineNs(1);
    CHECK(deadline == start + (laterMessageFirst ? 0 : 5) + ProtocolConfig{}.defaultGapTimeoutNs);
    inject(FrameType::SEND_FRAGMENT, 1, 3, 1);
    ep.h.clock.now += 20;
    if (silent) {
        // No Commit to arm the engine timer. Verify the deadline remains
        // observable to a scheduler and explicit abort releases the session.
        ep.h.clock.now = deadline;
        CHECK(ep.window->GapDeadlineNs(1) == deadline);
        ep.h.engine->Close(1, CloseMode::ABORT, -ETIMEDOUT);
        CHECK(ep.window->GapDeadlineNs(1) == 0);
        CHECK(ep.h.sink->delivered.empty() && ep.h.mem.blocks.empty());
        return;
    }
    if (!laterMessageFirst)
        inject(FrameType::SMALL_DATA, 2, 0, 2);
    CHECK(ep.window->GapDeadlineNs(1) == deadline);
    CHECK(ep.h.sink->delivered.empty());
    ep.h.clock.now = deadline - 1;
    ep.h.rxw->Timers()->FireExpired(deadline - 1);
    CHECK(ep.h.obs->fatalCalls == 0);
    ep.h.clock.now = deadline;
    ep.h.rxw->Timers()->FireExpired(deadline);
    ep.h.rxw->Timers()->FireExpired(deadline + 1);
    CHECK(ep.h.obs->fatalCalls == 1 && ep.h.obs->lastKind == FaultKind::GAP_TIMEOUT);
    CHECK(ep.h.sink->delivered.empty() && ep.h.mem.blocks.empty());
    CHECK(ep.window->GapDeadlineNs(1) == 0);
}

void Contract()
{
    auto w = MakeTxRxReorder();
    auto exercise = [&](uint64_t id) {
        w->Init(id, 64, 100);
        for (uint32_t base = 1; base < 8192; base += 64) {
            for (unsigned i = 64; i > 0; --i) {
                const auto sn = base + i - 1;
                CHECK(w->Accept(id, sn, 1) == Accept::ACCEPTED);
                CHECK(w->Accept(id, sn, 1) == Accept::DUPLICATE);
                RxView v{};
                v.msgSeq = sn;
                v.releaseHandle = id;
                w->Commit(id, sn, &v, 1, 1);
            }
            RxView views[64]{};
            CHECK(w->Fetch(id, views, 64) == 64);
            for (unsigned i = 0; i < 64; ++i)
                CHECK(views[i].msgSeq == base + i && views[i].releaseHandle == id);
            CHECK(w->Fetch(id, views, 64) == 0);
        }
        w->Clear(id);
    };
    std::thread a(exercise, 1), b(exercise, 65), c(exercise, 2);
    a.join();
    b.join();
    c.join();
    w->Init(77, 4, 0);
    CHECK(w->Accept(77, 1, 1) == Accept::ACCEPTED);
    CHECK(w->GapDeadlineNs(77) == 0);
    w->Clear(77);
    w->Init(1, 4, 5);
    CHECK(w->AllocSn(1) == 1);
    CHECK(w->AllocSn(1) == 2);
    w->RollbackSn(1, 1);
    CHECK(w->AllocSn(1) == 3);
    w->RollbackSn(1, 3);
    w->RollbackSn(1, 3);
    CHECK(w->AllocSn(1) == 3);
    CHECK(w->Accept(1, 5, 1) == Accept::GAP_EXCEEDED);
    CHECK(w->Accept(1, 0, 1) == Accept::OUT_OF_WINDOW);
    CHECK(w->Accept(1, 1, 1) == Accept::ACCEPTED);
    w->Commit(1, 1, nullptr, 1, 1);
    CHECK(w->GapDeadlineNs(1) != 0);
    std::puts("PASS concurrent sessions, bounded admission and failed commit");
}
} // namespace
int main()
{
    ConflictingFragments(false);
    ConflictingFragments(true);
    ConflictingFragments(false, true);
    std::puts("PASS conflicting fragment counts before and after a later message");
    Contract();
    Loopback();
    CloseAndTimeout();
}
