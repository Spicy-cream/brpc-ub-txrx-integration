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
struct WirePkt {
    uint64_t imm{0};
    std::vector<uint8_t> bytes;
};

struct Endpoint {
    std::unique_ptr<IReorderWindow> window;
    Harness h;
    std::vector<WirePkt> wire;
    explicit Endpoint(uint32_t first = 1) : window(MakeTxRxReorder(4, first))
    {
        ProtocolConfig cfg{};
        cfg.rxDeliveryBatchMax = 1;
        ProtocolEngineDeps d{};
        d.reorderWindow = window.get();
        d.flowControl = &h.fc;
        d.memPool = h.mem.Get();
        d.localCtxId = TEST_CTX_ID;
        d.vjettyFacade = &h.vjFacade;
        d.ubp = &h.ubp;
        d.timers = &h.hub;
        d.txWorker = h.txw.get();
        d.rxWorker = h.rxw.get();
        h.engine = std::make_unique<ProtocolEngine>(cfg, d);
        h.fwd.target = h.engine.get();
        h.vjFacade.Uninit();
        VJettyPoolConfig vcfg{};
        vcfg.poolInstanceId = 1ULL;
        vcfg.txDataSlotCount = 8u;
        vcfg.txCtrlSlotCount = 2u;
        vcfg.rxSharedSlotCount = 0u;
        CHECK(h.vjFacade.Init(vcfg, h.engine->AttachmentTarget(), &h.vjProbe, h.engine.get(),
                              h.engine->SubmitTransport()) == 0);
        h.OpenSession();
    }
    void Capture(UbpWr *wr)
    {
        WirePkt pkt{};
        pkt.imm = wr->immData;
        for (unsigned i = 0; i < wr->numSges; ++i) {
            auto p = static_cast<const uint8_t *>(wr->sges[i].addr);
            pkt.bytes.insert(pkt.bytes.end(), p, p + wr->sges[i].len);
        }
        wire.push_back(std::move(pkt));
        h.ubp.postedCookies.push_back(wr->userCtx);
    }
    void Receive(const WirePkt &pkt, QueueRef from = {900, 1})
    {
        const uint32_t allocLen = pkt.bytes.empty() ? UBS_SMALL_DATA_MAX : static_cast<uint32_t>(pkt.bytes.size());
        auto b = h.mem.Alloc(PoolKind::JFR_DATA_PAGE, allocLen);
        if (!pkt.bytes.empty()) {
            std::memcpy(b.Payload(), pkt.bytes.data(), pkt.bytes.size());
        }
        b.used = static_cast<uint32_t>(pkt.bytes.size());
        auto result = h.engine->OnFrame(1, {from, b, b.used, pkt.imm, true, true, 0});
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

void CrossJetty()
{
    Endpoint tx, rx;
    std::vector<QueueRef> queues;
    tx.h.ubp.onPost = [&](QueueRef q, UbpWr *wr) -> UbpPostResult {
        CHECK(wr && !wr->next);
        queues.push_back(q);
        tx.Capture(wr);
        return {0, 1, false};
    };
    auto &pool = tx.h.vjFacade;
    const auto initial = pool.GetStats();
    CHECK(initial.idleSlots == initial.totalSlots && initial.totalSlots >= 3);
    auto send = [&](uint8_t byte) {
        iovec v{&byte, 1};
        CHECK(tx.h.engine->Send(1, {&v, 1, 0}).acceptedBytes == 1);
        CHECK(queues.size() == byte && tx.h.ubp.postedCookies.size() == 1);
        const auto cookie = tx.h.ubp.postedCookies.front();
        tx.h.ubp.postedCookies.clear();
        tx.h.engine->OnComplete({cookie, queues.back(), Outcome::SUCCESS, FaultKind::NONE, true,
                                 CqeStatus::SUCCESS, 0});
    };

    // Borrow each returned slot for a competing session before the next Send.
    // This drives the actual facade through three queues without replacing it.
    VJettyRefHandle *first = nullptr;
    VJettyRefHandle *second = nullptr;
    send(1);
    CHECK(pool.Acquire(SessionKey{901, 1}, VJettyPurpose::TX_DATA, &first) == 0);
    send(2);
    CHECK(pool.Acquire(SessionKey{902, 1}, VJettyPurpose::TX_DATA, &second) == 0);
    send(3);
    CHECK(queues[0].id != queues[1].id && queues[1].id != queues[2].id && queues[0].id != queues[2].id);
    pool.Unref(first);
    send(4);
    CHECK(queues[3].id == queues[0].id);
    pool.Unref(second);
    CHECK(pool.GetStats().idleSlots == initial.totalSlots && pool.GetUnderflowErrorCount() == 0);

    rx.Receive(tx.wire[2], queues[2]);
    const auto deadline = rx.window->GapDeadlineNs(1);
    CHECK(deadline != 0);
    rx.Receive(tx.wire[3], queues[3]);
    rx.Receive(tx.wire[2], queues[1]);
    CHECK(rx.window->GapDeadlineNs(1) == deadline && rx.h.sink->delivered.empty());
    rx.Receive(tx.wire[0], queues[0]);
    CHECK(rx.h.sink->delivered.size() == 1);
    rx.Receive(tx.wire[1], queues[1]);
    rx.Receive(tx.wire[0], queues[2]);
    CHECK(rx.window->GapDeadlineNs(1) == 0 && rx.h.sink->delivered.size() == 4);
    uint32_t expected = 1;
    for (const auto &v : rx.h.sink->delivered) {
        CHECK(v.msgSeq == expected && v.len == 1 && *static_cast<const uint8_t *>(v.data) == expected);
        ++expected;
        CHECK(rx.h.engine->ReleaseRx(v.releaseHandle, false) == 0);
    }
    CHECK(rx.h.mem.OutstandingBlocks() == 0 && tx.h.mem.OutstandingBlocks() == 0);
    CHECK(rx.h.obs->fatalCalls == 0 && tx.h.obs->fatalCalls == 0);
    std::puts("PASS cross-vJetty rotation, slot reuse, delayed and duplicate frames");
}

void Loopback()
{
    // 对齐 V1 24 位业务 SN（0..0xFFFFFE，排除保留值 CONTROL_SN=0xFFFFFF）。
    constexpr uint32_t LAST_SN = 0xFFFFFEu;
    Endpoint tx(LAST_SN), rx(LAST_SN);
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
    CHECK(result[0].msgSeq == LAST_SN && result[1].msgSeq == LAST_SN && result[2].msgSeq == 0);
    CHECK((result[0].flags & RX_FLAG_MSG_START) && (result[1].flags & RX_FLAG_MSG_END));
    CHECK(rx.wire.size() == 1);
    CHECK(rx.wire.front().bytes.empty() && !ImmIsBigCtrl(rx.wire.front().imm));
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
    CHECK(tx.h.mem.OutstandingBlocks() == 0 && rx.h.mem.OutstandingBlocks() == 0);
    std::puts("PASS real engine loopback: rollback, suffix retry, reordered fragments, wrap, duplicates, SEND_DONE, "
              "ReleaseRx");
}

void CloseAndTimeout()
{
    Endpoint closing;
    // 在 Close(ABORT) 后发送返回 -ENOENT；并通过提前 Close 确认流控与内存零泄漏。
    closing.h.engine->Close(1, CloseMode::ABORT, -EPIPE);
    uint8_t payload = 1;
    iovec one{&payload, 1};
    CHECK(closing.h.engine->Send(1, {&one, 1, 0}).status == -ENOENT);
    CHECK(closing.h.ubp.postedCookies.empty());
    CHECK(closing.h.mem.OutstandingBlocks() == 0);
    const auto stats = closing.h.engine->GetProtocolStats();
    CHECK(stats.fcAcquireOk == stats.fcReleaseCalls);
    Endpoint rx;
    for (uint32_t sn : {1u, 3u}) {
        auto b = MakeSmallBuf(rx.h.mem, {'X'});
        rx.h.engine->OnFrame(1, {{900, 1}, b, b.used, MakeSmallImm(sn), true, true, 0});
    }
    CHECK(rx.h.sink->delivered.size() == 1);
    auto handle = rx.h.sink->delivered.front().releaseHandle;
    rx.h.engine->Close(1, CloseMode::ABORT, 0);
    CHECK(rx.h.mem.OutstandingBlocks() == 1);
    CHECK(rx.h.engine->ReleaseRx(handle, false) == 0 && rx.h.mem.OutstandingBlocks() == 0);
    Endpoint gap;
    auto b = MakeSmallBuf(gap.h.mem, {'Y'});
    gap.h.engine->OnFrame(1, {{900, 1}, b, b.used, MakeSmallImm(2), true, true, 0});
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
    auto inject = [&](FrameType type, uint32_t sn, uint16_t parts, uint8_t index) {
        BufHandle b{};
        uint64_t imm = 0;
        if (type == FrameType::SMALL_DATA) {
            b = MakeSmallBuf(ep.h.mem, {'X'});
            imm = MakeSmallImm(sn);
        } else {
            b = MakeFragBuf(ep.h.mem, parts, index, sn, MakeSendDoneImmWord(sn), {'X'});
            imm = MakeFragImm();
        }
        auto disp = ep.h.engine->OnFrame(1, {{900, 1}, b, b.used, imm, true, true, 0});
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
        CHECK(ep.h.sink->delivered.empty() && ep.h.mem.OutstandingBlocks() == 0);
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
    CHECK(ep.h.sink->delivered.empty() && ep.h.mem.OutstandingBlocks() == 0);
    CHECK(ep.window->GapDeadlineNs(1) == 0);
}

void WireBoundary()
{
    const auto last = UBS_CTRL_CONTROL_SN - 1;
    auto w = MakeTxRxReorder(4, last);
    w->Init(1, 8, 10);
    CHECK(w->AllocSn(1) == last);
    w->RollbackSn(1, last);
    CHECK(w->AllocSn(1) == last);
    CHECK(w->AllocSn(1) == 0);
    w->RollbackSn(1, last);
    CHECK(w->AllocSn(1) == 1);
    CHECK(w->Accept(1, UBS_CTRL_CONTROL_SN, 1) == Accept::OUT_OF_WINDOW);
    CHECK(w->Accept(1, last - 1, 1) == Accept::OUT_OF_WINDOW);
    CHECK(w->Accept(1, 7, 1) == Accept::GAP_EXCEEDED);
    CHECK(w->GapDeadlineNs(1) == 0);
    CHECK(w->Accept(1, 0, 2) == Accept::ACCEPTED);
    CHECK(w->Accept(1, last, 3) == Accept::ACCEPTED);
    RxView views[2]{};
    views[0].msgSeq = last;
    w->Commit(1, last, views, 1, 4);
    CHECK(w->GapDeadlineNs(1) == 12);
    w->Commit(1, 0, views + 1, 1, 5);
    CHECK(w->GapDeadlineNs(1) == 0);
    CHECK(w->Fetch(1, views, 2) == 2 && views[0].msgSeq == last && views[1].msgSeq == 0);
    CHECK(w->Accept(1, last, 6) == Accept::OUT_OF_WINDOW);
}

void Contract()
{
    auto w = MakeTxRxReorder();
    w->Init(78, 4, 10);
    CHECK(w->Accept(78, 2, 5) == Accept::ACCEPTED);
    CHECK(w->GapDeadlineNs(78) == 15);
    CHECK(w->Accept(78, 2, 8) == Accept::DUPLICATE);
    CHECK(w->GapDeadlineNs(78) == 15);
    w->Clear(78);
    CHECK(w->GapDeadlineNs(78) == 0);
    w->Init(78, 4, 10);
    CHECK(w->Accept(78, 3, 10) == Accept::ACCEPTED);
    CHECK(w->Accept(78, 1, 12) == Accept::ACCEPTED);
    CHECK(w->GapDeadlineNs(78) == 20);
    RxView v{};
    v.msgSeq = 1;
    w->Commit(78, 1, &v, 1, 13);
    // Only SN 3 is pending. The ready heap is empty, but SN 2 is missing.
    CHECK(w->GapDeadlineNs(78) == 23);
    CHECK(w->Fetch(78, &v, 1) == 1);
    CHECK(w->GapDeadlineNs(78) == 23);
    CHECK(w->Accept(78, 2, 15) == Accept::ACCEPTED);
    v.msgSeq = 2;
    w->Commit(78, 2, &v, 1, 16);
    CHECK(w->GapDeadlineNs(78) == 20);
    v.msgSeq = 3;
    w->Commit(78, 3, &v, 1, 17);
    CHECK(w->GapDeadlineNs(78) == 0);
    w->Clear(78);
    w->Init(77, 4, 0);
    CHECK(w->Accept(77, 2, 1) == Accept::ACCEPTED);
    CHECK(w->Accept(77, 1, 1) == Accept::ACCEPTED);
    CHECK(w->GapDeadlineNs(77) == 0);
    w->Clear(77);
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
    WireBoundary();
    Contract();
    CrossJetty();
    Loopback();
    CloseAndTimeout();
}
