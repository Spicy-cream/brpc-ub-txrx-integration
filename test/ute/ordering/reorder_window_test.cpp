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

#include <gtest/gtest.h>
#include "ute/ordering/txrx_reorder.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <numeric>
#include <random>
#include "ute/ordering/i_reorder_window.h"

namespace ock::ute::ordering {
namespace {
constexpr SessionKey S{17, 3};
class Ordering : public testing::Test {
protected:
    std::unique_ptr<IReorderWindow> w = MakeReorderWindow();
    std::shared_ptr<int> page = std::make_shared<int>(123);
    iovec data{page.get(), sizeof(int)};
    RxView v{&data, 1, page};
    void SetUp() override
    {
        ASSERT_EQ(w->Init(S, {128, 10}, 0, 0), Status::Ok);
    }
    void Put(uint32_t wire, uint64_t now = 1)
    {
        auto a = w->Accept(wire, now);
        ASSERT_EQ(a.status, Status::Ok);
        ASSERT_EQ(w->Commit(a.key, &v, 1, now), Status::Ok);
    }
};

TEST_F(Ordering, TicketRetryPartialAndUnknown)
{
    auto t = w->AllocSn(S.id).ticket;
    EXPECT_EQ(w->AllocSn(S.id).status, Status::Busy);
    EXPECT_EQ(w->RollbackSn(t), Status::Ok);
    auto retry = w->AllocSn(S.id).ticket;
    EXPECT_EQ(t.key.sn, retry.key.sn);
    EXPECT_EQ(w->RollbackSn(t), Status::Stale);
    EXPECT_EQ(w->ConfirmSn(t), Status::Stale);
    ASSERT_EQ(w->ConfirmSn(retry), Status::Ok);
    EXPECT_EQ(w->RollbackSn(retry), Status::Stale);
    auto next = w->AllocSn(S.id).ticket;
    ASSERT_EQ(next.key.sn, 1u);
    ASSERT_EQ(w->Freeze(next), Status::Ok);
    EXPECT_EQ(w->AllocSn(S.id).status, Status::Fault);
    Put(0);
}
TEST_F(Ordering, GapDeadlineAndPendingProtocolTimer)
{
    Put(2, 2);
    Put(3, 9);
    EXPECT_EQ(w->GapDeadlineNs(), 12u);
    auto a = w->Accept(0, 10);
    EXPECT_EQ(w->GapDeadlineNs(), 12u);
    EXPECT_EQ(w->CheckTimeout(11), Status::Again);
    ASSERT_EQ(w->Commit(a.key, &v, 1, 11), Status::Ok);
    ASSERT_EQ(w->GapDeadlineNs(), 21u);
    EXPECT_EQ(w->CheckTimeout(20), Status::Again);
    EXPECT_EQ(w->CheckTimeout(21), Status::Ok);
    EXPECT_EQ(w->CheckTimeout(22), Status::Again);
    auto b = w->Fetch(4);
    ASSERT_EQ(b.messages.size(), 1u);
    ASSERT_EQ(w->Consume(b.messages[0]->key, 1), Status::Ok);
    EXPECT_EQ(w->Fetch(4).error, ETIMEDOUT);
}
TEST_F(Ordering, DelayedRollbackAfterSameSnRetry)
{
    const auto old = w->AllocSn(S.id).ticket;
    ASSERT_EQ(w->RollbackSn(old), Status::Ok);
    const auto retry = w->AllocSn(S.id).ticket;
    ASSERT_EQ(old.key.sn, retry.key.sn);
    ASSERT_NE(old.attempt, retry.attempt);
    EXPECT_EQ(w->RollbackSn(old), Status::Stale);
    EXPECT_EQ(w->AllocSn(S.id).status, Status::Busy);
    ASSERT_EQ(w->ConfirmSn(retry), Status::Ok);
    EXPECT_EQ(w->AllocSn(S.id).ticket.key.sn, old.key.sn + 1);
}
TEST_F(Ordering, PendingBeyondReadyPrefix)
{
    Put(0, 1);
    ASSERT_FALSE(w->GapDeadlineNs());
    const auto future = w->Accept(2, 3);
    ASSERT_EQ(future.status, Status::Ok);
    const auto batch = w->Fetch(4);
    ASSERT_EQ(batch.messages.size(), 1u);
    ASSERT_EQ(w->Consume(batch.messages.front()->key, 1), Status::Ok);
    ASSERT_EQ(w->GapDeadlineNs(), 13u);
    ASSERT_EQ(w->CheckTimeout(13), Status::Ok);
    EXPECT_EQ(w->Commit(future.key, &v, 1, 14), Status::Stale);
    EXPECT_EQ(w->Fetch(1).error, ETIMEDOUT);
}
TEST_F(Ordering, FuturePendingWithoutCommit)
{
    ASSERT_EQ(w->Accept(2, 5).status, Status::Ok);
    EXPECT_EQ(w->GapDeadlineNs(), 15u);
    EXPECT_EQ(w->Accept(2, 9).status, Status::Duplicate);
    EXPECT_EQ(w->CheckTimeout(15), Status::Ok);
    EXPECT_EQ(w->Fetch(1).error, ETIMEDOUT);
}
TEST_F(Ordering, PendingWithoutTraffic)
{
    ASSERT_EQ(w->Accept(0, 5).status, Status::Ok);
    EXPECT_NE(w->Accept(0, 12).status, Status::Ok);
    EXPECT_EQ(w->GapDeadlineNs(), 15u);
    EXPECT_EQ(w->CheckTimeout(14), Status::Again);
    EXPECT_EQ(w->CheckTimeout(15), Status::Ok);
    EXPECT_EQ(w->Fetch(1).error, ETIMEDOUT);
    EXPECT_EQ(w->CheckTimeout(16), Status::Again);
}
TEST_F(Ordering, PendingHeadKeepsAdmissionTime)
{
    auto a = w->Accept(1, 4);
    Put(0, 10);
    EXPECT_EQ(w->GapDeadlineNs(), 14u);
    ASSERT_EQ(w->Commit(a.key, &v, 1, 13), Status::Ok);
    EXPECT_FALSE(w->GapDeadlineNs());
    ASSERT_EQ(w->Accept(2, UINT64_MAX - 3).status, Status::Ok);
    EXPECT_EQ(w->GapDeadlineNs(), UINT64_MAX);
}
TEST_F(Ordering, FinBeforeWrapAndDuplicate)
{
    w = MakeReorderWindow();
    ASSERT_EQ(w->Init(S, {8, 10}, UINT32_MAX, UINT32_MAX - 1), Status::Ok);
    ASSERT_EQ(w->Fin(2, 1), Status::Ok);
    EXPECT_EQ(w->GapDeadlineNs(), 11u);
    EXPECT_EQ(w->Fin(3, 2), Status::Fault);
    Put(0);
    Put(UINT32_MAX);
    Put(1);
    Put(UINT32_MAX - 1);
    auto b = w->Fetch(4);
    ASSERT_EQ(b.messages.size(), 4u);
    EXPECT_EQ(b.messages[2]->key.sn, 1ULL << 32);
    EXPECT_EQ(w->Fetch(3).status, Status::Busy);
    EXPECT_EQ(w->Consume(b.messages.front()->key, 3), Status::Invalid);
    EXPECT_EQ(w->Consume(b.messages.front()->key, 4), Status::Ok);
    EXPECT_EQ(w->Consume(b.messages.front()->key, 4), Status::Stale);
    EXPECT_EQ(w->Fin(2, 9), Status::Ok);
    EXPECT_EQ(w->Fetch(1).status, Status::Eof);
    auto t = w->AllocSn(S.id).ticket;
    ASSERT_EQ(w->ConfirmSn(t), Status::Ok);
    EXPECT_EQ(w->AllocSn(S.id).ticket.key.sn, 1ULL << 32);
}
TEST_F(Ordering, DuplicateViewsAndDelayedRelease)
{
    auto a = w->Accept(0, 1);
    EXPECT_EQ(w->Accept(0, 1).status, Status::Duplicate);
    EXPECT_EQ(w->Commit(a.key, nullptr, 1, 1), Status::Invalid);
    RxView parts[]{v, v, v};
    ASSERT_EQ(w->Commit(S.id, a.key.sn, parts, 3, 1), Status::Ok);
    EXPECT_EQ(w->Commit(a.key, &v, 1, 2), Status::Duplicate);
    auto b = w->Fetch(4);
    ASSERT_EQ(b.messages.size(), 1u);
    ASSERT_EQ(b.messages.front()->iov.size(), 3u);
    data.iov_len = 0;
    EXPECT_EQ(b.messages.front()->iov[2].iov_len, sizeof(int));
    EXPECT_EQ(w->Accept(0, 1).status, Status::Duplicate);
    EXPECT_EQ(w->Consume(a.key, 1), Status::Ok);
    EXPECT_EQ(w->Accept(0, 1).status, Status::Stale);
    w->Clear();
    std::weak_ptr<int> weak = page;
    page.reset();
    v.handle.reset();
    for (auto &part : parts)
        part.handle.reset();
    EXPECT_FALSE(weak.expired());
    b.messages.clear();
    EXPECT_TRUE(weak.expired());
}
TEST_F(Ordering, WindowAndGeneration)
{
    EXPECT_EQ(w->Accept(128, 1).status, Status::OutOfWindow);
    EXPECT_EQ(w->Accept(1u << 31, 1).status, Status::Ambiguous);
    EXPECT_EQ(w->Accept(UINT32_MAX, 1).status, Status::Stale);
    auto a = w->Accept(0, 1);
    auto t = w->AllocSn(S.id);
    w->Clear();
    EXPECT_EQ(w->Commit(a.key, &v, 1, 1), Status::Closed);
    w = MakeReorderWindow();
    ASSERT_EQ(w->Init({S.id, 4}), Status::Ok);
    auto fresh = w->Accept(0, 2);
    ASSERT_EQ(w->AllocSn(S.id).status, Status::Ok);
    EXPECT_EQ(w->ConfirmSn(t.ticket), Status::Stale);
    EXPECT_EQ(w->Commit(a.key, &v, 1, 2), Status::Stale);
    EXPECT_EQ(w->Commit(fresh.key, &v, 1, 2), Status::Ok);
}
TEST_F(Ordering, EarliestFailureBoundsPrefix)
{
    Put(3);
    Put(2);
    Put(0);
    ASSERT_EQ(w->Fail({S, 3}, EIO, 4), Status::Ok);
    ASSERT_EQ(w->Fail({S, 1}, EPROTO, 5), Status::Ok);
    EXPECT_EQ(w->Accept(2, 5).status, Status::Fault);
    ASSERT_EQ(w->Fetch(8).messages.size(), 1u);
    EXPECT_EQ(w->Consume({S, 0}, 1), Status::Ok);
    EXPECT_EQ(w->Fetch(1).error, EPROTO);
}
TEST_F(Ordering, RetryKeepsOriginalBatch)
{
    Put(0);
    auto first = w->Fetch(8);
    ASSERT_EQ(first.messages.size(), 1u);
    Put(1);
    auto retry = w->Fetch(8);
    ASSERT_EQ(retry.messages, first.messages);
    EXPECT_EQ(w->Consume({S, 0}, 2), Status::Invalid);
    EXPECT_EQ(w->Consume({S, 0}, 1), Status::Ok);
    ASSERT_EQ(w->Fetch(8).messages.size(), 1u);
    EXPECT_EQ(w->Consume({S, 1}, 1), Status::Ok);
}
TEST_F(Ordering, MissingLastMessageAfterFin)
{
    Put(0);
    ASSERT_EQ(w->Fin(2, 10), Status::Ok);
    EXPECT_EQ(w->Fin(2, 12), Status::Ok);
    EXPECT_EQ(w->Accept(2, 13).status, Status::Fault);
    EXPECT_EQ(w->GapDeadlineNs(), 20u);
    ASSERT_EQ(w->CheckTimeout(20), Status::Ok);
    ASSERT_EQ(w->Fetch(5).messages.size(), 1u);
    ASSERT_EQ(w->Consume({S, 0}, 1), Status::Ok);
    EXPECT_EQ(w->Fetch(5).error, ETIMEDOUT);
}
TEST_F(Ordering, InvalidViewsLeaveAdmissionPending)
{
    auto key = w->Accept(0, 1).key;
    iovec segments[] = {{page.get(), SIZE_MAX}, {page.get(), 1}};
    RxView bad{segments, 2, page};
    EXPECT_EQ(w->Commit(key, &bad, 1, 1), Status::Invalid);
    bad.iovcnt = 257;
    EXPECT_EQ(w->Commit(key, &bad, 1, 1), Status::Invalid);
    bad.iovcnt = 1;
    bad.handle.reset();
    EXPECT_EQ(w->Commit(key, &bad, 1, 1), Status::Invalid);
    EXPECT_EQ(w->Fetch(4).status, Status::Again);
    EXPECT_EQ(w->Commit(key, &v, 1, 1), Status::Ok);
    EXPECT_EQ(w->Fin(0, 1), Status::Fault);
}
TEST_F(Ordering, SparseSessions)
{
    std::vector<std::unique_ptr<IReorderWindow>> sessions;
    sessions.reserve(40000);
    for (uint64_t id = 1; id <= 40000; ++id) {
        auto &session = sessions.emplace_back(MakeReorderWindow());
        ASSERT_EQ(session->Init({id, 1}), Status::Ok);
        if (id % 40)
            continue;
        for (auto sn : {1u, 0u}) {
            auto a = session->Accept(sn, 1);
            ASSERT_EQ(a.status, Status::Ok);
            ASSERT_EQ(session->Commit(a.key, &v, 1, 1), Status::Ok);
        }
    }
    for (auto &session : sessions) {
        auto b = session->Fetch(2);
        if (b.status == Status::Again)
            continue;
        ASSERT_EQ(b.messages.size(), 2u);
        ASSERT_EQ(session->Consume(b.messages.front()->key, 2), Status::Ok);
    }
    EXPECT_EQ(page.use_count(), 2);
}
TEST_F(Ordering, ShuffledReplay)
{
    std::mt19937 random(110);
    std::array<uint32_t, 128> order{};
    for (uint32_t start = 0; start < 32768; start += 128) {
        std::iota(order.begin(), order.end(), start);
        std::shuffle(order.begin(), order.end(), random);
        for (auto sn : order) {
            Put(sn);
            ASSERT_EQ(w->Accept(sn, 1).status, Status::Duplicate);
        }
        for (unsigned i = 0; i < 128; i += 16) {
            auto b = w->Fetch(16);
            ASSERT_EQ(b.messages.size(), 16u);
            for (unsigned j = 0; j < 16; ++j)
                ASSERT_EQ(b.messages[j]->key.sn, start + i + j);
            ASSERT_EQ(w->Consume(b.messages.front()->key, 16), Status::Ok);
        }
        ASSERT_FALSE(w->GapDeadlineNs());
    }
}
} // namespace
} // namespace ock::ute::ordering
