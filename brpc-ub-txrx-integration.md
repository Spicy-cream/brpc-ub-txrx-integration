# BRPC@UB TX/RX 0.5 首版整合方案

## 基线与范围

以 ubscomm V2 [a6266433](https://gitcode.com/jh-partner-collab/ubscomm/tree/a6266433e8fb4792373d47b7c7f198594fba5e0a) 为实现基线，对照 V1 [2ce376fe](https://gitcode.com/jh-partner-collab/ubscomm/tree/2ce376fe9843c2153b88718efc2d114154727821)。保留 V2 的三轮握手、现有块约定、向量 I/O、SEND、SEND+READ、COMPOSE 和 dedicated WRITE 档 A。五块职责继续落在现有类和函数中。

## 源码对照与整合

下表中 ubscomm 路径相对于 `src/ubsocket/csrc/`。

| 入口 | V1 | V2 | 首版整合 |
|---|---|---|---|
| Build / Execute | `core/ubsocket_data_tx.cpp` 的 `DataTx::WriteV` 经 `core/umq/umq_data_tx_ops.cpp` 的 `PostSend` 和 `HandleBadQBuf` 计算实际投递前缀。原生 `PostData` 按段数返回并使用 `request_order`。 | `core/urma/tx_rx/urma_data_tx_ops.cpp` 的 `WriteVOnce` 调 `TxPlanPolicy::Build` 和 `DataTxPlanExecutor::Execute`。shared 构建修改单例 `sendLimit_`，dedicated 可沿用这个值。 | COMPOSE 上限作为本次构建的输入。TX/RX 返回连续的实际提交字节，MPA 按返回值推进 IOBuf 并续交未接纳尾部。 |
| LARGE 转 COMPOSE | `core/ubsocket_bigdata.cpp` 的 `HandleLargeSegment`、`BuildWindowedOffer`、`FlushPendingOffer` 走 READ_OFFER。 | `core/urma/tx_rx/urma_data_tx_plan_executor.cpp` 的 `Execute` 先按 LARGE 扣额度，`SendLargeShared` 超描述符页时改发 COMPOSE。`UrmaSocket::HandlePostWrite` 对 COMPOSE ACK 释放槽和引用，原 LARGE 扣费缺少对应的逐笔归还。 | 在扣费前确定实际路径和编码尺寸，按该路径记账。沿用 COMPOSE 编码、ACK 和引用回收。 |
| ReadVOnce | `core/ubsocket_data_rx.cpp` 的 `DataRx::ReadV` 和 `RxDataSet` 使用块缓存、事件计数和 TCP 探测判断返回结果。 | `core/urma/tx_rx/urma_data_rx_ops.cpp` 的 `ReadVOnce` 校验头槽、序号和就绪状态。序列缺口与暂缺数据进入同一分支，EOF 依赖关闭状态。`ClearReadableIfDrained` 直接操作 EPOLLIN。 | VTE 持有消费序号、段内偏移和读终态。MPA 映射 errno 和 epoll。保留清就绪后复查，正常 EOF 须确认数据已消费且无缺口。 |
| 建链降级 | `core/umq/umq_socket_connector.cpp` 和 `umq_socket_acceptor.cpp` 的 `CreateSocketResources` 协商并拆除 UMQ 数据面，客户端清 FD 表项，服务端返回可降级结果。 | `core/urma/urma_conn_ops.cpp` 的 `DegradeToTcp` 创建 TCP 对象并条件替换原 FD。客户端失败分支还推进可写和挂起的 epoll 注册。 | 保留 V2 握手与清理。VTE 报告可降级性和旧代际终态。MPA 统一负责建 TCP 对象、`OverrideItemIf` 条件换绑和恢复 epoll。 |

## 三层责任

- **MPA** 管 FD 绑定、Socket 返回与就绪映射，以及 TCP/UB 切换和回切。
- **VTE TX/RX** 管代际、握手、字节顺序、协议执行、额度和引用结算。设备 CQE、协议 ACK 和远端访问结束分别跟踪。
- **URMA_EX** 管物理投递及设备完成，向 VTE 提供实际投递结果、执行确定性和排空或隔离证据。四处源码对照确认了对 io post 和完成语义的依赖，物理端口内部重试与隔离能力仍需针对 L4 核对。

## 实施顺序与验收

1. **发送计划和额度**。修 threshold 分支、构建上限串用和 LARGE 转 COMPOSE。覆盖 shared/dedicated、阈值前后 1 B、混合 iovec、描述符页边界和 253/254/256 段。验证失败退款、成功 ACK 和关停时每笔额度与引用只结算一次。
2. **接收、补投与唤醒**。修 `ZeroCopyRead` 半读、零长尾块、`ConsumeInlineData` 边界，以及 `RefillPoolRecvWr` 和 `RingRxDataHandler` 的 DATA/CTRL 缺口。回归 `OnPoolBlockFreed` 和 TIME_SHARED 在没有新包时的恢复、并发登记与释放、重复通知和空闲行为。
3. **会话门面**。对接 `open_session`、`WriteV/ReadV`、`watch/inspect/unwatch` 和 `retire`。双方确认后发布 Active。同一连接只维护一份顺序状态。半关闭保留读方向，完整退出才发布 Retired。
4. **迁移切换**。先迁建链期降级，覆盖两端握手失败、许可不一致和 FD 复用。再验证 L4 排空或隔离后开放运行期切换。MPA 等匹配旧代际的 Retired，并核对业务恢复边界。已接纳数据缺少已确认的恢复边界时，向 RPC 层报告故障。
5. **对照原 V2**。测 512 B、4 KiB 边界、16–256 KiB 特征体和混合头，记录吞吐、CPU、P99/P999、首字节时间及隔离资源峰值。

当前结论来自两个固定快照的静态源码对照。回归和真机数据待实施后补齐。
