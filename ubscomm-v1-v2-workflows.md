# ubscomm V1 / V2 工作流与优劣势

基线为 [V1 2ce376fe](https://gitcode.com/jh-partner-collab/ubscomm/tree/2ce376fe9843c2153b88718efc2d114154727821) 和 [V2 a6266433](https://gitcode.com/jh-partner-collab/ubscomm/tree/a6266433e8fb4792373d47b7c7f198594fba5e0a)。本文比较静态实现。吞吐、时延和资源占用仍需真机验证。

## V1 工作流

1. **建链**。UmqConnectorOps 和 UmqAcceptorOps 通过 TCP 协商、绑定 UMQ 资源并交换结果。允许降级时拆除已准备的 UMQ 数据面，再由原 TCP FD 接续。
2. **发送**。向量路径经过 DataTx::WriteV → DataTxOps::PostSend → umq_post，根据失败后缀计算实际提交字节。原生路径经 PostData → UbsBigdata::TrySenderPostOnSocket，小段可走 SEND，大段组成 READ_OFFER。原生接口返回接受的段数，跨调用用 request_order 约束续发。
3. **接收和回收**。对端处理 READ_OFFER，按额度投递 RDMA READ，数据就绪后进入接收队列。READ_DONE / READ_ABORT 驱动协议侧结算。向量路径从块缓存读取，原生路径通过 ubs_poll 取数。

| 优势 | 代价 |
|---|---|
| 大包同时受进程级 Offer 额度、连接级接收槽和在途 READ WR 上限约束。 | 向量接口和原生接口的返回单位、接收入口及收尾路径不同，整合时需要分别追踪。 |
| 部分投递、按序续发、回执和引用持有都有可借鉴的实现。 | 向量读借助 TCP MSG_PEEK 辅助判断 EOF。建链降级横跨握手、资源清理和 FD 表。 |

[V1 原生收发](https://gitcode.com/jh-partner-collab/ubscomm/blob/2ce376fe9843c2153b88718efc2d114154727821/src/ubsocket/csrc/core/ubsocket_bigdata.cpp) · [V1 向量接收](https://gitcode.com/jh-partner-collab/ubscomm/blob/2ce376fe9843c2153b88718efc2d114154727821/src/ubsocket/csrc/core/ubsocket_data_rx.cpp)

## V2 工作流

1. **建链**。UrmaConnOps 依次完成能力协商、资源交换与导入、双方 ACK。当前建链降级分支可以在原 FD 上直接换绑 TCP 对象。
2. **发送**。Prepare → TxPlanPolicy::Build → DataTxPlanExecutor::Execute，先预扫 iovec，再选择 INLINE、LARGE 或 COMPOSE，按 shared / dedicated 模式逐批执行。WriteV 返回实际提交的连续字节数，上层续交未接纳尾部。
3. **协议执行**。shared 使用 SEND 类投递。大块经 PRE_WRITE 或 PRE_WRITE_COMPOSE 通知对端 READ。dedicated WRITE 档 A 使用写环投递小包正文或控制描述，被引用的大块正文仍由对端 READ。
4. **接收和回收**。ReadVOnce 按期望序号消费 DATA_READY 槽，段内偏移支持半读。设备完成和协议 ACK 分别推进，HandlePostWrite 等入口按协议结算发送槽、引用和适用额度。

| 优势 | 代价 |
|---|---|
| 预扫、构建与执行已有清晰入口，shared / dedicated 共用向量接口及短写约定。 | COMPOSE 上限存在共享可变状态。shared LARGE 扣费后可能转发 COMPOSE，成功 ACK 缺少原 LARGE 额度的逐笔归还。 |
| RX 有显式消费槽与偏移，三轮握手和 dedicated 写环可继续复用。 | 半读、缺口与 EOF 需要收口。ClearReadableIfDrained 直接操作 epoll，DegradeToTcp 直接换绑 FD，需与 MPA 对齐职责。 |

[V2 Build](https://gitcode.com/jh-partner-collab/ubscomm/blob/a6266433e8fb4792373d47b7c7f198594fba5e0a/src/ubsocket/csrc/core/urma/tx_rx/urma_data_tx_plan.cpp#L431) · [V2 Execute](https://gitcode.com/jh-partner-collab/ubscomm/blob/a6266433e8fb4792373d47b7c7f198594fba5e0a/src/ubsocket/csrc/core/urma/tx_rx/urma_data_tx_plan_executor.cpp#L55) · [V2 ReadVOnce](https://gitcode.com/jh-partner-collab/ubscomm/blob/a6266433e8fb4792373d47b7c7f198594fba5e0a/src/ubsocket/csrc/core/urma/tx_rx/urma_data_rx_ops.cpp#L1308) · [V2 降级](https://gitcode.com/jh-partner-collab/ubscomm/blob/a6266433e8fb4792373d47b7c7f198594fba5e0a/src/ubsocket/csrc/core/urma/urma_conn_ops.cpp#L171)

## 首版取舍

以 V2 的握手、发送执行器、RX 槽和 WRITE 档 A 为骨架，沿用 V2 线协议。将 V1 的实际前缀结算、资源恢复后按序续发、READ 额度与引用逐笔配对纳入回归。先覆盖混合 iovec、4 KiB 边界和 16–256 KiB 大包，再对照吞吐、CPU、尾延迟和在途内存峰值。

实施步骤见 [BRPC@UB TX/RX 0.5 首版整合方案](brpc-ub-txrx-integration.md)。
