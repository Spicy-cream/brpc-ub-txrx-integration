# UTE 保序与去重模块设计

适用范围为 UTE-v11 的 SEND 单帧与分片路径。SEND+READ 完成数据准备后复用同一消息提交接口。

**每条会话的每个方向独立编号。协议提交完整消息，保序窗口从最早未交付的序号开始，向 Adapter 提供连续、唯一的消息序列。** 发送端以逻辑消息为单位分配序号，接收端以完整消息为单位推进交付，应用以字节为单位读取。

## 1. 模块边界

```mermaid
flowchart LR
    A[Adapter] -->|Send| E[ProtocolEngine]
    E -->|预留与确认 SN| T[发送序号管理]
    E -->|帧与完成事件| P[ProtocolOps]
    P -->|完整消息或失败| E
    E -->|Accept / Commit / Fail| R[接收保序窗口]
    R -->|Fetch 连续前缀| E
    E -->|OnRxBatch| A
    E -->|Consume| R
    A -->|ReleaseRx| E
```

| 模块 | 持有状态 | 职责 |
|---|---|---|
| 保序与去重 | 发送票据、消息索引、小根堆、接收与交付游标 | 分配 SN、消息判重、重排、记录失败边界和空洞截止时间 |
| ProtocolOps | 分片位图、偏移、重组长度、协议完成条件 | 校验分片，组装视图链，生成 Commit、Finish、Fail 等动作 |
| ProtocolEngine | 事务映射、资源凭证、定时器、交付批次 | 执行动作，串行更新窗口，调用 Adapter，结算资源 |
| Adapter | 接收队列、IOBuf 引用、读取偏移 | 接管整批消息，提供字节流，释放最后一个上层引用 |

引擎按会话代际和方向路由事件。同一方向由一个执行者更新状态，TX 与 RX 可以并行。跨线程回调携带原会话身份，回到所属执行者处理。窗口复用现有工作线程。

## 2. 状态与数据结构

采用 V1 环形序号和按需小根堆。消息索引保存每条消息的状态及数据引用，堆中只保存越过空洞、已经完整的消息序号。

| 字段 | 含义 |
|---|---|
| `SessionKey` | 会话 ID、generation、方向。两个方向可同时使用相同 SN |
| `nextTx`、`attempt` | 下一个发送逻辑序号和预留次数。每次重试生成新票据 |
| `deliver` | Adapter 尚未接管的第一条消息序号 |
| `expected` | 从窗口起点连续完成后，第一个尚未完成的序号 |
| `entries` | 以扩展 SN 为键的哈希表，记录 Pending 或 Ready、消息元数据及视图链 |
| `readyHeap` | 按扩展 SN 排序的最小堆，首次出现乱序完整消息时分配 |
| `failAt`、`finAt` | 最早失败位置、正常结束的排他上界 |
| `gapDeadlineNs` | 当前空洞的单调时钟截止时间 |

区间 `[deliver, expected)` 是当前可交付的连续前缀。Commit 推进 expected，Consume 推进 deliver。两个游标分开后，Adapter 批次确认期间仍能准确识别重复消息。

### 序号展开

UTE 线序号采用 32 位，内部使用 64 位逻辑序号。设模数 `M = 2^32`，窗口容量 `W < M/2`。以 deliver 为基准，用 64 位无符号运算计算

```text
delta = (wireSn + M - deliver % M) % M
```

| 范围 | 处理 |
|---|---|
| `delta < W` | 用 `deliver + delta` 查消息索引 |
| `W <= delta < M/2` | 返回 OutOfWindow，引擎按窗口策略处理 |
| `delta == M/2` | 返回 Ambiguous，交由引擎报告序号歧义 |
| `delta > M/2` | 归为已交付的旧消息 |

例如 deliver 为 4294967294，线序号 0 展开为 4294967296。堆中的键在整个缓存周期保持不变。协议保证同代际有效报文的序号跨度小于半圈，完成事件通过原事务票据定位。

## 3. 发送序号管理

引擎完成 Plan、额度申请和 vJetty 绑定检查后调用 AllocSn。每个方向同时保留一张未决票据，票据包含 SessionKey、逻辑 SN 和 attempt。Start 使用该 SN 构造整条消息的所有帧。首次确定受理后，ConfirmSn 将 nextTx 推进一次。

| 提交结果 | 序号处理 | 引擎动作 |
|---|---|---|
| 首次尝试明确零受理 | RollbackSn 撤销票据，保留 nextTx | 释放本次预留，重试时分配新 attempt |
| 整条消息受理 | ConfirmSn | 按事务跟踪后续完成 |
| 同一消息部分受理 | ConfirmSn 一次，保留原 SN | 保留整组数据、额度、映射和续投游标，继续提交未受理片 |
| 结果未知 | 冻结此方向 | 保留原事务和资源，进入故障收尾 |

例如 SN 100 的四片中前两片已受理，引擎从第三片续投。即使第三片首次重试返回零受理，SN 100 仍属于原事务。迟到的撤销操作按 attempt 匹配，只能处理对应的未决票据。

## 4. 接收判重与重排

### 4.1 消息和分片

单帧消息直接执行 Accept 和 Commit。分片消息由协议先查重组表，首个到达的合法分片触发 Accept，后续分片在同一重组记录内按片号、偏移和长度判重。组装完成后按字节偏移生成视图链，一次 Commit 提交整条消息。

| 输入 | 协议动作 | 窗口状态 |
|---|---|---|
| SN 100，片 2 | 建组并启动重组计时 | Accept，创建 Pending |
| 片 0 | 保存片 0 | Pending |
| 重复片 2 | 校验元数据，归还重复片引用 | Pending |
| 片 1 | 校验完整覆盖，按 0、1、2 排列视图 | Commit，转为 Ready |
| 组装结束后又收到片 1 | 按协议处理重复回执 | 索引命中 Duplicate，交付后返回 Stale |

独立窗口通过 Fail 结束冲突消息。PR #8 的原生接口没有 Fail，协议撤销重组后，窗口保留队首截止时间。协议负责保存可跨回调使用的引用，原页需立即回挂时先复制正文。

### 4.2 V1 小根堆

Accept 完成身份和范围检查后查询 entries。新消息创建 Pending，已有消息返回 Duplicate。Commit 将对应条目改为 Ready，再执行以下发布逻辑。

```text
publish(sn):
    if sn > expected:
        readyHeap.push(sn)
        armGapIfNeeded(expected)
        return

    expected += 1
    while readyHeap 非空且 readyHeap.min == expected:
        readyHeap.pop()
        expected += 1
    updateGapDeadline(expected)
```

发布入口只处理首次从 Pending 转为 Ready 的消息。顺序路径直接推进游标。补洞时连续弹出堆顶，消息正文和视图始终留在索引中。

**示例**　初始 deliver 与 expected 均为 100。表中堆内容按升序展示。

| 操作 | expected | deliver | 堆 | 可交付消息 |
|---|---:|---:|---|---|
| Commit 102 | 100 | 100 | 102 | 空 |
| Commit 100 | 101 | 100 | 102 | 100 |
| 重复 102 | 101 | 100 | 102 | 100 |
| Commit 103 | 101 | 100 | 102、103 | 100 |
| Commit 101 | 104 | 100 | 空 | 100–103 |
| Adapter 接管前两条 | 104 | 102 | 空 | 102、103 |

哈希判重平均 O(1)，顺序发布且无需补洞时 O(1)。缓存 k 条乱序完整消息时，每次入堆或出堆 O(log k)。Fetch 返回 n 条消息需要 O(n) 次索引访问，视图描述数量另计。窗口按活跃消息分配条目，内存预算分别统计索引、堆、视图描述和持有的数据页。

## 5. IReorderWindow 接口

下表定义 UTE 目标接口。各调用均绑定 SessionKey，表中省略该公共参数。

| 调用 | 返回与状态变化 |
|---|---|
| `Init(config, firstTx, firstRx)` | 初始化方向游标、窗口容量与超时参数 |
| `AllocSn()` | 返回带 attempt 的 Ticket，已有预留时返回 Busy |
| `ConfirmSn(ticket)` / `RollbackSn(ticket)` | 匹配当前票据后确认或撤销，过期票据返回 Stale |
| `Accept(wireSn, nowNs)` | 首次接纳返回逻辑 Key，其他结果包括 Duplicate、Stale、OutOfWindow、Ambiguous、NoMemory、Closed |
| `Commit(key, views, count, nowNs)` | 提交一条消息的 count 个视图。成功后窗口持有有效引用，失败时本次输入由引擎结算 |
| `Fetch(capacity)` | 返回至多 capacity 条连续完整消息，附首条 Key 和消息数，保持 deliver |
| `Consume(firstKey, messageCount)` | 确认当前批次已接管的消息，校验首条 Key 和数量后推进 deliver |
| `Fail(key, error)` | 记录最早失败位置及错误，保留其前面的有效消息 |
| `GapDeadlineNs()` | 返回当前空洞截止时间，无空洞时返回空值 |
| `Fin(exclusiveEnd)` | 记录对端正常结束位置，重复同值返回成功 |
| `Clear()` | 关闭本代窗口，释放仍归窗口所有的引用 |

### 交付时序

```mermaid
sequenceDiagram
    participant P as ProtocolOps
    participant E as ProtocolEngine
    participant R as IReorderWindow
    participant A as Adapter
    P->>E: Commit 完整消息
    E->>R: Commit(key, views, count, nowNs)
    E->>R: Fetch(capacity)
    R-->>E: 首条 Key、消息数、视图链
    opt 连续前缀非空
        E->>A: OnRxBatch
        alt Accepted
            A-->>E: 接管整批引用
            E->>R: Consume(firstKey, messageCount)
            A->>E: 最后一个引用释放时 ReleaseRx(handle)
        else Closed / InvalidBatch / NoMemory
            A-->>E: 引用仍归 UTE
            E->>E: 停止交付并按返回值收尾
        end
    end
```

每个方向同时处理一个交付批次。引擎将 Fetch 结果组装为 Adapter 接受的聚合视图，并保存原消息数。例如两条消息分别含三个和一个视图，Adapter 整批接管后调用 `Consume(firstKey, 2)`。应用短读只改变 Adapter 的字节偏移。

**引用流转**。Commit 后窗口持有数据引用。Accepted 后 Adapter 持有批次引用，Consume 释放窗口侧引用。最后一个 IOBuf 引用消失时，ReleaseRx 通过独立于 fd 的句柄归还资源。协议按 WR 完成与远端访问终态单独结算设备引用。SEND_DONE、READ_DONE 表示协议进度，应用读完的时间由 ReleaseRx 表达。

## 6. 空洞、失败与关闭

| 事件 | 处理 |
|---|---|
| 首次收到越过 expected 的完整消息 | 为当前 expected 建立截止时间。后续乱序到达保持原截止时间 |
| 队首已占位 | 取首次接纳时间加超时与已有截止时间的较早值。重复片保持原值，零超时关闭计时 |
| 补齐当前空洞 | 连续出堆。新队首已有占位时沿用其接纳时间，缺失时按当前时间计时，无等待项时取消计时 |
| 定时器到期 | 引擎复查会话代际、expected 和截止时间，仍匹配时在缺口处记录失败 |
| 消息失败 | 例如 102 失败，先交付 100、101，然后报告对应错误。清理 102 起的缓存及协议残组 |
| 收到 FIN | 固定排他上界，既有数据继续补齐并交付。deliver 到达上界且无失败时报告 EOF。冲突上界或已知消息越界时报告协议错误 |
| 会话关闭 | 引擎停止新交付并撤销定时器，待正在执行的回调退出后 Clear。已交付批次由原句柄完成释放 |

## 7. 代码映射与验收

| 设计能力 | 仓库实现与接入工作 |
|---|---|
| 原生窗口 | `src/ute/ordering/txrx_reorder.cpp` 实现 PR #8 的 `txrx::IReorderWindow`，通过 MakeTxRxReorder 创建 |
| 发送 | AllocSn 分配线序号，RollbackSn 撤销最后一次可回退的分配 |
| 接收 | Accept 占位，Commit 发布完整消息，Fetch 按视图消费。协议持有页引用，Clear 清理窗口 |
| 独立窗口 | `src/ute/ordering/reorder_window.cpp` 提供带代际的票据、Fetch/Consume、Fail、Fin 和 CheckTimeout。第 6 节的失败边界与 FIN 用例在此验证 |

原生窗口通过 GapDeadlineNs 暴露截止时间。PR #8 在 Commit 后刷新计时器。若首组分片冲突导致协议取消重组计时器，且前后均无 Commit，引擎需要在 Accept 后注册队首计时或由调度器查询截止时间。静默用例验证截止时间可查询及显式 Abort 后的资源回收。

### 组合验收

| 输入或场景 | 验收结果 |
|---|---|
| 102、100、102、103、101 | 交付 100–103 各一次，最终堆空 |
| 分片 2、0、2、1，完成后迟到片 | 一次占位、一次提交、一次交付，重复页逐次归还 |
| FFFFFFFE、0、FFFFFFFF、1 | 跨回绕连续交付，半圈输入单独返回歧义 |
| 同号重试、上一票据迟到撤销 | 新票据保持有效 |
| 四片投递两片，续投零受理后恢复 | 沿用原 SN 从第三片继续，额度与事务各结算一次 |
| 重复 Commit、重复批次确认、Adapter 分配失败 | 游标只随有效接管推进，失败批次引用完整 |
| FIN 早到、缺口超时、失败后仍有完整消息 | 正常结束交付至上界，失败在对应位置报错 |
| 关闭后迟到完成、旧计时器、延迟 ReleaseRx | 旧代资源各自结算，新会话游标保持原值 |
| 4 万连接、约 1000 活跃 | 分别记录空闲和活跃 RSS、堆峰值、持页字节、吞吐、CPU、P99 和 P999 |

联调构建和异常用例见仓库根目录下的 `test/ute/ordering/README.md`。
