# UTE-v11 设计冲突复核与保序去重接口对齐

**评审建议稿 · 面向 ProtocolEngine、保序去重、Adapter 和资源模块负责人**

建议保留 V1 环形序号和按需小根堆，对外采用 `IReorderWindow`。协议负责把分片组装成完整消息，保序窗口负责每条消息只按序交付一次，Adapter 接管连续批次后负责字节流读取。**最先需要定下的是部分投递后谁保留事务，以及哪个返回值允许推进交付序号。**

复核依据为《UTE-v11.pptx》第 1–10 页和 [dev_110 的 new_arch 目录](https://gitcode.com/lingxintongqu/ubscomm/tree/dev_110/docs/new_arch)。下表行号对应本次目录快照 `e88261db`。文中的建议接口、优先级和验收预期供联调评审使用，未做实现或性能验证。

| 简称 | 对照文件 | 重点位置 |
|---|---|---|
| TX | [txrx_设计与接口说明](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/txrx_设计与接口说明.md) | L10、45–49、126、134–146、159–163 |
| 顺序 | [UTE-v11保序与去重](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/UTE-v11保序与去重.md) | L22–33、50–93、113–116 |
| 流控 | [FlowControl 流控模块设计](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/FlowControl%20流控模块设计.md) | L47–52、64–69、104、242、352 |
| 接入 | [Adapter设计方案](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/Adapter设计方案.md) | L375–417、454 |
| 会话 | [连接管理与会话管理详细设计](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/bRPC-UB融合架构连接管理与会话管理详细设计.md) | L303–307、576、873 起 |
| 池 | [vJetty 接口与交互](https://gitcode.com/lingxintongqu/ubscomm/blob/dev_110/docs/new_arch/vJetty_UTE-v10_接口与交互.md) | §2.3、L67、85 |

## 1. 模块关系与版本范围

按 PPT 第 1、4 页重绘。图中实线表示调用，虚线表示回调。保序窗口由引擎调用，设备完成事件经工作线程回到引擎。

```mermaid
flowchart TB
    A[Adapter] -->|Send / ReleaseRx| E[ProtocolEngine]
    E -.->|OnRxBatch / OnWritable| A
    S[会话管理] -->|Open / Close| E
    E -.->|OnFatal| S
    E -->|Plan / Start / OnFrame / OnComplete| P[SendOps / SendReadOps / WriteOps]
    P -.->|Actions| E
    E -->|AllocSn / Commit| O[保序与去重]
    E -->|Acquire / Release| F[流量控制]
    F -.->|OnCreditAvailable| E
    E -->|Pin / Unpin| M[内存池]
    E -->|Acquire / Release| V[vJetty 池]
    V -.->|OnVJettyAvailable| E
    V -->|Attach| W[TX/RX 线程]
    W -->|Return / MarkFault| V
    W -.->|OnFrame / OnComplete / OnSqAvailable| E
    W -->|post / poll / rearm| U[UBP]
```

**一期验收建议以 TX L10、163 的纯 SEND 为准**，覆盖单帧 SMALL_DATA 和分片 SEND_FRAGMENT / SEND_DONE。PPT 第 2、5、7 页以 SEND+READ 展示跨模块时序，作为扩展契约验证。第 4 页的 WriteOps 列为后续能力。旧版 [0.7 对齐稿](txrx-0.7-ute-v11-interface-alignment.md) 的 dedicated 写环档 A 与新 WriteOps 分开管理，若仍需交付档 A，应单列兼容范围。

## 2. 冲突清单与处理建议

P0 影响接口联编、正确性或资源安全，建议联调前定稿。P1 需要明确配置或通过压力测试验证。括号内保留原截图编号。

| 编号 | 证据与判断 | 建议处理和主责 |
|---|---|---|
| P0-01（原 P1-3） | 顺序 L54 写 C+ LIST，L74、80–93 转为 V1 堆。PPT 未指定容器 | 保序统一 V1 小根堆，LIST、ARRAY 仅保留作对照 |
| P0-02 | TX L49 的 Accept、Fetch 与顺序 L113–116 的 OnMessage、PeekReady、Consume 不一致 | 保序和引擎统一 §4 接口，明确 Fetch 无消费副作用 |
| P0-03 | TX L142–143 和顺序 L58–74 均涉及分片状态。按片调用消息判重会丢合法续片 | 协议持有分片位图和暂存页，首次建组时只调用一次 Accept |
| P0-04 | PPT 第 2、5 页省略交付失败分支。顺序支持 Again，接入 L382–393 将 NoMemory 视为异常 | 引擎只在 Accepted 后 Consume，失败保留引用并收尾 |
| P0-05 | PPT 第 4、5 页与 TX L134–138 的 Pin、借用和序号分配顺序不同。TX 部分受理摘映射与流控 L352 整组续投冲突 | 引擎区分独立消息和同一分片组，执行 §3 的受理矩阵 |
| P0-06（原 P1-2） | TX L48、134、137 按 WR 和字节申请及退款，流控 L47–69 使用 slots、units 和完整 Grant。单帧计费也不同 | 流控定义凭证，引擎按最终批次申请，预检成功后按约定 UpdateWait |
| P0-07（原 P1-4） | TX L138 冻结未知结果，会话 L873 起描述对象引用，跨模块缺少设备停止访问的证明 | 会话与池保留旧代资源至排空或有效隔离，软件引用归零不能证明 DMA 结束 |
| P0-08 | TX L45、160 的 ReleaseRx(handle, transferred) 与接入 L385、415–417 的单参数释放不同 | 建议采用单句柄，记录所有权及释放方式，最后一个 BatchRef 只释放一次 |
| P0-09 | TX L159 过滤 flush 类事件，PPT 第 10 页要求旧代排空确认 | 工作线程分开处理业务回调和退役证据，按 UBP 语义确认哪些事件可计入排空 |
| P1-01（原 P1-7） | TX L134–135 已有预留租约复用，PPT 第 8 页有票据。两种资源交替不足时的公平性待测 | 池和流控联合验证预留过期、取消、反复竞争与控制帧进展 |
| P1-02（原 P1-1） | 流控 L104 默认 4096 × 4 KiB = 16 MiB，尚无证据证明吞吐受限 | READ 分别限制实际 WR 数和字节，压测 16、32、64、96 MiB，先核对硬件限制作用域 |
| P1-03（原 P1-6） | 会话 L576 校验 isBonding，未校验 enableShareJfr 相等 | 会话组确认共享 JFR 是否影响对端行为，按兼容矩阵允许组合或在握手时拒绝 |
| P1-04（原 P1-5） | PPT 第 5、9 页区分线程角色，TX L136 使用调用线程直投，池 L67 推荐 owner 提交 | 调度组明确提交权限和绑定门禁，验证少核、跨 NUMA、共享 JFC 和 SPSC 满队列 |

## 3. 发送时序与序号生效

PPT 第 4 页先 Pin、AllocSn、Start，再执行借用动作。TX L134–136 先取租约和提交许可，再分配 SN，Pin 可发生在 Start 内。建议沿用 TX 的提交门禁，允许 Start 内 Pin，避免强制拆分现有协议。此时 AllocSn 只预留序号，首次确定受理后 ConfirmSn。若准备阶段可提前 Pin，也要遵守相同回滚条件。

```mermaid
sequenceDiagram
    participant A as Adapter
    participant E as ProtocolEngine
    participant F as 流控
    participant V as vJetty 池与工作线程
    participant O as 保序窗口
    A->>E: Send
    E->>E: Plan 确定逻辑消息与批次
    opt 需要远端额度
        E->>F: Acquire
        F-->>E: Grant 或 WAIT
    end
    alt 流控 WAIT
        E-->>A: 零进展 EAGAIN
    else 额度就绪或免申请
        E->>V: Acquire 并检查 Attach
        alt 排队或绑定未完成
            E->>F: 归还本轮未用 Grant（如有）
            E-->>A: 零进展 EAGAIN
            V-->>E: 预留租约并确认绑定
            E-->>A: OnWritable
        else 提交许可有效
            E->>O: AllocSn
            E->>E: Start、准备引用、登记在途
            E->>V: PostWr
            V-->>E: 受理数与确定性
            E->>O: 按受理矩阵确认、撤销或冻结
        end
    end
```

| 结果 | 序号与资源处理 |
|---|---|
| 准备失败或确定零受理，且没有早先已投片 | 仅撤销当前未发布的尾部预留，释放本次引用和凭证。后续消息不得越过未决预留 |
| 同一消息 4 片受理 2 片 | 确认一次 SN，保留 4 slots、事务映射、续投游标和所需引用，从第 3 片继续。续投零受理也不回滚原 SN |
| 多条独立消息部分受理 | 保留已受理前缀。仅对可证明未受理的独立尾部按逆序撤销预留，按原凭证归还 |
| 全部受理 | 确认 SN，按协议等待完成。确认序号不等于释放资源 |
| outcomeUnknown | 优先于受理数判断。冻结原事务，不重发、不复用 SN，保留凭证和 Pin，触发 MarkFault 与 OnFatal |

向 Adapter 返回的正数只覆盖引擎已承担后续责任的连续字节前缀。若分片组整组接纳，首次投递前必须已持有整组数据。后续续投由引擎负责。

## 4. IReorderWindow 对齐稿

### 4.1 状态归属

| 模块 | 独占状态 | 对外动作 |
|---|---|---|
| 保序窗口 | TX 预留序号、RX 消息索引、就绪堆、交付游标、失败边界、空洞截止时间 | 判重、提交、查询连续前缀、确认消费 |
| ProtocolOps | 分片位图、片段偏移、重组长度、READ 进度、协议回执条件 | 产生 PostWr、SendFrame、Commit、Finish、Fail |
| ProtocolEngine | 事务映射、资源凭证、定时器、回调串行化 | 执行动作、调用窗口和 Adapter、协调收尾 |
| Adapter | 接收队列、IOBuf 引用、应用读取偏移 | 接纳整批、发布可读、最终 ReleaseRx |

### 4.2 建议签名

以下为 C++ 接口草案。沿用 TX 的命名，补充 ConfirmSn、Consume、Fail。SessionKey 表示会话身份与代际，可由已有唯一会话对象提供。TX 和 RX 独立维护方向状态。每个方向的状态变更由引擎串行化，跨线程完成先路由到原代。

```cpp
class IReorderWindow {
public:
    virtual ~IReorderWindow() = default;
    virtual int Init(const SessionKey&, const ReorderConfig&) = 0;
    virtual void Clear(const SessionKey&) = 0;

    virtual int AllocSn(const SessionKey&, uint32_t& sn) = 0;
    virtual void ConfirmSn(const SessionKey&, uint32_t sn) = 0;
    virtual void RollbackSn(const SessionKey&, uint32_t sn) = 0;

    virtual AcceptResult Accept(const SessionKey&, uint32_t sn,
                                uint64_t nowNs) = 0;
    virtual CommitResult Commit(const SessionKey&, uint32_t sn,
                                const RxView* views, size_t count,
                                uint64_t nowNs) = 0;
    virtual size_t Fetch(const SessionKey&, ReadyMessage* out,
                         size_t capacity) = 0;
    virtual void Consume(const SessionKey&, size_t messageCount) = 0;
    virtual void Fail(const SessionKey&, uint32_t sn, int error) = 0;
    virtual uint64_t GapDeadlineNs(const SessionKey&) const = 0;
};
```

| 原接口 → 建议接口 | 契约 |
|---|---|
| Reset → Clear | 停止新交付后清理窗口持有的引用。已移交 Adapter 的句柄可独立存活 |
| CancelSn → RollbackSn | 仅撤销本代未确认的尾部预留。ConfirmSn 对同一预留只生效一次 |
| OnMessage → Accept | 首次合法消息占位为 Pending。重复或过期只处理本次输入资源，不破坏已有状态。区分超窗、空洞超限、内存不足和关闭 |
| Commit | Pending → Ready。count 是一条消息的视图数，成功时窗口保存描述及有效引用，失败时调用方负责本次输入。重复提交不再入堆 |
| PeekReady → Fetch | 返回从交付游标开始的完整连续消息数，保留窗口引用。一个会话同一时刻只允许一批待确认交付 |
| Consume | 只推进本次 Fetch 已被 Adapter 接纳的消息数。与 iovec 数、字节数、WR 数分别计量 |
| Fail | 按序号空间记录最早失败边界，允许交付前面的连续数据，随后报错。清理后续数据时逐项结算 |
| CheckTimeout → GapDeadlineNs | 窗口给出最早空洞截止时间，引擎装定时器并在触发时复查代际、游标和截止时间。分片重组超时归协议 |

**V1 移植约束**。保留消息索引和惰性小根堆。顺序消息直接进入连续前缀，乱序完整消息按扩展逻辑序号入堆，补洞后连续出堆。32 位线序号按模数 `2^32` 展开，有效窗口小于 `2^31`，半圈歧义单独拒绝。堆键用稳定的扩展序号，避免移动游标改变堆内比较结果。旧代事件先核对会话归属，再解释 SN。旧版 [V1 移植计划](ute-v1-ordering-dedup-plan.md) 中的分片组装和应用读取偏移分别交给协议和 Adapter。

## 5. 接收、去重与资源所有权

### 5.1 分片与消息两级判重

```mermaid
flowchart TD
    A[合法数据片] --> B{已有分片组}
    B -->|否| C[Accept 消息占位]
    C -->|首次接纳| D[建立分片组]
    C -->|重复或过期| E[释放本次多余引用]
    B -->|是| F[核对元数据与分片位图]
    D --> F
    F -->|冲突| G[Fail 并收尾]
    F -->|重复| E
    F -->|新片| H{保存后是否完整}
    H -->|否| I[等待续片或重组超时]
    H -->|是| J[Commit 完整视图链]
```

沿用 TX L142–143 的协议组装路径。首达指第一个到达的合法分片，片号可以非零。按会话代际、方向和 SN 查找已有组。已有组先核对头部一致性，再用片号、偏移和长度判重。首次建组才调用 Accept。占位成功后若建组失败，必须进入明确失败处理，避免永久 Pending。

| SN=100 的输入 | 协议状态 | 窗口动作 |
|---|---|---|
| 片 2 | 建组，启动重组计时 | Accept 一次 |
| 片 0 | 保存有效片 | 仍为 Pending |
| 重复片 2 | 释放本次多余引用。若元数据冲突则报错 | 不改变原占位 |
| 片 1 | 校验完整覆盖，按 0、1、2 生成视图链 | Commit 一次，count=3 |
| 组已移除后迟到片 | 按协议决定是否补回执，不再建组 | 消息索引或已交付游标判重 |

补挂失败且 `pageOwned=false` 时，在接收回调内复制到可持有的缓冲并回挂原页。零拷贝路径保存描述及页引用，窗口不持有临时视图数组地址。

### 5.2 Commit、Finish、Fail 与交付

按 PPT 第 2、4、5、7 页展开 SEND+READ。图中 READ_DONE 的生成条件是所需 READ 全部完成且本地提交成功。若前序有空洞，回执仍可独立推进，具体以协议的完成定义为准。

```mermaid
sequenceDiagram
    participant T as 发送端引擎
    participant R as 接收端协议与引擎
    participant W as 工作线程与池
    participant O as 接收保序窗口
    participant A as Adapter
    T->>R: READ_OFFER
    R->>O: Accept
    R->>W: Acquire、Attach、提交 READ
    W-->>R: OnComplete（全部 READ 确定成功）
    R->>O: Commit 完整视图链
    O-->>R: 已保存
    par 协议回执
        R->>W: Acquire TX_CTRL、确认 Attach
        W-->>T: READ_DONE
        T->>T: Finish 并按条件结算
    and 顺序交付
        R->>O: Fetch
        opt 存在连续前缀
            R->>A: OnRxBatch
            alt Accepted
                A-->>R: 接管整批
                R->>O: Consume 消息数
                A->>R: 最后引用释放时 ReleaseRx
            else Closed / InvalidBatch / NoMemory
                A-->>R: 未接管
                R->>R: 保留引用，停止交付并收尾
            end
        end
    end
```

- **Commit** 使接收消息进入 Ready。SN 101 先完成时仍需等待 100。回执表达协议进度，不代表应用已经读取。
- **Finish** 结束发送事务。单帧看确定的本地 SEND 终态，分片看 SEND_DONE，READ 看 READ_DONE 或合法失败终态。远端回执先到时，本地仍在途的 WR 引用保留到对应完成。超时或 READ_ABORT 本身不能证明远端已停止访问。
- **Fail** 由引擎按方向处理。RX 的 102 失败时，100、101 可以交付，103、104 不能跨过 102。TX 失败单独结算，不能用同号 SN 修改本端 RX。

**北向接口建议**。引擎将多片视图链封装为接入文档的一份聚合 RxView，保留批内消息数和批次引用。Accepted 后窗口移交引用并 Consume。NoMemory 进入异常收尾，Closed 走关闭流程，InvalidBatch 报契约错误。应用短读只更新 Adapter 偏移。最终由独立于 fd 的释放句柄结算页和配额，避免池直还与 ReleaseRx 同时释放。等待票据在引擎内校验后再通知 OnWritable。

## 6. 流控、租约与故障退役

按 PPT 第 3、6、8–10 页，分开维护远端 Grant、本地 SQ 容量和 vJetty 租约。

| 路径 | 远端流控建议 | 本地资源条件 |
|---|---|---|
| SMALL_DATA ≤ 4064 B | 按流控 L47 绕过 Acquire | 本地 SQ、有效绑定、缓冲或 Pin |
| N 片 SEND | N slots、0 units，按整组申请，SEND_DONE 后归还一次 | 记录已投游标，按 WR 确定终态释放本地引用 |
| READ_OFFER | 每个 OFFER 取 1 slot，按独立 READ 长度分别向上取整至 4 KiB 单位 | READ 并发数、字节、授权和终态分别核算 |
| SEND_DONE、READ_DONE、READ_ABORT | 绕过业务 Grant | 独立 PendingCtrlReply、TX_CTRL、可用 SQ 和缓冲、有效 Attach |

1. **等待与重发**。流控 WAIT 不占新槽。池 QUEUED 时归还尚未使用的 Grant，保留票据。唤醒时校验会话代际、requestId、purpose、waitId、slotGen 和有效期，再沿用预留租约。关闭时撤票，迟到回调不能恢复旧请求。
2. **控制回执进展**。票据只保证有槽归还后的定向唤醒。若所有业务槽都等待回执才能释放，仍会形成循环等待。需提供可用的控制提交资源或可证明独立的归还路径。受阻时保留队首，通过资源事件或定时器续发，超时上报 ACK_TIMEOUT。
3. **正常与故障退役**。Release 结束借用，Return 需要完成排空。共享 JFR 最后一条订阅退出后才撤页退役。故障走 MarkFault，旧代 CQE 和有效 flush 证据仅结算旧代。恢复后以新 slotGen 重新 Attach。设备访问仍不确定时保留隔离资源并告警。

## 7. 组合验收与评审决策

| 用例 | 注入条件 | 通过标准 |
|---|---|---|
| 01–04 顺序与重复 | 顺序、3/2/1/4、提交前重复、消费后重复 | 每条只交付一次，补洞后连续释放 |
| 05–06 分片 | 2/0/1、2/0/2/1、同片不同长度 | 合法输入只建组和提交一次，冲突输入报错，引用平衡 |
| 07–08 混合协议扩展 | SEND、READ、SEND，后发先完成 | 按逻辑 SN 交付，回执不被应用持有引用阻塞 |
| 09 回绕 | FFFFFFFE、FFFFFFFF、0、1 乱序，另测半圈距离 | 跨零连续交付，歧义距离不入堆 |
| 10–12 提交结果 | 明确零受理、4 片受理 2 片、未知结果且受理数为零 | 分别回滚、续投第 3 片、冻结。原映射和额度无泄漏或双退 |
| 13–15 窗口异常 | 重复 Commit、缺口超时、102 失败后 103 就绪 | 无重复交付，超时可观察，失败处停止且无伪 EOF |
| 16–17 接入所有权 | NoMemory、短读、Consume 后长时间持有 IOBuf | 未接管不推进，已接管可继续交付，最终释放一次 |
| 18–19 退役竞争 | Close 与 Commit 并发，旧代完成、定时器和唤醒迟到 | 新代不受影响，旧代资源归还或可追踪隔离 |
| 20 容量 | 4 万连接、约 1000 活跃，变更乱序深度 | 记录空闲单连接开销、堆峰值、RSS、CPU、吞吐和 P99/P999 |
| 21 控制进展 | 池满、业务等待 DONE、无新包、控制 SQ 暂满 | 恢复后控制队首主动续发，无循环等待，永久故障可观测 |
| 22 双资源与共享队列 | Grant 与租约交替不足、票据过期、共享 JFR 关闭一条连接 | 预留不被抢占，无重复授予，其他连接继续收发 |

**建议会上逐项确认**

- [ ] 保序组统一 V1 堆，确认 32 位 SN、会话代际和串行化责任。
- [ ] 协议组负责分片与回执，确认部分受理保留整组、原 SN 和事务映射。
- [ ] 引擎组确认 ConfirmSn、Consume、Fail 的调用点及 Fetch 返回单位。
- [ ] Adapter 组确认整批 Accepted、单句柄 ReleaseRx 和失败收尾。
- [ ] 流控、池和调度组确认计费表、控制回执独立进展条件及旧代排空证据。
