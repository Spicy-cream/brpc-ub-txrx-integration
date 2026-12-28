# UTE 保序与去重 · C++17 独立实现

[开发计划](../ute-v1-ordering-dedup-plan.md) · [接口](ordering.h) · [实现](ordering.cpp) · [测试](test.cpp)

本目录提供独立库和 [V2 收发适配与差分测试](v2/README.md)。二者共享环形距离和小根堆连续发布算法。独立库默认使用 V2 的 23 位线序号。V2 适配层直接复用 DataSlot，运行时通过 `UBS_RX_QUEUE_TYPE=heap` 启用。

## 构建与测试

在本目录运行以下命令。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure

g++ -std=c++17 -Wall -Wextra -Werror -O1 -g -no-pie \
    -fsanitize=address,undefined ordering.cpp test.cpp -o /tmp/ute-order-test
/tmp/ute-order-test
```

## 调用约定

每个会话代际、传输方向各用一个实例。所有 RX 操作、超时和关闭在同一执行上下文串行运行。异步回调按原 Key 路由，禁止在释放引用时重入实例。新代际创建新实例。

### 发送

在 V2 的 `PostWithSequence` 位置使用唯一序号源。若保留现有 `seq_gen_`，只接入 Receiver。使用 Sender 时，Reserve 返回带尝试编号的票据，线上发送 `ticket.key.sn % modulus`。确认零受理用 NoneAccepted，至少接纳一片用 Accepted，执行结果未知用 Unknown 冻结发送。部分受理后由协议持有原票据和整组数据，沿用原 SN 续投剩余片。发送回执与序号复用独立。

### 单消息与异步 READ

```cpp
auto admission = rx.Begin(frame);
if (admission.status == ute::Status::Ok) {
    // 唯一允许启动 READ 的分支。操作上下文保存完整 Key。
    start_read(*admission.key);
}
// 最后一个有效完成到达，全部 WR 已终结且正文完整。
auto result = rx.Commit(operation.key, std::move(payload), now_ns);
```

- Begin 输入已解析的数据帧，探测、流控与回执帧由协议旁路。V1 使用 Config{ute::V1}，跳过全 1 保留值。V2 使用默认 Config。传入的 wire 只含序号字段。
- Duplicate 代表同一在途或乱序记录，Stale 包括已发布、旧代际、反方向及超半窗的输入。两者都跳过重复操作。identity 使用同一消息稳定的协议元数据标识。协议层负责校验原始描述符和来源。
- Commit 用于完整单消息。多块 READ 用 CommitChain 提交整条块链。它过滤零长块，校验累计长度，移动描述符并保留正文引用。用 View::Size() 和 At(i) 统一遍历普通消息、分片与块链。Part.owner 保持 data 指向的不可变区间有效，长度由协议层预先校验。
- 多片直推直接调用 Fragment，片号从 0 开始，支持 2～3 片，按片号拼接。重复片核对内容，冲突固定失败边界。Fragment 返回 Ok 表示接收本片，是否可交付查询 Front。
- 协议失败调用 Fail。已完整提交的消息保持提交结果。失败点之前仍可补洞和消费。超时或关闭释放模块引用，设备访问所需的引用由协议层单独持有。

### 交付与资源

`[Cursor(), Expected())` 是连续可读区间。Front 返回的 View 以 offset 表示整条消息已消费的字节数。ReadV 复制后按实际字节调用 Consume(key, offset, bytes)，过期 offset 返回 Stale。Push 在消息边界调用 Batch(limit)，上层 Again 时保留游标，Ok 时调用 AcceptBatch(batch.front().key, batch.size())。同一时刻只允许一批待确认。View 中的共享引用可跨越 Consume 和 Close。

Fin 接收独占末端的完整 SN。只有前缀消费完毕才返回 Eof。CheckTimeout 由外部定时器调用，检查完整乱序消息等待缺口的时长，0 表示关闭超时。仅有未完成 READ、缺片或 FIN 缺口时，协议层负责超时并调用 Fail。

## 实现取舍和验证范围

- 完整 SN 作为堆键，堆中只有完整乱序消息。首次乱序分配堆，排空后释放超过 64 项的容量。哈希表同时保存处理中、乱序及待消费记录，顺序路径仍有节点分配。Batch 创建快照时分配向量，分配异常由调用方处理，消费位置保持不变。
- 默认容量 1024、最大缺口 1023。按相对消费位置的跨度限额，给前序消息保留位置。Again 表示未接纳，调用方保留数据并重试。超最大缺口触发 Fault。协议须确保同代际旧包存活期短于序号判别窗口，纯短 SN 无法识别跨整圈重放。
- 测试覆盖票据、短读、整批确认、乱序分片、冲突、旧代际、超时、失败及 FIN。Replay 在 V1、V2、模数 257 和 UTE 32 位序号上分别执行 500 组 × 128 条消息，以独立布尔数组计算连续前缀，每步对照 Expected 并逐条核对载荷。测试包含跨回绕乱序与重复登记。
- V2 适配使用原有 Block、READ 和信用生命周期，省去 DataSlot 到 Part 的转换。真实 CQE/ACK 时序和 4 万连接下的内存及延迟仍需集群验证。
