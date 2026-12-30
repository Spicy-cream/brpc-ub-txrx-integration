# UTE 保序窗口与 TX/RX 联调

基线为 [dev_110 ce268f2a](https://gitcode.com/lingxintongqu/ubscomm/commit/ce268f2a94a9114c4308b4a46e8d26fc82bd0789)。直接使用该版本内的 TX/RX、线协议和回归夹具。

## 构建

Linux、C++17、CMake、GoogleTest。在本仓库根目录执行，设置 UTE_TXRX_ROOT 指向上述 ubscomm 源码根目录。

```sh
: "${UTE_TXRX_ROOT:?set UTE_TXRX_ROOT to the dev_110 checkout}"
cmake -S test/ute/ordering -B build/link \
  -DUTE_TXRX_ROOT="$UTE_TXRX_ROOT" -DUTE_REQUIRE_TXRX=ON \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror"
cmake --build build/link -j4
ctest --test-dir build/link --output-on-failure
ctest --test-dir build/link -R ordering_loopback --repeat until-fail:30

cmake -S test/ute/ordering -B build/link-san \
  -DUTE_TXRX_ROOT="$UTE_TXRX_ROOT" -DUTE_REQUIRE_TXRX=ON \
  -DCMAKE_BUILD_TYPE=Debug \
  -DUBS_ENABLE_ASAN=ON -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror"
cmake --build build/link-san -j4
ASAN_OPTIONS=detect_leaks=1 ctest --test-dir build/link-san --output-on-failure
```

`UTE_REQUIRE_TXRX=ON` 会检查外部契约和测试夹具，缺失时配置失败。仅运行原有独立窗口测试时可省略两个 UTE 参数。当前 dev_110 用 glob 编译源文件，缺少 TX/RX 契约时适配实现为空翻译单元。

## 接入

在创建 ProtocolEngine 的位置注入 [MakeTxRxReorder](../../../src/ute/ordering/txrx_reorder.h)。窗口生命周期覆盖引擎和所有回调。

```cpp
auto window = ock::ute::ordering::MakeTxRxReorder(config.maxFragGroups, 1);
deps.reorderWindow = window.get();
ock::ute::txrx::ProtocolEngine engine(config, deps);
```

- 每个引擎共用一个实例，内部按 SessionId 分成 64 个加锁分区。初始 SN 默认 1，与基线测试夹具一致。双端使用相同起点。当前接口只携带 ID，复用前由引擎排空旧代回调。Open 完成后再开始 I/O。
- 同会话串行执行发送的分配和提交决策。AllocSn 立即推进，RollbackSn 仅撤销最后一次有效分配。接口没有 attempt，同号重新分配后无法区分迟到的旧撤销。已接管分片的续投和结果不确定的故障处理归协议。
- 原生收发按 24 位 IMM 展开，保留控制值 0xFFFFFF，业务序号从 0xFFFFFE 回到 0。独立窗口保留 32 位序号，先占位判重，再按完整消息发布。Commit 返回 void，Accept 预留原生 RxView 数组和乱序堆空间。超前越窗向引擎返回 GAP_EXCEEDED，历史消息返回 OUT_OF_WINDOW。非法提交通过过期的空洞截止时间交给引擎收尾。
- Fetch 消费视图，分批时保存片内索引，完整输出一个 SN 后推进交付游标。视图的 flags、msgSeq、releaseHandle 和 memToken 原样传递。窗口只销毁描述符，协议的 rxHolds_ 负责页和额度。缺失和 Pending 队首共用截止时间，协议另行管理重组计时。
- 旧版独立窗口继续提供票据和两阶段交付，用于独立库及兼容测试。原生入口直接实现 txrx::IReorderWindow，与旧窗口共用 V1 PublishReady。

## 验证范围

| CTest 项目 | 运行内容 |
|---|---|
| reorder_window_test | 独立窗口的票据、超时、乱序与重放测试 |
| upstream_regressions | 运行基线自带回归，保留其 FakeReorder |
| ordering_loopback | 复用外部测试夹具，重新构造真实 ProtocolEngine 并注入本模块。两个引擎交换实际编码帧，模拟设备投递和完成，校验正文、乱序、重复、24 位业务序号回绕、分片续投、回执、超时、关闭和句柄结算。另测三个并发会话及同分区竞争 |

回环使用主干的 ProtocolEngine、VJettyRefFacade、流控和内存池。设备投递、段注册、流控 Session、时钟和上层接收端使用测试替身。真实 URMA 设备、多机 RPC、Adapter PR 和系统级吞吐时延需单独验证。

## 异常回归

- CrossJetty 让两个竞争会话借走已归还的槽位，验证同一会话先后使用三条不同队列，再借回第一条队列。通过真实 ProtocolEngine 发送四条消息，注入乱序、跨队列重复和迟到帧，检查交付序号、正文、页归还、空闲槽数和引用计数下溢。
- WireBoundary 检查保留码、末位撤销、回绕后迟到帧和窗口上界。Loopback 保留实际 IMM，验证跨回绕的分片续投与回执。
- 超前 Pending 首次占位即计时。重复片不延期，已就绪但尚未取走的数据不触发超时。独立窗口另测同号重试的迟到票据和超时后迟到提交。
- 同一 SN 的总片数从 2 变为 3。后续完整消息先到或后到时，队首保持最早截止时间，超时只触发一次 GAP_TIMEOUT，检查零越序和零残留页。
- 全程没有完整消息时，独立窗口执行 CheckTimeout。当前引擎仅在 Commit 后刷新计时器，原生测试检查截止时间并显式 Abort。
- UBS_ENABLE_ASAN 同时开启 ASan 和 UBSan。UBS_ENABLE_TSAN 使用独立构建目录。两者互斥，覆盖窗口、引擎和测试程序。
