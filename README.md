# brpc-ub-txrx-integration

## UTE 保序与去重

[接口](src/ute/ordering/i_reorder_window.h) · [实现](src/ute/ordering/reorder_window.cpp) · [测试](test/ute/ordering/reorder_window_test.cpp) · [设计](ute-ordering-dedup-design.md)

本版基于 [ubscomm dev_110 42ba12ec](https://gitcode.com/lingxintongqu/ubscomm/commit/42ba12ec13b2346b195c375f23402e90126d035f)。该快照的 src/ute、src/adapter、src/infra 仅有 BUILD.bazel。这里提供可独立构建的 C++17 模块与 GoogleTest 测试。保留上游目录布局，向该快照复制 src/ute/ordering 和 test/ute/ordering 两个子目录即可。上游 //src/ute:ute 通过 glob 收录生产文件。测试采用以下子目录入口，依赖 CMake、GTest 和 Linux iovec。

```sh
cmake -S test/ute/ordering -B build/native -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror"
cmake --build build/native -j4
ctest --test-dir build/native --output-on-failure

cmake -S test/ute/ordering -B build/san -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize-recover=all -fno-pie -no-pie"
cmake --build build/san -j4
ASAN_OPTIONS=detect_leaks=1 ctest --test-dir build/san --output-on-failure
```

在本私仓根目录将上述 -S 参数换为 ordering，使用独立构建目录，即可回归旧库。两套实现共用 [V1 小根堆发布逻辑](src/ute/ordering/ute_sequence.h)。

### 引擎接入约定

1. 每个会话代际创建一个 `ock::ute::ordering::MakeReorderWindow()` 对象。Init 和 Clear 独占执行，同方向调用串行。异步回调持有原代对象和 Key，禁止只靠可复用 ID 重新查找。默认 gapNs 为 0，启用空洞检测时传入协商的窗口容量及纳秒超时。
2. AllocSn 返回完整票据。线头写入 key.sn 低 32 位。协议完整接管软件排队责任或首次确定受理时 ConfirmSn。零接管且明确未投递才 RollbackSn。结果未知时 Freeze，外层负责隔离。部分受理后续片继续使用原 SN。
3. Accept 仅在首次建组时执行。协议负责 Pending 重组超时，Commit 使用 Accept 返回的扩展 Key。仅限同步且已绑定原代对象时使用 SessionId 与扩展 SN 的重载。超窗或内存不足交由引擎处理，无法恢复时报告会话错误。FIN 上界相对 deliver 最多领先一个窗口。
4. RxView 的 handle 持有正文，Commit 复制 iovec 描述和共享引用。Fetch 返回的消息可以被 Adapter 保留。回调 Accepted 后按消息数整批 Consume。未接管时窗口保留原批，关闭时 Clear，独立引用随最后一个 owner 释放。引擎将上层 ReleaseRx 接到实际的页归还逻辑。协议独立管理设备在途引用。
5. 定时器按 GapDeadlineNs 安排，触发时 CheckTimeout 复查。Fail 允许交付失败点之前的前缀。与未确认批次相交时返回 Busy，由引擎串行完成当前回调后处理错误。Fin、Fail 等返回 Fault 时由引擎处理异常。

本次在 Ubuntu WSL、GCC 13.3、GTest 1.14 下验证了 Release 和 ASan/UBSan。原生测试覆盖 32768 条乱序消息及 40000 个会话中 1000 个活跃窗口。旧库按四种模数回放 256000 条。真实引擎、Bazel 全仓构建、硬件 RPC 与吞吐时延仍需在对应环境联调。
