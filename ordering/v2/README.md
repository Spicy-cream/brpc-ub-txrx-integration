# 第二版 · ubscomm 收发路径接入

基线为 ubscomm V1 `2ce376fe` 和 V2 `a6266433`。本目录提交新增代码、适配脚本和测试。脚本读取本地源码快照，核对替换位置及数量，在新目录生成可编译的 V2 源码，保留原始工作树。

## 一键验证

在本目录执行，三个路径依次指向两版 ubscomm 根目录及尚未创建的输出目录。环境需要 Linux、Python 3、CMake、GCC 和 pthread。

```bash
bash verify.sh /path/to/ubscomm-v1 /path/to/ubscomm-v2 /tmp/ute-run-01
```

验证脚本构建静态库与动态库，链接真实槽池测试，运行队列差分、微基准、ASan/UBSan 差分和独立库 CTest。原始结果保存在输出目录的 comparison.log，编译产物位于 build/csrc。仅生成集成源码时可单独执行下列命令。

```bash
python3 stage.py /path/to/ubscomm-v2 /tmp/ute-staged
```

集群测试时使用生成的库，确认进程实际加载的路径和启动配置。分别以 `UBS_RX_QUEUE_TYPE=list`、`array`、`heap` 启动两端相同负载。默认值仍为 list。回退队列选择只需切回 list 并重启。完整回退需换回原版库，因为三个模式共享接收序号过滤和全内联 COMPOSE 通知修正。

## 实现与所有权

| V2 位置 | 变化 |
|---|---|
| urma_setting.h / .cpp | 新增 HEAP 枚举、配置解析和配置显示 |
| tx_rx/urma_data_rx_slot.h / .cpp | SlotQueue 增加 Claim 和 Publish，工厂按配置创建 HeapSlotQueue。接口布局改变，需重新编译所有依赖 |
| tx_rx/urma_data_rx_ops.cpp | ProcessDataReached 按 23 位环形距离排除旧消息及半窗歧义。先占槽再启动 READ。重复消息只归还本次接收资源 |
| 同文件三处发布点 | 普通消息、末批 READ 完成、全内联 COMPOSE 调用 Publish。全内联 COMPOSE 按消费游标判断是否通知 |
| tx_rx/urma_data_tx_ops.h | PostWithSequence 通过 PostOne 在成功后推进原 seq_gen_，沿用 V2 单写者和原投递返回约定 |

HEAP 复用 64 B DataSlot 的 next 建立按需扩容的散列表。即使首个请求仍处于 IDLE 初始化阶段，重复 Claim 也无法再次取得写权限。池中节点按连接复用，销毁时归还。乱序消息在占槽时预留堆容量，完成路径只把完整 SN 入堆。补洞时通过共享的 PublishReady 连续出堆。Find 对读者隐藏缺口之后的 DATA_READY，保留 READING 和 PARKED 可见性。

协议继续负责 WR、ACK、流控和块引用。生产路径复用 V2 的短读偏移及异常收尾；独立 Receiver 的分片、FIN、Fail 和超时 API 没有整体接入 V2 线协议。槽位指针离开锁后的有效性沿用原 V2 约定，ReleaseAll 在所有使用者退出后调用。旧代际 CQE 路由仍依赖原会话层。

## 本地验证记录

- WSL Ubuntu、GCC 13。启用 URMA dlopen，构建 libubsocket.a 与 libubsocket.so。上游 urma_data_tx_plan_executor.cpp 第 488、664 行仍报告 ComposeEncodeCtx::prev 缺少显式初始化。
- smoke.cpp 链接实际 V2 静态库，使用真实工厂与 UrmaDataSlotPool。每批 128 条逆序输入，总计 65,536 条，验证重复占槽、缺口隐藏、连续发布和按序回收。
- compare.py 从本地快照读取 V1 原队列、FastHeap、环形序号和侵入式队列，以及 V2 原 DataSlot、LIST、ARRAY 和工厂。测试替换 SDK 类型、内存分配和设备回收，逐次核对 V1、独立 Receiver 和 HEAP 的可读前缀。顺序、逆序、随机共 38,400 条，每条额外重复一次。另测 8 线程并发占槽、PARKED、取消和投递失败。普通构建和 ASan/UBSan 均通过。
- 独立库以 -Wall -Wextra -Werror 构建，CTest 通过，覆盖 192,000 条回放消息。

### 单线程队列微基准

固定种子生成每批的排列，先批量 Claim 和 Publish，再按序 Find 和 Retire。每组 65,536 条。下表为一次 GCC -O3 的平均纳秒数，包含队列操作，不包含设备收发或真实资源结算。

| 批宽 | LIST | ARRAY | HEAP |
|---:|---:|---:|---:|
| 1 | 29.2 | 6.1 | 58.3 |
| 16 | 28.4 | 5.7 | 58.3 |
| 128 | 71.0 | 6.3 | 64.6 |
| 1024 | 1187.0 | 6.4 | 74.3 |

顺序场景 HEAP 比 LIST 慢，深乱序下 LIST 插入成本增加。ARRAY 在本次各组最快，固定分配的内存代价要结合连接规模评估。切换默认值前还需对比 4 万连接、1000 活跃时的 RSS、CPU、P99/P999 和错误率，并在真实 URMA 路径验证并发完成、关闭、故障及重复回执。
