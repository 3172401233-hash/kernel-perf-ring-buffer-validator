# 采样环缓冲设计与校验

本包用纯 Python 建模 perf 风格采样路径的正确性边界：NMI 生产者写入每类
事件独立的有界 ring，消费者按窗口排空，样本经身份解析、跨 CPU 时间线合并
后折叠为火焰图。所有丢失路径都显式记账，窗口可自证完整。

## 故障模式与对应机制

### 1. 高频回绕 + 读取期间 NMI 继续写入

- `perfbuf/ring.py` 是固定容量 SPSC 环，物理内存恒为
  `capacity * slot_bytes`，与回绕次数无关。
- 每次 `produce()` 都消费一个单调递增序列号，即使记录被丢弃也不跳号，
  消费者因此可以用序列号缺口证明丢失，而不是猜测。
- 两种回绕策略：
  - `drop`（对应 `PERF_RECORD_LOST`）：环满时拒绝写入并记 `RING_DROP`；
  - `overwrite`（flight recorder）：驱逐最旧未读记录并记 `RING_OVERWRITE`。
- 每条记录带 CRC32 校验和，校验和在记录发布时最后写入，模拟 NMI 写者的
  内存屏障。消费者读到撕裂槽时记 `TORN_READ` 并跳过，绝不把半条记录并入
  输出。
- `RingBuffer.reconcile()` 强制
  `produced == consumed + dropped + overwritten + torn + unconsumed`。
- `perfbuf/simulation.py` 用可重放的确定性交错脚本与随机 fuzz 复现
  “消费者读、NMI 同时写”，`tests/test_threading_stress.py` 再用真实线程
  压力验证不变量。

### 2. PID/TID 复用导致旧调用栈错配

- `perfbuf/identity.py` 为每个进程/线程分配单调、永不复用的 token。
  样本携带创建时刻观察到的 token；解析时只有 token 仍匹配才归属成功。
- PID 被回收时整数相同、token 不同：旧 token 解析为 `PID_REUSED` /
  `PROCESS_DEAD`，旧栈进入 `UNRESOLVED_IDENTITY` 账本，不会落到新进程。
- 火焰图折叠键包含唯一 token（`pid=<n>tok=<token>;...`），同一 PID 的
  不同代次天然分离，杜绝火焰图漂移。
- 进程表、线程表均有硬上限；死亡条目按 LRU 驱逐，满表且无死亡条目时抛
  `RegistryCapacityError` 而不是无界增长。

### 3. 跨 CPU 时间戳乱序

- `perfbuf/timeline.py` 用最小堆按 `(timestamp, 插入序号)` 合并多 CPU。
- 重排窗口 `reorder_window_ns` 内的乱序正常排序（计 `reordered`）；
  一旦水位线发布，更晚到达且低于水位线的样本判 `LATE_OUT_OF_WINDOW` 并
  记账，而不是插入已发布区间。
- 时间线只接受当前采样代次（generation），跨代次样本记
  `STALE_GENERATION` 拒绝，新代次不继承旧代次栈。
- 缓冲条目受 `max_timeline_buffered` 硬约束。
- 窗口关闭时 `flush()` 排空重排窗口，保证窗口账覆盖全部在途样本。

### 4. 内存真实上限

`perfbuf/budget.py` 汇总五类内存并可强制总预算：

| 类别 | 上限来源 |
| --- | --- |
| ring 页 | 每事件 `capacity * slot_bytes` |
| 未消费记录 | 各环 `unconsumed * RECORD_BYTES` |
| 进程/线程映射 | `max_processes` / `max_threads` 条目成本 |
| 符号与 mmap | `max_symbols`、每进程 `max_mmap_per_process` LRU |
| 时间线缓冲 | `max_timeline_buffered * RECORD_BYTES` |

超预算时 `MemoryBudgetExceeded` 在窗口报告处抛出；各结构独立的硬上限断言
始终成立。

### 5. 未受影响事件保持采集

采集器为每个事件类型维护独立 ring，单类事件洪泛只消耗自身容量。
`test_event_isolation_keeps_unaffected_events_collecting` 验证 cpu-clock
洪泛时 sched 事件零丢失。

## 窗口报告对账

`WindowReport` 给出每类事件的窗口增量（produced/consumed/dropped/
overwritten/torn/sequence_gaps/unresolved）、读写游标、未消费数、全部
`LossEvent`、内存快照与火焰图折叠结果。`complete=True` 仅在所有环的
序列号对账闭合且未超内存预算时成立——丢失可以存在，但绝不静默。

## 性能 SLA

`perfbuf/benchmark.py` 在同一确定性业务负载下对比基线与采样路径，取多次
试验中位数（含预热）：

- 采样吞吐 >= 基线 80%；
- 业务 P99 <= 基线 1.10 倍。

约 1% 采样率下实测吞吐比约 0.98、P99 比约 1.0。高压采样率测试只验证
“丢失被诚实计数”，不要求满足 SLA。
