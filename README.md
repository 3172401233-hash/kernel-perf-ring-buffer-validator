# kernel-perf-ring-buffer-validator

Starting snapshot for the kernel perf ring-buffer task.

## 目标

构建一个有界、可对账的性能采样管道，解决四类问题：

- ring 高频回绕、NMI 与消费者并发时，丢失/覆盖/读取进度必须准确反映，
  丢样本不静默；
- PID/TID 复用不得把旧调用栈归到新进程；
- 跨 CPU 时间戳在同一采样代次内有序，火焰图不漂移；
- ring 页、未消费记录、进程映射、符号状态内存有真实硬上限，且采样开销
  满足 P99 增幅 ≤10%、吞吐 ≥基线 80%。

## 布局

- `perfbuf/ring.py` — 有界 SPSC ring，drop/overwrite 策略、序列号、CRC 防撕裂
- `perfbuf/identity.py` — 进程/线程 token 身份表，防 PID/TID 复用错配
- `perfbuf/symbols.py` — 有界 LRU mmap 与符号缓存
- `perfbuf/timeline.py` — 跨 CPU 重排窗口、迟到与跨代次记账
- `perfbuf/collector.py` — 按事件隔离的采集器、窗口对账、火焰图折叠
- `perfbuf/budget.py` — 内存预算
- `perfbuf/simulation.py` — 确定性 NMI/消费者交错驱动器与 fuzz
- `perfbuf/benchmark.py` — 吞吐与 P99 SLA 基准
- `demo.py` — 端到端场景演示
- `tests/` — 101 个测试（含 fuzz、真实线程压力、SLA）
- `docs/DESIGN.md` — 故障模式与机制对照

## 运行

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest tests/ -q
.venv/bin/python demo.py
```
