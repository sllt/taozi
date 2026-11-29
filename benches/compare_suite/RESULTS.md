# Taozi Phase 4 (`P0.1`) 双模 12 场景性能基准与内存审计报告

## 1. 测试环境与方法论

- **硬件与 OS**：远端 Linux 测试机（Intel Xeon Platinum 8369B @ 2.70 GHz，14 GiB RAM），所有 Rust 与 Go 基准均通过 `taskset -c 0-3` 固定在 4 个核心运行（`worker_threads = 4` / `GOMAXPROCS = 4`）。
- **工具链与对比基线**：
  - `taozi v0.1.0`（Rust `1.98.0`，`opt-level = 3`, `lto = "thin"`, `codegen-units = 1`，全基准 crate `#![forbid(unsafe_code)]`）
  - `kameo v0.22.2`（bounded 邮箱 `4096`，与 Taozi 统一容量）
  - `ractor v0.16.6`（原生 unbounded 邮箱）
  - `Go Tao`（`github.com/sllt/tao/actor v0.4.0`，Go `1.27.3`，`GOMAXPROCS = 4`，bounded `4096`）
- **公平性设计（对抗审查修正后）**：
  - **吞吐与尾延迟全量测试使用原生 OS `System` 分配器**（不挂 `StatsAlloc`），彻底消除全局原子计数对高频堆分配基线（Kameo / Ractor）的跨核假共享惩罚。
  - **稳态堆分配审计（`alloc/op`）通过独立 Cargo feature `--features alloc-audit` 单独运行**，确保分配精确到 `0.0000` 的同时不污染吞吐数据。
  - 所有 Rust 基准均在 `tokio::spawn` worker 任务内驱动，消除 `rt.block_on` 主线程 futex 阻塞偏置，与 Go `main()` goroutine 处于同一公平起跑线。
  - `S01`/`S06`/`S07` 统一使用非阻塞快路径 + 满队异步背压（Taozi `send` -> `send_wait`，Kameo `try_send` -> `.await`）；`S10` 统一并发停机再统一等待；`S12` 每框架在独立进程中创建 100,000 个带 60s 挂起定时器的空闲 Actor 并等待 50 ms 稳定后读取 `/proc/self/status` `VmRSS` 增量。

---

## 2. 12 场景量化对比总表（原生 `System` 分配器，`taskset -c 0-3`）

| 场景 | 指标 | Taozi Tier A (`Shared`) | Taozi Tier B (`Pinned`) | Kameo `v0.22.2` | Ractor `v0.16.6` | Go `Tao v0.4.0` | 关键结论 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **S01 1P1C Tell** (`1M`, cap=4096) | 吞吐 | **8.68 M/s** (Closed)<br>5.85 M/s (Dyn SBO) | **9.92 M/s** (同核 10M)<br>2.17–10.8 M/s (跨核) | 3.03 M/s | 3.46 M/s | 8.22 M/s | Tier A 为 Kameo **2.86×**、Ractor **2.51×**，超越 Go Tao |
| **S02 1P1C Ask** (`200k`) | 吞吐 / `p50` / `p99` | **997.4 K/s** (Dyn, `680ns`/`3.67µs`)<br>899.2 K/s (Closed, `744ns`/`3.29µs`) | 265.3 K/s (跨核, `3.07µs`) | 808.3 K/s (`880ns`/`3.41µs`) | 1.33 M/s (`449ns`/`2.72µs`) | 651.1 K/s (`1137ns`/`4.87µs`) | Tier A 胜 Kameo **1.23×**、胜 Go Tao **1.53×**，且 **0.0000 alloc/op** |
| **S03 24B `String` Ask** (`100k`) | 吞吐 (SBO 零装箱) | **927.7 K/s** (Dyn 24B SBO) | — | 877.5 K/s | 1.24 M/s | 700.6 K/s | 24B `String` 全内联 **0.0000 alloc/op**，胜 Kameo & Go Tao |
| **S04 2-Actor PingPong** | 吞吐 | **3.46 M/s** (`500k` hops) | **14.67 M/s** (同核 10M)<br>2.65 M/s (跨核) | 1.30 M/s | 1.86 M/s | 3.84 M/s | Tier A **2.66×** Kameo；Tier B 同核 **11.3×** Kameo / **3.8×** Go Tao |
| **S05 Erlang ThreadRing** (`503` actors) | 吞吐 | **3.23 M/s** (`503k` hops) | **10.54 M/s** (同核 5.03M) | 1.07 M/s | 1.16 M/s | 3.56 M/s | Tier A **3.02×** Kameo；Tier B 同核 **9.85×** Kameo / **3.0×** Go Tao |
| **S06 4P1C Contended Fan-In** (`1M`) | 吞吐 | **3.95 M/s** | **4.20 M/s** (**仅 13 次唤醒!**) | 1.68 M/s | 3.23 M/s | 5.57 M/s | Tier B 跨核合并唤醒 **99.999%**；Tier A **2.35×** Kameo |
| **S07 1P16C Parallel Fan-Out** (`1M`) | 吞吐 | **5.96 M/s** | 1.48 M/s (4 Shards 跨核) | 3.49 M/s | 3.60 M/s | 8.02 M/s | Tier A **1.71×** Kameo、**1.66×** Ractor |
| **S08 4×4 Parallel Ask** (`400k`) | 吞吐 | 2.91 M/s | 980.4 K/s (4 Shards 跨核) | 3.80 M/s | 4.99 M/s | 1.11 M/s | Tier A **2.62×** Go Tao；注：per-actor Task 模型无共享 `idle_words` CAS 争用，但付出 4× 内存与 2–5 alloc/op 代价 |
| **S09 Proxy Forward** (`100k`) | 吞吐 | **663.7 K/s** (`try_forward`) | — | 467.4 K/s (`ctx.forward`) | 849.5 K/s (port cast) | 387.3 K/s (`Defer`) | `try_forward` **0.0000 alloc/op**，胜 Kameo **1.42×**、Go Tao **1.71×** |
| **S10 Spawn + Stop Churn** (`20k`) | 吞吐 | **307.9 K/s** (`65.0 ms`) | 66.6 K/s (`300.1 ms`) | 138.5 K/s (`144.4 ms`) | 221.5 K/s (`90.3 ms`) | 58.9 K/s (`339.4 ms`) | Tier A **2.22×** Kameo、**1.39×** Ractor、**5.23×** Go Tao |
| **S11 100k 宽监督树逆序停机** | 生成 / 严格逆序停机 | **119.8 ms / 115.5 ms** | — | — | — | — | **远低于 `< 500 ms` 验收门禁（4.3× 裕量）** |
| **S12 100k 空闲 Actor + 60s 定时器** | 生成 / `VmRSS` / 任务数 | **222.3 ms / 173.1 MiB (~1,814 B/actor) / 4 恒定任务** | — | 566.6 ms / 695.5 MiB (~7,293 B/actor) / 200,000 任务 | 636.2 ms / 790.9 MiB (~8,293 B/actor) / 200,000 任务 | 425.7 ms / 215.4 MiB (~2,258 B/actor) / 5 goroutines | 内存仅为 Kameo **1/4.0**、Ractor **1/4.57**，且比 Go Tao 省 **20%**、生成快 **1.9×** |

---

## 3. 稳态堆分配审计（`--features alloc-audit -- --only alloc-audit`）

| 场景 | Taozi Tier A Closed | Taozi Tier A Dyn SBO | Taozi Tier B Cross-Core | Kameo `v0.22.2` | Ractor `v0.16.6` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **S02 1P1C Ask (`u64`)** | **`0.0000 alloc/op`** (`1.01 M/s`) | **`0.0000 alloc/op`** (`920 K/s`) | **`0.0000 alloc/op`** (`272 K/s`) | `5.0000 alloc/op` (`731 K/s`) | `2.0000 alloc/op` (`1.17 M/s`) |
| **S03 24B `String` Ask** | — | **`0.0000 alloc/op`** (`1.04 M/s`) | — | `5.0000 alloc/op` (`783 K/s`) | `2.0000 alloc/op` (`1.21 M/s`) |
| **S09 Proxy Forward** | **`0.0000 alloc/op`** (`655 K/s`) | — | — | `7.0000 alloc/op` (`404 K/s`) | `3.0000 alloc/op` (`761 K/s`) |

---

## 4. 关键热路径调优演进与正确性门禁

1. **零堆分配闭环（`1.0322 -> 0.0000 alloc/op`）**：
   - 将 `Mailbox::BatchGuard` 由每 turn 堆分配 `VecDeque` 改造为栈内联 `[Option<MailboxItem<A>>; 16]` 固定数组（消除 `1.0000 alloc/op`）。
   - 为 `SharedExecutor` 与 `PinnedShardHandle::remote_ready` 引入预分配 `ArrayQueue(4096)` + `SegQueue` 溢出回退的 `FastQueue<T>`（消除 `SegQueue` `1/31 = 0.0322 alloc/op`）。
2. **Tier A 调度与跨核局部性调优**：
   - 缓存行填充 `#[repr(align(64))] WorkerShard`、执行器隔离的线程粘滞 `PREFERRED_SHARD`、多字 `SeqCst` 位图 `idle_words`/`stealable_words`（零跨核窃取扫描 L1 失效 + 完整 ARMv8.3/RISC-V Dekker 防丢唤醒）、延迟停滞监视器替代突发 `overflow_loop` 任务风暴、无克隆标量 `SyncTurnGuard`。
3. **Tier B 绑核层调优**：
   - 合并 `SHARD_TLS`（单次 TLS 查询 + `SlabEntry` 免虚表代次校验）、`ActorCtxState` 原地借用免 320B 拷贝、`remote_dirty`/`has_preserved` 零原子快路径、受 `LocalSet` 活跃任务数与时间预算保护的短暂自适应自旋（S04 同核 `8.19 -> 14.67 M/s`，跨核 `206 K/s -> 2.65 M/s`）。
4. **全量 6 道验证门禁实测记录（远端 Linux）**：
   - `cargo +1.98.0 test --workspace`：**59/59 通过**（含多 `ActorSystem` 隔离、`>64` Worker 多字位图、10 万监督树与 6/6 `trybuild` UI 测试）
   - `cargo +1.98.0 clippy --workspace --all-targets -- -D warnings` & `--cfg loom clippy`：**0 告警**
   - `RUSTFLAGS="--cfg loom" cargo +1.98.0 test --test loom_call_slot --test loom_scheduler --release`：**17/17 通过**（11 `loom_call_slot` + 6 `loom_scheduler`，含双通道只读检查 `loom_sched_state_two_channel_readonly_check_zero_lost_wakeups`）
   - `Miri` Stacked Borrows & Tree Borrows（`envelope::sbo`、`call::slot`）：**全量零 UB 零泄漏通过**

## 5. 复现命令（Linux 4 核 `taskset -c 0-3`）

```sh
cd benches/compare_suite
# 1. 无插桩原生分配器吞吐/延迟/100k 监督树
cargo +1.98.0 build --release
taskset -c 0-3 target/release/taozi-compare-suite

# 2. 独立进程 100,000 带定时器空闲 Actor 内存审计
taskset -c 0-3 target/release/taozi-compare-suite --only s12-taozi
taskset -c 0-3 target/release/taozi-compare-suite --only s12-kameo
taskset -c 0-3 target/release/taozi-compare-suite --only s12-ractor

# 3. 稳态 alloc/op 精确审计
cargo +1.98.0 build --release --features alloc-audit
taskset -c 0-3 target/release/taozi-compare-suite --only alloc-audit

# 4. Go Tao v0.4.0 同机对比
cd go_tao && go mod tidy
GOMAXPROCS=4 taskset -c 0-3 go run .
GOMAXPROCS=4 taskset -c 0-3 go run . --only s12
```
