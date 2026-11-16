# 架构与执行流程

## 模块一：模块布局

```text
crates/data-downloader-cli/src/
    bin/dukascopy.rs    入口：tracing、clap、调用 core
    dukascopy.rs        -c/--config、--allow-missing
crates/dukascopy-core/src/
    lib.rs        公开 API 门面（统一 re-export）
    error.rs      AppError + 错误链
    config/
        mod.rs        RawConfig → AppConfig、校验、区间归一
        bucket.rs     BucketKey、buckets_between、last_closed_day
        symbol.rs     Symbol
        timeframe.rs  Timeframe
        price_type.rs PriceType
        range.rs      DEFAULT_START、MAX_RANGE_DAYS
    app/
        mod.rs        编排：JoinSet、运行锁、信号、本地扫描
        pair.rs       单个 symbol × timeframe
        build_urls.rs ① 生成 URL / 相对路径 / BucketKey
        build_download_tasks.rs ② 剔除缓存并绑定目标路径
        download/     ③ 下载、统计、熔断、缺失分析
            mod.rs    公开门面：DownloadTask / DownloadGate / DownloadOptions / DownloadStats
            task.rs   DownloadTask：私有字段 + 构造器
            gate.rs   DownloadGate：并发上限与许可池
            stream.rs 单文件流式落盘、LZMA 头与 Content-Length 校验
            run.rs    批次编排、探针、熔断
            ratio.rs  区间缺失判据
            missing.rs 连续缺失段分析
crates/dd-common/src/  重试、HTTP client、原子落盘、扫描、运行锁、信号
```

```bash
cargo nextest run -p dukascopy-core
```

## 模块二：执行流程

1. 注册 SIGINT / SIGTERM（先于取锁）。
2. 读取并校验配置，计算 `start..=end`（纯算术，先于 I/O）。
3. 获取 `{output_dir}/dukascopy` 独占运行锁。
4. 扫描本地缓存，创建全局下载闸门 `DownloadGate(concurrency)`。
5. 以最多 32 个在途任务调度符号 × 周期组合。

```text
main
  └─ app::run_with
     ├─ termination_signal        SIGINT / SIGTERM (dd-common)
     ├─ AppConfig::load           spawn_blocking
     ├─ RunLock::acquire          {output_dir}/dukascopy/.cache/dukascopy.lock
     └─ select! { run_pipeline | 信号 }
        ├─ effective_range
        ├─ build_client           dd-common, 支持代理
        ├─ scan_local_files       dd-common, 清理 .tmp / 空 .bi5
        ├─ DownloadGate::new(concurrency)
        └─ JoinSet(≤32 pairs)
             └─ run_pair
                 ├─ 跳过未闭合桶
                 ├─ build_download_tasks
                 └─ run_downloads
```

## 模块三：并发模型

- `concurrency` 是整个 run 的在途下载上限，不是每个 pair 一份。
- 配置值只是请求：启动时按 `dd_common::limits` 的 `RLIMIT_NOFILE` 上限裁剪
  （每个在途下载占 socket + 临时文件 2 个 fd），收紧时打 WARN。
- `DownloadGate` 同时持有上限和许可池，`run_downloads` 不再单独接收 `concurrency` 与 `Semaphore`，两者不可能不一致。
- 每个 pair 先单独下载第一个文件作为探针；传输失败则熔断整对，不再发请求。
- 其余文件通过 `buffer_unordered(concurrency)` 流式执行，每个任务额外持有全局闸门许可。
- 熔断器保留最近 32 次尝试，失败率达到 1/2 即跳过该 pair 的剩余文件。

## 模块四：运行锁与中断

- 锁是 `{output_dir}/dukascopy/.cache/dukascopy.lock` 上的 OS advisory lock（flock / `LockFileEx`）。
- 内核在进程退出时释放锁，`kill -9` 后下一次运行可直接启动，无需手工删任何东西。
- 锁文件本身不删除：删除正在被其他进程打开的锁文件会造成经典的锁文件竞态。
- 旧版本的锁目录 `.ddd.lock/` 不再使用；确认没有下载在跑后手工删除即可。
- 中断以 `AppError::Interrupted` 非零退出：区间没有交付完成。

## 模块五：共享设施

1. 代理：`dd_common::http::build_client`，workspace 启用 reqwest 的 `system-proxy` 与 `socks`。
2. 重试：`dd_common::retry`，绝对墙钟预算 + `Retry-After` 钳制。
3. 落盘：`dd_common::transfer::TempFile`，两阶段提交。
4. 并发：`dd_common::limits`，按 `RLIMIT_NOFILE` 收紧。
5. 合并决策见 [ADR-0005](../adr/0005-monorepo.md)。

```bash
HTTPS_PROXY=socks5h://127.0.0.1:1080 \
  ./target/release/dukascopy-data-downloader -c config/dukascopy/00.smoke.toml
```
