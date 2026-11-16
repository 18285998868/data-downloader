# 架构

## 模块一：五步 pipeline

1. `config`：加载 TOML、校验、展开 `[[dataset]]` 为 concrete jobs。
2. `prepare`：取输出目录单实例锁、建 HTTP client、扫描本地文件、裁剪并发。
3. `start_dates`：并发解析每个 `(symbol, job)` 的起始日，结果缓存 30 天。
4. `download`：`symbol × job` 串行循环，pair 内按 `concurrency` 并发下载。
5. `report`：汇总统计，决定 `Ok` / `Err(Data(FailureReport))` / `Err(Cancelled)`；`summary` 把结果写成 JSON。

```bash
cargo nextest run -p binance-core
```

## 模块二：crate 布局

```text
crates/binance-core/src/  下载引擎（包名 binance-core）
  lib.rs                公开导出 run / RunOptions / verify_zip / AppError / FailureReport
  app.rs                五步流程：config -> prepare -> start_dates -> download -> report
  config/
    mod.rs              TOML 加载、Config 门面
    raw.rs              反序列化结构与默认值
    validate.rs         语义校验、symbol/job 派生
    error.rs            配置错误（路径只渲染一次）
  prepare/
    mod.rs              本次运行的资源准备（锁、client、扫描、并发、取消）
  start_dates/
    mod.rs              并发调度、结果与降级
    market.rs           市场 klines API 首日
    archive.rs          S3 清单解析（按 job）
    merge.rs            两个来源合并为每个 job 的起始日
    error.rs            起始日错误
  download/
    mod.rs              market/job 循环、404 阈值、熔断
    pair.rs             单个 symbol/job pair
    tasks.rs            任务构建（剔除本地已有）
      urls.rs           URL / 相对路径生成（迭代器）
    fetch.rs            有界并发调度
      stream.rs         重试、流式落盘、原子 rename
      checksum.rs       .CHECKSUM 解析、流式 sha256 校验
      validate.rs       zip magic / Content-Length / 可选 zip 校验
    error.rs            单文件下载错误
  report.rs             成功/失败/取消判定、FailureReport、RunSummary 组装
  summary.rs            运行摘要 JSON（原子写 {source_root}/.cache/last-run.json）
  dataset.rs            Market / Period / Interval / DatasetKind / DownloadJob
  cache.rs              JSON 文件 KV 缓存（CacheError）
  limits.rs             错误明细上限（并发上限在 dd-common::limits）
  endpoints.rs          生产/测试端点
  verify.rs             zip 中央目录校验
  pipeline_tests/       端到端测试：downloads / start_dates / cancel / prepare / summary
crates/data-downloader-cli/src/  三个二进制的入口（包名 data-downloader-cli）
  lib.rs                可供测试的库入口
  binance.rs            下载器 clap 参数
  verify.rs             目录遍历 + 并发校验，返回 Summary
  telemetry.rs          tracing 初始化
  bin/binance.rs        下载器入口：tracing、-c/--config/--verify/--no-checksum
  bin/binance_verify.rs 校验器入口：参数、结果渲染、退出码
  bin/dukascopy.rs      Dukascopy 入口
crates/data-downloader-cli/tests/
  binance_cli.rs        下载器真实二进制的 CLI 集成测试
  binance_verify.rs     校验器：空目录 / 合法 / 损坏 / 缺失
crates/binance-core/tests/public_api.rs  公开接口集成测试
```

## 模块三：依赖方向

1. `data-downloader-cli` 依赖 `binance-core` 与 `dukascopy-core`；两个 core 互不依赖。
2. 两个 core 依赖 `dd-common`：重试、HTTP、原子落盘、扫描、运行锁、信号、磁盘空间、TOML 加载、UTC 日历。
3. `dd-common` 只放与数据源无关的系统设施，不含 symbol / timeframe / dataset 等业务名词。
4. 核心 crate 不读环境变量、不初始化 tracing subscriber、不调用 `process::exit`。
5. 二进制只做参数解析、日志初始化、调用库、映射退出码。

```bash
cargo tree -p data-downloader-cli --depth 1
cargo tree -p binance-core --depth 1
```

## 模块四：公开接口

1. 内部 API 一律 `pub(crate)`。
2. 公开面仅 `run`、`run_with_options`、`RunOptions`、`verify_zip`、`AppError`、
   `FailureReport`。
3. 端到端测试需要的接缝（`run_with_endpoints`、`config::for_tests`）保持 crate 私有，
   测试放在 `src/pipeline_tests/`，不为此扩大公开 API。

## 模块五：设计决策

- 不声明 `rust-version`：[ADR-0001](../adr/0001-no-rust-version.md)。
- 缓存用 JSON 文件而非嵌入式数据库：[ADR-0002](../adr/0002-json-cache.md)。
- `symbol × job` 串行循环：[ADR-0003](../adr/0003-serial-pair-loop.md)。
- 所有 crate 均为内部 crate：[ADR-0004](../adr/0004-internal-crates.md)。
- 两个下载器合并为一个 workspace，共享 `dd-common`：[ADR-0005](../adr/0005-monorepo.md)。

## 模块六：文档策略

1. 仓库根 `README.md` 是入口；本目录按主题展开细节。
2. crate 文档只描述自身模块，不复制用户文档。
3. 文档内路径全部相对当前文件；移动文件后用 `rg` 检查旧路径。

```bash
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps
```
