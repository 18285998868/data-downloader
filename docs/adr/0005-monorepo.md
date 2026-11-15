# ADR-0005：两个下载器合并为一个 workspace，共享 `dd-common`

## 状态

已接受（2026-11）。

## 背景

`binance-data-downloader` 与 `dukascopy-data-downloader` 原先各自是一个仓库、一个 CLI 包。
两者在合并前已经独立演化出同一套系统设施，实现却各不相同：

| 设施 | Binance | Dukascopy |
| --- | --- | --- |
| 运行锁 | 目录锁 `.ddd.lock` | 目录锁 `.ddd.lock` |
| 重试预算 | 绝对墙钟 + `Retry-After` | 绝对墙钟 + `Retry-After`（另一份实现） |
| 原子落盘 | `TempFileGuard` | 手写 `.bi5.tmp` |
| 本地扫描 | 路径哈希集，分批 | `HashSet<String>`，整棵读入 |
| 信号 | 仅 Ctrl-C | SIGINT + SIGTERM |

继续分仓意味着每次修 bug 都要改两遍，且两侧会继续漂移。

## 决策

1. 合并为一个 cargo workspace，产物仍是三个二进制，名字与参数不变：
   `binance-data-downloader`、`binance-data-verify`、`dukascopy-data-downloader`。
2. 新增 `dd-common`，只放与数据源无关的系统设施：
   `retry`、`http`、`transfer`、`scan`、`lock`、`signal`、`config`、`time`。
3. 依赖方向固定为 `data-downloader-cli → {binance-core, dukascopy-core} → dd-common`；
   两个 core 互不依赖。
4. **不**统一配置 schema、URL 布局、落盘校验、错误类型与领域类型
   （`Symbol`、`Timeframe`、`PriceType`、`AppError` 各自保留）。
5. 行为修正随合并一起落地：flock 运行锁、Dukascopy 代理支持、Dukascopy LZMA 头与
   Content-Length 校验、Binance SIGTERM、零字节载荷清理。
6. 保留 Binance 的 `[profile.release]` fat LTO 配置。
7. 两个 crate 均为内部 crate，`publish = false`（见 ADR-0004）。

## 后果

- 同一份基础设施只维护一次；新增数据源复用它而不是复制它。
- 三个二进制共享一个 `Cargo.lock`、一个目标目录、一套质量门禁。
- `dd-common` 的公共 API 必须保持业务中立；出现 `symbol` / `timeframe` 一类名词就是分层错误。
- 两个 core 的发布节奏被绑定，但这不影响它们作为内部 crate 的定位。
