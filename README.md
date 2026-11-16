# data-downloader

Binance 与 Dukascopy 历史数据下载器的单一 workspace。两个数据源各有自己的配置 schema、
URL 布局、落盘校验和错误类型；只有与数据源无关的基础设施放在 `dd-common`。

## 模块一：二进制

| 二进制 | 作用 | 参数 |
| --- | --- | --- |
| `binance-data-downloader` | 下载 Binance 公共归档 zip | `-c/--config`、`--verify`、`--no-checksum` |
| `binance-data-verify` | 校验已下载的 zip 目录 | `--dir`、`--jobs` |
| `dukascopy-data-downloader` | 下载 Dukascopy `.bi5` | `-c/--config`、`--allow-missing` |

```bash
cargo build --release
./target/release/binance-data-downloader -c config/binance/00.example.toml
./target/release/dukascopy-data-downloader -c config/dukascopy/00.example.toml
```

两个下载器共用一个 `output_dir` 根目录，各自追加数据源子目录：

| 数据源 | 落盘路径 |
| --- | --- |
| Binance | `{output_dir}/binance/data/{market}/{period}/{type}/...` |
| Dukascopy | `{output_dir}/dukascopy/{symbol}/...` |

## 模块二：crate 布局

```text
crates/dd-common/          共享基础设施：retry / http / transfer / scan / disk / lock / signal / config / time
crates/binance-core/       Binance 下载引擎（包名 binance-core）
crates/dukascopy-core/     Dukascopy 下载引擎（包名 dukascopy-core）
crates/data-downloader-cli/ 三个二进制的入口，只做参数解析、日志、退出码
config/binance/            示例与冒烟配置
config/dukascopy/
docs/                      binance/、dukascopy/ 行为文档与 adr/ 决策记录
```

依赖方向：`data-downloader-cli → {binance-core, dukascopy-core} → dd-common`。反向依赖不存在。

```bash
cargo tree -p data-downloader-cli --depth 1
```

## 模块三：质量门禁

1. 本地与 CI 共用 `scripts/check.sh`：fmt、check、clippy（全特性/无默认特性）、nextest、doctest、doc、deny、audit。
2. 任何警告按失败处理；`--locked` 保证依赖与 `Cargo.lock` 一致。
3. 不声明 MSRV：`rust-toolchain.toml` 固定 stable。
4. 真实端点冒烟是独立脚本 `scripts/smoke.sh`（需要公网），不进入门禁。

```bash
./scripts/check.sh
./scripts/check.sh --ci
./scripts/smoke.sh --all
```

## 模块四：文档

1. Binance：从 [`docs/binance/STEP.md`](./docs/binance/STEP.md) 开始，配置见 [`docs/binance/config.md`](./docs/binance/config.md)。
2. Dukascopy：从 [`docs/dukascopy/architecture.md`](./docs/dukascopy/architecture.md) 开始。
3. 共享 crate 的模块职责见 [`crates/dd-common/src/lib.rs`](./crates/dd-common/src/lib.rs)。
4. 架构决策见 [`docs/adr/`](./docs/adr/)。
5. 合并前的 Python 脚本与变更记录见 [`docs/legacy/`](./docs/legacy/)。

```bash
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --open
```
