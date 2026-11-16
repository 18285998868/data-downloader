# 可靠性

## 模块一：起始日解析

1. 市场 klines API（`1m`）回答“币种什么时候开始交易”，每币一次。
2. S3 归档清单（`max-keys=1`）回答“归档什么时候开始发布”，每 job 一次。
3. 两个来源并发，互不依赖；归档日期通常更晚，因此作为主约束。
4. 起始日 = `max(config.start, API 首日, 归档首日)`。
5. `indexPriceKlines` 例外：直接用归档首日，再与 `config.start` 取较晚者，因为指数可能早于合约上市。
6. 每个 job 保留自己的首日；不同数据集/周期可以有不同的归档起点。
7. 缓存 key 含 `market + job + symbol`，跨市场不互相污染；TTL 30 天；空清单不缓存。
8. 单次查询预算 30 秒，单请求 20 秒；连续 2 次源级失败后本轮熔断，后续查询不再触网，
   直接按降级规则处理，任意一次成功即复位。
9. 只有网络级失败计入熔断；未知 symbol、JSON/日期/清单解析错误和单条内容错误只影响该次查询。

```text
https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&max-keys=1&prefix=data/futures/um/daily/klines/BTCUSDT/1m/
```

## 模块二：失败分级

1. API 返回 `-1121 unknown symbol`：硬失败，避免拼写错误静默成功。
2. 临时性 API 失败且配置了 `start`：降级到配置日期，只 WARN。
3. 临时性 API 失败且没有 `start`、归档也没有数据：该币跳过并计入报告。
4. 归档清单不可用：退回 API 日期。
5. 单个文件 404：计入 `not_found`，本身不改变退出码。
6. 整轮没有任何成功、且所有已完成请求都是 404：判失败，避免“什么都没下到”却报告成功。
7. `.CHECKSUM` sidecar 缺失按该文件 404 处理；sidecar 格式错误或 sha256 不符判该文件失败。

## 模块三：404 阈值

1. 404 单次即止，不重试。
2. 配置 `not_found_pct_threshold = t` 后，本轮 404 占比达到 `t` 即判失败。
3. 取消导致样本不完整时不应用阈值，避免 Ctrl-C 被误判为覆盖率失败；取消本身仍以退出码 `1` 结束。
4. 未配置阈值时，全 404（下载量为 0）仍然判失败；部分 404 仍按容忍处理。

```toml
not_found_pct_threshold = 50.0
```

## 模块四：取消与并发

1. 一个取消 token 同时被三处观察：起始日预取、`symbol × job` 循环、每个在途下载。
2. SIGINT 与 SIGTERM 都接入同一个 token；取消不算数据失败，但退出码为 `1`（未交付完整窗口，重跑可续传）；已落盘文件有效。
3. 每个在途下载占 2 个 fd（socket + 临时文件），实际并发为
   `min(config.concurrency, (RLIMIT_NOFILE - 64) / 2, 1024)`，收紧时打 WARN。
4. 同一 `output_dir` 的 `binance/` 源目录同时只允许一个进程；第二个进程立即失败并报出持有者 PID。
5. 锁文件 `{output_dir}/binance/.cache/binance.lock` 由 OS advisory lock（flock / `LockFileEx`）管理，进程退出或
   被 `kill -9` 时由内核自动释放，不会残留成死锁。

## 模块五：重试与落盘

1. 可重试：连接错误、5xx、408、429、sha256 不符、zip 校验失败、截断响应。
2. 不重试：404、其余 4xx、未知币种、认证/参数错误、`.CHECKSUM` 格式错误。
3. 429/503 的 `Retry-After` 优先于指数退避；默认退避带抖动，避免并发下载同时重试；总重试窗口 120 秒。
4. 先取 `<url>.CHECKSUM`（30 秒超时），再流式下载归档并同步计算 sha256；
   摘要与 sidecar 一致才进入落盘校验。校验和默认开启，`--no-checksum` 可关闭。
5. 传输中断时保留下载中的临时文件，下次尝试用 `Range` 续传：仅接受 `206` 且 `Content-Range`
   起点与本地已收字节一致、总长未变的响应；服务器忽略范围（`200`）、返回 `416` 或头部不符时
   从零重下。sha256 状态跨尝试保留，续传完成后仍按整文件摘要校验。
6. 先写 `{dest}.{pid}.tmp`，校验 sha256、魔数与 `Content-Length`，`fsync` 后 `rename` 原子替换
   （`dd_common::transfer::TempFile`）。
7. 崩溃残留的 `.tmp` 在下次扫描时按 mtime 超过 5 分钟回收。
8. 写入前按 `Content-Length` 检查目标文件系统：不足「响应体 + 8 MiB 余量」即永久失败，报出所需/可用字节；
   启动时可用空间低于 256 MiB 只打 WARN，读取失败也不阻断运行。

## 模块六：系统性故障

1. 连续 5 个 pair 失败即熔断，停止整批，避免网络中断时逐个耗尽重试窗口。
2. 重跑时已存在的文件按路径跳过，从断点续传。
3. 错误明细最多保留 20 条，报告不会因一次全量失败而不可读。

## 模块七：风险对照

| 风险 | 处理 |
| --- | --- |
| `config.start` 早于归档首日 → 404 | 起始日取 `max(API 首日, 归档首日, config.start)`（index 用归档首日） |
| 归档清单不可用 | WARN 后退回 API 日期，不中断 |
| API 限速 | 清单答了就用清单；两者都失败且无 `start` 才跳过该币 |
| 月档未发布完整 | 只请求完整月份 |
| 本地已有文件 | 扫描一次并剔除；重复执行安全 |
| 服务端返回 HTML / 截断 | 校验 zip 魔数与 `Content-Length`，不符重试 |
| 传输中断 | 自动 `Range` 续传，校验 `Content-Range`，摘要跨尝试续算 |
| 传输中位翻转 / CDN 旧对象 | `.CHECKSUM` sha256 流式校验，不符重试且不落盘 |
| zip 结构损坏 | `--verify` 校验中央目录；旧文件用 `binance-data-verify` |
| 全部 404 | 下载量为 0 即判失败，不会静默成功 |
| 系统性故障 | 连续 5 个 pair 失败即熔断，重跑续传 |
| 连接停滞 | 读超时 60s（可配）；整请求默认不设上限，避免误杀大文件 |
| 起始日源故障 | 连续 2 次源级失败后本轮熔断，其余 symbol 快速降级 |
| 并发超过 fd 上限 | 按 `RLIMIT_NOFILE` 收紧并发 |
| 目标盘空间不足 | 启动 WARN；单文件按 `Content-Length` + 8 MiB 余量预检，不足即失败 |
| 崩溃残留 `.tmp` | 下次扫描按 mtime 超过 5 分钟回收 |
| 落盘中断 | 临时文件 + `fsync` + `rename` 原子替换 |
| 日期游标溢出 | `checked_add_*`，越界即停，不 panic |

## 模块八：退出码与运行摘要

1. `0`：全部成功且覆盖完整。
2. `1`：配置错误、起始日解析致命失败、下载失败、全 404、404 占比超阈值，或被 Ctrl-C / SIGTERM 取消。
3. 错误输出到 stderr；每次运行结束（含失败与取消）原子写 `{source_root}/.cache/last-run.json`，
   `status` 为 `ok` / `failed` / `cancelled`，与退出码一致；锁冲突的第二个进程不写，避免覆盖持锁运行的摘要。

```bash
RUST_LOG=info ./target/release/binance-data-downloader -c config.toml
echo $?
jq . ../data/binance-smoke/binance/.cache/last-run.json
```

## 模块九：代理

1. HTTP 客户端读取 `ALL_PROXY` / `HTTPS_PROXY` / `NO_PROXY`（大小写均可），由 reqwest 的
   `system-proxy` 特性提供。
2. `socks` 特性支持 `socks4` / `socks4a` / `socks5` / `socks5h`；只有 `socks5h` 连 DNS
   一起交给代理，可绕过被污染的解析。
3. `NO_PROXY` 按 curl 规则匹配，放行 `data.binance.vision` 可让归档下载直连，只有
   清单与 API 走代理。
4. 代理变量属于运行环境，不写进 TOML，也不参与配置校验。

```bash
HTTPS_PROXY=socks5h://127.0.0.1:1080 \
NO_PROXY=data.binance.vision,127.0.0.1,localhost,::1 \
RUST_LOG=info ./target/release/binance-data-downloader -c config.toml
```
