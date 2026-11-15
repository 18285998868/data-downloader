# ADR-0006：两个下载器共用一个 `output_dir`，各自追加数据源子目录

## 状态

已接受（2026-11）。

## 背景

合并前两个下载器对 `output_dir` 的定义不同：

| 数据源 | `output_dir` 含义 | 实际落盘 |
| --- | --- | --- |
| Binance | 归档 `data/` 的父目录 | `{output_dir}/data/{market}/...` |
| Dukascopy | 数据根目录 | `{output_dir}/dukascopy/...` |

同一个值传给两个二进制会得到两棵不同层级、无法互相比较的树；默认值也不同
（`"."` 与 `"data"`）。

## 决策

1. `output_dir` 统一为两个下载器共用的数据根目录，默认值统一为 `"data"`。
2. 每个 core 在内部派生 `source_root = output_dir/{source}`：
   - Binance：`{output_dir}/binance`，其下继续镜像归档的 `data/...`；
   - Dukascopy：`{output_dir}/dukascopy`，其下镜像数据源路径。
3. 数据、扫描、运行锁与缓存全部基于 `source_root`，两个数据源互不可见、互不锁。
4. Binance 旧配置 `output_dir = "/data/data/binance"` 改为 `"/data/data"` 后，
   数据路径不变；Dukascopy 不受影响。
5. `output_dir` 字段名不变，避免无谓的配置迁移。

## 后果

- 两个下载器可以用同一个 `--config` 值并行运行，落盘为
  `/data/data/{binance,dukascopy}/...`。
- Binance 的锁与 JSON 缓存位于 `{output_dir}/binance/.cache/`，
  Dukascopy 的锁位于 `{output_dir}/dukascopy/.cache/`。
- 直接消费 `data/...` 树的旧 reader 需要把 root 指向 `{output_dir}/binance`；
  reader 的 `root` 语义不在本 ADR 的范围内。
