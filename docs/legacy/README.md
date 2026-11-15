# 历史文件

本目录保存合并前两个仓库的参考材料，不参与构建、测试与质量门禁。

## 模块一：旧实现

1. `binance-download.ipynb`：旧版 Python 下载脚本，描述已废弃的 `data/um/...` 与 `data/cm/...` 布局。
2. `dukascopy-download.ipynb`：旧版 Python 下载脚本。
3. 两者行为与 Rust 实现不一致，不要用它们下载数据。

## 模块二：变更记录

1. `binance-CHANGELOG.md`、`dukascopy-CHANGELOG.md` 是合并前各自仓库的变更记录。
2. 合并采用 squash 导入，旧仓库的逐条提交历史不在本仓库中；这两个文件是唯一的文字记录。
3. 新仓库的变更直接看 `git log`。

## 模块三：当前路径语义

1. Binance 归档路径见 [`../binance/datasets.md`](../binance/datasets.md)。
2. Dukascopy 桶与路径见 [`../dukascopy/behavior.md`](../dukascopy/behavior.md)。

```bash
rg -n 'data/um|data/cm' docs/legacy
```
