# ADR-0004：所有 crate 均为内部 crate

## 状态

已接受（2026-11），2026-11 合并 workspace 后更新。

## 背景

`binance-core`、`dukascopy-core`、`data-downloader-cli`、`dd-common` 只服务于本仓库的
三个二进制，没有外部使用者。直接发布会带来额外承诺：semver、文档、元数据、打包验证。

## 决策

1. 工作区 `[workspace.package]` 设 `publish = false`，成员继承。
2. 不承诺 semver；公开面只保留嵌入方可能需要的类型。
3. crate 之间用带 `version` 的路径依赖，保持未来可拆分。
4. crate 文档只描述自身模块，不通过 `include_str!` 引用仓库根 README。

## 后果

- `cargo publish` 在本地直接失败，不会误传。
- 打包不是门禁的一部分。
- 公开 API 仍按库的标准写文档与测试，便于将来改变发布决策。
- 若未来要发布，需要补 crate 级 README 与防漂移测试。
