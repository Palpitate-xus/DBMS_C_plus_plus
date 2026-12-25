# 更新日志

<details>
<summary>按商品编号统计数量更快了 · 2026-12-25</summary>

按整数主键统计少量记录时，数据库可以直接查找需要的行。在 16,384 行的商品表里统计 424 至 450 号商品，两轮都只取回 27 行，耗时分别从 45 毫秒降到 13 毫秒、从 47 毫秒降到 15 毫秒。测试使用未开启编译优化的版本。

[库存示例](docs/MANUAL.md#range-count-20261225) · [测试结果](docs/test-report.md#range-count-20261225) · [性能报告](docs/performance-report-2026-10-30.md#range-count-20261225)

</details>

<details>
<summary>统计行数和汇总整数更快了 · 2026-12-24</summary>

统计整张表有多少行时，数据库可以逐页计数，省去逐行复制商品名称等内容的开销。测试表有 16,384 行，两轮统计用时都从约 97 毫秒降到约 26 毫秒。还修复了通过扩展协议单独执行 `CHECKPOINT` 时的报错。

[查看示例](docs/MANUAL.md#heap-batches-20261224) · [测试结果](docs/test-report.md#heap-batches-20261224) · [计时方法](docs/performance-report-2026-10-30.md#heap-batches-20261224)

</details>

<details>
<summary>按主键查一行更快了 · 2026-12-24</summary>

查商品编号时，数据库可以让多个检查步骤共用同一次 SQL 解析结果。在 2,048 行的商品表上，两轮测试的查询耗时都减少了约 20%。测试使用未开启编译优化的版本。

[如何复测](docs/performance-report-2026-10-30.md#select-syntax-20261224) · [测试结果](docs/test-report.md#select-syntax-20261224)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
