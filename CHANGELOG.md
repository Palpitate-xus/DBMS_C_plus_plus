# 更新日志

<details>
<summary>按编号合并少量记录时，可以用普通索引查找</summary>

例如给仓库表里几件商品补库存，有编号索引时，可以直接找出这几件商品的记录。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-secondary-keys-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

</details>

<details>
<summary>内容相同的两条记录可以分别更新</summary>

批量更新时，即使两条记录的商品、数量和备注都相同，也能给它们各自分配编号。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-unkeyed-target-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

</details>

<details>
<summary>同时修改同一件商品时，会核对最新库存</summary>

如果一次库存同步要等另一笔修改提交，就会按提交后的库存决定是更新、删除还是跳过这条记录。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-lock-recheck-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-lock-recheck-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
