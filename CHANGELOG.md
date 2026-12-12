# 更新日志

<details>
<summary>合并记录时，可以提前停止读取子表 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库可以边读父表和子表边处理，发现第二条结果就停止并撤销本次合并。

[测试结果](docs/test-report.md#merge-inherited-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

</details>

<details>
<summary>合并匹配很多行时，也能提前停止扫描 · 2026-12-12</summary>

函数只接收一条合并结果时，可以逐条扫描目标表。收到第二条结果即停止扫描，撤销本次合并。

[测试结果](docs/test-report.md#merge-heap-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

</details>

<details>
<summary>同一个值匹配多条记录时，合并也能用索引 · 2026-12-12</summary>

函数可以通过整数列上的普通索引查找一组目标记录。数据库会逐条检查这些记录是否符合本次合并的条件。

[测试结果](docs/test-report.md#merge-secondary-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
