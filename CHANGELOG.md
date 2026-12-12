# 更新日志

<details>
<summary>同一个值匹配多条记录时，合并也能用索引 · 2026-12-12</summary>

函数可以通过整数列上的普通索引查找一组目标记录。数据库会逐条检查这些记录是否符合本次合并的条件。

[测试结果](docs/test-report.md#merge-secondary-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

</details>

<details>
<summary>合并遇到缺失的编号时，也可以少读目标表 · 2026-12-12</summary>

合并按主键查找时，可以用索引确认缺失的编号。事务开始时仍存在的旧记录会按当时的数据判断。

[测试结果](docs/test-report.md#merge-missing-key-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-missing-key-cost-20261212)

</details>

<details>
<summary>按编号合并少量记录时，可以少读目标表 · 2026-12-12</summary>

函数只接收一条合并结果时，可以按整数主键查找目标。索引找到符合本次查询的记录后，合并就能直接处理这一行。

[测试结果](docs/test-report.md#merge-target-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
