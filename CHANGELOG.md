# 更新日志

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

<details>
<summary>从多张表取数据时，合并也能提前停止 · 2026-12-12</summary>

函数把合并结果存进变量时，可以边连接来源表边合并。发现第二条合并结果就停止读取，撤销本次改动。

[测试结果](docs/test-report.md#merge-join-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
