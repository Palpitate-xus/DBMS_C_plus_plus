# 更新日志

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

<details>
<summary>从单张表取数据时，合并能提前停止 · 2026-12-12</summary>

函数直接从一张普通表读取用来合并的数据时，可以逐条读取。收到第二条合并结果后停止并报错。

[测试结果](docs/test-report.md#merge-table-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
