# 更新日志

<details>
<summary>删除结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数用 `DELETE ... RETURNING ... INTO` 接收单条结果时，普通单表删除收到第二条结果就停止并恢复已经删除的记录。被触发器跳过的记录不算返回结果。

[测试结果](docs/test-report.md#delete-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

</details>

<details>
<summary>更新结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数用 `UPDATE ... RETURNING ... INTO` 接收单条结果时，符合条件的单表更新在第二条结果后停止。被触发器跳过的记录不占用这两个名额。

[测试结果](docs/test-report.md#update-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#update-returning-demand-cost-20261212)

</details>

<details>
<summary>插入结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数用 `INSERT ... RETURNING ... INTO` 接收单条结果时，普通插入最多读到第二条返回记录。如果有两条，函数报错并撤销写入。遇到冲突而跳过的输入不计入这两条。

[测试结果](docs/test-report.md#insert-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
