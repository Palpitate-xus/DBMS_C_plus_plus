# 更新日志

<details>
<summary>触发器里的查询可以读完所需记录 · 2026-12-12</summary>

函数只接收一条写入结果时，查询也会按触发器里的写法执行。触发器可以读完所有匹配记录，也可以用 `LIMIT` 指定条数。

[测试结果](docs/test-report.md#nested-trigger-read-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#nested-trigger-read-demand-cost-20261212)

</details>

<details>
<summary>插入或更新提前报错时，按处理进度执行触发器 · 2026-12-12</summary>

函数收到第二条写入结果就会报错。已处理记录的触发器仍会运行，整条语句的 `AFTER` 触发器会等到读完结果才运行。

[测试结果](docs/test-report.md#returning-trigger-end-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#returning-trigger-end-cost-20261212)

</details>

<details>
<summary>删除结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数用 `DELETE ... RETURNING ... INTO` 接收单条结果时，普通单表删除收到第二条结果就停止并恢复已经删除的记录。被触发器跳过的记录不算返回结果。

[测试结果](docs/test-report.md#delete-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
