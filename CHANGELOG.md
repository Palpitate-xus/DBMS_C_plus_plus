# 更新日志

<details>
<summary>合并直接读取来源表时，也能提前停止 · 2026-12-12</summary>

`MERGE` 直接使用普通表作为来源时，函数也可以按需要逐条读取。收到第二条合并结果后停止读取并报错。

[测试结果](docs/test-report.md#merge-table-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

</details>

<details>
<summary>合并数据时，按需要读取来源记录 · 2026-12-12</summary>

普通表合并可以一条条读取来源查询。函数收到第二条合并结果就会停止读取并报错。

[测试结果](docs/test-report.md#merge-source-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-source-demand-cost-20261212)

</details>

<details>
<summary>合并结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把 `MERGE` 的结果存进一个变量时，普通表合并只计算实际返回的记录，收到第二条就会停止并撤销改动。

[测试结果](docs/test-report.md#merge-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-returning-demand-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
