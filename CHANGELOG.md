# 更新日志

<details>
<summary>合并结果可以把操作名称和数据拼在一起 · 2026-12-12</summary>

合并返回的插入、更新和删除名称可以参与拼接、条件判断和数组构造。数据库会为每条语句准备一次返回表达式，供该语句的结果行复用。

[测试结果](docs/test-report.md#merge-action-expression-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

</details>

<details>
<summary>处理找不到来源的记录时，合并也能提前停止读取 · 2026-12-12</summary>

数据库检查完来源后，可以逐条处理没有匹配来源的目标记录。函数只接收一条结果时，数据库发现第二条就停止读取并撤销改动。

[测试结果](docs/test-report.md#merge-by-source-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

</details>

<details>
<summary>按编号合并时，父表和子表都可以用索引 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库可以用父表和子表各自的索引查找匹配记录。某张表需要逐行查找时，其余表仍可使用索引。

[测试结果](docs/test-report.md#merge-inherited-index-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
