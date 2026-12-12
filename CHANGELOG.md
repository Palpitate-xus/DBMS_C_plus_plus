# 更新日志

<details>
<summary>向有主键的表批量导入数据更快了 · 2026-12-12</summary>

用 `COPY` 导入数据时，如果最后一行的主键重复，整批记录仍会撤销。服务器文件导入遇到非法时间时也会结束自动开启的事务，下一条查询可以正常执行。

[使用说明](docs/MANUAL.md#copy-batch) · [测试结果](docs/test-report.md#copy-batch-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#copy-batch-cost-20261212)

</details>

<details>
<summary>输入日期和时区后，数据库能识别夏令时 · 2026-12-12</summary>

同样是纽约早上 8 点半，数据库会根据日期判断是否采用夏令时。写入后，即使切换时区，仍能读回原来的时间和偏移。

[查看示例](docs/MANUAL.md#timetz-zones) · [测试结果](docs/test-report.md#timetz-zones-20261212) · [查询耗时](docs/performance-report-2026-10-30.md#timetz-zones-cost-20261212)

</details>

<details>
<summary>修复了数组写入和联表查询中的错误 · 2026-12-12</summary>

联表查询现在能返回 `ARRAY[a.id, b.id]`，没有匹配行时会保留空值。插入或更新定长字符数组、位串数组时，数据库会按列定义检查每个元素。旧数据不会自动改写。

[测试结果和已知问题](docs/test-report.md#regression-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
