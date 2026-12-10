# 更新日志

<details>
<summary>2026-12-10 · 自定义的多字段类型可以写进函数定义</summary>

先用 `CREATE TYPE` 定义一组字段，再把这个类型写进函数的参数或返回声明。修改字段或改名时保留类型编号。重启后仍能读取这些定义。暂时不能用 `ROW(...)` 转成这种类型的非空值。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#composite-type-catalog-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 类型和函数没改，就不用重新整理</summary>

类型和函数的定义没变时，数据库复用上次整理好的内容，不用重新生成要保存的文件内容。其他连接改了定义，或文件需要恢复时，仍按原规则检查和处理。

[测试结果](docs/test-report.md#type-routine-images-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#type-routine-image-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 编号没变，就不用重复保存</summary>

建表时数据库会分配编号。查询或修改现有数据时，如果编号和文件都没变，就不再重写。建表需要新编号，或恢复时发现文件变了，仍会按原规则保存。

[测试结果](docs/test-report.md#oid-counter-receipt-20261210) · [文件访问次数与耗时](docs/performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
