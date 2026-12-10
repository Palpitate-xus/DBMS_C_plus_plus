# 更新日志

<details>
<summary>可以一次改好多个字段 · 2026-12-10</summary>

还没被表使用的一组字段，可以在同一条命令里添加金额、删掉旧备注，并把编号改成能存更大数字的类型。有一项出错，原来的定义不变。

[使用示例](docs/MANUAL.md#batch-composite-attributes) · [测试结果](docs/test-report.md#composite-attribute-batch-20261210) · [变更耗时](docs/performance-report-2026-10-30.md#composite-attribute-batch-cost-20261210)

</details>

<details>
<summary>已存入表的数据可以改字段名 · 2026-12-10</summary>

给表中一组数据里的字段改名时，已有内容会保留。例如把「备注」改叫「留言」，不需要重填数据。引用它的视图仍可以保留原来的输出列名。

[使用示例](docs/MANUAL.md#rename-composite-attribute) · [测试结果](docs/test-report.md#composite-layout-ddl-20261210) · [变更耗时](docs/performance-report-2026-10-30.md#composite-layout-ddl-cost-20261210)

</details>

<details>
<summary>多项信息可以一起从文本读入 · 2026-12-10</summary>

可以把商品编号和备注写成 `(7,待发货)` 后一起读入。编号会按数字检查，备注里的空格会保留，没填备注和填空字符串也不会混在一起。

[使用示例](docs/MANUAL.md#input-composite-text) · [测试结果](docs/test-report.md#named-record-input-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#named-record-input-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
