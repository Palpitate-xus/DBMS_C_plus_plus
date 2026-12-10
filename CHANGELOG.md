# 更新日志

<details>
<summary>删掉的字段不会带回旧值 · 2026-12-10</summary>

普通表可以从已存的一组数据里删掉用不着的字段，其余内容不变。删掉「备注」再加一个同名字段时，新「备注」会留空，不会带回旧内容。

[使用示例](docs/MANUAL.md#drop-stored-composite) · [测试结果](docs/test-report.md#stored-composite-drop-20261210) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-drop-cost-20261210)

</details>

<details>
<summary>加字段不用重填旧数据 · 2026-12-10</summary>

给已经存入普通表的一组数据追加字段时，旧记录里的新字段会留空，原来的编号和备注不变。不需要重写表里的行。这个改动不包括删除字段。

[使用示例](docs/MANUAL.md#append-stored-composite) · [测试结果](docs/test-report.md#stored-composite-append-20261210) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-append-cost-20261210)

</details>

<details>
<summary>可以一次改好多个字段 · 2026-12-10</summary>

还没被表使用的一组字段，可以在同一条命令里添加金额、删掉旧备注，并把编号改成能存更大数字的类型。有一项出错，原来的定义不变。

[使用示例](docs/MANUAL.md#batch-composite-attributes) · [测试结果](docs/test-report.md#composite-attribute-batch-20261210) · [变更耗时](docs/performance-report-2026-10-30.md#composite-attribute-batch-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
