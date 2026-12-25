# 更新日志

<details>
<summary>可以查询自定义复合类型的字段了 · 2026-12-25</summary>

用 `CREATE TYPE` 定义书名和价格后，可以查到书名最多有多少个字符、价格能保留几位小数。给字段改名后，查询会显示新名字。回滚后仍显示原名。

[查询示例](docs/MANUAL.md#info-attributes-20261225) · [测试结果](docs/test-report.md#info-attributes-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#info-attributes-20261225)

</details>

<details>
<summary>一次查多张表的编号更快了 · 2026-12-25</summary>

可以用 `IN` 一次查多个表名。列表里重复写同一个名字，结果只列一次。不同模式下的同名表仍会各列一行。还修复了混用 `varchar` 和 `name` 时可能漏掉长名称的问题。

[查询示例](docs/MANUAL.md#class-text-20261225) · [性能对照](docs/performance-report-2026-10-30.md#class-text-20261225) · [测试结果](docs/test-report.md#class-text-20261225)

</details>

<details>
<summary>重复查询时可以共用表结构信息 · 2026-12-25</summary>

以前，查一行数据也可能复制整个库的表和列定义。现在只要定义没变，就能重复使用。改列名后提交，其他连接能查到新列名。回滚后，原列名仍然可用。

[性能对照](docs/performance-report-2026-10-30.md#catalog-sharing-20261225) · [测试结果](docs/test-report.md#catalog-sharing-20261225)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
