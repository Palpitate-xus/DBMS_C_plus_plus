# 更新日志

<details>
<summary>更快检查要删除的记录是否还在使用 · 2026-12-26</summary>

删除团队或修改团队编号时，数据库会检查是否还有任务属于这个团队。现在可以利用任务表上已有的复合索引。找到一条有效引用，就能拒绝这次操作。

[使用示例](docs/MANUAL.md#fk-probes-20261226) · [测试结果](docs/test-report.md#fk-probes-20261226) · [检查耗时](docs/performance-report-2026-10-30.md#fk-probes-20261226)

</details>

<details>
<summary>查询时减少重复读取表结构 · 2026-12-26</summary>

一条查询在准备和执行时，可能多次用到同一张表的列信息。现在数据库可以省去一部分重复检查。也可以查出普通表的主键和外键会不会被子表继承。

[查询示例](docs/MANUAL.md#catalog-lookup-20261226) · [测试结果](docs/test-report.md#catalog-lookup-20261226) · [查询耗时](docs/performance-report-2026-10-30.md#catalog-lookup-20261226)

</details>

<details>
<summary>复合外键可以要求一组编号同时填写或同时留空 · 2026-12-26</summary>

任务可以暂时不分配。如果要分配，可以用 `MATCH FULL` 要求团队编号和成员编号一起填写。添加或修改关联时，数据库也会利用已有的复合主键索引查找目标行。

[使用示例](docs/MANUAL.md#fk-match-20261226) · [测试结果](docs/test-report.md#fk-match-20261226) · [操作耗时](docs/performance-report-2026-10-30.md#fk-match-20261226)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
