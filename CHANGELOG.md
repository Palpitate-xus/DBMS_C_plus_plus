# 更新日志

<details>
<summary>算整数总和和平均值，不必把每行留到最后 · 2026-12-11</summary>

把几张表连起来做统计时，可以边读边算总和与平均值。要先去掉重复的整数时，如果不同的值太多，也可以分批处理。

[使用说明](docs/MANUAL.md#joined-group-integer-reductions) · [测试结果](docs/test-report.md#prepared-integer-reductions-20261211) · [性能报告](docs/performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

</details>

<details>
<summary>报表要算的组太多时，可以分批算 · 2026-12-11</summary>

把两张表连起来做报表时，如果类别太多，数据库可以把暂时算不下的组放进临时文件，分批读回来算。小报表仍可以直接在内存里算。

[使用说明](docs/MANUAL.md#joined-group-work-mem) · [测试结果](docs/test-report.md#composed-group-spill-20261211) · [性能报告](docs/performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

</details>

<details>
<summary>两张表连起来，也能直接算小计 · 2026-12-11</summary>

把订单和商品连起来，就能在同一条查询里按商品类别算小计和总计。以前需要先把连接结果单独整理出来再统计。

[使用说明](docs/MANUAL.md#group-joined-rows) · [测试结果](docs/test-report.md#composed-grouping-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#composed-grouping-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
