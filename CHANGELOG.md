# 更新日志

<details>
<summary>用时间查日期也可以用索引 · 2026-12-11</summary>

用一个实际时刻查日期时，数据库会按连接时区确定当地零点，再用日期索引查找。新建或重建的日期索引会把 `2000-1-1` 和 `2000-01-01` 当成同一天。

[用法示例](docs/MANUAL.md#date-column-index) · [测试结果](docs/test-report.md#date-column-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-column-index-cost-20261211)

</details>

<details>
<summary>跨时区找记录可以用时间索引 · 2026-12-11</summary>

按当地时间查找记录时，数据库可以用现有索引缩小搜索范围。遇到夏令时切换，也会检查所有可能匹配的时间。

[用法示例](docs/MANUAL.md#mixed-timestamp-index) · [测试结果](docs/test-report.md#mixed-timestamp-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

</details>

<details>
<summary>当地时间和带时区的时间能正确比较 · 2026-12-11</summary>

把当地时间和带时区的时间放在一起比较时，数据库会按当前连接的时区解释当地时间。比如纽约冬天的凌晨零点与 UTC 的凌晨五点是同一时刻。

[用法示例](docs/MANUAL.md#compare-local-and-zoned-time) · [测试结果](docs/test-report.md#mixed-timestamp-comparison-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
