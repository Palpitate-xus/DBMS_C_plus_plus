# 更新日志

<details>
<summary>当地时间和带时区的时间能正确比较 · 2026-12-11</summary>

把当地时间和带时区的时间放在一起比较时，数据库会按当前连接的时区解释当地时间。比如纽约冬天的凌晨零点与 UTC 的凌晨五点是同一时刻。

[用法示例](docs/MANUAL.md#compare-local-and-zoned-time) · [测试结果](docs/test-report.md#mixed-timestamp-comparison-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

</details>

<details>
<summary>按时间段找记录可以用已有索引 · 2026-12-11</summary>

查找某分钟或某个日期内的少量记录时，数据库可以用时间列已有的索引，直接跳到对应的时间范围。

[用法示例](docs/MANUAL.md#date-trunc-index-range) · [测试结果](docs/test-report.md#date-trunc-index-range-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-index-range-cost-20261211)

</details>

<details>
<summary>固定的时间换算只算一次 · 2026-12-11</summary>

如果查询里写明了时间和划分方式，且结果与连接时区无关，数据库会在读表前算好时间段的起点。也可以让一列按指定时区自动填入当天的起点。

[用法示例](docs/MANUAL.md#date-trunc) · [测试结果](docs/test-report.md#date-trunc-fold-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
