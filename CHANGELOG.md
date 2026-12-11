# 更新日志

<details>
<summary>固定的时间换算只算一次 · 2026-12-11</summary>

当时间和截断单位都写在 SQL 里，且结果与当前连接的时区无关时，数据库会在读表前算一次。生成列可以按指定时区计算每天的起点。

[用法示例](docs/MANUAL.md#date-trunc) · [测试结果](docs/test-report.md#date-trunc-fold-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

</details>

<details>
<summary>日志可以按当地日期统计 · 2026-12-11</summary>

用 `date_trunc()` 可以按分钟、小时或日期统计日志。带时区的日志可以按指定地点的当地时间统计，例如按纽约的零点划分每天的记录。

[用法示例](docs/MANUAL.md#date-trunc) · [测试结果](docs/test-report.md#date-trunc-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-cost-20261211)

</details>

<details>
<summary>可以按固定时长汇总记录 · 2026-12-11</summary>

用 `date_bin()` 可以把记录按 15 分钟、90 秒等时长分组，也可以自己指定从几点开始划分。

[用法示例](docs/MANUAL.md#date-bin) · [测试结果](docs/test-report.md#date-bin-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-bin-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
