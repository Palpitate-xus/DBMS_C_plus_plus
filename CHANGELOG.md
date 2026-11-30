# 更新日志

<details>
<summary>两人同时给同一条同步规则加表，两个改动都能保留</summary>

例如，一人加入退款表，另一人加入费用表。旧版在 100 轮测试中有 8 次只留下其中一张，新版 100 轮都保留了两张。

2026-11-30 · [并发与重启测试](docs/test-report.md#publication-name-writers) · [设置规则的耗时](docs/performance-report-2026-10-30.md#publication-name-lock-timing)

</details>

<details>
<summary>两个人同时改一张表时，撤销操作更可靠了</summary>

一人撤销自己的修改，另一人同时提交时，旧版偶尔会报错。新版在这个场景中连续通过了 400 轮测试，期间重启了 133 次，每次都核对了数据和索引。

2026-11-30 · [测试结果](docs/test-report.md#concurrent-rollback-repair) · [性能对照](docs/performance-report-2026-10-30.md#concurrent-rollback-timing)

</details>

<details>
<summary>一次设置多张同步表更快了</summary>

在内存盘上一次指定东区的 32 张表，两轮测试分别从 11.5 毫秒降到 4.9 毫秒、从 11.7 毫秒降到 5.3 毫秒。

2026-11-30 · [测试结果](docs/test-report.md#publication-storage-names) · [性能对照](docs/performance-report-2026-10-30.md#publication-storage-lookup-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
