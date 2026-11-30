# 更新日志

<details>
<summary>两人同时把不同的表加入同步名单，两张表都能保存</summary>

一人加退款表，另一人加费用表。以前即使两人都收到成功提示，名单里也可能少一张表。修复后重复测试了 100 次，每次两张表都在。

2026-11-30 · [并发与重启测试](docs/test-report.md#publication-name-writers) · [设置规则的耗时](docs/performance-report-2026-10-30.md#publication-name-lock-timing)

</details>

<details>
<summary>两人修改同一张表里的不同行时，可以分别撤销和保存</summary>

一人改前 12 行，另一人改后 12 行。前者撤销、后者保存时，旧版在 400 次测试中报错 4 次。修复后 400 次的结果都正确，期间重启 133 次后也核对了数据。

2026-11-30 · [测试结果](docs/test-report.md#concurrent-rollback-repair) · [性能对照](docs/performance-report-2026-10-30.md#concurrent-rollback-timing)

</details>

<details>
<summary>一次选 32 张表来同步，设置用时约减半</summary>

在内存盘上一次选好东区的 32 张表，两轮测试中，保存这份名单分别用了 4.9 和 5.3 毫秒。旧版分别用了 11.5 和 11.7 毫秒。

2026-11-30 · [测试结果](docs/test-report.md#publication-storage-names) · [性能对照](docs/performance-report-2026-10-30.md#publication-storage-lookup-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
