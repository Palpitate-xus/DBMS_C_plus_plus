# 更新日志

<details>
<summary>同时清空多张表时，会告诉你哪张表被锁住了</summary>

比如要清空书目表和订单表，如果订单表被另一个连接锁住，等到超时后会提示订单表被占用，两张表的数据都会保留。

2026-11-30 · [测试结果](docs/test-report.md#truncate-locked-group) · [性能对照](docs/performance-report-2026-10-30.md#truncate-locked-group-cost)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
