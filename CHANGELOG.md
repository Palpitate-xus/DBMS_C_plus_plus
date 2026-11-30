# 更新日志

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

<details>
<summary>两张表同名时，可以指定同步哪一张</summary>

如果东区和西区都有一张叫 `orders` 的表，可以写 `east.orders` 来同步东区的订单。只写 `orders` 时，数据库会按当前连接的搜索顺序选表。

2026-11-30 · [测试结果](docs/test-report.md#publication-qualified-membership) · [设置同步表的耗时](docs/performance-report-2026-10-30.md#publication-qualified-membership-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
