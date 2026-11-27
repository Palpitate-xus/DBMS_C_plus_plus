# 更新日志

<details>
<summary>修改一条记录时，可以少写一份日志</summary>

比如修改订单金额。如果修改前后的记录存放在同一个数据页，数据库只需在日志里记一次这页的变化。

2026-11-27 · [测试报告](docs/test-report.md#same-page-update-wal-20261127) · [性能报告](docs/performance-report-2026-10-30.md#same-page-update-wal-cost-20261127)

</details>

<details>
<summary>给文章加阅读量时，可以跳过正文</summary>

如果只给阅读量加一，并且只取回新的阅读量，数据库可以跳过读取和重写长正文。

2026-11-27 · [使用方法](docs/MANUAL.md#更新) · [测试报告](docs/test-report.md#projected-update-toast-20261127) · [性能报告](docs/performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

</details>

<details>
<summary>读取长正文时，减少重复查找</summary>

长正文会分成小块保存。读回正文时，数据库可以复用已经读到的索引信息。

2026-11-27 · [测试报告](docs/test-report.md#btree-shared-nodes-20261127) · [性能报告](docs/performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
