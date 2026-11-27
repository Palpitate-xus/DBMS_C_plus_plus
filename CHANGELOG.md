# 更新日志

<details>
<summary>新增记录时，少访问一次数据页</summary>

例如新增一笔订单，数据库选好存放位置后，先把完整记录写进恢复日志，再更新数据页。日志写入失败时，原数据页保留原样。

2026-11-27 · [使用方法](docs/MANUAL.md#插入时如何找空位) · [测试报告](docs/test-report.md#heap-tuple-insert-20261127) · [性能报告](docs/performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
