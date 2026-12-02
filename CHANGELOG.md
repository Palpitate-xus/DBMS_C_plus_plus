# 更新日志

<details>
<summary>2026-12-02 · 未设置数据同步时，批量新增少做重复检查</summary>

比如一次新增一批订单，没有设置数据同步时，不用为每笔订单重复确认这一点。如果另一条连接在写入期间开启同步，数据库仍会重新检查。

[测试结果](docs/test-report.md#empty-publication-insert-20261202) · [文件访问次数](docs/performance-report-2026-10-30.md#empty-publication-insert-cost-20261202)

</details>

<details>
<summary>2026-12-01 · 批量修改时，减少重复读取索引设置</summary>

一次修改多条记录时，可以共用已读取的 Bloom 索引设置。修复了在修改途中创建索引时，旧值可能留在索引里的问题。

[测试结果](docs/test-report.md#update-bloom-definition-batch-20261201) · [文件访问次数和耗时](docs/performance-report-2026-10-30.md#update-bloom-definition-cost-20261201)

</details>

<details>
<summary>2026-12-01 · 批量删除时，少读几次数据</summary>

删除多条存放在一起的记录时，数据库可以把它们一起读出来。如果其他表还引用这些记录，数据库照常检查。

[恢复和外键测试](docs/test-report.md#delete-shared-page-recovery-20261201) · [读取次数](docs/performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
