# 更新日志

<details>
<summary>2026-12-02 · 批量新增和修改时，少做重复的索引检查</summary>

如果表没有全文检索等需要额外维护的索引，新增或修改一批记录时，不用每条都去找这类索引。数据库照常检查每条写入所需的恢复信息。

[测试结果](docs/test-report.md#specialized-index-directory-20261202) · [目录读取次数](docs/performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
