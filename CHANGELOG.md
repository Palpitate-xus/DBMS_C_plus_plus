# 更新日志

<details>
<summary>查看哪些表、哪些列会同步</summary>

查询 `pg_publication_tables` 可以看到哪些表在同步名单里、每张表选了哪些列。比如，你把退款表加进名单，提交后其他连接就能看到它。

2026-11-30 · [查询示例](docs/MANUAL.md#22-复制与高可用) · [测试结果](docs/test-report.md#publication-membership-session-visibility)

</details>

<details>
<summary>回到保存点时，后来锁住的表会解锁</summary>

假设你先查了订单，设下保存点，然后写入退款表。用 `ROLLBACK TO` 回到保存点后，其他连接就可以独占退款表。订单表上的锁会保留到事务结束。

2026-11-30 · [表锁测试](docs/test-report.md#relation-lock-modes-and-savepoints)

</details>

<details>
<summary>一条命令就能同时删除父表和子表</summary>

如果 `east_orders` 继承了 `orders`，执行 `DROP TABLE orders, east_orders` 就能一起删除这两张表。两个表名也可以交换顺序。

2026-11-30 · [删除测试](docs/test-report.md#drop-inherited-group)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
