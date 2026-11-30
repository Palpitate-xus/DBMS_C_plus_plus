# 更新日志

<details>
<summary>父表和子表可以一起删除</summary>

例如，地区订单表继承了总订单表。现在可以在一条 `DROP TABLE` 命令里同时写出两张表的名字，先写哪张都可以。

2026-11-30 · [删除测试](docs/test-report.md#drop-inherited-group)

</details>

<details>
<summary>清空多张表时，可以逐张选择是否清空子表</summary>

例如，`TRUNCATE ONLY orders, shipments *` 会清空订单表、发货表和发货表的所有子表。订单表的子表会保留原来的记录。

2026-11-30 · [清空范围测试](docs/test-report.md#truncate-target-order)

</details>

<details>
<summary>直接删除父表时，错误消息会指出哪张子表依赖它</summary>

例如，只写 `DROP TABLE orders` 时，如果地区订单表仍然继承订单表，命令会停下来，并在错误消息中给出地区订单表的名字。两张表的数据都还在。

2026-11-30 · [功能测试](docs/test-report.md#inheritance-parent-ddl) · [性能测试](docs/performance-report-2026-10-30.md#inheritance-parent-ddl-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
