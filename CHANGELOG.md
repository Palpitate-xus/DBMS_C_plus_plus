# 更新日志

<details>
<summary>清空多张表时，可以逐张选择是否清空子表</summary>

例如 `TRUNCATE ONLY orders, shipments *` 会清空订单表本身，也会清空发货表和它的所有子表。继承订单表的地区订单表会保留原来的记录。

2026-11-30 · [清空范围测试](docs/test-report.md#truncate-target-order) · [删除普通继承表](docs/test-report.md#drop-inherited-group)

</details>

<details>
<summary>删除有子表的父表时，客户端能识别失败原因</summary>

例如地区订单表继承了总订单表。直接删除总订单表会失败。现在客户端能从错误码识别出有其他表依赖它，错误消息里也会写明地区订单表的名字。

2026-11-30 · [功能测试](docs/test-report.md#inheritance-parent-ddl) · [性能测试](docs/performance-report-2026-10-30.md#inheritance-parent-ddl-cost)

</details>

<details>
<summary>清空表前发现重复的父子关系，会保留原数据</summary>

如果数据库文件把同一张子表登记了两次，以前清空父表仍可能报告成功。现在会先提示文件损坏，父表和子表里的记录都会保留。

2026-11-30 · [恢复测试](docs/test-report.md#truncate-inheritance-graph-recovery) · [性能测试](docs/performance-report-2026-10-30.md#truncate-inheritance-graph-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
