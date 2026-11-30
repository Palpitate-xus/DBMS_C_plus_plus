# 更新日志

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

<details>
<summary>清空 64 行数据的表，两轮测试都更快</summary>

清空表前，数据库要备份原数据，以便出错时恢复。现在几个备份文件可以同时写入。在本机磁盘上清空一张 64 行的表，两轮测试分别快了约 23% 和 15%。其他大小的表有快有慢。[查看性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap)

2026-11-30 · [性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap) · [恢复测试](docs/test-report.md#truncate-backup-overlap-recovery)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
