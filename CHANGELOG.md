# 更新日志

<details>
<summary>同步订单时，可以指定用哪张同名表</summary>

如果两个模式中都有订单表，现在可以写 `east.orders`，只同步这一张。省略模式名时，数据库会按当前连接设置的搜索顺序选表。

2026-11-30 · [测试结果](docs/test-report.md#publication-qualified-membership) · [设置同步表的耗时](docs/performance-report-2026-10-30.md#publication-qualified-membership-cost)

</details>

<details>
<summary>修复已结束的事务仍占用编号的问题</summary>

以前，一笔等待确认的事务提交或撤销后，如果旧文件清理失败，新事务就可能用不了同一个编号。现在可以重新使用这个编号。

2026-11-30 · [测试结果](docs/test-report.md#prepared-terminal-name-reuse) · [性能对照](docs/performance-report-2026-10-30.md#prepared-terminal-name-reuse-cost)

</details>

<details>
<summary>导入订单时，按编号更新已有订单更快了</summary>

订单编号是整数且建有唯一索引时，数据库能直接找到要更新的订单。在磁盘上的 1,024 条记录中更新 16 条，两轮测试分别从 63.7 毫秒降到 38.1 毫秒、从 58.5 毫秒降到 47.0 毫秒。

2026-11-30 · [测试结果](docs/test-report.md#secondary-index-conflict-hit) · [性能对照](docs/performance-report-2026-10-30.md#secondary-index-conflict-hit-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
