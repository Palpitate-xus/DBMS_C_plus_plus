# 更新日志

<details>
<summary>按订单编号更新已有订单更快了</summary>

如果整数订单编号上建有唯一索引，导入时可以直接找到已有订单，再核对编号并更新。在 1,024 条记录中更新 16 条，内存盘和磁盘上的两轮测试都更快。

2026-11-30 · [测试结果](docs/test-report.md#secondary-index-conflict-hit) · [性能对照](docs/performance-report-2026-10-30.md#secondary-index-conflict-hit-cost)

</details>

<details>
<summary>一次导入许多新编号时，减少了重复工作</summary>

导入订单时，即使选择了“遇到重复编号就更新”，也能更快地添加新订单。测试中一次添加 192 个新编号，两轮都更快。遇到错误仍会撤销整批修改。

2026-11-30 · [测试结果](docs/test-report.md#targeted-insert-statement-rollback) · [性能对照](docs/performance-report-2026-10-30.md#targeted-insert-statement-cost)

</details>

<details>
<summary>同步规则多时，写入数据少复制表名</summary>

比如只同步订单表，往商品表写入时也要查看同步规则。现在可以直接读取规则里的表名，省去反复复制。

2026-11-30 · [测试结果](docs/test-report.md#publication-rule-read) · [性能对照](docs/performance-report-2026-10-30.md#publication-rule-read-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
