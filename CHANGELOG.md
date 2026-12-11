# 更新日志

<details>
<summary>可以只授予清空指定表的权限 · 2026-12-11</summary>

可以只给某人清空整张表的权限，不用同时允许查看、逐行删除或重置自动编号。检查哪些表引用了目标表时，也不再重复查无关表的字段类型。

[使用示例](docs/MANUAL.md#grant-table-truncate-privilege) · [测试结果](docs/test-report.md#truncate-privilege-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

</details>

<details>
<summary>只能给一部分权限时，不必重来 · 2026-12-11</summary>

给别人加减权限时，数据库会处理你能改的部分，并提示没有改到的部分。你在某张表上什么权限都没有时，操作仍会被拒绝。

[使用示例](docs/MANUAL.md#partly-available-table-privileges) · [测试结果](docs/test-report.md#table-grant-authority-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

</details>

<details>
<summary>一条命令就能给多人设置多张表的权限 · 2026-12-11</summary>

可以一次给多个人设置多张表的查看、修改等权限，也可以一次撤销。数据库会先检查整批设置，遇到不存在的表或角色就不会改动任何权限。

[使用示例](docs/MANUAL.md#manage-table-privilege-lists) · [测试结果](docs/test-report.md#table-privilege-lists-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
