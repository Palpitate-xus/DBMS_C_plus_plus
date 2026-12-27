# 更新日志

<details>
<summary>一次给多人分配或撤销角色 · 2026-12-27</summary>

现在可以用一条命令给多位同事分配多个角色。如果名单里有不存在的用户，整条命令都不会生效。还修复了回滚后仍保留新角色的问题。

[用法](docs/MANUAL.md#role-batches-20261227) · [测试结果](docs/test-report.md#role-batches-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#role-batches-20261227)

</details>

<details>
<summary>修复间接继承导致的越权访问 · 2026-12-27</summary>

如果团队禁止自动继承上级角色的权限，成员就不能再通过这个团队查看或修改受限数据，也不能把上级的权限转授给别人。多人共用一张表时，数据库会减少重复的权限检查。

[用法](docs/MANUAL.md#role-access-20261227) · [测试结果](docs/test-report.md#role-access-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#role-access-20261227)

</details>

<details>
<summary>一条命令分配整表和指定列的权限 · 2026-12-26</summary>

现在可以让同事往表里写入数据，同时只允许他们查看指定的列。一次给多张表授权时，如果其中一张表缺少指定的列，其他表的权限也会保持原样。

[用法](docs/MANUAL.md#mixed-grants-20261226) · [测试结果](docs/test-report.md#mixed-grants-20261226) · [耗时对比](docs/performance-report-2026-10-30.md#mixed-grants-20261226)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
