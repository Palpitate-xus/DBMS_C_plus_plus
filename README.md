# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>提交和回滚时少读空白数据 · 2026-12-26</summary>

数据库用文件记录哪些事务已经提交。文件末尾还没用到时，数据库现在可以跳过这部分。一次小表更新实测只需读取 4 KiB 的事务状态，上版要读 256 KiB。

[工作原理](docs/MANUAL.md#xact-tail-20261226) · [测试结果](docs/test-report.md#xact-tail-20261226) · [性能对照](docs/performance-report-2026-10-30.md#xact-tail-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
