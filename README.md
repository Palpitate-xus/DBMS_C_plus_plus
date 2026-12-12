# DBMS C++

用 C++ 编写的关系数据库，支持使用 `psql` 连接并执行 SQL。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>按多个编号查表时可以共用查找计划 · 2026-12-12</summary>

例如，查询一批商品的补货量时，数据库可以共用一次查找准备工作，再按每个商品的编号读表。[查看实测](docs/performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

</details>

<details>
<summary>升级后可以删除部分旧版遗留的函数 · 2026-12-12</summary>

旧版意外重启后，删除某些函数会报错。现在可以按参数类型清理这类遗留定义，并保留仍在使用的同名函数。[查看测试](docs/test-report.md#routine-old-catalog-20261212)

</details>

<details>
<summary>意外重启后仍能管理已保存的函数 · 2026-12-12</summary>

创建、替换、改名或删除函数的事务提交后，意外重启仍会保留这次改动。[查看测试](docs/test-report.md#routine-catalog-recovery-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
