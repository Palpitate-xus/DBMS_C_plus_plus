# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>按编号和状态查询补货记录更快 · 2026-12-12</summary>

例如只看状态为可补货、数量达到要求的记录。数据库可以先按编号找到记录，再检查数量和状态。[查看实测](docs/performance-report-2026-10-30.md#correlated-filter-cost-20261212)

</details>

<details>
<summary>缺少商品编号时，查询会跳过查表 · 2026-12-12</summary>

查一批商品的补货量时，符合条件的空编号会直接返回空值。实测 32 条记录里有 24 个空编号，省掉了 24 次整表扫描。[查看实测](docs/performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

</details>

<details>
<summary>批量查询商品的补货量更快 · 2026-12-12</summary>

按商品编号查询补货量时，数据库可以省去重复的查表准备。实测一次查 24 个商品，耗时中位数从约 107 毫秒降到 52 毫秒。[查看实测](docs/performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
