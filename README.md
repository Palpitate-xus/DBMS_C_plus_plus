# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>缺少商品编号时，查询会跳过查表 · 2026-12-12</summary>

查一批商品的补货量时，符合条件的空编号会直接返回空值。实测 32 条记录里有 24 个空编号，省掉了 24 次整表扫描。[查看实测](docs/performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

</details>

<details>
<summary>批量查询商品的补货量更快 · 2026-12-12</summary>

按商品编号查询补货量时，数据库可以省去重复的查表准备。实测一次查 24 个商品，耗时中位数从约 107 毫秒降到 52 毫秒。[查看实测](docs/performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

</details>

<details>
<summary>升级后可以删除旧版留下的部分函数 · 2026-12-12</summary>

旧版意外重启后，有些函数还能调用，删除时却会报错。升级后可以只删除指定的函数，同名函数仍然可用。[查看测试](docs/test-report.md#routine-old-catalog-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
