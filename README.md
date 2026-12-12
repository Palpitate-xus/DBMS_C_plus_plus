# DBMS C++

用 C++ 编写的关系数据库，支持使用 `psql` 连接并执行 SQL。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>客户端能正确识别子查询返回的整数 · 2026-12-12</summary>

例如，程序从补货单查到数量后，可以直接把结果当整数读取。[查看测试](docs/test-report.md#scalar-subquery-descriptor-20261212)

</details>

<details>
<summary>查一批商品的补货量时少做重复准备 · 2026-12-12</summary>

按编号查找时，符合条件的查询可以直接读补货表。[查看实测](docs/performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

</details>

<details>
<summary>批量查补货量时可以按编号直接找到记录 · 2026-12-12</summary>

查一批商品的补货量时，可以按编号找到每笔记录，省去反复读整张补货单。[查看实测](docs/performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
