# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>更新结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把更新结果存进一个变量时，只能接收一条记录。符合条件的单表更新收到第二条结果就会停止，已经写入的改动会撤销。[查看测试](docs/test-report.md#update-returning-demand-20261212)

</details>

<details>
<summary>插入结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把插入结果存进一个变量时，只能接收一条记录。普通插入收到第二条结果后就停止，已写入的记录会撤销。[查看测试](docs/test-report.md#insert-returning-demand-20261212)

</details>

<details>
<summary>按编号和状态查询补货记录更快 · 2026-12-12</summary>

例如只看状态为可补货、数量达到要求的记录。数据库可以先按编号找到记录，再检查数量和状态。[查看实测](docs/performance-report-2026-10-30.md#correlated-filter-cost-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
