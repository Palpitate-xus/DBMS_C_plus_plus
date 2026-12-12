# DBMS C++

一个用 C++ 编写的关系数据库，可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>从多张表取数据时，合并也能提前停止 · 2026-12-12</summary>

函数只接收一条合并结果时，发现第二条就会停止读取、报错并撤销本次合并。[查看测试](docs/test-report.md#merge-join-demand-20261212)

</details>

<details>
<summary>从单张表取数据时，合并能提前停止 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库会逐条读取用来合并的数据。[查看测试](docs/test-report.md#merge-table-demand-20261212)

</details>

<details>
<summary>查询结果用来合并时，可以边查边合并 · 2026-12-12</summary>

函数可以边读查询结果边处理合并，收到第二条合并结果就停止并报错。[查看测试](docs/test-report.md#merge-source-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
