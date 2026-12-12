# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并直接读取来源表时，也能提前停止 · 2026-12-12</summary>

函数需要一条合并结果时，数据库会从普通来源表逐条读取。收到第二条结果就停止并报错。[查看测试](docs/test-report.md#merge-table-demand-20261212)

</details>

<details>
<summary>合并数据时，按需要读取来源记录 · 2026-12-12</summary>

函数只要一条合并结果时，数据库会按需要读取来源查询。收到第二条结果就会报错，并撤销改动。[查看测试](docs/test-report.md#merge-source-demand-20261212)

</details>

<details>
<summary>合并结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把合并结果存进一个变量时，收到第二条就会报错，已经执行的改动会撤销。[查看测试](docs/test-report.md#merge-returning-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
