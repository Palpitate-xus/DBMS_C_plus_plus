# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>删除结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把删除结果存进一个变量时，只能接收一条记录。普通单表删除收到第二条结果后就会停止，已删除的记录会恢复。[查看测试](docs/test-report.md#delete-returning-demand-20261212)

</details>

<details>
<summary>更新结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把更新结果存进一个变量时，只能接收一条记录。符合条件的单表更新收到第二条结果就会停止，已经写入的改动会撤销。[查看测试](docs/test-report.md#update-returning-demand-20261212)

</details>

<details>
<summary>插入结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把插入结果存进一个变量时，只能接收一条记录。普通插入收到第二条结果后就停止，已写入的记录会撤销。[查看测试](docs/test-report.md#insert-returning-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
