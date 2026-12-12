# DBMS C++

一个用 C++ 编写的关系数据库。用 `psql` 连接后，可以建表、写入和查询数据。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>插入或更新提前报错时，按处理进度执行触发器 · 2026-12-12</summary>

函数收到第二条写入结果就会报错。已处理记录的触发器仍会运行，整条语句的 `AFTER` 触发器会等到读完结果才运行。[查看测试](docs/test-report.md#returning-trigger-end-20261212)

</details>

<details>
<summary>删除结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把删除结果存进一个变量时，只能接收一条记录。普通单表删除收到第二条结果后就会停止，已删除的记录会恢复。[查看测试](docs/test-report.md#delete-returning-demand-20261212)

</details>

<details>
<summary>更新结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数把更新结果存进一个变量时，只能接收一条记录。符合条件的单表更新收到第二条结果就会停止，已经写入的改动会撤销。[查看测试](docs/test-report.md#update-returning-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
