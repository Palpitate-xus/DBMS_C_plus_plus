# DBMS C++

一个用 C++ 编写的关系数据库，可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并结果可以把操作名称和数据拼在一起 · 2026-12-12</summary>

合并可以返回像 `update:11` 这样的值，把操作名称和修改后的数值放在一起。[查看测试](docs/test-report.md#merge-action-expression-20261212)

</details>

<details>
<summary>处理找不到来源的记录时，合并也能提前停止读取 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库找到第二条就停止读取，并撤销这次合并。[查看测试](docs/test-report.md#merge-by-source-demand-20261212)

</details>

<details>
<summary>按编号合并时，父表和子表都可以用索引 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库可以用各张表已有的索引查找记录。[查看测试](docs/test-report.md#merge-inherited-index-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
