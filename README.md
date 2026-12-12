# DBMS C++

一个用 C++ 编写的关系数据库，可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>同一个值匹配多条记录时，合并也能用索引 · 2026-12-12</summary>

函数可以用已有的普通索引找齐匹配的目标记录。匹配很少时，可以少读很多数据。[查看测试](docs/test-report.md#merge-secondary-demand-20261212)

</details>

<details>
<summary>合并遇到缺失的编号时，也可以少读目标表 · 2026-12-12</summary>

函数按主键合并时，数据库可以直接用索引确认一些编号不存在。[查看测试](docs/test-report.md#merge-missing-key-20261212)

</details>

<details>
<summary>按编号合并少量记录时，可以少读目标表 · 2026-12-12</summary>

函数只接收一条合并结果时，可以用目标表已有的主键索引查找记录。[查看测试](docs/test-report.md#merge-target-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
