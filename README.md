# DBMS C++

一个用 C++ 编写的关系数据库，可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并记录时，可以提前停止读取子表 · 2026-12-12</summary>

函数只接收一条合并结果时，如果前面已经找到两条结果，就不用继续读后面的子表。[查看测试](docs/test-report.md#merge-inherited-demand-20261212)

</details>

<details>
<summary>合并匹配很多行时，也能提前停止扫描 · 2026-12-12</summary>

函数只接收一条合并结果时，数据库发现第二条结果就会停止并撤销改动。[查看测试](docs/test-report.md#merge-heap-demand-20261212)

</details>

<details>
<summary>同一个值匹配多条记录时，合并也能用索引 · 2026-12-12</summary>

函数可以用已有的普通索引找齐匹配的目标记录。匹配很少时，可以少读很多数据。[查看测试](docs/test-report.md#merge-secondary-demand-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
