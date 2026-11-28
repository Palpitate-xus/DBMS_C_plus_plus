# DBMS C++

用 C++ 编写的 SQL 数据库，可以用 `psql` 连接、建表和读写数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [SQL 查询示例](docs/MANUAL.md#table-star-results) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>删掉最后一列后，仍能插入和删除记录</summary>

比如一张表原来有两行。删掉最后一列，再插入一行，查到的总数就是三行。也可以在事务里删除这些行，再用回滚把它们恢复。

</details>

<details>
<summary>删掉一列后，其他列的编号不变</summary>

比如订单表有三列。删掉第 2 列“备注”后，“金额”的编号仍是 3。再加回“备注”，它的编号是 4。

</details>

<details>
<summary>查询订单时，可以在所有列后面加上计算结果</summary>

用 `o.*` 取出订单的全部列，再附上一列保留两位小数的金额。结果会按你写的顺序显示。

</details>

[查看更新日志](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
