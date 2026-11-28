# DBMS C++

一个用 C++ 写的 SQL 数据库。用 PostgreSQL 的命令行工具 `psql` 就能连接、建表和读写数据。

[编译并运行](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>一条查询可以列出订单明细，再附上计算结果</summary>

假设订单表里有订单号和金额。一次取出所有列时，还可以在末尾加一列保留两位小数的金额。现在显示的列名和每行的数据顺序一致。

</details>

<details>
<summary>查订单前，可以先看金额会保留几位小数</summary>

在 `psql` 里写好查询后，输入 `\gdesc` 就能查看每一列的名称和类型。比如金额列显示 `numeric(5,2)`，表示最多五位数字，其中两位是小数。即使查不到订单，也能看到这个说明。

</details>

<details>
<summary>一条查询里算 24 次绝对值，快了约 1 毫秒</summary>

这条查询把整数 `-7` 写了 24 次，分别求绝对值。在本机磁盘上测了两轮，新版耗时分别为 22.7 和 23.2 毫秒。

</details>

[查看更新日志](CHANGELOG.md)
