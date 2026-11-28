# DBMS C++

一个用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>刷新保存的查询结果时，少做重复备份</summary>

比如重新保存一批订单金额时，整批写入共用刷新前的备份，失败时可以一起撤销。

</details>

<details>
<summary>可以保存查询算出的金额</summary>

比如每天保存一份订单金额，等底表更新后再刷新这份结果。

</details>

<details>
<summary>同步库存时，可以直接读取补货视图</summary>

比如先建一个只显示已确认补货单的视图，以后每次同步都可以直接使用它。

</details>

[查看更新日志](CHANGELOG.md)
