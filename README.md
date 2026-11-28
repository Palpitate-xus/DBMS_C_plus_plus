# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>修改表结构前，备份等待时间可以缩短</summary>

例如给订单表加一列时，数据库可以同时保存多个备份文件。操作失败后仍能恢复原来的数据。

</details>

<details>
<summary>可以直接保存整张表的查询结果</summary>

例如把商品库存保存成一份单独的记录。库存有变化后，可以按需更新这份记录。

</details>

<details>
<summary>重复运行统计脚本时，可以保留已有结果</summary>

用 `CREATE MATERIALIZED VIEW IF NOT EXISTS` 保存一份销售统计。如果这份统计已经存在，再运行脚本时会保留已有数据。

</details>

[查看更新日志](CHANGELOG.md)
