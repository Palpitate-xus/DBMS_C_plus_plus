# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以直接保存整张表的查询结果</summary>

例如把商品库存保存成一份单独的记录。库存有变化后，可以按需更新这份记录。

</details>

<details>
<summary>重复运行统计脚本时，可以保留已有结果</summary>

用 `CREATE MATERIALIZED VIEW IF NOT EXISTS` 保存一份销售统计。如果这份统计已经存在，再运行脚本时会保留已有数据。

</details>

<details>
<summary>重新生成统计时，省去逐行读取表结构</summary>

例如重新生成一份库存统计时，数据库可以在写入整批数据时沿用已读取的列信息，省去逐行重复读取。

</details>

[查看更新日志](CHANGELOG.md)
