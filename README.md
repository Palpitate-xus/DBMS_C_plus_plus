# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>重复运行统计脚本时，可以保留已有结果</summary>

用 `CREATE MATERIALIZED VIEW IF NOT EXISTS` 保存一份销售统计。如果这份统计已经存在，再运行脚本时会保留已有数据。

</details>

<details>
<summary>重新生成统计时，省去逐行读取表结构</summary>

例如重新生成一份库存统计时，数据库可以在写入整批数据时沿用已读取的列信息，省去逐行重复读取。

</details>

<details>
<summary>重新保存查询结果时，整批写入共用一份备份</summary>

例如重新汇总订单金额时，数据库会备份更新前的数据。如果写入失败，可以用这份备份恢复原来的结果。

</details>

[查看更新日志](CHANGELOG.md)
