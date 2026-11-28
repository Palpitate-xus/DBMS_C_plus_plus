# DBMS C++

用 C++ 写的关系数据库，支持用 SQL 建表、查询和修改数据。可以直接运行，也可以用 `psql` 连接。

[安装与运行](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>同步库存时，可以自动给新商品编号</summary>

用一条 `MERGE` 命令同步库存时，数据库可以给新增商品自动编号，也可以按表的设置填上默认数量。

</details>

<details>
<summary>按编号同步库存，少改几件更快</summary>

如果表用商品编号来唯一识别每件商品（也就是主键），数据库可以直接找到要改的商品，省去扫描整张表的时间。

</details>

<details>
<summary>零星更新库存时，少做几次整表统计</summary>

连续同步几笔库存变动时，数据库会累计已经保存的改动，达到设定数量后才自动更新用来选择查询方式的统计信息。

</details>

[查看更新日志](CHANGELOG.md)
