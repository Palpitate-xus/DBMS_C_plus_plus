# DBMS C++

这是一个用 C++ 编写的关系型数据库。可以直接在终端运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接。

## 快速开始

1. [在 Linux 上编译数据库](docs/MANUAL.md#编译)
2. [启动数据库并登录](docs/MANUAL.md#运行)
3. [示例：建表、写入和查询订单](docs/MANUAL.md#first-query)

[全部文档](docs/README.md)

## 最近更新

<details>
<summary>父表和子表可以一起删除</summary>

例如，地区订单表继承了总订单表。现在可以在一条 `DROP TABLE` 命令里同时写出两张表的名字，先写哪张都可以。

</details>

<details>
<summary>清空多张表时，可以逐张选择是否清空子表</summary>

例如，`TRUNCATE ONLY orders, shipments *` 会清空订单表、发货表和发货表的所有子表。订单表的子表会保留原来的记录。

</details>

<details>
<summary>直接删除父表时，错误消息会指出哪张子表依赖它</summary>

例如，只写 `DROP TABLE orders` 时，如果地区订单表仍然继承订单表，命令会停下来，并在错误消息中给出地区订单表的名字。两张表的数据都还在。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
