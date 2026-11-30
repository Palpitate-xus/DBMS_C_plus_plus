# DBMS C++

这是一个用 C++ 编写的关系型数据库。可以直接在终端运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接。

## 快速开始

1. [在 Linux 上编译数据库](docs/MANUAL.md#编译)
2. [启动数据库并登录](docs/MANUAL.md#运行)
3. [示例：建表、写入和查询订单](docs/MANUAL.md#first-query)

[全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以查询哪些表和列正在同步</summary>

例如，订单和退款分别存在两张表里。查询 `pg_publication_tables` 可以看到一条同步规则选了哪些表，以及每张表会同步哪些列。其他连接要等到提交后，才会看到你刚改的名单。

</details>

<details>
<summary>回到保存点后，会释放后来加的表锁</summary>

例如，先查询订单，设一个保存点，再写入退款表。回到保存点后，另一连接就可以独占退款表。先前查询订单时取得的锁会一直保留到事务结束。

</details>

<details>
<summary>父表和子表可以一起删除</summary>

例如，地区订单表继承了总订单表。现在可以在一条 `DROP TABLE` 命令里同时写出两张表的名字，先写哪张都可以。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
