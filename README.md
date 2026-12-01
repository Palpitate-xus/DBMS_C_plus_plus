# DBMS C++

DBMS C++ 是一个关系型数据库。你可以在终端里建表、写入数据、运行 SQL 查询，也可以用 PostgreSQL 客户端 `psql` 连接。

## 快速开始

在 Linux 上，从项目根目录运行下面三条命令即可编译并查看版本。

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

[编译前需要安装什么](docs/MANUAL.md#编译) · [启动数据库](docs/MANUAL.md#运行) · [写入并查询第一笔订单](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>同步订单表时，也会同步已有的地区子表</summary>

把订单表加入同步名单时，已有的地区子表也会加入。如果一张日报表同时属于两个地区，它的每条改动只会出现一次。后来新建的子表可以单独加入。

</details>

<details>
<summary>查看哪些表、哪些列会同步</summary>

查询 `pg_publication_tables` 可以看到哪些表在同步名单里、每张表选了哪些列。比如，你把退款表加进名单，提交后其他连接就能看到它。

</details>

<details>
<summary>回到保存点时，后来锁住的表会解锁</summary>

假设你先查了订单，设下保存点，然后写入退款表。用 `ROLLBACK TO` 回到保存点后，其他连接就可以独占退款表。订单表上的锁会保留到事务结束。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
