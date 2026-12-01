# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以在终端里用 SQL 建表、写入和查询数据，也可以用 PostgreSQL 客户端 `psql` 连接。

## 快速开始

在 Linux 上安装[编译依赖](docs/PACKAGING.md#编译依赖)后，从项目根目录运行：

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

[完整编译步骤](docs/MANUAL.md#编译) · [启动数据库](docs/MANUAL.md#运行) · [用 SQL 查询订单](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>按地区统计订单时，会一起算上子表里的订单</summary>

总表、地区表和下属门店一共存了五笔订单。按地区统计，两个地区各有两笔，没填地区的一笔单独成组。同一张表属于两个地区时，每笔订单只算一次。汇总后还可以用 `HAVING` 筛选地区或笔数。

</details>

<details>
<summary>查同一笔订单时，总表和地区表可以按各自的规则算金额</summary>

例如，地区表按当地价格算出 22 元，总表按统一价格算出 12 元。如果写入订单时就把金额存下来，从两张表查到的都是 22 元。

</details>

<details>
<summary>把订单总表加入同步名单时，已有的地区表也会加入</summary>

如果一张日报表同时属于两个地区，它在名单里只出现一次。以后新建的地区表可以单独加入。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
