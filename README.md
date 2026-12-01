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
<summary>先列各地区的订单，再列总计</summary>

五笔订单里有一笔没填地区。查询可以把这笔单独列在地区统计里，再另列全部五笔的总计。按页查看时也保持这个顺序。

</details>

<details>
<summary>按各地区自己的门槛筛选订单统计</summary>

两个地区各有两笔订单。地区 1 要求至少两笔，地区 2 要求至少三笔。查询可以从另一张表读取这两个要求，结果只留下地区 1。

</details>

<details>
<summary>查看统计查询实际返回了几个分组</summary>

总表和地区表一共存了五笔订单，按地区统计后得到三组。现在可以看到这次查询读了哪些表、用了多少时间、最后返回了几组。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
