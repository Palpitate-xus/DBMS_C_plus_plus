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
<summary>订单统计太多时，排序会分批处理</summary>

地区很多时，如果全部统计结果排不进当前的内存额度，数据库会先写临时文件，再合并结果。只看一小页时，只要内存够用就不写盘。

</details>

<details>
<summary>先列各地区的订单，再列总计</summary>

五笔订单里有一笔没填地区。查询可以把这笔单独列在地区统计里，再另列全部五笔的总计。按页查看时也保持这个顺序。

</details>

<details>
<summary>按各地区自己的门槛筛选订单统计</summary>

两个地区各有两笔订单。地区 1 要求至少两笔，地区 2 要求至少三笔。查询可以从另一张表读取这两个要求，结果只留下地区 1。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
