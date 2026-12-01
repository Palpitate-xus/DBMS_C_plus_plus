# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以用 SQL 建表、写入和查询数据，也可以用 PostgreSQL 的 `psql` 客户端连接。

## 快速开始

在 Linux 上装好[编译依赖](docs/PACKAGING.md#编译依赖)，然后下载并编译。

```sh
git clone https://github.com/Palpitate-xus/DBMS_C_plus_plus.git
cd DBMS_C_plus_plus
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

编译后，按手册[启动数据库](docs/MANUAL.md#运行)，然后[运行第一条查询](docs/MANUAL.md#first-query)。

## 最近更新

<details>
<summary>内存不够也能给各地区的统计结果排序</summary>

把分表里的订单放在一起统计时，如果排序用的内存不够，数据库会把部分结果暂存到磁盘。只看一小页而且内存够用时，排序不需要写临时文件。

</details>

<details>
<summary>各地区的订单统计可以排在总计前面</summary>

没填地区的订单可以单独列出，也会计入总数。按页查看时，整份结果仍然先列各地区的统计，最后列总计。

</details>

<details>
<summary>每个地区可以用不同的最低订单数</summary>

查询可以从另一张表读取各地区的要求。比如两个地区各有两笔订单，要求至少两笔的会显示，要求至少三笔的不会显示。

</details>

[查看更新日志和历史记录](CHANGELOG.md)

## 文档

[使用手册](docs/MANUAL.md#1-快速开始) · [支持的功能和限制](docs/compatibility-contract.md) · [全部文档](docs/README.md)
