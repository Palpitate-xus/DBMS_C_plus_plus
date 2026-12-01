# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [支持哪些功能](docs/compatibility-contract.md) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>只看一页时，排序少写临时文件</summary>

例如，按价格排序只取前 20 件商品。如果排序需要用磁盘，数据库会少写一些排在后面的商品。查到的商品和顺序不变。

</details>

<details>
<summary>内存不够时，也能对分组统计结果排序</summary>

例如，把订单总表和各地区的子表放在一起统计，再给各地区的结果排序。如果内存放不下，数据库会把部分结果暂存到磁盘，再继续排序。

</details>

<details>
<summary>可以把各组小计排在总计前面</summary>

例如，先列出各地区的订单数，再列一行总计。没填地区的订单也可以单独列出，仍会计入总数。

</details>

[查看更新日志](CHANGELOG.md)
