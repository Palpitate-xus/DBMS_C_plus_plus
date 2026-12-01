# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [支持哪些功能](docs/compatibility-contract.md) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>一次删除多行时，少写一些恢复日志</summary>

例如，一次删除一批旧订单时，如果多笔订单存在同一个数据页，数据库可以把这一页的改动合在一起记录。撤销和重启后仍能恢复到正确的结果。

</details>

<details>
<summary>可以从总表更新或删除子表里的记录</summary>

例如，在订单总表上修改一笔订单，就算它存在地区子表里也能找到。只想改总表时，可以加 `ONLY`。

</details>

<details>
<summary>只看一页时，排序少写临时文件</summary>

例如，按价格排序只取前 20 件商品。如果排序需要用磁盘，数据库会少写一些排在后面的商品。查到的商品和顺序不变。

</details>

[查看更新日志](CHANGELOG.md)
