# DBMS C++

这是一个用 C++ 编写的关系数据库。你可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

[编译和启动](docs/MANUAL.md#1-快速开始) · [第一次建表和查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>可以先选出记录，再合并库存 · 2026-12-12</summary>

例如，先从入库单里筛出已确认的商品，再更新现有库存或登记新商品。两步可以写在同一条 SQL 里。

</details>

<details>
<summary>函数可以用传入的数量更新库存 · 2026-12-12</summary>

把商品编号和数量传给函数，数据库就能更新已有商品或登记新商品，再把写入后的数量返回给调用方。

</details>

<details>
<summary>函数能判断这次有没有改动数据 · 2026-12-12</summary>

例如，更新库存时，函数可以判断是否真的更新了一条记录。商品不存在，或这次更新被跳过时，函数就能知道没有改动。

</details>

[查看更新日志和历史记录](CHANGELOG.md)
