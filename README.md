# DBMS C++

这是一个用 C++ 编写的关系数据库。启动后可用 `psql` 连接，再用 SQL 建表、查询和修改数据。

[编译和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>写入库存前可以先修改或跳过记录 · 2026-12-11</summary>

可以在新增库存前补齐缺少的数量，也可以按规则跳过某条记录。合并和批量导入时也可以这样处理。

</details>

<details>
<summary>库存合并可以自动记下每笔改动 · 2026-12-11</summary>

开启记录后，可以查到每次合并增加、修改或删除了哪些库存记录，也能看到各仓库的改动。

</details>

<details>
<summary>合并库存时直接修改各仓库的库存表 · 2026-12-11</summary>

已有商品在原来的仓库表里修改或删除，新商品写进总表。也可以选择只合并总表中的记录。

</details>

[更新详情和历史记录](CHANGELOG.md)
