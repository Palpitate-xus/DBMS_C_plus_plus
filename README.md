# DBMS C++

用 C++ 写的关系数据库，支持用 SQL 建表、查询和修改数据。可以直接运行，也可以用 `psql` 连接。

[安装与运行](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>同时改库存时，会按最新数量重新判断</summary>

一笔库存修改在等待另一笔提交后，会用提交后的库存重新检查要更新、删除还是跳过。

</details>

<details>
<summary>同步库存时，可以查出数量和备注再更新</summary>

例如从补货表查出同一件商品的数量和备注，一起写回库存表。

</details>

<details>
<summary>同步库存时，可以一次改好几列</summary>

例如把当前库存和预留库存的数量互换，两项都会读取修改前的数量。

</details>

[查看更新日志](CHANGELOG.md)
