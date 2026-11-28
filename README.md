# DBMS C++

用 C++ 写的关系数据库，支持用 SQL 建表、查询和修改数据。可以直接运行，也可以用 `psql` 连接。

[安装与运行](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>同步库存时，可以查出数量和备注再更新</summary>

例如从补货表查出同一件商品的数量和备注，一起写回库存表。

</details>

<details>
<summary>同步库存时，可以一次改好几列</summary>

例如把当前库存和预留库存的数量互换，两项都会读取修改前的数量。

</details>

<details>
<summary>同步库存时，可以恢复默认数量</summary>

可以把已有商品的库存数量改回表里设好的默认值，省去在同步命令里再写一遍数量。

</details>

[查看更新日志](CHANGELOG.md)
