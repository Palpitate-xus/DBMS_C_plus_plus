# DBMS C++

一个用 C++ 写的关系数据库。用 `psql` 连接后，可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并少量记录时，省去重复统计</summary>

比如只改一件商品的库存，数据库可以按正常规则等修改积累到一定数量，再重算整张表的统计信息。

</details>

<details>
<summary>合并前，可以先挑出要处理的数据</summary>

比如只想把已确认的入库单合并到库存表，可以在同一条命令里先筛出这些单据，再更新或新增库存记录。

</details>

<details>
<summary>按编号合并数据更快</summary>

比如批量更新库存时，数据库可以先找出整数编号相同的商品，再检查其他条件，减少逐条比较的次数。

</details>

[查看更新日志](CHANGELOG.md)
