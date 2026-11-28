# DBMS C++

一个用 C++ 写的关系数据库。用 `psql` 连接后，可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并时可以直接使用默认值</summary>

比如新增库存记录时，只需写出手头有的值，数据库可以自动编号并填上默认数量。

</details>

<details>
<summary>合并少量记录时，可以按主键直接找</summary>

比如给大商品表里的几件商品更新库存，数据库可以直接找到这几条记录，省去扫描整张表的时间。

</details>

<details>
<summary>合并少量记录时，省去重复统计</summary>

比如只改一件商品的库存，数据库可以按正常规则等修改积累到一定数量，再重算整张表的统计信息。

</details>

[查看更新日志](CHANGELOG.md)
