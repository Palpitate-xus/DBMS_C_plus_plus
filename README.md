# DBMS C++

这是一个用 C++ 编写的数据库。用 `psql` 连接后，可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>一列可以保存更多日期范围或数值范围</summary>

可以把更长的一组范围保存到表里，再查询、修改或排序。

</details>

<details>
<summary>可以给一组日期范围或数值范围排序</summary>

先按起点排，起点相同时再按终点排。比如一组活动日期，可以按各自的开始日期排好。

</details>

<details>
<summary>可以给数组里的值排序</summary>

一组数字或文字可以从小到大排，也可以倒着排。空值可以放在最前面或最后面。

</details>

[完整更新日志](CHANGELOG.md)
