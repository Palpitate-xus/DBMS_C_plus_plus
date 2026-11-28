# DBMS C++

一个用 C++ 写的数据库。用 `psql` 连上后，就可以用 SQL 建表、查数据和改数据。

[快速上手](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>可以先从两组里各挑一条记录，再合并</summary>

例如，先从两个仓库各找出库存最多的一件商品，再合并结果。

</details>

<details>
<summary>可以同时比较一条记录里的两个编号</summary>

例如，把商品编号和仓库编号一起与查出来的一条记录比较。查到多条记录时会报错。

</details>

<details>
<summary>按多个编号一起查找更快</summary>

测试中，按商品编号和仓库编号一起查找时，如果匹配项在表的最后一行，或者没有匹配项，查询都更快了。

</details>

[查看更新日志](CHANGELOG.md)
