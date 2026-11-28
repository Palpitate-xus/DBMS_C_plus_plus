# DBMS C++

一个用 C++ 写的数据库，支持用 SQL 建表、查询和修改数据。可以用 `psql` 连接。

[快速上手](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>按名称排序更快了</summary>

在一组测试中，把 2,048 行文字排好序，耗时从约 0.52 秒降到 0.05 秒。

</details>

<details>
<summary>合并清单时，可以指定名称的排列方式</summary>

例如，合并两份商品清单时，可以让大写字母开头的名称排在前面，先显示 `Zebra`，再显示 `apple`。

</details>

<details>
<summary>可以从合并后的清单里找记录</summary>

例如，先合并两个仓库的库存，再按商品编号查它在各仓库的库存。

</details>

[查看更新日志](CHANGELOG.md)
