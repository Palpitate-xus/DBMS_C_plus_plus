# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、保存和查询数据，也可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>给包裹加字段，可以保留无关索引 · 2026-12-11</summary>

比如给包裹加上重量，按订单编号查找用的索引可以原样保留。不用先删掉索引再建一次。

</details>

<details>
<summary>应用程序能按原类型读回整张包裹清单 · 2026-12-11</summary>

编号还是整数，空项也还在。使用二进制结果的程序可以直接读回每个包裹的字段，不用自己拆分文本。

</details>

<details>
<summary>只用订单编号计算，不必读包裹清单 · 2026-12-11</summary>

同一行里既有编号也有清单时，只算 `订单编号 + 1` 不必读清单。给包裹加上重量后，只查第一个包裹，也不必逐个处理其他包裹。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
