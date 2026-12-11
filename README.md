# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>用多张包裹清单一次查到对应订单 · 2026-12-11</summary>

不必一张张查。重量写成 `1.0` 或 `1.00` 都能匹配，同一张清单写两次也不会多返回一条订单。

</details>

<details>
<summary>查找并锁定订单，不会因重量写法不同而漏掉 · 2026-12-11</summary>

需要查到订单并防止它被别人同时修改时，`1.0` 和 `1.00` 也算同一个重量。默认设置下，如果等锁时订单被改了，数据库会用改后的清单重新判断它是否符合查询条件。

</details>

<details>
<summary>按一张包裹清单查订单，不用逐行找 · 2026-12-11</summary>

清单不允许重复且有新版索引时，数据库可以直接找到对应的订单。已有索引可继续用，重建后就能用上这项改进。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
