# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>一条命令就能给多人设置多张表的权限 · 2026-12-11</summary>

比如同时允许两个人查看和修改订单。不必逐条授权或撤销。如果其中一张表或一个角色写错了，整条命令都不会留下半套权限。

</details>

<details>
<summary>改订单或删订单，也能按包裹清单快速找到目标 · 2026-12-11</summary>

给出一张或几张清单，数据库可以先找对应的订单，不必逐行检查整张表。默认设置下，如果等锁时订单被改了，数据库仍会检查改后的订单是否符合条件。

</details>

<details>
<summary>用多张包裹清单一次查到对应订单 · 2026-12-11</summary>

不必一张张查。重量写成 `1.0` 或 `1.00` 都能匹配，同一张清单写两次也不会多返回一条订单。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
