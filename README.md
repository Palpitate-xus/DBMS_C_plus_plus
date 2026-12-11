# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>报表要算的组太多时，可以分批算 · 2026-12-11</summary>

把两张表连起来做报表时，如果类别太多，数据库可以把暂时算不下的组放进临时文件，分批读回来算。小报表仍可以直接在内存里算。

</details>

<details>
<summary>两张表连起来，也能直接算小计 · 2026-12-11</summary>

把订单和商品连起来，就能在同一条查询里按商品类别算小计和总计。以前需要先把连接结果单独整理出来再统计。

</details>

<details>
<summary>可以让重复的小计规则只算一次 · 2026-12-11</summary>

一张报表可以同时按部门和团队做小计。如果两套规则都要算同一种小计，可以要求数据库只算一次。需要保留重复小计的报表不受影响。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
