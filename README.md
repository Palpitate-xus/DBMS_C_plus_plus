# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>统计金额时，可以边读边算 · 2026-12-11</summary>

把订单和商品连起来做报表时，用小数存储的金额可以边读边加，算平均值也不用先保存每笔金额。要先去掉相同金额时，数据多了可以分批处理。

</details>

<details>
<summary>算整数总和和平均值，不必把每行留到最后 · 2026-12-11</summary>

把几张表连起来做统计时，可以边读边算总和与平均值。要先去掉重复的整数时，如果不同的值太多，也可以分批处理。

</details>

<details>
<summary>报表要算的组太多时，可以分批算 · 2026-12-11</summary>

把两张表连起来做报表时，如果类别太多，数据库可以把暂时算不下的组放进临时文件，分批读回来算。小报表仍可以直接在内存里算。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
