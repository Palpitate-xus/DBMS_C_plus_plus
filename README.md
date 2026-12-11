# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>大型报表计算排名和累计时，可以少占一些内存 · 2026-12-11</summary>

排名、累计和查上一行都可能用到前后的记录。记录太宽或太多时，数据库可以先放进临时文件，需要哪行再读回来。

</details>

<details>
<summary>报表算完小计，可以直接排名 · 2026-12-11</summary>

按商品类别汇总销量后，同一条查询就能给各类别排名，或按日期算累计销量。用来筛掉小计的条件会先执行，被筛掉的类别不会参与排名。

</details>

<details>
<summary>统计金额时，可以边读边算 · 2026-12-11</summary>

把订单和商品连起来做报表时，用小数存储的金额可以边读边加，算平均值也不用先保存每笔金额。要先去掉相同金额时，数据多了可以分批处理。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
