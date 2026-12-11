# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。支持一部分 PostgreSQL 功能，但不能直接替换 PostgreSQL。

## 快速开始

在 Linux 上装好[编译依赖](docs/PACKAGING.md#编译依赖)，下载并编译。

```bash
git clone https://github.com/Palpitate-xus/DBMS_C_plus_plus.git
cd DBMS_C_plus_plus
./scripts/build.sh
```

按[启动和登录步骤](docs/MANUAL.md#运行)连接数据库后，可以试着查一笔订单。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3;
```

结果只有一行，订单编号是 2，数量是 5。

[使用文档](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>合并清单时，按里面的值去重 · 2026-12-11</summary>

清单里写成 1.0 和 1.00 的金额现在算同一个值。合并、找交集和找差异时不用先把清单拆开。

</details>

<details>
<summary>查询里临时拼出的清单也能排序 · 2026-12-11</summary>

把重量、编号等信息装进清单后，可以直接按里面的字段排序。数字 2 会排在 10 前面，空值也按规则处理。

</details>

<details>
<summary>强制退出后，查询临时文件不会一直堆着 · 2026-12-11</summary>

大查询有时会把中间结果暂存到磁盘。新版会自动释放这些文件，也会在重启时清理旧版可能留下的空临时文件。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
