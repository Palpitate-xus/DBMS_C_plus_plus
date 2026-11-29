# DBMS C++

一个用 C++ 编写的关系型数据库。你可以在终端运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接，建表、写入和查询数据。

## 快速开始

在 Linux 上装好[编译依赖](docs/PACKAGING.md#编译依赖)后，在项目根目录编译并查看版本号。

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

[启动数据库并登录](docs/MANUAL.md#运行)后，试着写入两笔订单，查出数量至少为 3 的订单。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

查询返回一行，订单编号为 2，数量为 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md) · [与 PostgreSQL 的功能对比](docs/postgresql-comparison.md) · [性能测试报告](docs/performance-report-2026-10-30.md)

## 最近更新

<details>
<summary>按部门汇总时，除以零会提示错误</summary>

按每小时完成的件数给记录排序时，如果工时为零，查询会报错。以前分组汇总时可能漏报。先排除零工时记录，就能算出各部门的结果。

</details>

<details>
<summary>可以只查出有导出权限的账号</summary>

如果应用用数字记录权限，过去查“谁可以导出”可能会列出整张表。现在只返回带有导出标记的账号。

</details>

<details>
<summary>用字符编码写入的表情能原样读回</summary>

应用把表情写成字符编码时，数据库能还原原文。例如，保存「雪😀」后，查出来的仍是「雪😀」。编码写错时会收到错误提示。

</details>

[查看更新日志与历史记录](CHANGELOG.md)
