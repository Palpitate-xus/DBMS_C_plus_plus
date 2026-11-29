# DBMS C++

用 C++ 编写的关系型数据库。你可以在终端或通过 PostgreSQL 客户端 `psql` 运行 SQL，建表、写入和查询数据。

## 快速开始

在 Linux 上安装编译依赖，然后在项目根目录运行以下命令。[安装依赖](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

登录后，试着写入两笔订单，查出数量至少为 3 的订单。[启动和登录步骤](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

查询返回一行，订单编号为 2，数量为 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>工时填小时，按部门汇总时可以看总分钟数</summary>

工时表里，A 部门填了 2 小时，B 部门填了 0 小时，C 部门还没填。现在按部门汇总时，会分别得到 120 分钟、0 分钟和空值。只统计每个部门有几条记录时，数据库会跳过用不到的备注。

</details>

<details>
<summary>列名里有加号，也能按这一列统计工时</summary>

如果导入的报表有一列叫“早班+晚班”，现在可以把这一列和自己算出的合计放在一起核对。以前数据库有时会把列名里的加号当成加法，算错班次数。

</details>

<details>
<summary>按部门汇总时，除以零会提示错误</summary>

按每小时完成的件数给记录排序时，如果工时为零，查询会报错。以前分组汇总时可能漏报。先排除零工时记录，就能算出各部门的结果。

</details>

[查看更新日志与历史记录](CHANGELOG.md)
