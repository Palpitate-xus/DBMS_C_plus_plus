# DBMS C++

用 C++ 编写的关系型数据库。可以用自带的命令行或 PostgreSQL 客户端 `psql` 执行 SQL。

## 快速开始

在 Linux 上装好编译依赖后，在项目根目录编译并查看版本号。[依赖列表](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

用已有账号登录数据库后，试着建一张订单表，查出订购数量至少为 3 的订单。[启动和登录](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

结果只有一行，订单编号是 2，订购数量是 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>修复按工时筛选时漏算记录的问题</summary>

过去，按自动换算的分钟数筛选时，报表可能把 2 小时的记录漏掉。现在统计超过 60 分钟的记录，这一条也会计入所在部门。

</details>

<details>
<summary>按部门合计工时，能区分零工时和未填工时</summary>

一个部门填了 0 小时，合计就是 0 分钟。如果整个部门都没填，合计结果会留空。

</details>

<details>
<summary>列名里有加号，也能正确分组</summary>

如果工时表有一列叫“早班+晚班”，现在可以按这列的值统计班次数。以前数据库有时会把列名里的加号当成加法。

</details>

[完整更新日志](CHANGELOG.md)
