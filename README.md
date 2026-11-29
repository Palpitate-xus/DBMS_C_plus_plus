# DBMS C++

用 C++ 编写的关系型数据库。可以用自带的命令行或 PostgreSQL 客户端 `psql` 执行 SQL。

## 快速开始

在 Linux 上安装编译依赖，然后在项目根目录运行以下命令。[依赖列表](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

首次使用请先按手册启动数据库并登录。下面的例子建一张订单表，再查出订购数量至少为 3 的订单。[启动和登录](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

结果只有一行，订单编号是 2，订购数量是 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>汇总班次编号时，可以把工时未填的班次排在最后</summary>

列出每个部门的班次编号时，可以先按工时排序，把没填工时的班次放在最后，再按编号排列工时相同的班次。以前这样写会报错。

</details>

<details>
<summary>修复按工时筛选时漏算记录的问题</summary>

过去，按自动换算的分钟数筛选时，报表可能把 2 小时的记录漏掉。现在统计超过 60 分钟的记录，这一条也会计入所在部门。

</details>

<details>
<summary>按部门合计工时，能区分零工时和未填工时</summary>

一个部门填了 0 小时，合计就是 0 分钟。如果整个部门都没填，合计结果会留空。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
