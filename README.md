# DBMS C++

用 C++ 编写的关系型数据库。可以用自带的命令行或 PostgreSQL 客户端 `psql` 建表、写入数据和执行 SQL 查询。

## 快速开始

在 Linux 上装好[编译依赖](docs/PACKAGING.md#编译依赖)，在项目根目录编译数据库。

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

[启动数据库并登录](docs/MANUAL.md#运行)后，试试查出订购数量至少为 3 的订单。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

结果只有一笔订单，编号为 2，数量为 5。[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>工时表里的分钟数，默认在读取时换算</summary>

新建工时表时，可以只填小时数，读取分钟数时再自动换算。要在写入时算好并保存，在列定义末尾加上 `STORED`。已有表沿用建表时的设置。

</details>

<details>
<summary>没填工时的班次可以排在最后</summary>

列出每个部门的班次时，现在可以把没填工时的放在最后。两个班次工时相同，还可以按编号排序。

</details>

<details>
<summary>修复工时报表漏算班次的问题</summary>

一个班次填了 2 小时，换算成分钟就是 120。以前统计超过 60 分钟的班次时可能漏掉这一班，现在会计入所在部门。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
