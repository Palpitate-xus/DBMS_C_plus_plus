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
<summary>可以修改已有表的计算公式</summary>

例如把订单金额改成按九折计算。用公式保存的旧金额会重新计算。如果取消存储列的公式，已有金额会保留，以后可以手工填写。

</details>

<details>
<summary>算式写错列名，建表时就会报错</summary>

例如用单价乘数量自动算出订单金额。把数量的列名拼错时，建表或加列会直接指出找不到这一列。

</details>

<details>
<summary>工时表里的分钟数，默认在读取时换算</summary>

新建工时表时，可以只填小时数，读取分钟数时再自动换算。要在写入时算好并保存，在列定义末尾加上 `STORED`。已有表沿用建表时的设置。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
