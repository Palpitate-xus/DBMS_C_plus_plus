# DBMS C++

一个用 C++ 编写的关系型数据库。可以在终端里用 SQL 建表、查询和修改数据，也可以用 PostgreSQL 客户端 `psql` 连接。

## 快速开始

在 Linux 上安装[编译依赖](docs/PACKAGING.md#编译依赖)，然后在项目根目录运行以下命令，查看编译出的数据库版本。

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

[启动数据库并登录](docs/MANUAL.md#运行)后，试着添加两笔订单，再查出数量至少为 3 的那一笔。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

查询结果只有一行，订单编号为 2，数量为 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md) · [与 PostgreSQL 的功能对比](docs/postgresql-comparison.md) · [性能测试报告](docs/performance-report-2026-10-30.md)

## 最近更新

<details>
<summary>按权限筛选账号时，能查到正确的名单</summary>

如果应用用数字记录权限，过去查“谁可以导出”可能会列出整张表。现在只返回带有导出标记的账号。

</details>

<details>
<summary>用字符编码写入的表情能原样读回</summary>

有些应用会把表情写成字符编码。现在这样保存「雪😀」，查出来仍是「雪😀」。编码写错时会收到错误提示。

</details>

<details>
<summary>分两行写的文字会完整保存</summary>

在 SQL 里把单引号括起来的“待”和“发货”分两行写，现在能保存为“待发货”。以前查询可能只读到“待”。

</details>

[查看更新日志与历史记录](CHANGELOG.md)
