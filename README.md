# DBMS C++

一个用 C++ 编写的关系型数据库。可以在命令行里运行 SQL，也可以用 `psql` 连接。

## 快速开始

在 Linux 上安装依赖后，在项目根目录编译。[安装依赖](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

启动并登录后，试着保存两笔订单，找出数量至少为 3 的那一笔。[启动和登录](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

结果是订单 2，数量 5。

[使用手册](docs/MANUAL.md#目录) · [文档目录](docs/README.md) · [更新日志](CHANGELOG.md)

## 最近更新

<details>
<summary>导入工单遇到已占用的编号，可以跳过</summary>

例如，甲正在保存编号 30 的工单，乙导入的一批工单也有编号 30。如果导入时选择跳过重复编号，数据库会等甲确认。甲保存成功后跳过这张，甲撤销后就能导入这张。

</details>

<details>
<summary>两张工单同时填同一个编号，只能保存一张</summary>

如果工单编号不能重复，甲给一张工单填了 30，还没确认保存，乙也给另一张工单填了 30，数据库会让乙先等。甲确认保存，乙就会收到重复编号提示。甲撤销，乙就能用 30。

</details>

<details>
<summary>一次改多张工单的编号，少做重复检查</summary>

一次修改多张工单的编号时，数据库会记住已经查过的信息。一项修改 96 张工单编号的本机测试中，用时少了约七成。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
