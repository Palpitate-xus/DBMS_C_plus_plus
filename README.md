# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以在终端里执行 SQL，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

## 快速开始

在 Linux 上安装编译依赖，然后在项目目录运行下面两条命令。[编译依赖](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

启动、登录并选择数据库后，运行下面的 SQL，试着从两笔订单中找出数量至少为 3 的订单。[启动和登录](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

查询返回订单 2，数量为 5。

[SQL 命令参考](docs/commandsList.md) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>修复保存后读回最小整数时的错误</summary>

现在保存编号 `-9223372036854775808` 并立即读回时，返回值与写入值一致。

</details>

<details>
<summary>重启后，导入仍会等待尚未确认的编号</summary>

一条记录还在等待确认时，即使服务器重启，导入也会等这个编号有结果。对方确认保存，导入就跳过这条。对方撤销，导入就能使用这个编号。

</details>

<details>
<summary>导入时可以跳过重复编号</summary>

选择跳过重复编号后，如果有人正在保存同一编号，导入会先等对方完成。对方保存成功就跳过这条，对方撤销就照常导入。

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
