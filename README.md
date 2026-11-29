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
<summary>一批导入可以发现重复修改的订单</summary>

如果一批数据里两条记录都想修改同一张订单，数据库会指出这次冲突，并撤销整批修改。

</details>

<details>
<summary>撤销一批改动时，减少重复写盘</summary>

一起撤销多笔订单的修改时，数据库会集中写盘。重启后仍能读到修改前的订单。

</details>

<details>
<summary>同时提交和撤销同一笔改动时，只会成功一次</summary>

一个连接要求提交，另一个同时要求撤销。数据库只处理其中一个请求，避免双方都收到成功提示。

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
