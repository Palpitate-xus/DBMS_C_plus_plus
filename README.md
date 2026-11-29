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
<summary>导入更新时也检查每条记录的权限</summary>

导入工单遇到已有记录时，数据库会检查你能否读写拟导入的内容、已经保存的内容和修改结果。

</details>

<details>
<summary>导入遇到正在修改的工单时，会先等待</summary>

按唯一工单编号导入时，如果有人正在修改这张工单，导入会等对方完成，再用最新内容决定是否更新。

</details>

<details>
<summary>一批导入可以发现重复修改的订单</summary>

如果一批数据里两条记录都想修改同一张订单，数据库会指出这次冲突，并撤销整批修改。

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
