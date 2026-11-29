# DBMS C++

用 C++ 编写的 SQL 数据库。可以用内置命令行，也可以用 `psql` 连接。

## 快速开始

在 Linux 上安装依赖后，在项目根目录编译。[编译依赖](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

启动并登录后，建一张订单表，写入两笔订单，再查出数量至少为 3 的订单。[启动和登录步骤](docs/MANUAL.md#运行)

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

结果是订单 2，数量 5。

[使用手册](docs/MANUAL.md#目录) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>多人改编号时，会等旧编号释放</summary>

例如，甲把编号 10 改成 11，乙想用编号 10。甲提交修改后，乙就可以用 10。如果甲撤销修改，编号 10 仍被占用。

</details>

<details>
<summary>两张工单可以直接对调编号</summary>

修改时可以把工单 1 和工单 2 的编号一次对调。把编号检查设在这次修改结束时，数据库就会根据对调后的结果判断有没有重复。

</details>

<details>
<summary>同时改多个配送区编号，保存更快了</summary>

一次更改多个配送区的编号并更新对应订单时，数据库可以一起核对旧编号，省去逐个查表的时间。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
