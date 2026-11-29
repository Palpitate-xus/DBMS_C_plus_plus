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
<summary>批量更改订单的配送区，保存更快了</summary>

多笔订单换到已有的配送区时，数据库能直接找到对应的记录，省去反复查整张表的时间。

</details>

<details>
<summary>可以一起改配送区编号和使用它的订单</summary>

把检查设为保存时进行，就能先改配送区编号，再改订单。如果保存时还有订单用了旧编号，这次修改会全部撤销。

</details>

<details>
<summary>改公式后，订单里的商品编号仍要有效</summary>

如果修改商品编号的公式，数据库会检查算出的编号是否存在于商品表中。编号找不到时会报错，并保留原来的公式和数据。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
