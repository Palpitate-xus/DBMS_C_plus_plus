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
<summary>同时使用同一个唯一编号，只能保存一笔</summary>

例如，两个人同时把不同工单改成编号 30，后来的修改会先等待。前一笔保存成功后，后一笔会收到重复编号提示。前一笔撤销后，编号 30 可以继续使用。

</details>

<details>
<summary>批量改唯一编号时少查文件</summary>

修改多笔订单的唯一编号时，数据库会一起读取这批记录所需的信息，减少重复查文件。

</details>

<details>
<summary>多人改编号时，会等旧编号释放</summary>

例如，甲把编号 10 改成 11，乙想用编号 10。甲提交修改后，乙就可以用 10。如果甲撤销修改，编号 10 仍被占用。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
