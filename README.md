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
<summary>服务器重启后，等待工单编号的导入可以继续</summary>

甲留下一张待确认的工单后，服务器重启了。乙导入的工单也用了这个编号。乙选择跳过重复编号，数据库就会等甲作决定。甲确认保存，乙会跳过这张工单。甲撤销，乙就能用这个编号。

</details>

<details>
<summary>导入工单遇到已占用的编号，可以跳过</summary>

甲正在保存编号 30 的工单，乙也要导入一张编号 30 的工单。乙选择跳过重复编号，数据库会先等甲。甲保存成功，乙会跳过这张。甲撤销，乙就能导入这张。

</details>

<details>
<summary>两张工单同时填同一个编号，只能保存一张</summary>

如果工单编号不能重复，甲给一张工单填了 30，还没确认保存，乙也给另一张工单填了 30，数据库会让乙先等。甲确认保存，乙就会收到重复编号提示。甲撤销，乙就能用 30。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
