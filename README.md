# DBMS C++

一个用 C++ 编写的 SQL 数据库，支持自带命令行和 `psql`。

## 快速开始

在 Linux 上装好编译依赖后，在项目根目录运行下面两条命令。[编译依赖](docs/PACKAGING.md#编译依赖)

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

查询结果为 `(2, 5)`，对应订单 2，数量 5。

[使用手册](docs/MANUAL.md#目录) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>改表备份时，部分文件只读一遍</summary>

改公式会重新计算旧记录时，数据库先备份以便出错后恢复。有些文件现在边复制边检查内容，省去再读一遍备份文件。

</details>

<details>
<summary>单独改一列的公式或默认值更快了</summary>

换一列查询时用的公式，或改新记录默认填什么，数据库只需备好恢复这次修改所需的文件。

</details>

<details>
<summary>可以修改已有表里的计算公式</summary>

例如，把金额公式改成打九折，已保存的金额也会重新计算。取消公式后，已有金额会保留，以后可以手工填写。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
