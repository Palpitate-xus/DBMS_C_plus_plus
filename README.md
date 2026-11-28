# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以用 `psql` 连接它，用 SQL 建表、查询和修改数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [建表并查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>一次填入几百个默认值更快了</summary>

在一张有 512 列的表里，每列默认填 7 时，上次测得插入一行约需 29 毫秒。这次每列改用算式 `3+4` 时，插入一行从 366–379 毫秒降到 35–38 毫秒。两组数据都在本机磁盘上测得。

</details>

<details>
<summary>名为“*”的列也能用来计算和检查数据</summary>

如果一列的名字就是星号，现在可以给它加上双引号，写 `"*"+1`。这一列填 7，计算列就会存入 8。也可以写 `CHECK ("*" > 0)`，阻止写入零或负数。

</details>

<details>
<summary>删掉最后一列，表里的行还在</summary>

一张表原来有两行，删掉最后一列后，再插入一行，`COUNT(*)` 就会数出三行。这些行也可以删除，或在提交前用 `ROLLBACK` 撤销删除。

</details>

[查看更新日志](CHANGELOG.md)
