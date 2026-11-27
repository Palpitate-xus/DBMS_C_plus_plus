# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询、添加、更新和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>计算日志增加了多少字节更快了</summary>

用 SQL 比较两次读到的日志位置时，数据库省去了多次重复检查。

</details>

<details>
<summary>可以用 SQL 查看数据库写了多少日志</summary>

在批量导入前后各查一次日志位置，就能算出这次导入期间增加了多少字节。

</details>

<details>
<summary>意外退出后，数据库重启得更快了</summary>

如果退出前的写入都已提交，重启时会少读两遍日志。

</details>

[完整更新日志](CHANGELOG.md)
