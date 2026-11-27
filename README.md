# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询、添加、更新和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>可以用 SQL 查看数据库写了多少日志</summary>

在批量导入前后各查一次日志位置，就能算出这次导入期间增加了多少字节。

</details>

<details>
<summary>意外退出后，数据库重启得更快了</summary>

如果退出前的写入都已提交，重启时会少读两遍日志。

</details>

<details>
<summary>批量写入占用的日志空间更少了</summary>

例如，批量添加订单时，数据库可以跳过数据文件里的空白，少写一些恢复时用的日志。

</details>

[完整更新日志](CHANGELOG.md)
