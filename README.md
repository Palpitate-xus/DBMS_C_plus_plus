# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询、添加、更新和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>添加和修改记录时，少查几次表结构</summary>

数据库记录改动时，可以直接用当前事务已经读过的表结构。例如批量添加订单时，每笔订单都能省掉几次重复检查。

</details>

<details>
<summary>读写数据时，检查数据是否损坏更快了</summary>

数据库读取表里的数据、写入修改记录时，检查数据是否损坏所花的时间更少。原有数据库可以直接打开。

</details>

<details>
<summary>连续写入大表更快了</summary>

例如批量添加订单时，数据库会记住哪里已经放不下新记录，下一笔订单可以直接跳过这些位置。

</details>

[完整更新日志](CHANGELOG.md)
