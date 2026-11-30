# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以在终端里运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接数据库。

## 快速开始

1. [在 Linux 上编译数据库](docs/MANUAL.md#编译)
2. [启动数据库并登录](docs/MANUAL.md#运行)
3. [建一张订单表，写入两笔订单并查询](docs/MANUAL.md#first-query)

[全部文档](docs/README.md)

## 最近更新

<details>
<summary>清空表前发现重复的父子关系，会保留原数据</summary>

如果数据库文件把同一张子表登记了两次，以前清空父表仍可能报告成功。现在会先提示文件损坏，父表和子表里的记录都会保留。

</details>

<details>
<summary>清空 64 行数据的表，两轮测试都更快</summary>

清空表前，数据库要备份原数据，以便出错时恢复。现在几个备份文件可以同时写入。在本机磁盘上清空一张 64 行的表，两轮测试分别快了约 23% 和 15%。其他大小的表有快有慢。[查看性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap)

</details>

<details>
<summary>清空表时误选了汇总视图，整条命令会停下来</summary>

假设订单明细存在表里，每日汇总存在物化视图里。如果在同一条 `TRUNCATE` 命令中写上这两个名字，数据库会指出哪个对象不能清空。订单明细和每日汇总都会保留。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
