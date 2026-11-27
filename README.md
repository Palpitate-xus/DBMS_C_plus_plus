# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询和修改数据。可用命令行工具 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>可以查看日志已保存到磁盘的位置</summary>

用 SQL 就能分别查看日志写到了哪里，以及哪部分已经确认保存到磁盘。

</details>

<details>
<summary>启动时少读一遍日志</summary>

数据库启动时会检查日志是否完整，并记下最后一条记录，方便接着写入。现在读一遍就能完成这两件事。

</details>

<details>
<summary>意外退出后，重启更快了</summary>

重启恢复数据时，数据库会接着读已经打开的日志文件，减少反复打开文件的时间。

</details>

[完整更新日志](CHANGELOG.md)
