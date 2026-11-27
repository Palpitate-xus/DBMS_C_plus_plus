# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询和修改数据。可用命令行工具 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>可以按字节计算日志位置</summary>

用 SQL 可以算出两个日志位置相差多少字节，也可以从一个位置向前或向后移动指定字节数。

</details>

<details>
<summary>可以查看日志已保存到磁盘的位置</summary>

用 SQL 就能分别查看日志写到了哪里，以及哪部分已经确认保存到磁盘。

</details>

<details>
<summary>启动时少读一遍日志</summary>

数据库启动时会检查日志是否完整，并记下最后一条记录，方便接着写入。现在读一遍就能完成这两件事。

</details>

[完整更新日志](CHANGELOG.md)
