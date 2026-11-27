# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查数据和修改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

[安装和运行](docs/MANUAL.md#1-快速开始) · [查阅文档](docs/README.md)

## 最近更新

<details>
<summary>批量导入更快了</summary>

例如导入一批订单时，数据库可以复用已经查到的文件位置，少做几次重复查找。

</details>

<details>
<summary>写错的日志位置会被拒绝</summary>

把日志位置填成 `bad` 时，数据库会报错。批量导入时也会检查每一行，可以选择跳过格式写错的行。

</details>

<details>
<summary>同一个日志位置可以合并统计</summary>

两条记录的日志位置即使分别写成 `0/F` 和 `0/f`，也可以归到一组。只想列出不同的位置时，这两种写法只会显示一次。

</details>

[完整更新日志](CHANGELOG.md)
