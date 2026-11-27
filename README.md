# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查数据和修改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

[安装和运行](docs/MANUAL.md#1-快速开始) · [查阅文档](docs/README.md)

## 最近更新

<details>
<summary>同一个日志位置可以合并统计</summary>

两条记录的日志位置即使分别写成 `0/F` 和 `0/f`，也可以归到一组。只想列出不同的位置时，这两种写法只会显示一次。

</details>

<details>
<summary>可以查找某个日志位置前后的记录</summary>

例如，想看某次导入结束后保存的记录，可以按当时记下的日志位置筛查。查找 `0/F` 时，写成 `0/f` 或 `0000/F` 的记录也能找到。

</details>

<details>
<summary>可以按日志的写入顺序排列记录</summary>

按日志位置从早到晚排列时，`0/F` 会排在 `0/10` 前面。同一位置有几种写法时，也会排在一起。

</details>

[完整更新日志](CHANGELOG.md)
