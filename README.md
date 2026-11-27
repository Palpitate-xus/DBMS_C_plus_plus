# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查数据和修改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

[安装和运行](docs/MANUAL.md#1-快速开始) · [查阅文档](docs/README.md)

## 最近更新

<details>
<summary>重启恢复时少重复打开日志文件</summary>

数据库意外退出后，重启时会继续读取已经打开的日志文件。读完一段再换下一段，省去重复打开同一个文件。

</details>

<details>
<summary>读写日志时少做重复操作</summary>

数据库可以直接读写日志中需要的位置，省去先定位再读写的步骤。意外退出后，重启读取日志也能少做一步。

</details>

<details>
<summary>批量导入更快了</summary>

例如导入一批订单时，数据库可以复用已经查到的文件位置，少做几次重复查找。

</details>

[完整更新日志](CHANGELOG.md)
