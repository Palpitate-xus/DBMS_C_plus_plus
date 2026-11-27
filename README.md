# DBMS C++

用 C++ 编写的数据库。你可以用 SQL 建表、查数据和修改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

[安装和运行](docs/MANUAL.md#1-快速开始) · [查阅文档](docs/README.md)

## 最近更新

<details>
<summary>读写日志时少做重复操作</summary>

数据库可以直接读写日志中需要的位置，省去先定位再读写的步骤。意外退出后，重启读取日志也能少做一步。

</details>

<details>
<summary>批量导入更快了</summary>

例如导入一批订单时，数据库可以复用已经查到的文件位置，少做几次重复查找。

</details>

<details>
<summary>写错的日志位置会被拒绝</summary>

把日志位置填成 `bad` 时，数据库会报错。批量导入时也会检查每一行，可以选择跳过格式写错的行。

</details>

[完整更新日志](CHANGELOG.md)
