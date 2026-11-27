# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询和修改数据。可用命令行工具 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>客户端发送长小数时能保留小数位</summary>

修复了客户端传入某些长小数时会报错的问题。数据库读取后会保留小数位，包括末尾的零。

</details>

<details>
<summary>可以用下划线分隔数字</summary>

写 SQL 或导入数值时，`1_000` 会按 1000 读取。也可以用十六进制写法，例如 `0x20` 等于 32。

</details>

<details>
<summary>可以按字节计算日志位置</summary>

用 SQL 可以算出两个日志位置相差多少字节，也可以从一个位置向前或向后移动指定字节数。

</details>

[完整更新日志](CHANGELOG.md)
