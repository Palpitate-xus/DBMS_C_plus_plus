# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询和修改数据。可用命令行工具 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>日志位置转成文字时格式一致</summary>

日志位置 `00/f` 转成文字时会显示为 `0/F`。如果把日志位置直接转成整数，数据库会提示类型不匹配。

</details>

<details>
<summary>客户端发送长小数时能保留小数位</summary>

修复了客户端传入某些长小数时会报错的问题。数据库读取后会保留小数位，包括末尾的零。

</details>

<details>
<summary>可以用下划线分隔数字</summary>

写 SQL 或导入数值时，`1_000` 会按 1000 读取。也可以用十六进制写法，例如 `0x20` 等于 32。

</details>

[完整更新日志](CHANGELOG.md)
