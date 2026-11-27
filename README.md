# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询和修改数据。可用命令行工具 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>接收名称时保留完整字符</summary>

把长文字转成名称时，会在完整字符处截断。客户端也可以用二进制格式发送单个名称或一组名称。

</details>

<details>
<summary>日志位置转成文字时格式一致</summary>

日志位置 `00/f` 转成文字时会显示为 `0/F`。如果把日志位置直接转成整数，数据库会提示类型不匹配。

</details>

<details>
<summary>客户端发送长小数时能保留小数位</summary>

修复了客户端传入某些长小数时会报错的问题。数据库读取后会保留小数位，包括末尾的零。

</details>

[完整更新日志](CHANGELOG.md)
