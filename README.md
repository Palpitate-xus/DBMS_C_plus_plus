# DBMS C++

这是一个用 C++ 编写的数据库。用 `psql` 连接后，可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>可以一次保存多个日志位置</summary>

一列就能存下一组日志位置。可以留下空位，也可以指定从哪个下标开始编号。

</details>

<details>
<summary>名称太长时，不会截断半个汉字</summary>

把文字转成名称时，如果超过长度限制，数据库会在完整字符处截断。应用程序也可以一次传入多个名称。

</details>

<details>
<summary>同一个日志位置会显示成同一种写法</summary>

日志位置用来标记日志写到了哪里。把它转成文字显示时，`00/f` 和 `0/F` 都会显示为 `0/F`。

</details>

[完整更新日志](CHANGELOG.md)
