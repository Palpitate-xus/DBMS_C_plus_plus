# DBMS C++

用 C++ 编写的数据库。用 `psql` 连接后，可以用 SQL 建表、查询、添加、修改和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>更新同一页里的记录，少写一份日志</summary>

更新一行时，如果新旧记录能放在同一页，数据库会把两处变化合写到一份日志里。

</details>

<details>
<summary>只改计数时，可以跳过长正文</summary>

例如给文章的阅读量加一，只取回新计数，数据库可以直接沿用原来保存的正文。

</details>

<details>
<summary>读取长正文时，少做重复工作</summary>

长正文会分成小块保存。寻找这些小块时，数据库可以直接使用已经读到的索引数据。

</details>

[完整更新日志](CHANGELOG.md)
