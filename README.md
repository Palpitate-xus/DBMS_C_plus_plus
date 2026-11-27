# DBMS C++

用 C++ 编写的数据库。用 `psql` 连接后，可以用 SQL 建表、查询、添加、修改和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>读取长正文时，少做重复工作</summary>

长正文会分成小块保存。寻找这些小块时，数据库可以直接使用已经读到的索引数据。

</details>

<details>
<summary>取回更新结果时，少读一次长正文</summary>

例如，增加文章阅读量并同时取回新计数时，数据库可以直接使用已经读过的正文。

</details>

<details>
<summary>只改阅读量时，长正文不用重写</summary>

例如，给文章的阅读量加一时，数据库可以保留原来的正文，减少写入的数据量。

</details>

[完整更新日志](CHANGELOG.md)
