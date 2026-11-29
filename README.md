# DBMS C++

一个用 C++ 编写的关系型数据库。你可以在终端运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>插入记录时，在大表里找空位更快了</summary>

在模拟 65,536 个数据页的测试中，只有靠近末尾的一页能放下新记录。找到这一页的时间从约 52 微秒缩短到 2 微秒。整批插入的时间有涨有降。

</details>

<details>
<summary>按编号查前 512 条记录更快了</summary>

在有 1,120 条日志的表上，按编号取前 512 条，两轮本机磁盘测试都少用了约一成的时间。只取第一条时，用时基本相同。

</details>

<details>
<summary>修复了重启后显示“提交成功”却丢失修改的问题</summary>

有些应用会先让数据库准备好一笔修改，稍后再确认提交。过去，服务器如果在中途重启，最后可能显示提交成功，数据却还是原样。现在重连后确认提交，就能查到新记录，已删除的记录也会消失。

</details>

[更新详情](CHANGELOG.md) · [历史更新](docs/archive/CHANGELOG.md)
