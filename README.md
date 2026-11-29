# DBMS C++

用 C++ 编写的关系型数据库。可以在终端里建表、写入数据和运行查询，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>可以暂停一张表的复制预览</summary>

暂停期间，订单照常保存。重新开启预览并选择只记录新增订单，就能看到从那一刻起新加的订单。

</details>

<details>
<summary>把几百条日志写入另一张表更快了</summary>

在有 52 张表的测试库里，把 512 条日志的编号写入另一张表。两轮用时分别从 329 降到 218 毫秒、从 331 降到 235 毫秒。

</details>

<details>
<summary>插入记录时，在大表里找空位更快了</summary>

在一次模拟测试中，一张大表只有靠近末尾的位置能放下新记录。找到这个位置从约 52 微秒缩短到 2 微秒。整批写入有的更快，有的更慢。

</details>

[更新详情](CHANGELOG.md) · [历史更新](docs/archive/CHANGELOG.md)
