# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以只授予清空指定表的权限 · 2026-12-11</summary>

比如可以让值班人员清空导入表，不用给他们查看数据的权限。如果要连带清空引用这张表的其他表，也得有那些表的清空权限。

</details>

<details>
<summary>只能给一部分权限时，不必重来 · 2026-12-11</summary>

比如你可以允许同事查看订单，却不能允许他们修改。一次请求两种权限时，同事仍能查看，你也会收到提示，知道修改权限没有授予。

</details>

<details>
<summary>一条命令就能给多人设置多张表的权限 · 2026-12-11</summary>

比如同时允许两个人查看和修改订单及商品。不必逐条设置。如果有表名或角色名写错了，原有权限不会变。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
