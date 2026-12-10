# DBMS C++

一个用 C++ 写的数据库。你可以用 SQL 建表、写入和查询数据，也可以用 `psql` 从命令行连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [试查两笔订单](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以一次改好多个字段 · 2026-12-10</summary>

还没被表使用的一组字段，可以一次加、删或改类型。有一项出错，就不改任何一项。

</details>

<details>
<summary>已存入表的数据可以改字段名 · 2026-12-10</summary>

可以把存好的「备注」字段改叫「留言」，原来的内容不会变。

</details>

<details>
<summary>多项信息可以一起从文本读入 · 2026-12-10</summary>

把商品编号和备注一起写成 `(7,待发货)`，数据库就能分别读成数字和文字。写错类型时会报错。

</details>

[更新详情与历史记录](CHANGELOG.md)
