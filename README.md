# DBMS C++

一个用 C++ 编写的关系型数据库。可以用 PostgreSQL 的命令行工具 `psql` 连接，用 SQL 建表、读写数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>IP 地址转成文字后，末尾的 /32 和 /128 也会显示</summary>

例如，直接查询会看到 `192.0.2.7`，用 `address::text` 导出会得到 `192.0.2.7/32`。IPv6 主机地址会带上 `/128`。如果保存的是 `192.0.2.7/24`，导出时也会保留 `/24`。

</details>

<details>
<summary>用大于号给订单排序时，编号最大的排在前面</summary>

用 `ORDER BY id USING >` 查询时，现在会从最大的订单号往回读。在有 1,536 笔订单的测试表里，取编号最大的 12 笔只读了 12 笔。

</details>

<details>
<summary>订单可以按「待发货 → 已发货 → 已签收」排序</summary>

建表前按发货顺序定义这三个状态，查询时就能用 `ORDER BY stage` 先列出待发货的订单，再列出已发货和已签收的订单。

</details>

[查看更新日志](CHANGELOG.md)
