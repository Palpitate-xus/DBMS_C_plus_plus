# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>向客户端导出很多短行时，数据库会把多行一起发送 · 2026-12-24</summary>

本机测试中，导出 4,096 行商品代码（每行两个字母）时，服务器只需写入 4 次就能发完这些行，原来需要 4,096 次。原来的导出语句和逐行读取方式都可以继续用。

[用法](docs/MANUAL.md#copy-batch) · [测试结果](docs/test-report.md#copy-send-20261224) · [导出耗时](docs/performance-report-2026-10-30.md#copy-send-20261224)

</details>

<details>
<summary>可以直接读写 GBK、GB18030 和 Windows-1252 等编码的 CSV 文件了 · 2026-12-24</summary>

从旧系统导出的中文商品表如果使用 GBK 编码，导入时加上 `ENCODING 'GBK'` 即可。需要保存生僻字或表情时，可以导出为 GB18030 或 UTF-8。

[使用示例](docs/MANUAL.md#copy-gb-20261224) · [测试结果](docs/test-report.md#copy-gb-20261224) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-gb-20261224)

</details>

<details>
<summary>分页查询减少了临时文件写入，时间列的统计更新更快了 · 2026-12-24</summary>

例如，查询销量前十的商品时，即使某条记录太大，排序需要写入磁盘，后续每批也只保留前十名。更新统计信息时，数据库会复用已经转换好的时间值。

[测试结果](docs/test-report.md#regression-20261224) · [性能对照](docs/performance-report-2026-10-30.md#sort-stats-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
