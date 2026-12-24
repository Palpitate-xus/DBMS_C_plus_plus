# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以直接导入和导出 Windows-1252 等编码的 CSV 文件了 · 2026-12-24</summary>

例如，旧系统导出的商品表用 Windows-1252 保存了欧元符号。导入时加上 `ENCODING 'WIN1252'`，就能保留原来的价格和符号。

[用法与编码列表](docs/MANUAL.md#copy-encoding-20261224) · [测试结果](docs/test-report.md#copy-encoding-20261224) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-encoding-20261224)

</details>

<details>
<summary>分页查询减少了临时文件写入，时间列的统计更新更快了 · 2026-12-24</summary>

例如，查询销量前十的商品时，即使某条记录太大，排序需要写入磁盘，后续每批也只保留前十名。更新统计信息时，数据库会复用已经转换好的时间值。

[测试结果](docs/test-report.md#regression-20261224) · [性能对照](docs/performance-report-2026-10-30.md#sort-stats-20261224)

</details>

<details>
<summary>多列共用同一条规则时，批量导入更快了 · 2026-12-24</summary>

用 `COPY` 导入带自定义域的表时，同一条检查规则只需解析一次。每个值仍会单独检查。

[性能测试](docs/performance-report-2026-10-30.md#domain-syntax-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
