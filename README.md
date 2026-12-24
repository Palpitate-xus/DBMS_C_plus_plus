# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>二进制导入也会检查自定义域的规则了 · 2026-12-15</summary>

例如，库存数量必须大于零。把这条规则定义成域后，用二进制 `COPY` 导入负数时，系统会撤销整批写入。

[使用示例](docs/MANUAL.md#copy-binary-domain)

</details>

[更新详情与历史](CHANGELOG.md)
