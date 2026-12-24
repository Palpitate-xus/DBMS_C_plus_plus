# 更新日志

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

<details>
<summary>多列共用同一条规则时，批量导入更快了 · 2026-12-24</summary>

用 `COPY` 导入带自定义域的表时，同一条检查规则只需解析一次。每个值仍会单独检查。

[性能测试](docs/performance-report-2026-10-30.md#domain-syntax-20261224) · [约束和回滚测试](docs/test-report.md#domain-syntax-20261224)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
