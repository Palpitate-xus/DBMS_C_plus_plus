# 更新日志

<details>
<summary>把几个值一起传给 SQL 函数 · 2026-12-10</summary>

例如，把商品编号 `7` 和备注「已发货」放在一起。用 `ROW(...)` 组合这两项，再转成自己定义的类型。SQL 函数可以一起接收或返回它们。备注没填和备注是空字符串，仍然是两回事。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#named-row-values-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#named-row-value-cost-20261210)

</details>

<details>
<summary>给一组字段起名，供函数重复使用 · 2026-12-10</summary>

用 `CREATE TYPE` 给「商品编号和备注」起名叫「商品信息」。以后写函数时，可以直接声明要接收或返回商品信息，不必再列一遍字段。重启后这些定义仍然有效。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#composite-type-catalog-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

</details>

<details>
<summary>保存时跳过没改过的类型和函数定义 · 2026-12-10</summary>

数据库会沿用上次整理好的内容，省去重复工作。另一个连接修改了定义，或文件需要恢复时，数据库仍会检查并处理变化。

[测试结果](docs/test-report.md#type-routine-images-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#type-routine-image-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
