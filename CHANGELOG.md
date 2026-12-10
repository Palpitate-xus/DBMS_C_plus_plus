# 更新日志

<details>
<summary>2026-12-10 · 可以把一组字段转成自定义类型</summary>

用 `ROW(...)` 组合几个值，再转成自己定义的类型。SQL 函数可以接收和返回这个值，客户端也可以按字段读取二进制结果。空值和空字符串仍不同。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#named-row-values-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#named-row-value-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 自定义的多字段类型可以写进函数定义</summary>

先用 `CREATE TYPE` 定义一组字段，再把这个类型写进函数的参数或返回声明。修改字段或改名时保留类型编号，重启后仍能读取这些定义。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#composite-type-catalog-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 类型和函数没改，就不用重新整理</summary>

类型和函数的定义没变时，数据库复用上次整理好的内容，不用重新生成要保存的文件内容。其他连接改了定义，或文件需要恢复时，仍按原规则检查和处理。

[测试结果](docs/test-report.md#type-routine-images-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#type-routine-image-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
