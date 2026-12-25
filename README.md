# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>客户端能正确读取自定义类型的数字了 · 2026-12-25</summary>

用整数或定点数定义新类型后，客户端曾把查询结果当成文本。现在即使查询没有返回数据行，客户端也能读到正确的数字类型和小数位数。

[件数示例](docs/MANUAL.md#domain-output-20261225) · [测试结果](docs/test-report.md#domain-output-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#domain-output-20261225)

</details>

<details>
<summary>同时处理多段短文本的查询更快了 · 2026-12-25</summary>

把重复、反转、替换和拆分写在一条查询里，两轮耗时都从约 17.5 毫秒降到约 9 毫秒。还修复了部分函数忽略错误参数的问题。测试使用本机单连接，未开启编译优化。

[使用示例](docs/MANUAL.md#scalar-lookup-20261225) · [测试结果](docs/test-report.md#scalar-lookup-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#scalar-lookup-20261225)

</details>

<details>
<summary>在长文本里替换字符、提取末尾字段更快了 · 2026-12-25</summary>

从约 288 KiB 的文本中取出倒数第二段，两轮复测的耗时都减少了约 30%。在短文本上同时调用四个函数则慢了约 3% 至 4%。测试使用本机单连接，未开启编译优化。

[从路径里提取订单号](docs/MANUAL.md#string-transforms-20261225) · [测试结果](docs/test-report.md#string-transforms-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#string-transforms-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
