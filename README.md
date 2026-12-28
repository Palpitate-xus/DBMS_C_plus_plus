# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>加快最小值、最大值和平均值查询 · 2026-12-28</summary>

在 12,000 行中筛出 9,000 行计算平均数量，耗时从 181.282 毫秒降至 5.880 毫秒。单独计算文本平均长度时，数据库现在也会记录扫描次数和行数。

[查询示例](docs/MANUAL.md#aggregate-dispatch-20261228) · [测试结果](docs/test-report.md#aggregate-dispatch-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#aggregate-dispatch-20261228)

</details>

<details>
<summary>减少统计长文本时的重复文件检查 · 2026-12-28</summary>

在 256 行长文本表上统计总字节数时，文件状态检查从 768 次减到 6 次。查询耗时从 14.780 毫秒变为 10.159 毫秒，减少 31.3%。

[查询示例](docs/MANUAL.md#aggregate-read-20261228) · [测试结果](docs/test-report.md#aggregate-read-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#aggregate-read-20261228)

</details>

<details>
<summary>更快地筛选文本和统计长度 · 2026-12-28</summary>

在 12,000 行里统计“青木”出现的次数，用时从 12.0 毫秒降到 5.5 毫秒。一起计算字符数、字节数和平均长度时，同一行的文本只需读取一次。整数求和和读取全部长文本字节数的用时有所增加。

[查询示例](docs/MANUAL.md#text-batch-20261228) · [测试结果](docs/test-report.md#text-batch-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#text-batch-20261228)

</details>

[更新详情与历史](CHANGELOG.md)
