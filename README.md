# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>只查一列并按它排序时更快 · 2026-12-27</summary>

查询只返回编号并按编号排序时，数据库只需保存一份编号。本机取 9,000 行，升序耗时减少 15.5%，降序减少 20.9%。按两列排序的对照查询慢了 3.7%。

[查看示例](docs/MANUAL.md#datum-sort-20261227) · [测试结果](docs/test-report.md#datum-sort-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#datum-sort-20261227)

</details>

<details>
<summary>只查编号时，排序可以省去正文 · 2026-12-27</summary>

从含长文本的表里取 1,900 个编号，新版在 4 MiB 内存里就能完成排序，省去了临时文件。另一次测试中，按主键升序取 9,000 行的耗时减少了 12.2%。

[查看示例](docs/MANUAL.md#forward-rows-20261227) · [测试结果](docs/test-report.md#forward-rows-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#forward-rows-20261227)

</details>

<details>
<summary>减少大批量查询的重复排序 · 2026-12-27</summary>

数据已经有序时，数据库会省去重复排序。在一万行表里按主键升序取 9,000 行，本机耗时从 275 降到 258 毫秒。把排序可用内存调低到 64 KiB 后，同一查询比上版少用 30% 的时间。

[用法](docs/MANUAL.md#ordered-batches-20261227) · [测试结果](docs/test-report.md#ordered-batches-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#ordered-batches-20261227)

</details>

[更新详情与历史](CHANGELOG.md)
