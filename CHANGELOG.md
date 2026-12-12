# 更新日志

<details>
<summary>批量查询商品的补货量更快 · 2026-12-12</summary>

例如，在一条查询里按 24 个商品编号查补货量，数据库可以省去重复的查表准备。实测普通查询的耗时中位数从约 107 毫秒降到 52 毫秒。

[测试结果](docs/test-report.md#correlated-reuse-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

</details>

<details>
<summary>升级后可以删除旧版留下的部分函数 · 2026-12-12</summary>

旧版意外重启后，有些函数还能调用，删除时却会报错。升级后可以用 `DROP FUNCTION` 指定参数类型删除对应的函数，同名函数仍然可用。

[测试结果](docs/test-report.md#routine-old-catalog-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-old-catalog-cost-20261212)

</details>

<details>
<summary>意外重启后，已保存的函数改动仍然生效 · 2026-12-12</summary>

创建、替换、改名、移动或删除函数后，只要改动已提交，服务意外重启后也会保留。用 `DROP FUNCTION IF EXISTS` 跳过不存在的函数也更快了。

[测试结果](docs/test-report.md#routine-catalog-recovery-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-drop-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
