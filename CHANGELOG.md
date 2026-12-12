# 更新日志

<details>
<summary>升级后可以删除部分旧版遗留的函数 · 2026-12-12</summary>

旧版缺少目录记录的函数可按参数类型删除，另一份函数占用同一编号时也能保留它自己的目录记录。改名或移动函数时，已确认归属的目录记录会反映当前函数内容。

[测试结果](docs/test-report.md#routine-old-catalog-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-old-catalog-cost-20261212)

</details>

<details>
<summary>意外重启后仍能管理已保存的函数 · 2026-12-12</summary>

创建、替换、改名、移动或删除函数的事务提交后，意外重启仍会保留这次改动。用 `IF EXISTS` 跳过不存在的函数时，可以省去备份数据库的开销。

[测试结果](docs/test-report.md#routine-catalog-recovery-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-drop-cost-20261212)

</details>

<details>
<summary>创建函数时会检查重复的参数名 · 2026-12-12</summary>

创建或替换函数时，写重复的参数名会收到明确错误。修改一组参数类型对应的函数时，可以直接读取该函数的定义。

[测试结果](docs/test-report.md#routine-parameter-names-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-replace-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
