# 更新日志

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

<details>
<summary>客户端能正确识别子查询返回的整数 · 2026-12-12</summary>

例如，程序从补货单查到数量后，可以直接把结果当整数读取。

[测试结果](docs/test-report.md#scalar-subquery-descriptor-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#scalar-subquery-descriptor-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
