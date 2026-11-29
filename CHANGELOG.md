# 更新日志

<details>
<summary>同时提交和撤销同一笔改动时，只会成功一次</summary>

一个连接要求提交，另一个同时要求撤销。数据库只处理其中一个请求，避免双方都收到成功提示。

2026-11-29 · [测试结果](docs/test-report.md#prepared-name-decisions) · [性能报告](docs/performance-report-2026-10-30.md#prepared-name-decision-cost)

</details>

<details>
<summary>修复保存后读回最小整数时的错误</summary>

现在保存编号 `-9223372036854775808` 并立即读回时，返回值与写入值一致。

2026-11-29 · [测试结果](docs/test-report.md#signed-integer-unique-tests) · [性能报告](docs/performance-report-2026-10-30.md#signed-integer-unique-cost)

</details>

<details>
<summary>重启后，导入仍会等待尚未确认的编号</summary>

一条记录还在等待确认时，即使服务器重启，导入也会等这个编号有结果。对方确认保存，导入就跳过这条。对方撤销，导入就能使用这个编号。

2026-11-29 · [测试结果](docs/test-report.md#prepared-waiting-writers-tests) · [性能报告](docs/performance-report-2026-10-30.md#prepared-waiting-writers-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
