# 文档索引

[编译并启动](MANUAL.md#1-快速开始) · [运行第一个查询](MANUAL.md#first-query) · [部署数据库](PACKAGING.md) · [返回项目首页](../README.md)

## 功能和测试

- [支持的功能和限制](compatibility-contract.md)和[项目现状](production-status.md#当前状态与验证范围)
- [与 PostgreSQL 18.6 的对比](postgresql-comparison.md)、[逐项功能清单](postgresql-18-gap-audit.md)及其 [JSON 版本](gap-progress.json)
- [两个连接同时修改关联数据](MANUAL.md#incoming-keys-20261226)、[并发和重启测试](test-report.md#incoming-keys-20261226)及[外键检查耗时](performance-report-2026-10-30.md#incoming-keys-20261226)
- [普通表与不记日志的表](MANUAL.md#index-writeback-20261226)、[崩溃恢复](test-report.md#index-writeback-20261226)和[单行写入耗时](performance-report-2026-10-30.md#index-writeback-20261226)
- [取消导入和数据库改名](MANUAL.md#database-locks-20261226)、[备份保护和恢复测试](test-report.md#database-locks-20261226)及[短查询和写入耗时](performance-report-2026-10-30.md#database-locks-20261226)
- [测试报告](test-report.md)和[性能报告](performance-report-2026-10-30.md)
- [代码审查记录](review-index.md)和[问题修复进度](review-fixes-2026-10-13.md)
- [开发计划](postgresql-18-implementation-blueprint.md)、[验收计划](review-closeout-plan.md)和[已恢复的待办事项](deferred-scope.md)

## 开发参考

- [SQL 命令参考](commandsList.md)
- [解析器](../src/parser/README.md)、[执行器](../src/executor/README.md)、[系统目录](../src/catalog/README.md)、[复制模块](../src/replication/README.md)
- 首页和更新日志各保留最近三条，默认折叠。标题写清用户能看到的变化，更早的条目连同原链接一起归档。[最近更新](../CHANGELOG.md) · [历史发布记录](archive/CHANGELOG.md)
- 运行 `python3 scripts/check_docs.py` 可以检查本地文件链接，以及首页和更新日志的三条标题是否一致、卡片是否默认折叠。新增、移动或删除文档后，加上 `--update-inventory` 更新[文档清单](documentation-inventory.md)。

## 许可证与致谢

项目授权请向维护者确认。[第三方声明](../THIRD_PARTY_NOTICES)

感谢 [hyrise/sql-parser](https://github.com/hyrise/sql-parser)、[zcbenz/BPlusTree](https://github.com/zcbenz/BPlusTree)、[Jefung/simple_DBMS](https://github.com/Jefung/simple_DBMS) 和 [niteshkumartiwari/B-Plus-Tree](https://github.com/niteshkumartiwari/B-Plus-Tree)。

## 如何阅读历史文档

`issue-*.md` 保存对应版本的问题和测试记录。查看当前版本支持哪些功能，请见[项目现状](production-status.md#当前状态与验证范围)。

<details>
<summary>2026 年 11 月 6 日至 7 日的性能测试</summary>

- [提交只读事务](performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)
- <a id="large-varchar-toast-search-current"></a>[写入长字符串](performance-report-2026-10-30.md#large-varchar-toast-search-20261107)
- <a id="vacuum-full-relation-snapshot-current"></a>[重写表时读取表结构](performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)
- <a id="vacuum-full-wal-generation-current"></a>[重写表后的恢复](performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)
- <a id="scalar-text-logical-limit-current"></a>[读写大段文本](performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)
- <a id="vacuum-physical-references-current"></a>[清理旧数据](performance-report-2026-10-30.md#vacuum-physical-references-20261107)
- <a id="physical-row-null-reuse-current"></a>[扫描并排序](performance-report-2026-10-30.md#physical-row-null-reuse-20261106)
- [修改视图引用的列](performance-report-2026-10-30.md#view-column-dependencies-20261106)
- [只读取查询用到的大字段](performance-report-2026-10-30.md#projected-toast-demand-20261106)
- [查询系统表 pg_class](performance-report-2026-10-30.md#pg-class-declaration-20261106)
- [写入日志](performance-report-2026-10-30.md#legacy-log-append-20261106)

</details>
