# 文档索引

[编译并启动](MANUAL.md#1-快速开始) · [运行第一个查询](MANUAL.md#first-query) · [部署数据库](PACKAGING.md) · [返回项目首页](../README.md)

## 功能和测试

- [支持的功能和限制](compatibility-contract.md)和[项目现状](production-status.md#当前状态与验证范围)
- [与 PostgreSQL 18.6 的对比](postgresql-comparison.md)、[逐项功能清单](postgresql-18-gap-audit.md)及其 [JSON 版本](gap-progress.json)
- [插入时检查多个唯一键](MANUAL.md#unique-insert-20261226)、[并发和恢复测试](test-report.md#early-unique-20261226)、[插入和拒绝重复键的耗时](performance-report-2026-10-30.md#early-unique-20261226)
- [查看排序是否使用磁盘](MANUAL.md#catalog-sort-20261226)、[验证查询结果](test-report.md#catalog-sort-20261226)及[性能对照](performance-report-2026-10-30.md#catalog-sort-20261226)
- [查询唯一约束](MANUAL.md#unique-catalog-20261226)、[验证升级和恢复](test-report.md#unique-catalog-20261226)及[读写耗时](performance-report-2026-10-30.md#unique-catalog-20261226)
- [按名字管理唯一约束](MANUAL.md#constraint-names-20261226)、[重启后检查关联记录](test-report.md#constraint-names-20261226)及[读写耗时](performance-report-2026-10-30.md#constraint-names-20261226)
- [为一张表添加多个外键](MANUAL.md#fk-count-20261226)、[升级与恢复测试](test-report.md#fk-count-20261226)及[读写耗时](performance-report-2026-10-30.md#fk-count-20261226)
- [查看外键如何比较两张表的列](MANUAL.md#fk-operators-20261226)、[协议和恢复测试](test-report.md#fk-operators-20261226)及[查询耗时](performance-report-2026-10-30.md#fk-operators-20261226)
- [用整数引用对象编号](MANUAL.md#fk-oid-20261226)、[边界值和事务测试](test-report.md#fk-oid-20261226)及[主键和唯一键查找耗时](performance-report-2026-10-30.md#fk-oid-20261226)
- [选择商品编号的外键类型](MANUAL.md#fk-parent-20261226)、[数值类型与升级测试](test-report.md#fk-parent-20261226)及[查找父记录耗时](performance-report-2026-10-30.md#fk-parent-20261226)
- [删除团队前检查任务](MANUAL.md#fk-probes-20261226)、[外键与事务测试](test-report.md#fk-probes-20261226)及[索引对耗时的影响](performance-report-2026-10-30.md#fk-probes-20261226)
- [查询主键和外键是否会被继承](MANUAL.md#catalog-lookup-20261226)、[表结构变更测试](test-report.md#catalog-lookup-20261226)及[查询耗时](performance-report-2026-10-30.md#catalog-lookup-20261226)
- [团队和负责人一起填写](MANUAL.md#fk-match-20261226)、[空值与恢复测试](test-report.md#fk-match-20261226)及[外键读写耗时](performance-report-2026-10-30.md#fk-match-20261226)
- [只清空任务负责人](MANUAL.md#fk-delete-columns-20261226)、[外键恢复测试](test-report.md#fk-delete-columns-20261226)及[复合外键耗时](performance-report-2026-10-30.md#fk-delete-columns-20261226)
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
