# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>修复恢复数据库后两张表可能共用一个编号的问题 · 2026-12-25</summary>

如果备份里的计数文件过旧，恢复后新建的表可能拿到已有表的编号。现在数据库会先检查已经使用的编号，再给新表分配编号。旧表的编号保持不变。

[查看表的编号](docs/MANUAL.md#normal-oid-20261225) · [恢复测试](docs/test-report.md#normal-oid-20261225)

</details>

<details>
<summary>取号和写入更快了，工具也能查到序列的列名 · 2026-12-25</summary>

以前每次提交都要逐字节检查事务状态文件里的空白区域。现在按块检查，减少了取号和单行写入的耗时。查询系统目录也能看到序列的三列了。

[查询示例](docs/MANUAL.md#sequence-read-20261225) · [测试结果](docs/test-report.md#sequence-columns-20261225) · [性能对照](docs/performance-report-2026-10-30.md#sequence-columns-20261225)

</details>

<details>
<summary>可以查看序列预留到了哪个号码 · 2026-12-25</summary>

以前查询序列会报找不到表。现在可以读取预留到的号码，查询本身不会消耗号码。也修复了更改步长后提前报号码用尽的问题。

**升级提醒**　旧版按名称保存的序列授权需要由管理员核对后重新授予。这样删除序列再创建同名序列时，旧权限就不会跟过去。

[使用示例](docs/MANUAL.md#sequence-read-20261225) · [测试结果](docs/test-report.md#sequence-read-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#sequence-read-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
