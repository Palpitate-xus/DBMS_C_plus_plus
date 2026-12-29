# R224 · 把表移到另一个模式

执行 `ALTER TABLE a.orders SET SCHEMA b` 后，表应能通过 `b.orders` 访问。原有数据、外键、表注释及系统目录中的对象编号应保持一致。事务回滚或回滚到迁移前的保存点后，原名称应重新可用。

`715cf150` 修正了迁移到 [pg_catalog 后找不到表](issue-review-r226-catalog-user-relation-identity.md)的问题。长表名和带引号的模式名另有[长度边界检查](issue-review-r218-qualified-relation-length.md)。

## 测试结果

| 操作 | 预期行为 |
| --- | --- |
| 目标模式已存在同名表 | 返回 `42P07`，两个表保持原状 |
| 目标模式不存在 | 返回 `3F000` |
| 迁移到当前所在模式 | 操作完成，保留原有对象 |
| 回滚、回到保存点和重启 | 名称和数据与最终提交的状态相符 |

[数据库测试](../tests/table_schema_move_database_test.cpp)通过 34 项主进程检查，准备数据和重新打开数据库的两个进程分别通过 11 项和 12 项检查。[协议测试](../tests/table_schema_move_protocol_e2e_test.py)在本库和 PostgreSQL 18.6 上各通过 196 项检查。验证对象是普通表，其他对象的迁移规则需要单独检查。
