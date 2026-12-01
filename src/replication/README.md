# Replication（复制与容灾）

本模块提供复制槽/发布等管理对象和项目格式的逻辑变更预览，不具备 PostgreSQL 物理流复制或订阅接收/应用的完整运行时。
逻辑change stream目前仅在内存中；管理对象的持久化不能替代变更流的持久化、重放和连续性保证。

`LogicalDecoder` 只注册 `dbms_pgoutput_preview`、`dbms_test_decoding`；`pgoutput` 和 `test_decoding` 保留名称被拒绝。预览格式不能作为 PostgreSQL 插件协议使用。物理槽管理接口的存在也不证明已有 WAL sender/receiver、hot standby 或同步远端确认。

普通 WAL 与单节点恢复主要在存储/命令层实现，必须与复制功能分开验收。SQL 项目管理接口受显式 `extended` 模式约束，详见[使用手册](../../docs/MANUAL.md)和[兼容性契约](../../docs/compatibility-contract.md)。

## 查看同步名单

查询 `pg_catalog.pg_publication_tables` 可以看到发布名称、模式、表名和参与同步的列。修改名单后，其他连接在提交时看到新成员。已选的表改名后跟随新名字，删除再建的同名表需要重新加入。当前支持按表选择和选择所有表，指定列、指定行筛选条件及按模式发布仍待实现。[使用示例](../../docs/MANUAL.md#22-复制与高可用) · [两连接测试](../../docs/test-report.md#publication-membership-session-visibility)

指定普通父表时，名单包含当时已有的子表和更下层的表。后来新增的子表可以用 `ADD TABLE ONLY` 加入。多个父表共有的子表只登记一次。[示例](../../docs/MANUAL.md#publication-inherited-orders)

## 读取表的改动

本地预览会保留每列的类型、空字符串和 SQL NULL。读取发布规则时遇到损坏或无法读取的定义，写入会报告错误。可以暂时停用一条规则的全部操作，再按需开启新增、修改、删除或清空表。发布规则保存在磁盘上，已产生的预览数据仍在内存中。[操作示例](../../docs/MANUAL.md#pause-publication) · [验证范围](../../docs/test-report.md#publication-action-checks)
