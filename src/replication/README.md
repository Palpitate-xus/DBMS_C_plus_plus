# Replication（复制与容灾）

本模块提供复制槽/发布等管理对象和项目格式的逻辑变更预览，不具备 PostgreSQL 物理流复制或订阅接收/应用的完整运行时。
逻辑change stream目前仅在内存中；管理对象的持久化不能替代变更流的持久化、重放和连续性保证。

`LogicalDecoder` 只注册 `dbms_pgoutput_preview`、`dbms_test_decoding`；`pgoutput` 和 `test_decoding` 保留名称被拒绝。预览格式不能作为 PostgreSQL 插件协议使用。物理槽管理接口的存在也不证明已有 WAL sender/receiver、hot standby 或同步远端确认。

普通 WAL 与单节点恢复主要在存储/命令层实现，必须与复制功能分开验收。SQL 项目管理接口受显式 `extended` 模式约束，详见[使用手册](../../docs/MANUAL.md)和[兼容性契约](../../docs/compatibility-contract.md)。

## 读取表的改动

本地预览会保留每列的类型、空字符串和 SQL NULL。读取发布规则时遇到损坏或无法读取的定义，写入会报告错误。可以暂时停用一条规则的全部操作，再按需开启新增、修改、删除或清空表。发布规则保存在磁盘上，已产生的预览数据仍在内存中。[操作示例](../../docs/MANUAL.md#pause-publication) · [验证范围](../../docs/test-report.md#publication-action-checks)
