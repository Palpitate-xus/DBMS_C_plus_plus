# R218 · 模式名和表名分别检查长度

一个模式名和一个表名可以分别达到 63 字节。旧实现把内部拼接后的名称也限制为 63 字节，导致两个合法名称一起使用时报错。

`6c86c26a` 将长名称回归加入正式测试。测试检查名称在建表、外键引用、写入、重命名、截断和重启后是否仍指向正确的表。涉及跨模式迁移的用例也依赖[表迁移修复](issue-review-r224-table-schema-move.md)。

| 测试 | 检查结果 |
| --- | --- |
| [名称的存储和读回](../tests/qualified_relation_name_codec_test.cpp) | 562 项通过，包含截断和损坏输入 |
| [数据库操作和重启](../tests/qualified_relation_length_database_test.cpp) | 主进程 35 项通过，两个新进程各 12 项通过 |
| [PostgreSQL 18.6 协议对照](../tests/qualified_relation_length_protocol_e2e_test.py) | 185 项通过，包含多字节字符和事务状态 |

长度以字节计算。这里的验证对象是限定表名，其他对象的名称限制需要分别核对。
