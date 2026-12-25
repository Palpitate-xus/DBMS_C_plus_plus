# DBMS 功能测试报告

> 历史基准原始数据不随 Git 仓库提供。本文中的 `benchmarks/` 路径仅指可能存在的本地可选证据；新克隆仓库没有这些文件，原始结果只能在另行取得数据后复核。文中的测试与性能摘要仍保留。

<a id="scan-estimates-20261225"></a>

## 2026-12-25 · 索引估计和计数结果

`6660b75a` 重跑了全部 905 个 Python 程序，另选取 131 个 C++ 程序。和[上一次全量回归](#range-count-20261225)相比，仍有 25 个 Python 和 3 个 C++ 程序失败。去掉随机模式名后，Python 的最后一条失败断言与历史记录一致，C++ 的失败日志逐字节相同。保留全部原有断言和[暂缓范围](deferred-scope.md)。

| 版本 | Python 通过 | C++ 通过 | 命令行前端通过 | PostgreSQL 18.6 对照通过 |
| --- | ---: | ---: | ---: | ---: |
| `6660b75a` | 880 / 905 | 128 / 131 | 4 / 4 | 512 / 512 |
| `aac38f3e` | 29 / 29 | 18 / 18 | 4 / 4 | 512 / 512 |

第二版只调整大数显示，复测了相关程序。第一次启动第二版的 PostgreSQL 对照时缺少本地启动脚本，未运行 SQL。补齐后重跑，八组各通过 64 条。两版数字分别统计。这一轮没有重跑全部 1,224 个 C++ 程序。

- [列统计测试](../tests/analyzed_planner_statistics_test.cpp)通过。整数列和文本列共享同一版统计数据。缺少列、重复列、七种不匹配的统计信息、其他事务正在写入、修改列名和重建同名表都已检查。
- [索引选择测试](../tests/secondary_key_select_protocol_e2e_test.py)在 `49a9f7a3` 上因普通计划缺少 `keyColumn` 而失败。新版的文本与 JSON 计划在同一列上给出相同代价和行数。票号只出现一次时按票号查找。改为出现 1,001 次并重新分析后，查询改用主键，实际取回 701 行。重建索引后也通过。示例的简单和扩展协议分别在本库和 PostgreSQL 18.6 上运行。仅在本库检查本库特有的计划字段。
- [大数测试](../tests/bitmap_explain_test.cpp)把扫描代价设为 40 亿。`6660b75a` 首先未通过文本节点断言。`aac38f3e` 对普通位图扫描和取并集的位图扫描，均通过文本与 JSON 的节点和总计检查。
- `6660b75a` 另用种子 77900 打乱 2,048 行的写入顺序，按[上轮相同方法](#index-choice-20261225)在分析前后执行简单和扩展协议各 160 次。与 `49a9f7a3`、PostgreSQL 18.6 的结果、列名、类型编号和命令标签一致。另做 12 组状态变化，含建索引、重建、清空、重新写入和两次异常重启。共 96 次计数与求和均与独立计算一致。
- `aac38f3e` 从空库执行[手册示例](MANUAL.md#scan-estimates-20261225)，预计和实际均读 381 行，最终计数为 190。测试使用 GCC 13.3、C++17、`-O0`，启用 zlib 和 ICU，未验证 TLS。[性能报告](performance-report-2026-10-30.md#scan-estimates-20261225)

<a id="index-choice-20261225"></a>

## 2026-12-25 · 多个整数索引和分页查询

**`5c1a9171` 复测了全部 905 个 Python 程序，未发现新的失败。`1edf5027` 随后调整分页查询，针对这一版运行的相关测试全部通过。** 两个版本的数字分别统计，不能相加。完整 C++ 清单的上一次执行见[同日全量测试](#range-count-20261225)。

| 版本 | Python 通过 | C++ 通过 | 前端通过 | PostgreSQL 18.6 对照通过 |
| --- | ---: | ---: | ---: | ---: |
| `5c1a9171` | 880 / 905 | 128 / 131 | 4 / 4 | 512 / 512 |
| `1edf5027` | 136 / 136 | 68 / 68 | 4 / 4 | 512 / 512 |

第一版仍有 25 个 Python 和 3 个 C++ 程序失败。去掉随机模式名后，Python 最后一条断言与历史记录一致，C++ 失败日志逐字节一致。第二版重点检查索引、统计、排序、分页和汇总，未重跑前一版全部失败项。这些问题仍保留在[失败清单](#range-count-20261225)。

### 查询结果与读取行数

- [选择率测试](../tests/analyzed_selectivity_test.cpp)共通过 8,459 项检查，另用 GCC 13.3 和 UndefinedBehaviorSanitizer 编译运行也通过。新增检查覆盖空值、常见值、共享端点、重复分界值、`bigint` 两端和缺少有效统计信息的情况。
- [索引选择测试](../tests/secondary_key_select_protocol_e2e_test.py)在本库和 PostgreSQL 18.6 的简单与扩展协议下通过。2,048 行中，同一个票号最初只出现一次。改为出现 1,001 次并执行 `ANALYZE` 后，查询转用主键取回 701 行。重建索引后结果仍是 701。还核对了另一个会话将票号改为空值前后的可重复读快照，以及本库异常重启后的结果。
- 在 `5c1a9171` 上，按票号升序取前两条实际扫描了全部 2,048 行，新增计划断言失败。`1edf5027` 只取回 4 行。倒序跳过 1 条再取 1 条也只取回 4 行。首条匹配记录超出最先列出的 256 个键时，两端都返回 `1001、1003`。
- 另用种子 77900 打乱 2,048 行的写入顺序，含空值、区域、票号和间隔为 10,003 的大整数。在手动执行 `ANALYZE` 前后，对 16 组条件分别检查计数、带条件的汇总、分组和有序明细等 5 类查询。简单和扩展协议各对照 160 次。`77900582`、`5c1a9171` 和参考库的结果、列名、类型编号及命令标签一致。
- 在 `5c1a9171` 上另做 12 组状态变化，每组检查 4 个票号和两种协议。创建、删除和重建索引，改变票号分布，清空表后再插入，以及两次异常重启后，96 次计数与求和均与独立计算一致。

运行 `python3 tests/secondary_key_select_protocol_e2e_test.py`，加 `--extended` 可检查扩展协议。按[对照工具](../tests/compat/pg_diff_runner.py)配置参考库后，加 `--reference18` 在 PostgreSQL 上运行。两批数据库程序均以 C++17、GCC 13.3 和 `-O0` 构建，启用 zlib 与 ICU。本次未验证 TLS。[查询示例](MANUAL.md#index-choice-20261225) · [执行计划和两轮计时](performance-report-2026-10-30.md#index-choice-20261225)

<a id="range-count-20261225"></a>

## 2026-12-25 · 全量回归与主键范围统计

**本轮运行 2,133 个测试程序，2,105 个通过，28 个仍失败。** 另有 512 组 SQL 与 PostgreSQL 18.6 对照通过。未通过的程序与[上次全量测试](#regression-20261224)相比少了两个。表级授权和列级授权重叠时的处理已在 `695d64db` 修改，`set_operation_structured` 和 `simple_query_runtime_result` 本轮都通过。

| 测试 | 运行 | 通过 | 失败 |
| --- | ---: | ---: | ---: |
| C++ 独立程序 | 1,224 | 1,221 | 3 |
| 命令行前端 | 4 | 4 | 0 |
| Python，含客户端协议 | 905 | 880 | 25 |

本轮使用 `271c778f` 的数据库代码。`de59f1a3` 在[汇总测试](../tests/stored_column_count_protocol_e2e_test.py)中补充了权限检查，单独复测通过。表内每个程序只计一次。

[功能清单](gap-progress.json)共 273 项。22 项完成、172 项部分实现、64 项待验证、15 项暂缓。本轮更新了主键查询和汇总的验证记录，未将任何一整项标为完成。

### 哪些问题还在

- 25 个 Python 程序的最后一条失败断言与[之前的失败记录](#regression-20261224)一致，比较时去掉了随机模式名的后缀。3 个 C++ 程序的失败日志与历史记录逐字节相同。[上一轮](#heap-batches-20261224)完整清单里的 COPY 超时本次没有复现。未单独复测或判定根因。
- `array_constructor_typmod` 和 `character_array_constructor` 首先报告同一个子数组长度不一致的查询。`array_concat_implicit_typmod` 和 `bit_array_cast` 首先报告同一个不等长数组拼接查询。28 个程序失败不能用来推算有多少个独立缺陷。保留了所有断言和[此前暂停的范围](deferred-scope.md)。

<details>
<summary>查看仍失败的 28 个测试程序</summary>

C++ 程序为 `factorial_signature_test.cpp`、`interval_extract_semantics_test.cpp`、`returning_declaration_api_test.cpp`。涉及[大数阶乘](issue-review-r302-factorial-declaration.md)、[时间间隔提取](issue-review-r242-interval-extract.md)和[同名函数的结果类型](issue-review-r243-temporal-part-input.md)。

下表列出 `tests/` 下 25 个 Python 文件的前缀，后缀均为 `_protocol_e2e_test.py`。按现象归类，部分用例会同时遇到多个问题。

| 涉及范围 | 文件名前缀 |
| --- | --- |
| 数组形状或拼接出错前的列信息 | `character_array_constructor`、`array_constructor_typmod`、`array_concat_implicit_typmod`、`bit_array_cast`、`bit_common_type`、`cast_declaration_modifier`、`values_bit_result`、`values_character_result`、`values_declaration`、`temporal_cast_descriptor`、`temporal_value_cast`、`timetz_binary_result` |
| 阶乘、时间间隔的值或报错时机 | `factorial_signature`、`interval_division`、`interval_cast_context`、`interval_extract_semantics` |
| 临时对象冲突、枚举数组、名称类型 | `sequence_duplicate_sqlstate`、`enum_array_catalog`、`name_binary_result` |
| 绑定失败后的状态或报错前的列信息 | `bind_portal_lifecycle`、`quantified_query_demand` |
| 派生表、列来源、窗口和浮点结果 | `derived_with_dispatch`、`cte_window_owner`、`nested_window_projection`、`float8_output` |

</details>

### 主键查询的正确性和恢复

- [写前日志故障测试](../tests/wal_append_failure_test.cpp)通过 255 项检查，包括写入被中断、部分写入和重试。
- 2,048 行中，统计编号 424 至 450 的商品时，本库取回 27 行。单个编号取回 1 行。两项统计分别要求编号小于 430 和大于 444，在同一范围内合计取回 12 行。第一项再排除库存未知的行，两项结果为 5 和 6。可见范围限制为 430 号商品的角色只能统计到 1 行，查询 429 号得到 0。
- `work_mem` 为 64 kB 时，查找 800 个编号改为逐页扫描。恢复默认值后，执行计划显示按主键取回 800 行。可串行化事务使用逐页扫描。另一个会话删除 425 号后，可重复读事务仍看到 27 行。提交后和异常重启后均为 26 行。
- 另用种子 14923 生成 1,024 行，组合 24 组条件和 6 种汇总。再分别用 `smallint`、`integer` 和 `bigint` 主键测试极值、重复区间、空值和长文本。简单和扩展协议各对照 324 次，旧版 `2703c57a`、新版与 PostgreSQL 18.6 的值、列名、类型编号和命令标签一致。
- 按种子 271 打乱 1,024 行的写入顺序。做 12 轮更新、删除和插入，其中 4 轮提交、4 轮回滚、4 轮在有未提交修改时强制重启。独立计算预期值，核对 310 次区间汇总和 12 次新增行计数，结果一致。
- 另用 AddressSanitizer 编译 `src/executor/ExecutionPlan.cpp`，其余对象沿用原构建。简单和扩展协议的汇总测试及上述 12 轮事务检查均通过，未报告内存访问错误。未启用泄漏检查。

### 如何复测

完整清单见 `bash scripts/build_tests.sh`。本次用 GCC 13.3、C++17、CMake 和 `-O0` 编译数据库，启用 ICU 与 zlib，未验证 TLS 连接。C++ 测试分别编译链接，在独立临时目录运行。Python 测试并行运行，多数连接的超时为 120 秒，另三个程序保持 15 秒。

单独运行 `python3 tests/stored_column_count_protocol_e2e_test.py`，再加 `--extended` 运行一次。配置[参考库连接](../tests/compat/pg_diff_runner.py)后，给这两条命令加 `--reference18` 即可对照 PostgreSQL 18.6。512 组 SQL 对照使用 `PGDIFF_HEADERS=1`，分成 8 组，各用一个独立数据库。[手册示例](MANUAL.md#range-count-20261225)已在两端用 `psql` 执行，结果都为 `3、2、14`。[性能报告](performance-report-2026-10-30.md#range-count-20261225)

<a id="heap-batches-20261224"></a>

## 2026-12-24 · 按页汇总、检查点和异常重启

**数据库版本 `b95d5175` 在复测后仍有 29 个测试程序未通过，其中一个超时。** [上轮](#select-syntax-20261224)未解决的 28 个程序仍然失败。此前 25 个 Python 程序的最后一条断言与记录一致，比较时忽略随机生成的模式名。3 个 C++ 程序的日志逐字节一致。未改变[用户暂缓的范围](deferred-scope.md)。

| 验证范围 | 首次通过 | 复测后通过 | 仍失败 |
| --- | ---: | ---: | ---: |
| 全部注册的 Python 程序 | 878 / 905 | 879 / 905 | 26 |
| 相关 C++ 程序 | 105 / 108 | 105 / 108 | 3 |
| 命令行前端程序 | 4 / 4 | 4 / 4 | 0 |
| PostgreSQL 18.6 SQL 对照 | 512 / 512 | 512 / 512 | 0 |

### 哪些检查最初失败

- 第一次增量构建沿用了缺少新执行计划字段的目标文件。独立构建后，已核对 `batchMode` 和 `heapBatches`。表中只统计最终数据库版本。
- 扩展协议在旧版 `a362d83c` 和第一版按页汇总代码上单独执行 `CHECKPOINT` 都返回 `XX000`。简单协议成功。`f864f953` 修正了执行前自动开启事务的行为。[日志位置测试](../tests/wal_position_protocol_e2e_test.py)核对了命令标签、实际日志文件末尾和已刷盘位置。显式事务中仍会拒绝检查点，返回失败状态。回滚后原值保留，连接可再次执行检查点。
- 最终数据库版本首次运行[大字段测试](../tests/multilob_storage_protocol_e2e_test.py)时，前 37 项通过，冷启动时读到的进程路径仍指向 Python。`f2ecd8ab` 把进程核验移到成功连接后、发送启动消息前。并行复测 4 次，每次核对两个进程的身份和数据库程序文件，40 项全部通过，原测试清单及预期结果未改。
- 本次最终版本的完整清单中，`copy_protocol_e2e_test.py` 接收数据时超时。前两轮中间版本的完整清单里这个程序通过。保留本次失败记录，未单独重跑，未判定根因或恢复[已暂停的调查](issue-review-r197-copy-response-interrupt-scope.md)。

### 验证了哪些查询

- [按页汇总](../tests/stored_column_count_protocol_e2e_test.py)在本库和 PostgreSQL 18.6 的简单与扩展协议上都通过。420 行中，另一个会话删除 140 行。原事务在可重复读隔离级别下仍看到 420 行，提交后看到 280 行。本库在检查点后更新和删除各一行，未提交就强制停机。重启后核对行数、空值、总和、最小值和最大值。参考端用回滚恢复。
- [扫描测试](../tests/table_scan_streaming_test.cpp)检查空值标记、多页数据、读到末尾时清空选择结果和锁释放。[内存分配故障测试](../tests/row_read_page_pin_exception_test.cpp)使用 16 个缓冲区、18 个数据页。纯计数不申请整页副本，需要副本时模拟分配失败，确认没有遗留页锁或占用缓冲区。
- 另用固定种子 14923 生成 1,024 行，包含空值、文本和三种宽度的有符号整数。把 6 种汇总与 24 组条件组合，简单协议与扩展协议各执行 144 次。旧版、新版和 PostgreSQL 18.6 的结果、列名、类型编号、命令标签和错误码一致。也在两库用 `psql` 验证了[操作示例](MANUAL.md#heap-batches-20261224)。

在空库运行 `python3 tests/stored_column_count_protocol_e2e_test.py`，再加 `--extended` 运行一次。配置[参考库](../tests/compat/pg_diff_runner.py)后加 `--reference18`。另用 `python3 tests/wal_position_protocol_e2e_test.py` 复核本库的日志位置。完整 Python 清单中的多数程序使用 120 秒协议等待上限。只重跑了相关的 C++ 程序及之前失败的三个程序，[上一次全量测试](#regression-20261224)另有记录。[查询耗时与环境](performance-report-2026-10-30.md#heap-batches-20261224)

<a id="select-syntax-20261224"></a>

## 2026-12-24 · 共用 SQL 解析结果

**`5fff3787` 的 20 项新增协议检查全部通过。** 已注册的 Python 程序和相关 C++ 程序中，[此前未通过的 28 个程序](#copy-keys-20261224)依然失败。忽略随机生成的模式名后，25 个 Python 程序的最后一条失败断言与记录一致。3 个 C++ 程序的日志逐字节一致。保留原断言和[暂缓范围](deferred-scope.md)。

| 验证范围 | 通过 | 未通过 |
| --- | ---: | ---: |
| 全部注册的 Python 程序 | 880 / 905 | 25 |
| 相关 C++ 程序 | 134 / 137 | 3 |
| 命令行前端程序 | 4 / 4 | 0 |
| PostgreSQL 18.6 SQL 对照 | 512 / 512 | 0 |

- [协议测试](../tests/statement_syntax_protocol_e2e_test.py)核对查询命中、无结果、并列行、分组、参数查询和语法错误。回滚到保存点后读回原值。同名表重建后，同一条查询的返回类型由文本变为整数。本库强制重启后仍读回整数 1234，参考端在原连接上再次查询。
- [前端测试](../tests/frontend/session_execution_lifetime.cpp)检查嵌套调用的语法树互相独立、重复检查保留同一份错误，以及相同语句中的变量值更新。[分组测试](../tests/grouping_expression_metadata_test.cpp)验证公用表表达式中的分组不改变外层普通分组的处理方式。最后补充的分组断言已单独重新编译并通过。
- 追加一次本地对照。旧版 `feb0eb38`、新版和 PostgreSQL 18.6 分别执行 386 条请求。建表并写入 12 行后，循环 24 次，每轮执行 16 条语句，包括保存点、更新、查询、集合运算、语法错误、删除和回滚。三套程序返回的数据、列名、类型编号、命令标签、错误码和事务状态一致。

可在独立空库运行 `python3 tests/statement_syntax_protocol_e2e_test.py`。按照[对照工具](../tests/compat/pg_diff_runner.py)配置参考库连接后加 `--reference18`。Python 清单运行时多数程序的协议等待上限为 120 秒。此次只重跑了与改动相关的 C++ 程序及三个已知失败程序。[上一次全量运行](#regression-20261224) · [查询耗时和测试环境](performance-report-2026-10-30.md#select-syntax-20261224)

<a id="redo-schema-20261224"></a>

## 2026-12-24 · 重启后核对表结构和数据

**`6d381b5c` 通过了 141 个相关 Python 测试、48 个相关 C++ 测试和 512 组 PostgreSQL 18.6 SQL 对照。** 这次针对启动恢复和使用重启的测试进行复测。[完整 Python 回归及未解决的 28 个失败程序](#copy-keys-20261224)记录在前一版本，未将这些失败计作修复。

- [两次强制重启](../tests/copy_heap_batch_protocol_e2e_test.py)覆盖了默认等待时间下的两种情形。第一次不主动执行检查点，保留之前多个导入和回滚的日志。验证另一条连接写入并提交的行可见、未提交的 173 个编号可以复用。第二次在检查点后再导入并提交 1,000 行，随后强制退出。重启后核对全部 1,513 行和四个主键查询。最终加入第二次重启的版本另行在本库和 PostgreSQL 18.6 通过，参考端以事务回滚代替第一次强制退出，提交后直接查询。
- [原生测试](../tests/heap_wal_table_generation_crash_test.cpp)在两个数据库各建立 35 张同名表，第二个数据库多一列商品代码。分两次遍历写入每张表，提交后再给第一个数据库的每张表写入一条未提交记录，强制把页面写入文件并退出。重新打开后逐表核对，第一个库仅有已提交的编号，第二个库的商品代码完整。另核对改名后复用表名、删除后重建、未提交的表结构修改。
- 其他测试覆盖时间点恢复、分区、临时表、未记录日志的表、日志截断、损坏记录和写入故障。保留逐条验证，未改变日志格式。

[复测方法和四轮重连用时](performance-report-2026-10-30.md#redo-schema-20261224) · [功能差距](issue-wal-05-startup-recovery-crash-matrix.md)

<a id="copy-keys-20261224"></a>

## 2026-12-24 · 带主键的批量导入

**`309aba49` 仍有 28 个测试程序未通过。** 与[上一轮](#copy-pages-20261224)相比，未通过的程序没有变化。25 个 Python 程序仍在相同的断言处失败，比较时忽略随机模式名。三个 C++ 程序的失败日志与原记录逐字节相同。多个程序检查相同的 SQL，程序数与缺陷数不一一对应。[失败记录](#regression-20261212) · [暂缓范围](deferred-scope.md)

| 验证范围 | 通过 | 未通过 |
| --- | ---: | ---: |
| 全部注册的 Python 程序 | 879 / 904 | 25 |
| 相关 C++ 程序 | 100 / 103 | 3 |
| 命令行前端程序 | 4 / 4 | 0 |
| PostgreSQL 18.6 SQL 对照 | 512 / 512 | 0 |

完整 Python 清单运行时，导入测试在强制退出前没有主动执行检查点，重连等待时间为 120 秒。另用默认等待时间复测时，重启超过 20 秒，随后在单独的采样运行中用 29.15 秒完成重连，数据正确。提交的测试增加了一次检查点，核对检查点前后的已提交记录、未提交写入及其回滚。默认等待时间下，本库与 PostgreSQL 18.6 分别通过了这版测试。

- [协议测试](../tests/copy_heap_batch_protocol_e2e_test.py)在本库与 PostgreSQL 18.6 上验证了单列整数主键、整数极值、显式列顺序、分段二进制、CSV 文件筛选和按键查询。512 行等长数据在本库的每个数据页上各写一次修改后的日志。用 `psql` 执行[手册示例](MANUAL.md#copy-keys-20261224)，两边均返回 `COPY 3` 和相同的三行。
- 旧版在已有编号或同批编号重复后遇到非法整数、空主键时先报 `23505`。这三组输入现在分别按参考库返回 `22P02`、`22P02`、`23502`。只有重复编号时仍报 `23505`。第一批满 1,000 行且有重复编号时，先报重复，下一批的非法输入不会被处理。
- 分别检查页内冲突、跨批冲突及长文本单独写入前后的冲突。回滚到保存点后核对旧行、已写入但尚未提交的行和索引查找，再用同一组编号重试。强制重启后，另一条连接提交的行仍然可见，未提交编号可以重新使用。另做四轮两连接交替提交和回滚，重启后逐行核对了 2,025 行。
- 两条连接竞争同一个主键，分别交换写入顺序。本库和 PostgreSQL 18.6 各测八轮。先写入者提交，另一方收到 `23505`。先写入者回滚，另一方写入成功。
- 本地临时拦截写入函数。每次导入 512 行，每行带 240 个 `r`。分别让第 1、2、7、11、17 次写入修改前或修改后的整页日志失败。另在第 1、2、37、201、512 个主键写入前或写入后报告失败。20 次均返回 `58030`，回滚到保存点后查不到残留行，重新导入并提交，强制重启后读回完整的 512 行。
- [B+ 树测试](../tests/bptree_topology_corruption_test.cpp)区分已存在的键、关闭的索引、非法整数键和损坏的树。用 `-O1 -fsanitize=address,undefined -fno-sanitize-recover=all` 单独编译测试、B+ 树及缓冲池，未报告内存或未定义行为错误。

在空库运行 `python3 tests/copy_heap_batch_protocol_e2e_test.py`。配置好[参考连接](../tests/compat/pg_diff_runner.py)后加 `--reference18`。并发竞争和故障模拟是单独的本地实验。[性能数据](performance-report-2026-10-30.md#copy-keys-20261224)

<a id="copy-pages-20261224"></a>

## 2026-12-24 · 按页导入、回滚和异常停机

**`481a0ada` 仍有 28 个测试程序未通过。** 本轮新增检查都通过。[上一轮](#wal-pglz-20261224)的 25 个 Python 程序仍在相同的断言处失败，比较时忽略了随机生成的模式名。`factorial_signature`、`interval_extract_semantics` 和 `returning_declaration_api` 三个 C++ 程序的失败日志与原记录逐字节相同。差异包括数组报错顺序、列信息、时间间隔计算和大整数阶乘，多个程序会检查同一条 SQL。[既有记录](#regression-20261212) · [暂缓范围](deferred-scope.md)

| 验证范围 | 通过 | 未通过 |
| --- | ---: | ---: |
| 全部注册的 Python 程序 | 879 / 904 | 25 |
| 相关 C++ 程序 | 219 / 222 | 3 |
| 命令行前端程序 | 4 / 4 | 0 |
| PostgreSQL 18.6 SQL 对照 | 512 / 512 | 0 |

### 验证结果

- 在空库运行[协议测试](../tests/copy_heap_batch_protocol_e2e_test.py)。本库与 PostgreSQL 18.6 都通过了文本、分段二进制、整数筛选、空值、长文本、与内部标记相似的字符串、忽略转换错误、主键冲突及保存点检查。另用 PostgreSQL 的 `psql` 执行[手册示例](MANUAL.md#copy-pages-20261224)，两库均返回 `COPY 3` 和相同的三行数据。
- 逐条读取本库的日志。1,250 行长短不同的文本分布在 21 个数据页上。`5c35b654` 记录了 1,250 次修改后的整页，`481a0ada` 记了 36 次，日志从 5,290,272 字节降到 283,264 字节。两版都保留 21 次修改前的整页。短行可以再利用先前放不下长行的页面，所以不保证每页只写一次。对固定长度的 512 行筛选结果，逐页检查确认每页只写一次。另测了服务器文件导入。
- 在完整批次和未写完的一批之后放入非法整数，核对 `22P02` 和失败事务状态。回滚到保存点后核对全部旧行。再成功导入同样的行并回滚，提交外层事务后再次读取。另在导入事务未提交时，由第二条连接读取并写入一行。本库强制退出后重启，参考库执行 `ROLLBACK`，两边都只留下已提交的数据。
- 用链接器临时拦截 `WALManager::XLogInsert`，每次在空库中导入 512 行，每行含编号和 240 个 `r`。分别让第 1、2、7、11、17 次写入修改前或修改后的页面日志返回失败。10 次均收到 `58030`，回滚到保存点后无残留行，重试、提交并强制重启后逐行读回 512 行。
- 另用两条连接交替导入同一张表，共四轮。初始 5 行，第一条连接每轮导入 790 行，交替回滚和提交。第二条连接每轮提交 110 行。每轮检查两个连接能看到的行，重启后 2,025 行符合预期。
- [页面测试](../tests/pg_page_compaction_test.cpp)用固定种子 731 比较 240 组批量和逐行插入。逐字节核对整个 8 KiB 页面、行位置与校验和，覆盖复用空槽、碎片整理、预留空间、不完整的行头和超长行。以 `-O1 -fsanitize=address,undefined -fno-sanitize-recover=all` 单独编译该测试及 `PgPage.cpp`，未报告错误。没有对整个服务器做此项检查。

复查时运行 `python3 tests/copy_heap_batch_protocol_e2e_test.py`。配置好[参考库连接](../tests/compat/pg_diff_runner.py)后，加 `--reference18` 在 PostgreSQL 空库执行。[导入耗时和日志大小](performance-report-2026-10-30.md#copy-pages-20261224)

<a id="wal-pglz-20261224"></a>

## 2026-12-24 · 日志压缩、旧库升级与异常停机

**`088a90c7` 仍有 28 个测试程序未通过。** 新增的压缩、配置和恢复检查全部通过。[上一轮](#copy-where-20261224)出现的 COPY 超时在本轮两次完整 Python 测试中都没有复现，仍未确认根因。

| 最终版验证范围 | 通过 | 未通过 |
| --- | ---: | ---: |
| 全部注册的 Python 程序 | 878 / 903 | 25 |
| 相关 C++ 程序 | 158 / 161 | 3 |
| 命令行前端程序 | 4 / 4 | 0 |
| PostgreSQL 18.6 SQL 对照 | 512 / 512 | 0 |

25 个 Python 程序的最后一条失败断言与既有记录一致，比较时忽略了随机生成的模式名。`factorial_signature`、`interval_extract_semantics` 和 `returning_declaration_api` 三个 C++ 程序的失败日志与原记录逐字节相同。剩余差异包括数组报错顺序、列信息、时间间隔运算和大整数阶乘。多个测试会检查同一条 SQL。[既有失败记录](#regression-20261212) · [暂缓的工作范围](deferred-scope.md)

第一轮新增的压缩测试曾假设两种页面都能压到 128 字节以下。全零空闲区可直接省略，结果是 58 字节。保留一个非零字节后要压缩整个页面，结果是 137 字节。测试改为分别和各自的旧格式比较，要求这两个重复内容样本均至少节省 90%，同时核对还原后的全部 8,192 字节。最终版复测通过。[写入失败测试](../tests/wal_append_failure_test.cpp)的 255 个场景也全部通过。

### 这次验证了哪些情况

- 在本库和 PostgreSQL 18.6 的空库中运行 [`wal_compression` 协议测试](../tests/wal_compression_protocol_e2e_test.py)。核对参数别名、`SHOW` 的列类型、`pg_settings`、事务、保存点、普通角色改参数报 `42501` 和非法取值报 `22023`。本库另检查启动参数、连接隔离、重新加载配置和异常停机，参考库执行 `ROLLBACK`。
- 从 `a249639a` 创建的库开始，在默认关闭压缩时交替使用两版程序，三次强制重启后逐行检查共 90 行数据。随后用新版开启事务内压缩，在有主键的表上做 10 轮更新，每轮 12 次。第 2、5、8 轮未提交，其余轮次提交。每轮强制退出后重新读取整张表，结果全部符合预期。
- 另在临时库验证回退。写入压缩页后执行 `RESET wal_compression` 并强制退出，`a249639a` 报日志恢复失败并中止启动，换回新版能读回原行。在从未写过压缩页的另一空库执行 `ALTER SYSTEM SET wal_compression = off`，旧版报配置无效。仅删除配置中的该项后，旧版成功启动并读回原行。
- [逐字节重放测试](../tests/heap_wal_identity_codec_test.cpp)检查空闲区全零和残留一个非零字节的页面、随机页回退、记录截断、错误长度与非法引用。[启动恢复测试](../tests/recovery_integrity_test.cpp)给外层校验正确的记录写入非法压缩引用，确认启动失败且表文件大小不变。
- 使用 PostgreSQL 18.6 源码构建出的 `src/common/pg_lzcompress.o`，双向核对 PGLZ 数据。用 `std::mt19937(504)` 生成 4,000 组输入，长度在 1 到 8,192 之间，字节取值范围从 1 到 256 种。给本库编码器充足空间时，PostgreSQL 解出的 4,000 组均与输入一致。PostgreSQL 默认策略实际压缩的 1,662 组，本库也全部解对。另向本库解码器传入 10 万组随机字节和输出长度。测试程序与本库编解码代码启用 AddressSanitizer 和 UndefinedBehaviorSanitizer，未报告错误。这项检查不覆盖整个数据库或 PostgreSQL 目标文件。

运行 `python3 tests/wal_compression_protocol_e2e_test.py` 可复查本库。配置好[参考库连接](../tests/compat/pg_diff_runner.py)后，使用空测试库和 `--reference18` 执行 PostgreSQL 一侧。[使用和回退说明](MANUAL.md#wal-pglz-20261224) · [性能测量](performance-report-2026-10-30.md#wal-pglz-20261224)

<a id="copy-where-20261224"></a>

## 2026-12-24 · 导入筛选、连接清理和并发测试

**最终版 `10e959c9` 有 29 个测试程序未通过。** 其中 28 个与[上一轮](#array-cast-20261224)的失败记录一致，另有 1 个 COPY 协议程序超时。多个程序会重复检查同一条 SQL，程序数不能直接当作缺陷数。

| 验证范围 | 通过 | 未通过 |
| --- | ---: | ---: |
| 全部注册的 Python 程序 | 876 / 902 | 26 |
| 本轮涉及的 C++ 程序 | 124 / 127 | 3 |
| 命令行前端程序 | 4 / 4 | 0 |
| PostgreSQL 18.6 对照 SQL | 512 / 512 | 0 |

新增的导入筛选和断开连接测试都通过了。仍有数组报错顺序、列信息、时间间隔运算和大阶乘精度等差异。最终版的 25 个 Python 失败断言与原记录一致，比较时忽略了随机生成的模式名。另一个程序 [`copy_protocol_e2e_test.py`](../tests/copy_protocol_e2e_test.py#L910) 在第 910 行等待回复超过 120 秒。根因未确定，按[用户暂缓的范围](deferred-scope.md)保留观察结果，没有单独重跑或修改中断处理。

### 导入结果与恢复

[导入筛选测试](../tests/copy_where_protocol_e2e_test.py)在本库通过 70 项，在 PostgreSQL 18.6 通过 71 项。参考库多执行一条 `ROLLBACK`，本库在相同位置强制退出后重启。两边都保留了已提交的商品和触发器记录，未提交的记录都没有留下。用空数据库执行 `python3 tests/copy_where_protocol_e2e_test.py`，设好[参考库连接](../tests/compat/pg_diff_runner.py)后加 `--reference18` 可运行另一侧。

- 文本、CSV、二进制、服务器文件、列清单和默认值均有覆盖。客户端每三字节发送一条消息，二进制使用扩展协议。核对返回行数、触发器修改前后的值、整批记录、保存点和事务状态。
- `WHERE false` 遇到非法整数仍报 `22P02`。`ON_ERROR ignore` 可以跳过输入转换错误，条件中除零仍报 `22012`。没有读取筛选列的权限报 `42501`，引用生成列报 `42P10`，使用子查询报 `0A000`。
- 另用种子 `1955` 组合 180 个整数条件，覆盖比较、区间、集合、空值以及 `AND` 和 `OR`。每次导入 17 行，含 64 位整数两端和相邻的大整数。命令标签和保留的行号全部匹配。另有 41 条语句对照通过，包括临时表、引号标识符和序列默认值。
- 用 PostgreSQL 18.6 的 `psql` 在两个空库执行[手册示例](MANUAL.md#copy-where-20261224)，都返回 `COPY 1` 和 `2|5`。仅对 `CopyFormat.cpp` 开启 AddressSanitizer 和 UndefinedBehaviorSanitizer，导入筛选、整批触发器、二进制导入导出分别通过 70、83、125 项。没有做泄漏检查或全库插桩。[计时和构建配置](performance-report-2026-10-30.md#copy-where-20261224)

### 两个并发测试问题

`8faecc81` 修改了[对照测试的启动程序](../tests/compat/pg_diff_runner.py)。首轮 `inherited_trigger_transition` 曾在建立连接时被拒，单独重跑两种顺序均通过。另做 24 路并发启动，每次连接后执行 `SELECT 1` 并停止服务。原版 2,000 次中有 6 次明确报告无法绑定端口。仅保留回环地址时仍有 3 次失败。按服务端实际绑定的全部本地地址选择端口，并在 Linux 上保留到连接成功，5,000 次全部通过。[启动程序的 41 项检查](../tests/pg_diff_runner_test.py)均通过。首轮没有记录子进程的错误输出，无法确认那一次失败的具体原因。

`a4954279` 修改了[WAL 位置测试](../tests/wal_position_protocol_e2e_test.py)。事务未提交时，后台线程可以在两次读取之间刷盘。让两个连接间隔 550 毫秒读取，原断言连续三次因位置从 160 前进到 600 而失败。现在由写入连接在另一连接读取前后各取一次位置，检查三个值依次不减，且不超过实际日志末尾。提交后两端仍必须精确等于提交位置，检查点完成后也必须相等。三次延迟复测和正常运行都通过。未改动数据库刷盘行为。

<a id="disconnect-temp-20261224"></a>

### 连接断开时另一个连接正在建表

第二轮回归中，`inherited_trigger_transition` 和 `wal_position` 均通过。`truncate_privilege` 在断开临时表所属连接后立即建表，报 `55P03`，单独重跑通过。按 12 路并发在独立数据库中运行原测试 48 次，修复前 3 次报锁冲突，2 次报 `XX000`，提示新表缺少目录记录。原测试保留了全部 134 项检查。

[新增并发测试](../tests/disconnect_temp_ddl_protocol_e2e_test.py)连续建立 8 张普通表，每次让持有临时表的一个或两个连接断开，另一个连接立即建表，不等待清理、不重试。检查未提交数据是否回滚、临时表记录是否消失、普通表数据是否保留。本库强制重启再读一次，参考库断开重连。修复前有一次仍查到 `scratch_1`。第一版改动让原来的 48 次测试都通过了，但清理临时表时等待建表结束，建表方等了 5 秒仍拿不到断开方持有的应用锁。

回滚后先释放应用锁，解决了这个相互等待的问题。此时原测试再次全部通过，但并发重复新测试 48 次，有 43 次仍能查到临时表的记录。原因是建表事务释放数据库锁时，执行这条语句的连接可能还占着目录写入权。清理操作现在会等到同时取得数据库共享锁和目录写入权才开始修改文件。若目录仍有其他写入者，会先让出数据库锁，避免挡住对方。

`10e959c9` 通过了同一组 104 项检查。PostgreSQL 18.6 在三个空库中各通过 104 项。再以 12 路并发分别运行两组测试，每次启动独立的本库实例，`truncate_privilege` 通过 48/48，`disconnect_temp_ddl` 通过 48/48。没有改动原权限测试的断开顺序和断言。[断开连接耗时](performance-report-2026-10-30.md#disconnect-temp-20261224)

### 回归范围

首次运行已注册的 901 个 Python 测试程序，874 个通过。修正并发启动和 WAL 位置测试后，第二轮通过 875 个，新增一次清表权限测试失败。两轮都有 25 个程序的最后一条失败断言与原记录相同，比较时忽略了测试随机生成的模式名。

新增并发测试后，第三轮回归通过 875/902。除原有失败外，新程序检出了临时表残留。前两轮通过的 COPY 协议程序在这一轮和最终版都超时。第四轮修复临时表清理后通过 876/902。

首次另测了 98 个相关的 C++ 程序，95 个通过。加入回滚、临时表和目录恢复等测试后，两轮各通过 124/127。`factorial_signature`、`interval_extract_semantics`、`returning_declaration_api` 的日志与原记录逐字节相同。4 个命令行前端程序全部通过。四轮各运行 512 组 SQL，与 PostgreSQL 18.6 对照均通过。本轮未重跑全部 C++ 程序。[此前的全量测试](#regression-20261224) · [用户暂缓的范围](deferred-scope.md)

<a id="array-cast-20261224"></a>

## 2026-12-24 · 数组转换和读表权限

`695d64db` 修复了先授予一列、再授予整表读取权限时报错的问题。原来卡在授权步骤的[集合运算](../tests/set_operation_structured_protocol_e2e_test.py)和[简单查询](../tests/simple_query_runtime_result_protocol_e2e_test.py)现在都能执行到最后。`fe28399f` 修复了数组元素误用同名自定义类型、直接转换一列时报找不到列、以及只允许查看一列时误报无权限的问题。

**复测后，900 个 Python 测试程序通过 875 个，86 个相关 C++ 程序通过 83 个，4 个命令行前端程序全部通过。另有 512 组 SQL 与 PostgreSQL 18.6 对照，全部通过。** [此前失败的 30 个程序](#regression-20261212)中已有 2 个通过，其余 28 个仍失败。程序数与缺陷数没有一一对应关系。

### 两库对照

| 检查 | 验证内容 |
| --- | --- |
| [数组类型和列权限](../tests/array_cast_namespace_protocol_e2e_test.py) | 同名自定义类型仍按自己的约束报 `23514`。指定内置文本数组可以读回原文，非法 UUID 元素报 `22P02`。只允许查看一列的角色可以转换该列，用其他列筛选或排序报 `42501`。核对 `CAST` 和 `::` 的列名、类型编号、值和空值。 |
| [从列权限改为整表权限](../tests/table_grant_scope_protocol_e2e_test.py) | PostgreSQL 18.6 通过 67 项，本库通过 79 项。核对保存点回滚、转授、收回单列权限和级联撤销。额外 12 项检查两种授权顺序下无法分别存储转授权资格时的错误和原权限。 |
| [手册](MANUAL.md#array-cast-20261224) | 两库分别运行数组和[授权](MANUAL.md#table-grant-scope-20261224)示例。读回 `{101,102,NULL}`，并在收回整表权限前后以接收者身份读取两列。 |

两项新测试都在本库的未提交事务中强制重启，分别确认原文本和列权限得以恢复。参考库用 `ROLLBACK` 复查同一结果。重启后也核对同名类型和二进制参数。使用空数据库运行这两个 Python 文件，已配置[参考库连接](../tests/compat/pg_diff_runner.py)时加 `--reference18`。

用[上一轮相同的随机输入](#binary-array-params-20261224)对照 35 种二进制数组，1,120 条回复完全一致。另以种子 `701142` 生成 384 条文本数组查询，维数从 1 到 6 循环，每维下标为 −1 到 0。元素包含空值、空字符串、引号、反斜杠、中文和换行。返回值、列名、错误码和命令标签全部一致。

另用 PostgreSQL 18.6 的 `libpq` 重复执行具名预备语句 `SELECT $1 AS codes`，类型编号为 `1009`。发送 `[-1:1]={deny,NULL,"NULL"}`，在 `masks.text` 禁止 `deny` 的环境中交叉检查文本和二进制收发。两库四种组合的结果都一致，文本 25 字节，二进制 40 字节。

### 回归范围

本轮使用 GCC 13.3、C++17、CMake 和 `-O0`，启用 ICU、zlib。对照使用 PostgreSQL 18.6。完整工程上一次的[全量结果](#regression-20261224)仍单独保留。本轮重跑全部注册的 Python 程序和与本次改动相关的 C++ 程序。[性能对照和编译选项](performance-report-2026-10-30.md#array-cast-20261224)

- 最终版本的 900 个 Python 程序并行运行时有 28 个失败。其中 `prepared_integer_reduction`、`time_input_normalization` 和 `explain_json_analyze` 在建立连接时被拒绝，单独重跑均通过。未确认三次启动失败的原因。
- 余下 25 个 Python 程序的最后一条失败断言与 `08232d49` 的记录相同，比较时忽略测试随机生成的模式名。3 个 C++ 程序的失败日志逐字节相同。仍有数组报错顺序、结果列信息、时间间隔字段和大阶乘精度等差异。[用户暂缓的范围](deferred-scope.md)保持原状。
- 开发过程中先跑过一次 899 个 Python 程序。除原来的 27 个失败外，新用例发现 `raw::pg_catalog.text[]` 被误认作整列的名字，另有 `custom_scalar_routine_declaration` 启动时连接被拒。这两项在最终版均通过。
- 单独对 `ExprEvaluator.cpp` 启用 AddressSanitizer 和 UndefinedBehaviorSanitizer。数组类型和列权限、二进制数组往返、从列权限改为整表权限这三个程序均通过。未启用内存泄漏检查，未覆盖全库插桩或 TLS。

<a id="binary-array-params-20261224"></a>

## 2026-12-24 · 二进制数组参数与字符串解析

本轮使用 `f5461caa` 作为旧版。35 种内置数组中，旧版能以二进制参数传入并读回 8 种，另外 27 种返回 `0A000`。`62c86e45` 补充了输入支持，`cea8b717` 减少了对字符串内容的重复扫描。最终版通过 **871 / 898 个 Python 程序、74 / 77 个相关 C++ 程序和 512 / 512 组 PostgreSQL 18.6 SQL 对照**。本次覆盖全部已注册的 Python 程序，C++ 按改动范围选取。

### 参数和结果

| 检查 | 结果 |
| --- | --- |
| [二进制数组往返](../tests/binary_array_roundtrip_protocol_e2e_test.py) | PostgreSQL 18.6 通过 262 项，本库通过 264 项。另两项检查本库的 32 MiB 数组展开限制和报错后继续使用连接。 |
| [原有五种数组](../tests/binary_builtin_array_parameter_protocol_e2e_test.py) | 两库各通过 1,852 项，包括参数重用、下标、格式和错误恢复。 |
| [客户端示例](MANUAL.md#binary-array-params-20261224) | 用 PostgreSQL 18.6 的 `libpq` 分别连接两库。均读回 `{t,NULL,f}`，二进制模式读回 34 字节，和输入逐字节相同。 |
| [字符串解析](../tests/parser_phase1_test.cpp) | 旧版和新版都保留原始字符串及其位置，包括长字符串、大小写、中文和 SQL 关键字。 |

另以种子 `9816325` 生成 1,120 条请求，每种数组各 32 条，维数从 1 到 6 循环，各维长度为 1 或 2，下标起点取 −5 到 6。使用随机整数、位串、时钟、字节和文本等数据，几何和网络地址从已有样本中抽取。逐条对比两库返回的完整消息，**1,120 条全部一致**。这批样本未覆盖每种类型的完整取值范围。

首版在 245 个输入中有一处差异。JSONB 数组的元素以零字节结尾时，本库先报告 JSON 语法错误。改为先检查文本编码后，两库都返回 `22021`，245 个输入复测一致。另检查了带时区时间同时出现非法时钟、缺少偏移或尾部多余字节时的报错顺序。

事务测试通过同一条预备语句传入 `timetz[]` 和 `bytea[]`。第一次使用错误元素类型，回滚到保存点后重试成功。提交后再修改一列，本库在提交前强制重启，参考库执行回滚。两库读回的下标、空值和字节均与已提交内容一致。

### 仍失败的程序和复测方法

- [此前的 30 个程序](#regression-20261212)仍全部失败。与 `08232d49` 的复测记录相比，3 份 C++ 日志逐字节相同。忽略随机模式名后，27 个 Python 程序的最后一条断言也分别一致。
- 在 `62c86e45` 上，`copy_protocol_e2e_test.py` 第 910 行在定向回归和第一轮全量运行中各超时一次。`cea8b717` 的全量运行中该程序通过。[已暂缓的调查](deferred-scope.md)没有恢复，保留两次超时记录。
- 最终版的 `stored_function_quoted_range_scope` 在建立连接时失败，单独重跑通过。新增解析测试起初把 `::` 当成了 `CAST` 的语法节点。查明两者的表示不同后，分别检查两种写法的类型、原文和位置，旧版与新版均通过。
- 使用 GCC 13.3、C++17、`-O0`、ICU、zlib 和独立测试目录。另对 `CopyBinary.cpp` 启用 AddressSanitizer 和 UndefinedBehaviorSanitizer，两个数组参数程序及三个二进制复制程序均通过。未验证全工程插桩、内存泄漏或 TLS。

使用 `python3 tests/binary_array_roundtrip_protocol_e2e_test.py` 复测。配置[参考库](../tests/compat/pg_diff_runner.py)后加 `--reference18`，使用空数据库。[计时和编译选项](performance-report-2026-10-30.md#binary-array-params-20261224)

<a id="copy-triggers-20261224"></a>

## 2026-12-24 · 导入一批数据时，触发器执行几次

`63e853d7` 遇到语句级触发器时，会在客户端发送数据前返回 `0A000`。`08232d49` 已支持普通表的客户端和文件导入。**40 个相关 C++ 程序、65 个相关 Python 程序和 512 组 PostgreSQL 18.6 SQL 对照全部通过。** 本次没有重跑所有程序。

| 检查 | 结果 |
| --- | --- |
| [导入与触发器](../tests/copy_insert_statement_protocol_e2e_test.py) | 本库通过 83 项，PostgreSQL 18.6 通过 84 项。本库在事务未提交时强制重启，参考库多执行一条 `ROLLBACK`。两边均核对商品、日志和历史表。 |
| [手册示例](MANUAL.md#copy-triggers-20261224) | 用 PostgreSQL 18.6 的 `psql` 分别连接两个数据库，均收到 `COPY 2`，日志表都只有一行，记录的数量为 2。 |
| [日志写入故障](../tests/wal_append_failure_test.cpp) | 255 项通过，包含短写、重试和损坏的文件尾部。 |

- 空文件、空数据流和全部被行级触发器跳过的批次，都各执行一次语句开始和结束触发器。CSV 字段可以跨行、跨消息。二进制输入按每条消息一个字节发送。接受的行保留触发器改过的值，转换失败后跳过的行不会出现在历史表。
- 两行数据先写入子节点再写入父节点。写入前，行级触发器依次看到 0 行和 1 行。导入结束时，两个行级触发器调用和一个语句级触发器调用都看到 2 行。缺失父节点时，返回 `23503` 并撤销本批日志。
- 语句开始或结束触发器报错、同批主键重复、类型转换出错或客户端放弃导入时，商品和日志都不能留下部分写入。回滚到保存点后可以重新导入并提交。

另行复测[之前全量测试](#regression-20261224)中失败的 [30 个程序](#regression-20261212)，**30 个仍失败**。与 `7d62bd8d` 的复测记录相比，3 个 C++ 程序的输出逐字节一致。忽略测试中随机生成的模式名后，27 个 Python 程序的最后一条断言也分别与之前一致。此次没有修改这些测试或将它们记为通过。

复测可运行 `python3 tests/copy_insert_statement_protocol_e2e_test.py`。同机配置好[参考库连接](../tests/compat/pg_diff_runner.py)后加 `--reference18`，使用空数据库，确保服务器可读测试临时文件。本库使用 GCC 13.3、C++17、`-O0`、ICU 和 zlib，未验证 TLS。[导入计时](performance-report-2026-10-30.md#copy-triggers-20261224)

<a id="copy-east-asia-20261224"></a>

## 2026-12-24 · 日文、繁体中文和韩文文件

`a4817be3` 指定 SJIS、BIG5、EUC_KR、UHC 导出时均返回 `0A000`。`510bfc7b` 已能读取和输出这四种编码。通过了 33 个相关 C++ 程序、31 个相关 Python 程序和 512 组 PostgreSQL 18.6 SQL 对照。下面两个测试已计入程序总数。这次没有重跑全部程序，[此前的 30 个失败程序](#copy-send-20261224)仍保留。

| 检查 | 本库 | PostgreSQL 18.6 |
| --- | --- | --- |
| [字符和边界检查](../tests/copy_encoding_test.cpp) | 228,149 项通过 | 不适用 |
| [客户端、文件、错误和回滚](../tests/copy_encoding_protocol_e2e_test.py) | 530 项通过 | 524 项通过 |
| [手册中的商品表示例](MANUAL.md#copy-east-asia-20261224) | 读入 19 字节，输出 24 字节 UTF-8 | 相同 |

### 两个方向分别核对

另用 PostgreSQL 18.6 的 `convert_from` 和 `convert_to` 逐项比对本库转换函数。**368,896 项的字符、输出字节或错误码全部一致。** 从 `80` 至 `FF` 的每个单字节开始，再检查首字节在此范围内的所有双字节组合。SJIS 的 `A1` 至 `DF` 是独立的半角字符，已按单字节检查。反向检查 U+0080 至 U+FFFF，排除代理码点，每种编码 63,360 项。完整映射还通过真实 CSV 导入和导出，与 Python 标准库加上述编码的例外规则对照。

| 编码 | 输入检查数 | 可解码的非 ASCII 写法 | 不同字符数 |
| --- | ---: | ---: | ---: |
| SJIS | 16,768 | 7,787 | 7,389 |
| BIG5 | 32,896 | 13,717 | 13,711 |
| EUC_KR | 32,896 | 8,227 | 8,227 |
| UHC | 32,896 | 17,237 | 17,237 |

SJIS 导出另接受 8 个字符，其中日元符号和上划线会变成 ASCII 字节。核对了转换后出现的分隔符、反斜杠、单列结束标记和空值标记，也检查了位于双字节字符内部的相同字节。BIG5 有 7 种写法都读成 U+FFFD，重写时统一选 `A1 5A`。UHC 支持两段私用字符，EUC_KR 对相同输入返回 `22P05`。规则参考 PostgreSQL 的 [SJIS](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/mb/Unicode/UCS_to_SJIS.pl)、[BIG5](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/mb/Unicode/UCS_to_BIG5.pl)、[UHC](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/mb/Unicode/UCS_to_UHC.pl) 和[字节检查](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/common/wchar.c)。

### 文件和恢复

把单个字符分成多条客户端消息，另在文件的第 65,536 字节放入“表”的首字节，核对下一块数据能补齐该字。检查错误字节即使在 `ON_ERROR ignore` 下也会中止导入，回滚到保存点后可继续操作。本库另外三次在未提交的事务内导入并强制停止数据库，重启后逐字节核对已提交的内容。每次多两条事务和导入检查。

CMake 调试构建和仅将 `CopyEncoding.cpp`、`CopyFormat.cpp` 用 GCC 13.3、C++17、`-O2` 编译的构建都通过了该协议测试。另用 `-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 检查这两个模块及 C++ 测试，其余对象沿用调试构建，228,149 项全部通过。

运行 `python3 tests/copy_encoding_protocol_e2e_test.py` 测本库。配置同机 PostgreSQL 18.6 后加 `--reference18` 测参考端，两个服务都需要能访问各自测试的临时目录。[用法](MANUAL.md#copy-east-asia-20261224) · [性能](performance-report-2026-10-30.md#copy-east-asia-20261224)

<a id="copy-send-20261224"></a>

## 2026-12-24 · 向客户端连续导出多行

`69857d3c` 跑完全部 **896 个 Python 测试，复测后 869 个通过，27 个仍失败**。另测 47 个 C++ 程序和 4 个命令行前端程序，其中 48 个通过，3 个仍失败。512 组 SQL 与 PostgreSQL 18.6 的返回值、空值、列名和错误码对照全部通过。

- 全部 Python 测试使用调试构建和 120 秒的客户端等待上限。首轮 30 个程序失败。其中 `gist_empty_key`、`gist_empty_legacy_file` 和 `constraint_not_valid` 要求使用原有的 15 秒上限，启动时拒绝了测试设置。恢复默认值后，三个程序在调试和优化构建中都通过。
- 用 GCC 13.3、C++17、`-O2`、ICU 和 zlib 构建数据库，复测 31 个相关 Python 程序和 27 个失败程序。另将优化后的数据库对象与 `-O0` 测试代码链接，检查网络、编码、存储和崩溃恢复等功能。写前日志追加故障测试通过全部 255 项。
- 仍失败的 30 个程序与[此前全量测试](#regression-20261224)的[名单](#regression-20261212)一致。与 `7d62bd8d` 的复测记录相比，3 个 C++ 程序的日志逐字节一致。仅在比较日志时去掉四种随机模式名的后缀，27 个 Python 程序的最后一条断言一致。此次没有重跑所有 C++ 程序。

[协议测试](../tests/copy_data_batch_protocol_e2e_test.py)逐条检查 **9,444 条 `CopyData` 消息**。PostgreSQL 18.6 通过 30 项检查，本库通过 32 项。本库多出的两项分别是开启事务和在事务内删除数据。随后强制停止数据库。重启后，再次导出并核对全部 1,031 行。本库用普通 TCP 和 TLS 1.3 连接分别完成了这组检查。TLS 测试使用临时证书，将调试构建的网络代码与 OpenSSL 套接字实现链接。

- 表和查询均有覆盖。用简单和扩展协议导出空结果、文本、带表头的 GB18030 CSV 和二进制结果，检查消息顺序、空字符串、空值、二进制文件头和结尾、行数及事务状态。
- 第 1、73 或 1,029 行成功后让下一行除以零，检查先收到已完成的行，再收到 `22012`。改用 LATIN1 时检查已发出的表头和 7 行数据，随后收到 `22P05`。两种失败都不得出现导出成功的标记。回滚到保存点后连接仍可用。
- [C++ 测试](../tests/data_row_batch_test.cpp)覆盖总长 8,191、8,192、8,193 字节的消息、超过 128 KiB 的行、一次只写入部分数据、系统调用被打断、写入期限到期，以及连接断开后不重复发送。另用 `-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 检查协议模块、套接字替身和测试代码，其他对象使用调试构建。检查通过。

另用种子 241224 生成 12 批各 172 行数据，混合空值、中文、表情、引号、制表符、回车、换行和大小接近 8 KiB 的字段。每批在两个数据库上按编号导出二进制、UTF-8 和 GB18030 文本及 CSV。60 次导出的所有响应一致，包含 10,356 条数据消息，共 7,444,663 字节内容。另在调试构建下复测了 17 个涉及复合类型、索引、触发器等功能的程序，全部通过，已计入 896 个程序中。

运行 `python3 tests/copy_data_batch_protocol_e2e_test.py` 测试本库。配置 PostgreSQL 18.6 连接后加 `--reference18` 运行参考端检查。[操作说明](MANUAL.md#copy-batch) · [耗时和写入次数](performance-report-2026-10-30.md#copy-send-20261224)

<a id="copy-gb-20261224"></a>

## 2026-12-24 · 中文 CSV 和文本文件

`2046af71` 导出 GBK、GB18030 和 EUC_CN 时均返回 `0A000`。`fc644cc8` 通过 32 个相关 C++ 程序、30 个相关 Python 程序和 512 组 PostgreSQL SQL 对照。以下两项编码测试已计入程序总数。没有重跑[此前完整测试](#regression-20261224)，原有 30 个失败程序仍然保留。

| 检查 | 本库 | PostgreSQL 18.6 |
| --- | --- | --- |
| [编码与分包的 C++ 测试](../tests/copy_encoding_test.cpp) | 112,238 项通过 | 不适用 |
| [文件、协议和回滚测试](../tests/copy_encoding_protocol_e2e_test.py) | 451 项通过 | 447 项通过 |
| 手册中的商品表示例 | GBK 输入和 GB18030 输出匹配 | 同样通过 |

**字符映射。** 检查三个编码中首字节大于 127 的全部 98,304 个双字节组合，核对往返结果或错误码。用 Python 标准库生成预期文本，在两端通过 `COPY` 读写 EUC_CN 的 7,445 个、GBK 的 21,791 个、GB18030 的 23,940 个有效双字节字符。另对照 GB18030 的 39,420 个基本多文种平面四字节位置和补充平面的首尾。C++ 还对除零字符外的所有 Unicode 标量做了 GB18030 往返测试。

**版本差异。** 本机 iconv 与 PostgreSQL 18.6 使用的 [GB18030 转换规则](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/mb/conversion_procs/utf8_and_gb18030/utf8_and_gb18030.c)在 19 个双字节和 19 个四字节位置有差异。实现先按 2000 版确定双字节映射，再按码点顺序为剩余字符分配四字节位置。比如 `A8 BC` 对应 U+E7C7，`81 35 F4 37` 对应 U+1E3F。编码选项范围参照 [PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html)和[字符集列表](https://www.postgresql.org/docs/18/multibyte.html)。也核对了 [DuckDB 文件编码扩展](https://duckdb.org/docs/current/core_extensions/encodings)和 [SQLite 文本绑定接口](https://www.sqlite.org/c3ref/bind_blob.html)指定输入编码的方式。

**分隔符、分包与恢复。** GBK 的「乗」以反斜杠字节结尾，「亅」以竖线字节结尾。用竖线分列并把每个字节放进单独一条消息，核对文本和 CSV 导入导出。文件测试让 64 KiB 缓冲区在四字节汉字中间结束。另检查中文列名、空值与默认值、保存点回滚、非法和截断字节、结束标记后的无效数据。两组本库专有测试在事务内写入后强制重启，随后核对已提交数据仍在、未提交行消失。

另外用种子 2412 生成 60 批共 2,880 行 CSV，包含引号、反斜杠、逗号和字段内换行。组合五种编码、三种换行和四种消息大小上限，两端按编号读回均与原始数据一致。

构建使用 GCC 13.3、C++17、`-O0`、glibc iconv、ICU 和 zlib，未启用 TLS。对两个转换与解析模块及其 C++ 测试另用 `-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 检查，其他对象沿用调试构建。112,238 项全部通过。

运行 `python3 tests/copy_encoding_protocol_e2e_test.py` 检查本库。连接同机 PostgreSQL 18.6 时加 `--reference18`，数据库进程需要有权读写测试临时目录。[手册](MANUAL.md#copy-gb-20261224) · [实测耗时](performance-report-2026-10-30.md#copy-gb-20261224)

<a id="copy-encoding-20261224"></a>

## 2026-12-24 · CSV 和文本的 27 种单字节编码

`886cbb52` 在 `COPY FROM STDIN` 指定 `LATIN1` 时返回 `0A000`。`d7c14968` 通过 **32 个相关 C++ 程序、30 个相关 Python 程序和 512 组 SQL 对照**。两类程序均包含下表中的新测试。本次按改动范围复测，没有重跑全部程序。

另用 `d7c14968` 重跑[此前全量测试](#regression-20261224)中失败的 30 个程序，**30 个仍失败**。[失败名单](#regression-20261212)没有变化。与 `7d62bd8d` 复测日志相比，3 个 C++ 程序的日志逐字节一致。仅在比较日志时去掉四种随机模式名的后缀，27 个 Python 程序最后抛出的断言均一致。测试代码中的断言保持原样。

| 检查 | 结果 |
| --- | --- |
| [转换和 CSV 分包](../tests/copy_encoding_test.cpp) | 13,826 项通过。覆盖 12 个任务首次并发使用同一编码、别名、非法输入、逐字节往返、多行记录在每个位置拆包，以及转成 UTF-8 后恰好 16 MiB 和超出 1 字节的记录。 |
| [客户端和服务器文件](../tests/copy_encoding_protocol_e2e_test.py) | PostgreSQL 18.6 通过 371 项。本库通过 373 项，另两项在未提交事务中导入，随后强制停止并重启。重启后核对已提交记录仍在，未提交记录消失。 |
| 手册示例 | 两端都正确读回 `café 5 €`，Windows-1252 输出与输入逐字节一致。改用 LATIN1 导出时都收到 `22P05`。 |

按 Python 标准库逐个解码每种编码的 `0x80` 到 `0xFF`，共 3,456 种组合。3,255 个可转换字节逐个核对字符与导出字节，201 个未定义字节分别核对 `22P05`。额外用 PostgreSQL 18.6 的 `convert_from` 独立核对了这批映射。检查还包括表头、空值、默认值、文本反斜杠转义、二进制输入输出、简单和扩展协议、保存点回滚和跨越 64 KiB 的文件字段和结果消息。

另外用种子 2412 生成 24 批共 1,152 行带引号的 CSV，包含逗号、双引号和字段内换行。组合 UTF-8 和 WIN1252、三种换行符、1、13、1,024 和 65,536 字节四种消息大小上限。两端按编号读回的结果均与输入一致。

构建使用 Linux、GCC 13.3、C++17、`-O0`、glibc iconv、ICU 和 zlib，未测试 TLS。另用 `-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 重新编译 `CopyEncoding.cpp`、`CopyFormat.cpp` 和新增的 C++ 测试，其他对象沿用调试构建，13,826 项通过。

通过 `bash scripts/build_tests.sh` 运行项目测试。单独执行 `python3 tests/copy_encoding_protocol_e2e_test.py` 可检查本库。连接同机的 PostgreSQL 18.6 时加 `--reference18`，参考进程需能访问测试的临时目录并有文件读写权限。

[手册示例](MANUAL.md#copy-encoding-20261224) · [性能对照](performance-report-2026-10-30.md#copy-encoding-20261224)

<a id="regression-20261224"></a>

## 2026-12-24 · 全量测试与修复后复测

**本轮共运行 2,121 个测试程序，复测后有 2,091 个通过，30 个仍失败。** 另有 512 组 SQL 与 PostgreSQL 18.6 对照通过。SQL 对照只覆盖选定的语句，独立程序还检查客户端收到的每条消息、报错阶段和列的来源。

| 测试 | 程序数 | 首次失败 | 复测后通过 | 仍失败 |
| --- | ---: | ---: | ---: | ---: |
| C++ | 1,223 | 3 | 1,220 | 3 |
| 命令行前端 | 4 | 0 | 4 | 0 |
| Python，含客户端协议 | 894 | 30 | 867 | 27 |

以 `40d44f02` 为起点，在排序改动开发期间跑完[测试入口](../scripts/build_tests.sh)原有的 2,120 个程序，再加入长短行混排测试。表中按每个程序最后一次结果汇总。最终版本 `7d62bd8d` 复测了 59 个 C++ 和前端程序、78 个 Python 程序，包含全部失败项，并再次跑完 512 组 SQL。没有在最终版本重跑全部程序。

### 查到的问题

- [日期索引测试](../tests/date_trunc_index_range_protocol_e2e_test.py)导入 337 行时等待超时。采样发现，提交触发自动统计，排序时反复转换同一时间值。改用微秒数比较后，原超时设置下通过了 96 项检查，包含回滚、重建索引和崩溃恢复。
- [标量排序](../tests/ordinary_scalar_order_protocol_e2e_test.py)等待响应超时，[整数索引查询](../tests/secondary_key_select_protocol_e2e_test.py)在重启后连接被拒。把客户端等待上限设为 120 秒后两者均通过。未确认这两次失败的根因。
- 剩下的 30 个程序与[上次的完整名单](#regression-20261212)相同。3 个 C++ 程序检查大数阶乘、时间间隔和同名函数。27 个 Python 程序还涉及数组报错时机、列描述、临时对象、预备语句和授权。部分程序共用相同的失败请求，其中两个在准备授权时就停止了。保留全部断言和[此前暂停的范围](deferred-scope.md)。

另用修改前的 `40d44f02` 重跑这 27 个 Python 程序，仍全部失败。仅在比较两次日志时去掉四个随机模式名的后缀，27 个程序最后抛出的断言均与 `7d62bd8d` 一致。3 个 C++ 失败程序的首轮日志与最终日志逐字节相同。

最终代码另经 CMake 重新构建，长短行混排的 43 项检查和日期索引的 96 项检查均通过。[写前日志故障测试](../tests/wal_append_failure_test.cpp)在全量测试中通过了 255 项。

### 新增检查

[时间列统计](../tests/analyze_comparison_cache_test.cpp)使用 31 行数据，覆盖微秒边界、无穷时间、空值、不同时区表示的同一时刻，以及无效输入与自身比较。按原比较函数独立计算最小值、最大值、直方图、不同值个数和常见值。重复分析后，包含其他测试表的 409,002 字节 `.stats` 文件与修改前逐字节相同。

[排序测试](../tests/bounded_sort_runs_test.cpp)检查三档内存、六种取行上限、相同键、空值、读写异常和临时文件释放。27 项通过。另用 GCC 13.3 的 AddressSanitizer 与 UndefinedBehaviorSanitizer 编译该测试及其包含的排序模板，其他对象沿用调试构建，27 项通过。

[长短行混排](../tests/sort_mixed_width_protocol_e2e_test.py)在 PostgreSQL 18.6 通过 39 项，本库另通过 4 项重启检查。使用 64 kB 和 16 MB 两档 `work_mem`，检查二进制结果、偏移超过总行数、保存点回滚和未提交写入。另用固定种子 2424 生成 497 行，在两个数据库上各跑 192 次查询，均与独立排序结果相符。

测试使用 GCC 13.3、C++17、`-O0`、ICU 和 zlib，没有验证 TLS。并行运行时各程序使用独立目录。可通过 `bash scripts/build_tests.sh` 运行项目清单，通过 `PGDIFF_HEADERS=1 python3 tests/compat/pg_diff_runner.py` 使用已配置的 PostgreSQL 参考库。单独检查混排时执行 `python3 tests/sort_mixed_width_protocol_e2e_test.py`，参考端加 `--reference18`。

[分页示例](MANUAL.md#sort-stats-20261224) · [计时与临时文件写入量](performance-report-2026-10-30.md#sort-stats-20261224)

<a id="domain-syntax-20261224"></a>

## 2026-12-24 · 批量导入时逐个检查域值

[域复制测试](../tests/copy_binary_domain_protocol_e2e_test.py)在 PostgreSQL 18.6 上通过 121 项，提交 `18379e71` 通过相同检查及 4 项恢复检查。两库往返的 256 行文件仍为 15,893 字节，内容完全一致。

- `smallint` 和 `bigint` 使用同一条规则。前 32 行交替写入正数、超过 32 位的整数和空值，第 33 行在任一列写入零，整批都要撤销。再次导入前 32 行并逐字节核对查询导出。
- 数组域检查通过序列记录执行次数。二进制复制中途失败时，已经执行的检查不会重复。CSV 跳过中间一条坏记录后，最后一条仍会检查并写入。
- 相关回归通过 66 个 Python 程序、27 个 C++ 程序和 512 组 PostgreSQL SQL 对照。首次批量运行的超时设置导致一个约束测试在执行 SQL 前退出。恢复测试要求的 15 秒后，142 项常规检查和 12 项重启检查通过。此前[全量测试](#regression-20261212)的 30 个失败程序本轮未复测。

使用 `python3 tests/copy_binary_domain_protocol_e2e_test.py` 复测。配置同机参考库后加 `--reference18`。[性能与解析次数](performance-report-2026-10-30.md#domain-syntax-20261224)

<a id="copy-domain-20261215"></a>

## 2026-12-15 · 二进制复制自定义域

旧版 `3cd8e0e2` 在导入第一行之前就返回 `0A000`。第一次修改后整表导出成功，但查询导出仍把域的编号当作基础类型的编号。后续测试又发现，同一行先有空值违反域约束、后有损坏的数组时，系统先报告了数组错误。

| 检查 | 结果 |
| --- | --- |
| [客户端与文件](../tests/copy_binary_domain_protocol_e2e_test.py) | PostgreSQL 18.6 通过 100 项。本库通过相同的检查和 4 项崩溃恢复相关检查。 |
| 约束和顺序 | 违反非空约束返回 `23502`，违反父域、子域、数组域或表检查返回 `23514`。后面的数组损坏或文件截断时，先报告前面出错的域。通过序列取值验证前面合法的域检查仍只执行一次。 |
| 事务与恢复 | 一批输入的第二行出错会撤销第一行。回滚到保存点后仍可提交。进程中止后保留已提交行，未提交行消失，继承约束继续生效。 |
| [域的查找](../tests/domain_ancestry_metadata_test.cpp) | 两个模式中定义同名域，切换 `search_path` 后重新查找未限定的父域。带模式名的父域保持不变。另检查循环、深度限制和损坏的定义文件。 |

双向文件测试先由 PostgreSQL 18.6 导出，本库导入后再导出，最后交回 PostgreSQL 读写。每次按编号排序，三份文件均为 15,893 字节，逐字节相同。表有 256 行，编号 `i` 为 0 到 255。第二列的域要求正整数小于 10，取值 `i % 9 + 1`。第三列的域要求整数数组恰有两个元素，下标为 `[-2:-2][3:4]`，内容为 `-i` 和空值。

依据 PostgreSQL 的[域约束规则](https://www.postgresql.org/docs/18/sql-createdomain.html)和[二进制输入实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/domains.c)验证转换时机。另对照 [SQLite 的表约束](https://sqlite.org/lang_createtable.html#ckconst)和 [DuckDB 的约束](https://duckdb.org/docs/current/sql/constraints)。文件格式和报错顺序只与 PostgreSQL 18.6 对照。

复测可运行 `python3 tests/copy_binary_domain_protocol_e2e_test.py`。同机参考库按[连接设置](../tests/compat/pg_diff_runner.py)配置后加 `--reference18`。文件测试需要数据库进程能访问临时目录。

提交 `223cb75b` 通过 512 组 PostgreSQL SQL 对照、61 个相关 Python 程序和 21 个相关 C++ 程序。另用 GCC 13.3、`-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 编译二进制输入、复制格式模块与[二进制输入测试](../tests/copy_binary_input_test.cpp)，19,912 项检查通过。此前[全量回归](#regression-20261212)中失败的 30 个程序本轮未复测。

[库存示例](MANUAL.md#copy-binary-domain) · [写入耗时](performance-report-2026-10-30.md#copy-domain-20261215)

<a id="copy-network-20261213"></a>

## 2026-12-13 · IP 和 MAC 地址的复制与恢复

**四份文件共 1,024 行、105,572 字节。** PostgreSQL 18.6 导出，本库 `9bf0b447` 导入后按编号排序导出，再交给 PostgreSQL 读写。三个阶段的文件逐字节一致。旧版 `190752b8` 在第一次二进制导入时返回 `0A000`。

| 检查 | 结果 |
| --- | --- |
| [二进制文件和客户端](../tests/copy_binary_network_protocol_e2e_test.py) | PostgreSQL 通过 164 项。本库还检查了重启前的未提交事务和重启后的已提交行，共通过 167 项。 |
| [文本和 CSV](../tests/copy_output_protocol_e2e_test.py) | PostgreSQL 通过 68 项，本库通过 78 项。核对表和查询的输出、不同列顺序、空值、冒号分隔符和强制引号。 |
| 错误和事务 | 地址族、前缀、长度标记非法或网段含主机位时返回 `22P03`。字段截断返回 `08P01`。第二行出错后第一行也未写入，事务能回滚到保存点。 |
| [逐字段检查](../tests/copy_binary_network_test.cpp) | 检查所有 IPv4 和 IPv6 前缀长度、四列空值组合、截断的存储记录和错误的网段。18,364 项通过。用 GCC 13.3、`-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 重新编译复制模块和该测试后复测通过。 |

复现时运行 `python3 tests/copy_binary_network_protocol_e2e_test.py` 和 `python3 tests/copy_output_protocol_e2e_test.py`。使用同机参考库时按[连接设置](../tests/compat/pg_diff_runner.py)配置并加 `--reference18`。服务端文件测试需要数据库进程能访问测试临时目录。

双向文件另用 Python `random.Random(186)`，依次生成 `inet`、`cidr`、`macaddr`、`macaddr8` 各 256 行。行号从 0 开始，每 11 行有一个空标量。二维数组的下标为 `[-1:0][3:4]`，元素依次取序号 `i`、`i+1`、空值和 `i+3`。每次生成地址时，偶数序号用 32 位，奇数用 128 位，前缀为序号整除 2 后对位宽加一取余。网段清零主机位。MAC 地址分别取 6 或 8 个随机字节。

实现对照了 PostgreSQL 的 [IP 地址接收规则](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/network.c)和 [MAC 地址扩展规则](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/mac8.c)。另参考了 [DuckDB 的 INET 类型](https://duckdb.org/docs/extensions/inet)和 [SQLite 的 BLOB 存储](https://www.sqlite.org/datatype3.html)。文件兼容性只用 PostgreSQL 18.6 验证。

相关回归通过 512 组 PostgreSQL SQL 对照、49 个 Python 程序和 12 个 C++ 程序，包含上表测试。开发期间另外复测了[此前全量回归](#regression-20261212)中失败的 30 个程序，仍有 3 个 C++ 和 27 个 Python 程序失败。本次没有重新执行全部 2,106 个程序。

[手册示例](MANUAL.md#copy-binary-network) · [导入导出耗时](performance-report-2026-10-30.md#copy-network-20261213)

<a id="copy-geometry-20261213"></a>

## 2026-12-13 · 几何数据和数组的二进制复制

**从 PostgreSQL 18.6 导出 896 行，在本库导入、导出，再交给 PostgreSQL 读回。** 七份文件共 196,327 字节。按编号排序后，三次导出的文件都与按输入生成的预期字节一致。

旧版 `ca8752fa` 拒绝第一条几何导入，返回 `0A000`。接入二进制格式后，测试又发现写入 `point[]` 时把整个数组当成一个点校验，长路径也受默认宽度限制。两处均由 `88dd496d` 修复。

| 覆盖范围 | 结果 |
| --- | --- |
| [文件与客户端](../tests/copy_binary_geometry_protocol_e2e_test.py) | PostgreSQL 18.6 通过 201 项。本库通过同样的 201 项和 11 项本库检查。普通和预编译请求都按单字节拆分小记录。覆盖列顺序、二维数组、空数组、空元素、带符号的零、极小坐标、非零闭合标记及矩形两个角的坐标顺序。 |
| 错误和恢复 | 字段截断返回 `08P01`。多余字节、无效点数、非法直线和负半径返回 `22P03`。中途出错时前一行也会撤销。检查了保存点、4,097 个点的路径和多边形、更新大字段、强制重启及整行解码超限。非有限点坐标仅在本库测试拒绝行为。 |
| [坐标编解码](../tests/geometry_binary_field_test.cpp) | 89,040 项通过。另用 GCC 13.3、`-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 编译几何处理代码及该程序，也全部通过。逐个测试字段截断位置、输出长度边界和随机双精度坐标的往返精度。 |
| [存储和索引](../tests/geometric_test.cpp) | 普通写入和更新点数组能保留下标和空值，非法数组不会替换已有值。单点 SP-GiST 索引仍可创建，点数组列拒绝创建这类索引。 |

另有 512 组 PostgreSQL SQL 对照、44 个 Python 测试和 14 个 C++ 测试通过。此前全量测试中未通过的项目仍见[全量报告](#regression-20261212)。

复测可运行 `python3 tests/copy_binary_geometry_protocol_e2e_test.py`。同机参考库加 `--reference18`，数据库进程需要能访问测试的临时目录。另做的双向交换采用 Python `random.Random(186)`，按 `point`、`lseg`、`box`、`line`、`polygon`、`circle`、`path` 的顺序各生成 128 行。每行包含整数编号、一个几何值和一个 2×2 数组。编号从 0 开始，每逢 11 的倍数将单值列置空。数组从下标 `[-1][3]` 开始，第二个元素为空。坐标在 -100000 到 100000 之间，路径和多边形含 1 到 8 个点。

文件采用 [PostgreSQL 的 COPY 规则](https://www.postgresql.org/docs/18/sql-copy.html)和[各几何类型的收发格式](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/geo_ops.c)。对比调研中，[DuckDB 的 ST_AsWKB](https://duckdb.org/docs/current/core_extensions/spatial/functions) 输出 WKB，[SQLite Geopoly](https://www.sqlite.org/geopoly.html) 的二进制多边形使用 32 位浮点坐标。这两种格式不能直接当成本库的二进制 COPY 文件导入。

[手册示例](MANUAL.md#copy-binary-geometry) · [传输量和耗时](performance-report-2026-10-30.md#copy-geometry-20261213)

<a id="copy-output-20261213"></a>

## 2026-12-13 · 整表导出的时间、坐标和转义

**旧版 `73ce9152` 在纽约时区导出整张表时写出了 UTC 时间，还把 `(1,2)` 写成 `1,2`。** 同一行通过查询导出时是正确的。修复后两种导出方式均能写出带偏移量的当地时间，并保留坐标括号。[示例](MANUAL.md#copy-output)

| 检查 | 结果 |
| --- | --- |
| [导出和读回](../tests/copy_output_protocol_e2e_test.py) | PostgreSQL 18.6 通过 52 项，本库 `d443a831` 通过相同的 52 项和另 10 项重启检查。覆盖普通和预编译请求、服务器文件和客户端、换列顺序、表头、空值、无限时间、7 种几何类型和跨 64 KiB 边界的中文。 |
| 时区和事务 | 核对纽约夏冬两季和加德满都的时间偏移。在纽约时区写出文本和 CSV，再以 UTC 读回。删除后导出空表，再回滚，数据恢复。未提交删除时强制重启也能读回原数据。会话时区用 `SET TIME ZONE` 设置，事务内的 `SET LOCAL TIME ZONE` 仍返回 `0A000`，沿用[原有暂缓范围](issue-review-r140-timezone-set-grammar.md)。 |
| [字段格式](../tests/copy_output_test.cpp) | 613 项检查通过。用 GCC 13.3、`-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 编译格式处理代码和测试程序后也全部通过。检查连续控制字符、普通文本、空字节、分隔符和自定义转义。直接调用测试中的空字节不代表 SQL 文本允许空字节。 |
| 相关回归 | 512 组 PostgreSQL SQL 对照、43 个 Python 程序、8 个 C++ 程序均通过。另行复查的 6 个既有失败程序仍失败，见下文。 |

本轮再次运行 [全量回归](#regression-20261212) 中的 `interval_division`、`array_constructor_typmod`、`derived_with_dispatch`、`cte_window_owner`、`nested_window_projection` 和 `quantified_query_demand` 协议测试。前一个程序的 10 个差异都在扩展协议的绑定阶段。最后一个程序的前 84 项通过，随后 890 项中有 1 项失败，除零错误前多收到布尔列描述。用旧版和新版各运行一次。除时间间隔测试的报告保存路径外，6 份程序输出逐字节相同，时间间隔的 106 项原始记录也完全相同。这 6 个程序均未计入上述通过数。

运行 `python3 tests/copy_output_protocol_e2e_test.py` 可复测。连接本机参考库时加 `--reference18`，数据库进程须能访问临时目录。参考了 PostgreSQL 对[时间显示](https://www.postgresql.org/docs/18/datatype-datetime.html)和[几何类型](https://www.postgresql.org/docs/18/datatype-geometric.html)的说明。[导出性能](performance-report-2026-10-30.md#copy-output-20261213)

<a id="copy-query-file-20261213"></a>

## 2026-12-13 · 服务器文件中的查询结果

**文本、CSV 和二进制文件都与 PostgreSQL 18.6 逐字节相同。** 每种格式分别导出 1,024 行短记录和 128 行长记录，均按编号降序排列。短记录的文本和 CSV 各 37,834 字节，二进制 47,125 字节。长记录中，文本和 CSV 各 1,049,127 字节，二进制 1,050,389 字节。两边输出还分别与按输入生成的预期文件核对。[数据和查询](performance-report-2026-10-30.md#copy-query-file-20261213)

[查询导出测试](../tests/copy_query_file_protocol_e2e_test.py)在参考端通过 72 项，在本库 `8a26df73` 通过这 72 项和 8 项本库检查。旧版 `21d34f56` 在第一条查询导出时返回 `0A000`。

| 场景 | 结果 |
| --- | --- |
| 普通请求和预编译请求 | 文件内容和 `TO STDOUT` 一致。检查了空结果、列名、带换行的中文、引号、空值、空字符串、时区和坐标。只读事务中可以用 `WITH` 查询导出。 |
| 打开文件前报错 | 缺表、缺列、错误的 `FORCE_QUOTE` 列和常量除零均保留旧内容。相对路径、目录和缺少父目录分别返回 `42602`、`42809`、`58P01`。只授予表读取权限时，写文件返回 `42501`。 |
| 回滚和恢复 | 当前事务可以导出未提交的行。回滚后表中没有该行，文件仍保留。逐行计算时遇到除零返回 `22012`，可回到保存点并提交。 |
| 本库另测 | 修改数据、锁定结果行、二进制输出 `point` 在两种请求下均被拒绝，原文件未改动。另在未提交删除后强制重启，重新导出时能读回原数据。 |

本轮另通过 512 组 SQL 对照、7 个 C++ 和 37 个 Python 测试程序。这里只复测了相关功能。[上次全量回归](#regression-20261212)中尚未通过的程序仍单独记录。

复测可运行 `python3 tests/copy_query_file_protocol_e2e_test.py`。对照 PostgreSQL 18.6 时加 `--reference18`，参考进程须能访问测试创建的临时目录并允许创建测试角色。

实现参考了 [PostgreSQL 的查询导出和绝对路径要求](https://www.postgresql.org/docs/18/sql-copy.html)以及 [DuckDB 直接导出查询结果的示例](https://duckdb.org/docs/stable/guides/file_formats/csv_export)。[SQLite 命令行的 `.once`](https://www.sqlite.org/cli.html#writing_results_to_a_file) 在客户端保存下一条查询的输出。本库可以选择让客户端接收数据，或让服务器直接写文件。

<a id="stored-array-query-20261213"></a>

## 2026-12-13 · 从表里读取多维数组

**用普通 `SELECT` 读取 18 种数组共 2,304 行，逐行核对了二进制字段、类型编号和结果格式。** 测试按[数组复制用例](#copy-binary-arrays-20261213)生成数据，每类 128 行，在本库和 PostgreSQL 18.6 分别执行 `SELECT * FROM 表名 ORDER BY id`。空数组、整列为空和个别元素为空分别检查。

| 检查 | 结果 |
| --- | --- |
| [客户端协议](../tests/array_binary_result_protocol_e2e_test.py) | 参考端通过 114 项。本库通过 115 项，多一项强制重启后读取。覆盖同一数组重复返回、文本和二进制混合列、负下标、上下界、引号、换行和 1,024 个元素的数组。重启后未提交的修改已撤销。 |
| [直接调用编码器](../tests/array_binary_result_test.cpp) | 210 项全部通过。测试程序和协议实现另用 `-O1`、AddressSanitizer 和 UndefinedBehaviorSanitizer 编译后也通过 210 项。其他依赖沿用调试构建。 |
| [SQL 对照](../tests/compat/cases)和相关回归 | 512 组 SQL 与 44 个 C++ 程序全部通过。79 个 Python 程序中 71 个通过。对照 `0fd04880`，排除临时对象名称中的随机后缀后，八份失败断言与[上一轮](#copy-binary-arrays-20261213)一致。 |

旧版编码器直接处理 `{0x10,1_000,+2}` 时，整数只解析到第一个非十进制字符。新版按完整内容发送 16、1000 和 2，遇到 `12x` 会拒绝整行。**这个错误复现在直接调用编码器时。** 通过 SQL 显式转换时，两版本来就能正确处理这些写法，非法输入与 PostgreSQL 18.6 均返回 `22P02`。

复测可运行 `python3 tests/array_binary_result_protocol_e2e_test.py`，连接同机 PostgreSQL 18.6 时加 `--reference18`。[查看性能对照](performance-report-2026-10-30.md#stored-array-query-20261213)

<a id="copy-binary-arrays-20261213"></a>

## 2026-12-13 · 交换数组时能否保留下标和每个元素

**18 种数组各测试 128 行，共 2,304 行。按主键排序后，两库输出的二进制数据逐字节相同。** 另试了 `oid[]`，本库在建表时返回 `0A000`，未计入支持范围。

| 检查 | 结果 |
| --- | --- |
| [文件和协议](../tests/copy_binary_array_protocol_e2e_test.py) | PostgreSQL 18.6 通过 122 项，本库通过相同的 122 项和 6 项本库特有检查。覆盖普通和扩展协议、列顺序、查询导出、逐字节传输、空数组、六维数组和负下标。 |
| 数据保存 | 旧版 `8fa6fa3f` 拒绝导入整数数组，普通写入还会把只含一个制表符的元素变成空数组。新版保留首尾空白和换行，能更新 1,024 个整数的数组并按下标读取。时间、时间戳、时间间隔和数值的六种精度声明与参考端一致。 |
| 失败与恢复 | 元素类型、长度、维数或编码错误会撤销本次导入。两列数值数组解码后合计超限，前一行也会撤销。超过 64 KiB 的文本元素中，一个汉字跨越文件块边界。回滚更新、强制终止服务器并重启后，已提交行的字节保持一致，未提交行消失。 |
| [解码器](../tests/copy_binary_input_test.cpp) | GCC 13.3 下单独使用 `-O2` 和使用 `-O1` 加 AddressSanitizer、UndefinedBehaviorSanitizer 各通过 19,912 项检查。包括极端下标、虚报数组大小、分块和多列累计长度。 |

复查时运行 `python3 tests/copy_binary_array_protocol_e2e_test.py`。使用同机 PostgreSQL 18.6 时加 `--reference18`，两个进程都需能访问临时文件。额外往返对照用随机种子 186，按元素类型分别建表。对每个编号生成空值、空数组或一至三维数组，每维长度为 1 到 3，下标从 −3 到 3 之间选取。先用 PostgreSQL 读取文件并按编号导出，再由本库和 PostgreSQL 依次读取前一次的输出。每一步检查行数、编号总和及全部字节。

提交 `739dec9d` 通过 512 组 PostgreSQL 18.6 SQL 对照和 18 个相关 C++ 测试。79 个相关 Python 程序中 71 个通过，8 个失败。与 `8fa6fa3f` 比较，去掉临时对象名中的随机后缀后，这八份失败断言完全相同。六个来自[上次全量回归](#regression-20261212)，涉及数组拼接、数组构造、位串、枚举和 `name`。另两个是 `name_column_ddl_protocol_draft.py` 与 `planned_constant_cells_protocol_draft.py`，未计入上次全量回归。本轮没有重跑全部 2,106 个程序。

实现依据 [PostgreSQL 的数组下标规则](https://www.postgresql.org/docs/18/arrays.html)、[数组接收和发送代码](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/arrayfuncs.c)和[大字段存储说明](https://www.postgresql.org/docs/18/storage-toast.html)。也参考了 [DuckDB 如何单独保存列表位置和元素](https://www.duckdb.org/docs/preview/internals/vector)以及 [SQLite 如何遍历嵌套 JSON 元素](https://www.sqlite.org/json1.html#jeach)。本库先核对各维长度，再按顺序读取元素，避免对子数组反复解析。

[手册和示例](MANUAL.md#copy-binary-arrays) · [查询与导入性能](performance-report-2026-10-30.md#copy-binary-array-cost-20261213)

<a id="copy-binary-20261212"></a>

## 2026-12-12 · 和 PostgreSQL 交换二进制文件

**在 PostgreSQL 18.6 和本库之间往返传输 512 行数据，按主键对齐后，每行的字节都相同。** 直接复制整张表时有 300 行的位置变化。两边都用 `COPY (SELECT * FROM exchange_rows ORDER BY id) TO STDOUT (FORMAT binary)` 导出时，435,057 字节完全相同。

| 检查 | 结果 |
| --- | --- |
| [协议和文件](../tests/copy_binary_protocol_e2e_test.py) | 两库均通过 118 项共同检查。本库另有 7 项检查，共 125 项。旧版 `bdf9bd0a` 在首条空表导出返回 `0A000`。 |
| 格式 | 检查普通和扩展协议的整体格式、每列格式、空表消息、逐行字节和完成行数。逐字节发送文件头、扩展区、列数、长度和值。混合类型包含最小有符号整数、带零字节的 `bytea`、精确小数、微秒、时区偏移、UUID、JSONB 和日志位置。 |
| 失败与恢复 | 重复主键、未知关键标志、字段数不符、截断数据、非法编码、结束标记后仍有数据或客户端取消时，未留下本批数据。保存点以前的记录仍能提交。本库强制重启后保留已提交的文件导入，未提交的客户端导入消失。不支持的列在传输前报错，已有输出文件保持原样。 |
| [分块读取](../tests/copy_binary_input_test.cpp) | 遍历两处切分位置，包括空块和跨块的变长字段。检查超大扩展区和字段长度，单独开启 `-O2` 及开启 AddressSanitizer 和 UndefinedBehaviorSanitizer 分别通过 19,902 项检查。 |

交换测试用随机种子 186 生成连续编号、随机大整数和小整数、变长字节串、UUID、含制表符与换行的中文文本、双精度数及布尔值。编号以外的列各以四分之一概率置空。先在 PostgreSQL 中导入并导出，再用本库读取该文件并导出，最后由 PostgreSQL 读回。核对总行数、编号和、按主键排列的全部原始字段及有序查询的输出。

复查普通用例时运行 `python3 tests/copy_binary_protocol_e2e_test.py`。连接同机的 PostgreSQL 18.6 时加 `--reference18`，参考进程须能读取测试临时目录。CMake 构建还通过了 24 个相关 Python 程序（含二进制用例）和 [512 组 SQL 对照](../tests/compat/cases)。本轮未重跑[全部测试](#regression-20261212)，原有 30 个失败程序仍单独记录。

格式依据 [PostgreSQL 二进制 COPY](https://www.postgresql.org/docs/18/sql-copy.html) 和[协议消息定义](https://www.postgresql.org/docs/18/protocol-message-formats.html)。也查阅了 [DuckDB 对 PostgreSQL 二进制数据的读取](https://github.com/duckdb/duckdb-postgres/blob/main/src/postgres_binary_reader.cpp)和 [SQLite 记录格式](https://www.sqlite.org/fileformat.html#record_format)。这里按目标列声明解码。文件中只有每个字段的长度和值，没有可用于推断目标类型的列定义。

[支持的类型和限制](MANUAL.md#copy-binary) · [传输量与耗时](performance-report-2026-10-30.md#copy-binary-cost-20261212)

<a id="copy-text-input-20261212"></a>

## 2026-12-12 · 文本导入能否跨消息读取一条记录

**相同的 96 次文本导入在本库和 PostgreSQL 18.6 上均通过。** 本库另在事务内导入后强制关闭并重启，已提交的记录仍可查到，未提交的记录没有出现。版本 `84e083c6` 在首条带 `HEADER MATCH` 的文本导入上返回 `0A000`。

| 检查 | 实际结果 |
| --- | --- |
| [文件和客户端](../tests/copy_text_protocol_e2e_test.py) | 普通和扩展协议每条数据消息只发一个字节，文件另测 64 KiB 边界。核对列名和顺序、默认值、空值、跳过坏行、转义换行及 `\.`。格式错误和编码错误都撤销本批，回滚到保存点后仍能提交此前的写入。 |
| [分块读取](../tests/copy_text_input_test.cpp) | 在含有表头、中文、转义、空行和结束标记的输入中遍历两处切分位置，允许空块。普通记录达到 16 MiB 时可以读入，多一个字节则报 `54000`。独立的 `-O2` 和 AddressSanitizer 加 UndefinedBehaviorSanitizer 两次构建均通过 10,666 项检查。 |
| 随机对照 | 随机种子 1846，180 组输入覆盖 3 种换行、4 种分隔符、多种反斜杠转义和 1 至 53 字节的消息。110 组成功，53 组返回 `22021`，17 组返回 `22P04`。两库命令标签、错误码和按编号排序后的内容摘要均一致。 |

本次 CMake 构建通过 23 个相关 Python 程序，包括原有的 CSV、文件导入、锁释放、触发器、索引和恢复测试。与 PostgreSQL 18.6 比较的 [512 组 SQL](../tests/compat/cases) 全部一致。没有重新运行[上次全量测试](#regression-20261212)，此前 30 个失败程序保持原记录。

运行 `python3 tests/copy_text_protocol_e2e_test.py` 可检查本库。在能读取相同临时目录的 PostgreSQL 18.6 上配置参考连接后加 `--reference18`。完整测试入口已包含两个新程序。

格式以 [PostgreSQL 文本 COPY](https://www.postgresql.org/docs/18/sql-copy.html) 和[读入实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/commands/copyfromparse.c)为依据。另参考了 [SQLite 导入时跳过首行的选项](https://www.sqlite.org/cli.html#importing_files_as_csv_or_other_formats)和 [DuckDB 扫描跨块记录的实现](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/csv_scanner/scanner/string_value_scanner.cpp)。本库的 `HEADER` 只跳过首行，`HEADER MATCH` 还会按字段转义规则解码后逐列比较。

[使用示例](MANUAL.md#copy-text-input) · [性能对照](performance-report-2026-10-30.md#copy-text-cost-20261212)

<a id="copy-csv-files-20261212"></a>

## 2026-12-12 · 服务器文件中的列名、空值和换行

**普通表可以通过服务器文件导入和导出 CSV。** 旧版 `6de57e1e` 在第一条带 `HEADER MATCH` 的文件导入上报 `0A000`。新版通过 [文件复制测试](../tests/copy_file_batch_protocol_e2e_test.py)，其中适用于两库的检查也在 PostgreSQL 18.6 上通过。使用可访问同一临时目录的本地参考实例运行该程序并加 `--reference18` 即可复查。

| 检查 | 结果 |
| --- | --- |
| 字段和列顺序 | 交换列的位置再导出，逐字节核对列名、内嵌换行、双引号、逗号、空字符串和 SQL 空值。文件名含大写字母和单引号。 |
| 分块读取 | 分别让连续两个引号、中文字符和回车换行跨过 64 KiB 边界，读回内容完整。最后一行可没有换行符。 |
| 出错后继续使用 | 列名不符、引号没闭合、非法 UTF-8 或跳过的坏行超限时，表中没有残留本批写入。重复列名、冲突选项和未选中的强制引用列不会截断已有输出文件。 |
| 本库单独验证 | 已提交的 CSV 行在强制重启后仍可查到，未提交的行没有出现。旧格式区分 `NULL`、`"NULL"` 和带换行的文本。 |

CMake 构建通过 22 个相关程序，包括文件和客户端复制、事务、触发器、索引及崩溃恢复。与 PostgreSQL 18.6 的 [512 组 SQL 对照](../tests/compat/cases)全部通过。[此前全量回归](#regression-20261212)的 30 个失败程序仍单独记录。本轮未重新运行全部 2,106 个程序。

格式规则参考 [PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html)。也查看了 [SQLite 的 CSV 导入](https://www.sqlite.org/cli.html#importing_files_as_csv_or_other_formats)和 [DuckDB 分块读取 CSV 的实现](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/csv_scanner/scanner/string_value_scanner.cpp)。本库复用客户端已有的 CSV 解析器，读完一块数据时保留尚未结束的字段。

[使用示例](MANUAL.md#copy-csv-files) · [耗时与复测方法](performance-report-2026-10-30.md#copy-csv-files-cost-20261212)

<a id="copy-batch-20261212"></a>

## 2026-12-12 · 批量导入失败后能否恢复

**一批 320 行的记录可以跨多条网络消息导入。最后一条消息包含重复主键时，前面写入的记录也会撤销。** 这一轮 CMake 构建通过 22 个相关测试程序和 [512 组 SQL 对照](../tests/compat/cases)。此前全量测试中的其他失败项仍按[原报告](#regression-20261212)保留。本轮还新增了一个文件复制测试程序。

| 测试 | 实际验证 |
| --- | --- |
| [客户端导入](../tests/copy_integer_input_protocol_e2e_test.py) | 普通、扩展协议下核对返回行数、错误码和事务状态。每 173 字节拆一条消息。重复已有主键、同批主键冲突和表检查失败都会撤销本批。忽略转换错误时仍检查约束。 |
| [服务器文件](../tests/copy_file_batch_protocol_e2e_test.py) | 导入空文件返回 `COPY 0`，导出 320 行返回 `COPY 320`。触发器跳过两行中的一行时返回 `COPY 1`。目录输入返回 `42809`。非法地区名返回 `22023`，随后可以直接查询。 |
| [保存点和锁](../tests/copy_error_lock_release_protocol_e2e_test.py) | 另一连接验证失败后的锁释放。保存点前的写入可保留。文件触发器异常、[只读事务](../tests/transaction_isolation_protocol_e2e_test.py)、整数输入失败和字段数量错误都有覆盖。 |
| 重启与索引 | 已提交一批数据后，在事务内再导入并强制结束测试进程。重启后核对全部已提交数据、主键和辅助索引查找，确认未提交记录没有出现。 |

以上两个导入测试均另在本机 PostgreSQL 18.6 上运行通过。参考端用事务回滚核对可见性，强制重启只在本库执行。原版 `1ad88d5d` 通过客户端导入用例，但服务器文件复制只返回 `COPY`，还会把目录当空文件，遇到非法时区后下一条查询会报 `25P02`。新版另在 Linux 上用 `/dev/full` 模拟写入失败，收到 `58030` 后连接仍可查询。服务器文件默认导出的列名行是本库既有行为，与 PostgreSQL 不同。

[导入耗时和复测步骤](performance-report-2026-10-30.md#copy-batch-cost-20261212) · [使用说明](MANUAL.md#copy-batch)

<a id="timetz-zones-20261212"></a>

## 2026-12-12 · 带时区的时间能否正确写入和查回

**同一个纽约时间，冬天和夏天的偏移相差一小时。** 用日期和地区名查询，结果与直接写出数字偏移一致。切换连接时区、回滚、重启、重建或删除索引后，已存值仍保留原偏移。[使用示例](MANUAL.md#timetz-zones) · [查询耗时](performance-report-2026-10-30.md#timetz-zones-cost-20261212)

- [时间编码](../tests/temporal_storage_codec_test.cpp)在普通构建、单独开启 `-O2` 优化、开启 AddressSanitizer 和 UndefinedBehaviorSanitizer 的三次运行中各通过 116,123 项检查。其中 115,199 项逐秒检查全部可存偏移的读写。优化及内存检查仅覆盖该单元测试。
- [精度与参数](../tests/timetz_precision_protocol_e2e_test.py) 146 项、[存储](../tests/timetz_storage_protocol_e2e_test.py) 60 项、[索引](../tests/timetz_index_protocol_e2e_test.py) 48 项、排序翻页 81 项、表达式投影 96 项、区间查询 56 项均通过。地区时间覆盖夏令时开始时跳过的时刻和结束时重复的时刻。重启和执行计划检查只针对本库。
- 以 1266 为随机种子，在 12 个时区各取 25 组日期和时间，小数位数轮换取 0 到 6。分别指定地区名和省略地区名，300 组结果与 PostgreSQL 18.6 一致。另用启用预备事务的 PostgreSQL 18.6 复测 [512 组 SQL](../tests/compat/cases)，全部通过。
- [二进制结果](../tests/timetz_binary_result_protocol_e2e_test.py)共 2,563 项。与 `bd74f646` 相比，失败从 34 项降到 12 项。其中专门检查 `TIMETZ` 的 201 项均通过。剩余 12 项来自复用的数组用例，数组形状或位数不匹配时，本库先发送列信息再报错。两个时间转换测试也在这 12 项上失败。以上 7 个 `timetz` 测试程序在 PostgreSQL 18.6 上均通过。

本次针对时间相关的 19 个协议程序复测，16 个通过，3 个仍失败。[上次全量测试](#regression-20261212)的统计单独保留。偏移上限、跨午夜事务和时区规则的限制见[兼容性说明](compatibility-contract.md)。

实现参考了 [PostgreSQL 的时间输入规则](https://www.postgresql.org/docs/18/datatype-datetime.html)。[SQLite 日期函数](https://sqlite.org/lang_datefunc.html)会将带偏移的输入换算为 UTC，[DuckDB 的时区处理](https://duckdb.org/docs/stable/sql/functions/timestamptz.html)使用 ICU 获取地区规则。本库用 ICU 确定指定日期的偏移，保存本地时间和偏移，查询时仍能读回原来的写法所表示的时间。

<a id="regression-20261212"></a>

## 2026-12-12 · 全量回归与修复后复测

从 `24c669e3` 开始，按[项目测试入口](../scripts/build_tests.sh)的清单运行。**2,106 个测试程序中，最近一次运行有 2,076 个通过，30 个仍失败。** 一个测试程序可能检查数千条语句，失败数不等于独立缺陷数。首次运行还遇到测试自身等待、超时配置和旧测试数据问题，因此也不能把减少的 68 项都算成数据库修复。

| 类别 | 总数 | 首轮失败 | 复测后通过 | 复测后失败 |
| --- | ---: | ---: | ---: | ---: |
| C++ 独立测试 | 1,218 | 47 | 1,215 | 3 |
| 实际命令行前端测试 | 4 | 1 | 4 | 0 |
| Python 测试（含客户端协议） | 884 | 50 | 857 | 27 |

另用 PostgreSQL 18.6 对照 [512 组 SQL](../tests/compat/cases)，全部通过。对照检查返回值、空值、列名和错误码。下列独立测试还核对原始协议消息、报错阶段、数据类型和列来源，因此仍能发现差异。

### 这次修复了什么

- [数组写入](../tests/bit_protocol_e2e_test.py)按声明检查字符和位串的长度，覆盖插入、更新以及崩溃重启后的读回。已有数据不会自动改写，之前写入时丢失的内容也无法据此还原。
- [联表查询](../tests/join_quoted_projection_protocol_e2e_test.py)可以将左右两侧的列放在同一数组中。外连接保留空值，查询没有返回行时也能向客户端说明数组类型。
- 多行 [VALUES](../tests/values_protocol_e2e_test.py) 中的纯字面量类型冲突会在创建预备语句时报告。失败后可复用原语句名。[窗口函数](../tests/order_by_duplicate_alias_protocol_e2e_test.py)在重复别名下保留需要分别求值的序列调用。
- 修复了退出时访问已释放排序规则名称的崩溃。重建索引时，两个定义占用同一个文件会报告冲突。[并发测试](../tests/reindex_access_methods_test.cpp)修正了测试线程相互等待的问题，确认写事务期间锁冲突不会替换文件，提交或回滚后可以重建。17 个场景中的 16,434 次检查通过。删除索引定义后的恢复仍有已知缺口。
- [带时区的时间](../tests/timetz_storage_protocol_e2e_test.py)可以使用 UTC、GMT 等零偏移名称。直接查询时间或时间戳时，如果声明的精度超过 6，客户端会收到警告。
- [整数等值查询](performance-report-2026-10-30.md#integer-equality-20261212)可以使用完整的单列索引。实际测量中，普通查询的响应时间没有稳定下降。

<details>
<summary>仍失败的 30 个测试程序</summary>

C++ 测试位于 `tests/`，文件名以 `_test.cpp` 结尾。失败的是 `factorial_signature`、`interval_extract_semantics`、`returning_declaration_api`，涉及[大阶乘精度](issue-review-r302-factorial-declaration.md)、时间间隔字段提取，以及[带引号的同名函数](issue-review-r243-temporal-part-input.md)的参数绑定。

以下 Python 测试位于同一目录，文件名以 `_protocol_e2e_test.py` 结尾。按主要现象归类，同一个程序可能还包含其他差异。

| 现象 | 测试文件名前缀 |
| --- | --- |
| 大数、时间间隔运算和错误码 | `factorial_signature`、`interval_extract_semantics`、`interval_division`、`interval_cast_context` |
| 数组形状、类型转换、列描述或报错顺序 | `array_concat_implicit_typmod`、`array_constructor_typmod`、`bit_array_cast`、`bit_common_type`、`cast_declaration_modifier`、`character_array_constructor`、`values_bit_result`、`values_character_result`、`values_declaration`、`temporal_cast_descriptor`、`temporal_value_cast`、`timetz_binary_result` |
| 列的来源信息、子查询和预备语句执行阶段 | `float8_output`、`nested_window_projection`、`derived_with_dispatch`、`cte_window_owner`、`quantified_query_demand`、`bind_portal_lifecycle` |
| 枚举数组、name 列、临时视图与序列重名 | `enum_array_catalog`、`name_binary_result`、`sequence_duplicate_sqlstate` |
| 创建测试环境时授予查询权限失败 | `set_operation_structured`、`simple_query_runtime_result` |

### 复测这 30 个程序的结果

使用 `e230a686` 的 CMake 构建，重新编译并链接 3 个 C++ 测试，另运行 27 个 Python 程序。**30 个程序仍全部失败。** Python 程序均触发断言。下表列出复查到的部分现象，行与行之间有重复用例。

| 测试范围 | 复查发现 |
| --- | --- |
| 数组与声明 | 10 个程序都在编号 55、56、127、128、199、200 的请求上失败。客户端先收到结果列信息，随后才收到数组维度错误。其中 7 个还复用另外 6 条位串相关检查。这 10 个程序的失败仅涉及消息顺序和列描述。 |
| 数组构造 | 630 项中 21 项失败。与首次保留的记录相比，编号 555、575 的联表查询已能返回两列数组的描述。其他请求仍有来源表编号、类型修饰信息和报错顺序差异。 |
| 时间间隔除法 | 106 项中 10 项失败。除以零和溢出等错误码与参考端一致，报错前多收到列描述。 |
| 浮点输出和嵌套窗口 | 分别有 108/489 和 18/325 项失败。这批差异都出现在列描述。 |
| 原生 C++ | 阶乘 114 项中 4 项失败，输入分别为 450、451、1661、1662。时间间隔提取 996 项中 38 项失败。返回列声明 46 项中 1 项失败。 |
| 集合运算和简单查询 | 两个程序在准备环境时遇到表级与列级授权重叠，返回 `0A000`。该步骤之后的断言没有执行。 |

没有删除这些断言，也没有把尚未通过的测试计为通过。[此前暂停的工作](deferred-scope.md)仍保留原状，其中临时视图的改动已经撤回。

</details>

<details>
<summary>测试环境与复查方法</summary>

本次用 GCC 13、C++17、`-O0`，启用 zlib 和 ICU，未验证 OpenSSL 加密连接或优化构建。复用本地 CMake 构建并重新编译受影响的源文件，每个程序使用独立临时目录。先跑完整清单，再跑第二轮 C++ 和 Python 测试，随后复查失败项、相关功能和四个前端程序。表格按每个程序最近一次结果汇总，并非在一个最终提交上从头跑完所有项目。

完整测试入口为 `bash scripts/build_tests.sh`。本次并行运行时普通协议连接超时设为 120 秒，要求 15 秒的三个测试保持 15 秒。使用 `bash scripts/build.sh` 编译后，单独复查可用 `DBMS_MAIN="$PWD/dbms_main" python3 tests/values_protocol_e2e_test.py`。对照 PostgreSQL 需配置[参考连接](../tests/compat/pg_diff_runner.py)，运行 `PGDIFF_HEADERS=1 python3 tests/compat/pg_diff_runner.py`。本次分 8 组运行，每组使用独立数据库。

</details>

<a id="signed-secondary-range-20261212"></a>

## 2026-12-12 · 跳过空缺编号，保留同一批的全部订单

[订单查询测试](../tests/secondary_key_select_protocol_e2e_test.py)在本库和 PostgreSQL 18.6 上均通过普通、扩展两种协议。另在 512 行、两列各有索引且含空值的表上，用固定种子 173 生成 180 条查询。两种协议的结果、列名、类型和命令标签均与 PostgreSQL 一致。

- 从 1045 开始找，查一次索引就能找到 1300。正反两个方向都能跨过 1000 与 1300 之间的空缺。还覆盖没有结果的区间、多个区间、64 位整数两端、分组及计数。
- 在空表上给 `smallint` 列建倒序索引。向同一批写入 250 笔，删除其中 100 笔并重建索引。保留并列结果时返回全部 150 笔。崩溃重启后，按件数取前三笔仍得到 250、249 和 248。
- [底层索引测试](../tests/bptree_topology_corruption_test.cpp)将同一编号的 350 条记录写入多个索引页，删除中间 100 条，重新打开文件后正序和倒序都能读回剩余的 250 条。限制为 249 条或只允许访问一页时，不会返回不完整的结果。
- [损坏测试](../tests/index_corruption_protocol_e2e_test.py)分别改动新索引根页和叶页中的一个字节。根页校验失败时，可选索引无法打开，读表返回正确结果。打开索引后访问到受损的叶页时，四条查询均报告 `XX001`。
- 另用 `309e3727` 建库写入 512 行并建索引。换用新版重启，增删改后再次重启，旧索引仍是原格式。重建后按数值查询只取 7 行，重启和回滚后结果正确。两种协议各做了三次离线校验，均通过。

[用法](MANUAL.md#batch-gaps) · [性能对照](performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

<a id="ordered-secondary-page-20261212"></a>

## 2026-12-12 · 翻页时读完最后一个批次再停止

[订单查询测试](../tests/secondary_key_select_protocol_e2e_test.py)分别在本库和 PostgreSQL 18.6 上通过普通和扩展协议。核对返回值、列名、类型、行数和错误码。本库另用表统计计数与 `EXPLAIN ANALYZE` 核对实际读取的行数、查找的编号数及翻页需要的匹配行数。

- 三批倒序取前三笔，只读取第一批的 8 行。另测重复编号、空值、负数、倒序跨越 9 和 10、列别名、按输出位置排序、跳过整批和末位并列。以批次为第二排序条件时仍需检查其他批次。后续排序表达式除零会正确报错。
- 编号 1000 和 1300 相隔 300。要求返回两笔时，前 256 个编号中只找到一笔，正序和倒序均重新读表并返回两笔。从 1045 开始找，恰好在第 256 次查找命中 1300。另测 64 位有符号整数的最小值和最大值。翻页需要 512 行时可提前停止查找，513 行时保留完整读取。
- 在三批中筛选每笔至少 7 件的订单，跳过两笔再取两笔。并发将一笔订单移出第二批时，原事务仍看到原来两批的结果。提交后要再查第三批，读取量从 16 行变为 23 行。另测回滚、部分索引、64 KiB 工作内存、可串行化事务以及崩溃重启后的已提交和未提交改号。

[损坏索引测试](../tests/index_corruption_protocol_e2e_test.py)确认倒序取首行时只查找一个编号，索引损坏后返回错误码 `XX001`。另外在含空值的 512 行表上组合出 180 条查询，覆盖不同排序方向、区间、并列结果和空值顺序。两种协议下的行值、列名、类型及命令标签均与 PostgreSQL 18.6 一致。[使用示例](MANUAL.md#batch-ordered-page) · [性能对照](performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

<a id="select-secondary-keys-20261212"></a>

## 2026-12-12 · 按批次查明细，核对排序和翻页

在 258 行的表里，按两个批次查订单，条件中重复写了一个批次并带有 `NULL`。原版 `952d4fd5` 读取 258 行，新版只取 16 行，再按件数排除 4 行，排序后跳过第一行并返回 4 行。两个批次都不存在时，读取行数从 258 降到 0。普通查询的实际读行计数和 `EXPLAIN ANALYZE` 分别核对。

- [订单查询](../tests/secondary_key_select_protocol_e2e_test.py)在本库和 PostgreSQL 18.6 上分别使用普通和扩展协议，核对结果、列名、类型、命令标签及出错时的错误码。覆盖负数、交叠条件、并列末名、去重、隐藏排序列、除零和不存在的列。扩展协议还复用同一条预备语句，替换二进制参数、重复值和空值。
- 删除索引、创建只覆盖部分行的索引、重建完整索引后，重复原查询。另测 64 KiB 工作内存、可串行化事务、并发提交和本事务回滚。崩溃重启后只保留已提交的改号。临时移走长备注文件后仍能查询批次和件数，恢复文件后核对备注长度。
- [多层视图](../tests/indexed_view_reads_protocol_e2e_test.py)中，改名后的编号仍可以通过底表主键查找。若内层视图先限制行数，外层筛选不能改变内层已经选出的行。
- [索引损坏](../tests/index_corruption_protocol_e2e_test.py)分别验证一页的小表和多页的表。读取损坏的索引时，查明细、计数和分组都报告 `XX001`。直接读表时仍能正确返回匹配行和空结果。

另用含空值的两列整数和两个索引，在 512 行上组合出 144 条带排序、分页的查询。本库两种协议下的行值、列名、类型和命令标签均与 PostgreSQL 18.6 一致。这组抽查不覆盖全部 SQL 组合。[使用示例](MANUAL.md#batch-orders-page) · [五组查询耗时](performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

<a id="aggregate-secondary-keys-20261212"></a>

## 2026-12-12 · 按一列筛选，再计算总数或按其他列分组

本库与 PostgreSQL 18.6 在普通和扩展协议下核对返回值、字段名、类型、命令标签和除零错误。扩展协议还核对了三个计数与合计字段的二进制结果。指定两个批次时，重复编号只查一次，原表中的每一笔订单都要计入。没有匹配行时返回一行，计数为 0，合计为 `NULL`。

- 两项统计的条件都限制了批次时，先合并所需编号，再分别检查每项条件。覆盖条件重叠、另有 `WHERE` 限制、一项需要所有行和一项需要空编号的情况。过滤掉除数为零的行时可以求和，保留该行时报 `22012`。
- 按数量分组和计算总计都以筛选后的订单为准。普通整数索引与部分索引分开检查。执行 `ANALYZE` 后，数量为 2 的订单有 32 行，两个指定批次共 15 行。执行计划确认选择批次列，读取 15 行，最终匹配 2 行。
- 数据页覆盖过广、工作内存不足和旧快照会使用表扫描。核对本事务改号、并发提交前后的合计，以及崩溃后已提交的改号和未提交的回滚。重启时暂时移走备注文件，仍可通过空值标记计算非空备注条数。

另在 512 行含空值的表上，用固定种子 170 从 17 种条件中选取公共条件及两项统计的独立条件，组合出 144 条计数、合计和最小值查询。两个协议的结果、字段和命令标签均与 PostgreSQL 18.6 一致。该补充抽查在本地运行。

[协议和恢复用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [列统计回归](../tests/analyzed_planner_statistics_protocol_e2e_test.py) · [耗时和 SQL](performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

<a id="grouped-secondary-keys-20261212"></a>

## 2026-12-12 · 用普通索引查找待汇总的批次

普通和扩展协议与 PostgreSQL 18.6 对照，覆盖重复的列表值、批次里重复的记录、短范围、`WHERE` 与 `HAVING` 的编号条件相交、真实空值、找不到编号、`bigint` 两端和二进制参数。排序和截取在判断合计后进行。所有小计共用同一编号才可以用该编号定位，部分索引仍沿用普通查询路径。

核对数据页覆盖太广、工作内存低、可串行化事务和较旧的可重复读快照都会回到表扫描。本事务改号后能立即读到变化，可重复读事务继续看到并发更新前的编号。崩溃重启验证已提交的改号和未提交的回滚，暂时移走不用读取的长备注文件后仍可用索引计算合计。

复用同一索引读取逻辑的 `MERGE` 也通过了普通合并、重复编号、并发更新和继承表回归。[合并用例](../tests/merge_protocol_e2e_test.py)

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

<a id="grouped-heap-filter-20261212"></a>

## 2026-12-12 · 扫描时筛选整数分组编号

普通和扩展协议与 PostgreSQL 18.6 对照，覆盖重复编号、空值、`smallint` 负数和 `bigint` 两端的值。扩展协议重新绑定同一语句的二进制整数和空值。分组小计共用编号时可提前筛选，省略编号的小计仍在分组后判断。`WHERE` 含未证明可提前执行的算式时保留常规路径。

旧快照保留并发修改前的编号，提交后查询看到新值。`pg_stat_tables` 确认扫描仍计入全部 8 行，执行计划单独记录提前排除的行数。崩溃后核对已提交和未提交的更新。在隔离测试库暂时移走长文本文件，筛掉相关批次的查询仍能返回。查询实际要求读取长文本时会报告错误，恢复文件后返回正确长度。

通用简单协议结果测试在本次版本和 `e8308c21` 上均返回同一个授权错误。先向角色授予列级 `SELECT`，再授予表级 `SELECT`，当前会返回 `0A000`。[授权用例](../tests/simple_query_runtime_result_protocol_e2e_test.py)

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

<a id="grouped-index-range-20261212"></a>

## 2026-12-12 · 按编号范围读取后再汇总

普通和扩展协议与 PostgreSQL 18.6 对照，覆盖两个不相邻的编号范围、把 `WHERE` 上界与 `HAVING` 合并、按合计排序、不指定排序，以及按编号取第一条达标的结果。适用的普通单表分组支持 `FETCH FIRST ... WITH TIES`，测试包括跳过一组、取零组和保留合计相同的多个组。扩展协议复用同一个语句，依次绑定不同的二进制下界和空值。

执行计划核对两个范围合计只读取 7 行。条件涵盖大部分数据页、工作内存不足以容纳所需长文本、处于可串行化事务或持有较旧的可重复读快照时，回到表扫描。并发修改前后分别核对旧快照和新事务可见的合计。崩溃重启后，已提交修改仍可见，未提交修改被撤销，查询重新使用索引范围。

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

<a id="grouped-integer-having-20261212"></a>

## 2026-12-12 · 提前应用整数分组条件

普通和扩展协议与 PostgreSQL 18.6 对照，覆盖不连续范围、倒序、偏移量、矛盾条件、超出整数列范围以及实际为空的编号。用扩展协议重新绑定二进制范围起点和空参数。执行计划确认同时使用 `WHERE` 和 `HAVING` 时，索引可以只读取跳过和返回所需的行。

非唯一分组仍需汇总同组的所有行。对能确定的编号条件先排除无关行，再计算原有汇总。测试也涵盖包含汇总条件的表达式、拒绝行上的除零，以及分组小计中仍保留编号和缺少编号的两种语义。较旧的快照和可串行化事务验证回退后仍能正确筛选。

在 ext4 和 tmpfs 上强制终止再启动，确认未提交的更新已撤销。在测试目录暂时移走用不到的长说明文件，按范围取前几组仍返回正确的编号和名称。

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

<a id="grouped-boolean-having-20261212"></a>

## 2026-12-12 · 分组后的布尔条件

复测原有的 49 条检查，修复此前失败的全部 9 条。PostgreSQL 18.6 通过 60 条普通协议检查，本库在 ext4 和 tmpfs 上各通过 62 条，额外核对检查点及重启后查询。强制终止前改动了布尔值，重启后分组确认未提交的改动已撤销。扩展协议另核对 Parse 阶段拒绝整数条件、推断未指定类型的布尔参数，以及绑定真、假和空值后的分组与列类型。

执行计划确认单个普通分组使用的布尔键可以先过滤输入。除法用例确保被布尔条件排除的行不会参与汇总。序列用例确认函数仍按符合条件的组执行。小计测试分别核对实际空值组和小计生成的空值。计数对照也核对了阈值由显式转换产生的查询。

[布尔语境用例](../tests/having_boolean_context_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

<a id="grouped-arithmetic-20261212"></a>

## 2026-12-12 · 分组后用整数算式筛选

旧版在比较 `(id % 3) + 1 = 1` 时，会在读取表的类型之前把算式里的编号列当作文本，返回 `42883`。新版选择查询执行路径时会等待查询绑定提供真实类型。对照用例检查整数编号、非唯一分组、整数汇总结果和小计，以及实际的类型错误、除零和整数溢出。

扩展协议重复绑定不同的二进制除数并核对行和列类型。用带有嵌套算式的时间比较复核时区相关分组路径。在 ext4 和 tmpfs 上从强制终止恢复后，再用整数算式筛选分组并核对长文本的按需读取。

当时在两版程序中分别复测了 49 条 `HAVING` 布尔语境用例，两版都有相同的 9 条失败。其中包括只写一个布尔列作条件和用非布尔常量作条件。下一轮复测和修复结果见[分组后的布尔条件](#grouped-boolean-having-20261212)。

[分组协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [时间比较用例](../tests/mixed_timestamp_comparison_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-arithmetic-cost-20261212)

<a id="grouped-primary-page-20261212"></a>

## 2026-12-12 · 按主键排序的分组可以提前停止读取

普通和扩展协议与 PostgreSQL 18.6 对照。用乱序写入的 96 行数据验证正序和倒序、偏移量、整数范围、空结果、范围不足和按空值筛选。另验证带 `FILTER` 的汇总及二进制参数重新绑定，覆盖不同的范围起点和空值。没有索引安全证明时继续使用原来的逐行读取和排序。

执行计划分别验证读取 8 行跳过前 3 组和返回 5 组，以及读取 4 行返回 4 组。带 `HAVING` 的用例必须过滤分组之后才知道要取哪几组。可串行化事务和旧快照用例验证了完整扫描的回退。另一连接更新商品名并提交后，旧快照仍返回旧名称，随后开启的新查询读到新值。

在 ext4 和 tmpfs 的重启及外置文本文件用例中，提前停止的查询也只读取实际需要的列。查询实际依赖长文本文件时，沿用已有错误行为。

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

<a id="grouped-primary-key-20261212"></a>

## 2026-12-12 · 按主键分组

用普通和扩展协议连接本库及 PostgreSQL 18.6，检查 `HAVING`、引用同一分组的标量子查询、复合主键、临时表和列别名。左联接找不到右表行时，输出保留空值。小计省略的分组列返回 `NULL`，缺少必要主键列的查询返回 `42803`。

本库用执行计划确认适用的普通分组移除了多余分组列。继承表可以在父表和子表使用同一个编号，此时保留已声明的分组列。即使一列可以从执行计划中移除，用户仍须有权限读取 SQL 中显式引用的这一列。在 `work_mem='64kB'` 时检查了分组确实使用临时文件，读取该文件后仍能返回正确的标签。

本库在 ext4 上用普通协议、在 tmpfs 上用扩展协议执行强制终止及恢复。恢复后未提交的名称修改已撤销。在测试目录离线移走外置文本文件，查询仍可以返回编号和短标签。查询实际需要长文本时会报错。还原文件后重新读到 20,000 和 20,400 字节。原有的分组键、联接与派生表分组、分批分组、列计数和表抽样用例也通过。

[协议用例](../tests/grouped_primary_key_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

<a id="sampled-filter-20261212"></a>

## 2026-12-12 · 抽样后筛选和按需读取列

普通和扩展协议均与 PostgreSQL 18.6 对照。两种抽样方式在同一张 512 行表上分别验证筛选后的 `COUNT`、`SUM`、空值、结果类型和先排序再限制行数。用逐行抽样结果作为同一数据库后续筛选和汇总的对照。执行计划确认整数条件计数使用实际的抽样扫描直接计数。

在 ext4 和 tmpfs 上检查故障恢复和外置文本读取。重启前暂时移走测试表的长文本文件，确认仅取编号和短标签、用整数条件计数以及用空值标记计算 `COUNT(payload)` 都能返回正确结果。查询真的读取长文本，或用它做筛选时返回错误。还原文件后重新读到 21,000 字节的原始文本。旧版 `cbea2eaa` 在该场景的整数条件计数会报告长文本读取失败。

已有计数和分组回归通过。存储读取测试通过 106 项选择性读取和 27 项变长行解析检查。`cbea2eaa` 和新版在 ext4 上用普通、扩展协议各做两次换版故障恢复，两个方向共四次。重启后检查固定种子的筛选结果、已提交写入、撤销未提交写入、长文本长度及离线校验。本库测试程序 SHA-256 为 `9abe39219494be9ec4ff8abb49b562415cdab792575d9bab63a51e0f694a3a3f`。

[协议用例](../tests/table_sample_protocol_e2e_test.py) · [耗时和复现 SQL](performance-report-2026-10-30.md#sampled-filter-cost-20261212)

<a id="table-sample-20261212"></a>

## 2026-12-12 · 表抽样

协议用例以 512 行测试两个抽样方式。比例为 0 时无结果，比例为 100 时返回全部可见行，包含空值的数据保持原类型。部分抽样用固定种子重复执行，逐行核对顺序、唯一性和 `WHERE` 筛选结果。还覆盖继承、`ONLY`、物化视图、联接、分组、集合查询、普通 `INSERT … SELECT`、列权限、行级安全和事务快照。

参数测试核对比例和种子的类型编号 700（`real`）和 701（`double precision`），使用二进制参数和二进制行数输出。语法及错误对照覆盖未知方法、错误参数数量、超范围、空值、无效类型和顺序。`EXPLAIN` 可以查看抽样计划。执行 `LIMIT 0` 时不会读取抽样来源。

本库协议用例涵盖空分区父表。底层分区回归通过原生接口配置并写入三个分区，再检查抽样比例 0 时读取零页，比例 100 时读取全部可见行。当前 SQL 接口仍有限制，参见[分区表说明](MANUAL.md#15-分区表)。

本库和 PostgreSQL 18.6 的普通与扩展协议用例均通过。本库用普通协议在 ext4、扩展协议在 tmpfs 上分别杀死实例并重启，复核固定种子的两种抽样结果逐行一致。分区回归和 `TABLE`、行数参数、已有计数与分组回归也通过。本库测试程序 SHA-256 为 `f70daa7c1ec2ab808cb9fbfa74a8010e0351c536d0a5d2eaabd810e362ae4ef5`。

[协议用例](../tests/table_sample_protocol_e2e_test.py) · [分区回归](../tests/partition_test.cpp) · [耗时和读取页数](performance-report-2026-10-30.md#table-sample-cost-20261212)

<a id="bound-row-projection-20261212"></a>

## 2026-12-12 · 扫描选定列和文本目录校验

单元测试核对同一列布局连续读取不同长度和空值位图的行，包含固定列与变长列交错、未读取列目录损坏、空值、空串、已取回文本中的存储标记字样。读不到需要的外置值时，调用者仍收到失败，输出中不会出现半行。

目录解码单元测试通过 27 项。选择性读取通过 106 项，覆盖读取不到的外置列、虚拟列和实际行号。排序后的列读取通过 1,156 项，生成列和排序临时数据通过 11 组。普通列查询、文本排序、继承分组、继承表类型转换、含外置文本的更新和普通及扩展协议的整数汇总也通过现有回归。

PostgreSQL 18.6 对照覆盖普通和扩展协议，逐行核对整数分组、一个文本列、多个文本列及空值。查询返回字段的顺序和类型也逐次检查。

新版与 `4ded23fd` 分别在 ext4 和 tmpfs 上双向做故障恢复，每种协议和版本方向各一次，共 8 组。重启后核对 128 行中所选整数、短文本和外置文本的逐值结果，并检查事务撤销、索引和离线校验。新版程序 SHA-256 为 `e6d518f97b5321dd937de51296e8a86500b4d0fe47cd4a394422b03f4715f4fb`。

[单元测试](../tests/variable_row_bulk_decode_test.cpp) · [查询投影测试](../tests/ordinary_project_toast_demand_test.cpp) · [耗时和 CPU 对照](performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

<a id="stored-group-projection-20261212"></a>

## 2026-12-12 · 普通单表分组的算式与列读取

旧版 `fe4c69a7` 在普通 `GROUP BY` 上可把 `SUM(qty*price)` 算成零，普通协议还可能把列类型报告为 `text`。测试使用 `integer` 数量和 `bigint` 单价，核对空表返回的 `numeric` 类型，以及各组的实际乘积总和。PostgreSQL 18.6 作为普通和扩展协议的对照。

两种协议对照通过。测试还检查双列分组键、带符号的宽整数、空键、`ROLLUP` 合计、去重、整数溢出、筛选和二进制参数重绑。用 `work_mem='64kB'` 和 640 行测试表确认分组实际写出临时批次，结果与对照一致。测试核对执行计划使用所需的整数列，需要读取长文本的查询按原规则取值。另对照了直接按列求和的结果和执行计划，以及可重复读和行级安全下的分组结果。组合分组 64 项、分组溢出 34 项、分组集 37 项、全表汇总 125 项以及继承分组的低内存排序回归均通过。

在 ext4 和 tmpfs 上分别交替使用两代程序写入和恢复，覆盖两个版本方向和两种协议，共 8 组。重启后核对分组总和、已提交和未提交的修改、长文本、索引和离线校验。读取端为旧版时，查询加了常量排序项来使用旧版已有的按类型分组执行器。受测新版程序 SHA-256 为 `64ed2e62a54bbf580da73202cc8021aa6402a3588868c0d621742448d671f315`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py --extended
```

[协议与执行计划测试](../tests/stored_column_count_protocol_e2e_test.py) · [已有分组溢出测试](../tests/composed_group_spill_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

<a id="stored-integer-expression-20261212"></a>

## 2026-12-12 · 在汇总中计算整数算式

普通和扩展协议均与 PostgreSQL 18.6 核对。测试覆盖加、减、乘、整数除法、求余、取负、整数转换和混合宽度。检查空表、空值、二进制参数、二进制结果类型、嵌套算式的中间溢出和 `FILTER` 排除错误行。`COUNT(expr)` 也须执行算式。例如 `s + i*2` 中 `s` 为空值时，`i*2` 仍可能报整数溢出。用 `EXPLAIN ANALYZE` 确认普通单表算式可在读取数据页时计算，包含 `CASE` 的对照查询使用通用执行器。

事务试验核对了可重复读、列级授权和行级安全。另外运行了通用汇总的 125 项检查、整数汇总的 34 项检查，以及 `FILTER`、汇总表达式作用域、整数运算宽度、算术结果类型和表列类型回归。

用基于 `1ca8809b` 的旧程序和新版分别写入、交换程序并强制重启。在 ext4 和 tmpfs 上各做两种版本方向、两种查询协议，共 8 组。每组重新核对乘积与商的总和、已提交和未提交的修改、外置文本、索引查询及离线校验。受测新版程序 SHA-256 为 `aadc9f278d30c7f279fa494c9cbc534772b7a12ede30b3367a4266515aafafd8`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py --extended
```

[协议与执行计划测试](../tests/stored_column_count_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

<a id="stored-text-length-20261212"></a>

## 2026-12-12 · 直接扫描的文本长度汇总

普通和扩展协议均与 PostgreSQL 18.6 核对。测试包括多字节 Unicode、空值、空文本、带尾部空格的 `varchar`、外置长文本以及看起来像存储标记的普通文本。检查计数、求和、平均值、极值和二进制结果类型。执行计划确认内置函数走直接扫描，自定义同名函数、固定宽度字符和 `bytea` 走通用执行流程。

可重复读事务在另一连接修改文本后仍返回原长度。启用行级安全后，汇总只包含获准读取的记录。另运行了 125 项通用汇总回归和独立的 `FILTER` 协议测试。

旧版 `8d57a0d1` 与新版在 ext4 和 tmpfs 上做了包含外置文本的 8 组双向故障恢复。两种协议都核对了外置文本的字符数和字节数、已提交的修改、未提交的修改回滚，以及离线校验。受测新版程序的 SHA-256 为 `796f0883286e09af0ccfebf30a7bbeecb79c6cbb93f2b8380b5f3d7c5051b02a`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py --extended
```

[协议与计划测试](../tests/stored_column_count_protocol_e2e_test.py) · [通用汇总回归](../tests/prepared_global_aggregate_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#stored-text-length-cost-20261212)

<a id="stored-integer-aggregate-20261212"></a>

## 2026-12-12 · 直接扫描的整数汇总

在有长文本列的表上，核对了空表、空输入、带符号整数极值、超过 64 位范围的 `SUM(bigint)` 和整数平均值。测试使用整数筛选、文本筛选和汇总内的 `FILTER`，并在普通、扩展与二进制结果中核对字段类型。通过执行计划检查计数与求和可以共用一个数据页扫描。

事务内的汇总能看到自己的更新，撤销后重新返回旧值。在可重复读事务中，另一连接提交更新后，当前事务仍读到原有记录。启用行级安全策略后，汇总只看到获准读取的行。

普通和扩展协议的检查均在本库和 PostgreSQL 18.6 通过。通用汇总的 125 项回归与独立的 `FILTER` 协议测试均通过。旧版 `5dd08946` 与新版在 ext4 和 tmpfs 上双向打开故障中断的数据目录，分别验证两种协议，共 8 组。每组确认已提交的数据可通过计数、求和、极值和索引查询读回，未提交的写入已撤销。受测新版程序的 SHA-256 为 `fd98a8d605cb938c59f113dccf492d3d98dc9853bd37d0f7473a51aa91b621f3`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/stored_column_count_protocol_e2e_test.py --extended
```

[协议与计划测试](../tests/stored_column_count_protocol_e2e_test.py) · [通用汇总回归](../tests/prepared_global_aggregate_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

<a id="heap-page-fletcher-20261212"></a>

## 2026-12-12 · 数据页校验与原有数据文件兼容

逐字节核对新旧计算结果，覆盖 16 种输入偏移、16 字节分组和 4 KiB 分段的边界、跨 8 KiB 的输入，以及全高值输入的累加边界。启用 SSE2、关闭 SSE2 计算和 ASan/UBSan 三个构建均通过。存储测试同时检查了写入后的校验、损坏拒绝、交换页拒绝、页内空间整理和旧页标识升级。

旧版 `4b27fb98` 与新版互相打开对方写出的数据目录。普通和扩展协议分别在 ext4 和 tmpfs 上测试，两种版本方向与两种数据宽度共 16 组。强制终止进程后，交换启动程序，核对已提交的合并和未提交事务的撤销，再做离线检查。较宽的数据每行含 384 字节文本。该组每次校验 8 个带页号的堆页，并检查恢复后文本总长度与原数据相同。

本库和 PostgreSQL 18.6 的 SQL 对照核对了行数、结果值与列类型。受测新版程序的 SHA-256 为 `3b553f9112a0af6ccd7149df1b1a3676bc29d126c5cff078438b47e637e22d09`。

[校验测试](../tests/checksum_test.cpp) · [离线检查测试](../tests/checksum_verification_e2e_test.py) · [合并协议测试](../tests/merge_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

<a id="btree-page-checksum-20261212"></a>

## 2026-12-12 · 快速 B 树校验与原索引页兼容

用独立的逐位计算核对每个 CRC32C 值。测试检查仅校验页内容的索引格式、计入页号的格式、未对齐的页缓冲区、校验值为零的情况和损坏后的拒绝。新版写入校验值时只修改页尾的四个字节。

硬件路径和 ASan/UBSan 各通过 44,425 项断言。强制使用软件路径通过 35,553 项断言。索引测试另外确认了并发读写、页交换和单字节损坏的处理。

分别在 ext4 和 tmpfs 上使用旧版 `58bb295d` 写入、新版恢复，以及新版写入、旧版恢复。两种协议各做了这两个方向，共 8 组。每组建一张带整数主键和文本索引的 128 行表，提交一次合并更新，再开启事务修改主键、删除一行和插入一行。进程被强制终止后，用另一版本启动同一数据目录，核对已提交的结果和主键、文本索引读回，确认未提交的三个改动均已撤销。每组离线校验均通过，校验了 9 个绑定页号的索引页。

在本库与 PostgreSQL 18.6 的查询对照中，结果行、命令报告的行数和返回列类型也通过核对。受测新版程序的 SHA-256 为 `bdc85b39c12d7c834e2184a1237a4a711307dda0de503b28ed44d1fe87ea1738`。

[校验实现测试](../tests/index_checksum_dispatch_test.cpp) · [索引损坏测试](../tests/bptree_topology_corruption_test.cpp) · [离线检查测试](../tests/checksum_verification_e2e_test.py) · [并发测试](../tests/bptree_concurrency_test.cpp) · [耗时对照](performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

<a id="merge-returning-index-20261212"></a>

## 2026-12-12 · 合并写入后按编号查询

用普通和扩展协议检查 `MERGE ... RETURNING` 按整数主键查找。结果保留实际空值、字面文本 `NULL` 和此前同一事务写入的 10,240 字符文本。查询不存在的编号返回空值，查询空编号无需读取表。主键命中一次读取一行，测试同时核对了列名、类型和回滚。

另开连接修改记录后，较早的事务读视图仍返回修改前的值。单次五行查询对其中两条已确认可见的记录使用索引，另两次查找读取表中的旧版本或确认编号缺失，空编号无需读取。原有用例同时检查了行级权限、串行化事务、并发修改主键和二进制结果。恢复用例通过函数执行合并并按主键查询另一张表，强制重启后核对未提交的修改已撤销。

使用 PostgreSQL 18.6 核对普通和扩展协议的结果、类型及事务状态。本库受测程序的 SHA-256 为 `527abc1ab1d14820eda08085a8d50d149fe33645f84f523f8437366b432df5b8`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py --extended
DBMS_MAIN=/path/to/dbms_main python3 -B tests/merge_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[关联查询测试](../tests/correlated_primary_read_protocol_e2e_test.py) · [合并协议测试](../tests/merge_protocol_e2e_test.py) · [函数和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

<a id="merge-returning-subquery-20261212"></a>

## 2026-12-12 · 合并返回列表可以执行子查询

同一条合并更新、删除和插入三行。返回列表的子查询读取实际动作名、旧值、新值和来源值。按行查找另一张表时，查到记录的行返回文本，查不到记录的行返回空值。子查询重新查询合并目标时读到语句开始时的记录，关联的 `NEW` 表达式则可读取写入后的值。另核对带星号的返回列表、来源缺失时的空值和数组子查询。

无关联子查询调用一次序列后，把同一个结果返回给两行。关联子查询的多行错误为 `21000`，返回多列报 `42601`，目标数据仍为原值。另核对外层 `WITH` 的读取、子查询权限、同一条预备语句返回数值和空值时的二进制类型、以及重启后撤销未提交的合并。

本库受测程序的 SHA-256 为 `75025d9cc1855d3b1c2a7bc8a507bc7247c4cd02ef412c2f5b52d6bd7da9469d`。普通和扩展协议使用 PostgreSQL 18.6 对照。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/merge_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[合并协议测试](../tests/merge_protocol_e2e_test.py) · [函数和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

<a id="merge-action-expression-20261212"></a>

## 2026-12-12 · 合并返回表达式使用实际操作名称

一条合并语句分别更新、删除和插入三行。测试核对动作名的小写拼接、按动作选择的旧值和新值，以及包含动作名与同名用户列的数组。扩展协议在执行前声明返回列的名称与类型。同一条预备语句随后依次返回插入、更新、删除和零行结果，二进制文本值与预期相符。外层查询也能通过 `WITH` 读取合并拼接后的文本。

返回表达式在后续记录上报除零错误时，先前写入也会撤销。测试检查带参数、`FILTER` 或 `OVER` 的特殊调用，以及在 `SELECT` 和 `MERGE ON` 中误用该语法时的错误码。受测函数将动作名与更新前后的值拼在一起，强制重启后确认未提交的合并已撤销。

本库受测程序的 SHA-256 为 `d3530310d9b86a81e64feff903c65553cce3d759df9f622fc8247dba80742614`。相关结果已用 PostgreSQL 18.6 对照。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/merge_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[合并协议测试](../tests/merge_protocol_e2e_test.py) · [函数与恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

<a id="merge-by-source-demand-20261212"></a>

## 2026-12-12 · 合并可以提前停止读取未匹配记录

空来源场景在父表得到两条结果时，只读取父表的前两行。条件指定第一个子表的记录时，父表和第一个子表各读取三行，最后一个子表的读取量为零。另让父表和子表均含编号 1，确认两个匹配更新可直接由各自的索引找到，合并报 `P0003` 后回滚到原数据。

匹配后的 `DO NOTHING` 和条件未通过的匹配行不会被归到未匹配分支。单行更新检查 `merge_action()`、更新前后的值以及来源字段返回空值。并发用例等待另一个事务提交对子表记录的改动后，重新判断条件并执行另一条更新分支。强制重启后，未提交的更新被撤销。

本库受测程序的 SHA-256 为 `b3b150715af123a204e9154b3a935681960be3cf995160101ad2c4ac9c4c3071`。普通和扩展协议使用 PostgreSQL 18.6 对照。另用固定随机序列在两种协议下各比较旧版和新版 40 组输入，核对混合动作的结果、错误码及回滚后的目标数据。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

<a id="merge-inherited-index-20261212"></a>

## 2026-12-12 · 合并可在继承树的不同表中使用索引

父表和第一个子表各有一条编号为 1 的记录。合并能分别用父表主键和子表普通索引找到这两条记录。两条结果触发 `P0003`，回滚到保存点可以恢复原数据。另用多重继承验证未建索引的子表和可以使用索引的后代一起参与同一条合并。

索引找到第一条记录后，后续来源键为空，合并转为顺序扫描。同一条记录被再次修改时仍返回 `21000`。部分索引漏掉的记录仍可通过扫描找到。`ONLY` 可以只查父表。另在 `REPEATABLE READ` 下让另一个事务改写子表记录的编号，合并尝试修改旧记录时返回 `40001`。重启用例验证已经通过子表索引找到、但尚未提交的更新会被撤销。

本库受测程序的 SHA-256 为 `2c528dc709fcf49b902f4d0fee8b71d3de92b65e31403784b9db1d978cb27646`。使用 PostgreSQL 18.6 对照普通和扩展协议的结果。另用固定随机序列在两种协议下各比较旧版和新版 40 组输入，核对包含空值、重复值、插入和删除时的结果、错误和回滚。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

<a id="merge-inherited-demand-20261212"></a>

## 2026-12-12 · 合并可以提前停止读取继承表

测试目标由父表、两个直接子表和同时继承两个子表的后代组成。合并在父表找到两条结果时，只读取父表的前两行。在第一个子表找到两条结果时，读了父表三行和第一个子表三行，后续两个表的读取量均为零。父表和子表各有一条记录使用编号 1。合并会分别处理两条记录，返回多行错误 `P0003` 后可回滚到原数据。两条来源反复修改最后一张子表的同一记录时返回 `21000`。

单条更新检查了父表生成表达式给出的返回值、子表生成表达式给出的查询结果和子表独有的字段。新增记录写入父表。等锁的合并在并发事务提交后按目标的最新值重新选择更新分支。强制重启后，未提交的子表更新被撤销。

本库受测程序的 SHA-256 为 `3c04168a89abbfcfcc51cb808aad3a8fd186838553af1209da65527197561545`。普通和扩展协议均通过本库测试和 PostgreSQL 18.6 对照。另用固定随机序列在两种协议下各比较旧版与新版 40 组输入，核对有空值、重复键、插入和删除时的结果、错误和保存点回滚。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

<a id="merge-heap-demand-20261212"></a>

## 2026-12-12 · 合并可以提前停止扫描目标表

四十行目标中，一般范围条件跳过第一行后，仅读取三条记录就取得两条结果并报 `P0003`。另一组先通过普通索引完成一条修改，再退回顺序扫描，累计读取一条索引记录和三条顺序扫描记录。两组在回滚到保存点后均取回原数据。

两条来源各匹配一个目标时，后续来源复用已读的记录，一共顺序读取四十行。重复修改同一目标返回 `21000`。插入后，后续来源仍按语句原快照匹配。并发用例在第一条目标行等待加锁时，由另一事务改写最后一条目标的主键。`REPEATABLE READ` 下，后续扫描找到原目标，尝试修改时报 `40001`。强制重启后，未提交的合并改动恢复到原值。

本库受测程序的 SHA-256 为 `50465a68adc2b9fbee23f6d371614e909478e0a1722d3deb196e1690386e1160`。同组用例以普通及扩展协议与 PostgreSQL 18.6 对照。另在一般表达式连接条件下，使用固定随机序列在两种协议各用 40 组输入对照旧版和新版。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

<a id="merge-secondary-demand-20261212"></a>

## 2026-12-12 · 合并按普通整数列索引查找多个目标

目标列包含两组重复值和一个空值，使用降序普通索引。一条来源匹配两行时，本库从索引取两行，顺序读取计数为零。两条来源尝试修改同一目标仍返回 `21000`。将第一组的一行移进第二组后，后续来源仍按原快照判断第二组。单行返回场景验证了更新后的数值与 9,000 字节文本。

触发器移走其他目标时，旧行仍按语句快照被找到，锁定后报 `27000`。另一事务提交同样的改动后，`REPEATABLE READ` 下尝试写入返回 `40001`。部分索引只覆盖一个匹配行时，仍可匹配所有应读的行。来源连续匹配 16 个不同值时，执行器在 8 次索引查询后切换到一次快照扫描。另核对空值连接条件、保存点和强制重启回滚。

本库受测程序的 SHA-256 为 `71d5d801a4a4c3870c40bc0b0a3d0ad73d4294767b99b6f52fbba4bacdf56db4`。已用普通和扩展协议与 PostgreSQL 18.6 对照。另用固定随机序列在两种协议下各比较旧版与新版 40 组输入，核对返回值、错误和目标数据。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

<a id="merge-missing-key-20261212"></a>

## 2026-12-12 · 合并用索引确认部分缺失的编号

目标有四行，来源中间一个编号缺失。首个动作完成后仍能按索引确认该编号缺失，继续处理第三个编号。两条结果触发 `P0003`，目标共按索引交付两行，顺序读取计数为零。重复的缺失编号使用同一读视图判断，已经插入的记录仍由原来的缺失结果分类。十六个不同编号全部缺失时，执行器改用一次快照扫描，共读取四行目标。

触发器先改写后一条目标的主键时，合并可按旧行号检查该目标，随后报告 `27000`。并发连接改写主键并提交后，`REPEATABLE READ` 仍按旧快照找到目标，修改时报 `40001`。并发删除回滚后，等锁的合并仍能更新原行。强制重启测试核对未提交的主键改动和新插入行均已回滚。

本库受测程序的 SHA-256 为 `b6283398489062a8c309a11babee49e13ad1ef45f870b9475df7399241a2dd66`。同一组场景也用普通和扩展协议对照 PostgreSQL 18.6。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-missing-key-cost-20261212)

<a id="merge-target-demand-20261212"></a>

## 2026-12-12 · 合并按需查找整数主键目标

使用 `bigint` 的最小值和最大值作为来源编号，两次命中目标后返回 `P0003`。本库统计显示从索引读取两条目标记录，顺序读取计数为零。首个动作把主键 5 改为 1,000 时，后一条编号 1,000 仍依据语句开始时的记录判断。该场景先从索引取一条原记录，再从原读视图读取四条目标记录。

同一语句内改写主键后重复命中原记录仍报 `21000`。重复编号插入测试也核对后续匹配使用语句开始时的记录。`REPEATABLE READ` 用例中，另一连接提交更新后，当前语句仍能找到旧版本，并在尝试修改时报 `40001`。另核对空值参与 `ON` 条件、保存点回滚和异常重启后恢复原主键。

本库与 PostgreSQL 18.6 的普通协议和扩展协议用例均通过。另以固定随机序列在两种协议各用 40 组输入对照旧版和新版，核对返回值、错误和目标数据。本库受测程序的 SHA-256 为 `8ef09f7acdf169c5a5255b36fba84978b15d4c34eb6a1cef3def57a04ce0cdd1`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议和恢复测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

<a id="merge-join-demand-20261212"></a>

## 2026-12-12 · 合并按需连接多张来源表

两张来源表分别有两行和四行。连接条件跳过首个组合时，本库每次读取左表一行和右表三行，到第二条合并结果报 `P0003`。回滚到保存点后仍可继续合并，取回第二张表中的整数数组。三张表参与连接时，两处引用同一张物理表也能分别返回正确的数组。交叉连接任一来源为空时，`WHEN NOT MATCHED BY SOURCE` 可以继续更新目标，返回的来源字段为 SQL `NULL`。

另一事务更新来源数组且尚未提交时，函数读取原值。行级安全策略限制来源可见内容后，函数只合并角色能看到的行。未提交的合并经强制重启后恢复到原值。

普通协议和扩展协议均通过本库与 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `a4f0c080d799451d3297b1b29d385855b9b3c82a237b95800c065a4d9b1e5b11`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

<a id="merge-table-demand-20261212"></a>

## 2026-12-12 · 合并按需读取普通来源表

四行来源中，首行被条件跳过时，收到两条合并结果共读取三行，随后返回 `P0003`。条件只命中一行时读取完整来源，可以正常返回。两组各自核对存储读取计数。返回值同时包含文本 `NULL` 和整数数组，保留了两者的内容。

另一事务更新来源记录且尚未提交时，函数读到原有值。能读其中一行的角色仍只得到这一行。自合并改写主键时，返回原来源值和修改后的目标值。已核对回滚到保存点后继续执行，以及强制重启后的原始目标数据。

普通协议和扩展协议均通过本库与 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `f67493e75b9475605cdd0dcb52cf44c95c7cff20df7843e8dd1b409bc475fefa`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

<a id="merge-source-demand-20261212"></a>

## 2026-12-12 · 合并按需读取来源查询

四行来源用序列记录每次读取。旧版 `e0ceb056` 计算四行来源，再执行两次合并。新版与 PostgreSQL 18.6 的受测嵌套循环计划均各执行两次。带 `WITH` 的来源跳过第一行时，新版和 PostgreSQL 均读取三行并执行两次动作。在来源第二行报出除零时返回 `22012`，错误发生在第三行时先返回 `P0003`。

另核对重复修改目标返回 `21000`，写入型 `WITH` 仍完整执行四行，以及按键读取含负 `bigint`、复合条件和文本 `NULL` 的记录。函数从同一张目标表读取原值，再更新并返回来源值与新值。保存点回滚撤销两处写入，异常重启后按数量查询能读回原始记录。

普通协议和扩展协议均通过本库与 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `6a74f661ae09566341652fce6fce268898998f556b89f5132181d9543e8bd979`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-source-demand-cost-20261212)

<a id="merge-returning-demand-20261212"></a>

## 2026-12-12 · 合并收到第二条返回结果后停止

用序列分别记录 `ON` 条件、`WHEN` 条件、更新赋值与 `RETURNING` 的执行次数。函数只接收一条结果时，各执行两次后报 `P0003`。另一连接持有第三条候选记录的行锁时，函数仍先报多行错误。被阻塞的首条记录则在对方提交后读取新值，重新判断 `WHEN` 条件。第三条返回值上的除零会被跳过，第二条上的除零仍报 `22012`。旧版 `370bf849` 的三行对照会执行第三次更新和返回值计算，报 `22012`。

场景还覆盖 `WITH` 提供来源的合并、跳过动作、混合插入与删除，以及没有匹配来源的删除。行级 `BEFORE` 跳过第一行时，共检查三行并运行两次行级 `AFTER`。语句级 `AFTER` 在普通 SQL 取完三行或函数单行合并结束时才运行。已核对 `NEW TABLE` 的记录数。回滚到保存点后可继续执行，异常重启后也能读回原始记录和按数量查找的结果。

普通协议和扩展协议均通过本库与 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `88a36394d5462fa65fc0a74f860d48aa7a9a2d08d8b95e6db57c90e7d3c9b8b9`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#merge-returning-demand-cost-20261212)

<a id="nested-trigger-read-demand-20261212"></a>

## 2026-12-12 · 外层写入只接收一条结果时，触发器仍可读完独立查询

用序列记录触发器执行的行数。普通 SQL 和函数内的单行更新均执行一次行级和语句级触发器。行级触发器的 `PERFORM` 读取八行，语句级触发器将 `NEW TABLE` 与八行来源连接。旧版 `a642d4f2` 在函数内更新时只各读取两行。新版与 PostgreSQL 18.6 均读取八行。触发器显式写 `LIMIT 2` 时读取两行，普通 `SELECT INTO` 读取一行。

三行插入、更新和删除分别在返回第二条结果时报告 `P0003`。已处理的两行各调用一次行级触发器，合计读取十六行。回到保存点后可继续执行，并读回已提交的值。强制重启后也读回提交值。

普通协议与扩展协议均通过本库和 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `964fd5a98c4c671ca3ec4b9d81c840cd488b57091c687584b039cfcce992f180`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#nested-trigger-read-demand-cost-20261212)

<a id="returning-trigger-end-20261212"></a>

## 2026-12-12 · 插入和更新读完结果时才执行语句级 `AFTER`

直接插入和单表更新各用一组会跳过首行的触发器。函数收到第二条结果后报 `P0003`，两种操作均执行一次语句级 `BEFORE`、三次行级 `BEFORE` 和两次行级 `AFTER`。旧版 `e46df9d9` 仍会为这两行执行语句级 `AFTER`。新版与 PostgreSQL 18.6 均等待读完结果，输入恰好只有两条时也一样。

正常读完结果的场景覆盖单行插入或更新、零行插入、冲突跳过、严格模式零行更新和普通 SQL 取回三行。用 `OLD TABLE` 和 `NEW TABLE` 核对语句触发器实际读到的记录数。在保存点回滚 `P0003` 后，事务可以继续写入。强制重启时，未提交的插入和更新会恢复。

本库与 PostgreSQL 18.6 均通过普通和扩展协议测试。本库受测程序的 SHA-256 为 `6dae00a24aeb5db2883642441ba81342dcb6f983a6cb8681f0a0d8d898e17b39`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#returning-trigger-end-cost-20261212)

<a id="delete-returning-demand-20261212"></a>

## 2026-12-12 · 单表删除收到第二条结果后停止

当外键只引用第三条候选时，旧版 `3ebcd8c2` 会提前检查外键。新路径先对前两条执行筛选和返回值计算，再报告 `P0003`，与 PostgreSQL 18.6 一致。外键引用第二条时，两库均在计算两条返回值后报告 `23503`。另一连接持有第三条记录的行锁时，函数仍可先报告 `P0003`。第二条返回结果除零会得到 `22012`，严格模式无行时报 `P0002`。

触发器跳过第一条记录时，函数共执行三次行级 `BEFORE DELETE` 和两次行级 `AFTER DELETE`。语句级 `AFTER DELETE` 在正常读完结果后执行，可以通过 `OLD TABLE` 读取本次删除的行。单条结果的 `RETURNING` 调用可以重新插入刚删除的主键。保存点回滚和异常重启后均读回原始数据，按数量查找也返回原记录。

普通协议与扩展协议均通过本库与 PostgreSQL 18.6 对照。本库受测程序的 SHA-256 为 `710931f4acf3558de64f2ec40af9adc237876883bf811e697286dfacca085159`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

<a id="update-returning-demand-20261212"></a>

## 2026-12-12 · 单表更新收到第二条结果后停止

对照四条候选的普通 `UPDATE ... RETURNING INTO`，筛选、赋值和返回值各调用一个序列。旧版 `48cde6e8` 在 `P0003` 前各执行四次，PostgreSQL 18.6 和新版各执行两次。另一连接修改第三条记录且尚未提交时，更新仍在收到前两条结果后立即报告 `P0003`。用 `BEFORE UPDATE` 取消第一条记录时，共尝试更新三条，执行两次 `AFTER UPDATE`。普通 SQL 的 `UPDATE ... RETURNING` 仍取回全部受影响记录。

专项核对第二条结果计算失败时报告 `22012`，以及严格模式无行时报告 `P0002`。更新主键时，只有尚未处理的第三行被外键引用，函数仍先报告 `P0003`。在保存点回滚多行错误后，单行更新可以读取正确的 `OLD`、`NEW` 值。强制重启后检查此前失败的更新、随后未提交的写入，以及按数量查到的原值。普通协议和扩展协议均运行了 PostgreSQL 18.6 对照。受测本库程序的 SHA-256 为 `bf05dd2fc95d60a92a869db6a094dd0044863a47b9b23a8024211b11944ad4f8`。

该次更新对照另复现了删除的执行顺序差异。父表有三个按编号插入的记录，子表的外键只引用第三条。本库当时对三个候选计算了筛选条件，在计算返回值前报 `23503`。PostgreSQL 只对前两条执行筛选和返回值计算，然后报 `P0003`。两库都恢复了原来三条父表记录。普通表的直接删除已在随后补齐这一行为。[删除回归](#delete-returning-demand-20261212)

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#update-returning-demand-cost-20261212)

<a id="insert-returning-demand-20261212"></a>

## 2026-12-12 · 插入返回第二条记录后停止

普通协议和扩展协议分别对照 `VALUES`、`INSERT SELECT`、冲突跳过和冲突转更新。旧版 `db6ce6c6` 执行三行 `VALUES` 后虽然报 `P0003`，输入和返回表达式各调用了三次序列。新版与 PostgreSQL 18.6 均各调用两次。冲突跳过和 `BEFORE INSERT` 触发器取消的输入不提供返回记录。触发器用例共尝试三行，执行两次 `AFTER INSERT`。

第二条返回记录上出现除零时报告 `22012`，错误只会出现在第三条时先报告 `P0003`。另核对严格模式、全部冲突跳过时的空值和 `FOUND`、普通 SQL 返回三行，以及出错后表里没有残留写入。两种协议均在回滚到保存点后继续运行。强制重启后确认失败插入和随后未提交的改动均未留在表中。受测程序的 SHA-256 为 `714abb4f9bc2706008de7a035b1fa1c97f8fc00f40db937a140614d8cba19368`。

另测了函数内的 `EXCEPTION WHEN too_many_rows`。PostgreSQL 执行处理块，本库当时的新旧版本均向调用者传播 `P0003`。当时的两行读取规则接入了普通表的直接插入，后续又验证了直接更新。[更新结果对照](#update-returning-demand-20261212)

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

<a id="correlated-filter-20261212"></a>

## 2026-12-12 · 先按编号找记录，再检查其他条件

在普通协议和扩展协议中，把数量条件、文本等值和空值判断与整数主键查找一起使用。核对了条件次序互换、括号内嵌 `AND`、空编号、查不到主键和查到后被其他条件排除。用同一条已解析的语句依次绑定三个数量下限，逐次核对结果。本库用五个外层编号查索引四次，取回三行供完整的 `WHERE` 判断。`OR` 分支可以返回主键等值条件之外的记录。两种协议的 SQL 结果均与 PostgreSQL 18.6 对照通过。

本库保留可重复读事务所见的旧状态。查询引用受限列作为补充条件时，即使编号为空也会报 `42501`。涉及序列和可能报错的除法时，保持本库原有的条件求值路径。空编号仍会触发原有的序列调用和除零错误 `22012`。

强制终止一笔尚未提交的主键和数量更新后，两种协议通过带数量条件的查询读回已提交的记录。受测程序的 SHA-256 为 `a6eac62af0708dd594d09cf83b3dc7a6d6fbde8bbc3c0da80a4275f3d6774e39`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py --extended
```

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#correlated-filter-cost-20261212)

<a id="correlated-null-key-20261212"></a>

## 2026-12-12 · 空编号直接得到零条匹配记录

普通协议和扩展协议均通过本库与 PostgreSQL 18.6 的对照。测试交替查找有匹配、无匹配和空值的 `bigint` 主键，覆盖最大值、最小值、文本 `NULL`、真正的 SQL 空值及二进制整数结果。空编号对应的标量结果为空，`EXISTS` 为假，`count(*)` 为零。用 `IS NOT DISTINCT FROM` 比较允许为空的列时，两个空值仍能匹配。还核对了序列调用次数、查到多行时的 `21000`，以及准备一次语句后用不同参数重新执行。

本库的五个外层编号使补货表按索引查找四次，其中一次未命中，空编号没有扫描补货表。另一连接提交更新后，可重复读事务仍返回旧值，四个非空编号走可见记录的扫描。另一连接把已有主键改成原本缺失的编号且尚未提交时，读者仍见已提交的数据。可串行化事务保留五次表扫描，受行级规则限制的角色单查空编号仍记录一次表扫描。即使编号为空，也需要具备读取所选列的权限。

用故意损坏的索引核对错误处理。非空编号命中与未命中场景均报告 `XX001`，空编号仍正常返回空值。另强制终止带未提交主键和数量更新的服务，重启后两种协议都读回已提交的主键及数量。快照、旧索引前缀、绑定参数和投影的相邻用例均通过。本库受测程序的 SHA-256 为 `9df4f2e372b6ce0aca0bef7d47990782e8f8e1981f5beb1e144280f06b08b42f`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py --extended
DBMS_MAIN=/path/to/dbms_main python3 -B tests/index_corruption_protocol_e2e_test.py
```

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

<a id="correlated-reuse-20261212"></a>

## 2026-12-12 · 复用查找计划时仍按当前编号读表

同一条查询交替查找有匹配、无匹配和空值的主键，再重复部分编号。查询返回八行，执行计划中同一个主键查找节点累计记录了多次读取。扩展协议保留同一条已解析语句，多次绑定不同参数，并在两次执行之间更新记录，核对新值和回滚后的结果。

专项还覆盖重复读快照下的旧值、普通事务自己的写入、空值和多行错误、`EXISTS`、序列调用次数、整数与字符列的协议描述，以及原有的列授权和行级规则。复用的是适用的读取计划，重复编号仍需读取。

普通和扩展协议在本库与 PostgreSQL 18.6 均通过。另强制重启了带未提交写入的本库，重启后的扩展协议查询读回了此前已提交的值。相邻的 WITH、合并、标量排序、参数绑定、查询计划输出和快照测试均通过。本库受测程序的 SHA-256 为 `27030c614c819c558dba7c696350cf7e4a94b5b6accc2da62997cc715906a5a4`。

量化查询旁测的 890 项标量 `IN` 检查仍有一项失败。扩展协议执行 `SELECT 1 IN(SELECT 1/0)` 时保留原来的 `22012`，并提前发出了布尔列描述，与历史回归记录的差异一致。[暂缓记录](issue-review-r282-typed-scalar-in.md)

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py
DBMS_MAIN=/path/to/dbms_main python3 -B tests/correlated_primary_read_protocol_e2e_test.py --extended
```

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

<a id="routine-old-catalog-20261212"></a>

## 2026-12-12 · 清理旧版留下的函数文件

用 `8106fe06` 创建整数函数后立即强制终止服务。旧数据可以调用函数，`e6a5458d` 删除该定义时报 `58030`。再用旧版启动并创建另一份函数时复现了对象编号被复用。用 `e6a5458d` 删除遗留文件会同时移除另一份函数的目录记录。

新版按函数名、所在模式和参数类型核对定义。确认可删除的旧文件在异常重启后仍然消失，同名函数或使用同一编号的其他函数继续保有各自的记录。旧版替换函数后还可能留下过时的函数体、严格性和稳定性信息；当目录仍指向同一份定义，改名时从当前函数文件更新这些字段，保留对象编号与所有者。

协议用例还在服务停机时分别模拟丢失目录行、复用编号、留下依赖和保留旧函数体。批量删除因识别不了依赖而失败时，前一个定义恢复。目录行缺失的替换或改名、无法确认归属的目录行和未解析的依赖仍返回 `58030`。这些检查覆盖的是现有目录记录，完整的 PostgreSQL 依赖建模仍有待实现。

普通协议与扩展协议各通过 60 项 SQL 检查，PostgreSQL 18.6 各通过 33 项共同检查。函数结果、按模式删除、创建路径、数组参数类型和限定名函数这五组回归通过。受测程序的 SHA-256 为 `b009d724479114b89ec9d938d79d0ff127c672afa61bf5da7a043b19718c52f5`。

[回归用例和运行方法](#routine-catalog-recovery-20261212) · [耗时](performance-report-2026-10-30.md#routine-old-catalog-cost-20261212)

<a id="routine-catalog-recovery-20261212"></a>

## 2026-12-12 · 函数定义和系统目录一起恢复

旧版 `8106fe06` 在普通 `CREATE FUNCTION` 回报成功时已经写好函数文件，但重启前可能还没有写入系统目录。立即强制结束服务后，函数仍能调用，按签名删除会报 `58030`。旧版的替换、改名和删除也各自复现了落盘目录与实际定义内容不同。

本库在两种客户端协议各通过 39 项 SQL 检查，PostgreSQL 18.6 各通过 33 项共同检查。本库在创建、替换、改名、移动、保存点回滚后的提交、删除以及从旧文件迁移后，收到响应即终止进程，再检查同一数据目录中的函数和系统目录。还检查了整笔事务尚未提交就异常终止、替换保留对象编号、删除其中一个定义时同名函数仍能调用，以及一条命令删除多个定义。上一轮的旧文件迁移用例现在可在重启后删除被迁移的定义。

另在本地模拟系统目录文件的原子替换返回 `EIO`。替换函数返回 `58030`，旧函数体和系统目录均原样恢复，强制重启后仍可调用和删除。

用 `8106fe06` 先制造缺失目录行的数据库，再换 `e6a5458d` 启动，旧函数仍能调用，删除仍会返回 `58030`。后续版本已补上可确认归属的清理路径。[后续验证](#routine-old-catalog-20261212)

本库使用 GCC 13.3、C++17 和 `-O0` 构建，受测程序的 SHA-256 为 `b0159e20a7c71426a5a74bfed66b880ec3305148fa92d5b54297be78898d3c10`。追加 `--reference18` 即可运行 PostgreSQL 18.6 的共同 SQL 用例，连接参数与下节相同。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/routine_catalog_recovery_protocol_e2e_test.py
```

[回归用例](../tests/routine_catalog_recovery_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#routine-drop-cost-20261212)

<a id="routine-parameter-names-20261212"></a>

## 2026-12-12 · 创建或替换函数时拒绝重复参数名

旧版接受 `CREATE FUNCTION f(Item text,item text)`，PostgreSQL 18.6 返回 `42P13`。同名函数可以使用不同的输入类型，旧测试把新增重载当成错误。本轮用两个可调用定义验证这件事，`integer` 和 `bigint` 返回不同的值和列类型。另检查双引号保留大小写、未命名参数、替换参数名或返回类型时报错、删除指定定义，以及失败的定义没有留下可调用的函数。

本库和 PostgreSQL 18.6 的普通和扩展协议均通过参数声明用例。本库在两种协议中还验证了回滚到保存点，以及强制终止有未提交替换的服务后，两份已提交的定义仍可调用。函数文件测试共通过 790 个检查。另验证了读取指定定义时，损坏的定义文件、签名不符、失效链接、上级目录被普通文件占用都会触发 `58030`。

从直接写入的旧 `PARAMS2` 文件可读出函数，创建同名定义后仍可替换原定义。重启后两种类型的函数都可调用。这个旧文件用例中，随后尝试删除已转换的函数会遇到系统目录错误 `58030`，在 `b70a026e` 和 `8106fe06` 均复现。该探针只预置了旧函数文件。后续版本修复了这类迁移后立即重启的情况。[后续验证](#routine-catalog-recovery-20261212)

本库受测可执行文件的 SHA-256 为 `d6607b1948304c958c875f1b9ec5d9cd86a23082d22ff4ce86cdbd612bd0750c`。

用下列命令运行本库的完整结果测试。追加 `--reference18` 可在 PostgreSQL 18.6 上运行同一组普通和扩展协议的参数声明用例，连接读取 `PGREF_HOST`、`PGREF_PORT`、`PGREF_USER`、`PGREF_DATABASE` 和 `PGREF_PASSWORD`。

```sh
DBMS_MAIN=/path/to/dbms_main python3 -B tests/function_result_protocol_e2e_test.py
```

[协议用例](../tests/function_result_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#routine-replace-cost-20261212)

<a id="scalar-subquery-descriptor-20261212"></a>

## 2026-12-12 · 子查询的结果类型和实际数据一致

同一组普通和扩展协议用例在本库与 PostgreSQL 18.6 均通过。受行级规则限制的客户端只能读到获准的数量。已核对整数列的类型编号、来源和四字节二进制值，隐藏或缺失记录仍返回 SQL 空值。还核对了有参查询、`varchar(8)` 的类型修饰、`EXISTS` 的布尔结果以及 `nextval` 的 `bigint` 结果。序列只在执行时为三条匹配记录取值。

`8e54978e` 在带表来源的标量子查询中把 `nextval` 结果标成 `text`，此前的整数用例也能复现同类问题。本次从绑定结果取列描述。12 条会话上下文检查和合并的扩展协议专项均通过。另运行 10 组周边协议测试，其中 8 组通过。已有的整表与列授权叠加错误及函数重载用例的断言失败，在上一版和本次出现在同一测试步骤。受测程序的 SHA-256 为 `8dde4c3fdc9cc49fa701a75e8c9d3d909776dd07e8635c071615e7680f42dea3`。后续用 PostgreSQL 18.6 核对并纠正了该函数用例。[后续验证](#routine-parameter-names-20261212)

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [运行方法](#correlated-select-lookup-20261212) · [耗时对照](performance-report-2026-10-30.md#scalar-subquery-descriptor-cost-20261212)

<a id="correlated-select-setup-20261212"></a>

## 2026-12-12 · 直接读表时仍按权限返回补货记录

普通查询直接读取满足条件的实际表，保留每次子查询的编号、事务可见性和权限检查。新增一位有整表读权限的角色，另一位角色只有主键和备注的列授权。两者都只能看到行级规则允许的记录，五个编号得到相同的备注和 SQL 空值。列权限不足的查询返回 `42501`，受行级规则限制时主键索引查找次数未增加。普通与扩展协议均与 PostgreSQL 18.6 对照通过。

诊断构建确认受测子查询的过滤节点直接使用等值查找算子。`-O0` 构建通过合并的两种协议、9 组相关协议及 3 项 C++ 回归。受测程序的 SHA-256 为 `bc2a0a234ebcffa7dd2eb4239da52c749ad07d3112f64a02838aad6e3bbef7f4`。

`-O2` 构建通过普通查询和合并的两种协议，以及标量子查询排序和快照读取的协议回归。该程序的 SHA-256 为 `425a5e1f631e0aba430a858abb167961593c7a79705dd96b13ca297db4c5a26c`。

该版本还复现了一个类型差异。把整表角色的备注查询改为读取整数 `i.qty`，本库返回正确的数值和空值，扩展协议将这一列标为 `text`。`7ede9221` 与 `8e54978e` 均出现该结果，PostgreSQL 标为 `integer`。后续版本已修复该用例。[列描述对照](#scalar-subquery-descriptor-20261212)

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

<a id="correlated-select-lookup-20261212"></a>

## 2026-12-12 · 普通查询按商品编号查补货单

同一用例在本库及 PostgreSQL 18.6 的普通和扩展协议通过。用反向等号查询 `bigint` 主键，区分上界相邻值、最小值、找不到记录和 SQL 空值。另核对 `EXISTS`、只为匹配行推进序列、标量查询遇到重复记录报 `21000`，以及结果列的名字和类型。

本库运行计数显示，五个输入中四个非空编号执行四次主键查找，取到三条记录。空值走一次顺序读表。上一版执行了五次顺序读表，共读取 15 行。另一连接提交后，可重复读事务仍读到旧值，五次查找均从事务可见的表记录读取。事务内的修改能被自己的查询读到，回滚后恢复先前提交的值。只授权主键和备注两列后，隐藏记录返回空值，查未授权列返回 `42501`。

另通过合并的普通与扩展协议专项、9 组相关协议和 4 项 C++ 回归。受测程序的 SHA-256 为 `7930ea8114b9ae3faf2b15eb803768fc55c0e4db5ddc55f6fedb05f10c127f08`。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/correlated_primary_read_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/correlated_primary_read_protocol_e2e_test.py --extended
```

[协议用例](../tests/correlated_primary_read_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

<a id="correlated-primary-lookup-20261212"></a>

## 2026-12-12 · 合并按当前商品编号查实际表

本库和 PostgreSQL 18.6 的普通和扩展协议均使用同一用例。合并按反向等号 `s.k=m.id` 查补货量，区分相邻的 `bigint` 上界值、最小值、没有匹配的编号和 SQL 空值。可重复读事务先读取库存，等另一连接提交补货修改后再合并。两库均看到原来的补货量。串行化事务则能用自己的未提交补货修改更新库存，回滚后两张表都恢复。最后强制重启本库，核对已提交的补货量保留、尚未提交的库存更新撤销。PostgreSQL 用回滚对照该次异常重启。

游标回归在实际表上用两个不同的编号返回两笔对应数据，计数器增加两次索引扫描。换成 SQL 空值后无匹配。另通过 14 组相关协议回归和 4 项 C++ 回归。受测程序的 SHA-256 为 `91fae54ee8b69fa94720b9031750d249645807bd1bb409ec1b05623b01e36d1b`。

[协议用例](../tests/with_merge_protocol_e2e_test.py) · [运行方法](#with-merge-20261212) · [游标回归](../tests/prepared_query_cursor_test.cpp) · [耗时对照](performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

<a id="with-merge-assignment-20261212"></a>

## 2026-12-12 · 合并更新从外层查询取值

分别用普通和扩展协议对照 PostgreSQL 18.6。查询同时用到本次目标行和来源行，为两列一起赋值，并区分文字 `NULL`、SQL 空值和子查询无行。还核对了未匹配来源时引用目标行、内层同名查询遮蔽外层、嵌套子查询及函数参数。用序列验证非相关查询在两行同时更新时只求值一次，相关查询逐行求值。上一版 `8694c0cd` 在首个查询赋值用例返回 `0A000`。

两条前置插入使赋值查询返回多行，调用报 `21000`。回滚到保存点后新插入的两行已撤销，目标值保持原样。输出列数不符返回 `42601`，序列验证失败发生在读取合并来源之前。强制重启后，先前提交的前置插入和合并结果仍在，未提交的插入和合并赋值都被撤销。

手册用例在两库都把库存从 2 和 4 更新为 5 和 9。除两种协议专项外，另通过 12 组相关协议回归和 3 项 C++ 回归。当前 `EXPLAIN WITH ... MERGE` 仍返回 `XX000`。受测程序 SHA-256 为 `3312015a8c3c22c0412f65c60d43d14691f62ccc2714ccc712ba257327dac278`。

[协议测试和运行方法](#with-merge-20261212) · [手册示例](MANUAL.md#merge-with-lookup) · [耗时对照](performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

<a id="with-merge-20261212"></a>

## 2026-12-12 · 合并读取前置查询结果

同一套协议用例对照 PostgreSQL 18.6。前置查询与实际表同名时使用本条命令中的查询结果。`RETURNING` 区分 SQL 空值和文字 `NULL`。来源子查询两次引用同一个 `MATERIALIZED` 结果，序列只前进一次。用前置插入的 `RETURNING` 驱动合并，同时核对没有 `RETURNING` 的独立写入也执行。上一版 `1f11c6f6` 第一个合并用例返回 `0A000`。

将 `MERGE` 放在 `WITH` 中时，主查询能从它的 `RETURNING` 读取新数量，同时从实际表读到命令开始时的旧数量。另核对了无返回行的前置合并、函数参数、扩展协议绑定两个整数参数、只读事务错误 `25006`、重复目标错误 `21000` 和约束错误 `23514`。保存点回滚后，合并及它已经用到的前置插入都被撤销。强制重启后只留下已提交的入库与库存记录，函数仍能继续使用。PostgreSQL 用事务回滚对照重启步骤。

手册示例在两库都返回 `(101,8)` 和 `(202,12)`。该版本复现了合并的 `SET` 子查询读取外层 `WITH` 时的 `0A000`，后续版本已修复受测路径。`EXPLAIN WITH ... MERGE` 在 PostgreSQL 返回计划，本库仍返回 `XX000`。[查询赋值对照](#with-merge-assignment-20261212)

普通、扩展协议专项以及 12 组相关协议回归和 3 项 C++ 回归均通过。受测程序 SHA-256 为 `d0532d8ab1475c9ba7009eff24894159d7aff822e3da39bec0133e9761e591a0`。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/with_merge_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/with_merge_protocol_e2e_test.py --extended
```

[协议测试](../tests/with_merge_protocol_e2e_test.py) · [手册示例](MANUAL.md#merge-with-source) · [耗时对照](performance-report-2026-10-30.md#with-merge-cost-20261212)

<a id="plpgsql-merge-variables-20261212"></a>

## 2026-12-12 · 函数参数参与 `MERGE`

同一套用例在本库和 PostgreSQL 18.6 上使用普通与扩展协议执行。检查 `VALUES` 使用位置参数，`SELECT` 使用区分大小写的参数名，匹配条件使用函数名限定的参数。对照直接更新、子查询返回多个列后更新、插入、按未匹配来源更新，以及取回实际操作名称和变量值。读回带单引号的文字、SQL 空值和文字 `NULL`，并核对跳过的命令没有写入记录。

变量和可见列同名时返回 `42702`。来源查询原本会使用序列，失败后核对序列仍处在预期位置，确认检查先于求值。保存点回滚后继续使用函数，未提交的合并写入在本库强制重启后消失，已提交的记录仍可读写。PostgreSQL 用事务回滚对照这一重启步骤。上一版 `97592533` 在命名参数来源复现了 `42703`，在位置参数用例复现了 `42P02`。

手册示例在两库依次返回 8 和 12。该版本发现前置 `WITH` 的来源还无法交给 `MERGE`，后续版本已修复受测路径。[前置查询对照](#with-merge-20261212)

本库另通过 15 组相关协议回归和 4 项 C++ 回归。受测程序 SHA-256 为 `c8ca4e838a6645d59408196836841a2e5202a77a3920bd6a14bca3e3fb5b4855`。

[运行方式和协议测试](#plpgsql-mutation-found-20261212) · [用法示例](MANUAL.md#merge-function-parameters) · [耗时对照](performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

<a id="plpgsql-mutation-found-20261212"></a>

## 2026-12-12 · 函数按实际改动的记录设置 `FOUND`

普通与扩展协议都用 PostgreSQL 18.6 对照。专项依次检查普通插入、冲突跳过、冲突转更新、成功及零行的更新和删除、默认值插入、触发器取消写入、普通 `MERGE` 和写入 CTE。先将 `FOUND` 设为真再运行零行命令，验证状态会恢复为假。三次被行级触发器取消的写入各自留下审计记录，主表的行值保持原样。写入 CTE 成功插入时，零行的主更新仍得到假。原生 C++ 测试另核对直接调用函数后的 `INSERT` 状态和实际记录。上一版 `25562774` 在核心 `FOUND` 用例返回了错误的结果。

单行 `RETURNING INTO` 检查插入、更新、删除和合并。删除返回一行 SQL 空值时，`FOUND` 仍为真。无行严格模式返回 `P0002`，两行即使未写 `STRICT` 也返回 `P0003`，并撤销已执行的写入。保存点回滚后可以继续更新。本库强制重启后恢复已提交的记录。PostgreSQL 用事务回滚对照重启步骤。

本库的两种协议专项、20 项相邻协议回归和 4 项 C++ 回归通过。本轮运行了这些专项测试。

该版本执行三行 `INSERT ... RETURNING INTO` 时，两库都报 `P0003` 且表中无残留。本库在报错前用了三个序列值，PostgreSQL 用了两个。后续版本已修复普通表直接插入的差异。当时也发现 `MERGE` 的来源无法引用函数参数，后续版本已修复受测用例。[插入返回对照](#insert-returning-demand-20261212) · [合并变量对照](#plpgsql-merge-variables-20261212)

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_mutation_found_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_mutation_found_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_mutation_found_protocol_e2e_test.py) · [C++ 测试](../tests/stored_function_atomicity_test.cpp) · [耗时对照](performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

<a id="plpgsql-literal-assignment-20261212"></a>

## 2026-12-12 · 函数内的字符串赋值和错误回滚

原生测试使用数据库 C++ 接口直接调用函数。上一版 `bbdc02a6` 在函数执行两条写入后，对 `SELECT 'bad' INTO n` 返回 `XX000`。此时读取查询结果失败，尚未执行对整数变量的赋值。专项核对 `22P02` 格式错误、`22003` 整数溢出和 `P0003` 严格查询返回多行，之后检查原写入均已撤销。正例检查 `'002'` 转成 `2`，以及返回一行空值和没有匹配行的两种情况。

协议测试对照 PostgreSQL 18.6，检查普通文本、带引号的文本、空字符串、文本 `null` 和 SQL 空值。在保存点内触发转换错误并回滚，执行一次成功写入后强制终止本库。重新连接时只见先前已提交的记录，函数仍可正常调用。PostgreSQL 用显式回滚对照重启步骤。

原生和协议专项均执行了两条 `PERFORM`。先查到实际记录，检查 `FOUND` 为真，再查询无匹配的条件，检查 `FOUND` 恢复为假。上一版遗漏了这两次更新。该版本也复现了 DML 没有更新 `FOUND`，后续版本已修复受测的写入路径。[写入状态对照](#plpgsql-mutation-found-20261212)

普通和扩展协议专项均通过，本库另通过 14 组相邻协议回归和 6 项 C++ 测试。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_literal_assignment_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_literal_assignment_protocol_e2e_test.py --extended
```

[C++ 测试](../tests/stored_function_atomicity_test.cpp) · [协议测试](../tests/plpgsql_literal_assignment_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

<a id="routine-search-path-scope-20261212"></a>

## 2026-12-12 · 函数临时切换搜索路径后的提交与回滚

在三个模式下建立同名价格表，分别写入 10、20 和 30。函数用 `SET LOCAL search_path` 查到第二张表。简单协议单条命令和扩展协议在 `Sync` 后都恢复原路径。两个查询在同一批次内时，后一个查询仍使用临时路径。显式事务里，保存点回滚后恢复原路径，再次执行后提交也会恢复。单独在事务块外发送 `SET LOCAL search_path` 时检查 `25P01` 警告、`SET` 命令结果和原路径。

普通 `SET` 加 `SET LOCAL` 的顺序在函数内和事务结束后分别检查。函数在改路径、写记录后出错时，检查原路径恢复且写入撤销。失败分支分别覆盖普通 `SET` 和 `RESET`，另有同一批次后续查询报错导致整批回滚。提交一条审计记录后，在另一条记录未提交时强制终止本库。重新连接后检查只留下已提交的记录，默认路径及临时切换仍可使用。PostgreSQL 18.6 用显式回滚对照这一步。

普通协议和扩展协议的专项在本库和 PostgreSQL 18.6 都通过。上一版 `fcaf0018` 在普通协议留下临时路径，扩展协议在事务块外的 `SET LOCAL` 缺少警告。另通过 12 组相关协议回归，以及搜索路径状态、语法、函数创建时选模式和 PL/pgSQL 查询宿主四项原生测试。

额外运行的两个原生用例链接的是与 `fcaf0018` 相同的非前端代码。`stored_function_atomicity_test` 中的 `SELECT 'bad' INTO` 实际返回 `XX000`，原用例要求 `22P02`，该差异已在后续版本修复。`function_procedure_test` 的不存在返回类型检查因未捕获 `42704` 而退出。协议版函数原子性测试通过。[赋值修复对照](#plpgsql-literal-assignment-20261212)

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/search_path_routine_scope_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/search_path_routine_scope_protocol_e2e_test.py --extended
```

[协议测试](../tests/search_path_routine_scope_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

<a id="plpgsql-repeated-read-20261212"></a>

## 2026-12-12 · 函数重复查询时使用当前数据和参数

同一个按主键查询的循环依次遇到普通值、SQL 空值、零和找不到的行，核对 `FOUND` 以及带不同参数的两次调用。严格查询在几次成功后找不到第四行时返回 `P0002`，回滚到保存点后可以继续查询。递归函数使用同一条查询嵌套调用自身。另一个函数重复查询后修改数据，再次查询应读到更新后的值。

同一函数内变更 `search_path` 时，变更前后的查询各读到正确的同名表。另一个函数在读取过程中换表，并移动了金额列的位置。在保存点回滚后重新执行，换表结果一致。未提交换表时强制终止本库，重新连接后读到已提交的旧表，重新换表后可读到新值。PostgreSQL 18.6 用事务回滚对照重启步骤。两库分别通过普通查询协议和扩展查询协议，核对行值、列类型、命令结果及事务状态。

该版本发现 `SET LOCAL search_path` 会在自动提交的函数执行后遗留设置。后续版本已完成修复和对照测试。[修复验证](#routine-search-path-scope-20261212)

C++ 查询宿主测试通过共享对象的所有权核对查询结构的生命周期。首次执行后释放，第二次执行保存结构，后续调用复用并传入新的整数与 SQL 空值。命令结束后该结构释放。本库还通过了 17 组相关协议回归和 7 项 C++ 测试。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_repeated_read_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/plpgsql_repeated_read_protocol_e2e_test.py --extended
```

[协议测试](../tests/plpgsql_repeated_read_protocol_e2e_test.py) · [C++ 测试](../tests/plpgsql_query_host_test.cpp) · [性能报告](performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

<a id="plpgsql-body-reuse-20261211"></a>

## 2026-12-11 · 重复调用时使用当前函数定义和实际参数

在删除触发器专项中，先运行原来的删除规则，再用 `CREATE OR REPLACE FUNCTION` 反转保留条件。回滚到保存点后，删除结果恢复为原来的行为。本库还在未提交的替换后强制重启，核对重新连接时使用最后提交的定义。相同函数体分别用 `text` 和 `integer` 参数调用时，文本和二进制结果保留 `'002'`、`2` 和 SQL 空值。PostgreSQL 18.6 以事务回滚对照替换用例。

还有一条删除语句在第一行的触发器里替换了正在执行的函数。第一行被保留，第二行用更新后的定义删除。本库和 PostgreSQL 18.6 对照该结果。原生测试在函数执行中重入同一函数体，再执行 24 个不同函数体。正在运行的调用持续持有自己的语句结构，并返回本次调用的参数。

本库的两连接测试让一个连接删除订单，另一个连接同时替换规则。替换等待删除事务提交，原连接提交后的新命令使用新规则。

回归中的两个普通 `SELECT` 用例按 PostgreSQL 18.6 的协议结果修正。服务端先发已经计算出来的行，算到除零时发错误消息，命令以 `22012` 结束。前一版和本次构建的实际返回一致。

本库与 PostgreSQL 18.6 均通过普通协议和扩展协议的专项，本库另通过 19 组协议回归和 6 个 C++ 测试。协议回归包括 724 项整数循环检查、2,260 项布尔条件检查和 484 项空语句检查。

[协议测试](../tests/trigger_delete_result_protocol_e2e_test.py) · [原生测试](../tests/plpgsql_test.cpp) · [性能报告](performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

<a id="before-delete-trigger-result-20261211"></a>

## 2026-12-11 · 删除规则保留受保护的订单

专项使用普通协议和扩展协议与 PostgreSQL 18.6 对照。测试检查触发器按名字执行、返回空值时停止该行后续触发器、改写函数内的 `OLD` 不改变返回的实际旧值，以及删除后的审计与变更表只收到删掉的记录。两种形式的单表删除、`DELETE USING`、继承删除和继承 `MERGE` 都有覆盖。上一版 `eae0ff53` 在第一个返回空值的触发器上报 `0A000`。

测试还核对主键与唯一索引、被跳过的父记录不会检查引用或删除子记录、允许删除的父记录仍触发级联，以及级联删除时子表触发器可以保留当前记录。函数自行更新同一目标后仍返回 `OLD` 时得到 `27000`。等待行锁的删除读取另一连接提交后的保护标记。保存点回滚后可继续写入，强制重启后订单和审计都回到已提交状态。两个删除示例已按手册执行。

本库另通过 21 组相关协议回归和 4 个原生测试。专项最后一次并行运行的两个本地实例均在发送 SQL 前连接被拒绝，串行重跑普通协议和扩展协议均通过。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/trigger_delete_result_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/trigger_delete_result_protocol_e2e_test.py --extended
```

[协议测试](../tests/trigger_delete_result_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#before-delete-trigger-cost-20261211)

<a id="merge-repeated-trigger-target-20261211"></a>

## 2026-12-11 · 同一库存记录匹配两条来源

专项对照 PostgreSQL 18.6。两个来源都被跳过时返回 `MERGE 0`。先跳过再更新、先跳过再删除时返回 `MERGE 1`，并带回第二条来源的编号。实际写入后再次尝试修改同一记录时返回 `21000`。上一版 `144de115` 会在两次更新都应被跳过时直接报 `21000`。

专项分别检查触发器、更新赋值和 `RETURNING` 表达式使用的序列。冲突后只保留已经执行的序列取值，表中的尝试记录和写入后审计一起撤销。触发器发起另一条更新改动同一目标时，专项核对 `27000` 及保存点回滚。另验证被阻塞的合并读到继承子表中已提交的新值，以及未提交的改动在强制重启后撤销。

本库与 PostgreSQL 18.6 均通过普通协议和扩展协议的专项。`merge_action()` 返回 `text` 列，即使没有改动任何记录也会描述该列。本库还通过 14 组协议回归和 4 组原生测试。使用手册中的库存示例已逐条运行，返回 101 号商品、数量 7 和来源第 2 行。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/merge_repeated_target_protocol_e2e_test.py
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/merge_repeated_target_protocol_e2e_test.py --extended
```

[协议测试](../tests/merge_repeated_target_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#merge-repeated-trigger-cost-20261211)

<a id="before-update-trigger-result-20261211"></a>

## 2026-12-11 · 更新前触发器的返回结果

父表与子表各装两条按名字先后执行的触发器。测试核对待写入的空数量能补齐，零值可在计算生成列前调整，返回修改过的 `OLD` 可以替换待写入的记录。另有记录被跳过。`RETURNING`、行级审计和语句级变更表分别核对原值与实际写入值。`MERGE` 用父表匹配时，子表触发器看到该行的原始数据，命令还可以返回原来的来源值。

测试覆盖所有行都跳过、`ON CONFLICT DO UPDATE` 跳过、域类型在触发器前拒绝空值、触发器修改当前待写行后仍要求保存时的 `27000`，以及主动报错时保存点的回滚。两连接改写同一子表记录时，等待行锁的合并读到前一连接提交的数量 22，触发器计算得到 26。本库还强制重启，核对未提交的库存和审计一并撤销。上一版会在生成列表达式遇到可由触发器修正的零值时失败。

本库使用普通协议和扩展协议运行专项，并用 PostgreSQL 18.6 对照。16 组协议回归和 5 组原生测试通过。协议回归中有三组首次启动时连接被拒绝，分别重跑后通过。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/trigger_update_row_protocol_e2e_test.py
```

[协议测试](../tests/trigger_update_row_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#before-update-trigger-cost-20261211)

<a id="before-insert-trigger-result-20261211"></a>

## 2026-12-11 · 插入前触发器的返回结果

核对 `trigger` 类型的 OID 和类型分类、普通 SQL 调用失败、函数声明拒绝普通参数、表列和域拒绝该类型，以及函数执行到结尾仍未返回时的 `2F005`。也对照了文本、空值和整数到 `trigger` 的强制转换错误。上一版 `880e5708` 的 `pg_type` 查询没有 `trigger` 类型。

在同一次 `MERGE` 中更新仓库子表的已有库存，再向父表写入新库存。先执行的触发器补齐空值，后执行的触发器调整数量，生成列和后续审计使用修改后的值。核对返回中的原始来源编号。跳过的记录不进入变更表、`RETURNING` 或命令计数。还覆盖普通插入、默认值、`ON CONFLICT DO NOTHING`、全跳过的合并和 `COPY FROM STDIN`。

本库和 PostgreSQL 18.6 对照检查保存点回滚。本库另做强制重启，核对未提交的库存和审计记录都被撤销，再用原编号成功写入。用上一版创建数据库并写入库存，升级后查询原记录、创建触发器，提交后重启并再次写入。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/trigger_insert_row_protocol_e2e_test.py
```

[协议测试](../tests/trigger_insert_row_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#before-insert-trigger-cost-20261211)

<a id="merge-trigger-events-20261211"></a>

## 2026-12-11 · MERGE 的触发顺序及本次变更记录

旧版 `ed408ef0` 对带审计触发器的普通继承目标返回 `0A000`。专项使用普通父表和列顺序不同的子表，合并中实际更新、删除和插入，并有一条匹配记录走 `DO NOTHING`。核对父表语句触发顺序、实际行触发器，以及同一行先执行按名字排序的触发器。两端可因执行计划不同而以不同次序处理不同的行。

分别核对 `INSERT NEW`、`UPDATE OLD`、`UPDATE NEW` 和 `DELETE OLD` 四个变更表的行数和数量总和。零行时语句级触发器仍执行，变更表为空。触发器写入来源表时，当前合并继续使用语句原来的快照。写入 SQL 空值时，触发器读取到的是空值。触发器引发错误后，保存点撤销父表和子表写入及审计行。

本库和 PostgreSQL 18.6 的专项均检查 16 条混合变更审计记录、10 条零行语句审计记录，以及两个连接各执行四次合并后的八条汇总记录。本库还核对了强制重启后的库存和审计内容，以及继承子表含 `BEFORE ROW` 触发器时会在写入前返回 `0A000`。原生线程在同一个存储引擎交错设置与清除触发器状态，核对诊断值和变更表始终来自当前连接。上一版在同一个检查里会覆盖另一个连接的状态。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/merge_trigger_protocol_e2e_test.py
```

[协议专项](../tests/merge_trigger_protocol_e2e_test.py) · [连接隔离测试](../tests/trigger_context_isolation_test.cpp) · [性能报告](performance-report-2026-10-30.md#merge-trigger-cost-20261211)

<a id="merge-inherited-target-20261211"></a>

## 2026-12-11 · 合并写入父表与各级目标子表

在旧版 `50bbe950` 与 PostgreSQL 18.6 上分别从相同父表和子表开始。来源的编号 2 只在子表时，旧版向父表插入编号 2，PostgreSQL 更新子表已有记录。旧版还会对 `MERGE INTO ONLY` 和目标表名后的 `*` 返回 `42601`。新版同一条合并可更新父表和子表、删除缺少来源的子表记录，并把新编号插入父表。

专项核对多重继承的共享子表只更新一次。两张物理表有相同编号时，各自行都可更新。两条来源试图重复修改同一物理行时返回 `21000`。显式 `ONLY`、父表权限、父表默认值及子表特有字段均已核对。父表和子表的虚拟、存储生成表达式不同时，返回的虚拟值按父表计算，存储值按实际写入的子表计算。扩展协议核对二进制参数、父表编号、列号和两条同编号结果。

并发连接先改变子表的匹配键。等待的合并重查后在父表插入失去匹配的来源行，并保留子表的新键。子表约束失败时撤销本句已执行的父表变更。强制重启后检查两张表的未提交写入均已撤销，并能重新执行。子表开启行级访问规则时会提前拒绝写入。

专项通过本库和 PostgreSQL 18.6。原 `MERGE` 测试及另外七组协议测试通过，四组 C++ 测试通过。配置行锁等待的并发用例在实际观察到等待后才提交另一连接。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/merge_inherited_target_protocol_e2e_test.py
```

[专项用例](../tests/merge_inherited_target_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

<a id="merge-inherited-source-20261211"></a>

## 2026-12-11 · 合并读取各级子表并核对复合整数键

上一版 `207138ce` 写入父表、一层子表和二层子表各一条记录。直接用父表合并时，上一版只写入一条，PostgreSQL 18.6 写入三条。新版的同一专项覆盖多父表继承、带星号、`ONLY`、来源列改名、父表权限和二进制结果。二进制列描述核对父表的编号、属性号和类型。

复合条件用三个整数列，覆盖超过双精度整数精确范围的相邻编号、最大 `bigint`、SQL 空值、有相同键的两条不同目标记录和两条来源重复改同一目标时的 `21000`。核对更新、插入、按缺少来源删除及语句失败后的原数据。两个连接验证了可重复读看不到另一连接新提交的子表行，下一条独立语句可以看到它。另一连接修改匹配列后，等待中的语句重新检查完整匹配条件，失去匹配的来源按插入分支处理。另验证约束失败后的保存点撤销，以及本库强制重启后未提交的合并被撤销并可再次执行。子表开启行级访问规则时，直接继承来源在写入前返回 `0A000`。

复核已经支持的按列分组来源。对普通子查询、带 `HAVING` 的视图以及 `LEFT JOIN` 后分组求和的场景，上一版和 PostgreSQL 18.6 返回相同行。旧测试曾把普通 `GROUP BY` 写成会返回 `0A000`，现改为检查实际写入及返回的数据。

专项通过本库与 PostgreSQL 18.6 的协议对照。原 `MERGE` 协议测试、七组相关协议测试及三组 C++ 测试均通过。原测试从列级读取权限切换到表级权限前，先撤销已有的列级授权。本库当前会拒绝同一角色在同一表上重复授予重叠范围的权限。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/merge_inherited_source_protocol_e2e_test.py
```

[专项用例](../tests/merge_inherited_source_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

<a id="partial-unique-batch-inserts-20261211"></a>

## 2026-12-11 · 批量导入时检查新订单编号

专项测试比较普通插入、按条件更新冲突行和文本 `COPY`。检查同一批里的新行互相查重、已插入的行继续参加同一事务中的查重，以及空值和索引范围外的行。批内重复普通插入返回 `23505`，同一条 `ON CONFLICT DO UPDATE` 语句两次写到同一个冲突键返回 `21000`，两种失败均撤销已写入的行。

保存点覆盖失败的批次，以及更新和删除后重新使用旧编号再回滚的场景。测试还检查 `COPY` 中途报错后的撤销、本地进程被强制终止后的恢复，以及实际提交的记录在恢复后仍用于查重。

专项用例通过本库 39 项检查和 PostgreSQL 18.6 的 40 项检查。参考端用显式回滚收尾，本库用强制重启核对恢复。原有部分索引测试的 77 项本地检查通过，包括并发等待、准备事务恢复及旧文件的安全回退。

五组 C++ 测试通过，覆盖唯一索引、冲突处理、插入语句原子性、树结构损坏和重建恢复。相关协议测试共 22 组，通过 21 组。时间类型转换在 1,806 个用例中仍有 51 个与 PostgreSQL 结果不同，失败输出与上一版完全相同。[时间类型转换用例](../tests/temporal_value_cast_protocol_e2e_test.py)

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/partial_unique_integer_batch_protocol_e2e_test.py
```

[专项测试](../tests/partial_unique_integer_batch_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

<a id="partial-unique-integer-probe-20261211"></a>

## 2026-12-11 · 通过部分唯一索引检查新整数编号

本库通过 77 项检查，PostgreSQL 18.6 通过 56 项 SQL 对照。用例覆盖 `bigint` 两端、超过双精度精确整数范围的相邻值、SQL 空值、普通插入、两种 `ON CONFLICT` 动作和批量写入失败后的保存点回滚。并发用例覆盖等待更新移出索引、等待删除、恢复后等待准备事务提交，以及强制退出后还原未提交的更新。

本地核对了新建和重建索引的文件标记。将来自其他表、其他键列、其他条件以及旧格式的可读索引文件分别放到目标路径后，写入仍从表里找到重复编号并返回 `23505`。独立升级用旧版 `8fc3ac08` 创建索引，正常停机后用新版读取旧格式，再重建。新版在重启后仍能读回新插入的行并拒绝重复键。[协议用例](../tests/partial_unique_integer_probe_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

复现了旧版在可重复读事务中创建索引的漏查。另一连接在旧快照建立后提交编号 42，旧版建索引后按编号和索引条件查到零行。新版及 PostgreSQL 18.6 在建索引事务提交后都查到该行，并拒绝再次插入相同编号。

唯一索引、冲突目标、B 树损坏检测、重建恢复和物理备份替换的五个 C++ 测试通过。另在临时库备份并还原带新标记的索引，恢复后核对索引标记、保留的旧编号和可重新导入的新编号。20 组相关协议回归中，19 组通过。时间类型转换的 1,806 个对照用例仍有 51 处已知差异，结果与旧版逐字节一致。[重建恢复](../tests/reindex_access_methods_recovery_test.cpp) · [物理备份替换](../tests/physical_backup_replacement_test.cpp)

<a id="partial-conflict-target-20261211"></a>

## 2026-12-11 · 导入用条件选择要检查的唯一索引

专项测试在同一列上建两个条件不同的唯一索引。既检查同时选中两个索引时会更新哪一行，也检查未选中的唯一索引仍会拒绝重复值。测试还覆盖了更新条件、键列顺序、同一语句两次命中同一行的整句回滚、空键、多列、`DEFAULT VALUES`、`INSERT SELECT` 和列权限。扩展查询协议用同一条预编译语句绑定不同的整数或布尔值，核对能匹配和无法匹配索引两种结果。

并发用例让新写入等待另一事务提交插入、提交移出索引范围的更新，或回滚这类更新。还检查了可重复读的旧快照、保存点、重建索引、删索引，以及服务强制退出后未提交改动的撤销。新版通过 68 项检查，PostgreSQL 18.6 通过 69 项，两边分别用强制重启和显式回滚核对撤销结果。旧版 `4c7553be` 在第一条带条件的导入语句返回 `42601`。[协议测试](../tests/partial_conflict_target_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

普通唯一索引和冲突目标的两个 C++ 测试均通过。另运行 19 组相关协议测试，18 组通过。时间类型转换的 1,806 个用例仍有 51 个与 PostgreSQL 参考结果有差异，输出与旧版逐字节一致。[时间类型转换测试](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="unique-partial-index-20261211"></a>

## 2026-12-11 · 只对符合条件的记录查重

专项用例在普通表上创建单列及多列部分唯一索引。它验证索引范围外的重复值、键为空、带 `INCLUDE` 的目录信息、更新进出索引以及唯一冲突的 `23505`。查询同时覆盖带部分索引的计划以及仍需返回索引范围外记录的情况。

并发用例检查相同键的插入和更新在对方提交或回滚后能得到正确结果。还核对了保存点、强制退出后恢复旧记录、单个及整表重建、条件列改名和删除、失败建索引后的重试，以及导入中途出现重复时整批回滚。未指定目标的 `ON CONFLICT DO NOTHING` 可以跳过重复，只有部分唯一索引时指定目标列返回 `42P10`。[协议用例](../tests/unique_partial_index_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

本库通过 84 项检查，PostgreSQL 18.6 通过 81 项。两边执行相同的 SQL 检查，本库额外检查索引执行计划并强制重启，PostgreSQL 对照通过显式回滚检查结果。旧版 `c1fb9ee0` 在第一次尝试创建部分唯一索引时拒绝该定义。

两个 C++ 测试均通过。另运行 26 组相关协议测试，25 组通过。时间类型转换测试与旧版输出逐字节相同，1,806 个对照用例中仍有 51 个与 PostgreSQL 参考结果有差异。[普通唯一索引测试](../tests/unique_index_enforcement_test.cpp) · [冲突目标测试](../tests/on_conflict_unique_index_test.cpp) · [转换测试](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="partial-btree-scan-20261211"></a>

## 2026-12-11 · 按查询条件选择部分索引

本库通过 84 项专项检查，参考 PostgreSQL 18.6 通过 59 项检查。对照验证了超过浮点精确整数范围的 `bigint` 边界、整数比较两种书写顺序、空值、布尔条件、跨列的 `OR`、按日期分组的表达式和实际时间范围。旧版在第一个用例中扫描全表 249 行，返回了正确的两行。另一个用例中，省略发货条件后，旧版普通查询只返回三条匹配记录中的一条，`EXPLAIN ANALYZE` 也只统计到这一条。新版在两种查询方式下都核对到三条记录。

专项用例覆盖读到候选后再检查查询条件、删除和更新使记录进出索引、同一事务内的写入、另一个事务提交后的旧快照、保存点及强制重启。索引重建和删除后重新核对行及执行计划。[协议与恢复测试](../tests/partial_btree_scan_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

另有 25 个相关回归，其中 24 个通过。时间类型转换测试的 1,806 项对照仍有 51 项既有差异，旧版和新版输出逐字节一致。手册中的未发货订单查询也实际执行并核对了索引计划。[类型转换测试](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="date-trunc-expression-index-20261211"></a>

## 2026-12-11 · 按当地日期和小时查找日志

本库通过 91 项专项检查，PostgreSQL 18.6 通过 65 项。旧版在第一条索引定义上返回 `XX000`。两库核对了索引结果、带引号的列名、空值和正负无穷，验证了纽约夏令时日的起止时间、秋季重复小时以及固定偏移 `+05:45`。省略时区或使用隐含时区换算的定义返回 `42P17`。

专项先建一个索引再导入数据，另一个索引在导入后建立。两库核对了文本和二进制查询参数、`pg_get_indexdef`、索引列类型、原列依赖和 `pg_index.indexprs` 的行描述。重命名及删除原列后再次检查定义。同名用户函数、不同单位或时区以及只覆盖部分行的索引有独立对照。

本库另核对普通计划中索引实际返回的候选数。在其他连接提交更新后，旧快照仍能读到原记录。测试还覆盖回滚索引创建、保存点撤销删除、未提交的更新期间强制停止并重启，以及按索引和按表重建。重启后重新核对原有行和索引计划。[协议与恢复测试](../tests/date_trunc_expression_index_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

27 个相关回归中有 26 个通过。时间类型转换测试的 1,806 项对照仍报告原有的 51 项差异，旧版和新版记录逐字节一致。本轮未运行全量测试。[类型转换测试](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="date-column-index-20261211"></a>

## 2026-12-11 · 日期列用普通 B 树按日查找

旧版索引在导入 `2000-1-1` 时保存了输入写法，可能把这天排在 `2000-01-10` 之后。新版为新建和重建的日期索引统一日期写法，以索引文件版本识别可以按日定位的索引。旧版数据继续使用原有读取路径。[协议用例](../tests/date_index_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#date-column-index-cost-20261211)

用 PostgreSQL 18.6 的表扫描核对日期与时间的比较，包括微秒、月末、年前的负微秒、`0001` 和 `9999` 年、纽约历史上的秒级偏移，以及萨摩亚跳过一天时两个日期对应同一时刻。跨越切换边界的候选在输出前按原条件重新检查。无穷值作为时间比较边界单独核对。

本库通过 119 项专项检查，PostgreSQL 18.6 通过 84 项。本库另核对执行计划、只有部分索引时的表扫描，以及索引在当前事务无法使用时的回退。复用已声明的语句，分别传入文本和二进制参数并切换时区，验证实际返回的日期结果。

用 `0e2d18f0` 写入带未补零日期的主键、普通索引及唯一索引，再由新版打开同一数据目录。主键和普通索引重建后各从索引读取一条候选，强制重启后仍能读取。旧唯一索引含两种写法的同一天时，重建返回 `23505`，原索引及记录正常保留。另核对了日期列改成字符列再改回日期的索引重建，以及使用日期和编号继续翻页。

用两个连接分别以补零和未补零的写法写入同一天，核对了日期主键和唯一索引。第二个事务在第一个事务提交后收到重复键错误，若第一个事务回滚则可以写入。

36 个相关测试入口中有 35 个通过。类型转换测试的 1,806 项对照中，旧版和新版报告了相同的 51 条差异，已逐条核对失败记录。本轮未运行全量测试。[类型转换用例](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="mixed-timestamp-index-20261211"></a>

## 2026-12-11 · 按当地时间使用已有索引

专项核对普通时间列和带时区时间列的比较，涵盖两种写法顺序、日期常量、微秒、空值、无穷值、纽约历史上的秒级偏移、夏令时的两个切换方向，以及太平洋阿皮亚跳过一整天。在偏移发生跳变时，回到原来的 SQL 条件逐条判断，分页也等到完成判断后再选取记录。

本库通过 97 项专项检查，PostgreSQL 18.6 通过 68 项。本库另查执行计划、索引实际返回的候选条数，以及索引不可用时的表扫描。两库都从同一个已声明的查询传入文本和二进制参数，并在切换连接时区后重新核对结果。本库另外用 `EXPLAIN EXECUTE` 核对切换时区前后均从索引读取一条候选。测试还覆盖其他连接提交更新后的旧事务视图、保存点、强制重启、重建索引及删除索引。

参考库用 PostgreSQL 18.6 的全表扫描做结果对照。纽约进入夏令时的样本中，强制使用当地时间列的索引会漏掉一条匹配记录。限制结果条数的对照显式要求对时间表达式排序，以免参考库把与固定时刻比较的当地时间列当成单一值而省略排序。[协议用例](../tests/mixed_timestamp_index_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

另外枚举八个时区从 1850 年到 2050 年的 1,062 次偏移切换，在切换前后及候选边界附近检查了 191,160 次比较。索引边界覆盖所有匹配值，精确范围的比较结果与逐值换算一致。

30 个相关测试入口中有 29 个通过。类型转换测试的 1,806 项对照中，旧版和新版报告了相同的 51 条差异，逐条核对的失败记录一致。本轮未运行全量测试。[类型转换用例](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="mixed-timestamp-comparison-20261211"></a>

## 2026-12-11 · 当地日期时间和实际时刻的比较

旧版在纽约时区把 `timestamp '2000-01-01 00:00:00'` 和 `timestamptz '2000-01-01 05:00:00+00'` 判为不相等，筛选和连接也可能选错记录。新版核对了两种参数顺序、日期和时间的微秒边界、夏令时跳过或重复的时刻、纽约历史时区的秒级偏移及 1883 年的时钟回拨，以及加德满都和固定偏移。

本库通过 90 项专项检查，PostgreSQL 18.6 通过 91 项。参考库多执行一次显式回滚，本库则在删除尚未提交时强制重启，再核对原有记录。两边也检查了保存点撤销更新，以及筛选、连接、分组、排序、空值、无穷值和条件表达式。

连接时区切换后，复用已经声明的语句，分别传入文本和二进制参数核对结果。分组专项还核对列说明和返回的二进制布尔值、计数及空值。生成列直接依赖连接时区时返回 `42P17`，明确指定时区的示例可以创建并读回结果。[协议用例](../tests/mixed_timestamp_comparison_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

运行的 29 个相关测试中有 28 个通过。较大的类型转换测试共 1,806 项，旧版和新版均记录 51 条与参考库的差异，已逐条核对失败报文完全一致。差异涉及数组、报错的协议阶段及系统目录中的 `interval` 类型修饰值。本轮未运行全量测试。[类型转换测试](../tests/temporal_value_cast_protocol_e2e_test.py)

<a id="date-trunc-index-range-20261211"></a>

## 2026-12-11 · 时间段筛选的索引范围与恢复

用普通 B 树查询筛选前后的微秒边界、跨年周、季度、世纪和千年，验证空值、无穷值以及落在时间段内部的等值参数。另核对二进制参数、同名自定义函数、当前连接时区、明确指定的 UTC 和混合时区类型。

同一用例在本库通过 96 项，在 PostgreSQL 18.6 通过 75 项。本库额外检查是否实际走索引、分页读取的行数及回到全表扫描的场景。表中填充了一列不参与查询的固定长度数据，让有少量匹配项时仍能可靠触发基于成本的索引选择。另外 21 个相关本地测试通过。

另用带固定种子的 318 行数据测试 156 个筛选条件，涵盖普通时间列上可换算的 12 种单位。与 PostgreSQL 18.6 逐条比较完整、有序的编号集合。

重建索引及强制重启后，普通查询仍返回已提交的版本。当前事务自己的写入、可重复读的较旧快照以及可串行化事务由原扫描路径核对可见性。[协议测试](../tests/date_trunc_index_range_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#date-trunc-index-range-cost-20261211)

该次构建 `d82ae02c` 对混合时间类型仍有差距。将连接时区设为纽约，再将 UTC 的 `2000-01-01` 零点与 `timestamp '2000-01-01 00:00:00'` 比较，PostgreSQL 按纽约当地时间解释后者，得到不相等。该差异已在后续更新修复。这一节的索引换算适用于参数与时间列类型相同的比较。[后续验证](#mixed-timestamp-comparison-20261211)

<a id="date-trunc-fold-20261211"></a>

## 2026-12-11 · 固定时间、连接时区与生成列

扩充后的协议用例在本库通过 98 项，在 PostgreSQL 18.6 通过 99 项。两库对固定参数的无效单位、无效时区和空表场景核对错误和结果表头的顺序。同一条依赖连接时区的查询在切换时区后返回新的日期边界。只在有关联行时才求值的转换也在空表上核对。搜索路径中的同名自定义函数按实际绑定的函数执行。

生成列验证覆盖 `timestamp` 的虚拟列、显式时区的 `timestamptz` 保存列、`interval` 保存列、空值，以及切换连接时区后的显示。新定义依赖连接时区时报 `42P17`。强制结束进程前更新了生成列依赖的字段，重启后核对已提交版本的虚拟列和保存列。参考库多走一次显式事务回滚。[协议测试](../tests/date_trunc_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

<a id="date-trunc-20261211"></a>

## 2026-12-11 · 时间列按日历截断

以下记录对应 `b6a3ceca`。固定参数的报错时机已有后续复核。[后续测试](#date-trunc-fold-20261211)

同一个协议用例在本库通过 70 项，在 PostgreSQL 18.6 通过 71 项。参考库多执行一次显式回滚。本库在一条未提交的写入后强制结束进程，重启后核对已提交的时间值和分组结果。两库均核对存储列的投影、筛选和排序，分组及预编译查询的列类型、微秒和二进制值，以及跨年周、重复的夏令时时段、空值和无穷值。

旧版对普通表的 `date_trunc('minute', ts)` 和 `date_trunc('day', ts)` 返回空字符串。新版和参考库返回预期时间。固定参数遇到非法时间单位等错误时，参考库在结果表头之前报错，本库执行到该函数时才报错。测试按各自的报文顺序核对相同的 SQLSTATE。对实际数据行计算时报错，两库都先发出结果表头，并可回到保存点继续执行。[协议测试](../tests/date_trunc_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#date-trunc-cost-20261211)

<a id="date-bin-20261211"></a>
## 2026-12-11 · 按固定时长划分时间

旧版在保存含 `date_bin` 的生成列前报 `42883`。专项覆盖起点之前及恰落在边界的时间、微秒、时区与夏令时、错误时长、无穷、空值、不可达分支和同名用户函数。第一版分组查询虽能返回正确数值，却把时间错标成了文字。最终用实际分组类型对照普通查询、语句和游标说明，以及二进制时间和计数。[协议用例](../tests/date_bin_protocol_e2e_test.py)

本库通过 85 项，包括保存点回退及强制重启。已提交的生成列保留，未提交的行不可见，重启后仍可按默认值写入并计算。PostgreSQL 18.6 通过 86 项，参考库多执行一次显式回滚。[耗时对照](performance-report-2026-10-30.md#date-bin-cost-20261211)

15 个相关测试入口全部通过，覆盖分组、分组窗口、时间间隔、时间戳的二进制收发和测试注册。未运行全量测试。

<a id="table-column-alias-list-20261211"></a>
## 2026-12-11 · 普通表的列别名和真实列号

旧版在 `SELECT z.* FROM items AS z(k,note) ORDER BY k` 误报找不到表来源。空结果的普通 `SELECT *` 也可能忽略别名。新版用同一份绑定查询核对普通查询、预编译查询的语句和游标列说明、文本及二进制值。覆盖少量别名、重复别名、带引号的名字、别名与原列重名、显式排序和筛选、预编译参数推导、空结果和准确报错。宽表的对照不使用别名，核对选列的顺序、同一列重复输出及删列后的实际列号。[协议用例](../tests/table_range_alias_protocol_e2e_test.py)

本库通过 59 项，包括保存点回退，以及强制重启后未提交的改名不可见、原列和查询别名均可读取。PostgreSQL 18.6 通过 60 项，参考库多执行一次显式回滚。[耗时对照](performance-report-2026-10-30.md#wide-table-description-cost-20261211)

13 个相关测试入口全部通过，包含普通视图、列来源、数组说明、索引列说明、排序和测试注册。未运行全量测试。

<a id="ordinary-view-column-origin-20261211"></a>
## 2026-12-11 · 查询普通视图时核对字段来源

旧版查询 `SELECT item,key FROM report`，将两个字段的来源都填成零。新测试在本库和 PostgreSQL 18.6 各自查询系统目录，以实际的视图编号和列号作断言。检查普通查询、语句及游标的列描述、文本和二进制结果，涵盖空输出、列别名、计算结果、嵌套视图、子查询、`WITH`、连接和搜索路径。同一测试也确认删列后底表的列号没有被误成连续编号。[协议用例](../tests/ordinary_view_column_origin_protocol_e2e_test.py)

本库通过 71 项，含保存点回退、未提交改名的强制重启、以及删掉视图再用同名创建时必须返回新编号。PostgreSQL 18.6 通过 72 项，参考库多执行一次显式回滚，不重启。

13 个相关测试入口全部通过，涵盖普通视图改名和迁移、物化视图刷新、索引列说明、物理列来源和测试注册。未运行全量测试。[耗时对照](performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

上轮浮点测试的 108 条差异只涉及私有表在两个数据库独立分配的对象编号。本轮没有更改该测试的期望、没有恢复暂缓的浮点实现，也没有把原结果改记为通过。[暂缓范围](issue-review-r322-float8-output.md)

<a id="degree-trigonometry-20261211"></a>
## 2026-12-11 · 直接用角度算三角函数

旧版在 `SELECT sind(30)` 返回 `42883`。新版覆盖八个函数，核对常用角度的精确值、极大角度的周期、接近 90° 的值、次正规数、正负零、无穷、`NaN` 和空值。协议测试检查参数推导、`double precision` 的类型与宽度以及二进制结果。无效的固定输入在发列描述前报错，逐行计算出错时保留先返回的行。同名用户函数按其声明调用。[协议用例](../tests/degree_trigonometry_protocol_e2e_test.py)

本库通过 175 项，含保存点回退及强制重启后的检查。已提交的行和生成列值正常读取，未提交的行不可见，重启后再次写入仍能算出默认值和生成列。PostgreSQL 18.6 通过 176 项，参考库多执行一次显式回滚，不重启。

21 个相关测试入口中有 20 个通过。未修改的 `float8_output_protocol_e2e_test` 在旧版和新版均有相同的 108 条列描述元数据差异，已核对失败编号一致，结果值及错误码未变。本轮未运行全量测试。[耗时对照](performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

<a id="numeric-log-planning-20261211"></a>
## 2026-12-11 · 对数无效输入的报错顺序

核对普通查询的实际消息顺序。固定负数或零传给内置对数函数时，先报错，不发列描述。空表、`WHERE false` 和 `LIMIT 0` 也一致。用每行的值计算时，失败前已返回的行仍保留。测试还覆盖已确定不会进入的 `CASE` 和 `COALESCE` 分支、同名用户函数、参数描述以及保存点回退。[协议用例](../tests/numeric_log_constant_protocol_e2e_test.py)

71 项专项检查在本库及 PostgreSQL 18.6 均通过。上一轮记录的对数重启用例本轮通过全部 52 项本地检查，参考库通过 49 项。参考库不执行本地关机重启步骤，极高精度控制仍按两库各自的精度上限验证，没有修改原断言。共运行 21 个相关测试入口，全部通过，未运行全量测试。[重启用例](../tests/numeric_log_default_restart_protocol_e2e_test.py)

<a id="numeric-trim-scale-20261211"></a>
## 2026-12-11 · 精确小数去掉末尾的零

用普通和预编译查询核对结果仍为 `numeric`，检查二进制传入和返回的实际字节，包括正负无穷、`NaN`、空值和最长受测标度。覆盖整数隐式转换、浮点数和文本签名拒绝、组合计算、限定名称和同名用户函数。强制重启后，确认未提交的记录不可见，已提交的值和保存的默认表达式仍可正确读取。[协议用例](../tests/numeric_trim_scale_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#numeric-trim-scale-cost-20261211)

本库专项通过 271 项检查，PostgreSQL 18.6 参考库通过 272 项检查。参考库多执行一次显式回滚，本库用强制重启验证同样的未提交记录不可见。旧版直接调用 `trim_scale` 返回 `42883`，原组合写法的结果用于性能对照。

22 个相关测试入口中有 21 个通过。`numeric_log_default_restart_protocol_e2e_test` 在两版上都因 `SELECT ln(-1::numeric)` 在返回 `2201E` 前先发了列描述而失败。保留原断言，没有把这项计成通过，也未运行全量测试。

<a id="ordered-page-null-bitmap-20261211"></a>
## 2026-12-11 · 翻页时一并取得字段内容和空值

23 列的测试表覆盖跨字节的空值标记、`integer` 最小值、0、空字符串、文字 `NULL` 和实际的 SQL `NULL`。检查翻页跳过前几条、空值排在最前、按空值筛选和确实需要读长正文的结果。另一连接改写最新记录后，旧事务仍得到旧值。强制重启后，已经提交的字段和正文保持原样，未提交的改动不可见。[协议用例](../tests/ordered_page_null_bitmap_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#ordered-page-null-bitmap-cost-20261211)

专项通过 31 项本地检查，其中 16 项可比较的结果与 PostgreSQL 18.6 一致。另在测试专用数据目录中，模拟最后一条合格记录已读取、但表文件在结果发出前被移走。旧版仍返回已经暂存的那页，新版放弃该页，恢复原文件后可再次读取。测试不会跳过真实的文件身份检查。包括上述两项在内，共通过 25 个相关测试入口，未运行全量测试。[原生用例](../tests/ordered_page_null_bitmap_cost_test.cpp)

<a id="ordered-page-projection-20261211"></a>
## 2026-12-11 · 日志列表不读取未用到的正文

用一张无主键的日志表分别验证时间、带时区的时刻和 OID 索引。检查只查编号和时间、只展开一列长字段、未显示的文字排序列、排序并列记录、`NULL` 与空串、按正文筛选、相关子查询及 `SELECT *`。同一条设备筛选语句用文本和二进制参数执行。内存限制不足时，确实需要读取全部长字段的查询仍回到原计划。强制重启后，核对未提交行不可见、已提交正文跨重启保持原样。[协议用例](../tests/ordered_page_projection_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#ordered-page-projection-cost-20261211)

专项通过 48 项本地检查，24 项可比较的结果与 PostgreSQL 18.6 一致。索引计划及强制重启检查只在本库执行。共运行 22 个相关测试入口，包含上述专项、分页与排序、索引缺失保护、长值读取和重启恢复，全部通过。本轮没有运行全量测试。旧版在 64 KB 的编号查询中退回扫表，结果本身正确，不是旧版查询错误。

<a id="filtered-btree-page-20261211"></a>
## 2026-12-11 · 跳过别的设备，仍能取够一页

用混合设备的日志核对了整数比较、范围和空值筛选，以及同时从某个时间和编号开始翻页的结果。部分记录因设备不匹配而跳过，其他记录可能因分页起点不匹配而继续被原查询排除。用序列检查 `WITH TIES` 仍会探测第一条实际符合条件、不再并列的记录。覆盖二进制和文本参数、除零错误、稀少条件和旧事务快照的退回，以及强制重启后未提交的记录不可见。[协议用例](../tests/filtered_btree_page_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#filtered-btree-page-cost-20261211)

新版通过 57 项专项检查，独立 PostgreSQL 18.6 通过可直接对照的 38 项。共 15 组客户端或注册检查和 3 组 C++ 回归通过。另证实前 8 条候选全被排除时仍可扩展批次，第二批不会重复回表。该项读取了 16 行，筛后保留两条结果及一条用于确认边界的记录。旧版建好的索引换新版程序后，无需重建也能用于这条路径。新版程序 SHA-256 为 `930fcdaf0720ed862cf81462d515a9391389c37c2a4438fd364d048943ac5559`。

<a id="row-cursor-page-20261211"></a>
## 2026-12-11 · 从上一页最后一条继续读

专项检查了页边界同一时间还有较小编号、起点所在的整组全部不合格、起点不存在、正反方向、右侧列比较、包含和排除起点、同列附加时间范围，以及最后一页为空。验证了 `NULL`、`WITH TIES`、文本和二进制参数不同取值。还核对不合格筛选、旧事务快照和起点同值组过大时退回表扫描，强制重启后不显示未提交的新记录。[协议用例](../tests/row_cursor_page_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#row-cursor-page-cost-20261211)

新版通过 73 项专项检查，独立 PostgreSQL 18.6 通过可直接对照的 45 项。共 14 组客户端或注册检查及 3 组 C++ 回归通过。除时间戳外，也验证了带偏移时钟的并列判断及 OID 的无符号顺序。文本与二进制参数绑定后的执行计划都确认使用了索引。新版程序 SHA-256 为 `6e10a11fedac5e681c7b6fa4ee1e462cdbb62b76612b94c2a641631b4994747f`。

<a id="ordered-prefix-page-20261211"></a>
## 2026-12-11 · 同一时间的日志按编号翻页

时间索引先定位分页边界，并把具有相同时间的记录完整交给排序。测试故意打乱写入顺序，让同一瞬间使用不同的时区偏移写入，再用编号、可空的级别列和文字列排序。核对了正反方向、第二列的空值位置、`OFFSET`、按全部列判断的 `WITH TIES`、参数重绑、并列组超过预算时的退回，以及排序表达式原有的除零错误。双连接检查更新前的旧快照，强制重启后核对未提交记录仍不可见。[协议用例](../tests/ordered_prefix_page_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#ordered-prefix-page-cost-20261211)

新版通过 58 项专项检查，独立 PostgreSQL 18.6 通过可直接对照的 35 项。本库独有检查核对索引确实被采用、完整并列组到了排序节点，及旧快照或大并列组确实退回表扫描。共 13 组客户端或注册检查和 3 组 C++ 回归通过，其中时间索引、`TIMETZ` 和 `OID` 测试也核对了多列排序对现有索引的使用。另在旧版建索引后直接换新版程序，未重建索引就按时间和编号正确取页。本轮程序 SHA-256 为 `23ccc10154fa7f59d1392509958b5a40e72c7c746be009797900c89cf856a559`。

<a id="temporal-index-page-20261211"></a>
## 2026-12-11 · 从时间索引取最新几条

专项覆盖跨纪元时的微秒、无限时间戳、同一时间点的不同偏移、普通时钟的 `24:00:00`、并列返回和基于时间上界的翻页。检查文本和二进制参数、改时区后的比较，以及部分索引、超过读取深度、不匹配的筛选和空值排列。用两个连接验证旧事务不错误地使用更新后的索引内容，并验证更新和重建索引后，强制重启不返回未提交的记录。[协议用例](../tests/temporal_index_page_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#temporal-index-page-cost-20261211)

新版通过 89 项专项检查，独立 PostgreSQL 18.6 通过可直接对照的 55 项。其余是本库的计划和强制重启检查。共 10 组客户端或注册检查及 3 组 C++ 回归通过。另用旧版写入数据并建索引，直接用新版打开同一目录，不重建索引即可读到最新一条。新版的计划显示 `TemporalIndexPage` 实际只回表读了一行。新版程序 SHA-256 为 `6fc43c9c5b59c2743a962213b70f2e3c3106491a524683360d4760189e885f7f`。

<a id="temporal-order-20261211"></a>
## 2026-12-11 · 普通时间排序保留微秒

同一个时间点写成不同的时区偏移时，按时间戳排序仍算并列。只有钟面和偏移的 `TIMETZ` 值则需要同时比较换算后的时钟和保留的偏移。专项检查还覆盖正反排序、缺少时间的记录、无限时间戳、只差一微秒、`DISTINCT ON`、并列分页、聚合内部排序、合并查询和参数重绑。时间存储套件在旧版的 408 项里有 18 项普通排序失败，新版 408 项全部通过。独立的 PostgreSQL 18.6 在该套件通过 412 项，其中包括参考端专有的设置和清理检查。[排序协议用例](../tests/temporal_order_protocol_e2e_test.py) · [时间存储用例](../tests/temporal_heap_microseconds_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#temporal-order-cost-20261211)

本库通过 42 项排序专项检查，PostgreSQL 18.6 通过可直接对照的 36 项。本库另外核对了排序实际落盘和未提交记录在强制重启后不可见。共 13 组客户端或注册检查和 5 组 C++ 回归通过。C++ 排序套件 21 项通过，确认普通和集合排序在低内存时确实写入并读回排序文件，在高内存时不打开排序文件。另有一组集合操作测试在新旧版都因重叠表级和列级授权报相同错误，未计为通过。新版程序 SHA-256 为 `17445c46d3cd9d8abca0e78658fdcc0e202d57c4943bdc0cd1b4c7414c1d6e05`。[排序执行测试](../tests/typed_sort_operator_test.cpp)

<a id="zoned-window-range-20261211"></a>
## 2026-12-11 · 带时区的窗口范围

旧版拒绝带时区的排序列使用区间距离。专项核对纽约春秋换钟、豪勋爵岛的半小时换钟和莫斯科的政治性偏移变化。分别检查一天与 24 小时、正向和逆向范围、遗漏时刻和重复时刻的边界、空值、微秒及月份与天数混合的区间。切换会话时区后给同一预编译查询重新绑定间隔，验证仍使用当前连接的时区。普通带偏移时钟核对小时距离、零距离、同一换算时刻以及无效的负距离。宽表在实际使用磁盘或内存时比较结果，强制重启后只使用提交的记录。[协议用例](../tests/zoned_window_range_protocol_e2e_test.py) · [窗口核心](../tests/window_kernel_test.cpp) · [耗时对照](performance-report-2026-10-30.md#zoned-window-range-cost-20261211)

新版通过 46 项专项检查，独立的 PostgreSQL 18.6 通过可直接对照的 40 项。另外用 19 条 SQL 对照行值、次序、列名、列类型、错误码和命令标签。旧版有 13 条不符，新版全部一致。共 15 组客户端或注册检查和 8 组 C++ 回归通过，窗口核心通过 235 项。另跑的时间存储回归有 408 项，其中 18 项普通时间排序失败，新旧完整输出相同。这些旧问题不计为通过。新版程序 SHA-256 为 `7690c54598aa7c797ec956cd18eb016a62d6535b937158f39a3b5cb36e5bf253`。[时间存储回归](../tests/temporal_heap_microseconds_protocol_e2e_test.py)

<a id="temporal-window-range-20261211"></a>
## 2026-12-11 · 窗口可按日期和时间距离取行

基线会拒绝给日期或时间排序列指定区间距离。专项用 PostgreSQL 18.6 对照了月份截断时的正反排序、同日多条记录、不同分区、空排序键、微秒跨日、上下边界以及 `TIME` 不绕过午夜。测试也检查混合月份和天数的区间、负距离和空距离错误。相同的编译后查询可重复绑定不同的 `INTERVAL` 值，并核对参数类型。宽表在内存和实际落盘时都验证相同结果，强制重启后不计未提交的记录。[协议用例](../tests/temporal_window_range_protocol_e2e_test.py) · [单元测试](../tests/window_kernel_test.cpp) · [耗时对照](performance-report-2026-10-30.md#temporal-window-range-cost-20261211)

新版专项通过 43 项，独立 PostgreSQL 18.6 通过可以直接对照的 38 项。另用 36 条 SQL 核对行、列名、类型、命令标签和错误码，日期并列组内直接比较日期值，不把未指定顺序的订单编号作为预期。与 PostgreSQL 的差异从旧版的 33 条降到 1 条。唯一剩余项是无限 `INTERVAL` 距离，PostgreSQL 接受而本库仍拒绝。 另有 12 组客户端或注册检查（含专项）、8 组 C++ 回归通过，其中窗口核心通过 231 项检查。最终程序 SHA-256 为 `572afab407a093733a6ae29a5247535d48e7bfe3b4b6988c4be23e240966ff71`。

<a id="window-indexed-frames-20261211"></a>
## 2026-12-11 · 窗口范围直接找得到，不必逐行走

专项核对 `ROWS`、`GROUPS`、`RANGE` 及四种排除写法，包含逆序、并列值、不同空值顺序、很大的偏移、超出范围的第 N 条和只剩空窗口。带参数的计数、普通计数和会取序列值的求和共用一个窗口时，核对取号次数和结果。额外覆盖超过双精度整数精确范围的 `NUMERIC`，以及浮点无穷、`NaN` 和范围偏移不能为负的错误。重复绑定预编译语句核对非空、单行与空结果。宽表同一查询在内存和实际写盘两种方式下核对选出的原值，并验证重启后未提交的记录不可见。[协议用例](../tests/window_indexed_frames_protocol_e2e_test.py) · [窗口边界单元测试](../tests/window_kernel_test.cpp) · [性能报告](performance-report-2026-10-30.md#window-indexed-frames-cost-20261211)

旧版和最终版各通过 69 项专项检查，独立的 PostgreSQL 18.6 通过可直接对照的 64 项。其余 5 项是本项目的两项计划检查和三项重启检查。另有 11 组客户端或注册检查（含专项）和 9 组 C++ 回归通过。单元测试逐项比较排除后保留的各行，以及从两端寻找指定成员的结果。一个 65,536 行的数值范围算例两端点合计只读不超过 36 个排序键。既有的 325 项嵌套窗口快照，新旧完整输出逐字节一致，仍有与原 PostgreSQL 快照不同的 24 项，并未记为通过。最终程序 SHA-256 为 `4be3726e13404a9d9ddbfdb5e7e222aa1d5c3bde4de36d4f78e243d17b2653c3`。[嵌套窗口回归](../tests/nested_window_projection_protocol_e2e_test.py)

<a id="projected-text-order-20261211"></a>
## 2026-12-11 · 按列名或列编号排序拼接文字

基线把部分文字拼接误当成数组查询的探查对象。真正发现结果不是数组时，普通排序也失去了进入类型化执行的机会。对照 PostgreSQL 18.6 的默认 `en_US.utf8`，基线的 23 条 SQL 有 3 条有差异，包括按编号排错、带隐藏排序列时排错、拼接仅按字节排序的来源列时误报函数不存在。新版重放 23 条在行值、列类型、命令标签和错误码上均一致。

专项核对默认和显式排序规则、重名别名、未返回的排序列、空值、带空格或重音的文字、序列不重复求值、列编号越界和相互冲突的规则错误。预编译后对非空和空结果分别绑定。同一宽表在 `16MB` 和 `64kB` 下核对所有行，强制退出后确认未提交的行没有排入结果。项目通过 33 项，PostgreSQL 18.6 通过可直接对照的 29 项。[客户端用例](../tests/projected_text_order_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#projected-text-order-cost-20261211)

同一条宽表查询单独记录文件打开操作。在 `16MB` 时未创建排序临时文件，在 `64kB` 时创建了 2 个，结果次序相同。原本因把默认规则等同于 Python 忽略大小写排序而失败的表格协议测试，现在按 PostgreSQL 的实际顺序严格检查并通过。另有 11 组客户端或注册检查（含本专项）、6 组 C++ 回归通过。原来关于表权限和列权限重叠的失败在新旧版相同，不属于本批。最终程序 SHA-256 为 `dcb0de8f22df2e2f2b4c9228f05f897ff4c408fa169a6a8edd90a7efef88ffb1`。[表格协议回归](../tests/table_structured_protocol_e2e_test.py)

<a id="ordered-distinct-on-20261211"></a>
## 2026-12-11 · 按排序取每组第一条

修改前，按计算列别名选每组第一条时可能留下重复行，使用记录数组的查询可能误报列不存在。不合法的排序前缀还可能被 `LIMIT 0` 掩盖。新版先解析分组键和排序条件，再按比较后的值选代表行。受测查询中，不决定顺序的输出表达式只对实际返回的行求值。

用 PostgreSQL 18.6 对照行值、列类型、命令标签和错误码。测试包含别名、列编号、空值、记录数组、缩短或交换分组排序条件、并列保留、分组总计、窗口结果、集合查询、列权限和序列取号次数。扩展协议检查不合法的排序和预编译后重复绑定。新版单独验证内存排序、磁盘合并和强制重启，恢复后只读取已提交的输入。[客户端用例](../tests/distinct_on_order_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#ordered-distinct-on-cost-20261211)

同一专项在最终版通过 63 项，PostgreSQL 18.6 通过其中可直接对照的 57 项，另 6 项分别验证本项目的执行计划和重启恢复。相关客户端和注册检查通过 17 组，另有 12 组 C++ 回归通过。另有两组在基线和最终版均出现相同问题，一组是表和列权限重叠时报 `0A000`，一组是大写文本别名排序不符预期。该批两组都没有改成通过。文本排序的后续结果见[拼接文字排序专项](#projected-text-order-20261211)。仍未验证所有键类型、查询形状、索引路径或完整回归矩阵。最终程序 SHA-256 为 `4d7e6a900b99210da69838e0aedfbc9cbb96827548d87b86f5f08a978087d415`。[权限回归](../tests/simple_query_runtime_result_protocol_e2e_test.py) · [文本排序回归](../tests/table_structured_protocol_e2e_test.py)

<a id="anonymous-compound-equality-20261211"></a>
## 2026-12-11 · 记录去重、集合运算和分组计数

修改前，`SELECT DISTINCT` 拒绝记录数组，直接返回记录时也可能把不同写法的同一数字保留两次。合并和差集还可能把 `1.0` 与 `1.00` 当成不同的清单金额。新版不再用清单的显示文字判断重复。原标量键仍用已有的查找方式，记录键保留字段和类型。记录去重和集合计数仍会保留各个不同的键，并没有给这部分内存加上硬上限。

用真实表核对两个输入的不等重复次数，比较普通及带 `ALL` 的并集、交集和差集。测试还区分整个 `NULL`、空数组、数组里的空记录和记录的空字段，包含起始下标差异，以及比较确实到达不兼容字段时报 `42804`。二进制结果逐字节核对数组和记录中的整数。对较小查询预算和强制重启后的结果分别核对，确认已提交的输入仍在、未提交记录没有被加入集合。只投影计数时，普通分组现在也使用已有的类型化分组路径。[客户端用例](../tests/anonymous_compound_set_equality_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#anonymous-compound-equality-cost-20261211)

最终程序通过 55 项专项检查，独立 PostgreSQL 18.6 通过对应的 51 项。额外 4 项检查本项目自己的强制重启与恢复。15 组客户端或注册检查、10 组 C++ 回归也通过。另有一组完整集合运算回归在表权限和列权限重叠的测试中返回 `0A000`，用修改前的程序复现了同一句相同错误。没有跳过或放宽该检查。该批未支持记录数组的 `DISTINCT ON`，后续已有[专项实现](#ordered-distinct-on-20261211)。包含不可比较字段的常量记录仍不能保证与 PostgreSQL 一样提前折叠。最终程序 SHA-256 为 `0c07f9b124d42bd84aebc02505199bf3475d8cd4e38a1704df782ff2dc9ec740`。[权限所在回归](../tests/set_operation_structured_protocol_e2e_test.py)

<a id="anonymous-record-array-sort-20261211"></a>
## 2026-12-11 · 按实际字段排序查询临时构造的记录数组

PostgreSQL 18.6 能按 `ARRAY[ROW(k,a)]` 排序。旧版本项目在普通查询报告不支持，在部分分组查询直接返回未排序的结果。新版普通和分组查询按记录类型比较，并保持原有排序预算。合并查询与窗口排序可直接读记录字段，不再先复制整个值再调用比较表达式。[客户端用例](../tests/anonymous_record_array_sort_protocol_e2e_test.py)

覆盖高低内存、嵌套数组键、升降序、分页、同分并列、分组顺序与别名、集合合并和窗口分区。分辨空数组、数组内空记录、记录的空字段以及整个数组为 NULL。先出现差异的字段可以决定顺序，等到真正需要比较不同类型或不同长度的记录时仍返回 `42804`。二进制结果核对了数组、记录和整数的实际类型及字节。强制重启后顺序不变，未提交的行不在结果里。

上轮失败的物理复合类型测试原先把新版数组列当成旧目录中的元素编号来找。实际新表的列编号为 1007，目录中的数组与元素互相指向，在本项目和 PostgreSQL 18.6 都对得上。修复测试夹具后，原有 12 项在未改排序的程序上均能执行并通过，另加实际跨磁盘归并的记录数组键检查。另一组计数测试换回现有的集合计划接口，在临时表描述中声明原本就期待的 C 排序规则，原 33 项也在尚未改动排序的程序上通过。没有改动两组测试的既有结果断言。[磁盘归并用例](../tests/owned_compound_physical_spill_test.cpp) · [计数测试](../tests/global_count_execution_test.cpp) · [独立旧目录升级测试](../tests/physical_array_catalog_upgrade_test.cpp)

最终程序专项通过 36 项。独立 PostgreSQL 18.6 通过对应的 33 项，另外 3 项是本项目的强制重启流程。还完整执行了 15 组客户端和注册检查、10 组 C++ 检查，全部通过。分组查询用同一个准备语句更换三次阈值，包括无结果时仍返回正确的列类型。最终程序 SHA-256 为 `78e8be04e5f453d4ec75990c468b731949f50c65e333009c9cf2adff72db6dd7`。[耗时对照](performance-report-2026-10-30.md#anonymous-record-array-sort-cost-20261211)

<a id="query-scratch-crash-20261211"></a>
## 2026-12-11 · 查询临时文件创建途中强制退出

C++ 测试分别在系统刚创建无名文件、以及文件系统不支持无名创建而刚创建有名文件时暂停子进程。父进程此时检查目录并发送 `SIGKILL`。ext4 上，无名路径在退出前后都没有目录项。有名路径留下一个空文件，下一次持锁打开数据目录后清理。两条路径都验证读写和截断正常、关闭后释放，并且不会把文件描述符传给新执行的程序。另有中断重试、能力错误切换和磁盘满、配额、描述符及权限错误不切换的检查。[创建测试](../tests/query_scratch_file_test.cpp)

服务端回归确认只读检查和第二次抢占同一数据目录的启动都不清理文件。原进程被强制结束后，正常启动移除符合规则的空文件，并保留已提交的记录、符号链接、硬链接、目录、管道、权限不符或名称相似的文件。无效数据目录不作清理。排序的 16 项故障回归覆盖磁盘满、短读、短写、取消和写入途中强制结束。[启动测试](../tests/data_directory_e2e_test.py) · [排序故障测试](../tests/sort_spill_io_test.cpp)

另用实际窗口查询触发文件创建，在内核成功返回后暂停并强制结束服务端。旧版、新版默认路径、新版模拟不支持无名文件时，退出后分别留下 1、0、1 个空文件。全部用新版重启后都没有残留，查询均只读到已提交的那条记录，未提交的写入都回退。

15 组客户端和注册检查通过，17 组 C++ 用例通过。另两组在修改前用同代对象复核，故障没有变化。全局计数测试引用已不存在的 `buildPreparedUnionAllPlan`，未能编译。复合类型测试缺少预期的数组目录配对，在打开临时文件前已经失败。本次没有放宽这些测试。分组、十进制去重和窗口写盘三个用例在本项目分别通过 34、46、40 项，在独立 PostgreSQL 18.6 分别通过 26、38、33 项可对照的 SQL 检查。未把 PostgreSQL 的 SQL 检查当成本项目的文件恢复证据。最终程序 SHA-256 为 `4966476fa693180ee876c338c2c321e907c6aad004f88efc1b71d12ce34a852a`。[性能对照](performance-report-2026-10-30.md#query-scratch-cost-20261211) · [两项用例的后续核对](#anonymous-record-array-sort-20261211)

<a id="window-row-spill-20261211"></a>
## 2026-12-11 · 预算不足时回读窗口行

同一批乱序入表的记录分别用 16MB 和 64kB 运行。核对向前和向后取值、分区内移动累计与分区边界、窗口内部筛选、无排序的整份计数和空查询。专项还核对了二进制整数数组的下界及空元素、虚拟生成列、关联子查询与同一准备语句多次绑定参数。低内存下，先将大分组分批，再让窗口暂存分组产生的行，也能返回相同的行号和前一行值。[客户端用例](../tests/window_payload_spill_protocol_e2e_test.py)

查询取前六行时，累计里的序列值只推进六次。Linux 测试在窗口行的匿名文件实际打开后发送取消，核对 `57014` 和文件描述符关闭。另一条查询在仍持有该文件、事务中插入尚未提交时强制重启，核对未提交记录没有留下。C++ 用例还模拟磁盘满、短读和取消，核对回读缓存、超宽单行和文件清理。[C++ 用例](../tests/window_row_store_test.cpp) · [性能报告](performance-report-2026-10-30.md#window-row-spill-cost-20261211)

最终程序通过 40 项客户端专项检查。同一用例在 PostgreSQL 18.6 通过 33 项对应检查。相关回归通过 35 组客户端测试和 28 组 C++ 测试，另有 1 组客户端测试仍出现[既有的记录排序差异](#grouped-window-20261211)，与旧版的三项实际输出相同。最终程序的 SHA-256 为 `fd7b333eb1755eafb01ca1ee805d0ec3e73cf0af9a649b2096bda27a52242031`。

扩大回归时，在旧版 `2922e5c7` 也复现了一次分组重启后留下有名临时文件的情况。注入测试在共用文件创建函数成功后、取消文件名之前暂停进程，再强制结束，确定这个时间段会留下文件。它与本轮在文件已取消名称后验证的清理场景不同，随后单独修复。[分组回归用例](../tests/composed_group_spill_protocol_e2e_test.py) · [后续修复](#query-scratch-crash-20261211)

<a id="grouped-window-20261211"></a>
## 2026-12-11 · 小计和总计可以直接参与窗口计算

旧版 `82c215b3` 在受测连接查询中返回 `0A000`，在受测单表查询中则返回空的排名列。新用例检查了两种查询的排名、累计、参数重新绑定、二进制列，以及派生表和 `WITH`。`HAVING` 筛掉的组不会参与窗口。测试也核对了排序里单独出现的汇总值、命名窗口及其继承、带空值的计算分组键、重复小计和 `GROUPING()` 标记。[客户端用例](../tests/grouped_window_protocol_e2e_test.py)

权限检查包含 `LIMIT 0` 时窗口排序不许读未经授权的列。试图在窗口内读取未分组的列、在 `FILTER` 或窗口边界中放置普通聚合、或在普通聚合里调用窗口函数时，查询仍报错。实际执行计划核对窗口和分组步骤返回相同数量的组，最终顺序一致时不再单独排序。[性能报告](performance-report-2026-10-30.md#grouped-window-cost-20261211)

64kB 和 16MB 两种设置返回相同的 96 组。在小预算下确认分组已打开匿名临时文件，才发出取消或强制重启。取消返回 `57014`，文件关闭。重启后再次运行报表，未提交的第 97 组不再出现。窗口本身没有在本次改动中增加写盘支持。

本库通过 62 项专项检查，同一用例在 PostgreSQL 18.6 通过 56 项对应检查。相关回归通过 34 组客户端测试和 25 组 C++ 测试，另有 1 组客户端测试保留下述旧差异。被测程序的 SHA-256 为 `65210d97fe913628cb025fcd97ce95141853ef81cf26aa1586abbb36bbb52694`。

另一个既有对照仍有差异。对于 `rank() OVER (ORDER BY id, ROW('1'::json))`，旧版 `82c215b3` 和本版在普通、扩展文本及扩展二进制三种协议中都返回 48 行，而参考夹具在第一行后返回 `42883`。本轮未更改这三个用例的预期，也未将其计入通过项。[既有对照用例](../tests/window_integer_key_cache_protocol_e2e_test.py)

<a id="prepared-numeric-reductions-20261211"></a>
## 2026-12-11 · 精确累计小数，去重可分批

用连接查询核对不同小数位、空值、重复小计、聚合筛选和组内排序。`1` 与 `1.00` 只计一次，`NaN` 重复出现也只计一次。分别检查正负无穷、1,000 位输入的相消、总和临时超过 1,000 位但平均值仍可表示的结果，以及最终总和超过本库结果范围时返回 `22003`。也核对了重新绑定参数后的结果，以及客户端收到的二进制列类型、实际内容和小数位数。[客户端用例](../tests/prepared_numeric_reduction_protocol_e2e_test.py)

用同一条 `numeric` 查询重现了旧版 `2c451444` 的错误。`0` 与 `-0.01` 相加，无论哪个在前都会返回 `9.99`。新版在比较绝对值时单独处理零，不再按补零后的数字位数判断大小。新版和 PostgreSQL 18.6 都返回 `-0.01`。

对照同一查询在 16MB 和 64kB 下的结果及实际计划。核对整数去重、小数去重和分组批次同时使用时，每组仍只返回一行。另一条查询只有一个组，不使用整数去重或最终排序，在小数去重实际打开匿名文件时分别取消和强制重启。客户端收到 `57014` 后文件关闭，重启后未提交的插入已撤销。C++ 用例覆盖跨位进借位、随机小数与超长累计，并单独通过地址和未定义行为检查。[C++ 用例](../tests/numeric_aggregate_sum_test.cpp) · [性能报告](performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

最终版本通过 46 项客户端专项检查，PostgreSQL 18.6 通过 38 项对应检查。相关回归通过 34 组客户端测试和 25 组 C++ 测试。被测程序的 SHA-256 为 `c9ed34dd664fd20c3b410edc5f99f3a4bab4bddbfce636889b77b66939605d14`。

<a id="prepared-integer-reductions-20261211"></a>
## 2026-12-11 · 分组后的整数总和、平均值和去重

在连接和派生查询上核对负数、64 位整数边界、超过 64 位范围但合法的 `SUM(bigint)`、`AVG` 的十进制位数、全部为空和零行的结果，以及计数、最值、位运算与布尔统计。检查普通和扩展协议、计数的二进制返回、重复小计以及 `FILTER` 是否在聚合参数和排序表达式之前生效。排序用到的序列只执行一次，执行除零仍返回 `22012`。[客户端用例](../tests/prepared_integer_reduction_protocol_e2e_test.py) · [精确运算用例](../tests/prepared_integer_reduction_test.cpp)

在查询确实打开整数去重临时文件后发送取消请求，客户端收到 `57014`，文件关闭。强制重启另一条仍在去重的查询，核对它所在事务未提交的插入已撤销。分组批次和整数去重同时启用时，初版让已延后的组在内存释放后重新进入当前批次，错误返回 485 而非 483 行。修复后只更新当前批次已有的组，已延后的组完整留在下一批。[分组与去重同时执行](../tests/composed_group_spill_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

整数专项通过 34 项，PostgreSQL 18.6 通过 27 项对应检查。调整后的分组批次专项在本库通过 34 项，在 PostgreSQL 18.6 通过 24 项和两条设置命令。该参考用例仅在检查序列调用次数时要求 PostgreSQL 用排序分组，因为默认的低内存混合计划在加宽分组键后会产生额外的序列调用。本库实际验证了分批执行。相关回归共通过 25 组客户端测试（含上述专项）和 16 组 C++ 测试。被测程序的 SHA-256 为 `4dd2dbf48841bcdca859e52090acab0a2a1f77c0470aa0b7aa8f962b32239b89`。

<a id="composed-group-spill-20261211"></a>
## 2026-12-11 · 放不下的分组分批完成

同一条连接报表分别用 16MB 和 64kB 运行，核对普通协议、扩展文本及二进制结果。用例覆盖重复小计、真实空值与补出的空值、聚合筛选、组内排序和去重、按主键决定的文本字段，以及必须按数组实际内容区分的组。两条序列用于核对筛选和聚合参数在分批回读时没有重新执行。实际计划检查高预算不写盘、低预算分批、分组后排序也可写盘，以及只取首组时不用回读后续批次。[客户端用例](../tests/composed_group_spill_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

在 Linux 上确认正在写盘后发送取消请求，客户端收到 `57014`，随后工作文件描述符关闭。在另一条带未提交写入的查询仍持有临时文件时强制重启，重跑报表确认该写入未保留，且没有遗留具名的临时文件。原生用例检查分区内顺序、相同哈希、磁盘满、读截断和取消时的清理。[原生用例](../tests/grouped_aggregation_spill_test.cpp)

最终版本通过 34 项专项检查，PostgreSQL 18.6 通过 24 项对应检查。相关回归通过 24 组客户端测试（含本专项）和 15 组 C++ 测试。被测程序的 SHA-256 为 `1f57600c8006bbe0c90f687d09e2e02287998a1bfc935e1eb4cf02def9128798`。

<a id="composed-grouping-20261211"></a>
## 2026-12-11 · 一条查询直接统计连接后的数据

旧版 `e241a0d7` 会把部分带 `GROUP BY` 的连接查询当作普通查询，直接返回尚未统计的行。没有 `FROM` 时也会漏掉重复的空分组，或把 `count(*)` 当作普通函数而报错。共享用例对照 PostgreSQL 18.6，检查内外连接、空连接键、表达式和别名、组内筛选、`HAVING`、重复空分组、二进制列及带参数查询。[客户端用例](../tests/composed_grouping_protocol_e2e_test.py)

查找哪些行需要统计和实际分组使用同一条执行路径。用 `EXPLAIN ANALYZE` 核对实际计划中的分组数，并强制重启验证未提交的连接侧写入没有进入报表。两套相同的空分组各自输出，聚合参数里的序列只随输入行推进，不会多走一次。[耗时对照](performance-report-2026-10-30.md#composed-grouping-cost-20261211)

本库通过 64 项专项检查，同一客户端用例在 PostgreSQL 18.6 通过 57 项对应检查。补测手册中的文本分类示例和 SQL `EXECUTE` 通过 8 项检查。列权限用例覆盖了 `LIMIT 0`，仍拒绝读未授权列。

相关回归通过 23 组客户端测试（含本专项）和 14 组 C++ 测试。被测程序的 SHA-256 为 `d7f29f1c26bb9111db544bf3bd6c42c286d26514858caf665446b31946117bb0`。

<a id="distinct-grouping-sets-20261211"></a>
## 2026-12-11 · 重复的小计规则与重复结果行分别处理

旧版 `93990f8b` 对两套 `ROLLUP` 的 `GROUP BY DISTINCT` 和 `GROUP BY ALL` 返回 `42803`，并把两个空分组只算成一行。客户端用例对照了 PostgreSQL 18.6 的 32 项检查，包括规则组合和嵌套、按别名及列号分组、等价表达式、真实空值和小计补出的空值、重复结果行、空输入与 4,096 个原始分组定义的边界。二进制输出核对整数和计数列的实际类型及长度。[客户端用例](../tests/distinct_grouping_sets_protocol_e2e_test.py)

本库用实际执行计划核对分组定义个数，并强制重启验证未提交的子表写入没有计入小计。原生用例独立核对展开顺序、保留重复规则、按绑定键去重和超限错误。[原生用例](../tests/grouping_set_expansion_test.cpp) · [耗时对照](performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

最终版本通过 37 项客户端专项检查，13 组客户端回归和 12 组 C++ 回归。被测程序的 SHA-256 为 `9267b1f799684589b4f6e71efe15c56d0763414811c17ba652fbd00ea58db124`。

本轮当时未覆盖直接连接和无 `FROM` 的输入，相关错误已在上面的[连接分组验证](#composed-grouping-20261211)中单独对照。

<a id="inheritance-adjacency-20261211"></a>
## 2026-12-11 · 查找子表使用当前版本的关系

在两个连接里交替执行已读过的查询和修改继承关系。核对两条路径指向同一个子表时只返回一次，`ONLY` 不包含子表，命名查询在另一个连接提交改表后读取新关系。另测二进制列类型、同长度改名、移除子表、更新两层后代后的保存点回退，以及本库强制重启撤销未提交的继承变更。暖缓存遇到不可读的继承关系文件时仍报错，恢复文件后可继续查询。PostgreSQL 18.6 通过 37 项对应 SQL 检查，旧版 `76b4860d` 通过 45 项本库检查。[客户端用例](../tests/inheritance_adjacency_protocol_e2e_test.py)

原生用例覆盖同大小和修改时间的替换、保留修改时间的原地改写、缺文件、无法解释的记录、缓存淘汰和超过保留上限的大文件。在当前系统上，只比较文件身份和时间戳的初版会漏掉一次快速原地改写。最终实现加查文件通知，并保留同一个用例防止回退。[原生用例](../tests/inheritance_adjacency_cache_test.cpp) · [耗时对照](performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

最终版本通过 45 项客户端专项检查、21 组客户端回归和 11 组 C++ 回归。原生用例连跑 25 次，并模拟文件监听失败，核对不会复用旧内容，改写后仍能读到新关系。被测程序的 SHA-256 为 `ac1fa46afebd2aefc0274199dd825125bfc74e464ad93117c54492a25ee79b33`。

<a id="inherited-session-visibility-20261211"></a>
## 2026-12-11 · 继承读写只纳入本连接的临时表

在三条独立连接里核对两份同名临时子表和永久父子表。旧版 `09bfa56f` 的观察连接查询父表时返回了不应纳入的行。新版测试覆盖普通与扩展协议文本、二进制结果、`ONLY`、本人临时后代的查询、行锁、更新、删除及保存点回退。显式递归 `LOCK TABLE` 会覆盖已登记的子表，其行为与查询记录不同。PostgreSQL 18.6 的相同 SQL 通过 42 项。[客户端用例](../tests/inherited_temporary_visibility_protocol_e2e_test.py) · [耗时对照](performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

在一个连接持有未提交写入、另一个连接的临时子表仍存在时，强制停止并重启本库。核对永久表的数据和继承关系，确认未提交的改动已经撤销。启动也清除缺少数据文件或表名单记录的临时关系，并保留看似临时名的普通表及其父表序号，重启后可用之前的名字再建临时子表。[启动用例](../tests/stale_temp_recovery_enumeration_test.cpp)

本库通过 49 项客户端专项检查，相关回归通过 20 组客户端测试和 10 组 C++ 测试。原有的继承目录写入失败用例仍在该语句报错，不妨碍实例启动。被测程序的 SHA-256 为 `b347f2fee5e7aaf6526f7488f2ebf754f3be72d25b75675b794e0976d0ec1fbf`。

<a id="truncate-privilege-20261211"></a>
## 2026-12-11 · 单独授权清空表

旧版 `6a79d5d0` 对 `GRANT TRUNCATE` 返回未知权限。新版检查直接和继承的授权、转授、默认权限以及撤销，验证 `DELETE` 不会带来清空权限，清空也不授予查询或逐行删除的资格。检查同一张表先自动加入、再显式命名时仍会核对权限。父表清空保留其他连接的临时子表。[客户端用例](../tests/truncate_privilege_protocol_e2e_test.py)

对照外键级联中任何目标缺少权限时都没有改动，且不同模式的同名表及其引用不受影响。另测行级策略下的清空、未拥有序列时拒绝重置、保存点回退、异常重启后的回滚结果。损坏的独立表定义不能被当作没有外键。PostgreSQL 18.6 的对应 SQL 通过 119 项。双连接临时表检查只比较 `TRUNCATE` 的效果，没有扩展继承查询对其他连接临时表的处理。[耗时对照](performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

本库通过 134 项专项检查，相关回归通过 22 组客户端测试和 14 组 C++ 测试。手册示例、切换角色及结果核对共通过 12 项。被测程序的 SHA-256 为 `d306ca45d9c9ff0332973309c94eca47ac6839946a574afe823d812e59c27416`。

<a id="table-grant-authority-20261211"></a>
## 2026-12-11 · 由一个合适的角色处理表权限

旧版 `f31fd8f8` 对已有普通访问权限但没有再授权资格的角色返回 `42501`。新版允许语句完成而不改动权限，并给出表级警告。测试还核对只允许一部分、完全没权访问、只有列级再授权资格以及 `NOINHERIT` 的情况。用实际读写确认多个角色的资格不会拼成一次授权。间接继承的角色能覆盖更多请求权限时，由它授予，再由它撤销，验证写入的授权来源正确。[客户端用例](../tests/table_grant_authority_protocol_e2e_test.py)

用普通和扩展协议检查警告先于命令完成，并核对严重级别和 SQLSTATE。PostgreSQL 18.6 的表级语义通过 107 项，本库通过 118 项。参考库对表级撤销还会逐列发出额外警告，测试单独记录并检查这些参考结果，本库没有发出这些逐列警告。检查同一条命令在另一张表失败时不保留部分授权，角色关系撤销后重新判断资格，以及异常重启后撤回未提交的权限改变。[耗时对照](performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

相关回归通过 19 组客户端和 9 组 C++ 测试。手册示例和查看者的实际读写共通过 11 项。被测程序的 SHA-256 为 `7a8c972fe658132d9785243b245de9adda800509d345bec8f3113e2c50faed64`。

<a id="table-privilege-lists-20261211"></a>
## 2026-12-11 · 一次更改多张表和多个角色的权限

旧版 `2df78f9a` 会把 `SELECT, UPDATE` 当成一个未知权限。新版核对多种权限、多张表和多个角色的组合，并用实际 `SELECT`、`UPDATE`、`INSERT` 和 `DELETE` 检查结果。测试包含不同模式的同名表、带引号和逗号的表名、重复权限、公开授权、不存在的角色或表、只读事务，以及失败后保持原权限。受测写入按实际表核对权限，拒绝时返回 `42501`。[客户端用例](../tests/table_privilege_list_protocol_e2e_test.py)

从表所有者授权到下游两层，分别检查普通撤销失败时的原始文件，以及级联撤销后仍保留的上游访问权限。再检查保存点和事务回滚。强制停止时不提交权限更改，启动后逐字节对照权限和授权来源文件，然后用角色再次访问实际表。PostgreSQL 18.6 的相同 SQL 语义检查通过 146 项。手册示例和两个角色对两张表的实际访问共核对 18 项。[客户端用例](../tests/table_privilege_list_protocol_e2e_test.py) · [限定表名用例](../tests/qualified_table_grant_protocol_e2e_test.py)

本库通过 157 项专项检查，原有限定表名测试通过 403 项，覆盖普通请求与合法的扩展协议请求。相关回归通过 18 组客户端和 9 组 C++ 测试，包括权限、注释、只读事务及恢复。被测程序的 SHA-256 为 `11dd27f8f29ecc951a86925d193d2df76ce04a6fe683682a1cdc71500dc0632e`。[耗时对照](performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

<a id="record-array-mutation-20261211"></a>
## 2026-12-11 · 更新和删除按包裹清单找行

在有唯一索引的同一张表上，旧版能返回正确的 `UPDATE 2`，但索引读取计数不变。新版检查 `IN` 和 `OR`，核对同值的不同写法、重复的查找条件、`NULL`、未命中、跨列条件和超出输入上限的行为。索引只给出可能要修改的行，原筛选条件和约束仍会执行。手册示例分别展示更新与删除，并撤回改动。[专项客户端测试](../tests/stored_record_array_mutation_protocol_e2e_test.py) · [使用说明](MANUAL.md#change-orders-by-record-array)

PostgreSQL 18.6 的 60 项对照通过。两个连接核对等锁期间变更清单、看到新标记和旧快照的 `40001`。专项还检查保存点、整条语句失败后的数据、行级权限和改写索引键后的读取结果。[对照用例](../tests/stored_record_array_mutation_protocol_e2e_test.py)

另外在旧版 `d3ef4d69` 上以两行数据复现了启动崩溃。建好清单唯一索引，在检查点之后删除一行但不提交，强制停止进程后重新启动，进程以 `SIGSEGV` 退出。回溯显示，恢复阶段重建索引时需要读取类型定义，目录读取组件尚未初始化。修复在恢复前只初始化读取所需的组件，目录创建和升级仍留在恢复完成之后。[专项恢复用例](../tests/stored_record_array_mutation_protocol_e2e_test.py)

最终程序在新目录通过 85 项，从 `f7bb2ab1` 的旧索引升级通过 93 项。重建前没有使用旧索引初筛，重建后才启用。旧版崩溃的数据副本可以启动。新建目录强制重启后，已提交删除的行没有重新出现，未提交的删除已撤销，类型编号不变，写入仍能使用清单索引。隔离故障用例还检查两个场景。如果无关数据行损坏，索引未命中的删除仍返回零行。如果校验和正确的索引指错行，更新会查表并在真实命中行上报告约束错误，不会误报零行或更新错误的行。手册的清单相关示例共核对 21 条。[专项客户端测试](../tests/stored_record_array_mutation_protocol_e2e_test.py) · [索引故障用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py)

相关回归通过 37 组客户端和 15 组 C++ 测试。清单比较组第一次未能连接测试服务，使用同一程序单独复跑两次，各通过 63 项。另有 4 组关于快照和触发器的客户端测试通过，索引故障组通过 28 项。被测程序的 SHA-256 为 `6adc9b4de8eb8dd76e4e3c76c5f1bb38d6740493924e8fc36da6e550cc6fb2df`。[性能对照](performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

<a id="record-array-list-20261211"></a>
## 2026-12-11 · 一次查找多张清单

旧版查询给出两张等值清单却只返回一个订单。新版按字段类型对照小数写法、布尔别名、定长文本的补空格、清单下标、空项和整列 `NULL`。验证未匹配且列表中有 `NULL` 时，`IN` 与 `NOT IN` 在结果中都保留空值。相同字段但不同的命名类型不参与同一比较，错误输入没有被 `LIMIT 0` 掩盖。也对照了没有 `FROM` 的常量表达式、列作为列表项，以及锁定查询。[客户端对照](../tests/stored_record_array_list_protocol_e2e_test.py)

同一列上的少量等值条件合用索引，并在执行计划中核对实际读取的行数。受测条件下，同一张清单出现多次只取一次，两个命中只取两行，全部未命中不用读表。候选必须在整批读取上限内。超过上限、不同列的 `OR`、需要返回整列空值、并发删除或旧快照会查表。旧目录在重建索引之前可以查询，重建后可批量查找。强制重启后再次核对查询结果。[客户端对照](../tests/stored_record_array_list_protocol_e2e_test.py)

底层验证重复输入和未能编码的桶只读一次，批量页数和行数上限不足时不交出部分候选。在无关记录损坏的隔离测试目录中，索引仍能找出目标。若校验和有效的索引指错行，整批回到表扫描，仍返回正确结果。[索引接口测试](../tests/record_array_index_key_test.cpp) · [故障用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#record-array-list-cost-20261211)

PostgreSQL 18.6 对照通过 48 项。本库在新目录中通过 68 项，含执行计划核对。从 `f7bb2ab1` 升级的旧索引场景通过 61 项。索引故障用例通过 26 项，手册中涉及清单的 15 条示例逐条通过。相关回归共通过 34 组客户端测试和 15 组 C++ 测试。单条清单等值测试更新后通过 100 项，其中 `parts = NULL` 核对不读任何表行，`parts IS NULL` 仍返回原有结果。索引接口通过 217 项检查。被测程序的 SHA-256 为 `2211c99c0652c96484edf8eba331c2e478d4e39f7dce3a8710764a2f20cf3b49`。

<a id="record-array-lock-20261211"></a>
## 2026-12-11 · 锁定订单时，先按实际清单筛选

用原来的漏行用例，比较小数位、布尔别名和定长文本的补空格。再核对比较项放在左侧或右侧、表别名、显式转换、清单构造、下标、空项、空字段和整列为空。先不建清单索引，再用新版唯一索引跑同一组语句。旧程序在第一条锁定读取中返回空，新程序返回符合条件的行。[客户端对照用例](../tests/stored_record_array_lock_protocol_e2e_test.py)

两个连接验证共享锁、不等待、跳过已锁定行，以及 `LIMIT 0` 和 `LIMIT 1` 实际锁住的行。更新正在进行时查询必须等待。更新提交后如果仍符合条件，返回新数据，而且另一连接不能锁同一新版本。撤销后读原行，提交删除或改成不符合条件的值后不返回。使用可重复读遇到同一行被提交修改，会返回 `40001`。保存点撤回后，其他事务可再锁同一行。重建索引及强制重启后再次查询。[锁等待与恢复用例](../tests/stored_record_array_lock_protocol_e2e_test.py)

让一条无关记录损坏但保留正确的数据页校验和，锁定查询仍能从索引命中或认定不存在。再把索引项改指别的有效行，查询改为查表，仍能找到真正的匹配项。[索引故障用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py) · [使用说明](MANUAL.md#lock-order-by-record-array) · [查询耗时](performance-report-2026-10-30.md#record-array-lock-cost-20261211)

PostgreSQL 18.6 和本库新目录各通过 97 项。从 `f7bb2ab1` 载入旧索引、重建并重启的路径通过 99 项。测试还用普通整数条件验证了等锁后穿过两次更新并返回最终版本。33 组客户端、15 组 C++ 回归均通过，其中索引故障与校验用例包含 24 项。涉及清单对比、索引、普通与锁定查询的手册示例逐条通过，共 14 条。被测程序的 SHA-256 为 `f9f220da42867137040237feb59fbce43fc29e491c3ec83a1a78640beb625428`。

<a id="record-array-point-20261211"></a>
## 2026-12-11 · 查询能用已有索引找到一张清单

对照数值的小数位写法、布尔别名、定长文本的填充空格、不同下标、空清单、空项以及整列为空。执行计划核对索引命中只取一行，未命中不读表。读取了其他列的空值和存到独立数据页的长文本。验证严格的错误处理，没有因选择索引而在 `LIMIT 0` 之前转换未用到的值。范围外的条件仍用普通路径。[协议用例](../tests/stored_record_array_point_protocol_e2e_test.py)

另一连接换键后，旧快照仍找到原来的行。尚未提交的删除不能让普通查询误报查无结果。串行化读和有行级访问限制的用户仍走表扫描。从旧程序创建的目录启动时，重建前后查询结果相同，只有重建后使用新版索引。还检查了强制重启后的查询。校验和正确但指错行的索引不会吞掉真实的查询结果，损坏的无关数据不妨碍用正常索引给出命中或未命中。[索引故障用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py)

事务可先拿到编号，再在两次检查之间登记、修改索引并撤销。因此只比较编号，不能证明中间没人写入。现有物理恢复测试可以暂停在真实的编号分配与登记之间，验证此时不会确认索引可用，等事务结束后才恢复。[事务登记并发用例](../tests/physical_restore_admission_concurrency_test.cpp)

当时 `FOR UPDATE` 尚未接入这个查询路径。在含布尔值与定长文字的清单上，普通查询把 `(1.0,yes,x,7)` 和 `(1.00,true,x   ,7)` 视为等值。相同条件加 `FOR UPDATE` 后，PostgreSQL 返回原行，本库当时返回空结果。[锁定读取修复](#record-array-lock-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-point-cost-20261211)

PostgreSQL 18.6 的对照用例通过 64 项。本库新目录通过 99 项，从 `f7bb2ab1` 升级通过 103 项。共通过 27 组客户端和 14 组 C++ 回归，其中索引故障与校验用例含 21 项检查。逐条运行手册中比较清单、建立和重建索引、用清单查找订单的 11 条示例。同一事务登记测试在旧版的等待间隔中会错误确认索引可用，新版通过。被测程序的 SHA-256 为 `ee51f9250784b0397d404f3da642438c6f02c68842bb44ff246c7d0d21949bed`。

<a id="record-array-disk-keys-20261211"></a>
## 2026-12-11 · 新清单可以用磁盘索引完成查重

新建或重建符合条件的单列显式唯一索引，会把字段编码规则存入带校验和的索引头。记录形状、下标、整项空值和各字段分别进入候选键。两个小数如果数值相同，就不会因小数位数不同被分到不同位置。索引还单独保留无法编码的候选。读取候选后仍用真实值比较，未命中只有在前后两次都确认当前视图稳定时才可结束查重。[编码、重开和边界测试](../tests/record_array_index_key_test.cpp)

故障测试手工破坏无关行的记录语法但保留有效的数据页校验和。同写法和等值不同写法仍可借索引发现重复。在没有并发影响时，新值读取不到任何同值候选，插入成功，没有扫到这条坏行。再将一个校验和有效的索引项改指其他真实行，写入仍能回到表中发现重复。离线校验工具能读取正常的新格式索引。[故障与离线校验用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py)

从实际旧目录打开旧索引后，仍可识别不同写法的重复。重建保持对象编号，把文件从旧模式换为新版。验证换键后的保存点撤回，也验证换键和删除在待确认事务中确实写到了索引文件。强制结束进程并重启，其他写入仍等待事务决定。撤回后旧键仍会阻止重复，撤回的新键可以写入。普通查询继续给出完整值的顺序，不使用候选摘要排序。[对照与升级用例](../tests/stored_record_array_unique_protocol_e2e_test.py) · [使用说明](MANUAL.md#record-array-disk-keys) · [耗时](performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

PostgreSQL 18.6 通过共享的 94 项。本库新目录通过 110 项，从 `f7bb2ab1` 升级通过 156 项，从 `52ec7274` 和 `807ba5c3` 升级各通过 141 项。共 34 组客户端和 C++ 回归通过，其中包括 211 项新格式编码与读写检查和 18 项故障与离线校验检查。另逐条验证了手册中的 10 条示例语句，包括重建旧索引的操作。被测程序的 SHA-256 为 `475aa2c6b37e8ea4416086ef8cac7bbabe7332236dfd691d691352276a33eb4c`。

<a id="record-array-key-probe-20261211"></a>
## 2026-12-11 · 查重时先核对索引指向的行

在独立测试库中破坏一条不相关清单的记录格式，保留正确的页校验和。旧版 `4d5380bc` 查整张表时先读到坏记录，返回 `XX001`。新版用原来的写法能通过索引读到后面确实重复的行，返回 `23505`。改用等值的小数写法后，旧索引未命中，新版仍查表并报告坏行。恢复表后，把校验和有效的索引项改为指向另一条有效记录。新版不会把它当成重复的原行，也不会因此认定没有重复。查表校验后仍拒绝同值写入，并确认表里只有原来两行。重建后再次核对错误码。[故障用例](../tests/stored_record_array_key_probe_fault_protocol_e2e_test.py)

2709 项 C++ 检查把前导数字和实际数值比较逐一对照，覆盖前导零、尾零、指数、负零、NaN 和无穷大。不同形状或不同备注可以拥有相同的前导值，必须继续比较。后续记录格式不合法时，前导值不同也不能当成排除依据。[数值与清单对照](../tests/stored_record_array_key_head_test.cpp)

客户端用例验证了共享同一文本前缀的大量索引项、等值小数的不同写法、旧快照、未提交的删除、索引重建和重启。待决定的删除即使已移除索引项，仍须等待事务结束。该事务回滚时拒绝重复，提交时允许复用空出的键。本轮没有改动表、索引或事务锁的持久格式。[客户端和升级用例](../tests/stored_record_array_unique_protocol_e2e_test.py) · [耗时](performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

PostgreSQL 18.6 通过共享的 94 项。本库新目录通过 110 项，从 `4d5380bc` 升级通过 125 项，从 `52ec7274` 和 `807ba5c3` 升级各通过 141 项。故障用例共 15 项，另有 19 组客户端和 12 组 C++ 回归通过。手册中清单比较和唯一性示例的 9 条语句也逐一核对。被测程序的 SHA-256 为 `53b69217956b4762f81b59d5ae1778307abaa751e767fdcaff87f90502fd9aee`。

<a id="stored-record-array-unique-20261211"></a>
## 2026-12-11 · 唯一约束按清单里的实际值判断重复

旧版 `52ec7274` 能把只差 `1.0` 和 `1.00` 的两张清单建成唯一索引。新版本在建索引和添加约束时检查完整字段。测试用相同前缀、不同后缀的 128 张清单，并额外插入一张实际重复的清单。在 64 KB 排序内存下观察到临时文件，建索引仍以 `23505` 失败，没有留下索引定义。删除真正重复的行后，同名索引可以创建。也核对了旧字段定义下的清单和新定义下的同值清单。

客户端用例覆盖单列和多列唯一键、更新、`ON CONFLICT DO NOTHING`、`DO UPDATE`、提交时检查、整列空值、空项、不同下标，以及两个连接同时写入同值清单。不能比较的 JSON 字段保留原错误，并验证另一个连接仍能完成写入。旧数据目录中确实已有重复值时，重建失败，原文件的编号、字节内容和目录中登记的索引编号不变。删除重复行后可重建，随后再次写入同值会被拒绝。表、索引和日志格式不变。[对照和升级用例](../tests/stored_record_array_unique_protocol_e2e_test.py) · [使用说明](MANUAL.md#unique-record-arrays) · [耗时](performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

旧版本可以留下用原文本加锁的待确认事务。试验中若只更换写入时的锁，升级后连同样的文本也能绕过旧锁并留下重复数据。修复后，用旧程序写入两笔待确认事务并强制重启。新写入遇到同样或等值的清单都等待。提交第一笔、回滚第二笔后，前一个值仍不能重复，后一个值可以写入。用新版准备的多列唯一键重启后，只等待同一组键，另一个编号的写入不被拦住。

PostgreSQL 18.6 通过共用的 70 项。本库新建目录通过 86 项，从 `52ec7274` 和 `807ba5c3` 实际建立的目录升级后均通过 117 项。另有 18 组客户端回归及 11 组 C++ 回归通过。手册的两个 SQL 示例也逐句执行，共核对 9 个结果。测试程序 SHA-256 为 `77fd64ec0b209e3ce811068e6626514144ae1f0079b31f454c241a2bae85c081`。

<a id="typed-sort-type-sharing-20261211"></a>
## 2026-12-11 · 排序临时文件复用重复的类型说明

60 项 C++ 检查全部通过。新增用例确保同一个值内的重复说明只存一次，同一类型编号下的不同字段布局不会混用。一个值写完后重置引用。已经记住 16 份说明时，新的说明仍完整写入。损坏、截断或越界的引用返回 `58030`，不返回错误的排序值。[编码测试](../tests/typed_sort_spill_codec_test.cpp)

整张清单的客户端测试在 PostgreSQL 18.6 通过共用的 60 项，本库新目录和 `807ba5c3`、`8ad68523` 生成的旧目录各通过 63 项。旧目录复测覆盖强制重启，64 KB 下实际观察到磁盘排序文件，并核对全部 128 行的顺序。通用排序临时文件通过 117 项类型化、47 项普通排序及 112 项集合排序检查。继承表分组查询在两种行宽下核对了内存与磁盘结果和类型。测试程序 SHA-256 为 `44411cc538fe11dd1b6d6cb7ba9d4b4d12f094ad92a6774d6c22cd72c1ff5585`。没有改动表文件、恢复日志、索引或客户端格式。[清单的升级和对照测试](../tests/stored_record_array_comparison_protocol_e2e_test.py) · [查询耗时](performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

合计运行 50 组客户端测试和 19 组 C++ 测试。一组算术测试首次未能连上测试服务器，使用同一程序单独重跑后通过，其余各组首轮通过。

<a id="stored-record-array-comparison-20261211"></a>
## 2026-12-11 · 按实际字段比较整张清单

旧版 `930c02e9` 会把清单里的 `1.0` 和 `1.00` 当成不同值，按 `1.00` 查只返回第二行，即使没有索引也会漏第一行。显式转换的受测比较和整列排序也失败。新版使用实际元素类型读入字面量，再按字段比较。查询、更新和删除即使表上有旧清单索引，也不会拿索引的显示文本键筛掉本应匹配的行。验证了匹配两行、更新两行、删除两行，并核对索引存在时的执行计划。[协议对照](../tests/stored_record_array_comparison_protocol_e2e_test.py)

PostgreSQL 18.6 通过相同的 60 项检查，本库通过 63 项。用 `807ba5c3` 和 `930c02e9` 实际生成的旧目录各复测 63 项。测试包含未知类型的字面量、显式类型转换、构造清单、不同类型拒绝比较、空清单、空项、整列为空、起始下标、形状不同、旧字段定义和嵌套清单。按整列排序的 128 行用例观察到实际的磁盘临时文件，逐行核对结果。加字段后强制重启，查询和排序结果不变。测试程序的 SHA-256 为 `2b8a5fefdee0cb3e93d9eca083085950c15185a43aa00c2111435f221a21f9d3`。[查询耗时](performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

该轮尚未修复唯一性。在两行分别存同一类型的 `(1.0,'x')` 和 `(1.00,'x')`，对清单建唯一索引时，PostgreSQL 18.6 返回 `23505`，本库当时仍接受。先建唯一索引再插入，本库当时也接受第二条。普通唯一约束的后续修复见[重复值检查](#stored-record-array-unique-20261211)。字段修改仍不会改写有实际依赖的索引。

61 组相关回归通过，包括 48 组客户端测试和 13 组 C++ 测试。手册中的查找和排序示例也在同一程序上执行，返回 `1, 2` 和 `1, 2, 4, 3`。

<a id="stored-record-index-dependencies-20261211"></a>
## 2026-12-11 · 修改记录字段不重建无关索引

两张普通表同时保存同一个包裹类型。一张表包含直接记录和清单，另一张表的清单放在内层记录中。保留唯一 B 树、多列部分索引、`UPPER` 表达式索引、哈希和 BRIN。新增字段及删掉再添加同名字段后，核对旧、新行的内容，保留 6 个显式索引的对象编号。重复键仍返回 `23505`，按原键查询仍成功。旧版 `21f76083` 在第一条增加字段的语句上返回 `0A000`。PostgreSQL 18.6 通过相同的 46 项 SQL 检查。[对照用例](../tests/stored_record_index_dependencies_protocol_e2e_test.py)

本库新目录通过 84 项检查。从 `807ba5c3` 和 `21f76083` 实际创建的旧目录升级后，各通过 85 项。对原表和相关索引做过检查点，比较 11 个文件的内容、文件编号及修改时间。新增字段前后均相同。保存点回退和已提交修改后的强制重启仍保留查询结果。另在未提交的删字段后用索引列更新数据，再强制重启，确认字段和原索引键一同恢复。

同一用例还验证了四种不能放行的情况。索引直接用清单做键、用记录做附带列、用清单作部分索引条件，以及用内层记录做键，修改均返回 `0A000`，数据仍按原定义读取。移除有依赖的索引后同一操作成功，未拆除其他索引。实测构建的 SHA-256 为 `be2fe11e213c4ff158d97c2692553d5ac9917cabe8c1d5e109be1a1191064865`。[使用示例](MANUAL.md#change-record-fields-with-indexes) · [耗时对照](performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

另用 PostgreSQL 18.6 验证相关唯一索引。表中两行各存一个 `(n int, label text)` 元素，分别为 `(1,'same')`、`(2,'same')`，给数组列建唯一索引。PostgreSQL 允许用 `ALTER TYPE … DROP ATTRIBUTE n` 删字段，`SELECT DISTINCT` 只剩一组相同数据，再 `REINDEX INDEX` 时返回 `23505`。本库拒绝这次修改，仍能读出 `1` 和 `2`。这个夹具说明，支持相关索引时还须处理新定义造成的重复键，不能只放开修改命令。

58 组相关回归通过，包括 45 组客户端测试和 13 组 C++ 测试。手册里的两段建表、索引和修改示例也在实际服务上跑过，结果与文档一致。

<a id="stored-record-array-binary-20261211"></a>
## 2026-12-11 · 按实际类型返回整张记录清单

用相同夹具在 PostgreSQL 18.6 通过 43 条 SQL 检查、7 项逐字节二进制检查和一次 CSV 导出。本库从新建目录以及两种升级目录分别通过 54 条 SQL 检查、9 项二进制检查和一次 CSV 导出。升级源为 `807ba5c3` 和 `050bf96a`，旧目录分别将数组列登记成元素编号和数组编号。两库各用自身的类型编号核对数组头和记录字段。测试包含两维负起始下标、空清单、空项、整列为空、空字符串、不同模式下的同名类型，以及同一行里按旧字段位置还原的多层记录。已提交变更和未提交变更的强制重启后再次逐字节检查。[升级和双库用例](../tests/stored_record_array_evolution_protocol_e2e_test.py)

55 项物理读取检查通过。对 128 行的整列二进制结果观察到排序实际写入临时文件，并逐行核对类型、顺序和空值。对字段未改过的清单，在校验和有效的数据页中破坏第二行的记录。客户端先收到第一行，再收到 `XX001`，没有收到第二行的残缺数据或成功标签。用同一连接查询无关整数仍然成功。表文件和恢复日志格式没有变化。测试程序的 SHA-256 为 `2325d26bb4c269d8e2366dcc829d9384869f20e5e1a095c2eae1dcdda69329fd`。[物理读取用例](../tests/stored_array_projection_demand_protocol_e2e_test.py) · [排序临时文件用例](../tests/typed_sort_spill_codec_test.cpp) · [查询耗时](performance-report-2026-10-30.md#stored-record-array-binary-cost-20261211)

49 组相关回归通过，包括 39 组客户端测试和 10 组 C++ 测试。数组解析器通过 88 项地址和未定义行为检查。临时文件编码通过 53 项检查。最终的原生二进制输出测试通过 195 项检查，包括拒绝缺少实际类型来历的文本，以及拒绝数组编号不符的空清单。[解析器测试](../tests/sql_array_subscript_test.cpp) · [原生二进制测试](../tests/array_binary_result_test.cpp)

<a id="stored-array-projection-demand-20261211"></a>
## 2026-12-11 · 普通查询只在需要时读取列值

本轮针对两个读取入口。普通算术表达式不再给求值器预先读入整行。按实际表结构执行的受测清单查询保留原来的行数据和空值信息，在表达式真的使用列时才读取。查询直接取某一项时，先检查整个清单的格式和边界，再根据实际类型整理选中项。整个清单用作结果时仍需要读全。[原生用例](../tests/lazy_scalar_columns_test.cpp) · [物理读取用例](../tests/stored_array_projection_demand_protocol_e2e_test.py)

48 项验证通过。在重新计算校验和后，故意破坏第二项的历史字段标记。只查第一项、整数列或不走该项的 `CASE` 分支仍正确，查第二项或整列会返回 `XX001`。将单独存放的长文本指向不存在的位置后，未读取它的查询仍正确，真正读取它会返回 `58030`。字段从未改过的清单也通过了长文本检查。只获准查整数列的用户不能查清单，补授清单列后才能读取。另观察到排序实际写入临时文件，并核对排序后的 128 行，包括空值。

PostgreSQL 18.6 通过 42 条相同的 SQL 检查及局部二进制输出和 COPY 对照。本库在两种实际旧目录升级后分别通过 53 条 SQL 检查及局部二进制输出和 COPY，覆盖旧数组列登记元素编号和登记数组编号两种情况。两种升级检查均包含提交和未提交修改的强制重启。测试程序的 SHA-256 为 `80586a33b6f488849fc8149b7ee9220a62591494483be92c180cb03e96450a10`。未改变表文件、系统目录或恢复日志格式。[升级用例](../tests/stored_record_array_evolution_protocol_e2e_test.py) · [查询耗时](performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

42 组相关回归通过，包括 34 组客户端测试和 8 组 C++ 测试。其中排序回归通过 117 项检查。[排序测试](../tests/typed_sort_spill_protocol_e2e_test.py)

<a id="stored-record-array-evolution-20261211"></a>
## 2026-12-11 · 数组里已保存的记录可以增删字段

共享用例先改变普通内层记录，再创建保存同一类型的数组。此时两处旧记录的字段顺序不同。随后删除并重加同名字段，再追加一项，核对数组和普通内层记录都保留未删除的值。用例还检查非 `1` 起始的二维数组、数组和记录交替嵌套、空数组、没有字段的记录、空元素、空字符串、带引号和反斜杠的 UTF-8 文本、另一个模式下的同名类型，以及直接返回数组的类型编号。[协议用例](../tests/stored_record_array_evolution_protocol_e2e_test.py) · [使用示例](MANUAL.md#change-record-array-fields)

本库在同一用例中核对保存点撤销、已提交与未提交修改的强制重启，变更前后逐字节比较表的数据文件，并读回改写过的长文本。初次局部二进制对照检查取出的单个记录及其字段，CSV 对照检查整列内容。索引、视图和域依赖仍有保护性拒绝。后续整列二进制结果的验证另见上文。[耗时对照](performance-report-2026-10-30.md#stored-record-array-evolution-cost-20261211)

PostgreSQL 18.6 通过 39 条 SQL 检查，最终调试构建在空目录和两个实际旧目录分别通过 50 条。旧程序分别是 `807ba5c3` 和 `4b68635e`，前者的旧数组列保留实际元素编号，后者已登记数组编号。新版拒绝超出历史范围的字段顺序，恢复正确定义后仍可正常读取。不支持倒回旧程序，实测旧程序直接查新目录时可能返回旧字段顺序或把内部标记当成内容。最终构建 SHA-256 为 `2ed4b961bb9803146c0b37df4f3ebb01efe4c8536b3c43225553699aa382303e`。

27 组相关回归通过，其中 22 组客户端测试、5 组 C++ 测试。数组解析的 69 项边界检查在优化构建与地址、未定义行为检查下均通过。另用 36,000 个输入比对原有的解析、单项读取及不改内容的整列遍历，比较下标、空项、内容和错误状态。手册示例实际返回 `7, NULL, NULL, NULL`。

还单独核对了 PostgreSQL 18.6 的索引情形。对数组元素为 `(n int, kept text)` 的列创建普通 B 树索引，数据依次是 `(1,z)`、`(2,a)`、`(3,m)`，每行一个元素。添加一个布尔字段后删除 `n`，PostgreSQL 接受修改，但索引文件编号未变。固定走索引时，`ORDER BY` 返回主键 `1,2,3`，禁用索引扫描后排序返回 `2,3,1`。重建该索引后，两种计划才一致。这是上述夹具的观察，不能推广到所有索引。支持这种修改前，必须确保本库的索引顺序与按现有字段重新排序一致。

<a id="array-item-scan-20261211"></a>
## 2026-12-11 · 不构造未被选中的数组元素

用上一版解析器对照了 36,000 组输入，包括 10,667 个合法数组和 25,333 个错误输入。完整解析的文字和边界一致，按下标返回的值、空项、位置和错误编号也一致。另用 52 项单元检查核对起始位置、最多六维、转义、越界和尾部损坏。文字里的零字节（与 SQL `NULL` 不同）在转义后也会被拒绝，修正了旧解析方式偶尔漏检的问题。[下标单元测试](../tests/sql_array_subscript_test.cpp)

在 PostgreSQL 18.6 和本库运行相同的存储记录数组测试，核对六维下标、选中元素的二进制输出及类型编号。本库另用老版本先写入数组再升级，核对旧目录中的类型登记和强制重启后的读取。数组边界测试和手册示例也通过。调试程序 SHA-256 为 `91d7583ec7a01f04192a5083e4dd12dfb3371060623029c83a69e80b3391968b`。[客户端测试](../tests/stored_record_array_subscript_protocol_e2e_test.py) · [使用示例](MANUAL.md#read-record-array-item) · [查询耗时](performance-report-2026-10-30.md#array-item-scan-cost-20261211)

相关回归复跑通过 23 项，包括 18 项客户端测试和 5 项 C++ 测试。首轮有一次测试服务未连上，单独重跑和完整复跑均通过。没有跳过或改宽任何预期结果。

<a id="indexed-array-rewrite-20261211"></a>
## 2026-12-11 · 更改带索引的数组列类型

旧版在普通表把 `integer[]` 改为 `bigint[]` 时可能返回 `XX001`。如先在同一事务里修改未参与转换的列的默认值，旧版反而可以成功。原因是首次写入目录时，旧代码可能拿新表文件与旧目录做核对。新版在改表前取得当前事务的目录，并在重建索引及重新写入记录前更新列声明。转换、索引更新和目录更新仍由同一事务提交或撤销。

与 PostgreSQL 18.6 对照通过三份测试。覆盖自定义下标、两维数组、空数组和空项，核对表列与索引列的类型编号、唯一索引拒绝重复、二进制数据的真实整数宽度。先改一列、第二列转换失败时，第一列也恢复原状。已用旧程序写入数据并切换新版，验证提交后强制重启仍保留新类型，未提交时强制重启会恢复旧类型和索引。[带索引的普通表](../tests/permanent_array_type_rewrite_protocol_e2e_test.py) · [数组边界](../tests/explicit_array_bounds_protocol_e2e_test.py) · [临时表与更多类型](../tests/alter_array_type_envelope_protocol_e2e_test.py)

本次相关回归中，13 项客户端测试和 4 项 C++ 测试通过。另两项 C++ 测试在旧构建上也失败，分别涉及直接调用存储接口改类型后删除表，以及测试中的数字语法。这里验证的是通过 SQL 修改列类型，未宣称修复这两条路径。调试程序 SHA-256 为 `76c647bf1e82a1fe8943b29b008bdc89bea25f8d37aa1f92821c71ce96429ead`。[使用示例](MANUAL.md#alter-indexed-array-type) · [实际耗时](performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

<a id="stored-record-array-subscript-20261211"></a>
## 2026-12-11 · 读取清单中某一项的字段

旧版在 `(parts[1]).kept` 上返回 `42804`。新版与 PostgreSQL 18.6 使用同一份客户端测试，核对两种同名类型、空数组、空元素、整条记录的字段都为空、下标不足或越界、两维数组、自定义起始下标、切片和从子查询读回。检查了内层记录、数组元素以及真实类型编号和二进制结果。[客户端测试](../tests/stored_record_array_subscript_protocol_e2e_test.py)

新建列用真实数组编号登记。用旧版写入再切换程序时，原目录仍保存原来的元素编号，读取层按真实目录关系识别该列。本库另外核对了事务更新撤销，以及强制重启前后的值和编号。手册示例原样执行通过，查询前后数据文件编号、长度和 SHA-256 一致。[使用示例](MANUAL.md#read-record-array-item) · [读取耗时](performance-report-2026-10-30.md#stored-record-array-subscript-cost-20261211)

当时 21 项相关测试通过 20 项，包括 15 项客户端测试和 5 项 C++ 测试。剩下一项关于把整数数组改成大整数数组，前后构建都出现同样的 `XX001`，后续五处失败结果也相同。该问题后来单独修复，原测试未放宽或移除。[后续验证](#indexed-array-rewrite-20261211)

本轮不包括改动已存数组项的字段定义、只查询 `parts[1]` 时所有执行路径都返回正确的类型编号、完整数组的二进制输出，或把数组展开成多行。调试程序 SHA-256 为 `d26e555c280c5c78cb1d5a1aeb3e643fa3c13338beb90be27c9b1f820cedad7b`。

<a id="stored-composite-nested-20261211"></a>
## 2026-12-11 · 增删多层记录里的字段

旧版能建立三层记录，但第一次删除已存内层字段再补同名项时返回 `0A000`。新版与 PostgreSQL 18.6 执行同一套查询、写入和导出。内外两层分别变化后，旧值留在原位置，同名新字段为空，另一个模式里的同名类型不受影响。测试核对嵌套更新、转义字符、二进制输出中的实际类型编号和字段数据，以及 CSV 导出。[客户端测试](../tests/stored_composite_nested_evolution_protocol_e2e_test.py)

在本库重跑时，分别用新版和上一个提交的程序写入初始数据。后者也预先写入同一类型直接存在表里时的两种旧布局。保存点撤销能恢复先前定义。提交后强制重启会读出新定义，未提交的字段删除和数据更新则一并撤销。另验证含数组或域的同一个外层类型不会因为另有一条可支持路径而放行。

变更前后，同一测试表的数据文件编号、长度和 SHA-256 不变。元数据中不可能的旧布局编号会报 `XX001`，恢复有效定义后读回正确的值。总共 1024 字节的多层记录可以在带内部标记的情况下写入并在强制重启后读回。手册示例原样执行通过，另有 22 项相关回归通过（15 项客户端测试和 7 项 C++ 测试）。调试程序 SHA-256 为 `e9aae620e8e12461e4ebdeaff7531e14bc751415c4f0bb326ed012dc99ba4871`。[使用示例](MANUAL.md#change-nested-composite) · [读取耗时](performance-report-2026-10-30.md#stored-composite-nested-cost-20261211)

<a id="stored-composite-drop-20261210"></a>
## 2026-12-10 · 删除旧字段后不读回旧值

旧版在首条删除并新增同名字段的语句上报 `0A000`。新版与 PostgreSQL 18.6 运行同一份测试，核对字段数未变时的新旧位置、两次形状变化后的旧行、新行、二进制类型编号和数据、`COPY` 导出、空字符串、带引号和反斜杠的文字，以及长度恰好为 1024 字节的新值。删光全部字段后，空记录与整个值为 `NULL` 仍有区别。[客户端测试](../tests/stored_composite_drop_protocol_e2e_test.py)

本库用上一个提交的程序先写入两种旧行，再升级运行同一测试。保存点撤销会同时恢复原字段和撤销新写入的行。提交并强制重启后，读回新定义；在未提交状态强制重启则找回原定义和数据。另验证 `COPY` 导入、删除表里的普通列后重建数据、再重启的组合路径。

两次删除各自在变更前后检查文件。每次的文件标识、长度和 SHA-256 均一致。另故意把元数据改成重用已删除的位置，或截断结尾，均得到 `XX001`。恢复有效定义后原行可以正常读回。21 项相关回归通过，包括 14 项客户端测试和 7 项 C++ 测试，手册示例原样执行通过。调试程序 SHA-256 为 `20c1ea3cb89497f85eb840a9548de1e4ea413fcc745b26695fa08e7ea2ca6f61`。[使用示例](MANUAL.md#drop-stored-composite) · [读取耗时](performance-report-2026-10-30.md#stored-composite-drop-cost-20261210)

<a id="stored-composite-append-20261210"></a>
## 2026-12-10 · 给已存数据追加字段

旧版对普通表直接使用的类型返回 `0A000`。新版与 PostgreSQL 18.6 运行同一测试。旧行追加两项后，再写入新行、改一个新字段并再次追加，核对原字段、空值、空字符串、较长文本、反斜杠和二进制中的实际字段编号。通过 `COPY` 导出也能看到补空后的值。用户不能用旧字段数或者两次修改之间从未存在的字段数写入新值。[客户端测试](../tests/stored_composite_append_protocol_e2e_test.py)

用旧版先写入记录，再启动新版，整套读取和恢复测试同样通过。追加前后在同一事务查询，保存点撤销后看回原定义。已提交的追加历经强制重启仍有效，未提交的追加在重启后不生效。另做文件核对，测试表的数据文件编号、长度和 SHA-256 在追加前后均不变。把目录改成只认可一个并未储存的旧字段数时，原行报 `XX001`，没有静默补空。

该版通过 20 项相关回归，包括 13 项客户端测试和 7 项 C++ 测试。调试程序 SHA-256 为 `329299eee7e2ce676c50dd1f8a528a8190f17e5f74f69eae1aec313a1cef299e`。手册示例原样执行通过。这次追加字段的验证不包括删除、带额外索引或相关视图的持久表，以及继承表、分区表和已存复合数组、域或嵌套值。[使用示例](MANUAL.md#append-stored-composite) · [读取耗时](performance-report-2026-10-30.md#stored-composite-append-cost-20261210) · [后来补做的字段删除测试](#stored-composite-drop-20261210)

<a id="composite-attribute-batch-20261210"></a>
## 2026-12-10 · 同一条命令里的多项字段修改

同一份客户端测试对照 PostgreSQL 18.6。旧版在首条合并修改上报 `42601`。新版一起新增、删除和修改字段时，检查带逗号的字段名、定点数精度、执行次序和实际字段编号。删掉再加同名同类型的字段，旧位置仍登记为已删除，新字段拿到新位置。还检查格式错误、未知类型、重复操作，以及改变已被表使用的字段类型时不会留下前一项修改。

测试检查二进制结果的字段顺序、类型编号和字节。失败的事务回滚到保存点以后恢复原定义。提交后强制重启可以读回新定义，未提交时强制重启则找回上一次提交的定义。[客户端测试](../tests/composite_attribute_batch_protocol_e2e_test.py) · [使用示例](MANUAL.md#batch-composite-attributes) · [耗时对照](performance-report-2026-10-30.md#composite-attribute-batch-cost-20261210)

在单独的 PostgreSQL 对照里，已存记录删掉备注又新增同名字段后，原备注不会出现在新字段，旧行的同名字段为空。不能用未存数据的测试代替这个验证，本库后来补做了已存行对照。[PostgreSQL `ALTER TYPE`](https://www.postgresql.org/docs/18/sql-altertype.html) · [已存行对照](#stored-composite-drop-20261210)

本库通过 19 项相关回归，包括 12 项客户端测试和 7 项 C++ 测试。手册示例原样执行通过。调试程序 SHA-256 为 `7a8dd7cdf97aa9be263b60c176409078bfcf38fa788271f923005a2a3f7940d1`。

<a id="composite-layout-ddl-20261210"></a>
## 2026-12-10 · 给已存数据的字段改名

旧版只要发现其他类型或列使用这组字段，就拒绝改字段名。新版与 PostgreSQL 18.6 通过同一套测试，核对普通表和嵌套字段改名、带点的引用名、视图原有输出列名、多层视图、展开字段的 `.*`，以及物化视图刷新。测试撤销一次改名，再提交另一次。强制重启后复查原值、视图列名、物化视图刷新、字段位置和类型编号。[客户端测试](../tests/composite_layout_ddl_protocol_e2e_test.py)

改变字段的数据类型时，直接使用、嵌套类型、数组和域的表列都会阻止受测修改，空表也算使用。只有其他类型引用且还没有表使用时，可以修改定义。测试也验证了创建零字段类型、删掉最后一个未存入表的字段、以后新增字段时不重用已删除的位置，以及文本和二进制中的零字段值不等于 `NULL`。

本库通过 18 项相关回归，包括 11 项客户端测试和 7 项 C++ 测试。手册改名示例原样执行通过。调试构建程序 SHA-256 为 `6013930ff00bbd1c6cacd6c6f08df7ebc9bb3cbcea60fde5f6b2415591cda7b2`。本轮不覆盖任意存储表达式、已经存入表的值增删字段、相关视图的所有结构变更，或给仍被引用的类型本身改名。这里支持的是字段改名及受测的依赖检查。[使用示例](MANUAL.md#rename-composite-attribute) · [变更耗时](performance-report-2026-10-30.md#composite-layout-ddl-cost-20261210)

<a id="named-record-input-20261210"></a>
## 2026-12-10 · 从 SQL 文本读入多字段值

旧版把受测的显式转换当作普通文本返回，写入也可能接受不合法的布尔字段。新版与 PostgreSQL 18.6 运行同一测试，核对直接文字、从表中读取的文本、`CAST` 和 `::`、嵌套字段、定点数舍入、带空项的整数数组、枚举、引号、反斜杠以及已移除字段。检查实际类型编号、二进制结果中每个字段的编号和字节，并区分整个值为空、单个字段为空和空字符串。[客户端测试](../tests/named_record_input_protocol_e2e_test.py)

错误检查覆盖短整数越界、备注过长、布尔值或枚举不合法、字段数不对以及括号后有多余文字。缺少后续字段时，先报已读字段的范围错误。客户端只发送 Parse 而不执行语句时，未声明类型的坏文字会报错，已声明为 `text` 的表达式则在真正转换时才检查。普通 `INSERT … VALUES` 和 `UPDATE` 也核对了无匹配行的错误、保存点撤销、强制重启后的记录和类型编号。

调试构建程序 SHA-256 为 `27b1318a44aca258b049a27190c84820c75fb64ec8a1400508e151630171f4db`。同一构建通过 12 组客户端和 5 组原生回归，手册中的例子也原样执行通过。独立的文本读取器核对了 136 项，包括先读哪一字段和怎样区分缺失、空字符串及转义字符。本轮是 SQL 文本输入，不包括客户端传入复合参数的二进制或文本格式、对象引用、枚举数组和域字段，也不会回头改写以往已经保存的内容。[手册示例](MANUAL.md#input-composite-text) · [查询耗时](performance-report-2026-10-30.md#named-record-input-cost-20261210)

<a id="composite-field-update-20261210"></a>
## 2026-12-10 · 单独修改一组值里的字段

旧版把 `UPDATE … SET info.note = …` 当成语法错误。新版和 PostgreSQL 18.6 通过同一份客户端测试，核对改一个字段、改嵌套字段、字段名带点、同一字段连续赋值、先改整组内部的一项再改它的子字段，以及反过来的赋值顺序。改为空字符串和改为 `NULL` 保持区别。整组为空时只填一个字段，不会给其他字段编造值。[客户端测试](../tests/composite_field_update_protocol_e2e_test.py)

两项取号表达式各执行一次且保持语句中的顺序，未匹配的行不取号。用两个字段互换值确认右侧读取的是修改前的一行。空结果也检查不存在的字段、错误的输入类型、过长的字符串和用于单个字段的 `DEFAULT` 报错。再用二进制 `RETURNING` 核对类型编号和每个字段的实际字节。一条会匹配两行的更新因其中一行的备注超长而失败，回到保存点后两行都保持原样。本库强制结束进程后，在同一目录重启，重新核对记录、表编号和类型编号。

调试构建的程序 SHA-256 为 `e0187904dbc4f482f7d3b97a07a04761a6fc642bed99aefafcb0666fd8ee5448`。同一程序通过 8 组客户端和 5 组原生回归，涵盖原有多字段列存取、重复更新目标、带点的列名、整列默认值、长字段局部读取和更新失败回滚。手册中的建表、写入、查询和更新示例也原样执行通过。这一轮是普通表的直接 `UPDATE`，不包括通过视图更新、`UPDATE … FROM`、数组下标组合、继承目标或带约束的复合域。[使用示例](MANUAL.md#update-composite-field) · [更新耗时](performance-report-2026-10-30.md#composite-field-update-cost-20261210)

<a id="stored-composite-values-20261210"></a>
## 2026-12-10 · 在普通表中保存和查询一组值

旧版可以写入这一列，但查询整列时会把类型报告成普通文本，不能用 `(info).id` 读取其中一个字段。新版与 PostgreSQL 18.6 运行同一份客户端测试，逐项核对类型编号、直接读取时的原表和列位置、结果文本、二进制字节、字段展开、比较和排序。测试涵盖空字符串、整组没有值、整组有值但每个字段为空、嵌套多字段值、带空项的整数数组，以及含空格、引号、反斜杠和非 ASCII 字符的备注。[客户端测试](../tests/stored_composite_protocol_e2e_test.py)

测试还会从更新和删除的 `RETURNING` 读取二进制结果，撤销保存点之后的更新，强制结束本库进程，并用同一个目录重启检查原值、表和类型编号。另用旧版程序实际写入一条已被旧逻辑删掉反斜杠的记录和一条仍保留反斜杠的记录。新版读回的是旧版实际保存的值，再写入新记录并重启后，两种记录仍能一起读回，不要求先改写表。旧版写入时已经丢失的字符无法找回。

调试构建的程序 SHA-256 为 `eae3427c3eef498d173d4b38cd29bcf91c5d8ca3595436942e9835ed041dc9ab`。同一构建通过 11 组客户端回归和 8 组原生回归。原生测试中原先预期删掉备注两端空格的一项首次失败，改为明确检查保留空格，并补测空字符串和整数越界后单独通过。手册中的四条 SQL 也在同一程序上原样执行通过。验证不覆盖任意值的文本或二进制输入、复合索引、依赖表仍存在时的完整类型变更，以及把数据库对象的名字作为字段存储后的身份恢复。[使用示例](MANUAL.md#store-composite-fields) · [查询耗时](performance-report-2026-10-30.md#stored-composite-read-cost-20261210)

<a id="composite-comparison-20261210"></a>
## 2026-12-10 · 比较和排序自定义多字段值

把商品编号与备注组在一起时，旧版会按显示文本判断，因此把 `2` 排在 `10` 后面。扩充后的同一测试在旧版有 32 项检查出现差异，在 PostgreSQL 18.6 和新版没有差异。测试核对六种普通比较运算、编号相同才比较下一列、没填与空字符串、已删除字段、不同字段类型和数量的报错。还检查了定点数、浮点特殊值、自定义域、枚举声明顺序、整数数组、系统类型编号和嵌套值。没有注册比较运算的 `json` 字段，只有比较走到该字段时才会报错。[客户端测试](../tests/composite_comparison_protocol_e2e_test.py)

客户端用文本和二进制收取布尔结果，带实际整数参数的函数结果也参与比较。两边的 `ROW` 即使第一列就能决定结果，内部两个取号表达式也各运行一次。普通排序在 64 kB 与 16 MB 下均返回相同的 192 行，另核对了低内存下的二进制结果和只取第一组并列项。对同一程序跟踪排序文件，64 kB 下创建并立即取消链接两个临时文件，16 MB 下没有打开此类文件。用保存点撤销新增字段，再提交并强制退出。本库重启后仍按新字段比较，类型编号不变。[使用示例](MANUAL.md#compare-composite-fields) · [耗时对照](performance-report-2026-10-30.md#composite-comparison-cost-20261210)

调试构建的程序 SHA-256 为 `541497a8f9e249c5b728de19c2034f7310d320224d39b5327fcbfc1ae44d8874`。同一程序通过 10 组客户端和 7 组原生回归，包括通用函数签名的 1,705 项检查，以及排序落盘、数组与复合值的前序用例。手册中的比较和排序示例也在此程序上原样执行通过。

上述结果不包括任意比较运算符、复合索引、分组排序和所有字段类型。直接构造的两组值若已删除的字段位置不同，`IS DISTINCT FROM` 还有差异。这一轮没有验证表列的存取，相关结果见[后续测试](#stored-composite-values-20261210)。

<a id="composite-list-expansion-20261210"></a>
## 2026-12-10 · 在 `VALUES` 和 `ROW` 里展开字段

旧版在 `VALUES ((ROW(1,2)).*), (3,4)` 上报错，因为它在展开前就比较了列数。新版与 PostgreSQL 18.6 对照，检查展开后的列数、错误顺序、各列的共同类型、空值，以及自定义类型中被删除的字段。零字段的一行仍是一行，客户端能读到零列的说明和数据。需要核对的列名、类型编号、长度限制、文本结果和二进制字节均由同一份测试明确检查。[客户端测试](../tests/composite_argument_expansion_protocol_e2e_test.py)

嵌套 `ROW` 展开后可以再指定外层类型，字段类型或长度限制不同时仍会转换。展开已准备好的参数或函数结果时，原参数位置和值不变。客户端只询问会返回哪些列时，不分配序列号码。保存点撤销新增字段后恢复原有列数。本库提交新增字段后强制退出，重启仍能查到新增列，原类型编号不变。写入用的 `INSERT … VALUES`、`RETURNING` 和普通函数参数列表中的展开不在此次范围。[使用示例](MANUAL.md#expand-fields-in-values-and-row) · [查询耗时](performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

调试构建的程序 SHA-256 为 `607f44a89fdb14714a9bdd5461dc70bea0ac6f8bf332f09cac351fd83fb74d21`。同一构建通过 14 组客户端回归和 7 组原生回归。原有自定义类型函数声明的 956 项客户端检查、通用函数签名的 1,705 项检查和普通 `VALUES` 查询子句的 143 项检查都通过。原生函数声明测试曾超过五分钟的时限，用同一构建的生产对象文件单独复跑后，570 项全部通过。

<a id="composite-expansion-20261210"></a>
## 2026-12-10 · 从函数或 `ROW` 展开查询结果

旧版在 `SELECT (ROW(7,'longer')::自定义类型).*` 上报错。新版与 PostgreSQL 18.6 通过同一套客户端检查，覆盖按名和按位置排序、`UNION ALL`、结合普通列读取、带参数的函数、从子查询或嵌套字段展开，以及带空格和点号的字段名。普通与二进制结果均检查列名、类型编号、长度限制、空值和数据。零字段的查询仍返回一行，向客户端发送的是零列描述，不是“不返回数据”。视图能保留展开后的列名，带双引号的 `"*"` 仍指同名字段。[客户端测试](../tests/composite_expansion_protocol_e2e_test.py)

询问结果列时不会调用函数。一次查询展开带计数的两字段函数，两个数据库都返回 `1` 和 `2`，证明实际调用两次。直接写两个取号表达式的 `ROW` 时，每项只运行一次。保存点撤销改名后恢复旧名，提交改名并强制退出后，本库仍按新名展开，类型编号不变。查询 `VALUES` 和 `ROW` 内部的展开见[后续验证](#composite-list-expansion-20261210)。[使用示例](MANUAL.md#expand-composite-fields) · [耗时对照](performance-report-2026-10-30.md#composite-expansion-cost-20261210)

测试使用的本库程序 SHA-256 为 `9a23b51bef3054da58e7649e6dffc680f481a69bb09e6ed96c3c21d1c9365ab5`。早期候选向查询字段的客户端错误地回复「不返回数据」，但实际会返回零列的一行。最终版本在语句和已绑定执行两种查询字段的方式中均返回零列描述。10 组客户端与 7 组原生回归全部通过，原有自定义类型函数的 956 项和通用函数签名的 1,705 项客户端检查也全部通过。

<a id="composite-field-read-20261210"></a>
## 2026-12-10 · 从自定义类型和 SQL 函数的结果读取单个字段

旧版会把 `(ROW(7,'typed'::text)).f2` 当成整行返回。新版与 PostgreSQL 18.6 运行同一套查询，检查无名 `ROW` 的字段、自定义类型的嵌套字段、SQL 函数的参数和结果，以及子查询和普通表中的读取。测试区分整个记录为空、字段为空和空字符串，也核对整数数组及取其中一个元素的值。客户端测试逐项比对列名、类型编号、长度、类型限制和二进制字节。只询问查询会返回什么类型时，不执行 `nextval`。[客户端回归](../tests/composite_field_protocol_e2e_test.py) · [原生回归](../tests/row_constructor_test.cpp)

另验证删除字段后剩余数据没有串位，双引号保留字段名大小写及名称中的空格、点号，保存点撤销新增、删除和改名后可用旧名读取，提交改名后用新名读取。本库强制结束后重新打开相同数据目录，仍能按新名读取并核对类型编号。旧目录中存错的带引号名称不会自动迁移。按字段写入、受依赖类型影响的变更及 PostgreSQL 的同名函数回退规则不在此次范围内。普通 `SELECT` 的 `.*` 展开见[后续验证](#composite-expansion-20261210)。[使用方法](MANUAL.md#read-composite-field) · [查询耗时](performance-report-2026-10-30.md#composite-field-cost-20261210)

独立验证还保留了一处求值差异。在新建的序列上执行 `SELECT (ROW(nextval('s'),nextval('s'))).f1`，两库都返回 `1`。随后查询 `currval('s')`，本库返回 `2`，PostgreSQL 18.6 返回 `1`，因为它没有求值未选中的第二项。

同一调试构建通过九组客户端和七组原生回归。原有自定义类型函数用例的 956 项客户端检查和 570 项原生检查均通过。受测程序的 SHA-256 为 `f57d8ee2774a2a65e8ba7779c5e333f0daf3fad13bd79408a95aa9383d17629e`。

<a id="named-row-values-20261210"></a>
## 2026-12-10 · 自定义多字段值的构造、传递和读取

PostgreSQL 18.6 和新版通过同一份客户端检查。旧版在第一条非空 `ROW(...)::类型` 查询上返回 `42846`，新版按目录中有效字段的顺序转换，核对字段长度限制、嵌套类型、空值、空字符串和引号。删除过的字段不占位置。故意给错字段类型或数量时仍返回错误，查询无效的分支也不能漏掉字段数量错误。[协议测试](../tests/composite_row_value_protocol_e2e_test.py)

用普通查询和二进制查询检查结果类型编号及每个字段的实际字节。驱动在读取结果前询问列的类型时，不能把复合类型标成 `text`，也不能提前调用 `nextval`。SQL 函数把传入的真实字段原样返回，PL/pgSQL 函数也能构造并返回受测的复合值。另核对同结构的不同类型不会选错函数。保存点撤销字段修改后，原字段仍能读取。强制结束并冷启动后，类型编号不变，函数仍返回相同字段和二进制内容。后续补上的字段读取见[最新验证](#composite-field-read-20261210)。[使用方法](MANUAL.md#composite-function-declaration) · [查询耗时](performance-report-2026-10-30.md#named-row-value-cost-20261210)

同一调试构建通过 15 组相关原生和协议测试，包括原有 956 项自定义类型函数声明检查。原生测试另确认，即使函数调用方释放参数，准备好的查询仍保留原始字段。同一个参数的重复引用不会复制出新的参数位置。原来从协议传入的普通值保持原路径。[原生回归](../tests/row_constructor_test.cpp) · [原有函数声明检查](../tests/custom_scalar_routine_declaration_protocol_e2e_test.py)

<a id="composite-type-catalog-20261210"></a>
## 2026-12-10 · 函数可以声明独立定义的复合类型

旧版建立了字段文件，却没有登记对应的类型编号，导致函数声明报 `42704`。新测试分别读三张系统目录，核对类型、无数据文件的关系、数组编号和字段属性。在 `ALTER TYPE` 后，未删除的字段保留原序号，新增字段不会接替已删除的序号。失败的建类型语句不会占用名称，保存点内新增的字段在回滚后也不会留下。独立的类型目录检查和 332 项命名空间协议检查都与 PostgreSQL 18.6 对照通过。[目录协议测试](../tests/composite_type_catalog_protocol_e2e_test.py) · [命名空间测试](../tests/composite_namespace_owner_protocol_e2e_test.py)

本库另做了提交后强制结束和冷启动，确认改名后的类型和数组编号未变，函数仍能用对应类型的空值调用。`DROP TYPE` 会拒绝仍被函数引用的类型，受测的 `CASCADE` 同时删除该函数和类型的目录记录。新建同名类型得到新编号。回滚 `DROP SCHEMA` 会恢复同一架构内的类型和函数，跨架构的函数仍依赖该类型时，`DROP SCHEMA ... CASCADE` 会拒绝删除。当时用 `ROW(7,'hi')::value_probe` 构造非空复合值仍返回 `42846`，后续复测见[多字段值构造](#named-row-values-20261210)。[执行方法](MANUAL.md#composite-function-declaration) · [耗时对照](performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

原有自定义类型函数协议的 956 项全部通过，PostgreSQL 18.6 也通过同一份测试。旧版的 162 个差异不再出现。16 个相关调试测试入口均有通过结果，其中 570 项原生测试第一次复验读错目录路径，更正路径后用同一二进制复跑通过。该原生测试也确认有明确归属的旧字段文件可以在首次声明函数时登记，字段编号和类型编号确实写入目录。[原有协议测试](../tests/custom_scalar_routine_declaration_protocol_e2e_test.py) · [原生测试](../tests/custom_scalar_routine_declaration_test.cpp)

<a id="type-routine-images-20261210"></a>
## 2026-12-10 · 省去重复整理，仍能保存类型和函数的变化

原生测试确认，多次保存未变化的类型和函数不会替换文件。创建、修改和删除后，另一份目录可以刷新到最新版本。如果本地还有未保存的修改，就不能覆盖另一份目录已经保存的版本。测试也通过原生接口直接修改同一条已借出的记录两次，确认两次都能保存。删除目录文件后，仍可以重新生成并冷读。[原生回归](../tests/catalog_clean_publication_test.cpp)

客户端在保存点里替换函数并创建类型，再撤销这两处改动。提交另一版函数后强制结束数据库进程。冷启动后核对了类型和函数的编号、撤销的类型没有出现，以及函数实际返回的是提交后的值 `3`。[耗时对照](performance-report-2026-10-30.md#type-routine-image-cost-20261210)

20 组相关原生和协议测试通过。另用同一份自定义类型函数协议测试完整复查 `e8721695` 与 `c67cd872`。两版各跑完 956 项，失败的 162 项逐一相同，均为 `42704`（找不到类型）。这批优化没有修复复合类型用作函数参数或返回值的已有问题。[自定义类型函数回归](../tests/custom_scalar_routine_declaration_protocol_e2e_test.py)

`-O2` 构建在首轮通过 19 组回归，另有一组未能连接测试服务。用同一二进制单独复跑，目录检查 104 项全部通过。强制退出后，重启核对了已提交的类型、函数和编号。更早与本版都仍会在受测的复合类型参数用例报 `42704`，这项问题由后续版本修复。优化构建的 SHA-256 为 `dac7c28d6cd1e1f572617187ae4c4833d96c5fd14ac8d8aa89890b89e8786300`。

<a id="oid-counter-receipt-20261210"></a>
## 2026-12-10 · 跳过编号文件的重复写入

原生测试对比了新旧编号分配器。同一个文件的编号和文件状态都没变时，旧版重写文件，新版保留原修改时间。将文件换回同样长度的旧内容，或原地覆盖后把修改时间调回去，新版仍能识别变化并修正文件。保存失败后可以重试。另一个连接分配编号后，旧连接保存时也会用较新的编号，空闲编号清单仍按原规则保存。[原生回归](../tests/oid_rewind_identity_test.cpp)

实测客户端先建表，再用保存点撤销一次建表，然后提交后续的建表和列修改。强制退出并冷启动后，保留的表编号和行值不变，撤销的表没有出现，新建的表没有用到撤销掉的编号。这个结果不表示兼容 PostgreSQL 的整套编号分配及备份还原规则。[文件访问次数](performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

调试构建通过 28 组相关回归，覆盖保存点、目录保存失败、索引换代恢复和两阶段事务。编号分配器也用 `-O2` 单独编译复验，文件被替换、重试及空闲编号保存的检查均通过。

完整 `-O2` 构建也通过 28 组相关回归和一次 SQL 强制退出恢复。重启后核对了受测的对象编号、撤销的对象和原有行值。该构建的 SHA-256 为 `2a02aac1c3848a05d2cf8a01860fb1fd44307178096f712d88de76886dcfe9a5`。[重复写入和耗时](performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

<a id="reindex-publication-writes-20261210"></a>
## 2026-12-10 · 替换索引文件时，其他表仍可读写

把重建线程暂停在写入换盘恢复记录并同步磁盘的位置。在暂停尚未解除时，另一条连接能在普通表和有 BRIN 索引的表上执行查询、新增、更新和删除。已经开始写 BRIN 表的事务也能提交或撤销。旧版 `1bb4e2ee` 在同一暂停点会让新写入超过 200 毫秒锁等待上限，已有事务则等到同步恢复后才能结束。目标表读写仍会等待。[原生回归](../tests/reindex_atomicity_test.cpp) · [性能对照](performance-report-2026-10-30.md#reindex-publication-cost-20261210)

另给 BRIN 表加入虚拟列。这类维护仍需要先取得更宽的保护，提交和撤销均等待恢复记录同步完成后成功，结果核对无误。目录回归验证本来不必写盘的系统目录可直接通过检查，有待写的定义或对象编号仍必须等待。文件锁测试验证，同一文件即使用不同路径拼法也不能同时替换。[目录回归](../tests/catalog_persistence_failure_test.cpp) · [文件锁回归](../tests/database_metadata_generation_test.cpp)

同一调试构建通过 20 组相关回归，包含 12 个索引换代恢复场景。首次并行运行有 4 组协议测试在连接前失败，使用同一二进制逐个复跑均通过。强制重启后的已准备事务提交和撤销也通过复验。[进程恢复回归](../tests/reindex_access_methods_recovery_test.cpp)

`-O2` 构建复跑 20 组相关回归通过。暂停换文件并同步恢复记录时，普通表和 BRIN 表的新写入仍可完成，已有 BRIN 写入也能提交和撤销。目标表仍会等待，带虚拟列的对照仍等同步恢复后完成。复测程序的 SHA-256 为 `f68184b7b17e51125567df396da4bba5f0e8ed89688f9c3f88833ce4ee3b7222`。

<a id="reindex-other-table-writes-20261210"></a>
## 2026-12-10 · 生成新索引时，其他表仍可写入

旧版只要同库另一张表有未提交的写入，重建就可能耗尽 200 毫秒的锁等待限额。新版和 PostgreSQL 18.6 的对应测试均能成功重建。目标表正被写入时，两者仍然等待，超过限额均返回 `55P03`。

另把重建线程暂停在同步新索引文件的位置，确保写入与重建确实重叠。更早版本对其他两张表的插入也返回 `55P03`。本轮版本已能在一张普通表和一张有 BRIN 索引的表上分别完成插入、更新和删除，目标表的读写仍等待。随后也放宽了[最后替换文件时的锁范围](#reindex-publication-writes-20261210)。

在原生回归中，重建前后核对实际索引文件。如果临时索引生成期间有人修改相关定义，新版拒绝替换旧文件。取消重建也不改变旧文件，且不遗留临时索引。事务内重建、带表达式或条件的索引、分区索引、目标表读取不在这次放宽范围内。[原生回归](../tests/reindex_atomicity_test.cpp) · [耗时与测试口径](performance-report-2026-10-30.md#reindex-other-table-cost-20261210)

调试构建通过 15 组客户端协议和原生回归，包括索引文件换代的 12 个恢复场景。另在强制重启后复验目标表的已准备事务可以提交或撤销，重建随之完成。[进程恢复回归](../tests/reindex_access_methods_recovery_test.cpp)

优化构建也通过相同的 15 组回归，以及重启后提交和撤销已准备事务的独立检查。暂停新索引文件同步时，其他表仍能完成写入。这个版本在最后替换文件时仍会让另一张 BRIN 表的事务等待，后续版本才修正了这一步。受测程序的 SHA-256 为 `bf71dd93301891b5bbcdc36b60b9407a7fff3bc5f7b6b41626fd3a2afc6801b9`。[两版耗时](performance-report-2026-10-30.md#reindex-other-table-cost-20261210)

<a id="reindex-prepared-wait-20261210"></a>
## 2026-12-10 · 重建索引等待时，已准备好的事务仍能结束

目标表含普通 B-tree 和 BRIN 索引。第一条连接插入记录并执行 `PREPARE TRANSACTION`，第二条连接发起重建。确认重建进入等待后，第一条连接分别尝试 `COMMIT PREPARED` 和 `ROLLBACK PREPARED`。旧版两种决定都返回 `58030`。新版和 PostgreSQL 18.6 都先完成这笔事务，再完成重建。提交后能查询到新记录，撤销后查不到。原生回归还检查准备阶段的标记、决定后的标记清理、索引实际换代和同表索引内容。[原生回归](../tests/reindex_atomicity_test.cpp) · [PostgreSQL 的取锁顺序](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/indexcmds.c#L2753-L2843)

另在事务准备后强制退出并冷启动，再做同样的等待、提交和撤销验证，两种结果均正确。调试构建和 `7cec3fba` 的 `-O2` 构建各通过 15 组相关回归，包含索引换代的 12 个恢复场景，其中 9 个实际强制退出。优化构建也复查了强制重启后的准备事务提交和撤销。[恢复回归](../tests/reindex_access_methods_recovery_test.cpp) · [无竞争耗时复测](performance-report-2026-10-30.md#reindex-prepared-wait-cost-20261210)

当时另设 200 毫秒的锁等待上限。其他表的写入事务保持打开时，本库重建原先返回 `55P03`，而 PostgreSQL 18.6 的重建可以执行。目标表正被写入时，两库均返回 `55P03`。随后的修改已放宽部分锁的范围，见[其他表写入测试](#reindex-other-table-writes-20261210)。

<a id="standalone-reindex-recovery-20261210"></a>
## 2026-12-10 · 不备份整库的单索引重建仍可恢复

在真实索引换代过程中，分别于 BRIN 旧文件移走后、新文件上位后，以及 B-tree 恢复计划同步后强制退出。每次只产生一条针对所选索引的换代记录，没有整库备份。另将带条件的索引在恢复计划同步后强制退出，确认这个对照仍有事务备份。所有这些场景在冷启动后核对了 96 行、行位置、索引内容及目录定义。恢复测试总计 12 个场景、9 次真实强制退出。旧版在同一 BRIN 退出点出现了整库备份，因而未通过新断言。

客户端测试另确认，事务内或同一请求中的后续失败仍可撤销重建，单条带条件或表达式的索引重建仍可执行。最终调试构建通过 14 组相关协议与原生回归，其中恢复用例独立复跑通过。首次冷启动对照误拿建部分索引之前的目录作预期，修正为该索引已经提交后的目录后复跑，生产程序未改。[协议测试](../tests/reindex_index_protocol_e2e_test.py) · [进程恢复测试](../tests/reindex_access_methods_recovery_test.cpp)

优化构建 `b431948e` 也通过同样 14 组回归，包括进程强制结束后的索引和事务恢复。[优化构建耗时对照](performance-report-2026-10-30.md#standalone-reindex-cost-20261210)

<a id="reindex-single-target-20261210"></a>
## 2026-12-10 · 按名称重建单个索引

旧版只能重建整张表的索引，按名称重建普通、主键和 BRIN 索引时均返回 `XX000`。新版本在客户端协议测试中重建了指定的主键、普通 B-tree、复合 B-tree、Hash 和 BRIN 索引。测试直接检查实际文件的编号和内容，目标文件换代，同表其他索引和另一架构的同名索引保持不变。带引号的名称、按搜索路径找同名索引、指定架构、找不到索引或误传表名也有检查。

扩展协议也能重建指定的复合索引。测试另核对保存点前后的完整行值和空值，验证写入事务持锁时重建会等待，达到锁等待时限后返回 `55P03`。删去测试库里的 BRIN 文件后，可以仅重建该文件，强制重启后核对文件及查询结果。PostgreSQL 18.6 的对应测试直接核对索引对象编号不变、只有目标文件编号变化。这验证了目标选择和受测的提交、回滚行为，不表示两库持有相同范围的锁。[回归测试](../tests/reindex_index_protocol_e2e_test.py) · [使用方法](MANUAL.md#rebuild-one-index)

扩充测试另对 Bloom、全文、GIN、GiST 和 SP-GiST 分别重建并核对同表文件未变化。事务内修改数据后，重建一个 GIN 索引不会提前删除仍需保护其他索引的恢复标记，回滚后再次核对完整行。调试构建和优化构建各通过 14 组相关协议与原生回归。[耗时和工作量](performance-report-2026-10-30.md#reindex-single-target-cost-20261210)

<a id="wal-tail-stat-checks-20261202"></a>
## 2026-12-02 · 日志末段被更换时，重新核对记录链

以同一份 C++ 测试对照改动前后的日志模块。原有的 253 项检查两版都通过，覆盖跨日志文件、短写、写满、同步失败、损坏的末尾以及另一个进程先写入的情况。另加两项同长度文件更换测试，旧版两项都失败，新版共 255 项全部通过。

用两条记录生成一个 96 字节的替换文件，新旧文件最后一条记录的起始位置分别是 48 和 32。新版按实际文件重建记录之间的链接，不沿用旧文件的同步位置，追加后能重新打开并回读整条链。第二项改坏同长度替换文件的最后一个字节，验证首次追加和重试均失败，原先打开的文件和替换文件都没有被写坏。仅验证此受控场景，不表示支持在运行中人工替换日志。[原生回归](../tests/wal_append_failure_test.cpp) · [文件访问次数和耗时](performance-report-2026-10-30.md#wal-tail-stat-cost-20261202)

插入、更新和删除的故障测试还在日志末尾加入一个坏字节。旧版虽然返回写入失败，却把撤销记录追加到了坏字节之后。新版保持原有日志字节不变，日志损坏时拒绝提交和回滚，并保留原事务。测试去掉自己加入的一个字节后，重试回滚成功。重新打开日志，确认原事务只留下一个有效撤销记录，同时核对数据和索引。最终 CMake 调试和优化构建各通过 18 组相关回归，其中包括这三组故障测试、归档和强制重启。故障注入里的截断是恢复测试初始条件，不是处理生产日志损坏的操作步骤。[插入](../tests/insert_wal_failure_test.cpp) · [更新](../tests/update_wal_failure_test.cpp) · [删除](../tests/delete_wal_failure_test.cpp)

<a id="specialized-index-directory-20261202"></a>
## 2026-12-02 · 批量写入仍按原规则维护特殊索引

两个调试构建各通过 32 项客户端检查，覆盖用 BRIN 索引查找行、插入与修改的二进制返回值、其他连接的可见范围、保存点和强制重启。测试直接检查实际的恢复标记。在事务中写入后标记存在，提交、撤销或重启恢复后清除，整行数据保持正确。另在第二条记录的逐行触发器内创建索引，确认本批会写恢复标记，回到保存点会同时撤销数据和索引。[客户端回归](../tests/specialized_index_batch_protocol_e2e_test.py)

独立的 C++ 测试检查同一数据库的重入、其他线程竞争以及不同数据库各自的元数据写入。只要仍有写入者，就不使用先前的空目录结果。PostgreSQL 18.6 通过 21 项对应 SQL 检查，不使用本库的磁盘标记或触发器内索引创建方式。[并发检查](../tests/database_metadata_generation_test.cpp) · [目录读取次数](performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

调试构建和正常 CMake 优化构建均通过 18 组相关回归（含上面的专项测试）。旧的索引重建测试要求写入事务尚未结束时就能完成重建，改动前后各单独复跑两次，均在这个断言失败。新断言要求观察到重建线程正在等写入事务，再分别检查插入和删除提交、撤销后的主键、普通索引和复合索引。两个调试构建均通过。PostgreSQL 18.6 的四个对应场景中，`pg_locks` 显示重建请求在等待表的 `ShareLock`，写入事务结束后才完成，结果与预期一致。这里只对照写入等待，没有验证两库对读取使用相同的锁。[本库回归](../tests/reindex_atomicity_test.cpp) · [PostgreSQL 的 REINDEX 说明](https://www.postgresql.org/docs/18/sql-reindex.html)

<a id="empty-publication-insert-20261202"></a>
## 2026-12-02 · 批量写入不会漏记新开启的复制

改动前后两个调试构建各通过 61 项检查。无发布规则时预览没有改动。逐行触发器在批内建立规则时，后续记录会进入预览。回到保存点会撤销规则和写入。另让一个连接的批量插入等在主键上，在等待期间提交另一条连接先前建立的发布规则。预览包含之后重新检查规则的行，不补记此前已经检查过的行。只禁用提交时的更新通知的诊断构建漏掉了编号 13，原断言失败。[客户端回归](../tests/empty_publication_insert_protocol_e2e_test.py)

有一份尚未提交的规则日志时，也核对了 `COMMIT PREPARED` 前后该批记录的预览。强制重启后原预览槽按已有规则失效，已提交的规则和行仍在，新槽能收到随后新增的完整记录。损坏的规则文件仍返回 `58030`，没有留下这次写入的行。调试构建通过 16 组相关回归，正常 CMake 优化构建通过 17 组。PostgreSQL 18.6 通过 12 项共同检查，不执行本库专用的预览命令。[性能对照](performance-report-2026-10-30.md#empty-publication-insert-cost-20261202)

<a id="update-bloom-definition-batch-20261201"></a>
## 2026-12-01 · 批量修改仍使用正确的 Bloom 索引值

普通更新核对全行的二进制结果、SQL 空值、文字 `NULL`、空字符串、长备注、其他连接在提交前看到的行、保存点以及强制重启。另在第二条记录的 `BEFORE` 触发器内创建索引。旧程序返回了正确的三条行值，但索引文件多留一项旧键 `during`。新程序只保留三个正确的索引条目。随后在批内删除索引，撤销后再强制重启，索引和原值均恢复。也核对批内创建索引后撤销，旧数据恢复且新索引不再存在。[回归测试](../tests/update_bloom_batch_protocol_e2e_test.py)

本库调试构建通过了 39 项检查。PostgreSQL 18.6 用普通索引通过 23 项共享用例，其中另一条连接试图删除正在使用的索引时，会在等待超时后收到 `55P03`。另外 6 项 PostgreSQL 独立检查确认，同类触发器试图在当前表上新建索引会报 `55006`，此前更新的行也会撤销。这是两库的行为差别，本次修复的是本库已经允许的索引操作，未改变 PostgreSQL 兼容范围。[PostgreSQL 索引创建源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/indexcmds.c#L715-L720) · [文件访问次数](performance-report-2026-10-30.md#update-bloom-definition-cost-20261201)

调试构建和正式 CMake 优化构建均通过了包含上述专项在内的 35 组针对性测试，覆盖触发器报错后的撤销、更新时保留长字段、计算列索引、索引重建和 COPY。未运行全仓测试。

<a id="insert-bloom-definition-batch-20261201"></a>
## 2026-12-01 · 批量插入仍使用当前的 Bloom 索引定义

改动前后两个调试构建各通过 50 项客户端检查，核对二进制行值、空值与文字 `NULL`、另一条连接的可见范围、保存点撤销和两次强制重启。写入尚未提交时，另一条连接创建索引会等到超时，提交后可正常创建。测试另外读取实际索引文件，核对校验和、键、每个键对应的条目数及行位置不重复。索引创建、删除、重建、改列名和改表名后都使用当前定义。[回归测试](../tests/insert_bloom_batch_protocol_e2e_test.py) · [定义读取次数](performance-report-2026-10-30.md#insert-bloom-definition-cost-20261201)

逐行触发器在第二条记录前创建或删除索引，验证同一批内后续记录不会沿用旧定义。撤销删除索引的那批写入后，原索引和原数据都恢复。PostgreSQL 18.6 用普通索引通过 40 项共同 SQL 检查，不用本库的 Bloom 文件和触发器改索引行为，也不跑本库的强制重启步骤。此项减少定义读取，不改变索引格式或补齐 PostgreSQL 的 Bloom 扩展功能。

调试构建和正式 CMake 优化构建在 30 组针对性测试里各有 29 组通过。另一组主动移走 Hash 索引文件，期望主键查询仍返回一行，改动前后均在同一句查询收到 `XX001`，未跑到该测试的 Bloom 段。保留失败，不计入通过数。[缺失索引测试](../tests/missing_memory_index_protocol_e2e_test.py)

<a id="delete-shared-page-recovery-20261201"></a>
## 2026-12-01 · 按页读取仍返回正确的删除记录

相同的 64 行夹具分别测试无外键引用和有外键引用的情况，核对空值、文字 `NULL`、空字符串、长备注和二进制返回值。按页读取不改变保存点恢复或外键动作的规则。PostgreSQL 18.6 对应的 34 项删除检查和 116 项外键检查通过。[删除和重启测试](../tests/delete_page_batch_recovery_protocol_e2e_test.py) · [外键和重启测试](../tests/incoming_foreign_key_discovery_protocol_e2e_test.py) · [数据页取用次数](performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

本库调试构建通过了 33 项删除与强制重启检查和 116 项外键检查，也通过写两处日志失败、恢复原行和索引、行锁超时、死锁及回到保存点后的解锁测试。正常 CMake 优化构建随后通过 23 组针对性测试。未运行全仓测试。

<a id="nested-insert-trigger-change-set-20261201"></a>
## 2026-12-01 · 删除后自动归档，两层触发器各读自己的记录

本库调试构建与 PostgreSQL 18.6 各通过 47 项检查。删除触发器把四条带长备注、空值、空字符串和文字 `NULL` 的记录写入归档表。归档表的两次逐行调用和一次逐语句调用都读到本批四条记录，零行归档也运行逐语句触发器。核对两层触发顺序、同名真实表、二进制值、保存点撤销和本库的强制重启。归档触发器出错时，删除、归档和记录表里的副作用一起撤销。[客户端测试](../tests/trigger_nested_insert_transition_protocol_e2e_test.py) · [文件打开次数](performance-report-2026-10-30.md#nested-insert-trigger-reads-20261201)

另通过 18 组客户端回归及四个 C++ 测试。正常 CMake 优化构建随后通过这一批 23 组测试。此批没有改变既有来源计划的打开或关闭方式，也没有验证分区和视图归档表。

<a id="insert-update-trigger-change-sets-20261201"></a>
## 2026-12-01 · 核对整批插入和更新的记录

该版调试构建与 PostgreSQL 18.6 分别通过 181 项专项检查。普通单表更新和 `ONLY` 分别为 44、47 项，插入为 52 项，直接和继承表的计算列分别为 18、20 项。检查命令结果、真实空值、长文本、二进制行值、前后记录、同名真实表和触发顺序。[更新测试](../tests/trigger_update_transition_protocol_e2e_test.py) · [插入测试](../tests/trigger_insert_transition_protocol_e2e_test.py) · [计算列测试](../tests/trigger_transition_generated_protocol_e2e_test.py)

含返回值的更新和插入测试覆盖了真正改动零行、明细记录、函数报错后回到保存点、撤销所有副作用，以及本库强制重启后的提交结果。插入另核对来源查询在 `BEFORE` 之后运行，整批里不会出现因 `DO NOTHING` 跳过的行。计算列对照确认在整批记录中不重新计算虚拟列，查询真实表或用 `RETURNING` 时仍返回公式结果。正常 CMake 优化构建随后通过 35 组针对性测试。[用法和限制](compatibility-contract.md#trigger-change-sets-20261201) · [定义读取次数](performance-report-2026-10-30.md#insert-trigger-metadata-20261201)

<a id="trigger-change-sets-20261201"></a>
## 2026-12-01 · 在触发器中核对整批删除的记录

在本库的调试构建中，普通删除和 `ONLY` 分别通过 23 和 27 项检查，核对了零行删除、触发顺序、二进制返回值、撤销和强制重启。[单表和 ONLY 测试](../tests/trigger_delete_statement_protocol_e2e_test.py)

逐行和逐语句触发器同时启用时，单表和继承表的 23、25 项检查覆盖了共同读取一批记录、未通过 `WHEN` 的行仍包含在结果中、事务撤销和已提交记录在重启后仍正确。另一个 C++ 测试直接核对了逐行与逐语句触发器使用的是同一个行集。继承表的 `OLD TABLE`、`NEW TABLE` 两种声明顺序各通过 29 项，核对列顺序不同的子表、真实空值、空字符串、文字 `NULL` 及重启后的行值。[逐行测试](../tests/trigger_delete_row_transition_protocol_e2e_test.py) · [共享记录测试](../tests/inherited_table_write_triggers_test.cpp) · [继承表测试](../tests/inherited_trigger_transition_protocol_e2e_test.py)

PostgreSQL 18.6 与本库都通过了 27 项同名表检查、100 项读写和加锁检查，以及 31 项定义检查。在旧构建中，`MERGE INTO` 用同名普通表替代了本应只读的行集。新构建拒绝该写入，名称显式带 `public` 时仍能修改真实表。函数调用的另一个普通函数也仍读取真实表。旧构建曾允许 `BEFORE DELETE` 声明行集，新构建在创建时拒绝，并核对错误后的保存点恢复。[同名表测试](../tests/trigger_transition_alias_scope_protocol_e2e_test.py) · [MERGE 和加锁测试](../tests/trigger_transition_statement_boundaries_protocol_e2e_test.py) · [定义测试](../tests/trigger_transition_definition_protocol_e2e_test.py)

六个正式测试在该版调试构建共通过 314 项检查，PostgreSQL 18.6 共通过 309 项。正常 CMake 优化构建另通过这批客户端用例和两个 C++ 测试。两库按各自当前支持的写法声明函数返回类型，PostgreSQL 不执行本库的强制重启步骤。本库还通过 11 组既有客户端回归，并用客户端执行了手册中的例子，核对文本和二进制结果。未运行全仓测试。该版尚未处理普通单表插入、更新在改动零行时的逐语句触发器，后续测试见上节。[兼容说明](compatibility-contract.md#trigger-change-sets-20261201) · [删除耗时](performance-report-2026-10-30.md#delete-trigger-change-set-cost-20261201)

<a id="incoming-foreign-key-tables-20261201"></a>
## 2026-12-01 · 改表前后，删除和改号都使用当前外键

同一组 116 项对照在旧版、本次优化构建及 PostgreSQL 18.6 均通过。测试在总表和各个子表中分散记录，加入无关表、引用指定子表的外键、自引用和两条客户端连接。核对了阻止写入的错误码、实际改号和删除行、二进制返回值、级联更新、级联删除、置空，以及另外一条连接在提交前仍能看到的值。[客户端与恢复测试](../tests/incoming_foreign_key_discovery_protocol_e2e_test.py)

同一事务先做一次删除并撤销，再把外键改名。改名后限制仍有效。删除并以同名重建成另外的规则后，马上能级联改号并在删除时置空，不需要重新连接。回到保存点后恢复原外键和原有数据。再提交新规则并强制重启本库，规则和行值依然正确。PostgreSQL 对照只核对同一批 SQL，不使用本库的强制重启步骤。另有并发改表等待的既有差异，本次未改动数据库级改表锁。[外键规则](compatibility-contract.md) · [性能对照](performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

优化构建通过了 21 组客户端测试和 20 个 C++ 测试，其中包括复合键、不同连接的写入可见性、空字符串、回滚以及日志写入失败。正常 CMake 目标链接出的程序与受测程序完全相同。未运行全仓测试。

<a id="inherited-delete-trigger-when-20261201"></a>
## 2026-12-01 · 删除子表记录时，触发器能分清空值和文字

在总表和列顺序不同的子表里放了四条记录。对照 PostgreSQL 18.6 的 75 项检查核对了真正的空值、文字 `NULL`、与字段名相同的文字、空字符串和 `CASE`。按序列号核对每行在删除后立即判断 `AFTER` 条件，通过条件的函数在整条语句结束时执行。旧版只留下三条审计记录，正确结果是四条。子表某行的条件除零后，回到保存点会恢复四条订单，并撤销触发器插入的记录。[客户端对照](../tests/inherited_delete_trigger_condition_protocol_e2e_test.py) · [实际函数执行顺序](../tests/inherited_table_write_trigger_order_test.cpp)

优化构建另通过既有的触发器顺序、事务、返回行、外键动作及写日志失败等针对性测试。该次构建共跑了 16 组客户端测试和 15 个 C++ 测试，没有运行全仓测试。CMake 链接得到的程序与测试程序逐字节相同，并实际执行了手册中的例子。回归中本库使用当前支持的整数返回函数，PostgreSQL 使用 `RETURNS trigger`。本次不改变单表和 `ONLY` 路径，也不覆盖用 `BEFORE` 函数返回空值来跳过删除的能力或外键动作与用户触发器的完整先后顺序。[普通继承表测试](#inherited-table-writes-20261201) · [相同工作量的耗时](performance-report-2026-10-30.md#inherited-delete-trigger-when-cost-20261201)

<a id="heap-delete-page-batch-20261201"></a>
## 2026-12-01 · 删除一批记录时合并同一页的日志

在普通表的三个数据页上分别放入 6、6 和 3 行。旧版分别为这三页写了 6、6 和 3 条改动后的页记录，新版每页只写一条。测试从真实恢复日志逐条读取并核对页号，检查了删除返回的 15 行、回到保存点之后的行值和主键位置。[恢复日志测试](../tests/delete_page_batch_test.cpp)

分别让第一次写入改动前的页、第一次写入改动后的页，以及已经有一页改动后写下一页的日志失败。三种情况都保留了原始数据和主键索引，失败语句没有把部分结果留给调用方。已经写入较早页的操作也能撤销。

另一测试把 36 条带长备注、空值和文字 `NULL` 的记录分散在两张有索引的表里，删除其中 24 条。使用两条连接核对了二进制返回值、其他连接的可见范围和主键重新写入。项目优化构建通过 33 项检查，包括提交前和提交后强制停机并恢复。PostgreSQL 18.6 的 34 项对照执行正常提交或撤销，不用项目的强制重启方式。正常的 CMake 构建与受测程序逐字节一致。另核对带 Bloom 索引的空值、空字符串及 `UNLOGGED` 表在保存点撤销和重启后的结果。[客户端和重启测试](../tests/delete_page_batch_recovery_protocol_e2e_test.py) · [日志量和耗时](performance-report-2026-10-30.md#heap-delete-page-batch-cost-20261201)

<a id="inherited-table-writes-20261201"></a>
## 2026-12-01 · 从总表修改子表里的记录

在总表、两个地区表和共同的日报表中分别写入一条记录。现在更新或删除总表时可以操作日报表中的记录，而且只处理一次。表名后的 `*` 包含子表，`ONLY (表名)` 排除子表。受测的文本和二进制客户端能收到实际变动的行、列名、类型和行数。子表有不同的列顺序和额外列时也能找到对应数据。子表的检查条件失败时，先改过的其他表也会恢复。用两条连接和强制重启核对了普通回滚、保存点、提交及撤销待确认的多表事务。项目执行了 117 项，PostgreSQL 18.6 的对应测试执行了 112 项，其余 5 项是本库的强制重启检查。[写入和恢复测试](../tests/inherited_table_write_protocol_e2e_test.py)

另有 89 项对照核对了触发器只在所属表上逐行运行，同一行内按触发器名称顺序运行，而每条语句的触发器仅在命令指定的表上运行。两个 C++ 测试还核对了触发器读取的行及以父表列组织的记录集。新增 62 项对照核对更新触发器的 `OLD`、`NEW`、真实空值、文本 `'NULL'`、`CASE` 除零及回到保存点。用序列核对了每行在更新后立即判断 `WHEN`，而触发器函数仍在整条语句结束时执行。[运行顺序测试](../tests/inherited_table_write_trigger_order_protocol_e2e_test.py) · [条件与撤销测试](../tests/inherited_table_write_trigger_condition_protocol_e2e_test.py) · [父表记录集测试](../tests/inherited_table_write_triggers_test.cpp)

触发器测试在本库使用当前支持的整数返回函数，在 PostgreSQL 使用 `RETURNS trigger`，并核对实际写进审计表的记录。优化构建通过了 10 组客户端测试和 8 个 C++ 测试，正常的 CMake 构建也链接出了与受测程序逐字节相同的文件。该版的带条件删除触发器仍有空值差异，后续在受测的继承删除路径修正。这里没有运行全仓测试。[后续删除测试](#inherited-delete-trigger-when-20261201) · [旧版对照](#ordinary-inherited-dml) · [耗时对照](performance-report-2026-10-30.md#inherited-table-write-cost-20261201)

<a id="disk-sort-page-prefix"></a>
## 2026-12-01 · 磁盘排序少保留无用行，分页结果不变

`ecf3a7a9` 在向临时文件写入已排序的一批数据，以及合并多批数据时，只保留查询所需的前 N 行。普通查询、`UNION ALL` 和已接入的继承分组排序共用这一机制。排序前的读表和计算仍照常，普通排序和集合排序的除零对照仍会报错。`FETCH ... WITH TIES` 要求保留并列值，不使用固定行数上限。

优化构建通过 24 项排序测试，包含二进制值、并列次序、真正的空值、写满磁盘、读取错误和取消。另用 340 笔订单检查宽备注下的浅分页。设为 64 kB 时分页需要写临时文件，设为 16 MB 时在内存完成，结果及返回类型相同，使用 PostgreSQL 18.6 核对普通、扩展文本和二进制结果。分别在提交前和提交后强制结束私有数据库，重开后返回的页面与预期相同。

普通排序 47 项、带类型排序 117 项、集合排序 112 项全部通过。带类型和集合排序的相同用例也在 PostgreSQL 18.6 通过。会话设置和 JSON 执行计划测试通过。核对了 CMake 的优化程序与受测程序逐字节相同，并没有运行全仓测试。[排序测试](../tests/bounded_sort_runs_test.cpp) · [宽备注分页和重启](../tests/inherited_group_sort_spill_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#disk-sort-page-prefix-cost)

<a id="inherited-group-spill-dec01"></a>
## 2026-12-01 · 订单统计排序超出额度时可改用临时文件

`c9b0b938` 用 163 笔分散在总表和地区表的订单对照了 PostgreSQL 18.6。备注含空值、空字符串、文字 `NULL` 和较长的多字节文本。全部结果和分页结果的顺序、列名、类型和行值，在普通查询、扩展文本及二进制三种方式下都一致。[客户端对照](../tests/inherited_group_sort_spill_protocol_e2e_test.py)

设为 4 MB 时，这组完整结果在内存里排序。设为 64 kB 时，完整结果和跳过 68 组后取 4 组的查询会分批写临时文件。只跳过 3 组再取 3 组仍在内存里完成。普通 `EXPLAIN` 以及分析 `LIMIT 0` 时，都不会显示未经执行的排序方式。两个连接分别设置内存额度，互不影响。回到保存点后，会恢复该连接的排序内存额度和可见结果。

强制结束数据库再启动时，未提交的地区没有出现在页面中，已提交的地区仍然可见。单独的排序测试也核对了内存与磁盘两种路径的并列次序，处理比内存额度还大的单行，以及磁盘写满、读取失败和取消后的文件清理。另一次测试在临时文件仍打开时强制结束私有进程，未留下临时文件名。[磁盘与清理测试](../tests/grouped_row_sort_spill_test.cpp) · [分页缓存测试](../tests/bounded_sort_runs_test.cpp)

GCC 13.3 的优化构建重复通过了客户端、两连接、执行计划和重启测试，以及 13 组 `HAVING` 对照。又用 512 和 2,048 个地区核对了完整结果、浅分页和深分页。较低内存额度下，2,048 个地区的深分页比未设此上限的旧版慢。[整条查询的耗时](performance-report-2026-10-30.md#inherited-group-spill-query-cost)

这项改动限于已有继承分组计划的排序步骤，分组计算本身仍可能需要额外内存。没有恢复此前暂缓的普通聚合内部排序、去重和计算列调查。[内存和耗时](performance-report-2026-10-30.md#inherited-group-spill-cost) · [范围记录](deferred-scope.md)

<a id="inherited-rollup-order-dec01"></a>
## 2026-12-01 · 先列各地区的订单，再列总计

旧版写 `ORDER BY GROUPING(o.zone), o.zone NULLS LAST` 时，把地区为空的一组放在了地区 1 前面，`EXPLAIN` 也拒绝了这条查询。`830c7cce` 按实际引用的列匹配表达式，地区组、真实空值组和总计按指定顺序返回。未将 `GROUPING` 选入结果时也能排序。测试对照了 PostgreSQL 18.6 的反向排序、显式空值位置、两列小计、引号列名、与源列同名的输出别名、空输入和分页。非法分组参数仍报错，`DISTINCT` 不允许用未选入结果的小计标记排序。[SQL 对照](../tests/compat/cases/inherited_grouping_qualified_order.sql)

用 `LIMIT 2 OFFSET 1` 时，JSON 执行计划显示分组步骤产生四组，排序向分页步骤交付三组，最后返回两组。即使只取一行，汇总过程中遇到除零仍然报错。文本和二进制客户端在执行前收到的小计标记类型都是 4 字节整数，实际返回的值也与类型一致。不显示小计标记时，客户端只收到选中的列。[计划测试](../tests/explain_json_analyze_protocol_e2e_test.py) · [客户端测试](../tests/typed_group_key_protocol_e2e_test.py)

用两条连接验证了可重复读保留原来的页、读已提交能看见另一连接刚添加的地区，以及撤销到保存点后回到原来的结果。强制停止服务再启动，未提交的地区没有出现，已提交的仍能查询。冷启动也核对了用虚拟金额分组的页。独立的排序测试用 8,192 条分组结果检查了并列值、真实空值、重复打开和读取末尾时的错误。优化构建也通过了 13 组分组筛选对照与相邻的执行计划测试。[冷启动测试](../tests/inherited_table_source_protocol_e2e_test.py) · [排序单元测试](../tests/grouped_row_sort_test.cpp) · [性能对照](performance-report-2026-10-30.md#inherited-rollup-page-cost)

单独检查了普通表的排序。已有的排序仍按会话的 `work_mem` 设置使用内存或临时文件，普通排序、带类型的排序和会话设置分别通过 47、117 和 470 项协议检查。该版本的分组排序当时不使用临时文件，后续已接入。[普通排序测试](../tests/sort_spill_protocol_e2e_test.py) · [分组磁盘排序](#inherited-group-spill-dec01)

这轮还不能按任意未显示的汇总值或汇总表达式排序。继承分组带子查询时可直接执行，但带子查询的 `EXPLAIN` 仍未支持。[未支持的汇总排序复现](../tests/compat/known_gaps/inherited_order_hidden_aggregate.sql)

<a id="inherited-having-subqueries-dec01"></a>
## 2026-12-01 · 按各地区自己的门槛筛选订单统计

从 `edcdc281` 开始，普通继承表可以先按地区汇总，再从另一张表取出该地区的门槛。在原有六个查询里，常量门槛、地区门槛、不读取地区的汇总门槛、是否存在、引用未分组列和查到多个门槛，均与 PostgreSQL 18.6 一致。读取单个门槛时，没找到得到空值，找到多条返回 `21000`。分组没有提供的列不能在内层使用，返回 `42803`，即使外层写了 `LIMIT 0`。[基础 SQL 对照](../tests/compat/cases/inherited_group_having_nested.sql)

扩展对照还核对了空地区与总计、虚拟列的分组、两层子查询、`EXISTS` 跳过不需要的结果表达式、`ANY` 和 `ALL` 对汇总值及多列比较的处理，以及按列授权。完全不读取外层分组的序列查询只执行一次，读取地区的序列查询则为每组执行一次。`LIMIT 0` 不会读取数据，但仍检查访问门槛表的权限。两次执行同一条参数化语句，门槛分别提高 0 和 1，文本与二进制参数和结果均通过对照。[扩展 SQL 对照](../tests/compat/cases/inherited_having_child_advanced.sql) · [带参数的协议回归](../tests/typed_group_key_protocol_e2e_test.py)

两连接测试中，可重复读一直使用旧门槛，读已提交可以看到另一连接刚保存的门槛，回到保存点后又能读到原门槛。强制终止服务后，未提交的门槛修改不生效，已提交的修改继续生效。冷启动协议用例还检查了以虚拟金额分组后读取门槛，同时核对返回值、列名和类型。最终优化构建通过了 13 组 `HAVING` 对照、继承与分组协议测试，相关的六组 C++ 测试也独立通过。[冷启动协议回归](../tests/inherited_table_source_protocol_e2e_test.py) · [查询耗时](performance-report-2026-10-30.md#inherited-having-subquery-cost)

该版本支持的是直接执行的查询，带子查询的继承分组仍不能用 `EXPLAIN` 检查。当时直接按带表别名的小计标记排序还有差异，后续已修复并纳入回归。[排序测试](#inherited-rollup-order-dec01)

更广的协议测试中，旧版和新版都在扩展协议下先返回布尔列的描述，再报告 `SELECT 1 IN (SELECT 1/0)` 的除零错误。PostgreSQL 18.6 在发送列描述前就返回相同的 `22012`。这项差异与继承分组无关，仍未修复。[协议测试](../tests/quantified_query_demand_protocol_e2e_test.py)

<a id="explain-inherited-groups-dec01"></a>
## 2026-12-01 · 查看统计查询实际返回了几个分组

在 `642ec622` 版，四张表共有五笔订单，其中一张同时继承两张地区表。普通查询和 `EXPLAIN ANALYZE` 都返回三组，旧版的计划显示零组。JSON 计划会列出实际参与的四张表，扫描节点输出五笔，分组节点输出三组。加上 `LIMIT 1 OFFSET 1` 后，分组仍有三组，末尾只返回一组。对没有选入结果的分组键排序，以及在小计与真实空值之间筛选，也都对照了 PostgreSQL 18.6 的实际行数。[协议回归](../tests/explain_json_analyze_protocol_e2e_test.py)

普通 `EXPLAIN` 只生成计划，序列第一次取值仍是 1。`EXPLAIN ANALYZE` 执行带序列函数的筛选时，五笔订单各执行一次，序列到 6。`LIMIT 0` 不打开扫描，序列保持在 6。执行时遇到除零会返回 `22012`，客户端收到错误后可以再次查询。同一事务内解除两个继承关系后，结果降到两组。撤销到保存点后恢复三组。两连接的可重复读与读已提交、保存点写入撤销，以及两次强制停止后的重启都核对了实际行数。另用 48 笔订单组合了 90 条分页查询，逐条核对了查询结果和计划的最终行数。[性能与复测方法](performance-report-2026-10-30.md#explain-inherited-groups-cost)

此前 `HAVING` 中的 `CASE` 写法可能在处理 SQL 时被改写。正式回归覆盖了两种分支写法，结果与 PostgreSQL 一致。仍有待支持的计划形状，包括 `SELECT DISTINCT`、动态行数限制和继承分组里的子查询。[CASE 对照](../tests/compat/cases/inherited_having_aggregates.sql)

在该版本，直接查询各地区自己的门槛时，PostgreSQL 返回地区 1、地区 2 和空地区，本库返回 `0A000`。后续版本已让直接查询与 PostgreSQL 一致，带子查询的执行计划仍未支持。[子查询测试](#inherited-having-subqueries-dec01)

<a id="inherited-having-dec01"></a>
## 2026-12-01 · 统计完订单后，再筛选地区和笔数

在 `c06b000f` 版，六笔订单分散在总表和地区表，其中两笔没填门店。`ROLLUP(shop) HAVING shop IS NULL` 返回空门店组和总计两行，笔数分别是 2 和 6，与 PostgreSQL 18.6 相同。还核对了空表小计、`ONLY`、`OR` 混合门店与笔数、筛选时用到的隐藏总和，以及 `GROUPING` 对真实空值和小计的区分。[基础对照 SQL](../tests/compat/cases/inherited_group_having_keys.sql)

两种扩展协议输入分别以文本和二进制传入门店筛选所需的阈值，结果同样以文本和二进制核对。筛选内部使用的 `FILTER` 也按相同的参数读取子表订单。[参数与客户端结果](../tests/typed_group_key_protocol_e2e_test.py)

按表达式分组时，筛选可以使用该表达式。汇总值可以使用加法、`DISTINCT`、`FILTER` 或排序，即使这个汇总值没有出现在结果里。使用 `ROLLUP` 时，同一笔订单供多个小计使用，但测试中的序列函数只执行五次，与五笔输入相符。分组包含主键时也对照了直接筛选同一行的名称，小计省略主键时则返回 `42803`。[扩展 SQL 对照](../tests/compat/cases/inherited_having_aggregates.sql)

另对一张总表和三张子表生成了 48 笔订单，用 90 条查询核对行值、列名和返回状态。两连接测试还核对了事务提交、保存点撤销和强制停止服务后恢复。冷启动回归用相同的查询检查了子表金额和门店小计。[冷启动回归](../tests/inherited_table_source_protocol_e2e_test.py) · [筛选耗时](performance-report-2026-10-30.md#inherited-having-cost)

该版本在 `HAVING` 中使用子查询或部分 `CASE` 写法时有差异，继承分组的执行计划也可能报告错误的行数。后续版本修复了受测的直接查询及不带子查询的执行计划。[执行计划测试](#explain-inherited-groups-dec01) · [子查询测试](#inherited-having-subqueries-dec01)

<a id="inherited-groups-dec01"></a>
## 2026-12-01 · 按地区统计分散在多张表里的订单

同样五笔订单，旧版只数出总表里的一笔。`9c0c2842` 和 PostgreSQL 18.6 都返回三组，笔数依次为 2、2、1。另一组测试用了四张表，其中一张同时继承两张地区表。同一笔订单只计一次，即使各表的列顺序不同，按金额筛选、求和、去重、排序、分页和生成小计也得到相同结果。空地区与空字符串分开，小计还能与地区恰好为空的一组区分。[五笔订单](../tests/compat/cases/inherited_grouping.sql) · [四张表的逐句对照](../tests/compat/cases/inherited_grouping_branches.sql) · [小计标记](../tests/compat/cases/grouping_arguments.sql)

两个连接分别读写同一组订单，可重复读事务在提交前连续得到相同的笔数。读已提交事务能看见另一连接刚提交的订单。回到保存点后，刚添加的订单从统计里消失。本库还验证了两次强制终止服务后的数据：未提交的订单消失，已提交的解除继承关系仍生效。客户端分别用文本和二进制读取了分组键、空值和总数。[冷启动检查](../tests/inherited_table_source_protocol_e2e_test.py) · [客户端返回值](../tests/typed_group_key_protocol_e2e_test.py)

另用 768 笔订单按门店和折扣分别分组，在允许使用 0、2、4 个并行工作线程的三种设置下核对了计数、总和及按笔数筛选的结果。优化构建还通过了查询绑定和六组分组相关的 C++ 测试。[查询耗时](performance-report-2026-10-30.md#inherited-group-cost)

这个版本的分组后筛选和错误位置仍有差异。后续版本修复了常见的 `HAVING` 筛选。[分组后筛选测试](#inherited-having-dec01) · [错误位置的复现](../tests/compat/known_gaps/grouping_placement.sql)

<a id="inherited-generation-dec01"></a>
## 2026-12-01 · 从哪张表查询订单金额

`392bf3ab` 和 PostgreSQL 18.6 对同一批订单返回相同的行、列名、类型和错误码。表有三层，地区表的列顺序与总表相反。实测覆盖筛选、排序、左连接、分页、相关子查询、无分组的求和与计数，以及空值。另有一张表用除法算金额，查询编号、跳过的 `CASE` 分支和 `LIMIT 0` 均能避开除零。真正读取除零的金额时返回 `22012`。[逐句对照](../tests/compat/cases/inherited_virtual_generation.sql)

建表、连接已有父表和多重继承的 99 组组合，另加 8 组默认值和表达式写法，对照了命令结果、错误码和成功写入后的值。最终版 `dc698926` 再次核对全部 107 组。另检查了保存点撤销、提交前后强制终止服务、重启后解除继承并继续写入。生成列查询在简单协议、扩展协议文本和二进制三种返回方式下核对了整数和空值。另一个包含 76 条命令的用例在本库冷重启后和独立的 PostgreSQL 18.6 服务上都通过。[建表对照](../tests/compat/cases/inherited_generated_columns.sql) · [协议测试](../tests/generated_column_kind_protocol_e2e_test.py) · [重启测试](../tests/inherited_table_source_protocol_e2e_test.py)

在 dc698926 版，按地区分组仍有差异。五笔订单中，两个地区各有两笔，还有一笔未填地区。PostgreSQL 分别数出 2、2、1 笔，本库只数出总表自身的 1 笔。普通地区列和计算列都能复现。[分组复现](../tests/compat/cases/inherited_grouping.sql)

<a id="publication-inherited-members-dec01"></a>
## 2026-12-01 · 一条父表同步规则会收到哪些订单

`81cb46e3` 和 PostgreSQL 18.6 都收到了四条按写入顺序排列的记录：总表第 1 条、东区第 2 条、西区第 3 条、日报表第 4 条。日报表同时继承东区和西区。建好发布规则后再建一张子表并写入第 5 条记录，两个系统的输出仍为前四条。PostgreSQL 读取 `pgoutput`，本库读取本地逻辑复制预览。另用同一份 SQL 对照创建、添加、替换和移除名单，逐句核对结果与错误码。[回归 SQL](../tests/compat/cases/publication_inherited_members.sql) · [实际复制记录测试](../tests/logical_tuple_encoding_protocol_e2e_test.py)

两个连接分别查看修改前后的名单。回到保存点后，刚移除的两张表都回到名单中；预备事务遇到服务强制重启，提交后四张表均可见，撤销后只有原父表可见。另测 28 次锁请求，含父表、两张子表和日报表，在事务中、预备后和撤销后的结果全部与 PostgreSQL 18.6 一致。重复或缺失的继承记录等五种文件异常都使修改失败，原发布文件逐字保留。正式 CMake 构建通过 18 组协议、对照和恢复检查，以及 6 个原生回归程序。[双连接和重启测试](../tests/publication_tables_protocol_e2e_test.py) · [名单设置耗时](performance-report-2026-10-30.md#publication-ordinary-inheritance-cost)

<a id="publication-ordinary-inheritance"></a>
## 2026-11-30 · 同步父表时是否包含已有的子表

建一张订单表、两张地区子表和一张同时继承两个地区表的日报表。执行 `CREATE PUBLICATION tracker FOR TABLE root`，再创建第五张子表。每张表各插入一行后，PostgreSQL 18.6 的 `pgoutput` 收到了前四张表的记录，共同的日报表只出现一次，后来创建的子表没有加入。项目版本 `d4975edc` 的逻辑复制预览只收到父表的一行。显式写 `ONLY` 时 PostgreSQL 接受该命令，项目返回 `42P01`。

随后尝试从这份名单移除父表。PostgreSQL 会先检查此时的子表，发现后来建的子表不在名单里，返回 `42704` 并保留原来的四张表。回到保存点再写 `DROP TABLE ONLY feed_orders`，名单就只剩原来的三张子表。项目的普通移除却报告成功。这些是修复前的普通表继承结果。[可重复执行的 SQL 对照](../tests/compat/cases/publication_inherited_members.sql) · [PostgreSQL 发布语法](https://www.postgresql.org/docs/18/sql-createpublication.html)

12 月 1 日在 PostgreSQL 18.6 上扩展了这组 SQL。先让规则只同步父表，再建一张不写 WAL 的子表（`CREATE UNLOGGED TABLE … INHERITS`）。尝试把整个父表家族加入名单会返回 `22023`，原名单仍然只有父表。删掉这张子表后，在同一条命令里同时写父表和子表，无论是替换、移除还是加入成员，共有的子表都只处理一次。测试每次读回实际名单，包括命令报错之后。[SQL 用例](../tests/compat/cases/publication_inherited_members.sql)

<a id="publication-membership-session-visibility"></a>
## 2026-11-30 · 什么时候能查到刚加入同步名单的表

在 PostgreSQL 18.6 上，两个连接先看到同一张订单表。一个连接把退款表加入名单后，在自己的事务里可以查到两张表，另一个连接仍只看到订单表。回到保存点会撤销随后加入的表。普通提交以及另一连接执行 `COMMIT PREPARED` 后，新成员才对其他连接可见。普通撤销和 `ROLLBACK PREPARED` 都保留原名单。测试在每个观察点分别发送简单查询和扩展查询，核对表名、返回行数和连接的事务状态。

另外测了读取者先开启事务、写入者随后提交的情况。两张表和发布规则都已存在，只修改规则里的成员。在读已提交、可重复读、可串行化三个隔离级别下，PostgreSQL 的 `pg_publication_tables` 都能显示刚提交的成员。直接查询底层 `pg_publication_rel` 时，可重复读和可串行化仍返回旧成员。这是对这次具体查询的实测结果。[PostgreSQL 18 视图说明](https://www.postgresql.org/docs/18/view-pg-publication-tables.html) · [18.6 发布成员读取源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_publication.c)

旧版 `03a9ab1f` 没有这个视图。现在分别从修改名单的连接和另一个连接读取表名，检查了普通提交、回滚、保存点和两阶段提交。对已存在的订单表，手动交换两个连接的读写顺序后，两个连接看到的名单符合上述 PostgreSQL 结果。[SQL 对照](../tests/compat/cases/publication_membership_savepoint.sql) · [双连接及重启测试](../tests/publication_tables_protocol_e2e_test.py)

同一条规则可以同时选择两个模式下的同名订单表。两种查询协议都返回五列，`attnames` 是有列名和类型信息的 `name[]`。用二进制读取名为 `NULL` 或含逗号的列时，列名能还原。零列表、只有存储生成列的表都返回空值。普通角色可以查看名单，同时对订单数据的读取仍受表权限约束。[视图说明](https://www.postgresql.org/docs/18/view-pg-publication-tables.html)

也验证了把名单用 `INSERT INTO … SELECT` 写入普通表，以及删除订单表的一列后重新查询 `attnames`。曾有一个试验版本把系统视图误认作缺少定义的普通视图，导致删列失败。修正后，发布名单省略刚删除的列，原有的 242 项视图列依赖检查也通过。[名单查询测试](../tests/publication_tables_protocol_e2e_test.py) · [视图依赖测试](../tests/view_column_dependency_test.cpp)

把一张表改名，或删除后用原名创建新表，再决定一笔已经准备好的名单修改。核对了实际复制输出、撤销以及重启，规则跟随原表的身份。还用旧版只存表名的规则文件启动新版，重复了改名和删除。故意损坏预备事务的名单文件后，提交返回 `58030`，两份规则都保留原状。恢复文件后重试成功，再次重启能读到新名单。[复制输出回归](../tests/logical_tuple_encoding_protocol_e2e_test.py) · [预备事务恢复测试](../tests/publication_tables_protocol_e2e_test.py)

<a id="relation-lock-modes-and-savepoints"></a>
## 2026-11-30 · 两个连接同时读写一张表时，哪些操作要等待

让第一个连接分别持有 PostgreSQL 的八种表锁，让第二个连接用 `NOWAIT` 尝试每一种，逐一核对 64 个结果。能够共存时命令成功，发生冲突时返回 `55P03`。在事务中先读订单，再在保存点之后写订单和退款，回滚到保存点会保留先前的订单读取锁，释放后来取得的退款表锁。锁升级失败后也能回到保存点继续操作。[双连接及重启测试](../tests/relation_lock_modes_protocol_e2e_test.py)

另外在 PostgreSQL 18.6 和本库分别试了全部 64 种先后加锁组合。每一组都在叠加锁后、回滚到保存点后各用另一连接测试八种请求，共 1,024 次结果一致。普通查询、插入、更新、删除及锁行查询在处理期间、预备后和释放后的 120 次检查也一致。强制结束服务后，第三个连接仍要等预备事务作出决定才能取得冲突的锁。此处验证了锁的冲突关系和持有期限，等待队列的公平性仍待验证。[PostgreSQL 表锁说明](https://www.postgresql.org/docs/18/explicit-locking.html) · [性能对照](performance-report-2026-10-30.md#publication-and-lock-query-cost)

<a id="ordinary-inherited-dml"></a>
## 2026-11-30 · 更新或删除订单时，是否处理子表里的行

在父表、两张地区子表和它们共同的日报表中各插入一行，四行的数量都是 2。PostgreSQL 18.6 执行 `UPDATE branch_orders SET qty=qty+1 WHERE qty=2` 后，四行都变成 3，返回 `UPDATE 4`。项目版本 `d4975edc` 返回 `UPDATE 1`，子表里的三行仍是 2。撤销后从东区子表删除匹配行，PostgreSQL 删除东区和日报表的两行，项目只删除东区的一行。

简单查询和扩展查询各测了 5 种目标、2 种操作，逐表核对存储的值、返回的行、命令行数和撤销结果。20 次对照中有 14 次结果不同。仓库中的 SQL 可以重现其中的更新、删除和保存点结果。[SQL 对照](../tests/compat/known_gaps/inherited_update_delete.sql)

12 月 1 日另测了子表有自己的检查条件、列顺序也与父表不同的情况。父表里有一笔数量为 1 的订单，子表里有一笔数量为 4 的订单，子表要求数量小于 5。在父表上把数量统一加 1，PostgreSQL 18.6 返回 `23514`，两笔数量仍为 1 和 4。项目版本 `c7ac0957` 却报告更新一行，数量变成 2 和 4。只把第二笔改成 3 时，PostgreSQL 的 `RETURNING *` 返回父表的两列 `id, qty` 和一行数据；本库返回零行。直接删除第二笔也少删一行。已分别用简单查询和扩展查询核对返回的列与实际存储的值。[复现 SQL](../tests/compat/known_gaps/inherited_update_delete.sql)

<a id="truncate-target-order"></a>
## 2026-11-30 · 同一条命令中为每张表选择清空范围

在三层普通继承表中插入不同编号，再同时指定父表、子表或其他模式中的表。用简单查询和扩展查询分别测试了 9 条语句，覆盖 `ONLY (表名)`、表名后的 `*`、重复目标、有引号的名称、缺失表和选项顺序错误。每次既核对成功标签或 SQLSTATE，也逐表核对清空后和撤销后的数据。旧版在 18 次对照中有 14 次不同。`4f20b4ae` 全部与 PostgreSQL 18.6 一致。另在有共同后代的继承表上，改变目标顺序与写法的 48 次对照也全部一致。[协议测试](../tests/truncate_command_tag_protocol_e2e_test.py) · [PostgreSQL 命令说明](https://www.postgresql.org/docs/18/sql-truncate.html)

<a id="drop-inherited-group"></a>
## 2026-11-30 · 一起删除有继承关系的表

分别给订单表建两个子表，再建一张同时继承这两个子表的日报表。PostgreSQL 18.6 与 `4f20b4ae` 在七组删除命令中，返回的 SQLSTATE、命令标签和剩余表名一致。级联删除一侧会删除日报表，另一侧的子表保留。依赖被删子表的视图也会删除，其他表里引用它的外键会解除，表和原有记录保留。还验证了带句点和双下划线的子表名、同名临时表、返回保存点以及整笔回滚。[可直接执行的 SQL 对照](../tests/compat/cases/drop_table_inheritance_group.sql)

预备事务持有子表的读取锁时，`DROP TABLE` 单独删除子表或从父表级联删除均返回 `55P03`。回到保存点后，原来的记录仍可查询。释放锁后可以成功删除。如果文件中留有已经不存在的父表名，`DROP TABLE IF EXISTS` 不会误删仍然存在的子表。[锁与缺失表回归](../tests/drop_table_list_syntax_protocol_e2e_test.py)

直接从 C++ 调用执行器时，删除仍有子表的父表会返回失败，两张表都保留。加上 `CASCADE` 后会成功删除两张表，再用原名建表也不会恢复旧的继承关系。通过 SQL 客户端执行受限删除时，仍能收到依赖错误码 `2BP01`。[C++ 回归测试](../tests/alter_inherit_test.cpp) · [SQL 客户端测试](../tests/pg_inherits_protocol_e2e_test.py)

在 ext4 上，分别于级联删除尚未提交和已经提交时强制结束服务。第一次重启后，父表、子表、视图和外键都恢复，外键继续拒绝无效引用。第二次重启后，已删除的对象查不到，另一个父表和引用表的数据仍在。重新使用子表的名字建表，不会恢复旧继承关系。[性能对照](performance-report-2026-10-30.md#inherited-target-list-cost)

设计测试时也核对了数据库之间的差异。PostgreSQL 对引用表解除外键并保留其记录。SQLite 在启用外键时，删除表前会隐式删除行，可能触发外键动作。DuckDB 的删除命令也提供依赖检查与级联选项。本次 SQL 的预期行数、目录和错误码来自 PostgreSQL 18.6 的实际运行。[PostgreSQL](https://www.postgresql.org/docs/18/sql-droptable.html) · [SQLite](https://www.sqlite.org/lang_droptable.html) · [DuckDB](https://duckdb.org/docs/stable/sql/statements/drop.html)

<a id="inheritance-parent-ddl"></a>
## 2026-11-30 · 修改继承关系时拒绝循环和误删

给子表增加第二个父表时，共同列的父表计数会从 1 变成 2。依次解除继承后，计数回到 1 和 0，留在子表里的列可以单独删除。在 `235253b6` 和 PostgreSQL 18.6 上，用自身或孙表做父表均返回 `42P07`，直接删除仍有子表的父表返回 `2BP01`，删除或改名继承来的列返回 `42P16`。较早版本在这五种情况下都返回 `XX000`。已核对失败后父表的编号和顺序。[43 项协议检查](../tests/pg_inherits_protocol_e2e_test.py)

在 ext4 上往子表插入编号 19。增加第二个父表后，在事务提交前强制结束服务，重启时共同列仍只有一个父表。提交后强制重启则有两个父表，两个父表的查询都返回编号 19。解除继承并删除第二个父表后再次强制重启，剩下的父表仍可查到 19。[性能测试](performance-report-2026-10-30.md#inheritance-parent-ddl-cost)

<a id="truncate-inheritance-graph-recovery"></a>
## 2026-11-30 · 清空有多层继承关系的表

两种损坏分别是同一条继承关系记了两遍，以及两个父表占用了同一个父表编号。旧版在第一种情况下仍报告清空成功。版本 `f756c158` 在两种情况下都先返回 `XX001`。修复文件、回到保存点并提交后，父表和子表里的原记录都在，再清空可以成功。[协议回归](../tests/truncate_command_tag_protocol_e2e_test.py)

另建一张发票表、两个继承它的地区表、一张同时继承两个地区表的汇总表，以及一张无关表。五张表各插入一行并建立唯一索引。在 ext4 上分别于事务尚未提交、只清空父表已提交、清空父表及其后代已提交时强制结束服务。重启后，第一次能查到五条记录，第二次只少父表的记录，第三次只剩无关表的记录。重新插入原来的编号后，五个编号都能查到。[性能测试](performance-report-2026-10-30.md#truncate-inheritance-graph-cost)

<a id="truncate-locked-group"></a>
## 2026-11-30 · 清空多张表时遇到锁冲突

一个连接锁住订单表，执行 `PREPARE TRANSACTION` 后等待决定。另一个连接把等待时间设为 120 毫秒，分别尝试只清空订单表和同时清空书目表、订单表。两种操作各在显式事务和自动提交下执行一次。`94c48610` 四次都返回内部错误 `XX000`。`a861d29e` 和 PostgreSQL 18.6 四次都返回锁冲突 `55P03`。显式事务进入失败状态，自动提交的连接可以立即执行下一条查询。

另在保存点之前向书目表插入编号 6。清空两张表失败后回到保存点并提交，原有编号 5、新编号 6 和订单编号 9 均可查询。释放锁后可以同时清空两张表，事务撤销后，两张表的记录都恢复。相关回归还覆盖重置序列、外键级联、多表清空中断和分区恢复。[协议回归](../tests/truncate_command_tag_protocol_e2e_test.py) · [恢复测试](../tests/truncate_recovery_test.cpp) · [性能对照](performance-report-2026-10-30.md#truncate-locked-group-cost)

清空两张表前，数据库要先把回滚所需的文件写到磁盘。在 ext4 上让其中一个备份文件写入失败，另一次在同一位置结束服务进程。两次都保住了两张表的数据，用有唯一索引的列查询也能找到原记录，随后重试可以清空两张表。另有存储层测试检查备份写入失败时是否残留待恢复文件，并在撤销后重新读取大字段和索引。[恢复测试](../tests/truncate_recovery_test.cpp)

<a id="truncate-backup-overlap-recovery"></a>
## 2026-11-30 · 同时写几个清空备份文件时失败或重启

版本 `1efaa223` 在单独执行清空命令时，最多同时处理四个回滚文件。每个文件复制完成后都要同步并从目标文件计算校验值，全部成功后才登记待恢复状态。内存盘仍按顺序写入。显式事务使用原有事务快照。

在 ext4 上清空两张各有两行数据的表，让一个备份文件同步失败，另一次在写备份时强制结束进程。两次都保住了四条记录，按唯一列查询也能找到对应记录，再次清空可以成功。存储层测试还核对了大字段、多个索引、部分写入后的清理和分区恢复。原有物理备份替换和还原校验也通过。[清空恢复测试](../tests/truncate_recovery_test.cpp) · [备份替换](../tests/physical_backup_replacement_test.cpp) · [还原校验](../tests/physical_restore_validation_test.cpp)

<a id="truncate-table-kinds"></a>
## 2026-11-30 · 清空表时误选视图、序列或索引

版本 `67a31a28` 和 PostgreSQL 18.6 都会在目标是普通视图、物化视图、序列或主键索引时返回 `42809`，找不到表则返回 `42P01`。测试覆盖有结果和还没有填入结果的物化视图、带模式名的写法，以及同名表和视图在搜索顺序中交换位置的情况。另用临时表和物化视图同名，显式把视图所在模式放在临时模式前面，两者都会选到视图并拒绝清空。[协议测试](../tests/truncate_command_tag_protocol_e2e_test.py)

一笔事务先向明细表插入编号 8，再设置保存点，同时清空明细表与物化视图。命令失败后回到保存点并提交，明细表包含编号 7 和 8，视图仍包含原有编号 7。在 ext4 上强制结束服务进程并重启后再次核对，结果一致。[修改前的行为](#truncate-cascade-inheritance-baseline) · [耗时对照](performance-report-2026-10-30.md#truncate-table-kind-cost)

另外，两端对空的分区父表执行 `TRUNCATE ONLY` 都返回 `42809`，直接清空则成功。本项目还用存储接口建立有数据的范围分区和默认分区，核对拒绝后仍有两行，清空整个父表后为零行。通过 SQL 执行 `CREATE TABLE ... PARTITION OF` 在本项目仍返回 `0A000`，所以 PostgreSQL 上针对单个分区的同组测试只在参考端跑通。[分区数据回归](../tests/truncate_test.cpp)

<a id="truncate-cascade-inheritance"></a>
## 2026-11-30 · 清空订单和明细时保住归档记录

版本 `24460364` 在 `TRUNCATE sales CASCADE` 中清空订单、订单的普通继承子表、引用订单的明细和引用明细的发货记录。明细的归档表里放了一行指向不存在的订单，证实归档表自身没有这条外键。清空后，归档记录和无关表的记录都保留了。改用 `ONLY sales CASCADE` 时，订单的继承子表也保留。整笔事务撤销后再检查，六张表的数据全部恢复。上述协议测试在本项目和 PostgreSQL 18.6 都通过。[回归测试](../tests/truncate_command_tag_protocol_e2e_test.py)

同样的十种写法中，现在五种结果与 PostgreSQL 一致。默认和显式 `RESTRICT` 都会在有关联表时返回 `0A000`。剩下五种差异涉及多表命令中单独指定 `ONLY`、表名后的 `*` 或重复写同一个表名。物化视图的旧版行为另见下方记录。[旧版结果](#truncate-cascade-inheritance-baseline) · [PostgreSQL 18.6 对外键的处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L1903-L1940)

<a id="truncate-cascade-inheritance-baseline"></a>
## 2026-11-30 · 级联清空可能多清一张归档表

例如，订单明细表用外键引用订单表，另有一张归档表通过 `INHERITS` 继承明细表。在版本 `a861d29e` 上执行 `TRUNCATE 订单表 CASCADE`，连归档表里的记录也被清空。相同数据在 PostgreSQL 18.6 上会保留归档记录。这个区别涉及普通表继承。对照用了六张各有一条记录的表，每条命令都检查了哪些记录还在。十种写法中有八种在保留的数据、错误码或语法支持上存在差异。[PostgreSQL 的 TRUNCATE 说明](https://www.postgresql.org/docs/18/sql-truncate.html)

另测一张含一行数据的物化视图。该版本执行 `TRUNCATE totals` 和 `TRUNCATE public.totals` 都报告成功，随后查询视图得到零行。回滚后这一行恢复。PostgreSQL 18.6 对这两种写法都返回 `42809`，视图数据仍然可读。普通视图和主键索引在该版本返回 `42P01`，PostgreSQL 返回 `42809`。[外键级联耗时](performance-report-2026-10-30.md#truncate-cascade-chain-cost)

<a id="publication-name-writers"></a>
## 2026-11-30 · 两个连接同时修改一条同步规则

从只含账单表的规则开始，两个连接同时执行 `ALTER PUBLICATION ... ADD TABLE`，一个加退款表，一个加费用表。两条命令都返回成功后，再读取规则中的全部表。旧版 `bceebddf` 在 100 轮里有 8 轮丢失了一方的修改。新版 `94c48610` 和 PostgreSQL 18.6 各跑 100 轮，每轮都保留三张表。

另一个测试让第一个连接改完规则后保持事务开启。第二个连接可以修改另一条规则，也可以向表中插入数据。修改同名规则则要等到第一个连接提交，设置等待期限后返回 `55P03`。回滚到保存点会释放随后取得的规则名。一次删除多个规则中途遇到冲突时，测试也核对了事务先前持有的名字。只读事务中创建、修改或删除规则均返回 `25006`。

事务预备后重启，同名规则仍受保护，最终提交或撤销后可再次编辑。本版撤销预备事务时，先前加入的表仍可能留在规则里。普通事务中的其他连接也可能提前按新规则记录数据。[复制数据对照](#publication-transaction-rollback-baseline) · [规则成员的表锁](#publication-member-lock-baseline)

<a id="publication-table-ddl-interleave"></a>
### 修改同步规则期间给原表改名或删表

第一个连接把退款表加入原本只含账单表的规则。第二个连接给账单表改名或删表，然后重新建立一张叫账单表的表。分别测试第一个事务仍在执行和已执行 `PREPARE TRANSACTION` 的情况，并各做一次最终提交和撤销，共八种组合。

PostgreSQL 18.6 在八种情况下都允许第二个连接立即改名或删表。旧账单表改名后仍会同步，新建的同名表不会自动加入规则。退款表只在第一个事务最终提交后才属于规则。本库 `94c48610` 在普通事务未结束时，四次改名或删表都在 200 毫秒后返回 `55P03`，等第一个事务结束再试才成功。预备后四次都成功，但最终撤销时，本库仍保留了退款表。

回归测试还检查了预备事务提交后的复制记录。分别往新建的账单表、退款表以及改名后的表写入带有不同编号的行，逐条核对实际输出的表名与编号。两库中，原表的对象编号都能跨改名和事务回滚保持不变，重新建表时会分配新编号。[PostgreSQL 的发布成员目录](https://www.postgresql.org/docs/18/catalog-pg-publication-rel.html) · [协议回归用例](../tests/logical_tuple_encoding_protocol_e2e_test.py)

另用实际复制记录核对了预备期间改名或删表的结果。新建的账单表写入编号 1，退款表写入 2，改名后的账单表写入 3。每种操作分别提交和撤销，再将这四种情况各加一次重启。PostgreSQL 18.6 在确认事务前正常重启，本库在同一位置强制结束进程再启动。两个数据库都在事务结束后新建复制槽。PostgreSQL 八次都只同步了应有的记录。本库 `94c48610` 的四次提交都正确，四次撤销都多同步了退款表的编号 2。新建账单表的编号 1 在两库中都没有被同步。

<a id="prepared-terminal-name-reuse"></a>
## 2026-11-30 · 清理文件失败后重试或重用预备事务编号

正式构建 `b35629e1` 在编号仍受锁保护时核对事务的持久状态。对已结束的事务再次执行 `COMMIT PREPARED` 或 `ROLLBACK PREPARED`，SQL 返回 `42704`。下一笔事务能在同一编号下完成准备。首次清理发生一次 `EIO` 的四种组合都验证了磁盘上确实留下旧文件、重试结果、对应的数据以及强制重启后的结果。另把已结束事务的旧文件放回目录，验证同名新事务获得新的状态文件。仍在等待决定的事务保留其编号。[注册协议回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [恢复测试](../tests/prepared_transaction_test.cpp)

本库和 PostgreSQL 18.6 各运行 120 轮四连接争用，每轮只允许一个结束操作成功。另通过咨询锁、旧版创建的预备记录、18 轮同表不同记录的并发提交与回滚，以及重启后的唯一索引查询。PostgreSQL 对照使用同样的 SQL 结果断言，文件删除故障注入仅在本库运行。[旧版表现](#prepared-name-reuse-after-cleanup-failure) · [性能对照](performance-report-2026-10-30.md#prepared-terminal-name-reuse-cost)

另在旧版 `21aeef82` 和新版分别写入预备事务，在最终提交或撤销时让状态文件删除失败。确认旧文件仍在磁盘上后，立即强制结束进程。四组均用新版重启，随后把同一编号用于新事务并提交。再次强制重启后，旧事务的行符合第一次决定，新事务的行也已保存。

<a id="concurrent-rollback-repair"></a>
## 2026-11-30 · 两个连接修改同一张表时可以分别回滚和提交

版本 `bceebddf` 在判断事务是否互相等待时，同时查看当前请求和实际持锁者。一个连接读到自己已经锁住的数据页时，内层读取结束后继续保留外层的锁。另在 `ON CONFLICT DO NOTHING` 跳过已有记录时，只撤销本次检查新取得的键锁，保留前面记录和触发器已经取得的锁。[锁等待回归](../tests/lock_manager_concurrency_test.cpp) · [嵌套读取回归](../tests/table_scan_streaming_test.cpp) · [导入与触发器回归](../tests/on_conflict_constraint_protocol_e2e_test.py)

用两个连接修改同一张有整数主键、唯一编号和文本列的表。第一个连接两次修改前 12 行后回滚，另一个连接修改后 12 行并提交。交替调整发出回滚和提交的先后顺序，每轮核对全部 24 行的列值和文本长度，并通过唯一编号查找两条记录。新版 400 轮全部通过。每三轮强制结束并重启一次，133 次重启后重复核对。旧版同场景 400 轮中有 4 轮回滚报错。保留锁的读取、已有死锁、保存点、唯一索引、触发器和预备事务恢复也已单独验证。[旧版测试与错误](#concurrent-rollback-page-wait) · [操作耗时](performance-report-2026-10-30.md#concurrent-rollback-timing)

<a id="nested-heap-page-lock-baseline"></a>
## 2026-11-30 · 内层读取提前释放了外层正在使用的页锁

在 `21aeef82` 的 C++ 接口上用两个线程检查一页数据。外层扫描仍在读取行内容时，另一个线程申请该页写锁会失败。接着在外层的回调中执行一次内层读取，分别使用整表扫描、按索引位置取行、游标或按页范围读取。四种情况下，内层读取一结束，另一个线程便能拿到本应由外层继续持有的页锁。另从按页范围读取的回调抛出异常，调用已退出却仍占用页锁。两组均用实际锁申请验证。修复正在验证。

<a id="concurrent-rollback-page-wait"></a>
### 更新不同记录时，提交和回滚偶尔互相干扰

两个连接各更新同一张表中的 12 行。连接 A 对前 12 行再更新一次，然后回滚，连接 B 提交后 12 行。交替先发送提交或回滚，每轮检查 24 行的值、文本长度和两个唯一编号的查找结果。PostgreSQL 18.6 连续完成 400 轮。本库 `b35629e1` 每三轮强制重启一次，400 轮有 4 次回滚返回 `58030`。在包含嵌套读锁改动的构建上，同样 400 轮出现 5 次。九次报错后均立即强制重启，再次核对数据和索引，结果符合预期。此前通过的 18 轮未能稳定触发这个问题。

诊断构建在回滚等待同一张表的数据页时记录了死锁判定。另将等待顺序固定在两个 C++ 线程上：线程 B 持有第 2 页并等待第 1 页，线程 A 释放第 1 页，随即申请第 2 页。在 B 下次检查之前，A 原本已经不再阻塞 B。旧版 100 次都仍报告 B 等待 A，并拒绝 A 的申请。修正等待关系的单独测试中，100 次都释放了过期的等待关系，A 最终取得第 2 页，原有的真实死锁检测也通过。完整数据库上的回滚验证仍在进行。

<a id="secondary-index-conflict-hit"></a>
## 2026-11-30 · 按单列唯一索引找到需要更新的整数编号

构建 `21aeef82` 在普通表的读已提交事务中，按显式创建的单列整数唯一索引处理 `ON CONFLICT (k) DO UPDATE`。遇到唯一候选后，重新读表确认编号、空值和行的可见性。索引没有给出可靠结果时继续查表。注册的原生用例主动移除正确的索引项，再分别造出指错行和指向两行的索引项，验证三种情况下均能找到真正的冲突记录并按条件跳过更新。恢复索引后，再验证正确记录的更新结果。[原生回归](../tests/on_conflict_unique_index_test.cpp)

本库和 PostgreSQL 18.6 通过同一组双连接检查，覆盖另一笔事务插入、改值、改号、删除后分别提交或撤销，以及 `bigint` 最小值和空值。用旧版创建表和索引后强制重启至新版，验证改号、重用旧号、恢复保存点、提交后再次强制重启，再核对返回值、索引查询、整表数据和重复编号错误。另通过已有冲突写入、唯一约束、预备事务恢复和客户端协议回归。[协议回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#secondary-index-conflict-hit-cost)

<a id="targeted-insert-statement-rollback"></a>
## 2026-11-30 · 按明确的重复编号规则批量导入

正式构建 `86b625a3` 让有明确冲突目标的普通批量写入也由整条语句统一撤销。两种写法都在 PostgreSQL 18.6 和本库上通过了相同断言。导入先遇到已有编号，随后新写入一条，再因为外键不匹配而失败。回滚到保存点后，更新过的记录恢复原值，本次已添加的行被撤销，保存点之前的另一条写入还在。去掉无效输入后，插入与更新成功，一并校验返回行、存储结果与命令标签。并发、故障、触发器及重启相关回归已通过。[协议用例](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#targeted-insert-statement-cost)

<a id="publication-rule-read"></a>
## 2026-11-30 · 写入时直接检查发布规则

正式构建 `0cea45b4` 验证了旧式五字段规则、表名包含空格、带或不带最后一个换行、改名以及移除成员。无效规则包括多余选项、无效开关、空行、回车和零字节。即使前面已找到匹配规则，后面的损坏仍会阻止读取。逻辑复制的提交、撤销和待确认写入均通过。使用旧格式规则强制重启，再核对数据和复制结果，也通过了对损坏文件返回 `58030` 的检查。[目录测试](../tests/publication_membership_read_error_test.cpp) · [写入故障测试](../tests/publication_write_preflight_test.cpp) · [性能对照](performance-report-2026-10-30.md#publication-rule-read-cost)

<a id="publication-storage-names"></a>
## 2026-11-30 · 同步规则遇到名字相似的表时如何选表

在同一数据库创建 `cargo` 和 `public__cargo`，通过 SQL 确认目录中有两张表，再临时移走 `cargo` 的结构文件。此时为 `public.cargo` 创建同步规则，版本 `f3874122` 报告成功，保存的规则却指向另一张表 `public__cargo`。版本 `1498718b` 返回 `42P01`，没有写入错误的规则。明确指定 `public.public__cargo` 仍然成功。注册的测试在结束时放回结构文件。[协议回归](../tests/logical_tuple_encoding_protocol_e2e_test.py)

另在一次性数据库内构造旧式文件布局，让目录中的 `cargo` 对应引擎以 `public__cargo` 为文件名写出的结构和数据。新旧版本都能选择这一张表。这个用例使用人工构造的布局。另用正常 SQL 建立名为 `public__cargo` 的表并强制重启，检查到只有明确指定它的规则能收到随后写入的记录。新版还通过了表名解析、数据回滚与重启、预备事务重试和复制输出检查。[表名解析与重启结果](#publication-qualified-membership) · [设置规则的耗时](performance-report-2026-10-30.md#publication-storage-lookup-cost)

<a id="publication-qualified-membership"></a>
## 2026-11-30 · 按模式和搜索顺序选择同步表

构建 `f3874122` 与 PostgreSQL 18.6 对照创建和修改发布规则。检查了 16 条语句的命令结果、最终成员和实际选中的同名表。可写 `east.ship` 和 `east."Quarter.End"`，省略模式名时按连接的搜索路径查找。同一张表在列表中出现两次只保存一次。临时表默认会遮住同名普通表，显式设定 `search_path TO public,pg_temp` 后可以选中普通表。加入临时表、物化视图、未记录日志的表、系统表和序列返回 `22023`，指定索引返回 `42809`，找不到模式或表分别返回 `3F000` 和 `42P01`。

在本库强制重启后继续读同一条规则，在两个同名表中分别写入数据，再改名、删除和重建表。预览只包含原来被选中的东区表写入的 22 和改名后写入的 33，重新使用旧表名没有把新表加进规则。另验证了名为 `public__cargo` 的表在重启后仍可单独指定，`public.cargo` 不会匹配它。同一构建中，显式事务的规则回滚和跨连接可见性仍有差距，独立的并发回滚检查也复现了已知的页锁错误。[并发回滚测试](#concurrent-rollback-page-wait) · [注册的协议回归](../tests/logical_tuple_encoding_protocol_e2e_test.py) · [事务对照](#publication-transaction-rollback-baseline) · [耗时](performance-report-2026-10-30.md#publication-qualified-membership-cost)

<a id="publication-transaction-rollback-baseline"></a>
## 2026-11-30 · 回滚同步规则后，实际会同步哪张表

在 PostgreSQL 18.6 上，分别创建、修改和删除发布规则，再回滚到保存点。三次都恢复了原来的规则。构建 `b35629e1` 中，三条命令都报告成功，但回滚到保存点再提交后，新建规则仍在，修改后的规则仍指向新表，删除的规则也没有恢复。单独修改规则并回滚整个事务，再给两张表各写一行，本库的复制输出仍来自新表。

另用两个连接验证。原规则同步账单表 `bills`。第一个连接把规则改成同步退款表 `refunds`，暂时不提交。第二个连接分别写入账单 11 和退款 22，两次写入均成功。第一个连接回滚后，PostgreSQL 的 `pgoutput` 只输出账单 11，本库的逻辑复制预览只输出退款 22。此处分别解读各自格式的实际记录，核对表和数值。此问题涉及发布规则的事务可见性与撤销，另行跟踪。

再分别测试提交和回滚。连接 A 在修改规则前向两张表写入编号 10 和 11，修改后再写 20 和 21。A 暂未提交时，连接 B 写入 30 和 31 并读取复制输出。A 结束后，B 写入 40 和 41，再从相同的复制位置读取完整输出。表中“账单”和“退款”对应实际输出记录的表名。

| 读取时机 | PostgreSQL 18.6 的输出顺序 | 本库 `b35629e1` 的输出顺序 |
|---|---|---|
| A 尚未结束 | 账单 30 | 退款 31 |
| A 提交后 | 账单 30、账单 10、退款 21、退款 41 | 退款 31、账单 10、退款 21、退款 41 |
| A 回滚后 | 账单 30、账单 40 | 退款 31、退款 41 |

同一事务内部，改规则前后的写入分别使用当时的规则。另一个连接在规则提交前写入的账单 30，在 PostgreSQL 上即使等到规则提交后再读，仍会作为账单输出。[PostgreSQL 18.6 复制输出中的表和操作筛选](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/replication/pgoutput/pgoutput.c#L1396-L1420)

另在启用预备事务的 PostgreSQL 18.6 上，用两个连接逐一测试创建、修改和删除规则。第一个连接执行 `PREPARE TRANSACTION` 后，第二个连接查询 `pg_publication_tables`，三种操作都只看到原规则。第二个连接执行 `COMMIT PREPARED` 后才看到更改，执行 `ROLLBACK PREPARED` 后仍看到原规则。每种操作分别测试提交和撤销，共六例。在本库同一构建上，通过 SQL 执行同样的命令并读取数据库保存的发布规则文件。六例都在最终决定前写入了更改，三例撤销后文件也没有恢复。这个对照检查了文件内容，前一段的普通事务测试另行检查了实际复制输出。

另在 `1498718b` 和 PostgreSQL 18.6 上读取预备事务的实际复制输出。规则起初只同步账单。第一个连接写一对账单和退款，把规则改为只同步退款，再写一对，然后执行 `PREPARE TRANSACTION`。第二个连接在等候决定时写入账单 30 和退款 31，做出决定后再写账单 40 和退款 41。提交时，PostgreSQL 依次输出账单 30、账单 10、退款 21、退款 41，本库首条为退款 31。撤销时，PostgreSQL 只输出账单 30 和账单 40，本库只输出退款 31 和退款 41。本库在准备后强制重启再做一遍，原复制槽报告 `55000`，重新建槽后观察到同样的表和数值。这次重启测试从新槽开始读取。

还检查了另一种顺序。写入方在一笔长事务内先后写三对账单和退款。另一个连接在前两次写入之后分别提交规则修改，先切换到退款，再切回账单。读取已提交的复制输出，两库都得到第一对中的账单 10、第二对中的退款 21、第三对中的账单 40。在 `READ COMMITTED`、`REPEATABLE READ`、`SERIALIZABLE` 三种隔离级别下结果相同。这组用例可检查后续修复是否会让长事务错过其他连接已经提交的规则修改。

### 两个连接同时向同一条同步规则加表

让两个连接分别把退款表和扣款表加入原本只含账单表的规则。每轮恢复初始规则，再发出两条命令，收到两个成功答复后核对三张表是否都在。各执行 100 轮，PostgreSQL 18.6 的 100 轮都保留了三张表，本库 `f3874122` 有 8 轮少了一张。本库核对保存的规则文件，PostgreSQL 核对 `pg_publication_tables`。

另让第一个连接修改规则后暂缓提交。第二个连接能修改另一条规则，也能向账单表写入数据。它再修改第一条规则时，PostgreSQL 在设定的 160 毫秒锁等待期限后返回 `55P03`，第一个连接提交后重试成功。本库在第一个连接提交前就返回成功。PostgreSQL 修改发布规则时先锁住对应的发布对象，再重新读取它。[PostgreSQL 18.6 修改发布规则的实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/publicationcmds.c#L1417-L1439)

在三个独立的 `BEGIN READ ONLY` 事务中分别创建、修改和删除规则，PostgreSQL 18.6 三次都返回 `25006`，本库 `f3874122` 三次都报告成功。

<a id="publication-member-lock-baseline"></a>
### 修改同步规则时，哪些表还能写入或清空

用两个连接把一条规则从账单表改为退款表，另有一张标签表始终不参与。分别在修改尚未提交、执行 `PREPARE TRANSACTION` 后、最终撤销后，用第二个连接对每张表插入一行、把它加入另一条新规则、清空它。每次添加成员都用独立的空规则，逐条核对命令标签或错误码。锁等待期限为 150 毫秒。

PostgreSQL 18.6 在前两个阶段都允许向三张表插入数据。把账单或退款加入另一条规则、清空这两张表都返回 `55P03`。相同操作用于标签表则成功。撤销后所有操作成功。本库 `1498718b` 在修改尚未提交时允许把三张表加入其他规则，但清空任一张表都超时。事务进入预备状态后，三张表都能加入其他规则，也都能清空。PostgreSQL 在更换同步成员时，对新加入和被移除的表都取得 `ShareUpdateExclusiveLock`。[PostgreSQL 打开新成员](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/publicationcmds.c#L1548-L1578) · [PostgreSQL 处理要移除的成员](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/publicationcmds.c#L1240-L1256)

另用两条独立连接逐一检查 `LOCK TABLE` 的八种模式。第一个连接持锁，第二个使用 `NOWAIT` 请求一把锁。PostgreSQL 18.6 的 64 种组合均与其锁冲突表一致。本库同一版本中，第一条命令有四种模式返回 `42601`。在可以继续测试的 32 种组合中，有 18 种的成功或错误码与 PostgreSQL 不同。[PostgreSQL 表锁及冲突对照](https://www.postgresql.org/docs/18/explicit-locking.html#LOCKING-TABLES)

<a id="ordinary-table-lock-lifetime"></a>
### 读写语句结束后，另一个连接能否锁表

第一个连接开启事务，分别执行一次普通查询、插入、更新、删除或 `SELECT ... FOR UPDATE`。语句返回后，第二个连接开一个事务，执行 `LOCK TABLE orders IN ... MODE NOWAIT`，记录成功或错误码，然后回滚。每种操作依次检查事务尚未结束、已经预备、最终撤销三个阶段，每个阶段检查八种表锁。测试本库时，每次预备后都重启服务器再连接。

| 第一个连接做了什么 | PostgreSQL 18.6 在事务结束前阻止的表锁 | 本库 `bceebddf` 上的实测差异举例 |
| --- | --- | --- |
| 普通查询 | `ACCESS EXCLUSIVE` | 查询返回后，另一连接可以立即取得这把锁。预备后重启也一样。 |
| 插入、更新或删除 | `SHARE`、`SHARE ROW EXCLUSIVE`、`EXCLUSIVE`、`ACCESS EXCLUSIVE` | 三种写入返回后，另一连接都可以立即取得 `ACCESS EXCLUSIVE`。预备后重启能阻止这把锁，但仍允许 `SHARE`。 |
| `SELECT ... FOR UPDATE` | `EXCLUSIVE`、`ACCESS EXCLUSIVE` | 普通事务和重启后的预备事务都允许这两种请求。 |

最终撤销后，PostgreSQL 允许所有锁请求。两个数据库各运行 120 次请求，PostgreSQL 18.6 全部符合预期。本库有 60 次因四种模式的语法尚未支持而返回 `42601`，另有 18 次成功取得了应当冲突的锁。下面的例子可复现普通查询的差异。[PostgreSQL 表锁冲突表](https://www.postgresql.org/docs/18/explicit-locking.html#LOCKING-TABLES)

```sql
-- 连接一，在已有的 orders 表上运行，保持事务开启
BEGIN;
SELECT id FROM orders WHERE id = 1;

-- 连接二，PostgreSQL 返回 55P03，本库 bceebddf 成功
BEGIN;
LOCK TABLE orders IN ACCESS EXCLUSIVE MODE NOWAIT;
ROLLBACK;

-- 回到连接一
ROLLBACK;
```

<a id="publication-relation-baseline"></a>
### 指定发布表时的差距

另用 PostgreSQL 18.6 和正式旧构建 `c633cd0f` 对照 16 条命令，其中 12 条的命令标签或错误码不同。有 `public.ship` 和 `east.ship` 两张表时，PostgreSQL 能直接添加 `east.ship`、按搜索路径添加 `ship`，也能使用带引号的表名 `east."Quarter.End"`。旧构建拒绝带模式的写法，并在搜索路径从 `east` 开始时仍选中 `public.ship`。PostgreSQL 对添加未记录日志的表返回 `22023`，旧构建允许通过 `ALTER PUBLICATION … ADD TABLE` 加入这类表。以上为旧版结果。[新版表名解析验证](#publication-qualified-membership) · [PostgreSQL 发布规则](https://www.postgresql.org/docs/18/sql-createpublication.html)

另用一张永久表和一张同名临时表对照。在默认搜索顺序下，PostgreSQL 18.6 找到临时表并返回 `22023`。把 `public` 明确放到 `pg_temp` 之前后，发布成功，成员是永久表。构建 `21aeef82` 在默认顺序下也返回了成功并记录永久表。对系统表和序列，PostgreSQL 返回 `22023`，对索引返回 `42809`，本库三项均返回 `42P01`。另在构建 `86b625a3` 用已填充的物化视图建发布，本库返回 `42P01`，PostgreSQL 返回 `22023`。PostgreSQL 的成员目录通过关系 OID 关联表。[PostgreSQL 发布成员目录](https://www.postgresql.org/docs/18/catalog-pg-publication-rel.html)

<a id="conflict-retry-locks"></a>
## 2026-11-30 · 冲突更新重试时只恢复相关的锁

正式构建 `756d7ce0` 在尝试更新冲突行时，只记录编号和目标行当前的锁。等待另一笔写入期间先释放这次尝试新拿到的编号锁。若目标变了，重试前恢复这次尝试的锁。原生回归核对了原先的共享锁恢复为共享、临时取得的锁释放、无关行的锁仍由原事务持有。通过 30 组冲突写入、12 组普通主键写入、单列唯一索引的并发变更，以及已有和旧版待确认事务的重启测试。

[原生锁测试](../tests/lock_manager_concurrency_test.cpp) · [性能对照](performance-report-2026-10-30.md#conflict-retry-lock-cost)

<a id="paired-undo-wal-validation"></a>
## 2026-11-30 · 一次同步保护两处撤销日志

正式构建 `c633cd0f` 撤销普通表的跨页版本更新时，会先准备两处恢复记录。能立即锁住并读取两页时，一次同步之后才修改这两个页。无法一起取得数据页时按顺序撤销。用 48 次更新和 12 次插入核对了同步次数和回滚后的每行数据、唯一索引及另一连接已经提交的写入。

在表文件和日志文件同步前、后分别强制退出，再重启读取并核对先前数据。普通回滚在日志同步返回 `EIO` 后可以重试。18 轮同表并发写入、跨日志段提交与撤销、120 轮同编号待确认事务争用，以及六项原生故障与恢复测试均通过。[原生失败测试](../tests/rollback_update_page_failure_test.cpp) · [性能对照](performance-report-2026-10-30.md#paired-undo-wal-cost)

<a id="ordinary-batch-insert-rollback"></a>
## 2026-11-30 · 普通批量插入出错时仍能撤销整批

正式构建 `65e380a0` 让一条普通批量插入语句负责整批撤销。协议回归覆盖 `VALUES`、`INSERT SELECT`、插入前检查、外键、冲突处理和普通主键并发。六项 C++ 回归覆盖整批撤销、索引写入失败、保存点、插入前后触发器失败和执行抛出异常。测试核对错误后的结果、已提交和此前保留的记录。现有客户端协议、重启恢复和 PostgreSQL 对照回归也通过。[原子性测试](../tests/insert_statement_atomicity_test.cpp) · [插入故障测试](../tests/insert_index_failure_savepoint_test.cpp) · [性能对照](performance-report-2026-10-30.md#ordinary-batch-insert-cost)

<a id="primary-key-concurrent-writes"></a>
## 2026-11-29 · 主键等待并发写入结束后再判断是否重复

正式构建 `2be29ea8` 和 PostgreSQL 18.6 各通过 42 个双连接对照用例。30 个 `INSERT ... ON CONFLICT DO UPDATE` 用例覆盖读已提交、可重复读和可串行化。12 个普通 `INSERT` 和 `UPDATE` 用例覆盖先写入、改号和删除的事务提交或回滚。后来的语句先等待，根据结果写入、报 `23505`，或在较高隔离级别的部分冲突中报 `40001`。在冲突判断中重试时，序列默认值仍只求值一次。带 `RETURNING` 的用例同时核对了更新前后读到的值。

另外核对 `smallint`、`bigint`、长文本、具名主键和复合主键，以及明确指定主键的 `DO NOTHING`。事务预备后强制重启，再提交或撤销。普通 `UPDATE` 和 `ON CONFLICT` 都能等旧编号释放。测试覆盖了使用新版写入和使用较早版本创建的待确认状态，并在决定后再次重启核对数据。已注册的冲突、唯一约束、客户端协议和非主键并发回归也通过。范围为受测的普通非分区表。[注册回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#primary-key-write-scaling-cost)

<a id="prepared-wal-tail-validation"></a>
## 2026-11-29 · 结束待确认事务时从最新日志查起

正式构建 `8fa45f95` 从末尾跟随已经校验的日志位置，找到目标事务的准备记录就结束查找。遇到无法校验的位置、正在移动的日志末尾或跳段空白，会改用逐条读取。日志格式沿用已有版本。

通过了跨日志段的提交和撤销、强制重启、与 PostgreSQL 18.6 对照的 120 轮同编号争用，以及咨询锁回归。六项 C++ 回归覆盖日志首条记录、截断、日志读完、预备事务、专用索引和时间线归档。已有导入、唯一约束与 PostgreSQL 协议入口测试通过。状态文件故障专项在首轮遇到一次启动连接异常，使用同一正式构建复跑四种提交或撤销组合，全部通过数据可见性和重启核对。[原生日志测试](../tests/wal_basic_test.cpp) · [性能对照](performance-report-2026-10-30.md#prepared-wal-tail-cost)

<a id="upsert-current-unique-row"></a>
## 2026-11-29 · 导入按原事务结束后的记录决定是否更新

正式构建 `f83df539` 在未启用行级权限的普通非分区表中指定非主键唯一约束或索引后，会先等待正在修改冲突记录的事务。提交后按最新记录判断 `WHERE`，并返回准确的修改前后值。原记录换号或被删除时，读已提交可以用空出来的编号插入。等待期间发现记录版本已不符合事务原快照时，可重复读和可串行化返回 `40001`。等待后重试仍使用原来计算出的序列默认值。

与 PostgreSQL 18.6 对照了新写入提交或回滚、只有行锁、随后改号、锁等待超时、外键、其他唯一约束、列权限和 `RETURNING` 类型。另用本库验证了预备事务重启后可结束，以及原先提交或撤销的记录能按决定读回。简单和扩展协议回归均通过。普通主键仍需独立验证。[回归源码](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能](performance-report-2026-10-30.md#upsert-current-unique-row-cost)

<a id="primary-conflict-wait-baseline"></a>
## 2026-11-29 · 导入等待另一笔事务修改主键的对照

PostgreSQL 18.6 通过了 30 个双连接用例。先写入的连接分别尝试插入、改其他字段、改主键、删除，以及锁住记录后再改主键。每种情况核对提交或回滚，并分别采用读已提交、可重复读和可串行化。第二个连接会等待，测试同时核对 `RETURNING` 里的旧值和新值。每条拟插入记录只执行一次序列默认值。

如果第一个连接在第二个连接开始等待前已经改号或删除，提交后第二个连接可以使用腾出的主键。若它先锁住记录，在第二个连接等待期间才改号，可重复读和可串行化会返回 `40001`。在本库正式构建 `b4139418` 上，前一笔写入尚未提交时，受测导入可提前返回 `XX000`。另一次改号尚未结束时，第二个连接提前写入旧主键，导致先写入的连接回滚时返回 `58030`。[PostgreSQL 唯一性保证](https://www.postgresql.org/docs/18/index-unique-checks.html) · [隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html)

另用普通 `INSERT` 和 `UPDATE` 对照 12 个双连接用例。PostgreSQL 18.6 等先写入、改号或删除的事务结束，之后根据编号是否仍被占用决定写入结果。正式构建 `f83df539` 在第一笔普通插入回滚前就返回重复编号。第一笔普通更新把主键 10 改到 20 时，第二笔普通插入可提前使用 10，随后第一次回滚返回 `58030`。[新版验证](#primary-key-concurrent-writes) · [按表大小的计时](performance-report-2026-10-30.md#unique-arbiter-scaling-baseline)

<a id="reject-duplicate-updates-one-statement"></a>
## 2026-11-29 · 一批导入重复修改同一条记录时撤销整批

正式构建 `b4139418` 和 PostgreSQL 18.6 的四种目标都返回 `21000`。覆盖主键、单列唯一约束、具名复合约束和显式复合唯一索引。语句第一次已经修改目标后，第二次即使附带为假的条件也会报错。如果第一次的条件为假，第二次可以修改。第一条改用另一个编号后，第二条也可以使用刚腾出的编号。同一事务的上一条语句修改的记录仍能继续更新。

通过注册的协议用例核对出错后的保存点、语句结果和较早写入的数据。独立对照还覆盖回滚、重启以及主键索引和普通表扫描。并发更新的测试按冲突目标单列。[注册协议回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [非主键唯一编号并发](#upsert-current-unique-row) · [主键并发对照](#primary-conflict-wait-baseline) · [性能](performance-report-2026-10-30.md#repeated-import-update-cost)

<a id="rollback-batched-table-sync"></a>
## 2026-11-29 · 批量撤销时合并表文件同步

正式构建 `42bc2e15` 在 48 次更新和 12 次插入的用例中，将普通回滚的表文件同步从 110 次降到 1 次，将撤销预备事务的表文件同步从 109 次降到 1 次。分别在文件同步前后强制结束进程，重新打开后逐行核对数据、唯一编号与之前已提交的记录。普通回滚在同步返回 `EIO` 后可以重试，重启后数据正确。用 PostgreSQL 18.6 对照了两种回滚的可见结果。

还检查了多表撤销、保存点、索引范围读取与重启，以及已有原生回滚失败和两阶段事务用例。18 轮同表不同编号的并发提交与回滚也通过了强制重启后的数据核对。集中同步表数据前，页改动仍有日志保护。[注册回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [回滚与写入错误测试](../tests/rollback_update_page_failure_test.cpp) · [性能对照](performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

<a id="prepared-name-decisions"></a>
## 2026-11-29 · 同一个预备事务编号只接受一个最终决定

正式构建 `d294ddea` 和 PostgreSQL 18.6 各通过 120 轮四连接争用。每轮仅一个提交或回滚成功。事务正在处理时，竞争请求可以收到 `55000`。事务已经结束后，再请求同一编号会收到 `42704`。两笔事务同时尝试预备同一个编号时，失败的一方收到 `42710`。[PostgreSQL 18.6 的编号处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c)

验证了更改数据的事务在强制退出前后还能正确读取，也覆盖重复使用已经结束的编号时，事务持有的咨询锁不会提前释放或留下。普通导入等待和 PostgreSQL 协议入口测试通过。[咨询锁回归](../tests/advisory_lock_e2e_test.py) · [导入等待回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#prepared-name-decision-cost)

通过两个独立进程验证了同一个编号会被限制，另一编号仍可使用。给正式构建注入一次状态文件删除失败后，重发同一个决定仍可收到第二次成功提示，重发相反决定会收到 `XX000`。实际数据在再次读取及重启后都符合第一次的决定。构建 `b35629e1` 已修复受测的一次文件清理故障。[新版结果](#prepared-terminal-name-reuse)

<a id="prepared-name-reuse-after-cleanup-failure"></a>
### 旧版遗留的状态文件会挡住同名事务

在正式构建 `f83df539` 上分别提交或撤销一笔预备事务，并让系统在删除状态文件时返回一次 `EIO`。连接收到成功回应，查询结果也符合决定。但给另一笔事务使用同一编号时，数据库返回 `42710`，新写入随回滚撤销。旧文件实际仍在磁盘上。单独启用日志查找优化的构建也复现了这个问题。

PostgreSQL 18.6 的 SQL 对照在提交或撤销后可立刻用同一编号预备新事务，最终查询核对了每笔事务的写入。这个对照使用正常磁盘操作。PostgreSQL 在内存中移除已结束的事务，之后清理以内部事务号命名的状态文件。恢复时也会清理已经提交或撤销的状态文件。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c)

独立存储测试发现，`d294ddea` 在空工作目录第一次预备事务时还没有 `info` 目录，会报错。`0772483d` 先创建目录再锁定编号，已通过原生专用索引、跨进程预备事务和跨连接锁测试。正式构建还通过了服务端的 120 轮四连接争用、咨询锁和常规协议回归。[空目录与专用索引回归](../tests/specialized_index_dml_test.cpp)

另外用两个普通角色和两个数据库核对结束事务的权限。PostgreSQL 18.6 拒绝另一角色结束事务，返回 `42501`。有权限的角色连接其他数据库时收到 `0A000`。`d294ddea` 在这两种情况都接受了回滚。事务所有者、同库的管理员及改名后的原角色都能结束事务。这组权限差距按用户要求暂缓。[PostgreSQL 18.6 的权限与数据库检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c)

<a id="signed-integer-unique-tests"></a>
## 2026-11-29 · 写入整数最值、空值和重复编号

正式构建 `a83ea858` 与 PostgreSQL 18.6 对照了 `smallint`、`integer`、`bigint` 的最小值、最大值、NULL 和带前导零的等价写法。覆盖不同列布局、同表多个 NULL、插入及更新重复编号、编号重新使用、存储的生成列和二进制输入输出。旧版在写入 `-9223372036854775808` 后用 `RETURNING` 立即读取时会返回空字符串。新版按行记录中的空值标记读取该列，文本和二进制结果都正确。[常规协议回归](../tests/unique_update_batch_protocol_e2e_test.py) · [插入耗时](performance-report-2026-10-30.md#signed-integer-unique-cost)

另用 `0ae28dfe` 创建数据目录，再由新版打开，删除旧行并重新使用最小的 `bigint`。未提交时强制结束进程，重启读到原来的记录。提交后强制结束，再启动时读到新记录和存储的最小值。全套 PostgreSQL 协议入口和相邻约束测试同时通过。

<a id="prepared-waiting-writers-tests"></a>
## 2026-11-29 · 编号仍有连接等待时可以结束预备事务

普通表用 `PREPARE TRANSACTION` 留下尚未提交的编号后，强制关闭程序并重新启动。在等待语句仍运行时执行 `COMMIT PREPARED`，后来的导入会跳过该编号。执行 `ROLLBACK PREPARED` 时，等待的写入可以使用该编号。等待方先写同表其他记录的用例也通过了，重新启动后数据与事务决定一致。旧版 `015764f9` 在有等待方时返回 `XX000`。[注册协议回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [PostgreSQL 18 两阶段提交](https://www.postgresql.org/docs/18/sql-prepare-transaction.html)

正式构建 `0ae28dfe` 另通过了普通插入等待旧编号释放、40 轮四连接争用，以及同表两个预备事务重启后依次提交和回滚的用例。测试也确认了等待编号时修改表结构仍会超时，并覆盖本机直接调用的预备事务、原生逻辑解码和已有专用索引。[测试源码](../tests/on_conflict_constraint_protocol_e2e_test.py) · [性能对照](performance-report-2026-10-30.md#prepared-waiting-writers-cost)

另测四个连接争着提交或回滚同一笔预备事务。`0ae28dfe` 在 96 轮中有 45 轮给出多次成功响应，部分轮次同时报告提交和回滚成功。PostgreSQL 18.6 每轮只有一个成功响应。后续正式构建的修复见上方的同编号用例。

<a id="upsert-repeated-update-baseline"></a>
## 2026-11-29 · 批量写入重复更新同一行的对照

PostgreSQL 18.6 在主键、单列唯一约束、具名复合约束和显式复合唯一索引四类目标上均返回 `21000`。以 `a83ea858` 构建的本库在这四类用例上都返回内部错误 `XX000`。下例使用单列唯一约束。PostgreSQL 会撤销整条插入语句，订单 1 的数量仍为 7。[PostgreSQL 18.6 写入执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c)

```sql
CREATE TABLE work_orders (id integer PRIMARY KEY, code integer UNIQUE, quantity integer);
INSERT INTO work_orders VALUES (1, 10, 7);
INSERT INTO work_orders VALUES (2, 10, 8), (3, 10, 9)
    ON CONFLICT(code) DO UPDATE SET quantity=excluded.quantity;
SELECT id, quantity FROM work_orders ORDER BY id;
```

在 PostgreSQL 中，如果 `WHERE` 只允许第二条更新，语句会返回一条成功记录。第一条已更新时，即使第二条 `WHERE` 为假，也会返回 `21000`。若第一条改用另一编号，第二条能插入到刚空出的编号。同一事务的前一条语句写入的行仍可作为本条语句的目标。[数据库行为对照](postgresql-comparison.md#repeat-upsert-on-one-row)

并发对照还复现了 `a83ea858` 的两个独立问题。等待别的事务更新后，条件判断仍可能读取旧值。等待期间冲突编号被移走时，写入可能报内部错误。PostgreSQL 18.6 在对应的读已提交用例中使用更新后的值，或复用已计算的默认值重试插入。

<a id="upsert-row-policies-baseline"></a>
## 2026-11-29 · 导入更新前后怎样检查行权限

用普通角色对非分区表执行指定唯一列的 `ON CONFLICT DO UPDATE`。PostgreSQL 18.6 通过四组对照，分别核对写入前后的行权限、整批撤销、等到另一连接提交后的记录权限，以及权限检查与 `CHECK` 约束的先后顺序。受测语句中的冲突 `WHERE` 为假时，结果为 `INSERT 0 0`。需要更新的记录若不符合权限规则，则返回 `42501`。[PostgreSQL 18 行权限文档](https://www.postgresql.org/docs/18/sql-createpolicy.html)

正式构建 `a83ea858` 在对应四组对照都出现差异。进一步逐项回滚并重试时，拟插入记录、旧记录或更新结果未通过 `SELECT` 规则的三种情况都返回了写入成功。触发 `INSERT WITH CHECK`、`UPDATE USING` 或 `UPDATE WITH CHECK` 拒绝的三个用例返回 `XX000`。同一输入同时不符合读取规则和 `CHECK` 约束时返回 `23514`。`DML-02` 和 `SEC-08` 仍为部分实现。[执行顺序](postgresql-comparison.md#upsert-row-policy-order)

<a id="targeted-conflict-ignore-tests"></a>
## 2026-11-29 · 等另一笔写入结束后跳过重复编号

在 PostgreSQL 18.6 和本库正式构建 `015764f9` 上核对普通非分区表。三种目标分别是单列唯一约束、具名复合唯一约束、显式复合唯一索引。默认隔离级别等待第一笔写入结束，再根据提交或撤销决定跳过或插入。可重复读和可串行化在旧快照看不到已提交的冲突行时返回 `40001`。核对了二进制参数、`RETURNING`、同一批写入里的重复编号和 `NULL`，以及语句里的独立查询是否仍读取原来的快照。[协议回归](../tests/on_conflict_constraint_protocol_e2e_test.py) · [PostgreSQL 18 隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html)

目标编号冲突时可跳过该行。目标编号可用但主键重复时，整条语句撤销。检查约束、默认值、自动编号和列读取权限也通过了用例。跳过时会释放仅用于这次检查的锁，较早已写入的记录仍受保护。强制终止程序后，预备事务继续保护编号。等待超时并退出后，可以执行提交或回滚，之后重试写入并在再次重启后读取结果。[协议和恢复回归](../tests/on_conflict_constraint_protocol_e2e_test.py)

在 `015764f9` 上，重启后另一连接正在等待编号时，`COMMIT PREPARED` 返回 `XX000`。同表两条不同记录由两个事务分别进入预备状态时，本库也复现了结束失败。PostgreSQL 18.6 通过了这两种用例。并发 `DO UPDATE` 仍可能用到旧记录。单条语句重复更新同一目标、等待中的冲突行改号后重试插入，都复现了 SQLSTATE 差异。[PostgreSQL 18.6 两阶段事务实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c)

<a id="immediate-unique-concurrency-tests"></a>
## 2026-11-29 · 两笔事务写同一个唯一编号

在 PostgreSQL 18.6 和本库正式构建 `1ca37b39` 上重跑注册的双连接用例。单列约束、复合约束和显式唯一索引都覆盖了 INSERT 和 UPDATE 的四种配对。先写入的事务未完成时，后来的同编号写入等到超时并返回 `55P03`。前一笔提交后，重试返回 `23505`。前一笔回滚后，重试成功。删除已提交后，另一笔事务可以用 `UPDATE RETURNING` 复用原编号。一个普通 UPDATE 也能使用同一语句中先处理的记录已经腾出的编号。[协议回归](../tests/unique_update_batch_protocol_e2e_test.py)

核对了数值、浮点正负零、定长文本的尾部空格及很长的公共前缀。可重复读事务即使已开始读取，也会正确处理后来提交的重复编号。行级权限隐藏的记录仍参与唯一性检查。用文本和二进制参数执行 INSERT 时，失败的语句只返回错误。正式构建的 40 轮六连接并发测试中，每轮只允许一笔写入成功。其余 200 笔竞争写入返回 `23505`。

旧版建立的数据由新版开启并重启。崩溃撤销未提交写入，已提交的记录继续参与唯一性检查。预备的普通 INSERT 和 UPDATE 重启后仍会阻止写入同一编号。预备事务提交后保留该编号，回滚后释放该编号。既有的可延迟检查、外键和相关插入语句通过定向回归。[性能对照](performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

<a id="unique-page-status-tests"></a>
## 2026-11-29 · 批量改号后的重复检查和恢复

用 PostgreSQL 18.6、旧版和新版核对 `smallint`、`integer`、`bigint` 的最小值、多个空值、空字符串与长文本所在的行。已占用的编号返回 `23505`，释放后可以在下一次更新复用。普通主键、显式唯一索引、复合唯一键、两种协议、保存点与既有可延迟约束通过定向回归。行级权限隐藏的编号仍会参与唯一性检查。[协议回归](../tests/unique_update_batch_protocol_e2e_test.py)

用旧版写入 96 行数据，再用新版启动。测试进程分别在未提交和已提交时被强制结束。重启后核对全部行，再试写已占用和已释放的编号。原生事务状态读取、浮点键、预备事务与外键回归也通过。[性能对照](performance-report-2026-10-30.md#unique-page-status-cost)

<a id="unique-reuse-concurrent"></a>
## 2026-11-29 · 等原事务释放旧编号

两条真实客户端连接分别删除或改动含有两列唯一编号的记录，以及尝试复用旧编号。原事务未结束时，相同编号等到 `lock_timeout` 后返回 `55P03`。只有其中一列相同的独立记录可以继续写。旧版 `dbb50ba4` 在同一用例直接返回 `23505`。

发送复用编号的请求后，测试确认连接尚未返回，再提交或撤销原来的修改。提交删除或把其中一列改成 `NULL` 后，复用成功。回滚改号则返回 `23505`，原编号仍在。可重复读使用已建立的旧快照，检查唯一性时仍能看到另一连接提交的结果。另测试了撤销到保存点，以及用 `SET CONSTRAINTS` 检查此前暂存的编号。完整过程在 PostgreSQL 18.6 和常规构建 `b86eea57` 上通过。[协议回归](../tests/unique_update_batch_protocol_e2e_test.py)

有相同长前缀的两个编号可以分别使用。只锁住记录时，冲突仍直接报重复。实际等待超出 `statement_timeout` 返回 `57014`，回滚到保存点后事务可以继续写入。用 `UPDATE RETURNING` 复用编号时，第三个连接可以同时写入不同的编号。旧编号释放后，等待的客户端收到更新后的记录。

用旧版创建数据并以新版打开。强制终止数据库进程后，未提交改动撤销，已预备事务继续保护旧编号和新编号。提交预备事务后可以复用旧编号，回滚预备事务则保留旧编号。提交结果在再次重启后仍可读取。另通过文本和二进制结果验证、约束原生测试及相邻协议回归。[性能对照](performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

<a id="deferrable-unique-statements"></a>
## 2026-11-29 · 在一条语句里交换唯一编号

用 `dbb50ba4` 的常规 CMake 构建测试普通表。PostgreSQL 18.6 对照覆盖列上写的约束、表上写的约束、命名与自动命名、单列与多列。语句结束时仍有重复值则返回 `23505`，表中数据保持原值。简单协议以及扩展协议的文本和二进制 `RETURNING` 都通过验证。普通唯一约束仍在写每行时检查。[协议回归](../tests/unique_update_batch_protocol_e2e_test.py)

在显式事务中核对了 `SET CONSTRAINTS`、按约束名切换、`NULL`、回滚到保存点、先插入重复行再删除、表和列及约束改名、删除约束和清空表。两个连接写同一编号时最多一个事务可以提交。不同编号的写入可以继续。可重复读事务核对了另一个连接已提交的冲突值。

用旧版建表再切换到新版，测试无效预备事务和未提交改动在重启后的撤销。有效预备事务重启后仍能保护编号，分别验证了提交和回滚。定向原生测试还覆盖原有可延迟约束、普通唯一编号、浮点键和外键。[性能对照](performance-report-2026-10-30.md#deferrable-unique-cost)

<a id="deferred-parent-batch-tests"></a>
## 2026-11-29 · 同一外键的多个旧键一起检查

用 `145b0277` 的常规 CMake 构建验证 PostgreSQL 协议，使用 PostgreSQL 18.6 复核命令结果、SQLSTATE 和事务状态。复合键包含数值列，覆盖等值的不同小数位数、真正的空值、重复进入队列的旧键和替代记录。只修复部分记录时返回 `23503`。切回立即检查成功后回滚到保存点，可恢复之前排队的事件。也核对了指定约束的切换以及 `NOT VALID` 留下的无关旧记录。[协议回归](../tests/autocommit_deferred_constraint_protocol_e2e_test.py)

两个旧编号的同时修改分别阻止同编号的并发引用，无关编号的写入可以提交。可重复读事务会在提交时发现另一个连接已确认的旧编号引用，并撤销改动。

用旧版创建数据库后切到新版，验证部分修复的预备事务会失败，进程强制终止时未提交修改会撤销。完整修复后，重启能恢复两个旧键的锁。分别执行预备事务的提交和回滚，再核对两表数据。相关原生外键值测试共通过 109 项。[性能结果和复现](performance-report-2026-10-30.md#deferred-parent-batch-cost)

<a id="deferred-key-index-checks"></a>
## 2026-11-29 · 通过唯一索引检查提交时的外键

用 `e0b36780` 的正常 CMake 构建与 PostgreSQL 18.6 对照客户端结果。外键值原生测试共通过 109 项。

测试在临时数据库的索引中造出两条错误的映射，一条指向空值，另一条指向不同的编号。两种写入都在提交时被拒绝。移除有效记录的索引条目后，扫描表仍能找到该记录，提交成功。也核对了空字符串、SQL 空值和共享前缀的长字符串，以及切回延迟模式后删除之前已检查的键。[原生测试](../tests/foreign_key_full_value_test.cpp) · [客户端测试](../tests/autocommit_deferred_constraint_protocol_e2e_test.py)

重新运行同一键和不同键的并发、改名、保存点和强制终止进程用例。提交和回滚的行为与上轮一致，重启后预备事务所持的键锁仍生效。[前一轮参考](#deferred-parent-keys) · [性能报告](performance-report-2026-10-30.md#deferred-key-index-cost)

<a id="deferred-parent-keys"></a>
## 2026-11-29 · 普通表被引用键的延迟检查

用 `4e25c2ed` 的正常 CMake 构建与 PostgreSQL 18.6 对照。七个相关 C++ 测试程序通过，跨进程锁测试共核对了 166 项。

同一事务先改被引用的键，再改引用表时可以提交。删除被引用行后补回旧键也可以提交。仍有失效的引用时，`COMMIT`、`PREPARE TRANSACTION` 和 `SET CONSTRAINTS … IMMEDIATE` 都会返回 `23503`。已对照同表自引用、多行删除、保存点、重命名表或约束，以及删除有待处理检查的外键。失败后核对了两张表的实际行值和事务状态。[客户端回归](../tests/autocommit_deferred_constraint_protocol_e2e_test.py)

两个连接写入时，同一键发生冲突，独立的整数键和复合键可以继续。数值键 `10.000` 和 `10.00` 会正确互相等待。在 `REPEATABLE READ` 中，如果另一连接在旧快照建立后提交了对旧键的引用，持有旧快照的事务提交时报 `23503`。跨进程回归检查共享、冲突、锁升级、保存点回滚和预备事务恢复，受测的所有键共用一个锁文件。[跨进程测试](../tests/long_resource_lock_test.cpp)

强制终止进程后，未提交的两表修改被撤销，已提交的修改重启后仍能读回。对预备事务，重启后旧键仍受保护，另一编号可用，提交预备事务后两表显示新值。核对了简单查询和扩展协议的文本、二进制结果。显式 `RESTRICT` 的 SQLSTATE 仍与 PostgreSQL 不同，复杂比较规则下不同键仍可能互相等待。[两轮性能对照](performance-report-2026-10-30.md#deferred-parent-keys-cost)

<a id="foreign-key-generation-expression"></a>
## 2026-11-29 · 改存储公式时的外键检查

用 `a55903cd` 构建的程序和 PostgreSQL 18.6 对照。早期五种 SQL 中，旧版全部拒绝。新版与参考端都完成三种合法修改，并在另外两种修改会破坏外键时返回 `23503`。扩展的 19 项状态与结果一致，包含入向和出向外键、自引用、复合键、空字符串与空值、临时表、同一事务内删除和回滚，以及两种引用方向上的 `NOT VALID`。普通外键声明为 `ON UPDATE CASCADE` 时，改公式失败后子表记录保持原值。[公开客户端回归](../tests/generated_column_kind_protocol_e2e_test.py)

强制结束进程后，分别核对未提交时恢复旧公式及旧行、提交后保留新公式及新行。还核对旧版创建的数据、外键状态、文本和二进制返回值以及子表文件。两个连接的测试中，修改等待引用表写入完成。写入提交后，改公式检查新写入的记录并返回 `23503`，删除冲突记录后可以重试。七个外键相关 C++ 测试程序通过，普通约束的客户端回归核对了 142 个主流程和 12 个冷启动动作。[约束客户端回归](../tests/constraint_not_valid_protocol_e2e_test.py)

改公式及索引相邻测试的 308 项和 82 项结果分别与参考端一致。数组与自定义域的两套回归通过。带引号的系统表测试仍有与旧版相同的 20 项差异。

目标表有未处理的外键事件时返回 `55006`。该表没有事件时，声明可延迟的已验证外键仍在改公式命令内检查。后续对照已验证，更新被引用的键后，目标表在待处理检查结束前会拒绝重算。分区表和递归修改子表仍有差距。[后续检查](#deferred-parent-keys) · [手册示例](MANUAL.md#change-generated-product-code) · [性能报告](performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

<a id="transaction-backup-nested-file-tests"></a>
## 2026-11-29 · 改表备份中的多层目录和恢复

用旧版生成数据库并用新版打开。在 ext4 上检查等待提交的备份，共 60 个文件和 11 个目录，逐项对照文件名、字节数和 SHA-256。公开回归额外检查同名文件位于不同子目录、零字节文件、空目录、二进制内容及权限，强制结束进程后再次核对。单独验证稀疏文件的逻辑字节及旧目录中符号链接的既有复制行为。

在同步备份子目录文件时注入 I/O 错误，客户端报错，旧公式仍可查询，临时备份被清理。正常执行后在提交前强制结束进程，重启恢复旧公式、行值和子目录。另在复制期间直接结束进程，两个版本均保留了旧数据和一份未发布的临时目录。公开冷启动测试通过建表、改表、删表、预备事务和已提交备份清理场景。另与 PostgreSQL 18.6 核对 308 项公式及 82 项索引结果，和旧版一致。相邻的带引号系统目录测试保留原有 20 项差异。[公开冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [耗时和 I/O 对照](performance-report-2026-10-30.md#transaction-backup-nested-file-cost)

<a id="column-definition-autocommit-tests"></a>
## 2026-11-29 · 单独更改列公式和默认值的恢复测试

用旧版创建并写入数据库，再用新版打开同一数据目录。旧版改虚拟公式时的临时快照包含 93 个文件，共 491,272 字节，里面有无关表的数据。新版在相同夹具中记录表定义、三份系统目录、统计数据和可复用的对象编号，共六个路径。九次观察到的恢复文件为 28,682 至 28,765 字节。修改前后及重启后核对四张表的数据文件哈希、权限和 inode。[性能对照](performance-report-2026-10-30.md#column-definition-autocommit-cost)

六次在提交前强制结束进程，覆盖表定义、统计、公式目录、依赖目录、编号计数器和可复用编号清单。重启恢复了旧数据、公式、目录及原有统计。另有三次在提交日志已写入、恢复文件还未删除时强制结束进程，更换公式、取消存储公式和修改依赖序列的默认值都保留下来。额外注入一次目录写入错误，原连接报错后仍能读到旧定义。取消和回滚后的下一次编号分配也做了检查。

扩展的公开回归检查普通和预编译请求，包括非空公式修改失败、成功改公式、取消公式、修改或移除普通默认值以及写入结果。对照 PostgreSQL 18.6 的原 308 项公式、82 项索引和 9 项统计结果保持一致。显式事务的保存点及两连接等待通过，另验证扩展协议隐式事务在中途强退后能恢复。9 个生成列及改表相关 C++ 测试程序通过，创建表的两个恢复测试和更改视图名称的两个客户端回归也通过。相邻带引号的系统目录测试仍有旧版的 20 项差异。[公开回归](../tests/generated_column_kind_protocol_e2e_test.py)

<a id="replace-generation-expression"></a>
## 2026-11-29 · 修改已有表的计算公式

用 100 元订单验证九折公式。写入后更换公式，旧订单金额从 100 变为 90。删除公式后旧值仍为 90，新订单可以手工填 80。本库和 PostgreSQL 18.6 运行相同手册 SQL，结果相同。[手册示例](MANUAL.md#replace-order-formula) · [客户端回归](../tests/generated_column_kind_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 对照的内容 | 上版 `a27696c7` 一致项 | 本版 `d1107c03` 一致项 |
|---|---:|---:|
| 改公式、取消公式、约束、临时表和不同类型 | 136/308 | 308/308 |
| 普通、唯一、复合、部分及哈希索引 | 16/82 | 82/82 |
| 更新目录后保留或清除统计数据 | 5/9 | 9/9 |
| 上轮发现的改公式缺口 | 21/62 | 62/62 |
| 上轮的公式声明 | 232/232 | 232/232 |
| 合法公式、限定列名和读取结果 | 305/305 | 305/305 |
| 数组加列及复制表结构 | 75/75 | 75/75 |
| 写入、约束和返回结果 | 115/116 | 115/116 |

普通查询和预编译的文本、二进制结果核对列名、类型、行值、空值、命令标签与事务状态。错误用例核对 SQLSTATE。更换存储列公式时，除零和唯一索引冲突都会恢复旧值。原生测试确认重算不会执行行级 INSERT 触发器，普通索引、哈希和 Bloom 索引仍能找到新键。另一次在同一条命令中更换两列的公式，并验证自增编号继续递增。统计文件回归的 580 项检查通过。[触发器与索引回归](../tests/generated_insert_trigger_test.cpp)

**文件与恢复。** 验证虚拟列改公式和存储列取消公式时，数据文件的 inode 和哈希都保持一致。更换存储公式会写入新的数据文件。用旧版创建表并写入记录，换用新版后运行失败的公式修改，再回滚到保存点。分别强制关闭进程，检查已提交的两种更换、未提交的更换和取消、已提交的取消。重启后核对每行值、真实空值、普通列能手工写入，并检查 `pg_attribute`、`pg_attrdef` 和其余列的统计数据。参考端执行同样的事务和普通提交、回滚。在两连接测试中，改表等待已读取旧数据的事务结束，超时报 `55P03`。该事务完成后重试成功，新查询读到新值。

9 个相关 C++ 测试程序全部通过。相邻的 11 套客户端测试中有 10 套通过，带引号的系统表测试仍出现与旧版相同的 20 项差异。进一步的缺口包括递归更改子表、分区表、完整的公式类型转换和对象依赖记录。普通写入中按原公式计算存储列时，除零错误码仍有已知差异。普通表涉及外键的存储列重算已在后续更新中验证。[本轮耗时](performance-report-2026-10-30.md#replace-generation-expression-cost) · [后续外键测试](#foreign-key-generation-expression)

<a id="generated-formula-checks"></a>
## 2026-11-29 · 建表时检查计算公式

如果订单金额公式写成 `unit_price * quantitty`，但表中的数量列叫 `quantity`，现在执行建表或加列就会得到 `42703`。直接或间接把另一个计算列写进公式会得到 `42P17`。建表时可以引用写在后面的普通列。用一条 `ALTER TABLE` 依次加列时，公式只能引用当时已存在的列。[SQL 示例](MANUAL.md#order-formula) · [公开回归](../tests/generated_column_kind_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 对照的内容 | 上版 `1b83e958` 一致项 | 本版 `a27696c7` 一致项 |
|---|---:|---:|
| 公式的声明、加列顺序及出错后的表结构 | 105/232 | 232/232 |
| 合法公式、带模式或表名的列引用、复制表结构后的读写 | 251/305 | 305/305 |
| 数组切片、类型匹配、日期和自定义函数等边界情况 | 14/56 | 44/56 |
| 上一轮的生成列声明及类型 | 409/438 | 417/438 |
| 上一轮的数组、复制结构和继承 | 75/75 | 75/75 |
| 上一轮的写入和约束 | 115/116 | 115/116 |

对照覆盖普通 SQL、预编译文本和二进制结果。比较命令状态、错误码、列名、类型、每行值和空值。单独用日期列核对 `EXTRACT`，还对照了常用字符串和数组函数、带标点的引号列名、域转换、自定义函数、同名函数的查找顺序、建表时引用后面的列以及加列失败后目录是否残留。

先用旧版保存两条记录，再在新版回滚一条失败的多列修改。在同一事务中添加另一条合法公式并提交。重启后检查新列、两条结果和 SQL 空值。另一次在加完存储列但尚未提交时强制结束进程。重启后只读到已提交的列。PostgreSQL 参考端使用正常提交和回滚。

11 个相关 C++ 测试程序通过。默认值相关的另两个原生测试和一套客户端测试也均通过。另一组 11 套客户端测试中 10 套通过。有引号的系统表测试仍有与上版完全相同的 20 项失败。原来的存储生成列差异还包括复合类型、表行类型和对已有记录的表加数组域。56 项边界检查中仍有 12 项差异，包括数组切片边界中的未知列、不匹配的结果类型、部分内置运算输入，以及自定义函数的可变性或错误码。旧版已保存的表限定名在复制时的处理及 `tableoid` 的实际求值仍待验证。另有 62 项修改现有公式的观察，两版均为 21 项一致。这两种操作已在[后续版本](#replace-generation-expression)补上并复测。[读写耗时](performance-report-2026-10-30.md#generated-formula-cost)

<a id="generated-kind"></a>
## 2026-11-29 · 自动换算的列在什么时候计算

手册里的同一条班次记录先填 2 小时，再改成 3 小时。新版 `1b83e958` 和 PostgreSQL 18.6 分别返回了 120 和 180 分钟。没有约束或查询需要的公式也不必在写入时计算。例如把工时 0 写入表中可以成功，只查询工时也能成功。真正读取 `60 / hours` 时才会收到除零错误。如果该列声明为 `NOT NULL` 或被检查约束用到，写入时就会检查。新版与 PostgreSQL 通过了同一个客户端测试。[手册 SQL](MANUAL.md#generated-minutes) · [可运行的回归测试](../tests/generated_column_kind_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 对照的内容 | 旧版 `f245422f` 一致项 | 本版一致项 |
|---|---:|---:|
| 建表、加列、改类型和公式中的引用 | 253/438 | 409/438 |
| 数组加列、复制表结构、继承、临时表及不同模式 | 27/75 | 75/75 |
| 写入、约束、写入后返回计算值和批量失败 | 96/116 | 115/116 |
| 上次的分组、排序及生成列用例 | 267/268 | 268/268 |
| 上次按工时筛选的用例 | 168/168 | 168/168 |

表中一项对应一次命令或一次查询结果。同一句查询可能分别走普通查询、预编译文本或二进制三种方式。比较结果行、空值、列名、类型和格式、命令标签及事务状态，报错时比较 SQLSTATE。在这些固定用例中，旧版与参考库一致的结果在新版也都一致。

**类型和数组。** 普通建表或加列可以省略 `VIRTUAL`，显式 `STORED` 仍保留。已经测试拒绝新声明的域、枚举、复合类型和表行类型作为虚拟列的结果类型。给包含记录的表追加普通或计算得到的整数数组后，旧数据、数组元素中的空值和已经删掉的列所占的位置均正确。一次加两列、第二列失败时，第一列及其目录记录也会撤销。

**升级、事务和恢复。** 先用旧版创建表，再用新版打开，过去默认保存的计算值以及旧版建成的自定义域虚拟列都能读取。复制后者并要求保留公式时，新版拒绝新定义。两次强制结束本库进程后，分别检查已提交的修改和未提交删除的恢复。另用数组列核对已提交和未提交的加列、二进制内容及空值。PostgreSQL 参考端覆盖正常提交和回滚。在两条连接的测试里，本库的报表读事务会阻塞同表更新，写入端在 600 毫秒后返回 `55P03`，读事务结束后重试成功。PostgreSQL 允许另一连接先更新，原有读事务仍能看到旧值。

**上版剩余差异。** 本节对应的 438 项中有 29 项结果不同，部分公式已在[后续版本](#generated-formula-checks)复测并修正。一部分来自同一个建表或加列错误及随后读取结果的连带差异。虚拟列公式仍可引用自定义域或经域转换，公式引用不存在的列、自己或其他生成列也未在建表时全部拒绝。存储生成列仍有表行类型、复合值及在已有数据的表上添加数组域的差异。在 116 项写入对照中，一项存储列除零的错误码不同，本库返回 `22023`，PostgreSQL 返回 `22012`。

相关的 13 个 C++ 测试程序全部通过，包括触发器、索引和生成列按需求值。复制同名列的测试现在直接核对返回的 `42701`，同一断言在旧版和新版均通过。11 套客户端测试有 10 套通过。另一套查询带引号的系统表，在 247 项中有 20 项与该测试预期不同，旧版与本版的 20 项输出完全相同，涉及系统设置的列别名和数据库名称的返回类型。[这套测试](../tests/quoted_virtual_catalog_protocol_e2e_test.py) · [读写性能](performance-report-2026-10-30.md#generated-kind-cost)

在项目根目录编译后，可以单独复测这一组生成列行为。

```sh
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/generated_column_kind_protocol_e2e_test.py
```

<a id="shift-order-range"></a>
## 2026-11-29 · 按工时筛选，再列出部门班次

A 部门的 1 号和 3 号班次均填了 2 小时，2 号没填。按工时从少到多、空值排在最后、相同时编号从大到小排列，班次顺序应为 `3,1,2`。旧版 `68eb2961` 把排序说明里的 `NULLS` 当作列名并报错。新版 `f245422f` 和 PostgreSQL 18.6 均返回了手册中的两行。[可运行的 SQL](MANUAL.md#department-shifts)

以下数字分别计入普通查询、预编译查询的文本和二进制结果。逐项检查列名和类型、每一行的值和空值、命令标签、错误码及事务状态。出错用例要求两端返回相同错误。

| 对照内容 | 上版与 PostgreSQL 一致 | 本版与 PostgreSQL 一致 |
|---|---:|---:|
| 已有的数组和字符串汇总示例 | 72/99 | 99/99 |
| 多个排序列、空值位置、文本排序规则、除零和未知列 | 12/84 | 84/84 |
| 去重和窗口查询的有效与无效写法 | 9/12 | 12/12 |
| 有符号整数的范围、空值、组合条件及上下界 | 126/126 | 126/126 |
| 自动换算列的大小整数、溢出、空值和空输入 | 45/45 | 45/45 |
| 上轮工时筛选回归 | 168/168 | 168/168 |
| 按列授予读取权限后执行汇总 | 36/81 | 36/81 |

**权限与已知差异。** 在 81 项权限对照中，未授权的工时列用于排序或筛选时，两端都拒绝读取，包括查询返回零行的情况。其余 45 项差异均为误拒绝。即使已获准读取所有用到的列，本库仍可能拒绝按列授权的账号执行有序数组汇总。启用行级访问策略后也可遇到同一问题。普通工时计数的筛选、追加授权和行级策略检查均通过。同批的建表用例中，版本 `f245422f` 允许把用户定义的域类型用作虚拟生成列，PostgreSQL 返回 `0A000`。后续版本已[修正并复测这个用例](#generated-kind)。

**事务与重启。** 用旧版创建表后用新版打开。两条连接分别核对写入者和可重复读事务看到的班次。发生除零错误后回滚到保存点，再更新和插入，已提交的班次在强制结束进程并重启后仍可读。另一次在删除尚未提交时结束进程，重启后四条记录都在。测试逐次检查班次顺序、分组计数和合计。一组零行查询在创建测试连接时中断，单独重跑后 36 项结果均与 PostgreSQL 一致。另有 17 套客户端回归和 21 个 C++ 测试程序通过。[SQL 和客户端回归](../tests/typed_group_key_protocol_e2e_test.py) · [排序语法回归](../tests/ordinary_aggregate_order_keys_test.cpp) · [查询耗时](performance-report-2026-10-30.md#shift-order-range-cost)

<a id="group-filter-values"></a>
## 2026-11-29 · 只统计符合工时条件的记录

A 部门有两条记录，分别填了 2 小时和 0 小时。B 部门一条未填，另一条填了 3 小时。对自动计算列 `total = hours * 2` 使用 `total > 3` 筛选时，每个部门应各有一条记录。旧版 `cd78e211` 两个部门都返回 0。新版 `68eb2961` 与 PostgreSQL 18.6 分别通过普通查询、预编译文本和二进制返回格式对照。逐项比较列名、类型、返回的值和空值、命令标签、错误码及事务状态。以下数字按实际执行的检查计数。

| 对照内容 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 按普通列或自动计算列筛选，再计数、求和、合并标记或收集工时 | 24/168 | 168/168 |
| 多表查询、预编译参数、空值、错误、小计和账号可见的记录 | 26/85 | 85/85 |
| 数组和字符串汇总的排序、去重及窗口写法 | 66/99 | 72/99 |
| 小数、大整数、布尔值、区分大小写的列及文本排序规则 | 18/108 | 108/108 |
| 布尔判断的六种写法、输入类型及部门筛选 | 15/150 | 150/150 |
| 带空格的表名和列名、列别名、视图及 WITH 查询 | 4/15 | 10/15 |

一条查询可以按两个不同条件分别计数，也可以在同一行明细上计算部门小计和总计。过滤后再计算除法和组内排序键，未采用的零工时记录跳过除法，实际需要除以零时整个查询报 `22012`。已通过的数组示例区分没有任何记录的空结果与一个元素为空的数组。用序列作筛选条件时，四条明细连同总计只让序列前进四次。预编译语句可以换用不同的参数，包括 NULL。已核对 `IS NOT FALSE` 会选中真值和未填值，`IS NOT TRUE` 会选中假值和未填值。明细条件和汇总后的 `HAVING max(id)>2` 可以同时使用，只输出符合条件的部门。

**访问与恢复。** 在仅授权部分列、追加授权、启用行级访问策略后三种状态下，与 PostgreSQL 对照的 36 项结果全部一致。测试含没有输入行和限制返回零行的查询。另用旧版建库，在新版核对两条连接的可重复读、保存点回滚、更新和插入。分别在提交后及未提交的删除期间强制结束本库进程，重启后逐行核对计数和合计。测试还暂时移走存放长备注的文件，串行和并行分组都可以只用数字列筛选，真正读取缺失备注时整条查询失败。17 套客户端测试和 19 个 C++ 测试程序通过。首轮有一个排序测试统计了整个进程的文件检查次数，一次要求为零的读取记成了两次。改为只统计实际取行线程后重新运行，仍逐行检查 64 行的内容，并要求需要重新检查文件的两种情况计数大于零。[排序读取测试](../tests/sorted_projection_null_bitmap_cost_test.cpp) · [客户端回归](../tests/typed_group_key_protocol_e2e_test.py) · [读取字段的回归](../tests/ordinary_project_toast_demand_test.cpp)

**仍有差异。** 在数组或字符串汇总中，第一个排序列写了 `NULLS FIRST` 或 `NULLS LAST` 后再写第二个排序列，本库会把 `nulls` 当作列名并报 `42703`。这涉及该版排序对照中的 27 项，已在[后续版本](#shift-order-range)修正。带空格的表和列可以按原名或表别名筛选，但在表别名后依次给三列改名的查询仍报 `42P01`。使用 `WITH` 的测试在预编译查询中返回了正确的两行，但客户端收不到列名和类型，这两种情况共占表名与别名对照中的 5 项。另有直接对自动计算列使用布尔汇总、带生成列的子分区等写法仍有差异。[工时报表示例](MANUAL.md#department-filter) · [查询耗时](performance-report-2026-10-30.md#group-filter-cost)

<a id="grouped-input-read"></a>
## 2026-11-29 · 按自动换算的工时分组和求和

在旧版 `dbcfab55` 上，按虚拟生成列分组可能把每一行归进同一个空值组，按部门求和也可能全部返回 NULL。在 `cd78e211` 上用同一份 SQL 与 PostgreSQL 18.6 对照了列名、类型、宽度、返回格式、每行值、命令标签、错误码和事务状态。下表中的普通查询、预编译查询的文本及二进制结果分别计数。建表和改表等操作各执行一次。

| 对照项目 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 普通列、存储和虚拟生成列、长备注、空值 | 229/288 | 279/288 |
| 按计算列分组、求和、过滤、报错和小计 | 12/63 | 51/63 |
| 大小写相似的列名、带点的列名和声明顺序 | 6/54 | 44/54 |
| 预编译查询、改列名、访问策略和分区 | 20/59 | 41/59 |

**哪些结果已核对。** 已验证按自动计算的分钟数分组，区分零和空值，计算总数、合计、最大值、最小值，以及只对通过过滤的记录计算除法。把 `r` 和 `"R"` 放在同一张表，先后颠倒这两列的声明顺序，用各自的值加 1 和收集数组的测试也通过。限制只能读取第 2 部门的角色，计数和合计都只包含该部门。原有的 213 项分组列、117 项其他普通分组、60 项同一语言设置的文本排序和 96 项组内排序检查继续与 PostgreSQL 一致。14 套客户端回归和 15 个 C++ 测试程序通过。

**失败和重启。** 在隔离测试库暂时移走实际存放长字段的文件。普通分组和并行分组都能返回未使用该字段的计数，遇到需要读取该字段的 `max` 会整条失败。恢复文件后原值仍能读取。另在旧版建表，用新版同时开启两个连接。一个连接保持可重复读事务，另一个回到保存点后更新并新增记录。提交后、删除尚未提交时分别强制结束服务。新旧版本交替打开数据目录，已提交的基础列数据正确，新版能重新计算相应合计。事务内外的预期值也在 PostgreSQL 上核对过。

**已知差异。** 288 项中的 9 项差在普通查询一列的名字。`("Dept"+1)` 的值正确，本库返回空列名，PostgreSQL 返回 `?column?`。在这一版，直接在汇总函数的 `FILTER` 中用某些虚拟列筛选可能漏行，部分布尔表达式会多求值而报除零错误。后续对工时筛选的修正见[新版对照](#group-filter-values)。`CASE` 作分组键、带多个排序条件的数组，以及在普通列 `r` 旁对虚拟列 `"R"` 求和仍有差异。分区对照中创建含虚拟生成列的子分区失败，后续查询没有可读的分区数据。

[可运行的 SQL 示例](MANUAL.md#department-minutes) · [客户端回归](../tests/typed_group_key_protocol_e2e_test.py) · [长字段读取测试](../tests/ordinary_project_toast_demand_test.cpp) · [计时和文件访问次数](performance-report-2026-10-30.md#grouped-input-read-cost)

<a id="grouped-column-identities"></a>
## 2026-11-29 · 按报表中保存的列和现场计算的值分别汇总

旧版 `36aa68f3` 可能将列 `"a+b"` 和加法 `a+b` 归入同一组，也可能给带引号的部门列返回错误的空值。在版本 `dbcfab55` 上，通过真实连接与 PostgreSQL 18.6 对照同一批 SQL。下表按检查次数计数，同一条 SQL 用不同的返回格式会分别计数。

| 检查范围 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 列名、加法、多列分组、空值与汇总结果 | 54/213 | 213/213 |
| 别名、小计、视图、连接及把结果写入表 | 17/107 | 102/107 |
| 省略 AS、按第几列分组、筛选汇总结果和分页等写法 | 28/93 | 66/93 |
| 在相同设置下按文本排序 | 0/60 | 60/60 |
| 上轮复测的普通分组 | 99/117 | 117/117 |
| 同名表、带空格的表名和子查询 | 12/18 | 15/18 |
| 连接、分组结果写入、序列与小计 | 9/15 | 10/15 |

71 条分组 SQL 分别用普通查询、预编译后读取文本、预编译后读取二进制三种方式执行。逐列核对字段名、类型、长度、格式和每行内容，同时检查命令标签、错误码与事务状态。覆盖同一条查询同时选出加法和带加号的列、重复选择同一列、分组顺序与输出顺序不同，以及列名含逗号、空格和大小写。另行运行的 14 套客户端测试和 15 个 C++ 测试程序均通过。上轮的 96 项组内排序、36 项多个汇总、36 项零行与常量错误检查也全部通过。

**文本排序。** 将两边的默认排序语言设为美国英语 UTF-8，另测试表列或查询显式指定 `COLLATE "C"`。比较数字外观的文本、大小写、空字符串、文字 `'NULL'` 和真正的空值，60 项一致。另一次让 PostgreSQL 数据库使用 C 排序、本库使用默认美国英语，混合类型测试中有 48/60 项一致。12 项差异都来自默认文本顺序。

**写入和重启。** 在旧版建表后由新版读取。一个连接保持可重复读事务，另一个连接在查询报除零错误后回到保存点，再更新并插入记录。提交后，原事务仍读到先前的行。分别在提交后、删除尚未提交时强制结束服务，再用新旧版打开，逐行验证空值和整数的二进制结果。另用 PostgreSQL 验证事务和快照中的预期数据。

**仍有差异。** 两表连接后汇总的测试中，本库报 `42883`。把分组结果直接写入另一张表时报 `0A000`。当只输出计数、却按未输出的分组列排序时，行的顺序可能有误。表里同时有列 `"a+b"` 时，在 `sum(a+b)` 内仍可能读到这列保存的数。省略别名的 `AS`、在 `HAVING` 引用分组列及部分带并列行的分页也有差异。对于两列输出，`GROUP BY 0` 或 `GROUP BY 30` 已能返回越界错误 `42P10`。普通分组写成 `GROUP BY (1)` 或 `GROUP BY -1` 时仍可能报告错误的状态码。

[可运行的客户端回归](../tests/typed_group_key_protocol_e2e_test.py) · [工时示例](MANUAL.md#shift-hour-groups) · [分组性能报告](performance-report-2026-10-30.md#grouped-column-cost)

<a id="grouped-order-checks"></a>
## 2026-11-29 · 按部门汇总时会检查哪些记录

在同一张表上，旧版 `00b21b08` 做全表汇总会报除零错误，改为按部门汇总却可能给出一个数。这次在 `1dcfa0dc` 上与 PostgreSQL 18.6 对照了返回值、错误代码和序列实际用掉的号码。先执行每个汇总函数的 `FILTER`。记录通过过滤后，即使要汇总的值为 NULL，排序用到的除法或取号仍可能需要执行。

| 对照范围 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 过滤、排序、去重和空值 | 57 / 96 | 96 / 96 |
| 同一条查询使用多个汇总函数 | 3 / 36 | 36 / 36 |
| 零行结果、常量错误和 LIMIT 0 | 33 / 36 | 36 / 36 |
| 表、视图、预编译参数、连接和 HAVING | 6 / 16 | 15 / 16 |
| 其他分组列和表达式 | 99 / 117 | 99 / 117 |
| 同名表、带引号的表名和子查询 | 9 / 18 | 12 / 18 |
| 连接、写入、分组小计和序列的额外检查 | 3 / 15 | 9 / 15 |

前三组都覆盖普通查询、预编译查询的文本结果和二进制结果。核对列名、类型、宽度、格式、值和事务状态。两个汇总函数使用同一个序列时，这次检查了每行取号的先后、相同表达式重复出现以及不同分组小计是否重复取号。`LIMIT 0` 跳过逐行计算，常量 `1/0` 仍会在准备执行时报告错误。另用 513 行输入检查单线程、三个工作线程以及直接提供表结构的执行接口。16 套相关客户端回归和 12 个 C++ 测试程序通过。原有 46 项参数和查询、28 项读写及 139 项汇总对照仍与 PostgreSQL 一致。直接从序列读取状态的两项差异依旧存在。

**写入、回滚和重启。** 在旧版建表，在新版开启两个连接。一个连接保持可重复读事务，另一个在分组查询报错后回到保存点，再更新并新增记录。提交后，原事务仍读到旧值。分别在提交后和未提交删除时强制结束服务，再用新旧版本打开，检查了整数、空值和二进制返回。

**仍有差异的写法。** 在测试的两表连接查询里，本库报 `42883`，PostgreSQL 报 `22012`。把分组结果直接插入另一张表，本库仍报 `0A000`。当时按带空格的表名 `"Caps T"` 分组会返回错误的值，另有 18 项普通分组与排序差异。这些写法已在后续版本通过复测。[分组列复测](#grouped-column-identities)另一处差异与执行计划有关。排序键使用不引用外层行的 `(SELECT nextval('cnt'))` 时，本库取号一次，PostgreSQL 18.6 的默认计划省去这次取号。关闭 PostgreSQL 的 `enable_presorted_aggregate` 后会取号一次。同类子查询返回多行时，本库可能报 `21000`。测试范围内，引用外层行的取号和除零表达式与 PostgreSQL 一致。

[手册中的 SQL](MANUAL.md#department-checks) · [可运行的客户端测试](../tests/integer_bitwise_protocol_e2e_test.py) · [分组执行器测试](../tests/grouped_bit_order_test.cpp) · [分组查询耗时](performance-report-2026-10-30.md#grouped-order-cost)

<a id="integer-bitwise-checks"></a>
## 2026-11-29 · 权限标记能否筛出正确的账号

在旧版 `2297aebd` 的三行测试表中，`WHERE (flags & 4) = 4` 返回全部账号，其中一行的权限为 NULL。用新版 `a0f3daa5` 和 PostgreSQL 18.6 重跑，只返回确实带有标记的账号 2。

| 对照范围 | 旧版与 PostgreSQL 一致 | 新版与 PostgreSQL 一致 |
|---|---:|---:|
| 619 种表达式，分别用普通查询、预编译文本和预编译二进制读取 | 685 / 1,857 | 1,857 / 1,857 |
| 表、视图、类型转换、事务和预编译参数 | 17 / 46 | 46 / 46 |
| 查询、修改、删除、插入查询结果及其他读写 | 10 / 28 | 28 / 28 |
| 整数和位字符串的汇总、去重、排序、过滤和窗口 | 2 / 106 | 106 / 106 |
| 按组汇总空值、表达式和多列结果 | 0 / 33 | 33 / 33 |

成功时核对返回行、列名、类型编号、宽度、格式和结束状态。错误时核对 SQLSTATE 和事务状态。另用未定义行为检查器遍历全部 65,536 个 `smallint`，分别左移和右移 −64 至 64 位。测试机为 x86-64。

全表汇总的 `ORDER BY` 包含调用序列或除法的表达式时，也检查执行次数、过滤条件与错误。用 `currval()` 读取序列值，14 项检查全部一致。改为直接从序列读取 `last_value, is_called`，两次查询仍报 `42P01`，PostgreSQL 能返回状态。

当时检查的五个分组排序场景中，三个与 PostgreSQL 相同，另外两个分别漏报除零错误和少取序列号。这两个问题已在后续版本修复。[分组排序复测](#grouped-order-checks)

**写入与恢复。** 用旧版建表后换新版写入。在另一个连接保持可重复读事务时提交更新，旧事务继续读到旧值。分别在提交后、未提交时强制结束服务器，重启后只读到已提交的权限值。再用旧版、新版依次打开，核对了 2、4、8 字节列及 NULL。

运行了 12 套原生回归和 39 套客户端回归。原生全部通过，客户端 37 套通过。`bit_common_type` 和 `bit_array_cast` 在旧版、新版分别出现相同的 33 和 39 项差异，包括数组尺寸错误时客户端收到的列描述消息。可以用 `DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 -B tests/integer_bitwise_protocol_e2e_test.py` 重跑本次新增的客户端测试。[回归代码](../tests/integer_bitwise_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#integer-bitwise-cost)

<a id="unicode-escape-checks"></a>
## 2026-11-29 · 用字符编码写入的文字能否原样读回

用旧版 `552c7282`、新版 `38d550f0` 和独立运行的 PostgreSQL 18.6 分别执行 60 种输入。每种都通过普通查询、预编译查询返回文本、预编译查询返回二进制执行一次。180 项中，与 PostgreSQL 一致的从 36 项增加到 180 项。成功时核对列名、列类型、格式、返回字节、结束消息和事务状态。失败时核对 SQLSTATE 和事务状态。

| 输入举例 | 与 PostgreSQL 18.6 相同的结果 |
|---|---|
| `E'\uD83D\uDE00'` 或 `U&'\+01f600'` | 😀 |
| `U&'!96ea' UESCAPE '!'` | 雪 |
| 残缺的 `E'\u12'` | `22025` |
| `E'\x00'` 或 `E'\xc0\x80'` | `22021` |
| `E'\u0000'`、落单的代理项或超出 Unicode 范围 | `42601` |

另外逐个测试了 256 个十六进制字节和 512 种三位八进制写法，768 项二进制查询结果和错误码全部与 PostgreSQL 一致。

另 93 项测试覆盖列名、带引号的列、视图、类型转换、运算和编码边界。旧版 47 项、新版 92 项与 PostgreSQL 一致。当时剩下的 `SELECT 1 & 3 AS v` 报 `42883`，后续版本已返回 1。这组测试使用 UTF-8 和默认的标准字符串设置。历史关键字列名的差异见下节。

**写入与重启。** 从旧版创建的表开始，一个连接保持可重复读事务，另一个连接修改备注并插入含引号的文字后提交。读事务结束前仍看到旧值。强制结束并重启数据库后，已提交的值完整保留，在未提交的修改中强制结束则读回原值。再用旧版、新版依次打开，同样能区分空字符串、NULL 和实际文字。

还通过 8 套原生测试、原有的 28 套客户端回归以及新增的转义测试。交互终端核对了三类错误码，出错后仍能执行下一条查询。公开回归可用 `DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 -B tests/unicode_escape_protocol_e2e_test.py` 运行。[客户端回归代码](../tests/unicode_escape_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#unicode-escape-cost)

<a id="continued-text-checks"></a>
## 2026-11-29 · 分行写入的文字能否完整读回

旧版 `f5fdab26` 把分两行写的 `'in'` 和 `'sert'` 查询成 `in`，同样的文字用于插入或发布规则时还可能报错。新版 `31aa7025` 与真实 PostgreSQL 18.6 分别执行 90 项相同的查询、写入和发布选项检查，结果从旧版 13/90 提高到 90/90。核对了文本或二进制行值、列名、类型、大小、格式、命令及事务状态。失败时比较 SQLSTATE 和事务状态。另有 20 项检查覆盖默认值、视图、查询条件、结果列名和按名称准备及执行的语句，14 项单独核对列别名及无效的写法。20 项中登录账号由两套测试库分别设定并核对。

在同一条 SQL 里发送跨行的转义引号、分号、文字 `$17` 和真正的参数 `$1`，服务端只要求绑定一个参数，并返回整段文字。分别测试普通客户端查询、带参数的查询、文本和二进制返回、批量发送两条语句以及回滚到保存点。上次发布规则的 64 项常用写法和 42 项边界写法也已重跑。106 次成功或错误的结果，以及操作后规则的四个开关都与 PostgreSQL 一致。[客户端回归](../tests/continued_string_protocol_e2e_test.py) · [参数位置测试](../tests/prepared_identifier_parameter_test.cpp) · [字符串位置测试](../tests/sql_trivia_test.cpp)

**重启与并发。** 用旧版建表，写入普通文字、空字符串和 SQL 空值，做检查点后用新版重开。一个连接保持可重复读，另一个连接修改旧订单、插入含引号的文字并提交。第一个连接仍能读到旧值。随后分别在提交后和另一笔修改尚未提交时强制终止本库进程，重启后已提交的四行均在，未提交的修改被撤销。最后让旧版和新版依次重开同一个目录，普通、预编译文本和二进制查询均读到预期内容。PostgreSQL 对照执行了同样的事务和显式回滚。

**继续核对时发现的差异。** 把 PostgreSQL 的 494 个关键字逐个放在分行文字后面，测试简单查询和带解析、绑定步骤的查询。共 988 项，与 PostgreSQL 一致的有 902 项。剩余写法涉及用运算符作列名、需要 `AS` 的关键字以及 `ISNULL`、`NOTNULL`。该版还会接受零字节，对部分 Unicode 转义的处理也与 PostgreSQL 不同。这些输入的后续结果见[字符编码测试](#unicode-escape-checks)。[功能对比](postgresql-comparison.md) · [耗时记录](performance-report-2026-10-30.md#continued-text-cost)

本次另通过 13 套 C++ 测试和 33 套客户端测试，覆盖词法、列名、事务、保存点、准备语句、时区和搜索路径设置、位字符串、合并写入以及中断恢复。

<a id="publication-action-checks"></a>
## 2026-11-29 · 复制预览暂停期间和恢复后能读到什么

在本库 `de66c414` 和 PostgreSQL 18.6 上各运行 32 种常用及错误的选项写法，每种都测建规则和改规则。64 次操作的成功或错误代码、执行后允许的四种操作全部一致。包含空字符串、只有空格、大小写、重复动作、缺项、拼错动作、重复选项和带引号的写法。每次失败后检查原规则。单看最初的 21 条建规则语句，旧版 `fe4688a7` 的成功或错误代码有 7 条与 PostgreSQL 相同，新版为 21 条。

另外 42 次建改规则测试覆盖空标识符、转义、注释和换行等写法。修正前写 `publish = ""` 会意外暂停，本版与 PostgreSQL 都返回 `42601`，已有规则继续生效。两组共 106 次，其中 104 次的结果一致。余下两次是同一个字符串分两行书写，在建规则和改规则时 PostgreSQL 都能拼接，当时的版本都报语法错误。这两项已在[后续测试](#continued-text-checks)中通过。[对应的 SQL 差异](postgresql-18-gap-audit.md#publication-sql-limits)

两边都从真实复制槽读改动。本库读取 `dbms_test_decoding` 文本，PostgreSQL 解码 `pgoutput` 二进制消息，把结果逐行比较。在下列七个时点读取预览，操作、行序和字段值全部相同。覆盖暂停期间的四种写入、仅新增、仅修改和删除、回滚、再次暂停、单独清空表，以及恢复后写入。中文、NULL、空字符串和修改前后的值全部核对。手册中的十条 SQL 另在空库执行，预览先为空，恢复后只显示订单 2，表中能查到订单 1 和 2。手册中把日志编号写入另一张表的五条 SQL 也逐条执行，写入时和随后单独查询都读到 1、2。

在另一组测试中，从空表插入 128 行，让两个连接同时读写，再修改发布规则、撤销保存点、回滚事务、补写并删除规则。九个时点分别读取完整记录、总数和头三条，每种查询通过普通 SQL、预编译文本及二进制执行。两版项目和 PostgreSQL 的 81 组响应在行值、返回顺序、列名、类型、命令标签和事务状态上一致。关系编号和列在表内的位置未参与比较。强制终止进程后用新旧程序交替开库，另核对了 117 组响应。单独在暂停后重启，旧版仍能读到已提交的行，当时未提交的行被撤销。再用新版开启新增预览，能看到之后写入的行。

12 套原生测试和 11 套客户端测试通过。把发布定义换成目录或命名管道时，读取失败会报告错误，原规则可以修复后重试。目录在扫描期间被替换、无关索引路径无法解析、写入日志失败、事务回滚和重启也有覆盖。复制预览的回归共检查 56 次。[发布定义读取测试](../tests/publication_membership_read_error_test.cpp) · [复制预览测试](../tests/logical_tuple_encoding_protocol_e2e_test.py) · [写入性能](performance-report-2026-10-30.md#directory-write-cost)

<a id="map-search-checks"></a>
## 2026-11-29 · 删除、清理和重新写入记录

用旧版 `12a43fb4`、本次 `52b01365` 和 PostgreSQL 18.6 建一张 1,024 行的表，每行带 1,600 个字符。一个连接开启可重复读事务，另一个删除前 256 行、把另外 32 行的数字改为空值并提交。第一个连接仍能读到开始时的 1,024 行，结束事务后能看到 768 行。随后执行 `VACUUM`，插入 128 行，分别验证保存点、整笔回滚，以及再次插入后提交的 896 行。

在八个时点读取总数、完整编号和数值、头尾记录的文本以及空值所在行。每次分别通过普通查询、预编译文本和二进制读取，共 120 组。三个数据库的实际行值和顺序、列名和类型、命令标签和事务状态均一致。表和列的内部编号由各数据库分配，比较时略去。另用旧版创建数据目录，在初始检查点后、事务提交前及提交后的检查点后分别强制终止进程，用新版重启。最后让新旧版先后打开该目录，共核对 165 组读取结果。提交前中断的 128 行被撤销，已提交的 896 行能完整读回。

新增的原生测试把找空页的结果与逐页扫描逐次比较，覆盖 2,400 次随机修改、跨页组查询、另一个进程写入以及文件被替换。分别让登记修改和扩大缓存时的内存申请失败，旧版能复现页数已变、修改未登记的问题。修复版可以重试并写入，搜索索引申请内存失败时也能找到正确的页。15 套原生测试和 15 套客户端回归通过，覆盖写入失败、页锁、清理、备份和恢复。[空闲空间回归](../tests/derived_map_search_test.cpp) · [性能报告](performance-report-2026-10-30.md#map-search-cost)

<a id="integer-index-page-rows"></a>
## 2026-11-29 · 按整数索引一次读取多行

旧版 `22f51d80`、本次 `f9601861` 和 PostgreSQL 18.6 在 240 组结果上逐项一致。测试表含 BIGINT 最小值和最大值、正负编号及空备注。一个连接读取，另一个连接删除一段编号、修改主键、新增记录并提交。另测事务自己的删除以及回滚到保存点。在八个时点，分别按编号正读、倒读并跳过前五行、查编号区间、查空备注、查两个分开的区间。每条查询分别只选编号和选编号加备注，并以普通查询、预编译文本和二进制格式读回。核对了每一行的值和顺序、列名、类型和格式、命令标签及事务状态，略去不同数据库自行分配的表标识和列编号。

单独验证了 SMALLINT、INTEGER、BIGINT 的最大最小值，在主键之前放入定长列和变长列，打乱插入顺序，核对正反向读取的结果和实际使用的索引。另在取数过程中让第二次事务状态文件检查报 I/O 错误，确认向调用者返回 `58030`、释放表锁和页锁、归还所有已占用的数据页，随后重试可读回完整 128 行。分别覆盖只读编号和同时读取备注。[SQL 回归用例](../tests/primary_key_plan_protocol_e2e_test.py) · [文件错误与重试](../tests/integer_index_heap_page_test.cpp)

用旧版建表后，在测试目录中三次强制终止服务器。分别核对原有数据、撤销未提交的插入／更新／删除／合并写入，以及已提交的对应修改。验证正反向分页、按区间查主键、汇总计数和重复匹配的合并结果。最后让新旧版依次打开同一目录，以二进制格式再次核对。另有 15 套客户端和 9 套原生测试通过，包含行锁、快照、两阶段事务和冷启动。[性能报告](performance-report-2026-10-30.md#integer-index-page-cost)

<a id="prepared-crash-rows"></a>
## 2026-11-29 · 重启后提交或撤销已准备好的行

普通表有 200 行。先更新 75 行、删除 10 行，在提交前强制停止服务器。重启后核对原数据，再开一个事务，删除 50 行、更新编号 1、插入编号 200。执行 `PREPARE TRANSACTION` 后再次强制停止服务器。重启时两个测试分支都能读到原来的 200 行。

| 重启后的决定 | 修复版 `060385a8` 和 PostgreSQL 18.6 |
|---|---|
| 提交 | 剩下 151 行。编号 1 的新值是 701，编号 150 已删除，新编号 200 的值是 7。 |
| 撤销 | 全部 200 行与原数据相同。 |

两种决定均在执行后和第三次强制停止、重启后核对整表与三个主键查询。旧版在提交后仍返回原来的 200 行。另用带 NULL 的旧目录验证五次强制终止、二进制计数、新旧版轮流打开同一目录，并运行已有的时间点恢复和备份回归。本次修复覆盖普通表的上述写入。[可运行的恢复测试](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [恢复耗时](performance-report-2026-10-30.md#prepared-redo-cost)

<a id="scan-status-test"></a>
## 2026-11-29 · 扫描同一页时哪些行可以读到

在 160 行表上，用两个连接验证提交、回滚到保存点、可重复读、读已提交和两阶段事务。在 15 个时点各查整表、总数与非空数、空值数和前七行。每条查询都用普通查询、预编译文本及二进制返回三种方式执行。旧版、扫描优化版和恢复修复版的 180 份结果均与 PostgreSQL 18.6 对照一致。检查了行内容与顺序、列名与类型、字段格式、命令标签和连接的事务状态，比较时略去各库自行分配的表标识和列编号。

另在一次真实游标读取的两页之间替换已发布的事务状态，已读取的一页返回原结果，下一页重新检查。事务尚在进行、状态文件被删除或读取报错时，也有单独用例。扫描优化版通过 15 套存储与事务测试及 8 套客户端测试。[事务状态用例](../tests/clog_heap_page_reader_test.cpp) · [跨页扫描用例](../tests/table_scan_snapshot_test.cpp)

<a id="mixed-column-count-20261129"></a>
## 2026-11-29 · 不同类型的列怎样计数

对照旧版 `356973b9`、本次提交 `1d16501d` 与 PostgreSQL 18.6。整数、IP 地址、布尔值、数字、文字、数组及日期可以出现在同一张表里。普通和二进制查询均验证 `bigint` 的列类型、字段长度、数值和命令结束消息。空字符串、空数组、含一个 NULL 的数组都算一个已填写的值。虚拟生成列 `10/id` 在统计全部行时无需计算，显式统计该列时仍会报除零错误。[公开回归用例](../tests/stored_column_count_protocol_e2e_test.py)

| 对照范围 | 与 PostgreSQL 一致（旧版 / 本次） | 剩余差异 |
|---|---:|---|
| 普通、预编译文本和二进制查询，含两次建表 | 55/59 · 55/59 | 一个外连接和一个子查询在两种预编译格式下都能返回正确的数，执行前请求列信息时本库返回无描述。 |
| 表继承、角色与分区表 | 13/16 · 13/16 | 本库尚不能按测试中的 `CREATE TABLE … PARTITION OF …` 建立子分区，随后插入和计数也受影响。 |
| 枚举、自定义类型、同名函数、视图及删除重建表 | 28/32 · 28/32 | 给自定义复合类型插入 `ROW(...)::类型名` 时本库报 `42846`，随后三条查询缺少对照行。 |

这 107 项逐项比较消息顺序、返回列名/类型/格式、数据行字节、命令标签、错误码和事务状态。新旧版本的结果逐项一致。另用两个连接验证了可重复读事务中的计数、另一连接提交的更新、尚未提交的删除及回滚。对旧数据目录强制终止后重启三次，分别核对原有数据、未提交修改和已提交修改，两版依次打开同一个目录也得到相同的计数。具有行过滤策略的角色仍只数可见记录。八套已有回归通过，覆盖普通筛选、计数绑定与表达式、LIMIT、排序聚合、快照及查询错误。

<a id="data-row-delivery-20261129"></a>
## 2026-11-29 · 查询结果能否完整到达客户端

对照旧版 `b6b81716`、本次提交 `9b7075d1` 和 PostgreSQL 18.6。实际客户端收到的插入返回值、整数的二进制字节、中文、空字符串、文字 `NULL` 和数据库空值均符合预期。分两次取五行，客户端只发 `Flush` 就能读完当前批次。其中一行有 16,385 字节。普通查询读完六行后遇到除零错误，客户端先收到全部六行，再收到 `22012`。本库还在实际 TLS 连接上通过了上述检查。[客户端回归用例](../tests/simple_query_runtime_result_protocol_e2e_test.py)

| 检查 | 结果 |
|---|---|
| 编码后实际传给套接字的字节 | 小行一起发，单字段 131,073 字节、写入被中断、每次只写 37 字节均通过。编码失败的一行没有残留字节，连接断开后没有重发半行。[用例](../tests/data_row_batch_test.cpp) |
| 原有测试 | OID、name、数组和 interval 的底层二进制检查共 985 项通过。网络地址转换 736/736，客户端 OID 100/100、数组 110/110、interval 171/171，窗口查询 220/220，LIMIT 62/62。 |
| 读取旧数据 | 用旧版建表，新版在三个强制终止后的重启中读回数据。已提交的修改可以读回，未提交的更新已回滚。再用旧版和新版依次打开也能读取。 |

仍可复现的差异：分批取五行的最后一次实际返回三行，PostgreSQL 的结束消息写 `SELECT 3`，本库新旧版都写 `SELECT 5`。上面的除零查询改用预编译协议并先请求列信息时，PostgreSQL 返回列信息、六行和错误，本库新旧版均返回无列描述和错误。另两套现有测试中，客户端绑定的 40/463 项和 `name` 二进制输出的 70/257 项在新旧版同一批用例上失败。[客户端绑定测试](../tests/bind_portal_lifecycle_protocol_e2e_test.py) · [name 输出测试](../tests/name_binary_result_protocol_e2e_test.py)

<a id="text-function-address-20261129"></a>
## 2026-11-29 · text(值) 会调用哪个函数

对照 PostgreSQL 18.6、旧版 `93f8bd69` 和本次提交 `9635a812`。测试比较普通 SQL 和客户端预编译查询的返回列、实际行字节、命令结束消息、错误代码及事务状态。在检查参数类型时，自定义域使用各数据库自己的类型编号。

| 测试内容 | 旧版符合 | 本次符合 |
|---|---:|---:|
| 函数选择、同名函数、参数 | 83/234 | 234/234 |
| 同名文本域、错误和结果类型 | 26/132 | 126/132 |
| 名为 text 的整数、地址和限长字符域 | 26/93 | 87/93 |
| 写入、视图、嵌套与排序 | 5/63 | 54/63 |
| 网络地址与字符转换 | 467/564 | 497/564 |
| 所有前缀长度及客户端格式 | 1296/1296 | 1296/1296 |
| 字符长度、错误与回滚 | 194/194 | 194/194 |
| 子查询、排序与合并查询 | 144/147 | 144/147 |
| 网络地址写入与回读 | 16/16 | 16/16 |

同名函数测试验证了三种情形。普通 IPv4 地址调用内置函数得到带 `/32` 的文字。参数类型与自定义函数完全匹配时，会调用该自定义函数。即使已经定义了接受 `varchar` 的同名函数，`text('plain')` 仍能直接把字面值转为文字。还核对了用整数域命名为 `text` 时，客户端收到的结果类型与整数的二进制数据一致。

132 项中余下 6 项都先把行转换成一个命名复合类型，本库在这一步就报类型不存在。93 项中余下 6 项都把已声明为文本的非法地址传给基于 `inet` 的域，两边的错误代码均为 `22P02`，客户端收到错误的时机不同。63 项写入和查询中，9 项在默认文字排序下的顺序不同。同一批显式指定 `COLLATE "C"` 的三条对照查询在三种发送或返回方式下都相符。较早的 564 项地址转换对照中原有的 30 项函数写法全部修复，其余 67 项仍有差异。表中各项在旧版已经相符的结果，本次复测也相符。

10 组客户端回归和 4 组 C++ 回归均通过。其中地址转换专项在本库和 PostgreSQL 18.6 均通过 736 项，旧版有 44 项失败。磁盘和内存文件系统中分别强制重启三次，核对了旧表、先前保存的自定义函数、未提交更新回滚、提交后的地址文字，以及切换到旧版读取后再用新版打开。

147 项子查询、排序与合并查询在首次并行运行时发生一次连接中断。随后六次单独运行都完成了，结果文件相同，每次有 144 项与参考库相符。中断原因尚未确定。 [客户端回归](../tests/network_value_conversion_protocol_e2e_test.py) · [原生接口回归](../tests/native_scalar_signature_ownership_test.cpp)

<a id="network-address-text-20261129"></a>
## 2026-11-29 · IP 地址转成文字后是否保留前缀长度

对照旧版 `036c1abd`、本次版本 `ece9e33e` 和 PostgreSQL 18.6。测试核对结果列的名称、类型、长度和返回格式，以及结果行、命令结束消息、错误代码和事务状态。直接读取网络地址、转换为文字、转换为有限长度的字符列分别检查。参数测试覆盖 IPv4 从 0 到 32、IPv6 从 0 到 128 的每个前缀长度，分别以文本、二进制发送参数和接收结果。

| 对照范围 | 旧版符合 | 本次符合 |
|---|---:|---:|
| 普通查询、类型名称、函数写法和自定义域 | 282/564 | 467/564 |
| 所有前缀长度及客户端参数、结果格式 | 1288/1296 | 1296/1296 |
| 视图、子查询、合并查询、筛选和排序 | 63/147 | 144/147 |
| 字符长度、错误、写入与回滚 | 115/194 | 194/194 |
| 插入、更新、遇到重复主键和回读 | 6/16 | 16/16 |
| 上一轮 9 种类型的排序查询 | 279/324 | 288/324 |

在 `ece9e33e` 的 564 项对照中有 97 项差异。其中 30 项使用函数写法（如 `text(h)`），27 项经过恰好取名为 `inet` 的自定义文本域，15 项将结果转成自定义字符域，另外 15 项是普通文本列的限定类型或比较表达式。剩下 10 项的错误代码正确，但客户端收到错误的时机不同，涉及非法 CIDR 常量和普通文本列的非法长度。147 项中余下的 3 项是同一条查询通过三种客户端模式执行，在表上投影 `NULL::audit.host::text` 会报找不到列。324 项排序测试余下的 36 项仍是带时区的区间输入。

另外用 PostgreSQL 18.6 对照了 `text(值)` 的函数查找行为。两边各运行 234 项，覆盖直接查询、客户端传入带类型的参数，以及用文本或二进制读取结果。在默认配置、系统函数优先、自定义函数优先三组中，旧版 `93f8bd69` 分别有 20/78、25/78、38/78 项相符。这 234 项中，显式使用 `CAST(值 AS text)` 的 60 项全部相符。

例如，在默认配置下，PostgreSQL 执行 `SELECT text('192.0.2.7'::inet)` 返回 `192.0.2.7/32`，旧版 `93f8bd69` 返回错误码 `42883`。另建同名函数 `lab.text(inet)` 后，把 `lab` 排在 `pg_catalog` 前面，两边都会调用自定义函数。把 `pg_catalog` 排在前面时，PostgreSQL 恢复调用内置函数，该旧版仍调用自定义函数。这一差异随后已修复。[修复后的结果](#text-function-address-20261129) [PostgreSQL 的函数选择规则](https://www.postgresql.org/docs/18/typeconv-func.html)

16 项写入对照分别检查 8 条语句的响应和随后的读回值，覆盖隐式赋值、显式转换、插入、更新和重复主键。194 项中的窄字符列写入验证了错误代码 `22001` 和回滚后的值。扩展协议回归还验证，非法长度在客户端准备语句时就会报错。所有上述矩阵中，旧版已经与参考库一致的项目在本次复测中均继续通过。

10 组客户端回归和 4 组 C++ 测试通过。网络类型转换回归在新版本和 PostgreSQL 18.6 上均通过 678 项，旧版有 16 项失败。原有的 738 项地址输入测试也在两边通过。在 ext4 和 tmpfs 上各强制重启三次，先打开旧库，再核对未提交更新回滚、已提交文字恢复，以及旧版和新版交替打开后的结果。手册里的查询在两边均返回相同的三行。 [客户端回归](../tests/network_value_conversion_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#network-address-text-cost-20261129)

<a id="reverse-order-status-20261129"></a>
## 2026-11-29 · 指定倒序后，订单是否真的从大到小排列

旧版 `354190bb` 可以接受 `ORDER BY id USING >`，但有时仍按升序返回。现在普通查询、视图、子查询和合并查询都会检查指定的排序运算符，再按它比较各行。测试对照 PostgreSQL 18.6，分别运行直接发送的 SQL 和预编译后读取文本或二进制结果的查询。核对项目包括响应先后、结果列的名称和类型、每行的数据、命令结果和错误代码。本轮实现见 `7deb9428`、`423eff9e`。

| 测试范围 | 旧版符合 | 新版符合 |
|---|---:|---:|
| 普通排序、分页、空值和错误输入 | 29/573 | 573/573 |
| 定长字符、相同值、合并结果和不适用的运算符 | 47/621 | 621/621 |
| C 和 en_US.utf8 两种排序规则 | 24/72 | 72/72 |
| 自定义域、复合类型及其运算符 | 17/192 | 167/192 |
| 18 种类型的实际值，含 JSONB、网络地址和整数区间 | 93/216 | 216/216 |
| 9 种类型的普通查询、分页、并列结果和合并查询 | 18/324 | 279/324 |
| 上轮的订单状态查询 | 371/384 | 374/384 |

仍有三处差异需要区分。192 项中的 25 项涉及自定义复合类型和基于 `name` 的域。324 项中的 36 项使用了 PostgreSQL 接受的带时区区间写法（如 `2026-01-01 00:00+00`），本库在转换输入时返回 `22008`。另 9 项是把主机地址转成文字时漏掉 `/32` 或 `/128`。上轮的 384 项中还有 6 项分组后排错、4 项报错时机不同。

在 64 KiB 的排序内存限制下，逐行核对了 1,152 笔订单的完整排序、分页及合并查询。两条连接上的 8 项对照全部一致。磁盘和内存文件系统各做了 3 次强制重启，验证了提交的数据、回滚的数据和旧库重新打开后的结果。15 组客户端测试和 7 组 C++ 测试通过。新增的类型排序回归在本库和 PostgreSQL 上都通过 117 项，在旧版上能重现 4 项失败。手册中的两个倒序示例也已在两边运行。 [客户端排序测试](../tests/typed_sort_spill_protocol_e2e_test.py) · [运算符和错误检查](../tests/domain_function_arguments_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

<a id="sort-order-status-20261129"></a>
## 2026-11-29 · 按订单状态排序

在只有一列状态的表上，旧版 `15d1a2de` 直接查询能返回数据，一加 `ORDER BY` 就可能报 `XX000`。新版 `354190bb` 会保留该列所属的枚举类型。测试分别让客户端直接发送 SQL、预编译后取文本结果、预编译后取二进制结果，并与 PostgreSQL 18.6 核对列名、类型、长度、格式、每一行的值和响应顺序。

| 对照范围 | 旧版符合 | 新版符合 |
|---|---:|---:|
| 单列状态表，含中文、空标签和 NULL | 12/60 | 60/60 |
| 普通表、视图、子查询、去重、合并、分组和错误输入 | 225/384 | 371/384 |
| 原有的 CASE、COALESCE 和类型检查 | 402/402 | 402/402 |

较广的 384 项中还有 13 项差异。按状态分组后再按状态排序，两条 SQL 在三种客户端模式下都排错（6 项）。显式写 `ORDER BY s USING >` 也排错（3 项）。直接给枚举指定文本排序规则、引用不存在的第九个输出列时，错误码与 PostgreSQL 一致，但扩展协议要等到执行才报错（4 项）。

另外用 1,152 行、两种顺序相反的枚举、64 KiB 排序内存核对了多列排序、分页和 `UNION ALL` 的每一行。两条连接之间的 8 项对照全部相符，包括中途回滚、提交，以及在两个旧状态之间插入新状态后重用已准备好的查询。在 ext4 和 tmpfs 上各强制终止服务三次，分别验证了旧库重开、未提交更新回滚、已提交的订单恢复和换回旧版后再升级。

5 组 C++ 测试通过。15 组相关客户端测试中，13 组全部通过。两组已有差异的测试逐项和旧版复核，子查询里使用 WITH 的差异从 96/139 减至 94/139，WITH 和窗口函数组合的差异从 29/747 减至 5/747。两组均没有新增失败。新增的客户端回归还核对了准备语句和读取结果时报告的原始表和列号。 [客户端回归](../tests/domain_function_arguments_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#sort-order-status-cost-20261129)

<a id="send-order-status-20261129"></a>
## 2026-11-29 · 客户端发送发货状态

旧版 `e3ac58b1` 在客户端以二进制发送“已发货”时返回 `0A000`。新版 `15d1a2de` 会按声明的枚举查标签。合法的空标签、SQL NULL 和非法输入分别处理。传入未登记的状态返回 `22P02`，格式错误的 UTF-8 返回 `22021`，向必填状态传入 NULL 返回 `23502`。这些错误在确认参数绑定前发回，查询没有匹配行时也会检查。[客户端示例](MANUAL.md#send-order-status) · [正式回归测试](../tests/domain_function_arguments_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#send-order-status-cost-20261129)

| 与 PostgreSQL 18.6 对照的查询或消息 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 重复使用预编译查询，切换文本、二进制、空标签与 NULL | 78/162 | 162/162 |
| 两个模式中的同名枚举、嵌套域、必填、CHECK、63 和 64 字节、无效编码 | 84/290 | 286/290 |
| 插入、读取、修改、删除、回滚，比较前显式转为基础枚举 | 4/20 | 20/20 |
| 同一组读写，直接比较域与枚举参数 | 6/20 | 17/20 |
| 两个连接分别绑定、写入、回滚、为状态改名或添加状态 | 4/19 | 18/19 |
| 上轮的条件查询和结果类型 | 402/402 | 402/402 |

每条对照记录检查消息顺序、结果列、数据、命令标签、事务状态和错误码。中文、单引号、大小写和最大长度均有样例。全部 18 组相关客户端回归和 4 组 C++ 回归通过。在 ext4 和 tmpfs 上分别强制终止服务三次，未提交的二进制写入已回滚，已提交的中文状态和旧数据中的空标签都可再次读取。两种文件系统都做了旧版及新版重新打开同一份数据的验证。

290 项中剩下的 4 项使用自定义约束 `CHECK (VALUE::text <> '42')`。当参数值为合法枚举标签 `42`，本库在使用该值时才报 `23514`，查询跳过该值时还会漏报。直接比较域和枚举的删除另有 3 项差异，出在预编译阶段是否拒绝这条语句，以及后续执行能否找到语句。两连接测试剩余一项是给已在表里使用的枚举标签改名，本库在显式事务内返回 `XX000`，PostgreSQL 能执行并回滚。

另外用 PostgreSQL 的 C 客户端库 libpq 18.6 在两库运行了手册中的写入函数。写入“已发货”、空标签和 NULL 后，无排序查询能读回三条不同的记录。重用同一条预编译语句也能读回中文、空标签和 NULL，并在非法值之后继续查询。对只有一列 `stage shop.stage` 的表，另测的 60 项读取中，旧版和新版都只有 12 项与 PostgreSQL 一致。48 项带排序的查询仍报 `XX000`，普通 SQL 写入也能复现。

<a id="fallback-order-status-20261129"></a>
## 2026-11-29 · 实际状态没填时，显示计划状态

手册中两笔订单分别返回“待发货”和“已发货”。旧版有时返回了正确的文字，却把这一列告诉客户端为普通文本。新版在读取订单前就确定结果类型。同一个域（例如都声明为 `reported_state`）在 SQL 中保留域名，客户端按基础枚举读取结果。来自两个不同枚举的状态即使文字相同，也会报错。手册示例和正式客户端测试在本库与 PostgreSQL 18.6 均通过。[订单示例](MANUAL.md#fallback-order-status) · [客户端测试](../tests/domain_function_arguments_protocol_e2e_test.py) · [实测耗时](performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

| 与 PostgreSQL 18.6 对照的项目 | 旧版 `ac3d5793` 一致 | 新版 `e3ac58b1` 一致 |
|---|---:|---:|
| 普通表中直接查询状态或查询它的类型 | 79/168 | 168/168 |
| 换用视图执行同样的查询 | 80/168 | 168/168 |
| 从子查询读取状态，包括返回零行 | 8/18 | 18/18 |
| 只用常量，查看结果值或结果类型 | 3/30 | 30/30 |
| 用指定类型的参数传入中文状态、空字符串或 NULL | 12/18 | 18/18 |
| **以上合计** | **182/402** | **402/402** |
| 另测左连接中缺少对应记录的订单 | 11/54 | 54/54 |
| 另测重复使用预编译查询，切换参数值和输入格式 | 52/162 | 78/162 |
| 两个连接读写同一张订单表、回滚、按权限读取 | 6/19 | 18/19 |

前五项核对普通查询和预编译查询的消息顺序、结果列名、类型、长度、格式、行数据和错误码。各库分别查出自己分配的枚举编号，再按类型名称比较。外连接中没有匹配行时，查询返回 NULL，即使右表在写入时要求该列必填。枚举中合法的空字符串会原样返回。单独用序列计数也验证了已有实际状态时，数据库会跳过后面的表达式。

同一条预编译语句的 18 种声明均能解析。重复传参仍有差异，例如客户端用二进制发送非空枚举会收到 `0A000`，传入非法文本状态时本库会到执行阶段才报错。两连接测试中剩余一项是权限不足。两库都返回 `42501`，PostgreSQL 在确认参数绑定前就返回了这个错误。

过往的枚举统计、比较运算、表达式结果列说明分别有 245/245、99/99 和 42/42 项一致，其中结果列说明从 20/42 提高到 42/42。同名函数为 192/225，类型转换等补充检查从 109/117 提高到 112/117，另一组双连接测试为 25/25。新版通过本次选取的 11 组 C++ 测试和 21 组客户端测试中的 20 组。剩余一组中，965 项有 33 项失败，与旧版复跑的失败明细相同。在磁盘和内存文件系统上各做了三次强制终止后的重启，已提交的数据、未提交写入的回滚和旧版与新版交替打开数据目录均通过。

<a id="order-status-functions-20261129"></a>
## 2026-11-29 · 按列的类型调用同名函数

给普通订单状态和必填状态分别定义同名函数。两列都存“完成”时，旧版 `ef6ed1d4` 报“找不到函数”。新版 `ac3d5793` 按各自的声明选择函数。在 PostgreSQL 18.6 和本库上运行手册示例，都得到“必填状态 完成”和“普通状态 完成”。新测试还覆盖视图、两个模式中的同名枚举、同类型的条件表达式、带类型的参数、整数边界、空字符串和 NULL。[手册示例](MANUAL.md#order-status-functions) · [客户端回归](../tests/domain_function_arguments_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 对照的查询和协议结果 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 同名函数、参数、约束和错误处理 | 54/225 | 192/225 |
| 类型转换、搜索顺序、保存点和带副作用的函数 | 24/117 | 109/117 |
| 比较运算及其与自定义函数的组合 | 93/99 | 99/99 |
| 上轮的枚举统计对照 | 245/245 | 245/245 |
| 单独返回条件表达式和类型名称 | 17/42 | 20/42 |

对照包括普通查询和使用文本、二进制结果的预编译查询，检查客户端收到的消息顺序、列类型、每行的值、错误码和事务状态。两个连接中的 25 组结果与 PostgreSQL 一致，包括替换已准备查询使用的函数、回滚、可重复读、列权限和行访问策略。ext4 和 tmpfs 上各强制停止服务器三次，验证旧库能打开、未提交修改会撤销、已提交的函数和订单会保留，并用旧版重新打开数据。

函数调用中仍有差异。SQL 函数只返回常量时，PostgreSQL 有时会跳过未使用的参数，本库仍会检查该参数的域约束。把某些普通函数当成聚合使用时，错误码不同。单独查询某些 `COALESCE` 表达式时，返回的列类型有差异。含空标签的枚举调用 `pg_catalog.min(s)::text` 也有一例返回值不同。[实现比较](postgresql-comparison.md) · [本轮耗时](performance-report-2026-10-30.md#order-status-functions-cost-20261129)

数组函数回归也按两库实测修正了预期。改变参数类型会创建另一个同名函数，改变现有版本的返回类型会报 42P13。省略参数类型删除有多个版本的函数会报 42725。[数组函数测试](../tests/routine_array_signature_protocol_e2e_test.py)

本轮运行 13 组 C++ 测试和 28 组客户端协议测试。自定义函数声明的两组旧失败仍可复现，C++ 为 570 项中 140 项失败，客户端为 956 项中 162 项失败，涉及复合类型等声明。其余 12 组 C++ 和 27 组协议测试通过。

<a id="delivery-stage-order-20261129"></a>
## 2026-11-29 · 订单状态的顺序和类型

旧版 `d6d4e553` 接受 `min(状态域)`。新版 `ef6ed1d4` 和 PostgreSQL 18.6 都在检查 SQL 时返回 42883，即使表为空或查询限制返回零行。把域显式转回原枚举后，两库都能返回最早和最晚的状态。用 `psql` 18.6 在两库运行手册示例，结果都是 `queued`、`done`。[手册](MANUAL.md#delivery-stage-order) · [回归测试](../tests/prepared_global_aggregate_protocol_e2e_test.py)

| 和 PostgreSQL 18.6 的逐项对照 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 状态、域、显式转换、参数、窗口及子查询 | 92/245 | 245/245 |
| 比较运算和自定义同名函数 | 21/99 | 93/99 |
| 单独返回条件表达式、COALESCE 和类型名称 | 14/42 | 17/42 |
| 上轮的枚举、同名类型及更改标签 | 165/165 | 165/165 |
| 上轮的视图、混合统计和域 | 27/33 | 33/33 |
| 上轮的整数主键和范围 | 151/152 | 151/152 |

对照覆盖普通查询、扩展协议的文本和二进制结果、实际的类型编号、数据行、错误码和消息顺序。两个模式分别定义了同名枚举，标签顺序相反。100 组随机范围另外与 Python 按声明顺序计算的结果核对，包含空字符串、空值、`NULL`、`1` 和 `01`。插入一个排在首位的新标签、再改名后，查询随之返回新的最早状态。[客户端列说明测试](../tests/aggregate_result_type_describe_protocol_e2e_test.py)

另外用一张订单表测试了自定义函数。给 `public.stage_name` 分别定义接收订单状态（枚举）和带约束的订单状态（域）的两个版本。PostgreSQL 18.6 会根据传入列的类型选中对应版本。当时的版本 `ef6ed1d4` 可以创建这两个版本，但传入有值的状态列时，两次查询都报“找不到函数”（42883）。显式传入同一域类型的空值 `NULL::shop.required_step` 时，两库都调用了接收域的版本。把函数取名为 `public.min` 也得到相同结果。

单独查询某些条件表达式或 `COALESCE` 的值和类型名称时，列说明或结果也有差异。整数主键对照中，包含序列的筛选条件仍有调用次数差异。

两个连接验证了可重复读事务、列权限和逐行访问策略。独立的排序表达式逐行推进序列，分析阶段拒绝域参数时，序列保持原值。保存点回滚后可继续查询。ext4 和 tmpfs 各强制停止数据库三次，分别验证打开旧库、撤销未提交数据、保留已提交的状态和新增标签，并用旧版重新打开。本轮通过 12 个 C++ 测试和 16 个客户端协议测试。[性能报告](performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

<a id="order-number-range-20261128"></a>
## 2026-11-28 · 整数主键和订单状态的最小值、最大值

在含 4,096 个不同整数编号的表里，同时取最小值和最大值，旧版 `59082cb8` 的执行计划读取 4,096 行。新版 `d6d4e553` 读取两条索引记录和两行表数据。一个范围里只有一条记录时，两个方向查到同一行，只向上返回一行。空范围返回两个 NULL。只允许读取编号的用户可以查最小编号，筛选条件引用没有读取权限的列会报 42501。[取行数和权限回归](../tests/aggregate_filter_clause_protocol_e2e_test.py)

| 和 PostgreSQL 18.6 对照的执行结果 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 整数主键、参数、范围和逐行筛选 | 142/152 | 151/152 |
| 两个不同模式的同名枚举、空值、排序、去重和改名 | 1/165 | 165/165 |
| 视图、混合统计、别名、枚举上定义的域及错误查询 | 12/33 | 27/33 |

检查了普通查询、重复绑定参数和文本、二进制结果中的消息顺序、列名、类型、返回值、错误码及连接状态。枚举类型号在每个实例按模式和名称从系统目录取出。用 `psql` 18.6 在两库运行手册原例，得到订单号 117 和 138、状态 `queued` 和 `done`。100 组随机的 64 位编号范围同时与 PostgreSQL 和 Python 精确整数结果一致。[枚举回归](../tests/prepared_global_aggregate_protocol_e2e_test.py) · [客户端列类型回归](../tests/aggregate_result_type_describe_protocol_e2e_test.py)

整数对照中，筛选条件 `nextval('calls')>0` 会推进序列。200 行样本的查询结果相同，本库调用序列 200 次，PostgreSQL 调用 2 次。额外对照中的 6 处差异来自枚举上定义的域。直接把这种域交给最值函数时，本库接受该参数，PostgreSQL 报 42883。

两个连接验证了保存点回滚、可重复读事务、列权限、行访问策略和继承表。另一个连接用 24 个事务成对修改主键时，本库连续读取 80 次，两端始终属于同一次提交。ext4 和 tmpfs 各强制中止进程三次，验证旧库可读、未提交修改撤销、已提交修改保留，最后用旧版重新打开。通过 8 个 C++ 测试和 19 个协议测试。[手册示例](MANUAL.md#order-number-range) · [各项耗时](performance-report-2026-10-30.md#order-number-range-cost-20261128)

<a id="ordered-prices-20261128"></a>
## 2026-11-28 · 统计函数内的排序

在价格 2、2、10 和 NULL 上，旧版 `0cb64687` 计算 `avg(DISTINCT price ORDER BY price DESC)` 返回 0。新版 `59082cb8` 和 PostgreSQL 18.6 都返回 6。按另一个没有参与去重的列排序，两库都报 42P10，即使限定返回零行也会报错。聚合名称相同的普通函数使用该排序写法会报 42809。[SQL 回归测试](../tests/prepared_global_aggregate_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 的逐项对照 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 使用各自的默认文本排序 | 33/229 | 223/229 |
| 同一批查询，两边的文本列都显式指定 `en_US.utf8` | 33/229 | 229/229 |
| 列权限、行访问策略、函数、序列、视图、连接与参数反复绑定 | 15/61 | 56/61 |

229 组覆盖普通查询和扩展协议的文本、二进制结果。核对消息顺序、列名、类型、长度、结果格式、返回值、错误码与结束状态。旧版曾把带筛选条件的最小值列说明写成 `text` 并丢失别名，新版保留实际的列名和 `bigint` 类型。浮点样本按升序和降序求平均时，一个结果为零，另一个大于零，两者均符合 PostgreSQL。排序条件引用同一个序列调用时，每行只调用一次。筛选排除的行不会计算会除零的排序键。[列说明回归](../tests/aggregate_result_type_describe_protocol_e2e_test.py) · [排序回归](../tests/ordinary_aggregate_order_keys_test.cpp)

默认设置下的 6 处差异来自两条文本最大值查询的三种执行方式。对 `A`、`a`、`0` 显式用 `C` 排序，两库都返回 `a`。显式选择 `en_US.utf8` 时都返回 `A`。另外 61 组中的 5 处差异是报错前发送的消息不同。读取尚未调用的序列时两库都报 55000。用户无权读取排序或筛选列时，两库都报 42501，本库在绑定并返回列说明后报错，PostgreSQL 在完成绑定之前报错。

62 组包含空值、64 位整数上下限和相邻大整数的去重计数与合计均与 PostgreSQL 及 Python 精确整数计算一致。两个连接检验了列权限、行访问策略、保存点、并发提交和可重复读事务。ext4 和 tmpfs 各强制停机三次，新版可打开旧库，未提交的更改回滚，已提交的结果由新旧程序重新打开后都能读到。本轮 10 个 C++ 测试和 19 个客户端协议测试通过。[耗时对比](performance-report-2026-10-30.md#ordered-prices-cost-20261128)

<a id="distinct-products-20261128"></a>
## 2026-11-28 · 统计不同的整数和价格

旧版 `4744d52b` 单独计算整数的去重平均值会返回 0，同样写法的最小值和最大值会返回 NULL。在价格为 2、2、10、−2、NULL 的表中，新版 `0cb64687` 与 PostgreSQL 18.6 都返回平均值 3.3333333333333333、最低价 −2 和最高价 10。测试还覆盖只剩空值、没有符合条件的行和筛选后只有一种价格的情形。[回归用例](../tests/prepared_global_aggregate_protocol_e2e_test.py)

| 与 PostgreSQL 18.6 逐项对照 | 旧版一致 | 新版一致 |
|---|---:|---:|
| 普通 SQL 和扩展协议，含二进制结果、重复绑定参数和序列 | 103/186 | 173/186 |
| 浮点数、带小数的金额、文本、数组、自定义类型等 | 10/20 | 18/20 |
| 列权限、行访问策略、视图、继承表与函数名称 | 4/10 | 7/10 |

第一组核对消息顺序、列名和类型、长度、文本或二进制格式、每个返回值、结束状态及错误码。剩余差异涉及 `avg(DISTINCT i ORDER BY i DESC)`，以及从派生表、公用表表达式和连接读取时扩展协议返回的列信息和格式。另外，把文本传给整数平均值时，两库返回相同错误码 42883，报错前发给客户端的消息不同。

另两组仍有这些差异：

- 以整数为基础的自定义域求平均值时报错。按枚举值取最小值的例子中，枚举顺序是 `('b','a','c')`，本库得到 `a`，PostgreSQL 得到 `b`。
- 父表开启行访问策略后，以表所有者身份查询父表，普通和带 `pg_catalog.` 前缀的平均值都漏算了子表中的值。单独读取父表（`ONLY`）结果一致。另测未开启策略的父子表，包含子表或仅查父表两种写法均一致。
- 对名为 `app.avg` 的普通函数使用 `DISTINCT` 时，本库报 42883，PostgreSQL 报 42809。

62 组带有空值、正负数和相邻大整数的筛选样本，新旧版和 PostgreSQL 的去重计数与合计均符合 Python 的精确整数计算。另用四对相邻的 64 位整数检查正序和逆序插入后的最小值、最大值、计数和合计，32 个结果与 PostgreSQL 一致。两个不同的正数合计可达 18446744073709551613，两个负数合计可达 −18446744073709551615。两端的四个数一起算，合计为 −2，平均值为 −0.5。

两个真实连接验证了列权限、行访问策略、保存点和可重复读事务。恢复测试在 ext4 和 tmpfs 各强制停机三次：新版能读取旧库，提交前中断的更新和删除会撤销，提交后的更改重启后保留，旧版也能重新打开读取。本轮 8 个 C++ 测试和 16 个客户端协议测试通过。全表统计用例在本库通过 88 条，在 PostgreSQL 通过 89 条，参考实例多执行了一条开启事务的命令。[本机耗时](performance-report-2026-10-30.md#distinct-products-cost-20261128)

<a id="text-order-code-20261128"></a>
## 2026-11-28 · 文本等值和范围查询

旧版 `4ed3a23a` 在有 4 行的表里查询 `tag >= 'bbb' AND tag <= 'bbb'`，结果正确，但扫描了 4 行。新版 `4744d52b` 通过索引只取 1 行。可重复读事务先读这笔订单，另一个连接改了编号并提交，原事务仍能读到旧编号。该回归同时核对文本范围、指定二进制排序的范围、大部分行命中时的扫表次数和结果。[回归用例](../tests/equality_scan_cost_protocol_e2e_test.py)

| 核对内容 | 结果 |
|---|---|
| 默认排序的 `text` 和 `varchar(40)` | 每种 188 组。新版有索引、移除索引、旧版及 PostgreSQL 18.6 的返回值均一致 |
| 普通查询与扩展协议 | 核对消息顺序、返回行、空值、类型、长度、结果格式、命令状态和错误码。覆盖参数重新绑定、文本和二进制响应 |
| 读写与权限 | 8 组结果与旧版、PostgreSQL 一致，覆盖 UPDATE 和 DELETE 的 RETURNING、保存点回滚、重建索引、列权限和行访问策略 |
| 系统缺少默认语言环境 | 在隔离的进程中模拟。新版和旧版按字节筛选的结果一致，建索引和移除索引都得到相同结果 |
| 提交前后强制停机 | 在 ext4 和 tmpfs 各停机 3 次。用新版打开旧库，未提交的更新和删除回滚，已提交的更新保留。旧版重新打开也读到了新值 |

样本含大小写、带重音的字母、两种写法的同一个重音字符、中文、空字符串和 NULL。本轮 11 个 C++ 测试、15 个客户端协议测试全部通过，包括上一轮失败的索引测试。[空字符串测试](../tests/gist_empty_key_protocol_e2e_test.py) · [索引范围测试](../tests/gist_typed_bounds_api_test.cpp)

另测会报错或会改动序列的筛选条件时，新旧版本的行为一致，但与 PostgreSQL 的执行顺序有差异。在 6 行的样本上，先判断除法再判断编号，本库报除零，PostgreSQL 在该计划中先筛编号并返回两行。两次查询后，本库的序列值先后为 6 和 10，PostgreSQL 为 3 和 6。[实际耗时](performance-report-2026-10-30.md#text-order-code-cost-20261128)

<a id="aggregate-key-filter-20261128"></a>
## 2026-11-28 · 用主键筛选各项统计所需的行

用同一份数据比较旧版 `babaa3b0`、新版 `4ed3a23a` 和 PostgreSQL 18.6。2,048 行中取 `id<17` 的数量合计，新版执行计划显示读取 17 条索引记录和 17 行表数据。两段不相交的条件分别选 4 行和 7 行，合计只读 11 行。条件重叠时，执行计划只读 23 个不同的编号。若同时需要不带条件的全表计数，所有行都会参与。[回归用例](../tests/aggregate_filter_clause_protocol_e2e_test.py)

| 核对内容 | 新旧版一致 | 新版与 PostgreSQL 一致 |
|---|---:|---:|
| 普通查询、扩展协议文本及二进制结果、参数重用、序列调用次数 | 86/86 | 83/86 |
| 小数金额、布尔统计、64 位主键、列权限、行访问策略、保存点、继承表 | 11/11 | 11/11 |
| 72 对组合筛选条件，含空值、负数、64 位边界和分散插入的订单编号 | 72/72 | 72/72 |

前三种协议执行同一条 `GROUP BY v ORDER BY v` 时，本库新旧版返回相同顺序。PostgreSQL 返回相同的值和个数，但排序不同。这三处差异仍保留。除零的筛选或查询条件仍会报错。另用两个实际连接验证可重复读事务，其他连接更改主键并提交后，已开始的读事务仍得到原来的合计。读事务结束后可以看到新的合计。

恢复测试在 ext4 和 tmpfs 各运行一次。旧版创建表和主键后强制停机，新版可按两个范围读取。修改金额并删除一行后，在提交前强制停机，原合计和行数恢复。另一次更改主键并删除一行，提交后强制停机，新旧版本都读出正确结果，重启后的索引只取 7 行。

本轮 6 个 C++ 测试通过。19 个协议测试中 18 个通过。剩下的等值扫描测试在新旧版都因同一条 GiST 查询失败，预期使用一次索引，实际扫描了表中 4 行。[性能报告](performance-report-2026-10-30.md#aggregate-key-cost-20261128)

<a id="integer-sum-20261128"></a>
## 2026-11-28 · 对整数求和

在旧版 `27abdf01`、新版 `babaa3b0` 和 PostgreSQL 18.6 上运行相同的查询。另选的 50 组比较全部一致，核对了消息顺序、列名和类型、结果格式、返回值、结束状态及错误码。覆盖正负数、空值、过滤、多个合计、去重、排序、除零，以及同一条带参数的查询多次执行。普通查询和客户端指定的二进制返回格式均已检查。

扩充的全表聚合测试在本库通过 73 项，PostgreSQL 通过 74 项，参考实例多执行了一条开启事务的语句。四个输入 `2147483647, 2147483647, -2, NULL` 的合计是 `4294967292`，类型为 `bigint`。合计四个最大的 `bigint` 得到精确的 `numeric` 结果 `36893488147419103228`。本轮运行的 12 个协议测试和 6 个 C++ 测试均通过。[协议用例](../tests/prepared_global_aggregate_protocol_e2e_test.py)

旧版写入数据后强制停止，用新版打开，合计仍为 `4294967294`。新版在删除一行但尚未提交时强制停止，重启后合计恢复。另一次把一行改为 `-12` 并提交，强制停止后，新旧版本都读出 `2147483635`。磁盘和内存文件系统各验证一次。[查询耗时](performance-report-2026-10-30.md#integer-sum-cost-20261128)

<a id="default-functions-20261128"></a>
## 2026-11-28 · 建表和改表时检查默认值里的函数

旧版为 `fbf0f409`，新版为 `27abdf01`。以下各组在旧版、新版和独立的 PostgreSQL 18.6 实例上执行相同 SQL。建表组比较服务器消息顺序、错误码及正文，查找同名函数时还核对插入行返回的实际值。各组独立运行，部分写法重复。

| 检查内容 | 旧版与 PostgreSQL 一致 | 新版与 PostgreSQL 一致 |
|---|---:|---:|
| 常见函数、嵌套算式、同一行引用、子查询等 70 种写法 | 19/70 | 70/70 |
| 三种模式查找顺序下，同名的内置函数和自定义函数 | 11/21 | 21/21 |
| 空值、参数类型、引号、排序和过滤条件 | 0/34 | 34/34 |
| 另选的字符串和 JSON 函数、统计与其他写法 | 3/17 | 10/17 |

在最后一组里，旧版已一致的三项继续一致。七处差异涉及未定义的普通函数、`regexp_split_to_table`、`json_array_elements`、`pg_get_keywords`、`json_object_agg`、带 `WITHIN GROUP` 的百分位函数，以及 `FILTER (WHERE 2+3)` 的报错原因。此前的 63 种列默认值复测由 59/63 提高到 63/63，另四组的结果仍为 120/126、34/34、19/19、11/13。 [前次测试](#column-default-rules-20261128)

普通和扩展协议都检查了改表失败后插入行仍得到原默认值。另用普通协议检查保存点回滚及模式查找顺序。正式用例在本库和 PostgreSQL 18.6 均通过。17 项相关协议测试通过 16 项，剩下的嵌套窗口查询测试包含 325 个请求，新旧版本逐条回复相同，均有 42 个结果与预期不同。10 项 C++ 用例通过。其中一项此前检查旧的函数文件名，此次改用实际存储路径，并核对同名重载和重复声明的错误码。 [默认值回归](../tests/column_default_expression_protocol_e2e_test.py) · [函数存储回归](../tests/schema_routine_namespace_identity_test.cpp)

ext4 和 tmpfs 各用旧版创建一张带 `DEFAULT sum(1)` 的表并写入数据。升级后可将旧定义替换为合法默认值。提交后强制终止服务，行值与新默认值能读回。另一次在事务未提交时终止服务，重启后丢弃该事务的改表和写入，旧程序也能读回。 [实测耗时](performance-report-2026-10-30.md#default-function-cost-20261128)

<a id="skip-existing-column-20261128"></a>
## 2026-11-28 · 两个连接同时给订单表加列

在 PostgreSQL 18.6、本库旧版 `405ede0d` 和新版 `fbf0f409` 上，各用两个连接同时添加同名列，分别指定默认值 11 和 22。每个版本用八张新表各做一次。每次都只有一个连接真正添加了列，另一个收到“列已存在”的提示（42701）。随后插入一行，读到的默认值都来自成功加列的连接。

另外测试了第一个连接尚未结束事务、第二个已经发出加列请求的情况。第一个提交，第二个收到提示，新行的值是 11。第一个回滚，第二个成功加列，新行的值是 22。手册中已有数量列的例子也在三个实例中返回了 5。 [运行示例](MANUAL.md#skip-existing-column)

18 项客户端协议测试和 9 项 C++ 测试通过。新增的 C++ 检查在一次改表的两条“已存在”提示到达时，分别确认数据库没有为跳过的操作创建备份。用 ext4 和 tmpfs 分别打开旧库升级，在事务提交后和下一次事务提交前强制结束服务，重启并核对行值、默认值以及旧版能否读回。 [改表回滚测试](../tests/ddl_add_column_clean_rollback_test.cpp) · [两轮性能测试](performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

重新运行下面五组默认值测试，新旧版本的 255 个观察结果逐项相同。其中 243 个与 PostgreSQL 一致，剩下的差异见下一节。

<a id="column-default-rules-20261128"></a>
## 2026-11-28 · 默认值报错后，表里还留下什么

对照程序取自 `11d12af8`，本版取自 `405ede0d`。在独立数据目录中执行相同 SQL，与 PostgreSQL 18.6 比较。各组用到部分相同的语句，按测试目的分别计数。

| 测试内容 | 比较方式 | 旧版一致 | 本版一致 |
|---|---|---:|---:|
| 63 种默认值和改表写法 | 普通 SQL 消息顺序、错误码和错误正文 | 18/63 | 59/63 |
| 连续建表、改表、保存点、回滚及其后的读写 | 42 次操作分别用普通 SQL、文本和二进制执行，比较列描述、实际值、命令和事务状态 | 48/126 | 120/126 |
| 同名临时表和普通表的自动编号列、计算列以及默认值 | 实际写入和返回结果、错误码 | 16/34 | 34/34 |
| 失败后查询系统目录，重用表名和序列名 | 表、序列、属性和默认值记录，再次插入 | 7/19 | 19/19 |
| 已有列、缺少表、系统列等同时遇到无效默认值 | 消息顺序，错误与提示的代码和正文 | 2/13 | 11/13 |

常量、算式、时间关键字、序列、`EXTRACT` 的日期字段以及生成列仍有覆盖。引号中的列名、`CASE` 的未选分支、数组、嵌套调用和各种子查询均有拒绝用例。在 PostgreSQL 18.6 的 `psql` 中，两个服务器都返回了订单金额 21，也都给出了“默认值不能引用列”的错误正文。本库尚缺这个错误在 SQL 中的行号和箭头位置。

63 种写法中，`count(*)`、`row_number() OVER ()` 和 `generate_series(1,2)` 仍会被本库接受。带 `PARTITION BY i` 的窗口默认值两边都拒绝，本库先报列引用错误，PostgreSQL 先报窗口函数错误。126 组中的六处差异均来自用 `to_regclass` 检查对象，本库返回 `42883`。另用 `pg_class` 检查并重新建表，确认被拒绝的表及其序列均未留下。错误优先顺序组还有两处差异，本库接受了 `current_date::integer`，遇到错误的 `FETCH` 写法时双方均报 `42601`，正文不同。`SYSTEM_USER` 可以声明为默认值，本库单独读取这个关键字时仍报找不到列。

17 项相关协议回归和 13 项 C++ 回归全部通过，新增检查也在真实 PostgreSQL 18.6 执行。上一批默认值的 52 组读写结果全部保持，49 组与 PostgreSQL 一致。 [正式回归](../tests/column_default_expression_protocol_e2e_test.py) · [上次读写对照](#expression-inputs-20261128)

分别在 ext4 和 tmpfs 上用旧版建库，保留一份当时接受的跨列默认值。升级后可以继续修改这张表，并把旧定义替换为合法默认值。两次强制终止分别发生在一轮改表和写入已提交之后，以及另一轮改表和写入尚未提交时。重启后读出的行和默认值都属于已提交版本，旧程序也能重新打开读取。 [建表与改表耗时](performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

<a id="expression-inputs-20261128"></a>
## 2026-11-28 · 算式默认值与带引号的列名

在上一版、本版和 PostgreSQL 18.6 上运行同一组 16 条 SQL。每条分别测试普通查询、预先查看结果列、文本执行和二进制执行。比对消息顺序、字段描述、数据、错误码、命令结果和事务状态。各实例的物理表编号只比较是否存在。64 组中，旧版有 34 组与 PostgreSQL 一致，新版有 61 组一致。计算列、约束、同一列重复出现、空值、序列和大小写不同的列名均有覆盖。

测试表里有两个容易混淆的列名，一个是单独的星号，另一个是两侧各带一个双引号的星号。更新任一列后，生成列都从正确的值计算。约束失败返回 `23514`，先前的数据仍能读出。限定列名以及只在需要时读取列值的执行路径也通过了原生测试。另一组 52 个既有默认值结果全部与上一版一致，49 个与 PostgreSQL 一致。 [协议回归](../tests/column_default_expression_protocol_e2e_test.py) · [列名回归](../tests/quoted_column_predicate_test.cpp) · [此前的三处差异](#literal-default-rows-20261128)

本版通过了 10 项相关 C++ 回归和 16 项协议回归中的 15 项。剩余一项检查 `ln(-1::numeric)`。本库与 PostgreSQL 都返回 `2201E`，本库在报告错误前已发出结果列描述。该项在旧版上同样失败，也对应本次 64 组中的三处差异。默认值协议回归还在 PostgreSQL 18.6 上单独通过。

在 ext4 和 tmpfs 上分别用旧版创建表，升级后插入两行，提交并强制终止进程。重新打开后，已提交的星号列及计算结果均正确。接着用保存点撤销更新，再在删除尚未提交时强制终止。重启后两行均恢复，旧版也能重新打开并读出这些值。 [性能报告](performance-report-2026-10-30.md#expression-default-cost-20261128)

<a id="literal-default-rows-20261128"></a>
## 2026-11-28 · 宽表使用固定默认值时写入了什么

在新旧本库及 PostgreSQL 18.6 上创建带整数、小数、日期、带引号的文字、空字符串、布尔、空值、数组、生成列、自增列及序列默认值的表。13 条 SQL 分别用普通查询、只查看结果列、文本执行和二进制执行。每次核对列描述、原始字段、命令、错误码和事务状态。52 组结果与上一版完全相同，其中 49 组与 PostgreSQL 一致。三处差异是把 32768 写入 `smallint` 时，普通、文本和二进制执行均返回 `22023`，PostgreSQL 返回 `22003`。两边都拒绝了这次写入。

正式回归还向同一张表写入两行，分别显式给一列传 41 和 NULL，逐行核对最小 32 位和最大 64 位整数、布尔值、带引号的文字、空字符串、显式 NULL 和对象编号。整项回归在本库和 PostgreSQL 18.6 上都通过。17 项相关协议回归以及 10 项原生回归通过，覆盖生成列、序列、域、数组、默认值事务和对象引用。[默认值协议回归](../tests/column_default_expression_protocol_e2e_test.py)

旧版创建表并写入已有数据，升级后再写入两行，提交确认后强制终止进程。读回整数、文字、小数与生成列后，测试保存点撤销，再在另一次插入尚未提交时强制终止。两次恢复和旧版重新打开读取都得到预期三行。上一轮的 244 组写入协议检查在最终程序全部复跑，仍为 197/244 对齐，普通 SQL 仍为 61/61。另复跑权限、触发器和常量唯一索引专项，结果与上一版一致。 [前一轮边界](#zero-column-writes-20261128) · [宽表耗时](performance-report-2026-10-30.md#literal-default-cost-20261128)

<a id="zero-column-writes-20261128"></a>
## 2026-11-28 · 没有列的表怎样写入、删除和回滚

以 PostgreSQL 18.6 为参照，在独立实例上分别从新建的零列表和删除最后一列的旧表开始。每条 SQL 用普通查询、只查看结果列、文本执行和二进制执行四种方式测试。每次置于独立事务中，成功时再读行数，最后回滚。核对消息顺序、列名、类型、是否来自表、列号、类型长度与精度、格式、逐行原始字段、错误码、命令标签和事务状态。

| 测试范围 | 旧版相符 | 新版相符 | 其中新版普通 SQL |
|---|---:|---:|---:|
| 默认行、返回常量和星号、清空表、写入后再查询 | 32/112 | 86/112 | 28/28 |
| 新表、临时表、指定模式、自增列和生成列 | 24/72 | 57/72 | 18/18 |
| 来源函数、多行与零行、编号、排序、连接和派生表 | 13/60 | 54/60 | 15/15 |

只查看结果列时也检查表的行数。扩展协议仍有 47 组差异，例如零列表上的 `RETURNING *` 应该在解析时失败，本库在执行时才报错。有写入步骤的 `WITH` 查询可能在执行前漏报结果列。除零错误的最终错误码一致，发送错误之前的消息顺序不同。

用 PostgreSQL 的 `psql` 18.6 分别连接两个数据库，输入同一份脚本，都得到写入返回值 7、总数 3、三条删除返回值 9，回滚后总数仍为 3。用两个本库连接实测，一个连接尚未提交的插入和删除对另一个连接不可见，提交后可见。另测按行触发的插入和删除各产生两条记录。权限和行安全策略的 34 步中，31 步与 PostgreSQL 一致，三个禁止写入的操作都被拒绝，但错误码分别为 `XX000` 或 `22023`，PostgreSQL 返回 `42501`。以常量 1 建唯一表达式索引的建索引步骤仍失败，无法保证这种表最多一行。

在 ext4 和 tmpfs 上分别用旧版建表并删掉最后一列，再用新版打开同一数据目录。两种文件系统都分别在写入提交后、以及删除和插入尚未提交时强制终止服务。重启后逐行检查零字段结果及行数，还验证了保存点、正常重启、旧版重新打开读取。该结果限于这两种普通表和本次写入路径。

另有 18 项相关协议回归和 12 项原生回归通过，覆盖默认值、触发器失败、索引撤销、生成列、行安全策略和已有表查询。正式协议回归新增了零列表的保存点、错误后的行数、二进制返回值及来源函数编号检查，同一组新增断言也在 PostgreSQL 18.6 上通过。[协议回归](../tests/dml_returning_describe_protocol_e2e_test.py) · [使用示例](MANUAL.md#zero-column-writes) · [性能报告](performance-report-2026-10-30.md#zero-column-write-cost-20261128)

<a id="dropped-columns-20261128"></a>
## 2026-11-28 · 删列后，默认值、注释和客户端继续认得原来的列

把 PostgreSQL 18.6、旧程序和新程序分别放在独立数据库中执行相同 SQL。普通表的 111 组对照全部通过，其中上一轮剩下的四组都涉及删除中间列。表中按每个专项的实际检查数计数。一次简单查询、一次执行前查看结果列、一次文本执行和一次二进制执行各算一组。边界及级联专项也含 DDL 命令。

| 检查 | 旧版符合 | 新版符合 |
|---|---:|---:|
| 原普通表查询专项 | 107 / 111 | 111 / 111 |
| 原连接、子查询等补充专项 | 55 / 76 | 55 / 76 |
| 删列、默认值、同名重加、改名、注释和保存点 | 37 / 132 | 124 / 132 |
| 删除唯一剩余的普通列，再回滚或重加 | 10 / 34 | 34 / 34 |
| 自增列、生成列、目录名称冲突和 1,600 列上限 | 10 / 20 | 20 / 20 |
| 数组、外键、主键和索引等补充检查 | 5 / 15 | 12 / 15 |
| 删除含域的模式、级联删列和回滚 | 8 / 16 | 14 / 16 |

四种查询方式核对了消息顺序、列名、是否有来源表、列号、类型、长度、精度、返回格式、数据行、错误码、命令和事务状态。正式协议回归还按当前实例的实际表编号检查列来源，确认原默认值的对象编号和列注释都保留。删掉唯一一列后，原来的三行仍分别返回，`count(*)` 为 3。再次加列后，三行都能读到新列的默认值。 [协议回归](../tests/quoted_range_column_projection_protocol_e2e_test.py) · [列默认值回归](../tests/attribute_default_catalog_test.cpp)

132 组中的八组差异来自视图。行值相同，本库少报视图结果列的来源。15 项补充检查中，读取 `pg_index.indkey`、通过 `information_schema.columns` 查位置和删除仍被外键引用的最后一个主键列仍有差异。级联专项的两条成功命令少了 PostgreSQL 的提示消息。该版在零列表上执行 `INSERT ... DEFAULT VALUES` 仍会报错，修复后的结果见[零列表写入](#zero-column-writes-20261128)。

在磁盘和内存文件系统上分别用旧版建表并写入数据，升级后删列、重加列并提交。正常重启后核对列号和数据，再分别在未提交更新和未提交删列期间强制终止进程。四次恢复都保留已提交的结果，未提交修改已撤销。另用整数数组和文本数组验证了强制终止后重启、再次删列及写入。旧版以前已经压紧过的编号，也经过单独升级验证。

17 个相关协议测试程序通过。14 个 C++ 测试程序中有 13 个通过。`sequence_full_test` 在新旧程序上都停在序列改名的既有断言，该断言要求存储的默认表达式文本包含新名字。单独运行其中的序列随表删除、随列删除两段均通过。 [序列回归](../tests/sequence_full_test.cpp) · [目录持久化回归](../tests/catalog_clean_publication_test.cpp) · [耗时对照](performance-report-2026-10-30.md#dropped-columns-cost-20261128)

<a id="table-star-20261128"></a>
## 2026-11-28 · 在同一条查询里返回整行和计算列

上轮的 63 组金额对照现已全部与 PostgreSQL 18.6 一致。之前有三组使用 `SELECT a.*, ...`，客户端会收到五列的说明，执行时每行却只有三列。新版本在普通文本查询、绑定后的文本和二进制查询中都返回预期的五列。再次运行更早的 96 组类型对照，新旧版本均有 90 组一致。[金额专项](#table-cast-20261128)

| 对照范围 | 旧版符合 | 新版符合 |
|---|---:|---:|
| 28 种普通表查询，含星号位置、重复列、别名、按列号排序、分组、窗口、零行和空表 | 48 / 111 | 107 / 111 |
| 19 种补充写法，包括带引号的列、连接、子查询、切换模式路径和写入后返回列 | 19 / 76 | 55 / 76 |
| 角色获授整张表的读取权限，分别查询原始列、附加计算列及零行结果 | 8 / 12 | 12 / 12 |

与真实 PostgreSQL 逐项比较消息顺序、列名、是否有来源表、源列号、类型、长度、精度、格式、每行的实际字节、NULL、SQLSTATE、完成标记和事务状态。协议包括普通查询、执行前查看列、文本与二进制绑定结果。普通查询无法单独发送绑定参数，因此含参数的一条只对照了三种模式。另有正式回归按各自实例的实际表 OID 检查列来源，用序列验证查看列时不会执行表达式。该程序在本库和 PostgreSQL 18.6 上均通过。[协议回归](../tests/quoted_range_column_projection_protocol_e2e_test.py) · [C++ 回归](../tests/prepared_star_binding_identity_test.cpp)

这轮剩下的四组涉及同一张删过中间列的表。直接读取 `pg_attribute`，PostgreSQL 保留第三列的编号 3，而当时的本库把它改为 2。四组现已通过复测，返回的行值一直一致。 [删列复测](#dropped-columns-20261128) 补充对照仍有 21 组差异，包括连接和子查询的列来源、对名称为 `"*"` 的列再次做类型转换、缺失列的报错时机，以及分组结果中带空格的文本。读者可分别用 `SELECT m.*, CAST(m."*" AS varchar(2)) FROM shop.marks m` 和 `SELECT m.*, count(*) FROM shop.marks m GROUP BY m.id` 检查后两种数据处理情形，其中 `id` 是主键，表中有一列名为 `"*"` 的文本。[使用手册](MANUAL.md#table-star-results)

旧版建库后，用新版提交一笔更新，再开启事务修改另一行。在 ext4 和 tmpfs 分别强制中止数据库，由旧版和新版各恢复一次。四次都读回已提交的金额，未提交的更新均回滚。新版重启后的星号查询也与 PostgreSQL 返回的文本及二进制结果一致。真实 `psql` 对零行查询给出了基础三列以及计算列 `price numeric(5,2)` 的说明。

选跑 20 个协议测试程序，新版 16 个通过。窗口、数组、类型转换三个程序各有 42、24、33 个既有差异，失败的用例编号与旧版相同。维护进度程序在新旧版均未观察到期望的 VACUUM 进度。选跑 8 个 C++ 测试，7 个通过。余下的 RETURNING 声明测试仍在带引号的自定义 `extract` 上失败，与旧版相同。[暂缓记录](issue-review-r243-temporal-part-input.md) · [性能报告](performance-report-2026-10-30.md#table-star-cost-20261128)

<a id="table-cast-20261128"></a>
## 2026-11-28 · 查询结果中的小数位数

在含两行的普通表上，以旧版 `ac4d08bb`、新版和 PostgreSQL 18.6 执行 16 种查询，共 63 组对照。分别检查语句描述、绑定后的文本和二进制结果、普通 SQL 查询。比较列名、来源表是否存在、源列编号、类型、长度、精度、格式、逐行数据、参数类型和结束消息。覆盖按十位取整、小数位数大于总精度、别名、数组、参数、NULL 和零行。旧版与 PostgreSQL 符合 23 组，新版符合 60 组。余下 3 组涉及同一个查询，同时选取 `t.*` 和两个金额表达式时，语句描述正确，实际返回的行仍未展开星号。另复查上轮的 96 组，符合数从 87 增至 90，余下 6 组涉及整数别名和自定义域。[正式回归](../tests/numeric_column_modifier_protocol_e2e_test.py)

选跑 15 个协议测试程序，13 个通过。包含 777 个请求的转换测试在新旧版有相同的 33 个差异。包含 630 个请求的数组测试从 27 个差异降到 24 个，其中第 178、300、422 个请求的小数精度已对齐。另运行 5 个 C++ 数值测试，全部通过。可用 `DBMS_MAIN=/绝对路径/dbms_main python3 tests/numeric_column_modifier_protocol_e2e_test.py` 运行金额专项。该程序也支持 `--reference18` 在 PostgreSQL 18.6 上核对。[历史用例](issue-review-r324-array-constructor-typmod.md)

用旧版建表，新版提交金额 12.30，随后在事务中写入 7.90，并核对两次写入返回的二进制金额。在磁盘和内存文件系统上分别强制停止数据库，由新版和旧版各恢复一次。四次均读回已提交的 12.300，未提交的那一行仍为空。两次文件系统测试均用真实 `psql` 验证了零行查询的列说明。[性能报告](performance-report-2026-10-30.md#table-cast-cost-20261128)

<a id="input-types-20261128"></a>
## 2026-11-28 · 检查查询中的常量、参数和列类型

建表并插入整数、NULL 和变长文本，另建一个名称中带括号的整数域。在 SELECT 和 UPDATE RETURNING 中测了 16 种表达式，包括整型别名、参数、列、嵌套函数、数组、带引号的几何类型、域、带精度的 numeric、缺失的列和类型。每种分别请求语句描述、文本结果和二进制结果。逐项核对消息顺序、列名、类型编号、宽度和长度限制、格式、返回字节、错误码、参数说明、命令和事务状态。96 组中新旧版完全一致，87 组也与 PostgreSQL 18.6 相符。

9 组既有差异集中在三处。对物理表做 `SELECT 1::int8`，两种结果格式都在执行时报找不到列。把列转为 `spellings."Price(USD)"` 时，查询的三组检查有类型或执行差异，更新的二进制整数仍返回文本字节。查询 `12.30::numeric(5,2)` 的三组检查均少报精度和小数位数，值和数值的二进制编码正确。

另外运行了 15 个协议测试程序和 13 个 C++ 测试程序，全部通过。覆盖带引号的类型、别名重新注册、用户函数、用空参数选函数、几何输入、域默认值、并发类型查找和崩溃恢复。用旧版建库，再用新版以整数参数更新两行，第一笔提交，第二笔在提交前强制终止进程。在磁盘和内存文件系统上分别用新版和旧版恢复，四次都保留已提交的新值，撤销未提交的修改，并正确区分 NULL 与空字符串。PostgreSQL 18.6 的对应提交和回滚得到相同行。 [别名测试](../tests/quoted_type_spelling_test.cpp) · [函数类型测试](../tests/native_function_result_hint_test.cpp) · [性能报告](performance-report-2026-10-30.md#input-type-cost-20261128)

<a id="returning-describe-20261128"></a>
## 2026-11-28 · 在执行写入前取得返回列

在普通表上实测了 16 种写法。同一个客户端向旧版、新版、PostgreSQL 18.6 发送准备、描述、绑定和执行请求。逐项比对消息顺序、列名、来源表与列号、类型编号、宽度、长度限制、结果格式、二进制行、命令和事务状态。表编号映射到各实例实际创建的表。11 种写法在旧版只得到“没有结果列”，新版的 16 组均与参考库相符。覆盖从两张表返回列、筛选后返回零行、两侧星号、派生表、读写型 `WITH`、标量子查询、旧值与新值、带引号的别名、取号、直接插入及 SQL `EXECUTE`。没有外层 `RETURNING` 的两组仍报告没有结果列。

正式回归还检查了同一已绑定语句的两次列说明、四列交替使用文本和二进制，以及关联子查询。只询问列信息时数量和序列值都保持原值，执行后才发生一次更新和一次取号。一个标量子查询实际返回两行时，先收到正确的列说明，再在执行时报 `21000`，写入回滚。用二进制参数删除不存在的订单时也取得了目标表第三列的准确说明。 [写入描述回归](../tests/dml_returning_describe_protocol_e2e_test.py) · [主键写入回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

用旧版建库、新版执行，提交带来源插入的更新和删除。对另一条含插入的写入只做描述，再执行一条未提交的删除并强制停库。在 ext4 和 tmpfs 上分别用新旧版本恢复，共四次。已提交的修改保留，只描述的插入从未生效，未提交的修改已撤销，空字符串和 NULL 都正确。PostgreSQL 18.6 验证了对应的提交与回滚。

31 个协议测试程序中有 30 个通过。剩余程序在新旧两版的 463 条门户生命周期检查中均有相同的 40 条差异，涉及结果格式 2。6 个原生测试程序中有 5 个通过，另一项的 46 条检查中有 45 条通过。两版都把带引号调用的自定义 `"extract"(integer,timestamp)` 返回类型报告为 `text`，该函数实际声明为 `integer`。受测程序 SHA-256 为 `0ae836ded3050309183fa880cc90509b7a3370515c9792d89f8e2e50145f7812`。 [声明测试](../tests/returning_declaration_api_test.cpp) · [性能报告](performance-report-2026-10-30.md#returning-describe-cost-20261128)

另在两个模式中建立同名订单表。绑定对第一张表的更新后，在同一事务中改变搜索路径，再执行这条已绑定的写入。PostgreSQL 仍修改原表，项目旧版会修改第二张表。这项执行计划差异属于此前暂缓的工作。 [暂缓范围](deferred-scope.md)

<a id="joined-source-key-20261128"></a>
## 2026-11-28 · 按清单提供的主键找订单

在真实的多页订单表中，持有只含无关订单的数据页锁。旧版的清单更新等到超时，新版在锁仍持有时完成更新和删除。两条语句分别匹配两笔订单，核对了命令、返回行和回滚。 [锁页回归](../tests/integer_index_write_protocol_e2e_test.py)

与 PostgreSQL 18.6 对照八种写法，覆盖更新、删除、交换比较左右两端、带 `WITH`、固定店铺加来源编号、已准备的批量更新、空清单、全部未命中及缺少主键列。每次核对返回列名、类型、行值、命令、事务状态和回滚。四个不同来源主键中有三个命中时，新版查目标索引四次并取得三行。编号都不存在时查四次，取得零行。目标表另读取一行以确认需要计算来源清单。 [复合主键访问计数回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

两条修正指向同一个订单时，行只修改一次，但两条修正的赋值都执行。后面一条修正发生除零会使写入回滚。还检查了 NULL 键后的除零、空表与非空表对来源的不同需求、使用忽略大小写的比较、超出 64 kB 预算后仍能处理末尾的修正，以及来源子句在目标表中插入或移动主键。 [专项回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

并发测试分别用更新和删除核对了三种情况。语句开始后才插入的订单不参与本次修改。订单在等待期间换了编号，语句跳过该订单。两条修正原本都符合条件，等待期间订单状态改变，使第一条修正失效，语句按第二条修正执行，返回该修正的编号。每次均通过系统调用记录确认语句已抵达被锁住的页，再让另一个连接写入并提交。

另在停库的测试副本中，把索引中的同一个订单位置登记了两次。用含两条相同主键修正的清单执行删除，末尾条件每检查一次就取一个序列号，随后排除该行。新旧版均删除零行，序列最终为 2。仓库中的原生测试也覆盖了这种情况，并断言确实使用过索引。 [重复记录回归](../tests/native_delete_using_bound_test.cpp)

用旧版建库后换新版写入，检查第三行违反约束时整条更新回滚。提交两笔更新、一笔删除及来源子句的插入，再启动另一个事务修改主键、删除和插入，触发约束错误后强制退出。分别在 ext4 和 tmpfs 上用新旧两版恢复，共四次。已提交的修改均能读回，未提交的修改均已回滚，9,000 字节正文和 NULL 均正确。PostgreSQL 18.6 通过对应的提交与回滚检查。 [性能报告](performance-report-2026-10-30.md#joined-source-key-cost-20261128)

25 项协议和命令行回归、6 项原生测试通过。受测程序 SHA-256 为 `1ed1c68bce9b0468697084cc84bb9941031ffcb6e40ed89ed85ff66b0a96866f`。

<a id="joined-composite-miss-20261128"></a>
## 2026-11-28 · 按清单修改不存在的订单

在多页订单表中锁住只含无关订单的第二个数据页。旧版等待该页并超时。新版在锁仍持有时完成更新和删除，各返回零行。每次仍执行来源里的四次取号。来源最后一行除零时，语句报 `22012`，赋值中的取号尚未发生。另一张表分别测试从未插入、只在第一页以后还有可见记录，以及最后一行已提交删除的情况。只有可见记录才触发只读来源的除零。持有旧快照的连接仍能看到已删除的那一行。空表上的写入型 `WITH` 也会执行，插入的新行在下一条语句可见，随后回滚。 [锁页与快照回归](../tests/integer_index_write_protocol_e2e_test.py)

在独立的并发测试中，更新和删除各先确认订单不存在，抵达被锁住的来源页。系统调用记录确认它们跳过了被锁住的无关目标页。此时另一个连接插入恰好符合条件的订单并提交。释放来源页后，两条语句均返回零行，新插入的订单仍在。

另外对照了新版、旧版和 PostgreSQL 18.6 的八种写法，包括引号、空字符串、SQL NULL、已准备的语句、数据写入型来源和来源条件排除。简单查询协议的列类型、行值、命令和事务状态均符合预期。对三行订单的未命中删除，新版登记一次索引查找、零个索引候选，并从表扫描取得一行来确认需要读取清单。游标按页缓冲。旧版在该路径的统计计数均为零，锁页测试单独证实它读了无关页。 [二进制参数与访问计数回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

扩展协议用二进制参数执行未命中的删除，能完成并返回 `DELETE 0`。另查了同一条带 `RETURNING t.note` 语句的已绑定结果列说明（`Describe Portal`）。PostgreSQL 18.6 返回一个二进制 `text` 列，本项目的新旧两版都返回 `NoData`。后续版本已修复这条语句的列说明。 [复测](#returning-describe-20261128)

在 ext4 和 tmpfs 上各做两次强制退出，用新版和旧版分别恢复。即使外层删除影响零行，来源子句已经提交的插入也须保留，未提交的插入须回滚。同时核对普通更新、删除、未提交的主键修改、约束失败 `23514` 和 9,000 字节正文。PostgreSQL 18.6 核对了对应的提交和回滚。 [性能报告](performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

25 项协议和命令行回归、6 项原生测试通过。受测程序 SHA-256 为 `b763de30ed2b3ec5878ef2357372d48d7acaa3041245394bcf185f30a004cbbe`。

<a id="joined-composite-mutation-20261128"></a>
## 2026-11-28 · 带来源表的更新和删除按复合主键找目标

在同一张表上锁住只含无关订单的页。旧版等待该页，触发超时。新版在锁仍持有时完成直接更新、删除和带 `WITH` 的更新。系统调用跟踪另核对了两次并发操作的先后顺序。语句先跳过无关目标页，在来源页前等待。另一连接随后修改目标主键并提交，原语句恢复后复查条件，更新和删除均返回零行。 [锁页回归](../tests/integer_index_write_protocol_e2e_test.py)

与 PostgreSQL 18.6 对照八种写法的行值、列类型、命令和事务状态。覆盖带引号的列名、含单引号的店铺名、空字符串、`NULL`、预编译语句和含数据写入的来源查询。新版在五种已知主键且确实命中的写法中各访问一次目标索引，包括目标存在但来源条件不匹配的情况。主键来自其他表或未命中时，仍按原流程检查来源。

在项目本身另查了来源计算顺序。主键未命中时，来源仍推进序列。来源后续行发生除零时，无论是否命中目标都报 `22012`，且尚未执行赋值中的序列调用。在 ext4 和 tmpfs 上共四次强制退出，分别用新旧程序恢复。已提交的多表更新和删除保留，未提交的删除、主键修改和约束失败的语句回滚，9,000 字节正文及 NULL 可正确读回。PostgreSQL 通过对应的提交与回滚检查。 [用法](MANUAL.md#write-by-primary-key) · [性能报告](performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

25 项协议和命令行回归、6 项原生测试通过。受测程序 SHA-256 为 `f6ee7878cdf5e999d2801ffdbc78015b7a6515f749e20ec931f0a4aa88ae48e9`。

<a id="composite-mutation-filter-20261128"></a>
## 2026-11-28 · 按主键和状态更新或删除订单

更新和删除可以按完整的复合主键定位记录，再运行原来的 `WHERE`。状态的文字等值比较和 `IS NULL` 等受支持的简单条件可放在主键条件之前。只能用现有存储比较规则证明安全时才会跳过其他行；主键条件之间的除零依然报 `22012`。条件中的 `OR` 仍可选中其他记录。 [专项回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

用 SQL `EXECUTE` 更换主键参数，也用二进制参数和返回值核对了完整条件。读到记录但状态不符时返回零行，主键不存在时索引读取零行。SQL `NULL` 主键输入、文字 `'NULL'`、含单引号的文字、空字符串及易混淆的两组复合键均有覆盖。主键不匹配时跳过后面的序列操作。可空的状态条件为未知时，选中的候选仍执行原表达式，序列会在需要时推进。

在 2,048 行的表中，旧版的七种带附加条件写法均没有索引访问。新版每次访问一次索引，主键存在时取得一个候选，即使该候选之后被状态条件排除。主键不存在时取得零个候选。覆盖状态在前和在后的直接更新、删除、SQL `EXECUTE`、带 `WITH` 的更新和 `EXPLAIN ANALYZE`。只带主键条件的对照在两版均使用索引。PostgreSQL 18.6 的分析计划也报告了索引条件和单独的状态过滤条件。

在两个连接中核对了旧快照、同一事务修改主键后再次定位，以及等待行锁期间状态变化。删除等锁后复查到新状态，返回零行。在 ext4 和 tmpfs 上以新旧程序分别恢复。已提交的更新和删除保留，未提交的删除和主键修改撤销，约束错误的写入没有留下部分结果，原有 9,000 字节文本仍可读回。PostgreSQL 18.6 通过同一组可见性和回滚对照。 [用法](MANUAL.md#write-by-primary-key) · [性能报告](performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

24 个协议和命令行回归及 7 个原生测试通过。受测程序 SHA-256 为 `76da4e55a550225b27c9cbee7a89c2f7e9c04d323f1ad7303cf2373843c4242f`。

<a id="bound-mutation-key-20261128"></a>
## 2026-11-28 · 更新和删除按主键定位

和 PostgreSQL 18.6 对照 11 种语句的值、列类型、命令标签和事务状态，覆盖普通写入、SQL `EXECUTE`、带 `WITH` 的主语句、写入型子句以及更新分析。两套数据库返回相同的受测结果。 [范围回归](../tests/primary_key_range_mutation_protocol_e2e_test.py) · [复合主键回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

在 3,072 行的表中，带 `WITH` 的范围更新和删除各从索引读取四个候选。删除的完整条件选出两行。复合主键的预编译更新和删除各读取一个候选，核对了同一语句换参数、含单引号的文字、SQL `NULL` 和文字 `'NULL'`。之前已使用索引的普通更新、单主键预编译范围更新和写入型子句也参与对照。

用两个连接复核了旧快照、同事务改键和预编译更新等锁后重新读取。旧快照仍看不到另一个连接刚改出的主键，同事务下一条语句可找到自己的新主键。复合主键更新等锁后按最新行计算。原有的范围与复合主键回归还覆盖可串行化、回滚、约束错误和二进制结果。

ext4 和 tmpfs 各用新旧程序恢复一次。四组强制退出后保留已提交的范围更新、复合主键更新和原有的 9,000 字节文本，撤销未提交的删除、主键修改及触发约束错误的更新。 [用法](MANUAL.md#write-by-primary-key) · [性能报告](performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

24 个协议和命令行回归及 5 个原生测试通过。另用 PostgreSQL 18.6 对照了手册中实际引用 `WITH` 子句的示例，以及按非主键 `smallint` 列筛选的更新。受测程序 SHA-256 为 `ac66d8dabc8302958d3f6d220b0fe219e9fe51febe58a985ce30b466834e188b`。

<a id="explain-summary-20261128"></a>
## 2026-11-28 · 计划与执行耗时汇总

与 PostgreSQL 18.6 各完成 88 项对照，覆盖独立清单、普通表查询、连接与更新。核对了默认行为、显式开关、文本和 JSON、扩展协议、选项中的注释、重复选项和非法值。另复核了三种 `EXPLAIN EXECUTE` 汇总设置。写入分析会修改数据，普通计划保持只读。执行失败不会发布部分计划或耗时汇总。[计时回归](../tests/explain_timing_protocol_e2e_test.py) · [JSON 回归](../tests/explain_json_analyze_protocol_e2e_test.py)

普通计划默认省略耗时。显式启用汇总时重新计算本次计划耗时，后续关闭汇总仍可命中已有的计划文本缓存。启用分析时，关闭 `TIMING` 仍可看到实际行数和总耗时，关闭 `SUMMARY` 则省略计划和执行的总耗时。[缓存回归](../tests/explain_json_cache_protocol_e2e_test.py)

在 3,072 行的表中，主键范围包含四行，附加条件只允许更新两行。上一候选执行了相同的更新，索引读取为零。新版从主键索引取得四个候选，完整条件选出两行。可串行化事务的对照仍走原有的读取路径，修改结果和回滚状态均正确。已有的范围回归也核对了扩展协议、同事务改键、旧快照、工作内存不足时的回退、易变函数和约束错误。单独复核了更新分析中的序列推进次数，以及范围条件前的除零错误。[主键范围回归](../tests/primary_key_range_mutation_protocol_e2e_test.py)

在 ext4 和 tmpfs 各用新旧程序恢复一次，共四组强制退出测试。恢复后保留已提交的八行更新和原有的 9,000 字节文本，撤销事务内未提交的主键修改与触发约束错误的更新。18 个协议和命令行回归及 5 个原生测试通过。受测程序的 SHA-256 为 `2560c7d7d6b474320c9eccd39aa561b043d7f07637e8b808d77e582d0d7fbed6`。[用法](MANUAL.md#explain-summary) · [性能报告](performance-report-2026-10-30.md#explain-summary-cost-20261128)

<a id="explain-timing-20261128"></a>
## 2026-11-28 · 只在需要时采集执行耗时

新版和 PostgreSQL 18.6 各完成 51 次计划执行对照。覆盖独立清单、索引表查询、带 `WITH` 的查询和 `UPDATE RETURNING`，核对文本与 JSON、打开或关闭计时和缓存信息、两次扩展协议执行以及出错后的计时分析。另在两个并发连接中分别连续执行八次打开和关闭计时的分析。比对实际行数、结果列类型、协议消息顺序及写入和回滚效果。 [计时协议回归](../tests/explain_timing_protocol_e2e_test.py)

在同一条带 `LIMIT` 和 `OFFSET` 的查询中，对数据库实际读取时钟的位置做了观察。旧版在普通查询和关闭计时的分析中都读取时钟。新版在三个受测执行步骤中均没有读取时钟，打开计时后有实际读数。关闭 `BUFFERS` 的分析从读取两次全局缓存统计降为零次，打开时仍读取两次。原生测试核对了关闭、仅记录行数和完整计时三种模式及异常后的恢复。 [原生测试](../tests/explain_analyze_test.cpp)

在 ext4 和 tmpfs 上各用新旧程序恢复一次。四组强制退出后，原有的 9,000 字节文本和已提交的空字符串均可读回，未提交及执行中失败的写入都已撤销。普通计划保持数据只读。恢复后分别用打开和关闭计时的分析再次核对行数。 [用法](MANUAL.md#explain-timing) · [性能报告](performance-report-2026-10-30.md#explain-timing-cost-20261128)

16 个协议和命令行回归及 6 个原生测试通过，包括查询超时、并行执行、窗口查询和写入分析。受测正常程序的 SHA-256 为 `a03490aa088ed6bf855004510dadd0c832e547afaab6924262faa228d8c03125`。实际读钟的对照另用重新链接的探针程序，性能报告采用正常构建程序。

<a id="explain-values-20261128"></a>
## 2026-11-28 · 查看清单实际读取的行数

旧版对独立 `EXPLAIN VALUES` 返回 `XX000`。新版与 PostgreSQL 18.6 各执行 25 项对照，包括 15 项计划与执行对照、2 项扩展协议和 8 项 SQL 错误。核对了结果列的类型和协议消息顺序，以及 `OFFSET`、`FETCH`、`ORDER BY`、`UNION`、`INTERSECT ALL` 和 `EXCEPT ALL` 的受测计划。跳过一行再取一行时，两套数据库都读取两行、返回一行。文字输出也分别记录了这两个数。 [协议用例](../tests/values_protocol_e2e_test.py)

普通 `EXPLAIN` 保持序列值和表数据。实际执行时，跳过一行再取一行推进序列两次，`LIMIT 0` 保持序列值，排序后取一行仍会计算所有输入行。常量除零、列数不一致和未知函数分别返回 `22012`、`42601` 和 `42883`。即使 `LIMIT 0`，写入型 `WITH` 仍会写入。项目在这笔写入结束后再统计整句的缓存访问与耗时。

在 ext4 和 tmpfs 各用新版和旧版恢复一次，共四组强制退出测试。每组从旧版写入的数据开始，新版先提交空字符串，再执行一次成功但未提交的写入和一次执行中除零的写入。恢复后仍可读回旧有的 9,000 字节文本和已提交的空字符串，未提交的两笔写入已撤销。

14 个协议和命令行回归及 4 个原生测试通过。原生 `VALUES` 测试的 65 项检查包括数组类型别名、带空格的文字、空字符串、SQL `NULL` 与错误类型拦截。受测程序的 SHA-256 为 `37eed7802462b0ad2c86c4359b1c854bd2b2025deba25a48f3315ddadf9be9b8`。 [原生用例](../tests/values_query_clause_execution_test.cpp)

JSON 字段、节点布局以及循环计数的含义还有差异。本项目的 `actualLoops` 按请求下一行的次数计数，PostgreSQL 按节点的执行轮次计数。扩展协议使用二进制 JSON 时，本项目返回 `0A000`，PostgreSQL 返回计划。XML、YAML 和更多计划选项继续按功能总账记录。 [功能总账](postgresql-18-gap-audit.md) · [使用方法](MANUAL.md#explain-values) · [性能报告](performance-report-2026-10-30.md#explain-values-cost-20261128)

<a id="literal-values-limit-20261128"></a>
## 2026-11-28 · 限制字面值查询的返回行数

同一组 30 条对照中，旧版有 28 条匹配 PostgreSQL 18.6，当轮新版有 29 条。整数 `-0` 返回 `0`。另核对了整数边界、布尔、空值、空字符串、`LIMIT 0`、超出行数的 `OFFSET`、`FETCH` 和二进制结果。三个已有的列类型对照继续保留各自原有的 45 项差异。当轮的 `EXPLAIN ANALYZE VALUES` 返回 `XX000`，后续修复见上方。 [协议专项](../tests/values_protocol_e2e_test.py)

即使 `LIMIT` 不返回含常量除零的行，两套数据库仍报告 `22012`。跳过含 `nextval()` 的行仍推进序列，`LIMIT 0` 则保持序列值。负 `OFFSET` 与负 `LIMIT` 同时出现时，先返回 `OFFSET` 的错误。

在 ext4 和 tmpfs 各用新旧程序恢复一次，共四组强制退出测试。每组均读回旧版写入的 9,000 字节文字、空值和布尔值，以及新版提交的空字符串。触发除零后执行的恢复撤销了未提交的删除，带 `OFFSET` 的查询在重启后仍返回相同的行。 [性能报告](performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

<a id="values-text-literals-20261128"></a>
## 2026-11-28 · 直接写出的文字和同名类型

新版和 PostgreSQL 18.6 通过同一组协议用例。检查了单引号、转义、美元引号、多字节文字、首尾空格、空字符串、`NULL` 和写成字符串的 `'NULL'`。核对了显式排序规则、二进制结果的列描述和字节，以及含 `nextval()` 的表达式仍只推进一次序列。 [协议用例](../tests/values_protocol_e2e_test.py)

在搜索路径前方放置名为 `text` 的用户枚举后，全是未定类型文字的一列和显式采用 `pg_catalog.text` 的一列，仍使用内置类型编号 25。显式选中枚举的结果使用各数据库中该枚举的实际编号。错误枚举标签在 `::text`、`TEXT '…'` 和一列的共同类型转换中均返回 `22P02`。 [使用方法](MANUAL.md#standalone-values)

三个已有的 `VALUES` 对照各保留同样的 45 项差异，枚举数组的 103 项协议对照保留同样的 52 项差异。普通枚举比较、结果声明和空标签的相关协议用例均通过。 [枚举比较](../tests/enum_comparison_binding_protocol_e2e_test.py) · [枚举数组](../tests/enum_array_catalog_protocol_e2e_test.py)

用旧版写入表和枚举，新版从 `VALUES` 写入并提交一行，再于未提交的更新后触发枚举错误。在 ext4 和 tmpfs 上各用新旧程序恢复一次，共四组强制退出测试。每组都读回 9,000 字节文字、提交的空字符串、空值和 `9007199254740993`，未提交的更新均被撤销，枚举仍能返回正确的标签。 [性能报告](performance-report-2026-10-30.md#values-text-literals-cost-20261128)

<a id="values-placement-20261128"></a>
## 2026-11-28 · `VALUES` 中的函数和行锁

同一组 53 条对照包含行值、响应类型序列、错误代码、命令结果与事务状态。旧版匹配 PostgreSQL 18.6 的有 23 条，新版有 49 条，原先匹配的用例全部继续匹配。覆盖独立 `VALUES`、`FROM` 中的 `VALUES`、多行 `INSERT`、同名普通函数、独立子查询、四种行锁及残缺语法。新旧程序在已有的 1,428、1,239 和 1,549 项冻结对照中各有同样的 45 项差异，两个 `VALUES` 原生测试分别通过 860 和 64 项。 [协议回归](../tests/values_protocol_e2e_test.py)

另外通过了普通表行锁、窗口函数识别和集合查询的相关协议测试。CTE 窗口的 747 项既有对照在新旧程序上均留下相同的 29 项差异。 [普通表行锁](../tests/for_update_insert_gap_protocol_e2e_test.py) · [窗口函数识别](../tests/window_routine_identity_protocol_e2e_test.py) · [CTE 窗口](../tests/cte_window_owner_protocol_e2e_test.py)

从旧版写入的表和序列开始，新版提交一条插入，再在未提交的更新之后尝试写入含非法聚合或窗口函数的多行 `INSERT`。该语句报错后，事务进入失败状态。对 ext4 和 tmpfs 各做两次强制退出，由新旧程序各恢复一次。四次均读回 9,000 字节文字、空值和已提交的空字符串，未提交的更新与插入均未留下，序列的下一值仍为 1。

仍有四条对照差异。`VALUES` 子查询引用外层列的聚合还缺少相应执行支持，直接用聚合或窗口函数作为 `VALUES` 的排序表达式仍会产生不同错误。括号内集合分支的行锁错误代码已匹配，返回的消息末尾可能带本项目的 SQLSTATE 注记。 [性能报告](performance-report-2026-10-30.md#values-placement-cost-20261128)

<a id="standalone-values-20261128"></a>
## 2026-11-28 · 直接返回几行数据

新版和 PostgreSQL 18.6 通过同一组新增用例。核对了同一排序规则的两种写法、不同列分别使用不同规则、数组元素为空、整个数组为空、`name` 类型的共同转换及带注释的语句。有显式规则冲突时只收到错误和事务状态，序列值也保持原样。用例还核对了数组的二进制字节，以及带文字参数的文字和二进制结果。 [协议测试](../tests/values_protocol_e2e_test.py)

三份已有的冻结对照分别执行 1,428、1,239 和 1,549 项检查，旧版的差异项数是 75、45 和 75，新版均为 45。两份用例修复的是同一批 30 项，三份用例中旧版已匹配的检查仍全部匹配。另有 14 个协议测试通过。普通 `VALUES` 子句的两个原生测试分别通过 860 和 64 项检查，另有两个集合查询的原生测试通过。 [列声明](../tests/values_declaration_protocol_e2e_test.py) · [位串](../tests/values_bit_result_protocol_e2e_test.py) · [定长字符](../tests/values_character_result_protocol_e2e_test.py)

用旧版创建排序规则和表，新版打开后写入已提交数据，再在未提交的更新之后执行一条有规则冲突的 `VALUES`。客户端收到 `42P21`，同一事务的下一条查询收到 `25P02`。随后强制退出，在 ext4 与 tmpfs 上各用新旧程序分别恢复。四组均读回已提交数据和规则，记录包括空值、空字符串、9,000 字节文字及 `9007199254740993`，未提交的更新均已撤销。

该轮构建中，聚合、窗口函数和行锁的错误代码仍有差异，后续已处理其中的直接误用。 [后续协议复核](#values-placement-20261128) · [性能报告](performance-report-2026-10-30.md#standalone-values-cost-20261128)

<a id="text-sort-comparison-20261128"></a>
## 2026-11-28 · 按名称排序少做重复工作

同一客户端专项在新版和 PostgreSQL 18.6 上通过。对照了文字 `10`、`2` 的次序，空值在前或在后、定长 `CHAR` 的空格和并列行。另用 256 行数据，在 64 kB 与 16 MB 的 `work_mem` 下比较实际区域规则的排序结果、分页、并列行和普通查询。数据包含空值、空字符串、大小写、重音和组合字符。结果及列类型一致，执行计划分别确认了磁盘归并和内存排序。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

原生测试核对了普通文本和记录内部字段的系统区域标记。旧版在新增核对后有 11 个用例在磁盘回读时不匹配，新版 26 个用例全部通过。测试还覆盖了临时文件读写失败、取消和提前结束后的清理。另一个原生专项通过了 19 个排序和缓存用例。 [磁盘归并原生测试](../tests/set_sort_spill_operator_test.cpp) · [排序缓存测试](../tests/set_sort_key_cache_test.cpp)

在 ext4 与 tmpfs 上共做 4 组强制退出恢复。新版按默认规则读取合并结果并写入目标表，重复插入因主键冲突回滚。在下一笔删除提交前强制退出，新旧程序重启后均读到了已提交的三行，涵盖空值、空字符串、精确大整数和 9,000 字节文本。

14 个客户端专项通过 11 个，8 个原生专项通过。剩余三个客户端专项在旧版出现同样的差异，分别涉及窗口的次级记录比较、派生表或 `WITH` 的列描述，以及单列 `IN` 除零前先发列描述。最终程序 SHA-256 为 `3c72c86e776c8c8e33ad9d37f42b1bcf17b8c356cad86639616a1ddb8fbf2746`。 [窗口专项](../tests/window_integer_key_cache_protocol_e2e_test.py) · [派生表专项](../tests/derived_with_dispatch_protocol_e2e_test.py) · [单列比较专项](../tests/quantified_query_demand_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

<a id="set-collation-20261128"></a>
## 2026-11-28 · 合并文字时可以指定排序规则

用同一客户端专项与 PostgreSQL 18.6 对照，核对了 `"C"` 和 `pg_catalog."C"`、自定义 libc 规则、内层和外层排序、二进制文字描述、重复行和空值。对应列的显式规则不同，即使 `LIMIT 0` 也返回 `42P21`。两条隐式规则不同的 `UNION ALL` 可直接返回数据，按该列排序时返回 `42P22`。定长 `CHAR` 的差集忽略末尾空格。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

额外核对了本机 `en_US.utf8` 的排序和确定性去重。`e` 和 `é` 在去重后仍分别存在，排序与 PostgreSQL 一致。本项目的 `nocase` 扩展会将 `A` 与 `a` 视为重复，保留重复项时两者属于同一个排序并列组。

在 ext4 和 tmpfs 上共跑 4 组恢复测试。旧版创建表和文字排序规则，新版将合并结果插入目标表。冲突规则在写入前返回 `42P21`，事务可回滚。下一笔删除提交前强制退出，新旧程序重启后均读到已提交的记录，包括空值、空字符串和 9,000 字节文本。

16 个客户端专项通过 14 个，9 个原生专项全部通过。两个客户端专项在旧版复现相同差异，分别涉及派生表或 `WITH` 的列描述，以及单列 `IN` 除零前先发列描述。独立执行带两个冲突规则的 `VALUES` 时仍会返回数据，PostgreSQL 返回 `42P21`。最终程序 SHA-256 为 `0d4b886aa7ccc38b1f856142b9672353ec79c09c6790370e5dc37714cbe47e4b`。 [派生表专项](../tests/derived_with_dispatch_protocol_e2e_test.py) · [单列比较专项](../tests/quantified_query_demand_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#set-collation-cost-20261128)

<a id="derived-set-query-20261128"></a>
## 2026-11-28 · 在合并结果里继续查询

同一客户端专项对照 PostgreSQL 18.6，检查了 `FROM` 与 `JOIN` 里的 `UNION`、`UNION ALL`、`INTERSECT ALL` 和 `EXCEPT ALL`。核对了 SQL 空值、重复行计数、精确大整数、列别名、二进制结果、组内排序和合并后的条数限制。合并两边列数不同或 `FETCH … WITH TIES` 缺少排序时返回 `42601`。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

用序列检查外层 `LIMIT 1` 不会提前执行未读到的右侧查询。`EXPLAIN ANALYZE` 显示合并步骤。读完整个五行结果时，该步骤实际输出五行。加上 `LIMIT 1` 后实际输出一行。两个用例的外层子查询读取器均报告保留零行。 [性能报告](performance-report-2026-10-30.md#derived-set-query-cost-20261128)

在 ext4 和 tmpfs 上各用新版及旧版重启，共 4 组。用旧版创建数据，新版从合并结果插入两行，核对了 9,000 字节文本、空字符串、空值和大整数。重复插入因主键冲突报 `23505`，回滚后数据完整。在下一笔删除提交前强制退出，两代程序重启后都读到已提交的两行。

15 个客户端专项通过 13 个，8 个原生专项最终通过。已有原生专项改用当前的集合执行入口，保留原断言。两个客户端专项在旧版复现相同失败。其中派生表与 `WITH` 的专项有 96 个未匹配的用例，包含列来源与列描述差异。另一个是单列 `IN` 除零前先发列描述。最终受测程序 SHA-256 为 `06e93a6027e6f38608ea28861291494004f1a66627935c92db2589d202dd8709`。 [派生表专项](../tests/derived_with_dispatch_protocol_e2e_test.py) · [单列比较专项](../tests/quantified_query_demand_protocol_e2e_test.py) · [原生专项](../tests/prepared_set_clause_execution_test.cpp)

该版对带 `GROUP BY` 的同类查询、引用外层列的 `LATERAL` 合并以及合并去重使用显式排序规则仍有差距。后续版本已处理受测的显式排序规则。 [后续修复](#set-collation-20261128)

<a id="parenthesized-subquery-20261128"></a>
## 2026-11-28 · 先从各组取值，再合并结果

本项目和 PostgreSQL 18.6 通过同一客户端专项。核对了 `UNION` 去重、`UNION ALL` 保留重复、组内和合并后的排序及行数限制。`OFFSET` 跳过全部结果时返回带类型的空值。单值和单行比较遇到第二行会报 `21000`。`FETCH … WITH TIES` 缺少排序会报 `42601`。覆盖引用外层行的查询、整数和布尔二进制结果，以及带括号的算术表达式、`IN` 列表和普通字符串。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

15 个客户端专项通过 14 个，5 个原生专项全部通过。两代程序的剩余失败相同，扩展协议执行 `SELECT 1 IN (SELECT 1/0)` 时先发了布尔列描述，再报 `22012`。这版执行 `FROM ((TABLE probe) UNION ALL (VALUES (8,9))) AS q` 会报 `42P01`，后续版本已经修复。 [单列比较专项](../tests/quantified_query_demand_protocol_e2e_test.py) · [后续修复](#derived-set-query-20261128)

在 ext4 与 tmpfs 上分别用新旧程序重启，共 4 组。数据先由旧版写入，再由新版用括号内的 `UNION ALL` 作为 `UPDATE` 和 `DELETE` 的条件。多行错误可以回滚。强制退出后保留已提交的更新，恢复未提交的删除。新版 SHA-256 为 `08ebad8eb247ab028e87ce50829542bac2f72b0ecc6b8257537ccf6047a116b9`。 [性能报告](performance-report-2026-10-30.md#parenthesized-subquery-cost-20261128)

<a id="direct-row-subquery-20261128"></a>
## 2026-11-28 · 与子查询返回的一行比较

在 PostgreSQL 18.6 和新版上使用同一客户端脚本，核对了六种比较运算符及 `!=` 的写法、列数错误、精确大整数、SQL 空值、二进制布尔值和相关子查询。子查询返回零行时结果为空值，返回一行时可以按列比较，返回第二行时会报 `21000`。首个字段不等时，后续字段的空值不改变大小比较结果。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

用序列验证了实际求值顺序。独立子查询在比较到第一个右侧字段时读取，此前左侧字段已经求值。相关子查询在零行时直接返回空值。额外对照还检查了相关子查询返回第二行时的序列值，以及第三行未被读取。原生测试验证独立子查询仅打开一次，多个外层值可以复用同一结果。 [原生测试](../tests/quantified_query_execution_test.cpp)

在 ext4 与 tmpfs 上用旧版生成数据，再由新版用多列单行比较更新记录。右侧返回多行时，更新以 `21000` 失败，事务可以回滚。提交后再执行删除，在提交前强制退出，新版和旧版各自重启均恢复了未提交的删除并保留已提交值。共 4 组。

11 个客户端专项通过 10 个，5 个原生专项全部通过。未通过的客户端专项在旧版也复现了同一处单列 `IN` 除零前多发列描述的问题。最终受测程序 SHA-256 为 `4af3cc5accf7cc4c9955fdbaa7ca0b4780fc4a28904d00fe873b77a73b225d79`。

该版执行 `(1,2) = ((SELECT 1,2) UNION ALL SELECT 1,2)` 时返回 `42809`。后续版本已改为和 PostgreSQL 一样报 `21000`。 [后续修复](#parenthesized-subquery-20261128) · [该版性能报告](performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

<a id="prepared-integer-comparison-20261128"></a>
## 2026-11-28 · 整数比较减少重复转换

旧版、新版与 PostgreSQL 18.6 均通过相同的 8 条额外查询，覆盖有符号 64 位整数边界、不同整数类型、超过浮点精确范围的相邻整数、SQL 空值和带小数的高精度比较。原生测试还核对了六种比较操作、整数文本 `+01` 和空值。 [原生测试](../tests/quantified_query_execution_test.cpp) · [客户端专项](../tests/table_query_protocol_e2e_test.py)

13 个客户端专项中有 11 个通过，4 个原生专项通过。两处客户端失败也在旧版复现。一处是单列 `IN` 除零时先发列描述，另一处是反向条件 `'1'=i` 的执行计划走表扫描，返回的行正确。 [单列 IN 测试](../tests/quantified_query_demand_protocol_e2e_test.py) · [反向比较测试](../tests/integer_reverse_comparison_protocol_e2e_test.py)

在 ext4 与 tmpfs 上共做 4 组强制退出恢复。新版通过多列条件更新数据，提交后再在相同条件下删除并在提交前退出。新版与更早的读取程序重启后都读到已提交的值，并恢复了未提交的删除。受测新版 SHA-256 为 `b0ca3d22009fc3624d5e47de24e8b552dc5310f29b5dfc4c414128ea768e5881`。 [查询和写入性能](performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

<a id="row-subquery-20261128"></a>
## 2026-11-28 · 多列 IN 和逐行比较

同一客户端专项在本项目和 PostgreSQL 18.6 上核对了 `TABLE`、`SELECT`、`VALUES` 和 `WITH` 子查询。用例覆盖有匹配、无匹配、空查询、左侧空值、右侧空值、列数错误、无效类型输入和二进制布尔结果。还核对了相邻大整数、枚举顺序、空字符串以及引用外层列的子查询。旧版在受测的多列投影中把匹配判为假，也把部分应返回空值的结果判为真或假。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

原生测试统计读取次数。首次匹配只读第一行，重复测试同一个值时复用该行。第三行的探测继续读到第三行，之后用已读的行区分空值和不匹配。 [读取次数测试](../tests/quantified_query_execution_test.cpp)

在 ext4 和 tmpfs 上均用旧版写入表，再用新版通过多列 `IN` 更新记录。在同一条件的下一笔删除事务提交前强制退出，分别用新版和旧版重启。四组都读到已提交更新并恢复被删除的行。验证包含精确大整数、SQL 空值和 9,000 字节文本。

11 个客户端专项中通过 10 个。单列 `SELECT 1 IN (SELECT 1/0)` 先发列描述再报错的差异与旧版一致。5 个原生专项最终通过，首轮行构造器专项仍检查旧的解析节点，更新断言后原测试覆盖的 52 项检查全部通过。受测程序 SHA-256 为 `dbeb462681c57dcf5484371e499b537c23d984446d23fd254ea13d2f78e5c912`。 [行构造器测试](../tests/row_constructor_test.cpp)

PostgreSQL 可以按计划采用哈希子查询。在出现易变函数或运行时错误时，按需扫描和哈希读取可能产生不同的求值顺序，这类情况尚待对照。该版将多列与单行子查询直接作 `(a,b) = (TABLE …)` 时返回 `42601`。PostgreSQL 在受测的零行、一行与两行场景分别返回空值、真与 `21000`。`TABLE … FOR UPDATE` 也有兼容差距。 [后续单行比较修复](#direct-row-subquery-20261128) · [该版性能报告](performance-report-2026-10-30.md#row-subquery-cost-20261128)

<a id="table-query-expressions-20261128"></a>
## 2026-11-28 · TABLE 子查询和物化视图读取

用同一个客户端脚本与 PostgreSQL 18.6 比较有记录和空表、额外括号、偏移、`LIMIT 0`、包含空值的单列比较、单行值和数组。二进制协议核对了普通查询、派生表和 `VALUES` 的列类型与实际数值。`TABLE` 可读取已填充的物化视图，按列排序并限制行数。物化视图结果报告本实例的视图编号和列序号，未填充时返回 `55000`。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

旧版对非空表的 `EXISTS (TABLE …)` 返回假，单列 `IN` 和取单个值会报列不存在，`ARRAY` 会报语法错误，直接查物化视图会报 `XX000`。中间版本在多一层括号时仍可能返回假，二进制客户端也可能先收到文本类型的列描述，之后收到整数值。最终受测程序通过对应测试。

在 ext4 与 tmpfs 上，用新版读取旧版保存的物化视图，刷新后正常关闭或在下一次刷新提交前强制退出。新旧程序各自重启，均读到已提交的数据，包含 9,000 字节的文本、空字符串、SQL 空值和大整数。共 8 组。12 个客户端专项中有 11 个通过，另有 5 个原生专项通过。受测程序 SHA-256 为 `683894bb70da9f08fd1534303794a6781fe9e55d20460f349c5cb966c829bfd2`。

未通过的客户端专项在该轮旧版和新版上出现同一处差异。`SELECT 1 IN (SELECT 1/0)` 的扩展协议先发了布尔列描述，之后才报 `22012`。额外对照也发现三处差异。该版本把 `(1,2) IN (TABLE pairs)` 的匹配判为假。`TABLE … FOR UPDATE` 报语法错误。用 `EXISTS` 读取未填充的物化视图时，可能在 `55000` 前多发一个列描述。 [后续多列修复](#row-subquery-20261128) · [既有 IN 测试](../tests/quantified_query_demand_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#table-query-expressions-cost-20261128)

<a id="table-query-root-20261128"></a>
## 2026-11-28 · TABLE 查询和继承表

新版与 PostgreSQL 18.6 通过同一组客户端断言，覆盖模式限定、继承与 `ONLY`、排序与行数限制、集合运算、`WITH`、`FROM` 子查询、建普通视图以及 `INSERT` 来源。参数化查询核对 `LIMIT` 推断的 `bigint` 参数、本实例的真实关系编号、列序号与 `varchar(8)` 长度，并比较二进制的整数、空字符串和空值。`EXPLAIN TABLE` 核对目标表和命令结果，两种数据库用各自的计划名称。 [客户端专项](../tests/table_query_protocol_e2e_test.py)

既有的 52 项模式与继承测试中，旧版 `aa8e098d` 创建 `SELECT id FROM ONLY inh_a.parent` 的物化视图时保存了 3 行。PostgreSQL 的预期是 1 行。新版保留定义中的 `ONLY`，52 项全部通过。还验证了重新刷新后仍只含父表数据。 [继承测试](../tests/qualified_inheritance_protocol_e2e_test.py)

在 ext4 与 tmpfs 上，新版读取旧版写入的 9,000 字节字段与精确整数，新建 `AS TABLE` 普通视图后提交一笔修改。在下一笔事务提交前强制退出，两版重启都恢复到已提交值，也能读取新建的普通视图。共 4 组。10 个客户端专项与 4 个原生专项通过。受测程序 SHA-256 为 `d30cda84c1450ca3c3c9f2e463fd3026bdc5d68fea3a526c42519cdf32fa45f6`。

该版本用 `TABLE` 直接读取物化视图时会报 `XX000`，用 `EXISTS (TABLE …)` 检查非空表时会返回假。`IN`、标量子查询、`ARRAY` 和 `TABLE … FOR UPDATE` 当时也有差距。 [后续表达式修复](#table-query-expressions-20261128) · [该版性能报告](performance-report-2026-10-30.md#table-query-root-cost-20261128)

<a id="ddl-backup-parallel-20261128"></a>
## 2026-11-28 · 并行同步内部事务备份

原生测试分别令备份复制阶段的顶层文件和清单生成阶段的子目录文件返回 `EIO`。两次失败都清除了暂存目录，未发布可恢复目录。使用同一个事务重试后，回滚恢复了保存的文件内容和权限。外部备份的已有测试继续验证写入失败时保留旧备份。故障测试在 ext4 和 tmpfs 上都通过。 [故障注入测试](../tests/physical_backup_replacement_test.cpp)

8 个客户端专项与 11 个原生专项通过，覆盖保存点、损坏清单、并发备份、提交失败和归档恢复。在 ext4 与 tmpfs 上，用新版刷新物化视图并在事务提交前强制退出，两版重启均恢复旧数据、填充状态及 9,000 字节字段，合计 4 组。受测程序 SHA-256 为 `aaca19f0d5f2d7a6c4618a1913d016ea023fd3d6e34d02012ad62bf0a6361ef5`。 [崩溃恢复专项](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

<a id="matview-table-query-20261128"></a>
## 2026-11-28 · 从整张表创建和刷新物化视图

新版和 PostgreSQL 18.6 通过同一组客户端断言。覆盖带引号的表名和列名、创建时的来源模式、继承子表与 `ONLY`、与 `VALUES` 合并、排序限制、`varchar(8)` 的目录长度、空字符串和 SQL 空值。`WITH NO DATA` 时查询返回 `55000`。保存点回滚和重新填充都能恢复可查询状态及原有数据。缺失关系、未知排序列以及直接在 `TABLE` 后加别名或筛选条件均核对了 SQLSTATE。旧版 `b0228dae` 拒绝受测的 `AS TABLE`。中间版本把未加引号的 `ORDER` 当作关系名并返回 `42P01`，最终版本返回与 PostgreSQL 一致的 `42601`。目前带 `FOR UPDATE` 的定义在本项目返回 `0A000`。 [客户端专项](../tests/matview_refresh_protocol_e2e_test.py)

在 ext4 和 tmpfs 上，旧版先写入带 9,000 字节文本的数据和检查点。新版创建 `AS TABLE` 视图并刷新，随后在未提交的事务里更新来源、再次刷新并执行 `WITH NO DATA`。确认目录状态变为未填充后强制结束进程。用旧版和新版分别重启，四组均恢复已提交的值和填充状态，事务内新建的视图消失。两版重启后都能继续刷新新版保存的定义。

14 个客户端专项和 7 个原生专项通过，覆盖索引读取、物化视图写入限制、保存点和崩溃恢复。受测程序 SHA-256 为 `d610c9c1b0582d416ba6f6a229f457eb823230faafb50a7c6da20ee5bc4eedfd`。 [性能报告](performance-report-2026-10-30.md#matview-table-query-cost-20261128)

<a id="matview-ddl-preflight-20261128"></a>
## 2026-11-28 · 跳过已有的物化视图

新版与 PostgreSQL 18.6 通过同一组客户端断言。覆盖名称大小写、显式模式、已有的普通表、索引、普通视图和序列。同名关系存在时，普通查询和扩展查询均返回相同的 `42P07` 提示及 `CREATE MATERIALIZED VIEW` 命令结果。跳过创建时，含除零的查询不会执行，已有视图保持数据和填充状态。缺失的来源表、缺失的列和无效语法仍返回对应错误。旧版 `ba41a35a` 对 `IF NOT EXISTS` 返回 `42601`。 [客户端专项](../tests/matview_refresh_protocol_e2e_test.py)

在显式事务中，已有对象可以跳过，保存点之后新建的物化视图可以回滚。ext4 和 tmpfs 上，新版创建并提交带 9,000 字节文本的视图，重复建视图时保留计算值。随后在另一张视图尚未提交且已有一次未提交刷新时强制退出。新旧程序均读取到已提交的值，待提交视图消失。新版重启后还能再次执行普通刷新。

13 个客户端专项与 7 个原生专项通过。受测程序 SHA-256 为 `bacaea85846cf44caa4effd86ccd5eea5a6a15b4f2f96d988dde7c27cd516acb`。 [性能报告](performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

<a id="matview-write-metadata-20261128"></a>
## 2026-11-28 · 连续写入物化视图时保留原始数据

旧版、新版和 PostgreSQL 18.6 通过同一组客户端断言。加入 9,000 字节文本、最小 `bigint`、超过 2⁵³ 的整数、空字符串和 SQL 空值，核对创建和刷新后的所有字段及列类型。重复键和保存点的原有断言继续覆盖同一事务内先前成功的语句。 [客户端专项](../tests/matview_refresh_protocol_e2e_test.py)

ext4 和 tmpfs 由前一版写入带长文本的来源表、物化视图和检查点。新版刷新两张视图，在另一张视图尚未提交且已有一次未提交刷新时强制退出。新旧程序都能读取已提交的长文本、空值和计算列，未提交的视图在重启后消失。新版重启后还能再次刷新计算列视图。

13 个客户端专项和 8 个原生专项通过，覆盖普通插入发生索引错误时的布隆索引清理、事务可见性和存储恢复。受测程序 SHA-256 为 `97c87c9a103ffb43a8d0a99e91a6ceebf0d32a5a99d61b0a756bf07d0e74d3d1`。 [性能报告](performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

<a id="matview-populate-20261128"></a>
## 2026-11-28 · 物化视图的批量写入与回滚

本项目与 PostgreSQL 18.6 通过同一组客户端断言。一次事务内先建好物化视图，再从含除零的来源创建另一张物化视图。失败后撤销到用户保存点，核对失败的视图没有目录记录。随后成功刷新第一张视图，再次撤销并提交，结果仍为此前保存的值。对不存在的视图执行 `DROP VIEW IF EXISTS` 后再插入一行并创建保存点，测试确认随后的失败仍允许恢复保存点并提交这一行。旧版 `159607b1` 在这一场景下报找不到保存点，最终撤销了先前的插入。 [客户端专项](../tests/matview_refresh_protocol_e2e_test.py)

原生测试为物化视图建立唯一索引，加载先能写入的记录，再让后续记录触发 `23505`。直接刷新及较早的建视图已经改动同一事务的情形都验证了旧数据和真实索引条目。后一情形还验证了先前成功的视图可继续提交。 [原生专项](../tests/matview_test.cpp)

ext4 和 tmpfs 在旧版创建的表及检查点上运行。新版提交一次刷新，再开始事务、创建另一张物化视图并刷新已提交的视图，返回后在提交前强制退出。分别用旧版和新版重启，确认已提交的视图和来源值保留，待提交视图消失，新版随后还能再次刷新。12 个客户端专项和 9 个原生专项通过。受测程序 SHA-256 为 `c5a78fd5101226b07c4052896ffd70868105d7924ecbd9773ed846099f4d846d`。 [性能报告](performance-report-2026-10-30.md#matview-populate-cost-20261128)

<a id="matview-projection-20261128"></a>
## 2026-11-28 · 保存和刷新带计算列的物化视图

与 PostgreSQL 18.6 运行同一组客户端断言。创建时核对显式列名、查询别名、`bigint` 运算、`varchar(8)` 的目录长度信息、空字符串和 SQL 空值，并用同名表验证更改搜索路径后仍从创建时的模式刷新。旧版 `45b5e657` 拒绝包含限定列和计算表达式的定义。普通查询响应里的视图列来源编号和长度信息仍有差距。 [客户端专项](../tests/matview_refresh_protocol_e2e_test.py)

重复列名返回 `42701`，提供过多列名返回 `42601`。含除零表达式的 `WITH NO DATA` 可以建列，刷新才返回 `22012`。对已有数据的视图，除零后仍可读到上次的结果。显式事务中成功刷新后再回滚，也会恢复上次的值。

在 ext4 和 tmpfs 上用旧版创建来源表、旧定义和检查点。新版刷新旧定义，并创建和刷新带计算列的视图。未提交的刷新后强制退出，新旧程序均读回最近一次提交的结果，新版重启后还能重新刷新计算列。8 个客户端专项和 5 个原生专项通过。前一轮失败的 `matview_test` 已改为检查可写视图插入的底表记录以及调用方会话恢复。修订后的测试在上轮和本轮的程序上都通过。受测程序 SHA-256 为 `65f88d0940091d61b882d0d860effb20c338bb95ddd8bd45b94e6aa676a22941`。 [性能报告](performance-report-2026-10-30.md#matview-projection-cost-20261128)

<a id="merge-view-source-20261128"></a>
## 2026-11-28 · 合并读取普通视图和物化视图

本项目和 PostgreSQL 18.6 通过同一组客户端断言。测试覆盖直接读取、嵌套视图、在来源查询中筛选视图、计算列、别名、列重命名、带引号的名称及指定模式。视图读取目标表时，所有来源值均来自语句开始时的数据。物化视图使用保存的数据，刷新后才读取底表新值。尚未填充的物化视图返回 `55000`。旧版 `6735b51b` 的直接视图来源以及在 `SELECT` 中读取普通视图均返回 `0A000`。 [客户端专项](../tests/merge_protocol_e2e_test.py)

命名语句用二进制整数参数执行。语句和结果的列描述核对实际视图的编号、列位置、类型、字符长度和二进制格式。数据帧核对空字符串与长整数，普通请求还核对了 SQL 空值。

在 ext4 和 tmpfs 上用旧版建表、二级索引和来源视图。新版提交普通视图合并，随后在另一条包含插入、更新和删除的命令尚未提交时强制退出。新旧程序均恢复提交结果、撤销未提交数据，并读回视图和实际索引内容。19 个客户端专项和 4 个原生专项通过。`matview_test` 在新旧版均于同一条普通视图插入断言失败。后续复核修正了测试预期并重跑通过。受测程序 SHA-256 为 `492f6798c02a70e39f3734f08d30d039b5083eae1dfdffc921be53c14086a4d6`。 [性能报告](performance-report-2026-10-30.md#merge-view-source-cost-20261128)

<a id="merge-returning-star-20261128"></a>
## 2026-11-28 · 合并返回来源的所有列

新版与 PostgreSQL 18.6 的共同用例覆盖插入、更新、删除、行缺失时的 SQL 空值、带引号的别名、生成列、重复列名和空字符串。`RETURNING *` 先返回来源列，再返回目标列。用不存在的别名返回 `42P01`，把来源别名用作显式的 `OLD` 名称返回 `42712`。以前的 `a3d02245` 对 `s.*` 返回 `0A000`，无别名的 `*` 只返回目标列。两个不同别名引用同一源表时，本地内连接测试单独核对了两个来源行的值和顺序。 [客户端专项](../tests/merge_protocol_e2e_test.py)

普通查询逐个核对列名、类型、`varchar(7)` 的长度信息及真实表列位置。命名语句用二进制参数执行，核对语句和结果描述、超过 2⁵³ 的二进制 `bigint`、空字符串和无返回行时的命令计数。

在 ext4 和 tmpfs 上用旧版建表和索引，新版提交带 `s.*` 的更新，并在有 `RETURNING *` 的混合合并完成返回但尚未提交时强制退出。旧版和新版均读回提交值，撤销后续三种未提交操作，并验证索引及重启后的写入。13 个客户端专项和 5 个原生专项通过。受测程序 SHA-256 为 `22054a72edeafc6b2539015d8a41a72b61f055c355f445c3d213f388d7594d7f`。 [性能报告](performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

<a id="merge-heap-filter-20261128"></a>
## 2026-11-28 · 合并时只展开可能匹配的行

无索引表的协议用例核对了两个相邻且大于 2⁵³ 的整数、最小 `bigint`、重复目标、9,000 字节长文本、SQL 空值、空字符串和文本 `NULL`。新版、旧版 `4664b706` 和 PostgreSQL 18.6 的共同断言一致。覆盖额外 `ON` 条件、同一行重复匹配、约束失败撤销、空来源、插入和 `BY SOURCE` 删除。本地还单独验证了等值之后的条件在遇到 SQL 空值时仍按原顺序执行。 [客户端专项](../tests/merge_protocol_e2e_test.py)

在 ext4 和 tmpfs 上用旧版建立无匹配列索引的表及另一个值列索引。新版提交对两条同键记录的独立更新，随后在另一条包含删除、更新和插入的合并尚未提交时强制退出。旧版和新版各自恢复已提交的记录，撤销未提交操作，并核对其他记录的长文本、实际索引读取和重启后的更新。14 个客户端专项和 6 个原生专项通过。受测程序 SHA-256 为 `a90f874f8c6de794a1422d0f2791f201d53e79b1dd1e216fa0b9453031f3c54c`。 [访问次数与性能报告](performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

<a id="merge-secondary-keys-20261128"></a>
## 2026-11-28 · 普通整数索引参与合并

客户端专项用一张无主键表核对普通索引的访问次数、目标行数、命令计数、列类型和所有返回值。稀疏查找包括跨索引叶页的 161 条同键记录、9,000 字节文本、`bigint` 的上下界、SQL 空值、空字符串、文本 `NULL` 和找不到的键。重复来源指向同一目标时返回 `21000`，后一条记录违反约束时撤销整句写入。 [客户端专项](../tests/merge_protocol_e2e_test.py)

测试还覆盖两连接之间的实际行锁等待、较早的 `REPEATABLE READ` 快照、事务内已有写入、部分索引、匹配分散到很多页的单个键及大量来源键。等待期间目标被另一事务更新时，合并读取已提交的新值。新版和 PostgreSQL 18.6 通过共同的结果断言。旧版 `96b68db8` 结果一致，索引探查计数为零。新版的稀疏组按预期使用索引，需完整扫描的用例没有增加索引探查计数。 [性能报告](performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

在 ext4 和 tmpfs 上用旧版建表及两个普通索引，经强制重启用新版执行合并。提交通过编号索引找到的两条同键记录的独立更新，再在一条包含删除、更新及插入的合并尚未提交时强制退出。分别用新旧程序恢复，核对已提交值、被撤销的值、两个索引的实际读取和重启后的再次写入。14 个客户端专项和 7 个原生专项通过。受测程序 SHA-256 为 `92d59ac5b82028c50800502518644c2447492bc055c9bfd4440454121a3d25c7`。

<a id="merge-unkeyed-target-20261128"></a>
## 2026-11-28 · 无主键表的重复行和并发合并

本项目和 PostgreSQL 18.6 通过同一组客户端用例。两条内容相同的记录分别取到序列号 101 和 102。旧版 `3d964c58` 对这类更新返回 `0A000`。同一条记录被两个来源候选修改时，仍返回 `21000`。检查约束在后一行失败时，整条命令恢复原值。还核对了从子查询给多列赋值、使用默认值和删除重复记录，并区分 SQL 空值与空字符串。 [客户端专项](../tests/merge_protocol_e2e_test.py)

双连接用例确认等待方被目标行锁阻塞后才提交持锁方。持锁方把一条目标记录改得与另一条完全相同。等待方基于最初的来源重新检查，两条记录分别执行 `DELETE` 和 `UPDATE`，并返回各自原先配对的来源值。逐项核对了消息顺序、列名、类型、修改前后的值、`MERGE 2` 和最终存储结果。

在 ext4 和 tmpfs 上用旧版建好无主键表、序列及二级索引。新版提交两条重复记录的独立更新后，在另一条合并命令已删除、更新及插入记录但尚未提交时强制退出。旧版和新版分别恢复已提交的两条记录，撤销三类未提交操作。实际执行计划确认二级索引查得到提交值和重启后新写入的值，查不到已撤销的值。11 个客户端专项和 6 个原生专项通过。受测程序的 SHA-256 为 `8d4d28d6d3090f96e581eaab3c082d402c0580e69faf04cfcf1f3efd138f52bd`。 [性能报告](performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

<a id="merge-lock-recheck-20261128"></a>
## 2026-11-28 · 并发更新后的合并动作

双连接用例在持锁连接提交或回滚前，先确认另一连接正在等待。PostgreSQL 18.6 用 `pg_blocking_pids` 检查阻塞者。本项目从 `pg_locks` 核对目标行的排他锁和唯一等待连接。共同用例覆盖按新值重选 `WHEN`、更新和删除之间切换、匹配消失后执行两个未匹配分支、目标被删除后插入、跳过、持锁者回滚，以及 `REPEATABLE READ` 返回 `40001`。也核对了命令原来看到的来源行在重检时仍被使用。前一版 `75f2fee4` 对等待期间目标行已提交更新的简单用例返回 `40001`。 [客户端专项](../tests/merge_protocol_e2e_test.py)

命名语句用二进制参数传入增量，在等待结束后回传最新目标行的旧值及更新结果。核对命令标签、列编号和事务状态。撤回到保存点后，对方已经提交的行值仍可读。对于普通表按整数主键查找候选行的操作，测试同时验证了候选行只读一次索引，随后沿物理行版本取得锁。

在 ext4 和 tmpfs 上由前一版建表、建立主键和二级索引。用新版提交发生动作转换的写入，随后在另一条已重检并修改目标行的命令尚未提交时强制退出。前一版和新版分别读回提交的结果、撤销未提交值并继续使用二级索引。11 个客户端专项和 6 个原生专项通过，其中原生接口的重复候选测试确认 `21000` 沿用既有返回方式。CMake 程序 SHA-256 为 `c379d38d83d89a03adc1b609c5f97d655990fe2c058d69bc074e59b506c4d67b`。 [性能报告](performance-report-2026-10-30.md#merge-lock-recheck-cost-20261128)

<a id="merge-assignment-query-20261128"></a>
## 2026-11-28 · 合并时使用子查询的结果

本项目和 PostgreSQL 18.6 的共同测试覆盖单列和多列赋值、`SELECT`、`VALUES`、只读 `WITH`、普通表及括号来源、未执行分支、SQL 空值、空字符串和普通文本 `NULL`。给同一张表的两行交换值时，子查询在两次读取中都使用命令开始时的数据。无外层引用的子查询只取一次序列号，引用外层行的查询按选中的行取号。参考测试中有一个组合用例使本地 PostgreSQL 进程异常退出，该结果保留。后续分别对照两个更新分支。 [客户端专项](../tests/merge_protocol_e2e_test.py)

无结果把目标列写为空，多行返回 `21000`。后一行失败后，从保存点恢复得到原来的所有数据。列数不符、访问缺失列、文本结果赋给整数、整数越界及未授权来源分别得到相应的 SQLSTATE。二进制测试把大于 2⁵³ 的 `bigint` 传进子查询并逐帧核对结果、列类型和归属。

前一版 `92d5d561` 拒绝多列子查询赋值。用前一版建表和索引后，在新版提交一批来自子查询的修改，再保留另一批未提交更新并强制退出。ext4 和 tmpfs 上的前后两版程序均恢复已提交行，撤销未提交行，并验证二级索引可继续写入和读取。8 个客户端专项和 6 个原生专项通过。CMake 程序 SHA-256 为 `dc9ef479131c36e6438222a4aaea00d7a571170ea7da386e1b6d4a9fbb96e1a8`。 [性能报告](performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

<a id="merge-row-assignment-20261128"></a>
## 2026-11-28 · 合并时一次给多列赋值

新版和 PostgreSQL 18.6 通过共同的客户端测试。覆盖括号及 `ROW(...)`、旧值交换、引用来源、混合单列和多列赋值、默认值、SQL 空值、空字符串、生成列，以及两种更新分支。给同一序列取号时同时核对了普通赋值和多列赋值的取值顺序。前一版 `92b1ff3d` 会拒绝两种多列写法。 [客户端专项](../tests/merge_protocol_e2e_test.py)

检查了列和值的数量不同、重复或未知列、错误的默认值写法、限制列权限、给生成列直接赋值，以及第二行唯一冲突时撤销第一行的更新。用命名语句传入大于 2⁵³ 的二进制 `bigint`，核对表编号、列号、类型和二进制返回值。该轮验证的版本会拒绝多列子查询赋值。

在 ext4 和 tmpfs 上，从前一版建好的表和索引启动新版。提交带有库存互换和插入的命令后，另开事务执行多列更新和删除，随后强制退出。前一版和新版均恢复了已提交的修改，未提交的行值和索引变化均被撤销。同一索引可以继续写入和读取。8 个客户端专项和 6 个原生专项通过。CMake 程序 SHA-256 为 `11879fb3d9943dfeb54a8872d251b5308b7fdd0425afe0bc37b8f22d024734c6`。 [性能报告](performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

<a id="merge-update-default-20261128"></a>
## 2026-11-28 · 合并时把已有列改回默认值

新版和 PostgreSQL 18.6 通过同一组客户端测试。覆盖匹配和来源缺行的两个分支、修改前后的返回值、无默认值时的 SQL 空值、空字符串、两种身份列、存储生成列、改用当前域默认值和数组域。序列测试核对了跳过未执行分支、两条值完全相同的记录各自取号，以及同一行的默认值和显式表达式的取号顺序。前一版 `bea51455` 对普通单列 `DEFAULT` 返回 `0A000`。 [客户端专项](../tests/merge_protocol_e2e_test.py)

检查了只授予部分列更新权限时的结果、重复赋值、未知列、把 `DEFAULT` 写进表达式，以及给生成列或固定自动编号列直接赋值时的错误。命名语句使用二进制整数参数，返回二进制整数和 SQL 空值，核对消息顺序、表编号、列号及类型。第二行发生序列耗尽或检查约束错误时，回滚到保存点后保留原有数据，并可继续写入。

在 ext4 和 tmpfs 上由前一版建表和索引，强制退出后用新版打开。新版通过一条命令提交了把旧行改回默认值和插入新行，随后带着未提交的更新和删除强制退出。前一版和新版各自重启后，核对了提交的行、空值和生成列，撤销的改动以及按主键和索引再次写入、读取的结果。8 个客户端专项和 6 个原生专项通过。CMake 程序 SHA-256 为 `1417173e77a9899e0e1f026e01bc33136a28385db5b30712670e0e56c842f059`。 [性能报告](performance-report-2026-10-30.md#merge-update-default-cost-20261128)

<a id="merge-insert-actions-20261128"></a>
## 2026-11-28 · 合并时为新行使用默认值

新版与 PostgreSQL 18.6 的同一组测试核对了省略列名、个别列 `DEFAULT`、`INSERT DEFAULT VALUES`、显式 SQL 空值和生成列。一个语句的两条插入分支分别用来源编号和数据库生成的编号。身份列覆盖跳过了被替换的 `nextval` 表达式，直接传入无效整数文本仍返回 `22P02`。前一版 `89301f9e` 拒绝省略列名和整行默认值，两种覆盖语法也无法解析。 [客户端专项](../tests/merge_protocol_e2e_test.py)

测试逐帧核对了在插入动作内绑定二进制整数，以及返回的表编号、列号、类型及二进制值。只获准读取目标表的角色在插入分支未执行时仍收到 `42501`。给该角色授予某一列的插入权限后，整行使用默认值或只指定这列均可成功。隐式列清单若包含未授权列仍返回 `42501`。同时检查多余值、重复列、未知列、无效语法、生成列写入限制、默认值违反 `CHECK` 和唯一冲突后的保存点回滚。

在 ext4 和 tmpfs 上，用前一版建立表和检查点。新版提交了带默认值、身份列覆盖和生成列的写入，随后带着未提交的插入和更新强制退出。两版重启均读到准确的已提交行，相关索引正确，撤销的键可以再次使用。8 个客户端专项和 7 个原生专项通过。CMake 程序 SHA-256 为 `2f3a1cd11db687c75f399e418c17179f66c0a594827ab4652b28ccc8fdcb893a`。 [身份列专项](../tests/identity_semantics_test.cpp) · [性能报告](performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

<a id="merge-primary-key-20261128"></a>
## 2026-11-28 · MERGE 按单列整数主键查找目标

相同命令在前一版 `66c569b1`、新版和 PostgreSQL 18.6 上返回相同的行、列类型、影响行数及错误。用例覆盖 `SELECT`、`VALUES` 和普通表来源，有符号 `bigint` 的两个端点、`smallint` 来源、索引查找未命中后插入、同时更新和删除、真假附加条件、9,000 字符的长文本、SQL 空值和文本 `NULL`。重复修改同一行和检查约束失败分别返回 `21000` 和 `23514`，后者会撤销先前的行修改。 [客户端专项](../tests/merge_protocol_e2e_test.py)

客户端还核对了目标索引的查找次数和读取行数。单行删除通过索引两次，各读一行。需要处理未匹配的目标行、来源键为空且等值之后还有条件、串行化隔离和事务内已改主键的用例走扫描。行级策略测试只允许角色读取和更新授权行。两个连接同时运行时，新旧版及 PostgreSQL 在同一可重复读事务内都看不到另一连接刚提交的新主键，下一笔事务则能找到并修改该行。

在 ext4 和 tmpfs 上，用前一版写入初始数据并建立检查点。新版在目标索引实际命中的情况下提交更新、插入和删除，随后带着未提交的写入强制退出。两个版本均找回准确的已提交行，主键和唯一索引可读，已撤销的键能重新写入。早期存储格式继续走原有扫描。8 个客户端专项和 5 个原生专项通过。CMake 程序 SHA-256 为 `208856e43e38f9eed60553626be90d629ff7c637f25011488a493725437c6dcd`。 [主键范围专项](../tests/primary_key_range_mutation_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

<a id="merge-auto-analyze-20261128"></a>
## 2026-11-28 · 合并后按配置更新统计

前一版 `1d604993` 在关闭自动分析时仍改写两个统计文件，并在开启时额外分析一次只更新一行的 `MERGE`。新版关闭自动分析后，含插入、更新和删除的合并让两份文件保持原字节，显式 `ANALYZE` 可以刷新到准确的三行。开启后，一次单行更新和随后插入的 49 行累计达到阈值，在提交时只分析一次。撤销 50 行插入并提交后，再更新一行仍保留原统计。 [开关回归](../tests/legacy_forced_analyze_protocol_e2e_test.py) · [阈值回归](../tests/analyzed_scalar_auto_protocol_e2e_test.py)

客户端核对准备完成但尚未提交时的可见行、统计版本、提交后样本及规划器估算。`ROLLBACK PREPARED` 后的下一条插入保持原统计。前一版准备并提交 50 个新行后，规划统计仍停在原先的一行。原生分区用例把阈值设为两行，移动一行后统计文件保持原样，随后删除一行才刷新，记录总数正确。 [分区回归](../tests/partition_test.cpp)

在 ext4 和 tmpfs 上，用前一版建立检查点并生成统计。新版在关闭自动分析时提交混合合并，再带着未提交的合并强制退出。新旧程序均恢复出正确的行和索引，统计文件字节保持不变。另用前一版留下准备事务，新版冷启动后提交会自动分析已提交的 51 行，回滚则保留原统计和原有的一行。

9 个客户端专项和 6 个原生专项通过。另有一个维护进度专项在前一版和新版都等不到 `VACUUM` 进度，相关行为仍待核查。CMake 程序 SHA-256 为 `baa3276725f5274f8780e6e033aa9ee968569bbf498040c1459341d10782ae4d`。 [性能与统计写入计数](performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

<a id="merge-select-20261128"></a>
## 2026-11-28 · 用 SELECT 的结果合并数据

同一组用例在新版和 PostgreSQL 18.6 上核对了按条件筛选、排序后取前两行、左连接补空值、只读 `WITH` 中对符合条件的记录求和、`UNION ALL`、零列一行和零行。以目标表自身的查询结果为来源时，新插入的记录不会进入本次匹配。返回的更新、插入和删除行都与对照一致。前一版 `f822e997` 对这类 SELECT 来源返回 `0A000`。 [客户端专项](../tests/merge_protocol_e2e_test.py)

用同一个已准备的语句先后绑定两组二进制参数，核对语句及游标的描述、基础列的表编号和列号、表达式列的类型及二进制结果。角色只获准读取一列时，改名后的该列仍可读取。另一列即使改成获准的名字，或仅用于筛选，也返回 `42501`。授予整表读取权限后，行级访问规则仍只允许合并指定行。

用例还检查了来源列名歧义、多余的别名、引用来源查询外的目标别名、重复改同一行、唯一约束失败和保存点回滚。写入型 `WITH` 即使没有在查询正文中引用也返回 `0A000`。该次构建的 `GROUP BY` 和 `WITH RECURSIVE` 来源返回 `0A000`，同一连接随后仍可查询原目标。临时开发版在递归来源上断开连接，最终版在打开查询前拒绝该语句。普通按列分组的支持已于 2026-12-11 复核。[复核结果](#merge-inherited-source-20261211)

在 ext4 和 tmpfs 上用前一版创建来源表、目标表和检查点。新版提交同时插入、更新和删除的合并，再开始另一笔事务并执行合并后强制结束。两个版本均恢复出正确的已提交行，主键查询和唯一值查询一致，原来未提交的键可以重新使用。8 个客户端专项和 5 个原生专项通过。CMake 程序 SHA-256 为 `f1f58dcea06d007ff70337b6f5a5111b17bccadb4c83754e8dbc2f7debd79fa3`。 [原生恢复专项](../tests/redo_crash_recovery_test.cpp) · [性能报告](performance-report-2026-10-30.md#merge-select-cost-20261128)

<a id="merge-integer-candidates-20261127"></a>
## 2026-11-27 · MERGE 按整数键查找候选记录

客户端测试在旧版、新版及 PostgreSQL 18.6 上核对了 `bigint` 的两个端点、相邻的大整数、`smallint` 与 `bigint` 的比较、重复的目标键以及两侧的空值。一条来源记录可以匹配多个目标，返回的来源值对应实际行。附加条件过滤掉同键但不符合条件的行，`BY SOURCE` 和 `BY TARGET` 仍依据完整条件识别未匹配记录。另测试了带 `OR` 的匹配、重复修改同一目标的 `21000`、唯一约束失败和保存点回滚。 [客户端专项](../tests/merge_protocol_e2e_test.py)

用两版本地程序核对带副作用的条件。等值在 `AND` 左侧时，保留同键和可能触发右侧求值的空值组合。把 `nextval` 放在等值之前时，仍对全部行对求值。两条命令之后分别从序列得到 6 和 7，旧版与新版一致。直接使 `merge_action()` 作为无别名返回列时，两版本地程序的列名均为 `merge_action()`，PostgreSQL 的列名为 `merge_action`。给返回列指定别名的对照返回相同列名。

在 ext4 和 tmpfs 上用旧版创建检查点，新版提交混合插入、更新和删除后带着未提交的变更强制结束。旧版和新版重启都读到准确的已提交记录，未提交的变化撤销，主键可以再次写入。6 个客户端专项和 6 个原生专项通过。CMake 程序 SHA-256 为 `005b62f60c0812a6c38a08e8ba5909025a844047de052ec5aab1f537117eb618`。 [性能报告](performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

<a id="merge-values-20261127"></a>
## 2026-11-27 · MERGE 直接使用 VALUES 来源

同一客户端用例在本项目和 PostgreSQL 18.6 上核对了有别名和无别名的来源、只在大小写上不同的引号列名、混合整型的公共类型、空字符串、SQL 空值和文本 `NULL`。一次语句同时检查更新、插入和删除，返回的来源列对应实际匹配行。`BY SOURCE` 删除的来源列按原类型返回空值。连续两个 `nextval` 来源各求值一次，重复返回同一列时复用原值。另执行手册示例并检查 `LIMIT 0` 产生的空来源，两版均执行未匹配分支且跳过来源的 `nextval`。 [客户端专项](../tests/merge_protocol_e2e_test.py)

扩展协议专项逐帧核对 Parse、Describe、Bind、Execute 和 Sync。Descriptor 记录来源 `bigint` 列的类型编号 20、宽度 8 和零物理来源编号。通过二进制参数传入 `9000000000`，按二进制原值返回。初版 Describe 返回 NoData，最终版使用同一个返回列声明读取器生成语句和游标的列描述。来源标量子查询在没有 SELECT 权限时返回 `42501`，授予权限后可以更新。空值、引用类型实际 OID 和数组下标及元素通过原生专项。 [原生返回值专项](../tests/merge_returning_source_owning_test.cpp)

不等长的来源行、过多的来源别名、歧义列名、非法的公共类型输入、重复修改同一目标和唯一约束冲突分别验证为 `42601`、`42P10`、`42702`、`22P02`、`21000` 和 `23505`。唯一约束失败回滚到保存点后核对先前的已提交行没有变化。两种旧版均拒绝本次实现的 VALUES 来源，其中直接前一版为 `0f668de5`。

ext4 和 tmpfs 使用旧版建立目标表和检查点。新版提交含插入、更新和删除的 MERGE，再执行另一条未提交的 MERGE 并强制结束进程。用旧版和新版分别启动后，均读取到全部已提交值，未提交的插入和更新被撤销，对应主键可再次使用。6 个客户端专项和 5 个原生专项通过，CMake 程序 SHA-256 为 `618382e8e7df7059cbf2f555333cda72546695ad7b8122dfc5de24944992adb3`。 [性能报告](performance-report-2026-10-30.md#merge-values-cost-20261127)

<a id="batch-insert-schema-20261127"></a>
## 2026-11-27 · 批量写入复用表定义

同一条命令持有数据库共享锁时，第一行读取并校验目标表定义，后续行可以沿用。更换事务、命令或目标表以及清空或改写目录快照都会使这份定义失效。使用排他锁更改目录的事务继续读取当前定义。每行仍计算默认值并执行约束、触发器、索引维护和日志写入。

新增的默认值和并发检查在旧版、新版和 PostgreSQL 18.6 对照中通过。默认值用例验证了多行插入、分两个网络消息发送的 COPY、同一事务中修改默认值和回滚保存点。并发用例启动 COPY 并发送首批数据，再用另一会话改列默认值，改列会等待并返回 `55P03`。COPY 提交后可以改列，下一次导入使用新默认值。 [默认值回归](../tests/update_domain_default_transaction_protocol_e2e_test.py) · [COPY 与表结构锁](../tests/copy_protocol_e2e_test.py)

ext4 和 tmpfs 均用旧版建表并保存检查点。新版修改自定义类型默认值，提交多行插入和 COPY，再带着未提交的同类写入强制结束进程。旧版和新版重启后均读到准确的已提交默认值，未提交的记录被撤销，原主键可以再次写入。

共通过 12 个原生专项和 9 个客户端专项，包括插入失败、触发器、目录、COPY 错误后释放锁、MERGE、带 WITH 的写入、更新前后的返回值和崩溃恢复。CMake 构建的程序 SHA-256 为 `0bbe240e8a4e639bebd68f14dc175d1f491a21ddb59c41135ad5297c77a892dc`。 [性能报告](performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

另在两版本地程序和 PostgreSQL 18.6 上插入三条 WITH 输入，然后从普通表执行一次含两条插入和一条更新的 MERGE，写入的五行相同。把来源改成内联 `VALUES` 后，PostgreSQL 完成三行操作，本地两版返回 `0A000`，原行值保持原样。

<a id="heap-tuple-insert-20261127"></a>
## 2026-11-27 · 一次写入新记录和存放位置

页容量专项核对 198 组空间边界，另检查新槽位、复用槽位和拒绝过短的记录。页内记录含实际页号和槽号，输入记录与正文的测试字节保留。原生构建及 ASan、UBSan 均通过。普通插入的故障测试分别破坏日志末尾和阻止更新后页镜像写入。后者在旧版 `6dc2a7d8` 上复现数据页字节变化，新版保留整页原始字节和主键索引，下一次插入成功。 [页容量专项](../tests/pg_page_insert_capacity_test.cpp) · [插入故障专项](../tests/insert_wal_failure_test.cpp)

ext4 和 tmpfs 分别用旧版建立普通表和检查点。新版插入两行并返回数据后强制结束进程，将测试库的堆文件恢复到检查点时的内容。日志含一份修改前的页镜像和两份修改后的镜像，均为同一个页和同一个事务。两版均可恢复完整行值和主键查询，未提交的插入在强制重启后撤销，原主键可以再次使用。每个文件系统还核对同页更新的旧版和新版恢复，以及旧版和新版分别写出跨页更新后由新版恢复。

15 个原生专项中 14 个通过，`toast_test` 仍在第 604 行的损坏页扫描断言中止。7 个客户端专项通过，覆盖主键写入、数据页整理、COPY、长正文更新、`RETURNING`、主键范围修改和分区目录。CMake 构建的程序 SHA-256 为 `aa4985a556c385b033b054c6b32d7062cfbf480b54b8dbce574cedde31f76f1a`。 [性能报告](performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

<a id="same-page-update-wal-20261127"></a>
## 2026-11-27 · 同页更新合并日志

原生专项解码一次更新的实际日志。新旧行位于同一页时，有一份更新前的页镜像和一份更新后的页镜像。后一份同时包含旧行的事务标记、指向新行的位置和新行的事务标记。前一版的第一份更新后镜像尚未包含旧行的新标记。让更新后的页镜像写入返回失败后，原行仍可读，主键索引仍指向原槽位，重试可成功。 [故障与日志专项](../tests/update_wal_failure_test.cpp)

在 ext4 和 tmpfs 上都从真实检查点开始测试。更新提交后强制结束进程，再用检查点时的堆文件模拟尚未来得及写入数据页。新版和前一版都能直接重放新版的同页更新日志。跨页用例中，旧版与新版都各写两份更新前和两份更新后的页镜像，新版重放后通过主键取得正确值。首次 ext4 测试在旧版建表阶段超时，重新建库并使用 35 秒客户端超时后完成全部用例。另验证已提交和未提交的长字段更新，以及准备事务在强制重启后的提交和回滚。

10 个原生专项和 7 个客户端回归通过，覆盖旧快照、更新等待、跨页索引维护、触发器异常、回滚和重启。既有 `toast_test` 仍在第 604 行的损坏页扫描断言中止。程序 SHA-256 为 `6c9b205c49a1288f6b63e5711a545d44a1bf0e1cece77ff1c7a36b18f9e8901e`。 [性能报告](performance-report-2026-10-30.md#same-page-update-wal-cost-20261127)

<a id="projected-update-toast-20261127"></a>
## 2026-11-27 · 更新只读取需要的大字段

在普通表保存一份固定种子的 80 KiB 正文后，用链接器包装器统计页分配器对正文页的调用次数，包含缓存命中。与 `d74df856` 相比，按主键只改计数从 62 次降为 0 次。更新并返回计数从 31 次降为 0 次，绑定整数参数并返回修改前后的计数从 62 次降为 0 次。明确返回正文和用正文筛选仍分别访问 31 次和 62 次。原生专项还核对了同一行里正文和形如页外引用的普通字符串。只要求返回该字符串时，正文仍可跳过。 [原生专项](../tests/toast_update_result_test.cpp)

新版、前一版和 PostgreSQL 18.6 用同一组客户端测试检查大小写不同的列名、空字符串、SQL 空值、二进制计数、`RETURNING *`、保存点回滚和 CHECK 约束。另用两个会话验证写入等待结束后，数据库会在已提交的新版本上重新判断筛选条件。触发器和逻辑复制专项核对了未修改正文的完整值。 [客户端专项](../tests/projected_update_toast_protocol_e2e_test.py) · [逻辑复制专项](../tests/logical_tuple_encoding_test.cpp)

ext4 和 tmpfs 均用前一版创建数据，再用新版更新。检查点后强制结束进程，已提交的计数得以恢复，未提交的更新和删除被撤销，页外文件内容与原文件一致。旧版也能重新打开同一数据目录。已准备的事务在强制重启后分别通过提交和回滚测试。

10 个客户端回归和 7 个原生专项通过。额外运行的 `toast_test` 与前一版同样在第 604 行的损坏页扫描断言中止。CMake 构建的程序 SHA-256 为 `6b85dc7fd6d9e326bdde9adaa88e76fa3a6fdf19a833ce28f19b9ac7e3e9a188`。 [性能报告](performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

<a id="btree-shared-nodes-20261127"></a>
## 2026-11-27 · B 树查找复用缓存节点

并发专项以 10,000 个键建立索引，关闭后重新打开。两个读线程分别验证完整有序范围和主键点查，同时写线程将总数增至 12,000。范围遍历的页数超过缓存能容纳的 64 个节点，遍历后逐个核对键对应的位置。正常 C++ 构建和 ASan、UBSan 构建均通过。索引拓扑及校验专项也通过。 [并发测试](../tests/bptree_concurrency_test.cpp) · [索引完整性测试](../tests/bptree_topology_corruption_test.cpp)

前一版与新版分别建成含 2,048 个整数键的索引，两份 172,032 字节的索引文件逐字节一致，两版还用对方生成的文件逐项核对点查结果。ext4 和 tmpfs 各用旧版创建含长字段的普通表，新版检查点后强制结束进程，重启核对已提交值及未提交更新、删除的撤销。旧版重新打开同一数据目录后得到相同结果，页外文件内容一致。

新版通过 10 个原生专项和 7 个客户端回归。其中客户端覆盖整数索引计划与结果复查、写入和重启、范围逆序取行、复合主键、范围更新删除与长区间数组。范围更新删除和含二进制数组的大字段测试也在 PostgreSQL 18.6 上通过。额外运行的 `toast_test` 和前一版一样，在第 604 行的损坏页扫描断言中止。构建使用 CMake，程序 SHA-256 为 `1e314a0bba542646c1d037c99a3fe7ba0e3619233c4bf9890dca2517935732d6`。 [性能报告](performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

<a id="toast-update-result-20261127"></a>
## 2026-11-27 · 更新结果沿用已读取的大字段

同一行含 80 KiB 正文和一个内容形如页外引用的文字。直接统计页分配器的调用，旧版 `c39f2e60` 只执行更新时访问页外数据页 32 次，收集结果时增至 64 次。新版两种请求均为 32 次。计数包含缓存命中。专项同时比较了完整正文、空字符串、SQL 空值和实际修改过的正文。逐行 `AFTER UPDATE` 仍能读取正确的修改前后值。 [页访问专项](../tests/toast_update_result_test.cpp)

用 PostgreSQL 18.6 对照 `RETURNING OLD.n, NEW.n`、含 64 KiB 正文的完整二进制行、4,096 个区间的二进制数组结果、虚拟生成列和回滚后的数据结果。逻辑复制专项核对了同一大字段在更新前后的完整字节。 [逻辑复制专项](../tests/logical_tuple_encoding_test.cpp) · [性能报告](performance-report-2026-10-30.md#toast-update-result-cost-20261127)

ext4 和 tmpfs 上均验证了返回过正文的更新可以在强制结束进程后恢复。未提交的更新与删除均撤销。准备好的事务在重启后也分别通过提交和回滚测试。旧版能打开数据，更新前后的页外文件内容一致。

另有 7 个客户端回归和 7 个 C++ 专项通过。既有 `toast_test` 仍在第 604 行的损坏页扫描断言中止。正式构建的 SHA-256 为 `08c34eb7a7a1c405c6859d10bfc52bdb2c747bb8274fc7c56abcb11a60347439`。

<a id="toast-update-reuse-20261127"></a>
## 2026-11-27 · 更新时复用没改动的大字段

专项直接检查表中保存的页外引用。旧版 `c6728582` 更新计数时会替换正文引用，新版保留该引用。两行存有相同正文时各自保有自己的存储对象。实际内容形如 `__TOAST__1` 的字符串能正确读回。保存点撤销正文修改时回收新对象，保留旧引用。多行更新因主键冲突失败时恢复已处理的行；删除、旧快照以及全量清理后，仍可见的行都能读取完整正文。 [C++ 回归](../tests/toast_update_reuse_test.cpp)

客户端与 PostgreSQL 18.6 对照了参数更新、`body=body`、二进制 `RETURNING`、连续修改后的保存点回滚及全文查询。ext4 和 tmpfs 各用旧版创建普通表。新版仅修改计数并核对检查点后，页外数据文件、索引和分配记录的 SHA-256 都与原文件相同。强制结束进程后，已提交修改可恢复，未提交修改与删除被撤销。旧版程序也能重新打开数据。准备好的事务经强制重启后可以分别提交和回滚。 [性能报告](performance-report-2026-10-30.md#toast-update-reuse-cost-20261127)

另有 6 个客户端回归通过。8 个 C++ 专项通过，既有 `toast_test` 仍在第 604 行的损坏页扫描断言中止。正式构建的 SHA-256 为 `d818b4168723b779f20def6f69d93330a80c6747433125c730740d0ae95a1f2e`。

<a id="range-array-storage-20261127"></a>
## 2026-11-27 · 在一列中保存较大的区间数组

旧版 `979dd55e` 可写入含 127 个 `[2,6)` 的数组，文本长度为 1,017 字节。同一个区间重复 128 次时，文本长度增至 1,025 字节，旧版写入返回 `22023`。新版和 PostgreSQL 18.6 均通过专项测试，覆盖六种内置区间、1,024 字节和 64 KiB 附近的数组、批量导入、带负下标的二维数组、二进制更新、空数组，以及列值校验失败后保留原值。具名排斥约束能读取位于长数组之后的字段，拒绝冲突更新。 [客户端测试](../tests/range_array_storage_protocol_e2e_test.py)

在 ext4 和 tmpfs 上分别用旧版建表，再用新版更新和插入长数组。强制结束进程后，已提交的数组、下标和后续字段均恢复，未提交的更新和删除均撤销。随机生成的 5,000 个区间经过页外分块，重启后整个二进制结果逐字节一致。用旧版程序读取新版写入的 8,192 个区间时会报页外值读取失败。

8 个客户端测试和 7 个 C++ 专项通过。原有 `toast_test` 在新旧版均于第 604 行的损坏页扫描断言中止。正式构建的 SHA-256 为 `fa38e180245484d10711590ec1a70faa9487cf647f14b304f4e6197672ac3f8c`。 [性能报告](performance-report-2026-10-30.md#range-array-storage-cost-20261127)

<a id="array-range-sort-20261127"></a>
## 2026-11-27 · 给一组区间排序

专项覆盖六种内置区间，核对起点和终点、端点是否包含、空区间、无界和显式无穷值。客户端测试同时检查二进制标量、二进制数组输入与输出、负下标、多维数组和截断消息的错误码。 [客户端测试](../tests/array_range_sort_protocol_e2e_test.py)

用固定种子 2711 为六种区间各生成 12 组一维至三维数组。每组作为二进制参数传入，分别请求文本和二进制结果。和 PostgreSQL 18.6 比较，144 条完整响应逐字节一致。

在 ext4 和 tmpfs 上分别用旧版 `e36401e1` 建表，再用新版把排序结果写回。强制结束进程后，已提交的值和下标均恢复。切回旧版也能读取结果，未提交的重新排序和删除都被撤销。6 个客户端测试和 8 个 C++ 专项通过。构建 SHA-256 为 `0e12cd5def8e24e034fa8d62cfa7d48f400504bbe6321bb57f1c5d58424257fe`。 [性能报告](performance-report-2026-10-30.md#array-range-sort-cost-20261127)

<a id="array-sort-20261127"></a>
## 2026-11-27 · 给数组里的值排序

专项用例在本项目和 PostgreSQL 18.6 上均通过。覆盖整数、小数、浮点数、文字、定长文字、日期、网络地址和日志位置，核对升降序、空值位置、按名称传参、自定义下标和多维数组分组。客户端可传入文本或二进制数组，也可读取二进制结果。部分运行时报错前，本项目已经发送了结果列说明。 [客户端测试](../tests/array_sort_protocol_e2e_test.py)

用固定种子 2711 生成 96 组整数及日志位置数组。从一维到三维，每维 1 至 6 个位置，起始下标在 −3 至 0 之间，每个位置有七分之一的机会为空。每组分别运行文本和二进制结果请求，192 条完整响应逐字节一致。

在 ext4 和 tmpfs 上分别验证异常重启。用旧版 `f55cd837` 建表，新版排序并保存后，已提交的多维数组、空数组、空值和起始下标均恢复。未提交的重新排序和删除在切回旧版重启时撤销。另有 5 个相关客户端测试和 5 个 C++ 专项通过。构建 SHA-256 为 `37f9f6e268ddbc834c731ccc013840cbefe6df956c39d6ff9200e5af1255b26f`。 [性能报告](performance-report-2026-10-30.md#array-sort-cost-20261127)

<a id="array-fill-count-20261127"></a>
## 2026-11-27 · 直接统计填充数组的元素个数

对照 PostgreSQL 18.6 验证了空数组、空元素、六维数组、自定义下标和过大的数组。用序列区分参数执行的先后次序。成功时，第二次调用给出数组长度，三个参数各执行一次。尺寸校验报错时，已经执行的两次序列调用仍然可见。同名 SQL 函数继续按原规则选用，C++ 回归也验证了参数执行过程中替换任一内置函数的结果。 [客户端测试](../tests/array_fill_protocol_e2e_test.py) · [C++ 回归](../tests/native_scalar_signature_ownership_test.cpp)

原 62 项对照的结果与上一版一致。十种类型的 200 项文本和二进制检查、固定种子日志位置的 192 项检查均与 PostgreSQL 18.6 一致。新旧版本在 ext4 和 tmpfs 上交替打开同一数据库，验证由个数计算得到的已提交更新可以恢复，未提交的更新和删除会被撤销。 [性能报告](performance-report-2026-10-30.md#array-fill-count-cost-20261127)

6 个客户端测试和 6 个 C++ 专项测试通过。最终构建的 SHA-256 为 `03314efc95593ea723011086806f88f4d32c98acf83d7f7884ec02c10d665bbc`。

<a id="array-fill-reuse-20261127"></a>
## 2026-11-27 · 填充数组时复用元素

文本、名称、三种宽度的整数、精确小数、布尔值、字节串、`box` 和日志位置各使用五个输入。分别核对完整数组和元素个数的文本与二进制结果，200 项均与上一版以及 PostgreSQL 18.6 相同。日志位置的另一组 96 个固定种子输入也分别对照了文本和二进制结果，192 项全部一致。原 62 项对照的返回值、类型编号、命令结果和错误码与上一版一致，原先的错误报告时机差异仍存在。 [客户端测试](../tests/array_fill_protocol_e2e_test.py) · [首次实现的对照](#array-fill-20261127)

由表列生成 1,024 个元素时，核对了负下标、总元素数、首元素、含 1,024 个空元素的二进制结果，以及内容为 `NULL` 的非空文字。旧表中小写日志位置读出时仍会转换成大写。5 个客户端测试和 6 个 C++ 专项测试通过。ext4 与 tmpfs 上的两次双向恢复均保留已提交的大数组和多维空值数组，回滚未提交写入。构建 SHA-256 为 `93318d2bf0614492c4697935cd5fbb5ec6566f5447ba83e593e66c1f4c030591`。 [性能报告](performance-report-2026-10-30.md#array-fill-reuse-cost-20261127)

<a id="array-fill-20261127"></a>
## 2026-11-27 · 用同一个值填满数组

用相同的 62 项 SQL 和协议请求比较旧版、本次构建和 PostgreSQL 18.6。逐项对照返回值、结果类型、错误码和命令结果，完全一致的请求从 4 项增至 51 项。另有 10 项的错误码一致，本项目会在错误前先发送结果列的说明。剩余一项是带 `WHERE false` 的查询。PostgreSQL 会先检查常量长度数组中是否有空元素，本项目在查询没有匹配行时不计算该结果。 [客户端测试](../tests/array_fill_protocol_e2e_test.py)

用种子 2711 生成 96 个日志位置数组，覆盖一至六维、空数组、空元素及负下标。分别请求文本和二进制结果，192 项均与 PostgreSQL 相同。协议测试还核对了补零的小数、需要引号的文字、以分号分隔的 `box[]` 文本，以及来自表列和参数的数组结果。

在 ext4 和 tmpfs 上用旧版建表。新版生成并提交带负下标的 600 元素数组及多维空值数组，强制退出后均能完整读回。随后在打开的事务中修改和删除两行，再用旧版恢复时读到的仍是上次提交的完整结果。最终测试构建的 SHA-256 为 `b6b2b03b685a6009de9b69ea55d83758f68852d631f4648d2d257b769c6a6102`。 [性能报告](performance-report-2026-10-30.md#array-fill-cost-20261127)

5 个客户端测试和 6 个 C++ 专项测试通过，覆盖数组的二进制读写、元素类型说明、标量函数签名和日志恢复。

<a id="wal-position-array-20261127"></a>
## 2026-11-27 · 日志位置数组

对照 PostgreSQL 18.6 比较了 48 项 SQL 和协议结果，包括类型编号、完整返回值、命令结果和错误码。旧版有 1 项一致，本次 48 项全部一致。另用种子 2711 生成 96 个数组，加入一维或二维下标、空元素和无符号 64 位位置。每组分别请求文本和二进制返回，192 项与 PostgreSQL 一致。 [客户端测试](../tests/wal_position_array_protocol_e2e_test.py)

专项测试还检查了带引号的类型名和显式转换、建索引后的等值和范围查询、`COPY` 跳过错误行、超出 1 KB 的数组读回，以及由二进制参数写入的 600 元素数组。普通读取和客户端二进制读取都检查完整内容。恢复测试分别运行在 ext4 和 tmpfs 上，确认旧表的四个存储文件内容一致。已提交的数组、负数下标和大字段正常恢复，未提交的插入和更新被撤销。最终测试构建的 SHA-256 为 `b8d28a477ab1112840f963bdad0d24b8b327e62ef0ebf1cb55be39cebd0de643`。 [性能报告](performance-report-2026-10-30.md#wal-position-array-cost-20261127)

6 个客户端测试和 8 个 C++ 专项测试通过。数组发送的 190 项 C++ 检查包含首尾位置的精确字节、空元素和非法输入。类型目录的 192 项 C++ 检查包含保存后重新读取数组和元素的对应关系。

<a id="name-input-20261127"></a>
## 2026-11-27 · 名称转换与二进制参数

用固定种子 2711 生成 64 个输入，分别作为文本名称、二进制名称、二进制名称数组传入。逐项比较返回字节、结果类型和错误码。192 项中旧版有 31 项与 PostgreSQL 18.6 一致，本次全部一致。检查了空字符串、尾随空格、63 字节边界、不完整编码、数组空值和负数下标。过长的二进制名称返回 `42622`，非法 UTF-8 返回 `22021`。SQL 文字转换还覆盖布尔值、定长字符和日志位置。 [客户端测试](../tests/name_input_protocol_e2e_test.py)

在 ext4 和 tmpfs 上分别用旧版创建普通 `text` 表。新版读取后四个原有文件的摘要一致。由二进制名称参数转换出的已提交文字在旧版重启后正常恢复，未提交的更新被撤销。8 个客户端测试和 6 个 C++ 专项测试通过。复核时确认 `name` 与 `name[]` 列的建表和存储属于 R214 暂缓范围，候选改动已撤回。测试构建的 SHA-256 为 `b6c7711038f76ed439bf0f80643995a93e82a8702274c334a4be883f87835fec`。 [R214 暂缓记录](issue-review-r214-name-column-ddl.md) · [性能报告](performance-report-2026-10-30.md#name-input-cost-20261127)

<a id="wal-position-cast-20261127"></a>
## 2026-11-27 · 日志位置的类型转换

66 个语句分别在旧版、本次构建和 PostgreSQL 18.6 运行，比较结果文字、返回类型和错误码。旧版有 43 个语句与 PostgreSQL 一致，本次 66 个全部一致。覆盖小写与前导零、定长文字的截断和填充、未标明类型的文字、显式 `name` 转换及不允许的转换。保留已有的文字域转换。用二进制发送最大日志位置后，客户端得到 `FFFFFFFF/FFFFFFFF` 及 `name` 类型。表没有匹配行时，无法转换的类型仍会报 `42846`。客户端为参数指明 `pg_lsn` 后，服务端也能在解析请求时指出同样的类型错误。 [客户端测试](../tests/wal_position_protocol_e2e_test.py)

用固定种子 2711 生成 192 个位置，含零、32 位进位边界、63 位符号边界和无符号 64 位最大值。两边逐行比较对 `name`、`char(18)`、`varchar(5)`、`text` 和 `pg_lsn` 的转换。在 ext4 和 tmpfs 上分别用旧版创建带索引的表，在新版读取后核对五个原有文件的摘要。新版提交的两次修改在旧版重启时恢复，未提交的更新被撤销。 [性能报告](performance-report-2026-10-30.md#wal-position-cast-cost-20261127)

8 个客户端测试和 8 个 C++ 专项测试通过。独立的 `name` 二进制结果测试共 257 项，旧版和新版都有相同的 70 项失败，其中建表时使用 `name` 列返回 `42704`。测试构建的 SHA-256 为 `07e530eac780e755fded39e7f1a5786160ce65f325b9f2ed454fe02d560aa2f5`。 [独立的 name 测试](../tests/name_binary_result_protocol_e2e_test.py)

<a id="numeric-binary-wire-20261127"></a>
## 2026-11-27 · 客户端二进制数值保留小数位

18 个边界输入分别请求文本结果和二进制结果。逐项与 PostgreSQL 18.6 比较，36 项中旧版有 18 项相同，本次有 32 项相同。修复的输入包括 1000 位有效数字分布在 251 组的值、`0.5` 后带 999 个零、仅第 1000 位小数非零，以及带多余零组的值。超出指定小数位的数字会被截掉，负数截成零时保留小数位数。无穷值和 `NaN` 的多余数字组仍会验证，非法数字组和非法格式返回 `22P03`。剩余四项来自两个超过本项目现有范围的有限数值，分别以两种结果格式检查。 [客户端测试](../tests/numeric_zero_scale_protocol_e2e_test.py) · [原生测试](../tests/postgres_numeric_test.cpp)

固定种子 2711 生成 192 个输入，覆盖正负号、显示小数位、不同的首组位置、冗余组和非法数字组。对照逐字节检查返回值、类型、结果格式和错误码。两种结果格式合计 384 次，旧版通过 304 次，新版全部通过。客户端测试程序通过 9 个，包括原有 431 个二进制零值控制和 1852 个二进制数组控制。7 个 C++ 专项测试通过，数值转换测试也通过 AddressSanitizer 和 UndefinedBehaviorSanitizer。

在 ext4 和 tmpfs 上分别用旧版创建带索引的数值表，异常退出后由新版读取，五个旧表与索引文件的摘要一致。新版用二进制参数提交一个长小数，另起事务更新一个值，在提交前让进程退出。旧版恢复了已提交值，撤销了更新，并用二进制返回了原样的长小数。测试构建的 SHA-256 为 `c7e6b7900f7f1b621eee694653b8df537ab1a70411198f336c0650027598efdd`。 [性能报告](performance-report-2026-10-30.md#numeric-binary-wire-cost-20261127)

<a id="numeric-spelling-20261127"></a>
## 2026-11-27 · 数字分隔符、进制前缀和导入错误

用 PostgreSQL 18.6 对照 45 个 SQL 表达式和 10 个客户端文本参数，逐项比较结果文字、类型编号和错误码。上一版有 10 项相同，本次有 54 项相同。这组样例专门覆盖本次处理的输入，包括 `0x`、`0o`、`0b`、小数和指数中的下划线、64 位整数的上下边界、数组、`NaN` 和无穷值。最后一项差异为 `1e1000`，本项目返回 `22003`，PostgreSQL 可以返回 1001 位的整数。

两边都验证了 `COPY FROM STDIN`。默认设置下，格式错误返回 `22P02`，列精度溢出返回 `22003`，失败语句写入的前一行也会撤销。`ON_ERROR ignore` 跳过错误行并保存其余行，查询时检查结果保留了列要求的小数位数。11 个客户端测试程序和 10 个 C++ 专项测试通过，覆盖数值运算、文本与二进制协议、数值索引、日志位置和重启恢复。 [数字输入测试](../tests/scientific_numeric_literal_protocol_e2e_test.py) · [导入测试](../tests/copy_protocol_e2e_test.py)

在 ext4 和 tmpfs 上分别用旧版建立带索引的 `numeric(20,2)` 表，异常退出后由新版读取，五个原有表与索引文件的摘要一致。新版用带进制前缀或下划线的数字更新、插入和导入，再异常退出。旧版恢复了已提交的值、撤销未提交的更新，且可通过数值条件正确找到记录。测试构建的 SHA-256 为 `d9b680748bf115cb40c06c24d57a7a084c4dc7ade3658cc6cf4cf02db78fa5d4`。 [性能报告](performance-report-2026-10-30.md#numeric-input-cost-20261127)

<a id="wal-position-arithmetic-20261127"></a>
## 2026-11-27 · 日志位置加减与字节差

对照 PostgreSQL 18.6 的位置加减、两个位置相减、跨 16 MiB 日志段和进位跨 32 位边界。检查空值、舍入到整字节之前的正负极限、无穷值、`NaN` 和不适用的参数类型。客户端测试从另一端检查查询结果的类型编号，以及 8 字节二进制位置值。客户端省略参数类型时，普通查询可从已有操作数推断偏移量或日志位置的类型。[客户端测试](../tests/wal_position_protocol_e2e_test.py)

43 个探查表达式还包含早期类型转换行为。该轮修复前有 11 个表达式的返回值、类型和错误码与 PostgreSQL 18.6 相同，修复后有 38 个。在剩余的五项差异中，带进制前缀或下划线的两项已在后续数字输入测试中通过。其余三项是 `pg_lsn` 转 `numeric`、`bigint` 或 `double precision` 的错误码，已在后续转换测试中对齐。错误详情文本可因数据库而异。 [后续数字输入测试](#numeric-spelling-20261127) · [后续转换测试](#wal-position-cast-20261127)

另用固定随机种子生成 192 个精确十进制计算。两边均接受 140 个有效结果，对另外 52 个返回 `22023`。还验证了接近零的 `1e-999` 位移和必定越界的 `1e999`。旧版建立的表由新版直接读取，读取后的四个物理文件摘要一致。新版提交及未提交的两次位置修改经异常退出后由旧版恢复，分别保留和撤销。在 tmpfs 和 ext4 都运行了这组交叉恢复。[性能报告](performance-report-2026-10-30.md#wal-position-arithmetic-cost-20261127)

独立 `VALUES` 和作为查询输入的 `VALUES` 均可返回新位置。回归发现原有入口拒绝 `pg_lsn`，加入该类型后还修复了同名自定义类型影响结果编号的问题。8 个客户端协议测试和 7 个 C++ 专项测试通过。另一个 C++ 测试 `expression_evaluator_test` 在本次和上版均因 `between(unknown, integer, integer)` 返回 `42883` 而中止。构建 SHA-256 为 `639181f2ba991b08c4832247970c0b5401b19bff7a7d5f2340308f5ed147a450`。

<a id="wal-flush-position-20261127"></a>
## 2026-11-27 · 日志同步位置和失败重试

使用两个连接验证 `pg_current_wal_flush_lsn()` 在事务写入、提交和检查点之后的含义。真实 PostgreSQL 18.6 对照覆盖普通角色读取、函数类型、错误参数、二进制返回值、提交前后的三个日志位置和异常退出恢复。项目按数据库报告位置，PostgreSQL 按集群报告。两边在提交后均读到确认同步的位置，异常重启后均保留已提交的行并丢弃未提交的行。[协议测试](../tests/wal_position_protocol_e2e_test.py) · [重启测试](../tests/oid_column_recovery_protocol_e2e_test.py)

第一次协议测试发现，直接查询能得到 `pg_lsn`，但执行前询问列类型时把 `pg_catalog.pg_lsn` 报成了文本。修正已有的类型映射后，三个日志位置函数都分别检查了带与不带 `pg_catalog.` 的写法。执行前的列类型编号为 3220，二进制值为 8 字节网络字节序。

追加专项共 253 项检查，新增覆盖文件同步失败、目录同步失败、中断重试、同一文件多条记录、跨段记录，以及切换日志时间线。错误发生时保持上一次确认的位置。真实进程启动测试在 `fsync` 注入 `EIO`。上一版跳过原日志同步并接受连接，本次构建报错退出。移除故障后从同一份数据目录再次启动，原有记录及同步位置均可读回。[追加和故障回归](../tests/wal_append_failure_test.cpp) · [性能报告](performance-report-2026-10-30.md#wal-flush-position-cost-20261127)

本轮 15 个 C++ 专项测试和 6 个客户端协议测试通过。ext4 和 tmpfs 上分别使用新旧两版交叉写入、异常退出和重启。原有表空间的五个文件指纹一致，两版均保留已提交的导入并撤销未提交的修改。测试使用进程强制终止及故障注入，实际断电仍待验证。程序 SHA-256 为 `6d0a3adbb9b8dca5788fafeaf5fcbe004ec2bbb6ef5e7b902c7f6527f91496eb`。

<a id="wal-tail-scan-20261127"></a>
## 2026-11-27 · 打开日志时合并两遍检查的验证

新加五个检查。正常打开时，同一段日志只打开一次，目标记录的头和内容各读取一次，结束后释放描述符。另两个检查分别在读取途中让同进程的另一个管理器及独立进程追加。打开操作重新校验日志，随后追加的新记录连到刚写入的末端，两个写入者的数据均可读回。[读取专项](../tests/wal_read_completion_test.cpp)

最后两个检查在读取途中替换文件或增加不完整的尾部。当前尝试必须失败。文件稳定或恢复完好后，再次打开成功。原有 353 项读取检查继续覆盖跨段记录、短读、打开和读取故障、损坏校验和、前驱与切段间隔。本次用上一版运行扩充后的测试，五个新增检查均失败，原有检查通过。[性能报告](performance-report-2026-10-30.md#wal-tail-scan-cost-20261127)

12 个 C++ 测试和 5 个客户端协议测试通过，包括 358 项读取和 247 项写入检查，以及异常重启、损坏日志、保留日志前缀、归档和指定时间点恢复。在 ext4 和 tmpfs 上分别用旧版写入新版恢复、用新版写入旧版恢复。核对表空间中的五个文件及其位置、已提交的导入和被撤销的修改。本轮运行了上述专项测试。[追加失败](../tests/wal_append_failure_test.cpp) · [异常重启](../tests/redo_crash_recovery_test.cpp) · [归档与指定时间点恢复](../tests/pitr_forked_backup_archive_test.cpp) · [提交失败协议恢复](../tests/commit_failure_recovery_protocol_e2e_test.py)

本次构建 SHA-256 为 `33232bc9b6bce5d8da507a58960bcd14f98d4a36229f8ec4042559f965eff351`。

<a id="wal-recovery-reader-20261127"></a>
## 2026-11-27 · 启动恢复复用日志文件的验证

读取专项共 353 项检查，比上一版多 57 项。新增覆盖启动读取器在段内和跨段的记录处理、短读、中断、失败重试、日志段切换后的全零间隔，以及带有非零字节的损坏间隔。进程只为当前段保留一个读取描述符，结束后释放。[读取专项](../tests/wal_read_completion_test.cpp)

换段和结束的测试分别制造同名文件替换、截断、原地改写、删除以及扫描期间日志末端延长。测试核对恢复读取得知变化后返回失败。记录的读取边界和校验和继续使用通用规则。普通按位置读单条记录、实时追加和归档读取仍遵循各自的生命周期。

12 个 C++ 测试和 5 个协议入口通过，涵盖保存点相关的提交故障恢复、已准备事务、保留日志前段、归档跨段和指定时间点恢复。在 ext4 和 tmpfs 分别用旧版写入后强制终止，再由新版恢复。反向用新版写入、旧版恢复也通过。核对表空间的数据与索引文件归属、已提交导入和被撤销的写入。[崩溃恢复](../tests/redo_crash_recovery_test.cpp) · [归档时间点恢复](../tests/pitr_forked_backup_archive_test.cpp)

本次构建 SHA-256 为 `fcd557ac940d4af5fe9e1e5224ada61fc00afac0c965347059f4b18960033235`。[性能报告](performance-report-2026-10-30.md#wal-recovery-reader-cost-20261127)

<a id="wal-positioned-io-20261127"></a>
## 2026-11-27 · 按偏移量读写日志的验证

296 项读取检查和 247 项写入检查通过。故障测试在实际的 `pread` 和 `pwrite` 调用注入中断、短传输、磁盘满和其他错误。位置参数被拒绝时核对原日志内容、下一次写入位置及重新打开的结果。测试还核对每次实际传输的偏移、跨段的记录头和内容、失败后的回退、文件描述符和另一个进程已经追加的记录。[读取专项](../tests/wal_read_completion_test.cpp) · [写入专项](../tests/wal_append_failure_test.cpp)

新旧程序写入相同的固定记录序列，包括跨段的记录头、二进制内容和主动切换日志段。三个日志段大小及 SHA-256 一致，四条记录的位置、前驱和校验和一致。在 ext4 和 tmpfs 各做一次旧版写入新版恢复，以及新版写入旧版恢复，核对已提交的导入、未提交的插入与更新和表空间中的文件归属。

共 9 个 C++ 测试和 5 个协议入口通过，涵盖陈旧日志目录、删除数据库后的失效句柄、归档、时间点恢复以及真实异常重启。与 PostgreSQL 18.6 的表空间和导入对照继续通过。4,096 行的恢复测试另核对了未提交修改和同页已提交修改同时存在的情况。[归档测试](../tests/wal_timeline_archive_test.cpp) · [恢复测试](../tests/redo_crash_recovery_test.cpp)

本次构建 SHA-256 为 `9ba7e5067f5f41f2fbfea6280182285c44cfe640940229de1df6a511dfdcfbf7`。[性能报告](performance-report-2026-10-30.md#wal-positioned-io-cost-20261127)

<a id="physical-relation-path-20261127"></a>
## 2026-11-27 · 事务中的文件路径和表空间搬移

上一版、本次构建和 PostgreSQL 18.6 分别执行同一组 25 条命令，核对查询值、列类型、命令标签、错误代码和事务状态。先读取表的旧位置，在同一事务内搬到新表空间、更改自定义类型的默认值，并用 `COPY FROM STDIN` 导入。新行采用新的默认值。重复主键、违反类型约束和位置格式错误分别返回 `23505`、`23514` 和 `22P02`。恢复到原位置的第二次搬移被回滚，原有数据和索引仍可用。

专项在旧目录和新目录检查表数据、主键和二级索引文件。提交搬移后，新目录拥有这些文件。撤销反向搬移后再读，检查数据库找到了撤销后的目录。正常重启也能读回原行。[表空间协议测试](../tests/tablespace_protocol_e2e_test.py)

在 ext4 和 tmpfs 分别用上一版建库，将表移入指定表空间，并执行 `CHECKPOINT`。强制终止后用新版打开旧库，核对五个数据及索引文件的 SHA-256。随后提交两行导入，另在未提交事务中导入一行并修改原行，再次强制终止。恢复和正常重启都只看到已提交的数据，相关文件仍在指定表空间。

9 个协议入口和 4 个 C++ 测试通过。原有的 `tablespace_semantics_test` 在本次构建和上一版均停在并发创建同名表空间的断言，后续步骤未执行。该断言与本轮的移动表验证分别记录。[并发表空间测试](../tests/tablespace_semantics_test.cpp)

本次构建 SHA-256 为 `45d8aa1ea0a528b8790c31e13fbc5cab2894661ebdb0c72800cbd880443eb73f`。[性能报告](performance-report-2026-10-30.md#physical-relation-path-cost-20261127)

<a id="wal-position-write-20261127"></a>
## 2026-11-27 · 日志位置写入校验

用同一批 43 条 SQL 与 PostgreSQL 18.6 对照完整行、列名、类型、命令标签和错误代码。涵盖小写、前导零、空值、十六进制边界、空字符串、不合法的文本，以及把整数或文本列直接写到 `pg_lsn` 列。上一版 14 条一致，本次构建 43 条一致。无效格式返回 `22P02`，赋值类型不符返回 `42804`。

协议回归覆盖普通插入和更新、冲突时更新、直接写在表定义中的默认值、保存点回滚及 8 字节参数和结果。基于 `pg_lsn` 定义的类型可以赋给日志位置列，基于文本定义的同名类型仍按文本处理。文本 `COPY FROM STDIN` 核对导入确认消息和最终行，默认失败时整批撤销，指定 `ON_ERROR ignore` 时可以跳过格式错误的行。[专项协议测试](../tests/wal_position_protocol_e2e_test.py)

在 ext4 和 tmpfs 上分别用上一版建表、保存一个有效位置和一个无效字符串、建索引并执行 `CHECKPOINT`。强制终止后用新版打开相同目录，核对原来的两条记录和五个堆及索引文件的 SHA-256。更新旧行中的备注与无效位置，再提交一行。第二次强制终止后，已提交的数据仍在，失败批次和未提交的数据均未留下。正常重启后再次核对。

另通过 4 个 C++ 测试和 8 个既有协议入口，覆盖默认值、冲突处理、空值、带类型的更新和导入。手册示例在本次构建和 PostgreSQL 18.6 上执行通过。本次构建 SHA-256 为 `310dbd286ff25f9bfe5d90eef07980db41c6d753ae32f36ad11610fcf48a7050`。

更复杂的默认值表达式和修改列类型仍有差异，例如 `SET DEFAULT '0/F'::text`、`SET DEFAULT 1+2` 和 `ALTER COLUMN ... TYPE pg_lsn` 的类型检查。对含 `CHECK (VALUE > '0/0')` 的 `pg_lsn` 域显式转换 `'0/0'` 时，上一版与本次构建均漏报了 PostgreSQL 18.6 的 `23514`。按数值排序的索引及按实际位置检查唯一性仍待补齐。[性能报告](performance-report-2026-10-30.md#wal-position-write-cost-20261127)

<a id="wal-position-grouping-20261127"></a>
## 2026-11-27 · 日志位置去重和分组

用同一组十行数据与 PostgreSQL 18.6 逐条对照 24 条 SQL。数据包括小写、前导零、空值、符号位两侧相邻的位置及最大位置。核对完整行、顺序、列名、类型和完成标签，上一版 3 条完全一致，本次构建 24 条一致。旧版差异包括去重行数、分组计数、位置的文本写法和排列顺序。

专项覆盖 `DISTINCT`、保留每组第一行的 `DISTINCT ON`、单列和双列分组、按分组计数筛选，以及三种集合运算的普通和 `ALL` 形式。两个原始位置分别写成 `0/f` 和 `00000000/0000000F` 时，`INTERSECT ALL` 按两边的匹配次数返回两个相同数值，另有一个空值。二进制协议返回两个 8 字节的位置，类型编号为 3220。读取位置或显式转成 `text` 都会得到统一写法。原本是 `text` 的两个不同字符串仍各有一行。[专项协议测试](../tests/wal_position_protocol_e2e_test.py)

在 ext4 和 tmpfs 上用上一版创建表、写入不同写法、建索引并执行 `CHECKPOINT`。强制终止后用本次构建打开原目录，核对去重、分组、普通筛选及五个堆与索引文件的校验值。提交另一个相同位置，再在未提交事务中改动一条记录的位置后强制终止。再次打开时，已提交的新增行计入组，未提交的修改已撤销，普通重启后结果一致。

4 个 C++ 测试和 8 个既有协议入口通过，覆盖去重、分组、集合运算、排序暂存和几何类型的显示。手册中的两条示例也通过两边核对。普通去重的 `EXPLAIN ANALYZE` 正确报告 9 行。`DISTINCT ON` 查询返回正确的 9 行。该查询的解释路径在两版均报告 1 行。旧文件中已写入的无效位置仍可直接查出，去重时会报告 `22P02`。该次构建 SHA-256 为 `ba2b42c8d32f57e176a1844fca14205eb40d5c4d8c81a9f7349e266196c0eacf`。[后续写入校验](#wal-position-write-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-grouping-cost-20261127)

<a id="wal-position-filter-20261127"></a>
## 2026-11-27 · 按日志位置筛选

与 PostgreSQL 18.6 对照 164 次。每次核对结果行、命令标签和错误代码，成功的查询还核对列名和类型。涵盖六种普通比较、比较两列、空值、转义字符串、美元引号字符串、`IN`、`NOT IN`、`BETWEEN`、组合条件，以及带 `RETURNING` 的更新和删除。未建索引和已有不同索引时均核对。上一版有 80 次一致，本次构建 164 次一致。PostgreSQL 没有默认的 `pg_lsn` GiST 运算符类，相关阶段用无 GiST 的 PostgreSQL 结果验证本项目的回退。

专项协议测试再核对同一数据通过二进制参数查询，返回正确的整型编号和事务状态。同一个位置以大小写和前导零等不同写法保存时，等值查询和 `EXPLAIN ANALYZE` 均匹配两行，执行计划避开旧 B 树文本键。另造了跨页 BRIN 数据并指定每页一段，`F/0` 和 `10/0` 的文本顺序与数值顺序相反，范围查询返回预期 128 行，执行计划也报告 128 行。[专项协议测试](../tests/wal_position_protocol_e2e_test.py)

在 ext4 和 tmpfs 上分别用上一版建立带 B 树、哈希、GiST、BRIN 的四个独立数据库。强制终止后用本次构建读取原目录，核对查询结果与表、索引和附属文件的 SHA-256。再插入一行并提交，另在未提交事务里改动一条原记录的日志位置。再次强制终止后，提交的行仍能查到，未提交的位置改动已撤销。

另通过 3 个 C++ 测试和 7 个既有协议入口，覆盖排序、排序暂存、位串、词法筛选、空值、更新、范围表达式与 BRIN。整数反向比较的专项在两版均有一个执行计划差异，`'1'=i` 的索引来源与该测试的预期不同。手册中的两个筛选示例均通过 PostgreSQL 18.6 对照。

直接执行 `WHERE p=1` 会报告 `42883`。旧的 `EXPLAIN` 路径处理这个整数常量时仍会生成计划。按数值存储的索引仍待补齐。该次构建 SHA-256 为 `9fddb816f090edeb0f3787e78bf55b676697487647aa7e58cdd0a04a6c5b4f7b`。[后续写入校验](#wal-position-write-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-filter-cost-20261127)

<a id="wal-position-sort-20261127"></a>
## 2026-11-27 · 普通查询按日志位置排序

在本次构建和 PostgreSQL 18.6 上各核对 22 个排序结果。十行包含 `0/f` 和 `00000000/0000000F`、空值、符号位两侧相邻的位置以及最大位置。分别在建立二级索引前后检查升序、降序、空值位置、分页、表达式、窗口行号与 `UNION ALL`。按日志位置取第一行并保留并列项时，两行相同位置均返回。用列别名和列序号排序时，扩展协议返回类型编号 3220 和正确的 8 字节数值。上一版把 `0/10` 排在 `0/f` 前，专项测试能重现此问题。[协议测试](../tests/wal_position_protocol_e2e_test.py)

另用 512 行、`work_mem='64kB'` 验证双列排序与单列排序后取前 50 行。两种查询的完整结果均与 PostgreSQL 18.6 一致。跟踪到四个排序临时文件被创建并立即解除目录链接，执行后数据目录无残留文件。两边都能为同名的自定义文本类型 `public.pg_lsn` 按文本顺序排序。

分别在 ext4 和 tmpfs 用上一版建表、写入数据、建索引并执行 `CHECKPOINT`，再强制终止并用本次构建打开同一目录。排序继续读取表中的数据，开启排序前后的堆文件及三份索引文件校验值一致。再插入一行并提交，另开启事务修改一行的位置后强制终止。恢复后新增行仍在，未提交的位置修改已撤销。正常关闭重启后结果相同。

另通过 4 个 C++ 测试和 6 个既有协议测试，覆盖普通排序、临时文件、集合排序、窗口空值和保留并列行。窗口整数键专项在上一版和本次构建中均有 3 个记录类型次级排序键的协议差异。

该次构建之后继续修复了普通筛选、去重与分组。直接按数值索引顺序读取和 `VALUES` 来源仍有差距。排序遇到无效旧值会报告 `22P02`。该次构建 SHA-256 为 `ab369f18d16e14fec6a904e26eadc279814712ebcb4140cf6e750c8538352260`。[筛选验证](#wal-position-filter-20261127) · [去重与分组验证](#wal-position-grouping-20261127) · [后续写入校验](#wal-position-write-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-sort-cost-20261127)

<a id="wal-routine-types-20261127"></a>
## 2026-11-27 · 自定义函数接收和返回日志位置

与 PostgreSQL 18.6 对照了 SQL 和 PL/pgSQL 函数、同名自定义类型与函数、严格函数的空值、旧表列作为实参、函数替换和回滚。客户端用类型编号 3220 发送文本或 8 字节二进制位置，在同名类型排在前面时仍得到正确的结果和列类型。无效文本在绑定参数时返回 `22P02`。上一版拒绝内置日志位置参数声明，在同名类型场景也无法直接传入差值查询的参数。 [协议回归](../tests/wal_position_protocol_e2e_test.py)

在 ext4 和 tmpfs 分别用旧版创建日志位置列，写入最大值、空值和跨越 32 位边界的值，再在强制终止后升级。核对旧行与堆文件 SHA-256。用新版创建的函数在再次强制终止后仍可调用。事务中替换函数后强制终止，恢复出的函数文件与提交版本逐字节相同，调用结果恢复为原值。

另有 8 个 C++ 测试入口与 11 个既有协议测试入口通过，覆盖物理列长度、外键、系统目录、函数搜索顺序和事务回滚。手册中的查询示例在本项目和 PostgreSQL 18.6 上均执行通过。

`pg_lsn` 数组、表值函数参数和按位置排序的完整语义仍待补齐。本项目的 SQL 接口尚未提供本次参考探针所用的 `pg_catalog.pg_proc` 查询。本次构建 SHA-256 为 `4e0513e58f160da1934be660b039749dc9cbc9bc49c1eaf70119522b0a1de7ec`。 [性能报告](performance-report-2026-10-30.md#wal-routine-types-cost-20261127)

<a id="wal-difference-input-20261127"></a>
## 2026-11-27 · 日志差值能正确处理同名类型和函数

创建自定义类型 `public.pg_lsn` 并把 `public` 放在搜索顺序前面。未限定名称的显式转换仍选中自定义类型。内置 `pg_wal_lsn_diff` 的字符串参数按内置日志位置类型转换，返回正确的 `numeric` 结果。上一版在这个场景返回 `42883`。创建接收两个 `text` 参数的同名函数后，直接调用会选中这项自定义签名。加 `pg_catalog.` 前缀或使用内置日志位置类型传参仍会选中内置函数。删除自定义函数后再次核对。 [专项协议测试](../tests/wal_position_protocol_e2e_test.py)

PostgreSQL 18.6 对照核对了数值、列类型与错误代码，包括带转义的字符串、空值、损坏的位置文本和错误使用 `OVER`。在 ext4 和 tmpfs 都运行全套日志位置专项，并各核对五个重启场景的实际文件位置和行数据。另在两种文件系统用上一版创建同名类型和函数、写入一行后强制终止，升级后检查旧行、两个函数的结果，以及回滚 `DROP FUNCTION` 后恢复的函数。

两版对照仍显示两处类型缺口。`CREATE FUNCTION` 的 `pg_catalog.pg_lsn` 参数声明返回 `42704`。在自定义类型同名的场景下，用扩展协议传递两个 `pg_lsn` 参数给差值函数返回 `42883`，即使参数在 SQL 中显式转换为 `pg_catalog.pg_lsn`。PostgreSQL 18.6 通过这两项。

11 个既有协议测试入口和 6 个 C++ 测试入口通过，覆盖搜索顺序、事务回滚、函数声明、目录读写和日志读写。两个 C++ 入口在两版有相同的失败。`expression_evaluator_test` 的 `BETWEEN` 测试报 `42883` 后终止，`custom_scalar_routine_declaration_test` 两版均完成 570 个检查，其中 140 项失败。函数声明的协议专项两版均完成 956 个检查，其中相同的 162 项失败，包含复合类型的函数声明。

ext4 专项复跑时两次在开始执行 SQL 前连接中止。随后保留服务器日志，用同一程序重跑，服务器成功监听且专项通过。

本次构建 SHA-256 为 `73aa9536194b0c9457aee6f828bee0c281ebacf9472dfa27b84fe906bdacd8f8`。 [耗时对照](performance-report-2026-10-30.md#wal-difference-input-cost-20261127)

<a id="wal-position-20261127"></a>
## 2026-11-27 · 查询写入日志的位置和字节差

专项协议测试核对 `pg_lsn` 的文本输出、类型编号 3220、8 字节二进制结果和输入，覆盖零、最大值、高位非零、空值和错误的二进制长度。字节差测试包含跨越 32 位边界的结果 1，以及 64 位位置范围的正负最大差值 `18446744073709551615` 与 `-18446744073709551615`。同一组值、类型和错误预期也在 PostgreSQL 18.6 上执行。 [专项回归](../tests/wal_position_protocol_e2e_test.py)

在 ext4 和 tmpfs 分别核对空日志、事务写入、提交和回滚、检查点及重新连接时的实际文件位置。同一数据库的第二个连接也能读到尚未提交的日志位置，回滚后原数据保持可读。另在两种文件系统各验证五种重启场景，覆盖旧版正常关闭与异常退出后的升级、新版已提交和未提交写入后的异常恢复，以及用上一版打开新版创建的数据目录。升级和重启后核对目录中的类型定义、日志文件边界和受影响的行值。

通过 8 个 C++ 测试入口及 7 个既有协议测试入口，覆盖类型目录、日志读取和旧表存储。外键回归中的常规 `pg_lsn` 列值仍可读写。

此次覆盖标量函数、类型转换和比较。表值排序、完整的 `pg_lsn` 运算符及刷盘位置查询仍待补齐。本次构建 SHA-256 为 `d95a82ed986bcbd33fdfdb7ad2efc9ca139067c9c46cfaa3074a1dbfdb759e8a`。 [性能报告](performance-report-2026-10-30.md#wal-position-cost-20261127)

<a id="skip-repeated-replay-20261127"></a>
## 2026-11-27 · 减少重复重放后保留已提交的修改

新增回归先在同一页准备两行。第一个事务修改第一行，第二个事务随后修改第二行并提交。检查原始日志，确认未提交事务的修改前镜像和后提交事务的修改后镜像指向同一页，且按该顺序出现。发送 `SIGKILL` 后，重启核对第一行原值和第二行提交值。该回归在上一版和本次构建均通过。 [原生恢复测试](../tests/redo_crash_recovery_test.cpp)

tmpfs 和 ext4 各验证上一版数据、旧式完整镜像和新版短镜像，覆盖已提交、未提交数据页写回、保存点回滚后提交，以及上一个支持短镜像的版本反向恢复本次构建写入的日志。合计 16 个场景通过。普通与归档日志使用同一 CRC32C 校验，已有分段校验参考值、异常短读、被中断的读和损坏日志回归均通过。 [读取故障回归](../tests/wal_read_completion_test.cpp) · [独立 CRC32C 对照](../tests/index_checksum_dispatch_test.cpp)

合计通过 18 个 C++ 测试入口及 13 个既有协议测试入口，包括时间点恢复、归档分叉、两阶段事务、旧目录替换和已提交事务备份清理。两种文件系统上的重启对照均核对 4,096 行的计数与总和，并和 PostgreSQL 18.6 核对受影响的两行。实际断电待验证。 [归档重放](../tests/pitr_forked_backup_archive_test.cpp) · [冷启动协议回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py)

本次构建 SHA-256 为 `13b8f2b6945bf6c434d213198d5f4af1006370e1f202ce6c41fc41a63f79cb0d`。 [性能报告](performance-report-2026-10-30.md#skip-repeated-replay-cost-20261127)

<a id="zero-gap-heap-wal-20261127"></a>
## 2026-11-27 · 日志恢复还原省略的全零区间

专项验证重放输出的 8 KiB 与原页逐字节相同，并通过页号和校验值验证。空闲区仍有非零内容时保留完整页。旧式原样镜像、截断的记录、错误的区间描述及错误的长度均有回归。额外在 AddressSanitizer 和 UndefinedBehaviorSanitizer 下通过页镜像编解码测试。 [镜像回归](../tests/heap_wal_identity_codec_test.cpp)

启动回归写入一条通过 WAL 校验、区间描述却与页头不符的记录。恢复以错误退出，目标表文件没有增长。检查点回归则从 WAL 读回正常的新格式记录，确认还原页的大小、页号和校验值。 [恢复失败检查](../tests/recovery_integrity_test.cpp) · [检查点回归](../tests/wal_full_page_write_test.cpp)

在 tmpfs 和 ext4 上各完成六个重启场景，覆盖旧版文件、旧版与新版的写入已提交和未提交，以及新版撤销到保存点后提交。另在各文件系统写入 4,096 行，确认一条省略空白的镜像跨越 16 MiB 日志段，强制终止后核对所有行的文本、数量总和及文件范围。独立副本上的旧程序拒绝重放新格式，原目录由新版成功恢复。实际断电待验证。 [升级与归档说明](compatibility-contract.md#heap-wal-page-format)

合计通过 18 个 C++ 测试入口，包括时间点恢复、分叉后的备份归档、分区、日志写入故障和非日志表恢复。另有 6 个协议或命令行测试入口在两个文件系统各通过一次。相同 SQL 在项目两版和 PostgreSQL 18.6 通过批量写入与数据核对。 [时间点和归档恢复](../tests/pitr_forked_backup_archive_test.cpp)

本次构建 SHA-256 为 `aef38a0cd9e4601cdd31c108b95cf90f1df01024c93dce6f9dbe0813cda67dbc`。 [性能与日志大小](performance-report-2026-10-30.md#zero-gap-heap-wal-cost-20261127)

<a id="wal-relation-metadata-20261127"></a>
## 2026-11-27 · 页日志复用表结构后仍能按表恢复

原生回归先读取事务内的旧表结构，再删除或重命名该表，并以原名建表。在写入新表后读出日志，确认修改前后的两个页镜像都带新表的物理标识。分别验证重命名、删除及事务未提交时强制退出后的恢复结果。 [原生回归](../tests/heap_wal_table_generation_crash_test.cpp)

通过简单和扩展协议，在同一事务里写普通表、重命名它、用原名创建非日志表、修改列的默认值并撤销到保存点。上一版、本次构建和 PostgreSQL 18.6 的行值、列类型、命令标签和事务状态都相同。项目两版的物理日志均记录原表改名前后的同一标识，非日志表的写入不产生页镜像。

在 ext4 和 tmpfs 各验证打开上一版数据、提交后强制终止、未提交数据页写回后强制终止，以及撤销到保存点后提交。另用上一版反向恢复两个新版的日志场景。12 个场景均核对重启后的行值和文件范围。实际断电待验证。

合计通过 13 个 C++ 测试入口及 20 个既有协议测试入口，包括日志写入故障、目录发布、非日志表恢复、列默认值和按编号修改。整数主键写入测试修正了模拟页锁的方式。该测试在上一版和新版都会先持有真正与服务端冲突的锁，再分别验证需要等待的扫描，以及能绕过无关页的编号范围更新。 [整数主键协议测试](../tests/integer_index_write_protocol_e2e_test.py) · [非日志表恢复](../tests/unlogged_sigkill_recovery_test.cpp)

本次构建 SHA-256 为 `1fbc3401620ddcd461d05539bb53e868e2de66c7093e92813eee17c772093717`。 [性能报告](performance-report-2026-10-30.md#wal-relation-metadata-cost-20261127)

<a id="page-and-wal-checksums-20261127"></a>
## 2026-11-27 · 数据页与写入日志保留原校验值

用逐字节计算直接对照数据页的 Fletcher-16 校验值，覆盖空输入、未对齐输入、分段边界、全长数据页和更长的输入。用旧算法生成过校验值的页可以验证通过，验证过程不会改写数据。修改尾部字节时校验失败，原有的零值编码规则仍通过回归。原生日志测试逐条以原算法核对从日志文件读回的页镜像、索引记录和提交记录。 [数据页测试](../tests/checksum_test.cpp) · [日志测试](../tests/wal_basic_test.cpp)

在 tmpfs 和 ext4 上分别运行离线校验、页内整理、按编号范围修改、整数 `COPY` 和 `VACUUM` 协议回归。离线测试使用自行构造的旧页和损坏数据，检查报告和错误退出。额外通过 12 个协议测试入口和 11 个 C++ 测试入口，覆盖日志写入故障、表身份标记和分配器空闲链。其中 CRC32C 专项通过 44,392 项检查，逐项对照查表和硬件指令的结果。 [离线校验](../tests/checksum_verification_e2e_test.py) · [日志故障](../tests/wal_append_failure_test.cpp) · [CRC32C 测试](../tests/index_checksum_dispatch_test.cpp)

每种文件系统上用新版打开上一版数据库，再核对提交后强制终止、未提交的数据页已写回后强制终止、以及撤销到保存点后提交的重启结果。反向再用上一版恢复新版留下的已提交和未提交写入。所有 12 个场景逐行核对数据和文件边界。实际断电待验证。

本次构建 SHA-256 为 `f491261f27836827686b602976fb38234f6734f9d3ac70579e8d4baee5e11857`。 [性能报告](performance-report-2026-10-30.md#page-and-wal-checksum-cost-20261127)

<a id="observed-heap-space-20261127"></a>
## 2026-11-27 · 没有整块空页时减少查找开销

专项在无回收页的表中分批插入 256 行，每行 1,700 字节文本，占用 64 页。上一版另插入一行时发出 72 次缓冲区请求。新版要求新增行和新增行版本均少于 64 次。更新放在独立事务中，以测量找写入位置的开销。回滚更新后逐行核对数据。 [协议回归](../tests/vacuum_relation_options_protocol_e2e_test.py)

另一组用例清零已关闭测试库的空闲空间提示。重启后，插入仍会找到表开头可用的空间，文件保持三个数据页。原生回归检查分组边界、失效后的未知页、更新及回收改变可用空间时的刷新。 [原生回归](../tests/page_allocator_free_idempotence_test.cpp)

在 tmpfs 与 ext4 上分别通过专项协议和八组并发插入与更新。两种文件系统各验证四种恢复场景，覆盖打开上一版文件、提交后强制终止、未提交的数据页写回后强制终止，以及撤销到保存点后提交。逐行核对数据，检查文件增长范围，并对撤销的写入执行重试。实际断电待验证。

另有 17 个相关协议测试入口和 11 个 C++ 测试入口通过，包括分区写入、非日志表恢复、两阶段事务以及注入日志写入故障的用例。分配器测试的 201 个场景共通过 815 项检查。

本次构建 SHA-256 为 `8af2f40035c3f598107851989d0ad6886d23941adbeb121c69d28edc26b26959`。 [性能报告](performance-report-2026-10-30.md#observed-heap-space-cost-20261127)

<a id="direct-reclaimed-page-write-20261127"></a>
## 2026-11-27 · 大表写入直接取用回收页

专项在同一张表中插入 256 行，每行带 1,700 字节文本，共占用前 64 页。再插入一行后回滚，`VACUUM` 使最后一页进入空闲链。分别执行插入和更新，读取 `SHOW STATUS` 中缓冲区命中与未命中的增量。上一版仅插入就发出 71 次请求。本次回归要求两种操作都少于 64 次，回滚后逐行核对原数据。随后将一行缩短，验证现有页有空间时可以继续使用，回收页仍在清单里。 [协议回归](../tests/vacuum_relation_options_protocol_e2e_test.py)

原生回归覆盖没有回收页时试取操作保持文件页数，并检查一个线程持有空页时，另一个线程的试取既不能领取同一页，也不会扩展文件。 [分配器回归](../tests/page_allocator_free_idempotence_test.cpp)

专项协议在 ext4 和 tmpfs 上通过。每种文件系统各运行八组并发插入与更新，核对两个会话的提交结果、空闲链和文件长度。另在两种文件系统各验证上一版留下的有效空闲链、已提交后强制终止、未提交写回后强制终止，以及回滚到保存点后重启。恢复后逐行检查，撤销写入的场景再写入空页。实际断电待验证。

另通过 17 个相关协议测试入口和 8 个 C++ 测试入口。向写入日志注入故障后，已保留的原数据和主键索引仍可读，解除故障后可以在同一文件范围内重试更新。 [写入日志故障测试](../tests/update_wal_failure_test.cpp)

本次构建 SHA-256 为 `bf3944ed53dfedc6f2ec07a881d927cc2761057a7d60a402e9fdc82b94e69a5f`。 [性能报告](performance-report-2026-10-30.md#direct-reclaimed-page-cost-20261127)

<a id="heap-page-reclaim-20261127"></a>
## 2026-11-27 · 插入和更新复用清理出来的空页

在上一版中，先插入四条各含 1,700 字节文本的记录，再插入一行并回滚。执行 `VACUUM` 后第二页加入空闲链。随后普通插入或更新仍将第二页当作常规写入目标，写入后该页留在空闲链上。两种操作重启前都能读取数据，正常重启后扫描该表都报 `58030`。真实 PostgreSQL 18.6 的两组对应 SQL 返回预期行。原混合更新测试中的 `22023` 也追踪到同一问题，分配器从空闲链取到已被写满的页。

协议回归在 tmpfs 和 ext4 通过。两个空页经过插入或更新后只从空闲链移除一个，并验证行值和强制终止后的恢复。分配器原生回归在 200 组情形中通过 804 项检查，包括另一线程不能重用或回收已预留的页，释放预留后可继续写。另有 13 个相关协议测试入口和 5 个 C++ 测试入口通过。 [协议回归](../tests/vacuum_relation_options_protocol_e2e_test.py) · [原生回归](../tests/page_allocator_free_idempotence_test.cpp)

在两种文件系统上各重启四个独立测试库。覆盖上一版留下的有效空闲链、写入提交后强制终止、尚未提交但数据页已写回后强制终止，以及撤销到保存点后提交再终止。重启后逐行核对并继续写入。新版跑完 225 笔混合事务，旧版对照仍复现 `22023`。上一版已损坏的空闲链仍会被拒绝。实际断电待验证。

本次构建 SHA-256 为 `fe3f9450b8c8f63115fc744c3fe49fc8d625495fd407d269b24eef2cf06f0fe6`。 [性能报告](performance-report-2026-10-30.md#heap-page-reclaim-cost-20261127)

<a id="heap-range-mutations-20261126"></a>
## 2026-11-26 · 扫描表时按编号筛选待更新或删除的记录

专项协议回归在 tmpfs、ext4 和 PostgreSQL 18.6 上通过。项目检查了事务先移动主键后按新编号更新和删除、可重复读事务看不到其他连接后来移入范围的记录、工作内存为 64 KiB 时更新 800 行，以及包含 NULL 筛选和有符号 64 位整数两端的删除。回退操作每次扫表一次，检查 3,063 或 3,064 条可见记录，小表检查 4 条，索引读取计数均为零。扫描时序列只推进了四次。项目还检查了除法写在编号筛选之前时，范围外记录引起的除零仍报 `22012`。 [协议回归](../tests/primary_key_range_mutation_protocol_e2e_test.py)

在每笔事务先写一行，再运行带范围和附加条件的更新或删除。用简单和扩展查询协议，将 60 条语句的返回数据、列名和类型、命令标签及消息顺序，与上一版和 PostgreSQL 18.6 逐条核对。三者结果一致，每次回滚后原表仍有 512 行。另有 14 个相关协议测试入口和 5 个 C++ 测试入口通过。

在 ext4 和 tmpfs 各完成四个强制终止和重启场景。用新版打开上一版数据文件，并检查同一事务先写一行、再移动四笔主键并删除四笔记录之后，已提交、未提交及撤销到保存点的结果。重启后重新执行一次先写入再按范围更新。实际断电待验证。

单独复查在 tmpfs 上复用同一份数据并反复交替执行五种操作。新版和一组旧版都在第 3 轮第 7 次循环收到 `22023`，另一组同样的旧版完成了 5 轮。只反复执行先写入再更新、随后回滚时，旧版、新版和 PostgreSQL 各通过 100 次。后续已定位并修复混合操作中的错误。 [空闲页复用测试](#heap-page-reclaim-20261127)

本次构建 SHA-256 为 `ca5352c06bf19dce1491bfebf4506a8b00cbe51cb1d0c9bff95fc56ac27d26f6`。 [性能报告](performance-report-2026-10-30.md#heap-range-mutation-cost-20261126)

<a id="filtered-key-mutations-20261126"></a>
## 2026-11-26 · 按编号和附加条件更新或删除

用简单和扩展查询协议，与 PostgreSQL 18.6 核对整数筛选、文本等值、NULL、两段范围及没有主键条件的 `OR` 分支。项目的读取计数证明，多组测试先按索引取 8 行，再修改或删除其中 4 行。有一组取 4 行、最后修改零行。没有主键条件可以缩小整个查询的用例仍走表扫描。 [协议回归](../tests/primary_key_range_mutation_protocol_e2e_test.py)

带 `nextval` 的受测筛选只在四笔候选记录上调用序列，值推进到 4。范围内的除零仍报 `22012`。项目还有单独的求值顺序回归，主键筛选写在可能除零的表达式之后时，保留原有错误行为。另对照两版和 PostgreSQL 18.6 的 60 条更新或删除，逐条核对返回值、列类型、消息顺序和命令标签。每次回滚并在结尾确认原表仍有 512 行。

13 个协议测试入口和 5 个 C++ 测试入口通过。ext4 和 tmpfs 上各验证了上一版数据文件、带筛选的已提交与未提交写入，以及撤销到保存点后提交的重启恢复。实际断电待验证。

本次构建 SHA-256 为 `3b74db0ad85f56d490cba70ce743c42d4e33ce791caad2f5b050ac0593790bba`。 [性能报告](performance-report-2026-10-30.md#filtered-key-mutation-cost-20261126)

<a id="key-range-mutations-20261126"></a>
## 2026-11-26 · 按主键范围更新和删除

用同一组 SQL 在本项目和 PostgreSQL 18.6 更新及删除 3,072 行表中的数段记录。覆盖 `BETWEEN`、严格和包含边界的比较、反向条件、`BETWEEN SYMMETRIC`、多个相交或分开的范围，以及找不到匹配或含 NULL 的范围。核对受影响的主键和命令标签。项目额外检查索引查找次数和实际取行数，重叠范围中的行只修改一次。 [协议回归](../tests/primary_key_range_mutation_protocol_e2e_test.py)

发生检查约束错误时核对整条更新回滚。同一事务先移动主键、再按新范围更新时，扫描能够读取本事务的改动。可重复读事务不会修改另一连接刚移入范围的记录。可串行化事务和 `64kB` 工作内存下的 800 行更新验证了扫描回退。13 个协议测试入口和 5 个 C++ 测试入口通过。

在 ext4 和 tmpfs 各检查四种强制终止与重启场景。覆盖上一版文件、已提交和未提交的批量主键移动及删除，并检查撤销到保存点后提交。重启后读取原范围和新范围，再按主键范围更新并读回。实际断电待验证。

本次构建的 SHA-256 为 `d1f5138a1d8a98c1d20af71d42b09ca1cc2923868ffb4bc1db1f30ae855c0074`。 [性能报告](performance-report-2026-10-30.md#key-range-mutation-cost-20261126)

<a id="bound-column-metadata-20261126"></a>
## 2026-11-26 · 复用查询已确定的列信息

新增回归先建表并删除居中的一列，再用视图和 `WITH` 展开 `*`。PostgreSQL 18.6 和本次构建都按原来的排列返回剩余两列，二进制结果中包含预期的字符串和 NULL，列说明保留视图的实际来源及 `varchar(8)` 的长度限制。原有回归还覆盖返回零行、计算列无来源及序列在执行前不取值。 [视图协议回归](../tests/indexed_view_reads_protocol_e2e_test.py)

另有 72 个文本或二进制协议场景，覆盖有无参数、引用同一 `WITH` 两次、普通及指定物化方式的 `WITH`、派生查询、NULL、可变长字符、数组、定点小数和日期。两版的消息顺序、列说明、行字节及命令标签均相同，72 项都与 PostgreSQL 18.6 一致。来源视图编号用各数据库的实际编号核对。

19 个协议测试入口和 5 个 C++ 测试入口通过，涵盖临时表删列、数组长度修饰、目录快照、主键查询和事务读取。 [临时表目录回归](../tests/temp_alter_column_catalog_protocol_e2e_test.py) · [目录快照回归](../tests/catalog_snapshot_test.cpp)

ext4 和 tmpfs 分别测试上一版数据文件、已提交和未提交更新三种强制终止及重启场景。重启后核对查询结果、来源和类型。实际断电待验证。

本次构建的 SHA-256 为 `80041588469e7dd75617d0456c5d7a725622e08968c5d470a7260449270296f7`。 [性能报告](performance-report-2026-10-30.md#bound-column-metadata-cost-20261126)

<a id="nested-view-columns-20261126"></a>
## 2026-11-26 · 客户端获取多层视图的列说明

上一版在五条受测的多层视图查询中发出 `NoData`，其中有重复使用同一个 `WITH`、把视图放进子查询、使用两级 `WITH` 改列名、查询明确返回零行以及视图带序列调用。用 PostgreSQL 18.6 对照，新版的 `Describe` 返回列名、类型、来源视图编号、列号和长度限制。来源编号按各自数据库的实际视图校验。计算列的来源编号为零。新增回归还核对整数和字符串的二进制字节、空结果、命令标签与消息顺序。 [协议回归](../tests/indexed_view_reads_protocol_e2e_test.py)

仅发送 `Describe` 后，序列值仍为 102。执行查询时只取得 103 和 104，再用这两行完成自连接。实际 psql 18.6 的 `\gdesc` 在上一版报告没有结果列，新版显示两列 `integer` 和一列 `character varying(8)`。

16 个协议测试入口通过。另有两组既有差异，派生 `WITH` 的 139 项有 96 项与参考预期不同，窗口 `WITH` 的 747 项有 29 项不同。逐条比较两版记录，两组各自的全部结果相同。相邻视图功能的 756 条结果有 754 条与 PostgreSQL 一致，另外两条仍是既有的 `SET search_path TO public` 参数状态消息差异。 [派生 WITH 测试](../tests/derived_with_dispatch_protocol_e2e_test.py) · [窗口 WITH 测试](../tests/cte_window_owner_protocol_e2e_test.py)

ext4 和 tmpfs 各检查了上一版数据文件、已提交更新和未提交更新三种强制终止与重启场景。重启后同时核对列的来源和类型、查询结果和提交可见性。实际断电待验证。

本次构建的 SHA-256 为 `c495a25a0804472b227c6fdc7b20bd3ffae9e5d5a84c20a1b4c94975eca32370`。 [性能报告](performance-report-2026-10-30.md#nested-view-column-cost-20261126)

<a id="forward-view-inputs-20261126"></a>
## 2026-11-26 · 多层视图读过的行直接交给上一层

用涉及计算的筛选条件触发表扫描，确认底表扫描了全部 3,072 行。执行计划中的三个 `View Scan` 和已经打开的下层数据源都报告 `retainedInputRows=0`。左连接仍可用同一条右侧记录匹配两条左侧记录，无匹配时补 NULL。用 `WITH ... AS MATERIALIZED` 将同一组结果用两次，验证结果和命令标签；简单协议另核对列名与类型。 [协议回归](../tests/indexed_view_reads_protocol_e2e_test.py)

带序列调用的视图在 `LIMIT 0` 时不取新值，在 `LIMIT 2` 时取两个值。把一次取出的两条记录通过 `WITH` 保存并在连接两侧使用时，序列只推进两次。用 PostgreSQL 18.6 跑过这组用例。当时测到扩展协议的 `WITH` 自连接缺少列说明，已在后续构建修复。 [后续验证](#nested-view-columns-20261126)

另外对照了 56 条范围查询，两版均与 PostgreSQL 18.6 一致。比较完整行值、列名、类型、命令标签和协议消息顺序。相邻视图功能的 756 条协议结果有 754 条一致，余下两条是既有的 `SET search_path TO public` 参数状态消息差异。12 个协议入口和 5 个 C++ 入口通过。

在 ext4 和 tmpfs 各做了四次强制终止和重启，覆盖上一版文件、已提交和未提交的主键修改，以及回滚到保存点后提交。每次重启均核对宽范围和分段范围的查询结果、实际读取量和后续更新。实际断电待验证。

本次构建的 SHA-256 为 `4cec1bece5c10cfabb828e81f8d9a883967b87f39d4fcbb35dcc012661e8d46f`。 [性能报告](performance-report-2026-10-30.md#forward-view-input-cost-20261126)

<a id="view-wide-key-ranges-20261126"></a>
## 2026-11-26 · 按实际页数和内存选择范围扫描

直接查表的用例验证了 256、257 和 513 条候选行的边界。视图用例验证了 524 条分布在两个范围的候选行，以及 1,024 条连续候选行。测试比较完整结果、执行计划、索引实际取行数，以及无 `ORDER BY` 时索引和表扫描返回的前几行。覆盖过半数据页时回退。将 `work_mem` 设为 `64kB` 后，分别用候选行过多和实际取出的长文本过大触发回退，两个结果都与正常设置一致。另一连接将主键移出宽范围后，可重复读事务仍通过表扫描看到旧行。提交后，同一查询改用索引并读到 1,023 条候选行。 [视图协议回归](../tests/indexed_view_reads_protocol_e2e_test.py) · [直接查表协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

用 PostgreSQL 18.6 对照了 56 条查询，覆盖宽范围、两段范围、排除区间、倒序和分页。两版均验证了完整行值、列名、类型、命令标签和协议消息顺序。视图相邻功能的 756 条结果有 754 条一致，另两条是既有的 `SET search_path TO public` 参数状态消息差异。12 个协议入口和 5 个 C++ 入口通过，涵盖损坏或缺失索引的既有回归。 [索引结构测试](../tests/bptree_topology_corruption_test.cpp)

ext4 和 tmpfs 分别做了四次强制终止和重启。覆盖上一版保存的数据、已提交的主键移动、未提交的主键移动和保存点撤销后提交。每次重启都核对宽范围和两段范围的结果、索引取行数，以及后续更新。实际断电待验证。

本次构建的 SHA-256 为 `b622ff27bc4f3ccd10c0d84fd7c99986cce494a0bd32a7e435df86037c96872b`。 [性能报告](performance-report-2026-10-30.md#view-wide-key-range-cost-20261126)

<a id="view-primary-key-ranges-20261126"></a>
## 2026-11-26 · 通过普通视图读取编号范围

协议回归在原表插入 2,048 行，特意打乱前几行的存放顺序。三层视图分别改列名、添加筛选和展开 `*`。查询覆盖左右边界交换、`BETWEEN SYMMETRIC`、`NOT BETWEEN`、多段 `OR`、其他列的筛选和 NULL。复用同一条准备语句，绑定不同的范围，用二进制格式核对整数结果和命令标签。 [协议回归](../tests/indexed_view_reads_protocol_e2e_test.py)

执行计划检查读取的索引项和底表行数。视图最内层的条件与外层查询共同把原表读取范围收窄。倒序分页先应用视图筛选再选取两条记录。省略 `ORDER BY` 时，用打乱的存放顺序验证索引与回退扫描选出相同的 `LIMIT` 结果。超出候选数上限时保留全部正确结果。可重复读事务在另一连接把主键改到区间外之后仍读到旧行。可串行化事务使用表扫描。

另对照了 104 条带排序和分页的范围查询，上一版和本次构建均与 PostgreSQL 18.6 一致。比较了完整行值、列名、类型长度和修饰符、命令标签及协议消息顺序。相邻视图读写的 756 条结果有 754 条一致，余下两条仍是已知的 `SET search_path TO public` 参数状态消息差异。12 个协议和 5 个 C++ 测试入口通过。

ext4 和 tmpfs 各通过四次强制终止和重启。覆盖读取上一版生成的视图、主键移动已提交或未提交，以及撤销到保存点后提交。重启后查询旧范围、新范围及两段合并范围，再检查索引读取行数和后续更新。实际断电待验证。

本次构建 SHA-256 为 `33829ebdde1ccd262a858ad5c55bef1338bfc6117af03c95e2de24110ef39b6d`。 [性能报告](performance-report-2026-10-30.md#view-primary-key-range-cost-20261126)

<a id="indexed-view-reads-20261126"></a>
## 2026-11-26 · 通过普通视图使用底表主键索引

回归覆盖单层及多层视图、主键列别名、条件左右交换、多个筛选条件、整数边界和空值。主键命中但未通过视图筛选时返回零行。改动底表列名和视图列名后，查询仍找到原表列。PostgreSQL 18.6 对受测查询使用底表主键索引。简单协议核对行值、列名、类型、命令标签及错误码。扩展协议核对二进制参数和结果的实际字节，包括含空元素的整数数组、NULL 数组和零行结果。 [协议回归](../tests/indexed_view_reads_protocol_e2e_test.py)

执行计划检查底表实际取行数。三层视图命中主键时取一行，主键不存在时取零行。受测的限行、含计算列和用 `OR` 查两个编号的查询保留原有处理方式。可重复读事务在另一连接修改主键后，仍看到旧编号和旧值。可串行化事务走表扫描，能读取自己尚未提交的修改，并在回滚后读回原值。普通 `EXPLAIN` 在切换模式后显示实际选中的同名视图及索引计划。

相邻功能通过 12 个协议回归入口和 5 个 C++ 回归入口。另对照了普通视图的读写、连接、搜索路径、来源身份、改名、写入检查和计算列的 756 条协议结果，754 条匹配。余下两条是既有的 `SET search_path TO public` 参数状态消息差异。采用文本与二进制参数分别执行带 `EXPLAIN ANALYZE` 的查询，覆盖命中、查不到和 NULL。命中时用索引取一行，查不到时用索引取零行，NULL 参数沿用原路径。 [视图读写对照 SQL](../tests/compat/cases/view_read_and_empty_writes.sql)

在 ext4 和 tmpfs 各做了四次强制终止与重启，覆盖上一版的视图文件、已提交与未提交的主键修改，以及撤销到保存点后提交。重启后核对旧键、新键、视图筛选和索引取行数，再更新一条记录并通过视图读回。实际断电待验证。

构建程序 SHA-256 为 `6a8cdbd9d04b2273c11e859856accd6067e8bf66ca1e99371cbbc49723dfb197`。 [性能报告](performance-report-2026-10-30.md#indexed-view-read-cost-20261126)

<a id="view-read-and-empty-writes-20261126"></a>
## 2026-11-26 · 普通视图读取和零行写入

用简单查询和扩展查询协议各对照 PostgreSQL 18.6 的 57 条语句。114 条结果均一致，包括列名、类型和类型修饰符、空值、数组值、命令标签、错误码和协议消息顺序。覆盖嵌套视图、排序和分页、带排序的 `SUM`、带参数的 `PREPARE` 与 `EXECUTE`、只读事务、保存点和筛选条件中的序列调用。上一版两种协议分别通过 56 条和 55 条，差异来自 `LIMIT 0` 多执行一次序列调用，以及扩展协议 `EXECUTE` 缺少列说明。既有视图用例 642 条中有 640 条匹配，余下两条都是上一版已有的 `SET search_path TO public` 参数状态消息差异。关系编号未参与这组比较。 [对照 SQL](../tests/compat/cases/view_read_and_empty_writes.sql)

重读普通视图时，表清单的文件编号和修改时间保持原样。旧版运行同一检查会换掉表清单文件。另测了一个目前无法绑定结果列的带排序 `string_agg` 查询。旧版执行简单查询时进程退出，新版返回 `0A000`，同连接可以继续执行 `SELECT 1`。 [视图协议回归](../tests/view_replacement_contract_protocol_e2e_test.py)

3 条参数查询逐字节对照 PostgreSQL 18.6 的二进制结果，覆盖含空元素的整数数组、NULL 数组和零行。普通视图读取时从实际表行保留数组元素和维度，避免由结果显示文本猜测二进制值。

C++ 回归在每次零行更新或删除中检查全部候选行和空结果，然后记录实际 WAL 位置、提交状态文件内容和真实磁盘同步。旧版每次追加 48 字节并在提交时同步三次。新版两次提交均未追加 WAL，也未修改状态文件，同步次数为零。筛选条件修改序列时仍写入提交记录并同步。真实更新、外键动作、旧快照、分区和两阶段提交的相关用例也通过。本轮共通过 6 个 C++ 和 8 个协议测试入口。 [提交回归](../tests/read_transaction_publication_test.cpp)

ext4 和内存盘各做了五次强制终止和重启，覆盖零行更新删除、上一版的视图文件、已提交与未提交的其他表行，以及零行删除中实际增加的序列值。恢复后检查视图输出、主键读取、序列下一值和随后成功的更新。实际断电待验证。

构建程序 SHA-256 为 `88db01c6819635321c09b2bf548480464983955f494aab45bf34e5d5e4a02bd3`。 [性能报告](performance-report-2026-10-30.md#view-read-and-empty-write-cost-20261126)

<a id="computed-view-writes-20261126"></a>
## 2026-11-26 · 写入时使用视图的计算列

简单和扩展查询协议分别对照 PostgreSQL 18.6 的 63 条语句。本次构建两种协议均通过 63 条，上一版分别通过 28 条和 27 条。覆盖多层视图、只含计算列的视图、写入检查、相关子查询、准备语句、`WITH`、`UPDATE FROM` 和 `DELETE USING`。比较完整行值与空值、列名、类型编号、类型长度、类型修饰符、错误码、命令标签和协议消息顺序。列所在关系的编号随建库而变，未参与这组比较。另有 6 项带参数或二进制结果的对照通过，含整数数组的实际输出字节。 [对照 SQL](../tests/compat/cases/computed_view_writes.sql)

未用到的计算列不会消耗序列值。多次引用产生序列值的表达式会分别计算。通过两个别名引用同一个独立子查询时，每个别名各自保留一次查询结果。缺少对应的 `OLD` 或 `NEW` 行时，常量、`coalesce` 和序列也返回空值。扩展协议在执行前即可得到相关子查询和带写入的 `WITH` 的结果列，单独运行 Describe 时底表数据未改动。 [协议回归](../tests/writable_view_projection_protocol_e2e_test.py)

既有视图用例的 654 条对照中有 649 条逐项匹配。其余 5 条是错误的视图选项语法。该项目在执行时返回错误，PostgreSQL 在解析时返回同样的错误码。上一版已有相同的 5 处差异。另有 7 个协议及 7 个 C++ 测试入口通过。临时排序回归核对了写入和读取排序快照时不会提前计算视图列。 [临时排序测试](../tests/generated_context_spill_validation_test.cpp)

ext4 和内存盘上分别通过四种重启场景。覆盖多行更新返回结果时除以零、保存点后撤销但尚未提交、提交保存点前的有效修改，以及直接使用上一版保存的视图定义。重启后核对底表行、主键查询和再一次通过嵌套视图写入。实际断电待验证。

构建程序 SHA-256 为 `142b5fed9607240b1ab06cd289ac63f31d56ab5796c1d87901c412fb94c52a8d`。 [性能报告](performance-report-2026-10-30.md#computed-view-write-cost-20261126)

<a id="read-only-view-writes-20261126"></a>
## 2026-11-26 · 只读视图拒绝写入

两种查询协议各对照 PostgreSQL 18.6 的 94 条专项响应，结果、列类型、命令标签及只读报错一致。上一版的简单协议通过 39 条。覆盖汇总、去重、窗口函数、生成多行的函数、连接、限行、`WITH`、集合操作和常量视图。另核对已有视图写入和检查选项的 466 条响应，全部一致。 [对照 SQL](../tests/compat/cases/read_only_view_writes.sql)

协议回归逐字节检查底表数据文件，确认被拒绝的命令没有改动它，也没有消耗序列值。有匹配的 `INSTEAD OF INSERT` 触发器时，直接插入仍由触发器处理。已准备的写入在视图变为只读后会被拒绝，保存点前的有效写入仍可提交。共通过十一个协议测试入口和六个 C++ 测试入口。 [协议回归](../tests/read_only_view_writes_protocol_e2e_test.py)

ext4 和内存盘各验证四种重启场景，覆盖单独拒绝、未提交的其他写入、已提交的其他写入和读取上一版留下的视图定义。重启后核对底表行、主键查找以及汇总结果。实际断电待验证。

构建程序 SHA-256 为 `e8e9dff52d54dc7ab4ab0b176981ce39fdfff2c070b05147104fb68015828301`。这一版支持向带计算列的视图插入并只为表列赋值。计算列的筛选和结果返回已在后续构建中加入。 [性能报告](performance-report-2026-10-30.md#read-only-view-write-cost-20261126) · [计算列测试](#computed-view-writes-20261126)

<a id="alter-view-check-option-20261126"></a>
## 2026-11-26 · 修改视图的检查选项

用简单和扩展查询协议各对照 PostgreSQL 18.6 的 91 条响应。覆盖创建、替换、打开、切换、关闭、错误选项和只读视图，核对多层视图写入、两级保存点、错误代码和结果列。新版 182 条全部一致，上一版每种协议各相同 25 条。已有写入检查的 194 条对照也通过。 [对照 SQL](../tests/compat/cases/view_check_option_ddl.sql)

单独改设置时，验证目标文件之外的视图、依赖、注释和关系目录保持原样。在库里放一个整库备份无法复制的临时管道文件，单独修改检查仍成功。回归同时覆盖旧格式定义、视图所有者权限、重复使用已命名的协议请求以及保存点回滚。共通过 8 个协议测试入口、6 个 C++ 测试入口。 [协议回归](../tests/alter_view_check_option_protocol_e2e_test.py)

在 ext4 和内存盘各做七个场景。强制终止进程的时机包括替换定义文件前、替换后但提交前、显式事务尚未提交、提交开启检查后、提交关闭检查后。另模拟替换文件和同步目录分别返回 I/O 错误，核对失败响应和进程重启。十四种组合均验证了旧值或已提交值、视图编号、列注释、依赖和写入规则。实际断电待验证。

构建程序的 SHA-256 为 `a7278bff1c31edbb931899eed429938392272be42c2b27a37eefa7bf9b0580cd`。当时的回归覆盖通过扩展协议准备并重用语句。后续版本补上了受测普通视图的 SQL `PREPARE` 和 `EXECUTE`，`pg_class.reloptions` 仍缺少值支持。 [性能报告](performance-report-2026-10-30.md#alter-view-check-option-cost-20261126) · [准备语句回归](#read-only-view-writes-20261126)

<a id="same-page-update-undo-20261126"></a>
## 2026-11-26 · 撤销更新后恢复原值和索引

用真实行位置验证新旧行在同一页和不同页的两种情况。重复撤销到同一个保存点，检查旧值和原主键、新主键不可见，以及新版本占用的位置已释放。共通过六个 C++ 用例，覆盖并发快照、索引、外置长字段、保存点、待完成的回滚、两阶段提交和日志恢复。视图写入检查用两种查询协议各对照 PostgreSQL 18.6 的 97 条响应，全部一致。旧格式视图定义的协议回归也通过。 [行位置与写入失败](../tests/rollback_update_page_failure_test.cpp) · [并发和索引](../tests/mvcc_update_test.cpp) · [视图对照 SQL](../tests/compat/cases/view_check_option.sql)

在 ext4 和内存盘上分别拦截合并后的数据页写入。覆盖写入前终止、写入后同步前终止、同步返回错误后再次执行 `ROLLBACK`。重启后检查原值、原主键和新主键能否复用。两种文件系统也重跑了被拒绝的多行插入、未提交的检查写入和已提交的检查写入，共十二种文件系统与场景组合通过。实际断电待验证。

CMake 构建的程序 SHA-256 为 `441582187bb4367cad38a2bdd8ef7800f93d2a43295669dcdca39da37244051a`。 [性能报告](performance-report-2026-10-30.md#same-page-update-undo-cost-20261126)

<a id="view-check-option-20261126"></a>
## 2026-11-26 · 写入视图时检查新行

用两种协议对照 PostgreSQL 18.6，覆盖列改名、列位置转换、表默认值、存储生成列、相关子查询、`INSERT … SELECT`、`UPDATE … FROM` 及多行失败后的保存点。检查为假或空值时比较 `44000` 和报错中的视图名。底表的唯一约束和 `CHECK` 约束仍优先返回原有错误。包含 `LOCAL` 和 `CASCADED` 的两层及三层视图，核对先检查内层以及无条件的一层也能传递级联检查。 [对照 SQL](../tests/compat/cases/view_check_option.sql)

两种协议各 97 条专项结果全部与 PostgreSQL 18.6 一致，上一版各有 54 处差异。另一个单表测试复现了旧版多行插入只检查第一行的问题。相邻视图用例的 416 条协议结果全部一致。9 个独立协议用例和 3 个 C++ 用例通过。

旧格式回归读入缺少分隔行的历史定义，核对查询、插入、写入失败和定义文件内容。C++ 回归检查存储层收到经过默认值和 `BEFORE` 触发器处理的新行，拒绝的行不会进入 `AFTER` 触发器。 [旧格式回归](../tests/view_check_option_protocol_e2e_test.py) · [触发器回归](../tests/before_trigger_test.cpp)

在内存盘和 ext4 上分别强制终止进程，覆盖被拒绝的多行插入、通过检查但尚未提交的写入、提交后的写入。重启后检查底表、视图和主键复用，六种场景结果符合预期。实际断电待验证。CMake 构建的程序 SHA-256 为 `02883ca18e97ae027e75e5ddede74600ec21dc50acb78078e4f06dd950648483`。 [性能报告](performance-report-2026-10-30.md#view-check-option-cost-20261126)

<a id="alter-view-rename-column-20261126"></a>
## 2026-11-26 · 给普通视图改列名

把视图的 `qty` 改成底表另一列的名字 `amount`。直接查询得到新列名，插入和更新仍写入底表的 `qty`。依赖视图保留原有列名和连接键，覆盖派生表、`WITH`、`LEFT JOIN USING`、`NATURAL JOIN` 和两层视图。另检查带引号的大写名称、缺失视图提示、重名、语法错误和回滚到保存点。与 PostgreSQL 18.6 对照简单和扩展查询各 66 条语句，本次构建的值、列名、类型、错误码、命令标签和事务状态全部一致。上一版每种协议有 24 处差异。 [对照 SQL](../tests/compat/cases/rename_view_column.sql)

协议回归确认列注释和视图编号保持原样，所有者有模式的 `USAGE` 权限即可改名，其他用户会收到权限错误。整库备份无法复制一个临时管道文件时，单独执行的列改名仍成功。列改名后，触发器入口拒绝引用旧列名的插入，合法写入继续执行原触发器。当时的构建对需要转换列名的 `WITH CHECK OPTION` 插入报 `0A000`。之后的构建已补上该检查。 [协议回归](../tests/alter_view_rename_column_protocol_e2e_test.py) · [新行检查](#view-check-option-20261126)

内存盘和 ext4 分别验证三种情况。第二个依赖视图写入前注入 `EIO`，或在同一位置停止后强制终止进程，都会恢复原列目录和受影响的视图文件。进程停止时列目录和第一个依赖视图已改写，恢复记录只包含三份受影响文件。提交后强制终止，再启动仍能查到新列名和原有注释。实际断电待验证。CMake 构建的程序 SHA-256 为 `4e8cdff60cbd180fe8fda37fdd263884c91f5347c1291d39ba31991fe7e788d9`。 [性能报告](performance-report-2026-10-30.md#alter-view-rename-column-cost-20261126)

已准备且包含 `SELECT *` 的 SQL 语句，在列改名后仍能执行并返回新列名。同一情况下，PostgreSQL 18.6 返回 `0A000`，说明已准备语句的列信息校验仍有差距。显式引用旧列名的两边都返回 `42703`。

另有 9 个相邻协议用例和 6 个 C++ 用例通过。旧的改表列名、改表名、视图绑定和视图写入用例通过两种协议复核，574 条相邻结果均与 PostgreSQL 18.6 一致。

<a id="writable-view-projection-20261126"></a>
## 2026-11-26 · 改表列名后通过原有视图写入

用两个模式中的同名表验证写入目的地。创建视图后把表的 `qty` 改为 `new_qty`，再给另一列取名 `qty`。通过原视图的列名、列顺序和旧别名插入、更新和删除，并核对两张表的实际内容。用例包含多行插入、从查询插入、默认值、`UPDATE FROM`、`DELETE USING`、`RETURNING` 的前后行值、视图过滤条件和保存点。 [对照 SQL](../tests/compat/cases/writable_view_column_projection.sql) · [性能报告](performance-report-2026-10-30.md#writable-view-projection-cost-20261126)

简单查询和扩展查询协议各对照 PostgreSQL 18.6 的 45 条结果，比较值、列名、类型编号、命令标签、错误码和事务状态，本次构建全部一致。上一版分别有 16 和 17 处差异。注册的二进制结果回归检查三条带参数的写入命令，包含更新后的值和返回零行时的列名与类型。13 个相邻协议用例通过，覆盖视图移动、替换、触发器和物化视图的写入拒绝。另对照 610 条相邻结果，609 条一致。模式改名的既有用例中，一次权限错误前发送的列信息仍与参考库不同，两个项目版本都复现了这一差异。 [二进制结果回归](../tests/writable_view_projection_protocol_e2e_test.py)

在内存盘和 ext4 上各启动一个数据库进程。执行三条视图写入语句后，分别在发送 `COMMIT` 前及收到 `COMMIT` 回复后强制终止进程。重启后核对底表的完整内容、视图过滤结果和定义文件。四种场景都能恢复到预期状态。实际断电待验证。CMake 构建的程序 SHA-256 为 `bd01ce8aacbea5a12e60736df8647631fa7c4c1b5714bef2785df03c922f0f3d`。

<a id="rename-view-star-and-join-20261126"></a>
## 2026-11-26 · 表改列名后的星号子查询和连接

对照文件包含两层视图、使用 `SELECT *` 的派生表和公用表表达式、`LEFT JOIN USING`、`NATURAL JOIN`、别名列列表及带模式名的引用。用带空格的列名检查重复改名。即使新列名也出现在 `NATURAL JOIN` 的另一边，结果仍使用原来的连接键。也检查了重名错误、保存点以及列注释。 [对照 SQL](../tests/compat/cases/rename_view_star_and_join_sources.sql) · [性能报告](performance-report-2026-10-30.md#rename-view-star-and-join-cost-20261126)

简单查询和扩展查询协议各执行 57 条语句，114 条结果均与 PostgreSQL 18.6 一致。比较查询值、列名、类型、命令标签、错误码和事务状态。基线每种协议有 13 处差异。三个既有改表和视图依赖用例的 208 条检查也一致。

在内存盘和 ext4 分别让第二个依赖视图的发布遇到 `EIO`，或在同一位置停下进程后强制终止。中断时，底表和第一个视图已经改写。回滚或重启后，按字节恢复了原表定义、目录列信息和视图文件。提交后强制终止，重启仍能通过新列名访问底表，视图继续保留原列名、注释、编号和左连接的空值。实际断电待验证。

CMake 构建的程序 SHA-256 为 `916e2fada912caeeeefc6109f6140f969b1e4a173ef35e17e9823519b0773368`。12 个协议用例及 5 个 C++ 用例通过。

<a id="undo-stage-sync-20261126"></a>
## 2026-11-26 · 将两份恢复文件一起发布

C++ 回归在同步事务信息文件或临时目录时注入 `EIO`，检查建表返回错误，旧表和目录保持原样。重试成功后回滚，仍能读回原有文件。专项测试还核对临时目录只同步一次。 [回归用例](../tests/create_table_undo_ownership_test.cpp) · [性能报告](performance-report-2026-10-30.md#undo-stage-sync-cost-20261126)

内存盘验证了 16 个故障和恢复场景，ext4 验证了 17 个。分别在发布临时目录前，以及发布后、数据库目录同步前强制终止进程。重启能查到原视图和依赖查询，也能重试移动。发布前中断可能留下临时目录，重启会忽略它。发布后中断留下两份完整的恢复文件，ext4 上的旧版 `6df826b4` 也能读取并恢复。实际断电待验证。

CMake 构建的程序 SHA-256 为 `dcc6d5cc9c753df75f399ed2acf72883f5077bf2f852116011ce867cac3aaac1`。16 个协议用例和 9 个 C++ 用例通过，涵盖建表、视图、注释、备份和两阶段提交。另核对 8 个注释、建表和索引的恢复场景，以及与 PostgreSQL 18.6 的 314 条协议对照。

<a id="alter-view-file-undo-20261126"></a>
## 2026-11-26 · 改视图时备份相关文件

在数据库目录放入一个整库备份无法复制的管道文件。旧版单独给视图改名或移动会返回 `58030`，本次构建成功。两项操作均保留列目录文件，改名保留依赖目录文件，移动保留注释目录文件。扩展协议、显式事务和保存点也经过回归验证。 [改名测试](../tests/alter_view_rename_protocol_e2e_test.py) · [移动测试](../tests/alter_view_set_schema_protocol_e2e_test.py)

通过故障注入检查保存备份、写触发器、写依赖目录、写依赖视图时出错。另在依赖视图改写前和提交记录已同步后强制终止进程。分别核对恢复后的原文件内容、文件权限、视图编号、依赖查询、注释和触发器写入。 [性能报告](performance-report-2026-10-30.md#alter-view-file-undo-cost-20261126)

内存盘和 ext4 各执行 11 个恢复场景。提交日志同步失败时报告 `58030`，保留恢复文件，重启后按仍可读的提交记录判定结果。在初始日志完整且只有本次事务涉及恢复目标时，验证了按时间保留或撤销移动。文件校验失败时启动停止，原状态可供检查。旧版 `e550cb42` 能重新打开已提交并清理日志的库，读回原视图编号和依赖查询。实际断电待验证。

CMake 构建的程序 SHA-256 为 `20c0996bbbab58cd84c8c9e96673d67cbde6f726e4d429343ef07d18c2340819`。16 个协议用例、9 个 C++ 用例、208 条依赖相关检查和 8 个注释及建表混合恢复场景通过。用简单和扩展协议各与 PostgreSQL 18.6 对照 65 条改名语句和 92 条移动语句，结果全部一致。

<a id="alter-view-set-schema-20261126"></a>
## 2026-11-26 · 移动普通视图和恢复

用 `ALTER VIEW ... SET SCHEMA` 在同一数据库的用户模式之间移动普通视图。协议回归核对视图及列注释、编号、依赖视图和触发器，确认保存点回滚保留了事务中先前插入的行。再用同名表和新的 `search_path` 检查写入，带 `WITH CHECK OPTION` 的可更新视图仍写入原表。 [协议用例](../tests/alter_view_set_schema_protocol_e2e_test.py)

源视图不存在且使用 `IF EXISTS` 时返回提示。目标模式缺失、同名对象、权限不足和语法错误分别检查。与原模式相同的目标不需要备份。权限通过当前已有的 `ALL` 规则授予 `CREATE`，视图行类型和移入 `pg_catalog` 仍有差距。 `extended` 兼容模式保留指向已有数据库的旧写法，同名模式优先。 [使用手册](MANUAL.md#9-视图与物化视图) · [性能报告](performance-report-2026-10-30.md#alter-view-set-schema-cost-20261126)

与 PostgreSQL 18.6 对照 92 条 SQL，简单和扩展协议各 92 条一致。比较命令标签、事务状态、结果值、列名及类型、错误码和提示信息。另在 `extended` 兼容模式检查了同名模式优先和旧跨库行为。

在内存盘和 ext4 上各验证三种情况。向依赖视图定义的同步操作注入 `EIO` 后可重试。视图文件已移动并保存原表的完整名称时强制终止进程，重启可找回两个原文件及旧目录编号。提交成功后强制终止进程，重启仍能用移动后的名称读取视图、注释和依赖查询。实际断电待验证。

CMake 构建的程序 SHA-256 为 `d5791038e0c0b30663338cca3806313ef35cdefffe28d900c38b89f5c934064b`。13 个协议用例、6 个 C++ 用例，以及三个既有文件中的 208 条 SQL 检查通过。 [改表名](../tests/compat/cases/rename_table_view_sources.sql) · [改模式名](../tests/compat/cases/rename_schema_with_views.sql) · [改列名](../tests/compat/cases/rename_column_dependent_views.sql)

<a id="alter-view-rename-20261126"></a>
## 2026-11-26 · 普通视图改名和恢复

旧版未能为带模式名的视图完成改名。旧版对某些不带模式名的改名返回成功，旧视图的依赖随后报找不到定义，新名字也无法转换成 `regclass`。新版检查目录中目标位置和对象种类。在原有普通视图上保留编号和列号，更新依赖视图的定义。新旧名字的可见性、注释、依赖限制和保存点回滚均经过检查。 [协议用例](../tests/alter_view_rename_protocol_e2e_test.py)

在内存盘和 ext4 上，通过故障注入让依赖视图的新定义写入失败，或让进程停在视图文件已移动、依赖定义尚未发布的位置，再强制终止进程。恢复后读回原视图的定义、注释、编号和依赖视图查询结果。再测试成功提交后强制终止，重启仍可使用新名字。实际断电待验证。 [性能报告](performance-report-2026-10-30.md#alter-view-rename-cost-20261126)

用 PostgreSQL 18.6 对照 65 条语句，简单和扩展协议各运行一轮，核对提示字段、错误码、命令标签、事务状态、查询值和列类型。覆盖模式的使用权限、视图所有权和在模式里创建对象的权限。模式授权使用现有的 `ALL` 模型，独立授予 `CREATE` 仍待实现。协议回归还验证了带引号的视图名、触发器写入、旧视图遗留触发器的隔离，以及与模式权限记录同名的表无法授权改名。

CMake 程序 SHA-256 为 `50ca865a4c462f639d34aa76982a4f77c34d010169f3c9c77dffff01f158f1df`。12 个协议用例和 5 个 C++ 用例通过，另外三个既有文件共 208 条 SQL，分别核对表改名、模式改名和列改名对依赖视图的影响。 [表改名](../tests/compat/cases/rename_table_view_sources.sql) · [模式改名](../tests/compat/cases/rename_schema_with_views.sql) · [列改名](../tests/compat/cases/rename_column_dependent_views.sql)

<a id="transaction-backup-copy-20261126"></a>
## 2026-11-26 · 回滚备份的复制和恢复

C++ 测试向备份中一份文件的同步操作注入 `EIO`。事务继续持有写入前的文件，失败的备份未发布，可在同一事务重试。重试成功后修改一个文件，再回滚事务，确认写回了 131,075 字节的原始内容和原来的文件权限。160 个顶层测试文件包含空文件。用户直接发起备份时的失败重试和旧备份恢复也继续通过。 [备份替换测试](../tests/physical_backup_replacement_test.cpp)

另外模拟了同步时的 `EIO`，以及两个强制终止位置。第一处停在备份文件写入后、同步前，原表未移动，备份未发布。第二处停在改名已移动表文件、尚未写表清单时，外部程序独立核对备份清单的 219 项文件和目录，包括文件大小、SHA-256 和清单是否完整。在内存盘上分别用新版生成、旧版恢复以及旧版生成、新版恢复，均能读回原表及邻表、保留原表编号并重新执行改名。在 ext4 上复核了新版生成、旧版恢复。测试使用进程终止模拟故障，实际断电待验证。

最终 CMake 程序 SHA-256 为 `fbc1975c08658ad9efd9d29570dd2a2c69f8c49d0287bd9cfd18d2dfa67fc7a0`。14 个协议用例和 15 个 C++ 用例通过，覆盖备份、外部表空间、保存点、按时间恢复和不写日志的表。另对照 PostgreSQL 18.6，28 条改表语句通过简单和扩展协议分别核对命令标签、数据值、事务状态及错误码。 [冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#transaction-backup-copy-cost-20261126)


<a id="alter-if-exists-20261126"></a>
## 2026-11-26 · 缺表提示和显式事务内改名

用 PostgreSQL 18.6 对照 28 条 SQL，分别通过简单和扩展协议各执行一轮。核对缺表提示的内容、错误码、命令标签、查询值、列类型和事务状态。覆盖加列、删列、改列名、设置列属性、添加约束、改所有者、模式缺失、无效语法和视图类型错误。上一版在缺表加列时返回 `XX000`。错误消息的实现细节和位置没有逐字节比较。 [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html)

在一份文件无法复制的情况下，缺表提示和重名诊断仍会正常返回。缺表跳过后，另一个连接可以读表。保持另一连接的读事务时，真正改名会按设置的等待时间返回 `55P03`，原事务可回到保存点。已有写入和早先改名保持其原有事务可见性。整个事务回滚后只剩最初的表名和数据。 [协议回归](../tests/alter_table_if_exists_protocol_e2e_test.py)

另在单条改名和同一事务中的第二次改名中，分别模拟移动文件后的发布失败和强制停机。发布失败时保留此前成功的改名和写入，整笔事务回滚会恢复原名并撤销写入。两次停机均由正常服务器从原目录重启后恢复数据。第二次改名中途停机时，确认语句自己的备份仍含第一轮结果，事务的原始备份仍保留最初的表。网络层发生错误时仍可能从用户保存点恢复并刷新其备份。

最终 CMake 程序 SHA-256 为 `5bc26163668cce8f29bc956951fb24a5befb4db1ff9a3502c879818b9dd0fd86`。13 个协议用例和 11 个 C++ 用例通过，覆盖已支持的改表动作、序列、外键、表空间、改名回滚及冷启动。 [冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#alter-if-exists-cost-20261126)

<a id="rename-name-checks-20261126"></a>
## 2026-11-26 · 改表名的错误、提示和回滚

与 PostgreSQL 18.6 对照了 29 条 SQL，核对返回值、列类型、错误码、命令标签、协议消息顺序、事务状态和提示文本。原表不存在时优先报告原表缺失，模式不存在时返回 `3F000`，带 `IF EXISTS` 时返回提示。重名返回 `42P07`，多余参数、带模式的目标名或混入另一项表修改返回 `42601`。旧版曾把多余单词后的改名执行成功，源表缺失且目标名重名时也曾优先报告重名。错误消息中实现相关的文字和位置字段仍有差异。 [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html)

程序面对一份无法写入物理备份的文件时，仍能正常返回缺失提示、重名错误和已有目标路径错误。有效的改名等到备份成功后才写入。模拟在随后移动文件后发布表名清单失败，或在同一位置强制终止进程，均恢复了旧表及原主键数据，并能重试。另验证显式保存点、带双引号的名称、`pg_temp` 临时表与同名永久表，以及临时表改名后继续使用它原有的自增序列。 [协议回归](../tests/alter_table_rename_preflight_protocol_e2e_test.py) · [冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py)

最终 CMake 程序 SHA-256 为 `66dc0a68518fa7268c431732338d3cc359f89018e22a769d0636e238a2aa2274`。13 个定向协议用例和 13 个 C++ 用例覆盖普通改名、外键、序列、回滚、表空间和重启。 [临时序列协议回归](../tests/temp_serial_owned_sequence_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#rename-name-checks-cost-20261126)

<a id="backup-file-sync-20261126"></a>
## 2026-11-26 · 备份同步失败和中途停机

C++ 回归创建 160 个不同大小的文件，向其中一份备份文件的同步操作注入一次 `EIO`。备份报告失败，旧备份保持可用。接着模拟发布目录时的同步失败，旧备份仍可用。重试成功后从新备份恢复，确认恢复了全部 160 个文件及目标表。备份清单和恢复用例也核对了文件丢失、额外文件和内容损坏的拒绝。 [备份替换测试](../tests/physical_backup_replacement_test.cpp) · [清单测试](../tests/physical_backup_manifest_test.cpp)

在改名用的回滚备份和公开备份命令中，分别将进程停在一份文件同步之前，确认还未发布正式备份及清单，再强制终止进程。用原目录重启后能读回原表。系统目录没有列出临时备份，通过 `RESTORE DATABASE` 也会拒绝该路径。改名随后可以重试。上一版和本次构建均通过两种场景。两版都保留了未发布的临时目录，实际断电及自动清理这些目录尚未验证。

本次 CMake 程序的 SHA-256 为 `a3af7f3a6f44da9665ba023b58b7b8ee827eb76bb42365859cf1fe19d61aa001`。13 个 C++ 用例、9 个协议用例通过，包括外部表空间、不写日志的表、按时间恢复及带保存点的改名。在同一程序上，另测试了表文件移动后表名清单发布失败和进程终止，两项均恢复旧表名及原数据。旧版和新版还互相恢复了对方生成的 248 项备份，读回目标表数据和额外空表。 [冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [按时间恢复](../tests/pitr_recovery_test.cpp) · [性能报告](performance-report-2026-10-30.md#backup-file-sync-cost-20261126)

<a id="table-rename-caches-20261126"></a>
## 2026-11-26 · 表改名、回滚和文件移动后的故障

在 PostgreSQL 18.6、上一版和本次构建上执行同一组 SQL。改名前后保持同一个表编号，保存点撤销改名后可用原名读数据。视图和外键继续保护被引用的表，`DROP ... RESTRICT` 均返回 `2BP01`。另测了同名冲突、外键的级联更新、改名之后通过视图读取，以及回退保存点后仍能提交先前写入的邻表数据。另一个对照确认 PostgreSQL 保留并重命名表自己的行类型，两版本项目都在 `pg_class.reltype` 返回 0，`pg_type` 没有对应记录。 [PostgreSQL 改名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L4022-L4102)

在目标数据文件已移动、表名清单还未发布时，分别让清单发布返回一次 `EIO`，以及强制终止数据库进程。写入失败返回已存在的 `XX000` 错误。进程崩溃后用正常服务器重启同一数据目录。两种情况下都核对了原表名清单、目标表数据和主键文件的字节、邻表读取，以及重试改名和更新邻表。旧版在内存文件系统上通过两种核对，新版在内存文件系统和 ext4 上都通过。

本次构建 SHA-256 为 `38656d97afe61a6e5eb456985cc88f9bef9aa9dfd5a7a1c7998b590dd5975e20`。13 个定向协议用例通过，覆盖已提交和未提交改名的重启、临时表、外部表空间、序列、事务锁和保存点。16 个 C++ 用例通过，涵盖改名前后的写入日志身份、旧名重用、外键动作、索引、分区和进程强制退出后的恢复。新增断言检查另一个引擎实例写入的排除约束能随表改名并继续生效。开发中的第一版缓存了旧定义，该断言失败。上一版和本次构建都通过该断言。 [重启回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [日志身份回归](../tests/heap_wal_table_generation_crash_test.cpp) · [表空间回归](../tests/tablespace_protocol_e2e_test.py) · [排除约束回归](../tests/exclude_test.cpp) · [性能报告](performance-report-2026-10-30.md#table-rename-caches-cost-20261126)

<a id="relation-publication-20261126"></a>
## 2026-11-26 · 表定义和依赖记录的保存与恢复

在同一个目录上反复发布，核对已保存的表信息和依赖文件。改名后重新打开目录，检查新名字和原编号。添加再删除依赖关系，两次均从磁盘读回结果。通过同一个借出的表对象连续改两次统计值，确认两次都发布了真实修改。用系统调用拦截检查文件竞争、删除、持久化失败与重试。 [目录回归](../tests/catalog_clean_publication_test.cpp) · [目录竞争回归](../tests/catalog_publication_scan_test.cpp)

在 PostgreSQL 18.6、上一版和本次构建上执行同一组 SQL。检查改名保留编号、保存点撤销改名和数据可读性，以及存在视图或外键时 `DROP ... RESTRICT` 返回 `2BP01`。最后删掉依赖后才可以删除原表。

视图依赖测试原先以旧的列顺序假定第七列是 `relowner`。旧断言在两版各失败一项。以 PostgreSQL 18.6 的实际列号核对后，改为同时断言第六列 `relowner` 和第七列 `relam` 的依赖，两版均通过 242 项检查。 [视图依赖用例](../tests/view_column_dependency_test.cpp) · [PostgreSQL pg_class](https://www.postgresql.org/docs/18/catalog-pg-class.html)

本次构建通过 20 个协议用例和 28 个 C++ 用例，另通过 8 种普通重启、7 种指定时间恢复和两种注释写入故障的结果核对。程序 SHA-256 为 `c26e16daaa4f6bfe7f23b1ca775f344b46963d3e68148864e328848464f60633`。 [性能报告](performance-report-2026-10-30.md#relation-publication-cost-20261126)

<a id="attribute-publication-20261126"></a>
## 2026-11-26 · 列定义保存、事务回滚和旧格式

C++ 用例检查重复开始事务所用的目录文件、通过接口改名、以及同一个已借出的列对象连续两次修改后都能读回新值。在重命名之后模拟目录同步失败，核对重试重新发布文件。带系统调用拦截的目录检查通过 169 项，目标目录写入失败后可以重试开始事务。 [目录用例](../tests/catalog_clean_publication_test.cpp) · [目录检查](../tests/catalog_publication_scan_test.cpp)

在 PostgreSQL 18.6、上一版和本次构建上对照列改名、默认值增删、增加列、删除列和回滚到保存点。比较列定义、默认值标记、事务状态和真实插入值。原生宽度测试的旧断言在两版都要求新建 `TIMETZ` 列为 4 字节，两版各有 1 项失败。将断言更新为实际使用的 12 字节和带时区的存储格式后，两版均通过 115 项，另有存储和范围查询的协议用例通过。 [宽度用例](../tests/physical_attribute_length_test.cpp) · [TIMETZ 存储用例](../tests/timetz_storage_protocol_e2e_test.py)

最终程序通过 19 个协议用例和 24 个 C++ 用例。8 种普通重启、7 种指定时间恢复和两种注释写入故障也通过结果核对。程序 SHA-256 为 `ea90093c31f1d3ac423909410227d80929fd90cd33f5d7bf1ecd4a894827fec9`。 [性能报告](performance-report-2026-10-30.md#attribute-publication-cost-20261126)

<a id="description-publication-20261126"></a>
## 2026-11-26 · 注释复用后的写入、回滚和恢复

连续开始事务或保存目录时，验证已发布注释文件的身份和时间。切换注释内容、删除或调整列号后重新读取磁盘，确认得到新内容。覆盖其他目录实例的更改、文件丢失后修复、加载损坏目录时保留原有内存编辑，以及目录同步失败后重新完成写入。普通 C++ 入口和专门拦截目录同步的入口都执行了测试。普通协议注释用例也在 PostgreSQL 18.6 上执行。 [C++ 目录用例](../tests/catalog_clean_publication_test.cpp) · [协议用例](../tests/object_description_protocol_e2e_test.py)

通过 13 个协议测试和 19 个 C++ 用例。19 个用例包括 17 个常规用例、带系统调用拦截的目录检查、开始事务时的目标目录写入失败重试。目录同步失败场景另以带故障注入的构建运行。8 种普通重启、7 种指定时间恢复及两种写入故障通过各自的结果核对。并发读连接仍需等写入事务结束。程序 SHA-256 为 `f9be16228758db2b92ea266a1c2310425dcb92b927be280445b8fb017d01dfd1`。 [性能对照](performance-report-2026-10-30.md#description-publication-cost-20261126)

<a id="description-range-20261126"></a>
## 2026-11-26 · 注释编号范围和旧库数据

用 PostgreSQL 18.6 对照正向和反向比较、相等边界、互相冲突的条件、保留的不等条件和无符号编号上限。检查 `EXPLAIN` 给出的编号范围和实际计数。C++ 回归在同一对象编号中加入不同目录的注释，核对查找顺序、文本更换、删除和重新查找。还验证最大编号本身能匹配，超出范围返回空结果。 [协议用例](../tests/object_description_protocol_e2e_test.py) · [C++ 用例](../tests/comment_dependency_test.cpp)

通过 13 个协议测试、12 个 C++ 测试和 8 种重启场景。用第二个连接观察提交和撤销，PostgreSQL 会立刻读取先前已提交的注释。项目两版都在写入事务结束后返回，并读到当时已提交的值。事务启动等待的是写入注释时持有的数据库级锁。`dbms_main` 的 SHA-256 为 `2f0d5694715b2ded41be460c542e60cafa31035313fe6e2cf5de6897acd00f98`。 [性能报告](performance-report-2026-10-30.md#description-range-cost-20261126)

<a id="description-count-20261126"></a>
## 2026-11-26 · 注释计数、筛选和事务可见性

用 PostgreSQL 18.6 对照普通查询和扩展协议，核对分项计数的 `bigint` 类型、列名和结果。范围条件、反向等值、超出 32 位范围的条件、无匹配、`LIMIT 0`、`OFFSET 1`、去重、除零错误和同名用户表均有回归。空的新库统计总数和非空注释数都返回零。普通 `EXPLAIN` 和 `EXPLAIN ANALYZE` 分别检查执行步骤和实际输出行数。 [协议用例](../tests/object_description_protocol_e2e_test.py)

在写入事务中删除列注释，查询从两条改为一条，回到保存点后又读到两条。用第二个连接分别等到写入提交或撤销，核对结果。两次观察都等到了事务结束，这个现象在上一版也能复现。另做八种重启验证，覆盖正常关闭、提交前后强制终止、混合建表或建索引，以及旧版恢复日志。重启后核对总数、列注释数、原表数据和两个注释文件的字节。

本次构建通过 13 个协议测试和 12 个 C++ 测试，SHA-256 为 `a8872bb7cb8d9b83c7b1964f3819bee212284846b801ebc1c0409bdb370a106e`。 [性能对照](performance-report-2026-10-30.md#description-count-cost-20261126)

<a id="oid-comparison-20261126"></a>
## 2026-11-26 · 编号比较的结果和执行计划

测试先建一个含内置 `oid` 列的表，再将与内置类型同名的枚举放在搜索路径最前。普通整数 `-1` 与对象编号比较时应匹配 `4294967295`，空值保持 SQL `NULL`。显式转换到同名枚举仍可读取其值。测试还覆盖 `smallint` 的负数、`bigint` 的越界错误、高位编号和带声明类型的整数参数。用上一版复现了负数比较错误。

在 PostgreSQL 18.6 与本项目对照注释计数、同名类型和字段类型。检查 `CAST(... AS pg_catalog.oid)` 与 `::oid` 同时用于编号范围时，`EXPLAIN ANALYZE` 仍采用实际索引范围扫描并返回正确的行数。 [对象编号协议用例](../tests/oid_column_storage_protocol_e2e_test.py) · [索引范围协议用例](../tests/oid_range_protocol_e2e_test.py) · [注释目录协议用例](../tests/object_description_protocol_e2e_test.py)

最终构建通过 17 个协议测试和 12 个 C++ 测试。对象编号列的 89 项检查全部通过，上一版有 5 项失败。普通数据的对象编号重开测试和 8 种注释重启恢复场景通过。构建程序的 SHA-256 为 `e48ad21dd3bfae19853401691f3c927f5e4f6a81f9b9c3f0db71007025d5c029`。 [性能报告](performance-report-2026-10-30.md#oid-comparison-cost-20261126)

<a id="description-relation-20261126"></a>
## 2026-11-26 · 注释目录的表名、列来源和执行计划

与 PostgreSQL 18.6 对照了编号和反向名称、表和列的目录定义、同名表的查找和更新，以及简单协议与扩展协议下四列的来源编号、列号和数据类型。普通 `EXPLAIN` 检查目录扫描，`ANALYZE` 核对有匹配和无匹配时的实际行数。实际用 `psql` 18.6 运行 `\d pg_catalog.pg_description` 仍缺 `pg_policy`。 [协议用例](../tests/object_description_protocol_e2e_test.py)

用上一版程序创建库和备份。分别验证启动升级、升级准备写入目录文件时强制终止后重试，以及在运行中恢复旧版备份。升级被中断后，原目录文件逐字节保持。成功时核对原注释文件的字节、普通表的行，以及第二次启动的目录和行类型编号。上一轮普通重启八种、指定时间恢复七种也再次通过。

12 个 C++ 测试通过。12 个协议测试中通过 11 个。带引号访问 `pg_settings`、`pg_stat_activity` 和 `pg_database` 的测试仍有 20 处差异，和上一版逐项相同。

构建程序 SHA-256 为 `ff010a22018ec08ea9d6c4187d011dbb53917bf81fb1e428c90d6395b1c680b3`。 [性能报告](performance-report-2026-10-30.md#description-relation-cost-20261126)

<a id="comment-compact-undo-20261126"></a>
## 2026-11-26 · 修改注释后的回滚和重启

C++ 用例确认只改注释时只生成注释恢复记录，同一事务再建表时补记建表所需的文件。保存点、完整回滚和混合建表回滚均读回正确注释。协议测试覆盖混合建表、建索引和保存点，并与 PostgreSQL 18.6 对照。 [C++ 用例](../tests/comment_dependency_test.cpp) · [协议用例](../tests/object_description_protocol_e2e_test.py)

八种普通重启场景覆盖正常退出、提交前后强制终止、混合建表或建索引，以及旧版 `CTUC3` 和 `CTUC4` 日志。分别核对两个注释文件的完整字节、原表数据和未提交对象的清理。另在两个文件的写入之间模拟 I/O 错误和强制终止，并核对重试。模拟文件超过容量上限时，建表仍能走旧格式，后续注释可以用完整备份回滚。

启动时指定恢复目标的七个场景中，三个成功恢复并重复重启验证。未提交的注释被撤销。对两种已提交场景，在提交前保留日志副本，以重现提交完成但日志尚未清理时的磁盘状态。目标包含提交时保留新注释，目标排除提交时读回旧注释。出现更早的目标后提交、混合建表、已分叉时间线或损坏的注释日志时，启动拒绝恢复，注释文件字节保持原样。 [普通数据按时间恢复回归](../tests/pitr_recovery_test.cpp)

共通过 12 个协议测试和 12 个 C++ 测试。构建程序的 SHA-256 为 `47c7d5d2fcbbabc3677d729ea1288ee1e89606dd3249584f6341a2b7f6252322`。 [性能报告](performance-report-2026-10-30.md#comment-compact-undo-cost-20261126)

<a id="comment-file-undo-20261126"></a>
## 2026-11-26 · 注释写入与回滚

同一组 SQL 在本项目和 PostgreSQL 18.6 通过。用例覆盖在保存点前后改注释、删除列注释，以及同一事务内先改注释再建索引、再回滚。C++ 检查同时读取目录和兼容文件，验证回滚到保存点后保留之前写入的注释，完整回滚后恢复原文本。 [协议用例](../tests/object_description_protocol_e2e_test.py) · [C++ 用例](../tests/comment_dependency_test.cpp)

重开用例覆盖正常退出、未提交及已提交时强制终止、与建表或建索引混合、以及上一版留下的 `CTUC3` 日志，共七种。核对注释文件字节、换行和引号、原有表数据，以及未提交建表和索引的清理。另模拟文件超出小型恢复记录的容量，确认建表可以使用原格式，后续注释可以用整库备份回滚。

在写完兼容注释文件、即将替换目录文件时分别注入 I/O 错误和强制终止。两种故障都恢复了两个文件的原内容，之后重试写入成功。共通过 12 个协议测试、11 个 C++ 测试。验证程序 SHA-256 为 `5caa3ad8067b862c9e53719fe612c3c7f52f6d245cc806c59a026b986cf7256b`。 [性能报告](performance-report-2026-10-30.md#comment-file-undo-cost-20261126)

<a id="object-description-20261126"></a>
## 2026-11-26 · 查看保存的对象和列注释

对照 PostgreSQL 18.6，查询模式、表、列、视图、索引、序列和类型的注释。协议用例核对目录列的类型、两种 `obj_description` 签名、`col_description`、空参数、无效编号、二进制文本结果、改名、删除和回滚。注释文本含换行、引号和反斜线时应完整返回。 [协议用例](../tests/object_description_protocol_e2e_test.py)

C++ 用例读取旧格式的带引号记录，并模拟注释文件中途截断。截断文件触发目录读取错误，内存中上一份有效记录仍可读取，文件修复后可以重试。 [C++ 用例](../tests/catalog_complete_read_test.cpp)

项目通过 12 个协议测试、11 个 C++ 测试和 4 种重开用例。正常退出、提交前强制终止、提交后强制终止和打开由上一版写入的目录，均按提交状态保留完整注释和普通表数据。另用真正的 `psql` 18.6 运行了函数查询和目录查询。测试程序 SHA-256 为 `2a181a277337608551eb3c7b9b9047ed53a4cfd26adf927a1132b58662e90435`。 [性能对照](performance-report-2026-10-30.md#object-description-cost-20261126)

2026-12-01 复测时，带两个未声明参数类型的 `SELECT pg_catalog.obj_description($1, $2)` 在 `ecf3a7a9` 的优化构建上，准备语句时返回 `42883`。该用例在默认测试清单里漏列，现已登记，保留原断言和失败结果。此前已经执行成功的字面量查询与这条参数化语句不是同一个检查。

<a id="namespace-identity-index-20261126"></a>
## 2026-11-26 · 模式编号查找的一致性

测试使用隔离实例，在旧格式的模式目录中为一个编号放入两条记录。优化前的独立查找选择最后登记的记录。`49c47ed7` 筛选时会对两行返回不同结果，本次两行都与独立查找一致。另在一条 SQL 中先读取该编号，再通过函数删除模式，最后重新判断，确保已读取的索引失效。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

原有 C++ 目录用例同时核对逐个编号查询与一次读取的索引，覆盖冷读、并发连接、保存点、回滚、目录冲突、文件缺失和数据库目录被替换。 [C++ 用例](../tests/catalog_namespace_snapshot_test.cpp)

真实 `psql` 18.6 连接项目实例后，执行筛选 SQL，返回另一个连接的临时模式编号。同一组普通目录用例也在 PostgreSQL 18.6 参考实例通过。项目通过 19 个协议测试、14 个 C++ 测试和 3 种重开测试。正常重启、首次启用尚未提交时强制终止，以及提交后强制终止，均能清理旧连接的临时记录并保留普通表数据。验证程序的 SHA-256 为 `bb83ef95ad67a13294d190718b2fd401152debc52a87d6bfe68e2448a189f22c`。 [性能报告](performance-report-2026-10-30.md#namespace-identity-index-cost-20261126)

<a id="temp-schema-source-reuse-20261126"></a>
## 2026-11-26 · 筛选其他连接的临时模式

本项目和 PostgreSQL 18.6 均通过目录编号的投影及筛选测试，覆盖简单和扩展协议。用户创建的表同时存放真实临时模式编号和错误的模式名时，函数仍按编号找对应模式。同名用户函数排在系统函数之前时，查询仍调用用户函数。项目另行检查了查询执行期间先删除模式的情况，此时函数会按编号重新查询并返回 `false`。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

共通过 19 个协议测试、12 个 C++ 测试和 3 种重开测试。重开用例覆盖正常重启、未提交时强制终止及提交后强制终止。重开后再次扫描模式目录，原临时模式已经清除，普通表仍可读取，新连接可重新启用临时模式。验证程序的 SHA-256 为 `c1c402a79f2752383d18ec5a493eba94401c4d09d6dec0e81e743d76d8247d75`。 [性能对照](performance-report-2026-10-30.md#temp-schema-source-reuse-cost-20261126)

<a id="temp-schema-inspection-20261126"></a>
## 2026-11-26 · 查看临时模式编号和归属

在本项目和 PostgreSQL 18.6 上对照首次启用前后、事务和保存点回滚以及删除最后一张临时表。用两个真实连接核对自己的编号、其他连接的编号、普通模式、不存在的编号和空参数。覆盖简单查询、扩展协议、参数类型推断、二进制编号和布尔结果，以及不接受的参数类型。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

在 C++ 中清除目录缓存后按模式名或编号查目录。两个查询返回同一条记录，同时保留未缓存状态。 [C++ 用例](../tests/catalog_service_test.cpp)

正常重启、首次启用未提交时强制终止和提交后强制终止的用例均通过。重开后，新连接的编号为 0，旧的临时模式编号返回 false，已提交的普通表数据仍可读。旧版本创建的 `pg_temp_1` 记录保留原编号，只有当前连接实际启用后才被识别为自己的模式。真实 `psql` 18.6 也验证了从查询零值到建表、删表后的返回值。

在两个实例中另行检查断开连接的行为。临时表归属连接关闭后，本项目清除模式记录，旧编号返回 false。PostgreSQL 18.6 在受测场景保留了空模式，旧编号仍返回 true。

共通过 19 个协议测试、12 个 C++ 测试和上述 3 种重开测试。验证程序的 SHA-256 为 `048c1afbeb4c949bdf224786f814e7761b58cb68a7cbf8e3a030a045c9d4b029`。 [性能对照](performance-report-2026-10-30.md#temp-schema-inspection-cost-20261126)

<a id="temp-schema-scoped-publication-20261126"></a>
## 2026-11-26 · 单独写入临时模式目录

C++ 用例同时创建临时模式和一条待写入的普通表记录。只写模式目录后，另一个读者能看到临时模式，普通表记录直到完整发布后才可见。删除表目录文件后，完整写入流程仍可以恢复它。另一个写入者更新表目录后，旧目录对象尝试写入新临时模式会检测到版本不一致，磁盘仍保留对方写入的表记录。 [C++ 用例](../tests/temp_namespace_test.cpp)

按原有协议测试验证只读事务、保存点、失败查询、随后建表以及回滚。正常重启及提交前后强制终止的用例核对全部目录文件的内容，确认初始化只改变 `pg_namespace.cat`。重启后会清理旧连接的临时模式并保留原普通表数据。旧库预置模式的编号在回滚后仍保留，锁等待超时后也可重试。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

共通过 19 个协议测试、14 个 C++ 测试和 3 种重开测试。验证程序的 SHA-256 为 `8836a02b0dd418b4e8eb5c7fb4ffca13c9617903c72f7d6b7a1422e95285b4b7`。 [性能对照](performance-report-2026-10-30.md#temp-schema-scoped-publication-cost-20261126)

<a id="temp-namespace-row-undo-20261126"></a>
## 2026-11-26 · 只撤销本次新建的临时模式

回滚只读事务后检查临时模式的目录记录确实消失。先初始化临时模式，再创建普通表并插入一行，完整回滚后检查模式和普通表都消失。另在保存点后先初始化、再创建临时表并插入数据，回滚到保存点后检查目录记录消失，`pg_temp` 恢复到未初始化状态。上述用例在本项目与 PostgreSQL 18.6 上执行。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

恢复测试覆盖正常重启、首次初始化未提交时强制终止和提交后强制终止。三个场景都保留原普通表数据、清理旧连接的临时模式，且新连接可再次初始化。打开带预置 `pg_temp_1` 的旧库后，回滚保留该记录及原编号。锁等待超时后可在占锁事务结束后重试，连接的临时模式不会被提前启用。

本次通过 15 个协议测试、12 个 C++ 测试和上述 3 种重开测试。验证程序的 SHA-256 为 `ae7725c886f6596ee3adcf384d11395b17f9af0de32d2d91aafe6a82fe02c8ed`。 [性能对照](performance-report-2026-10-30.md#temp-namespace-row-undo-cost-20261126)

<a id="current-schema-temp-20261126"></a>
## 2026-11-26 · 查询当前模式时按需初始化

在本项目和 PostgreSQL 18.6 上检查 `current_schema`、`current_schema()` 和 `pg_catalog.current_schema()`，包括简单查询和扩展协议。普通模式排在前面时，临时模式仍未创建。前面的模式不存在时，可选中 `pg_temp` 并返回其实际名称。仅描述输出字段、未执行的 `CASE` 分支和执行失败的查询都不会留下临时模式。只读事务可启用临时模式，回滚事务或保存点会撤销首次初始化。 [协议用例](../tests/sql_value_keyword_protocol_e2e_test.py)

已验证正常重启、首次初始化尚未提交时强制终止和初始化提交后强制终止。重开后旧连接的临时模式不可用，原普通表行仍可读取，新连接可以再次初始化。同库另一个连接等待未提交初始化的数据库级锁时，设置锁等待上限后收到 `55P03`。

本次通过 14 个协议测试、10 个 C++ 测试和上述三种重开测试。验证程序的 SHA-256 为 `03b963fcb3fdb1b534c9f973196e05a7596064d63c40317ac0d4c0e8a6b53e47`。 [性能对照](performance-report-2026-10-30.md#current-schema-temp-cost-20261126)

<a id="lazy-temp-namespace-20261126"></a>
## 2026-11-26 · 首次使用前的临时模式

通过简单及扩展协议查找 `pg_temp` 下的表。首次创建临时对象前，文本转换返回 `3F000`，字面量返回 `42P01`。回滚首次创建或回滚到创建前的保存点，会回到同一状态。成功创建后能按带数据库名的表名查到表编号。同名普通表和临时表按搜索路径中的顺序查找。删除最后一张临时表和执行 `DISCARD TEMP` 后，查找缺失表返回 `42P01`。本项目和 PostgreSQL 18.6 都通过了这些用例。 [协议用例](../tests/format_type_protocol_e2e_test.py) · [C++ 模式测试](../tests/temp_namespace_test.cpp)

新库启动后没有临时模式记录。两个同时连接可各建一张同名临时表，分别读回自己的值和编号。重连后再查临时表会得到未创建模式的错误。用上一版创建库，再正常关闭、在临时表事务未提交时强制终止、在提交后强制终止，三份数据均由新版成功打开。已提交的普通数据仍能读取，也可重新创建同名临时表。正常关闭的旧库在重开后仍可查到原有的 `pg_temp_1` 目录记录，`pg_temp` 此时尚未指向它。

这一版在 `pg_temp` 优先时仍会让 `current_schema` 返回下一项 `public`。后续版本补上了首次初始化。 [后续测试](#current-schema-temp-20261126)

本次共通过 22 个协议测试、16 个 C++ 测试及上述三种重开测试。验证程序的 SHA-256 为 `a96dd400564e87748998e39b574d99e0ec31709703e093a7912ef2b55a7c62ac`。 [性能对照](performance-report-2026-10-30.md#lazy-temp-namespace-cost-20261126)

<a id="regclass-qualified-database-20261126"></a>
## 2026-11-26 · 用数据库名、模式名和表名查找表

对照 PostgreSQL 18.6 检查带当前数据库名的字面量、`text` 转换和 `varchar` 转换。名称中带引号和点号两侧的空格时也能查到同一个表编号。其他库名返回 `0A000`。现有模式里找不到表时返回 `42P01`。普通模式不存在时，字面量返回 `42P01`，文本转换返回 `3F000`。另外核对了四段名称和末尾缺少名称。两边都能通过带数据库名的名称找到当前会话已创建的临时表。 [协议用例](../tests/format_type_protocol_e2e_test.py)

把三段名称作为扩展协议参数传入，核对查出的表编号及列名。通过默认值和插入语句保存此名称，再改名和回滚，保存的编号始终对应同一个表。C++ 用例在没有会话的情况下直接写入标量和数组，使用写入调用指定的数据库。 [C++ 用例](../tests/regclass_value_test.cpp)

共通过 25 个协议测试和 12 个 C++ 测试。两边还验证了视图能通过带库名的名称引用序列，序列改名后视图仍可用，直接删除序列会因视图依赖而失败。旧版数据目录经过正常关闭、未提交改名时强制终止、提交改名后强制终止，三种情况均由新版成功打开，并查到正确的表和列。验证程序的 SHA-256 为 `cda078ba8fada1c34bf4fcb86396d86ea0269b7134d93ac46fa76cdc5a3cc657`。

该版本中，预置的 `pg_temp_1` 会让新库首个连接提前识别 `pg_temp`。后续版本按当前连接是否已创建临时模式处理。 [后续测试](#lazy-temp-namespace-20261126)

<a id="catalog-runtime-key-20261126"></a>
## 2026-11-26 · 用文本参数查找列目录

用简单和扩展协议查询 `pg_attribute`，核对显式文本转换、`CAST`、两侧交换和列名及类型。反复绑定同一条语句，依次传入同名表、限定模式的名称、空值和不存在的表名。事务内改名后会查到搜索路径中的另一张表，撤销后重新找到原表。C++ 调用直接传入已定型的文本参数并读回目标表的列。 [协议测试](../tests/format_type_protocol_e2e_test.py) · [C++ 测试](../tests/regclass_value_test.cpp)

在本项目中核对前置除零、假条件、空值比较与后续错误的执行顺序，并检查 `LIMIT 0` 及原有输入错误。调用一个在查询中途改变搜索路径的函数时，当前查询仍返回按既有表达式规则选中的两列。下一条查询看到改变后的路径，切换到另一张表，或在路径中没有该表时返回 `42P01`。

上一版写入数据后，分别正常停止、在改名未提交时强制停止、在提交后强制停止。新版重新打开原数据目录，用扩展协议参数查到恢复后的列名，也核对行数据与表编号。各次重开的服务都正常退出。

24 套定向协议测试、12 套 C++ 测试通过。新增参数用例也在 PostgreSQL 18.6 通过。全仓测试未运行。受测程序 SHA-256 为 `5876ce3b8ab876ec351c62380412f8b23c5fb3254e18b1b925bd45f4a8ef9def`。 [性能对照](performance-report-2026-10-30.md#catalog-runtime-key-cost-20261126)

<a id="regclass-runtime-20261126"></a>
## 2026-11-26 · 从文本查找表的编号

旧版把 `'007'::text::regclass` 转成了编号 7，即使库里实际存在名为 `"007"` 的表。旧版也把普通表查询里的 `列名::regclass` 误当作整段列名，返回 `42703`。新增用例从文本列和扩展协议参数读取表名，校对返回名称、类型和实际编号，并比较不带前缀、带 `pg_catalog` 前缀以及加引号的类型名写法。测试还区分了 `varchar`、未指定类型的字符串、空值、非法名称和超范围编号。 [协议用例](../tests/format_type_protocol_e2e_test.py)

同名表按当前搜索路径选择。明确指定其他模式时可以返回带模式名的结果。会话的临时表可用 `pg_temp` 查到。事务内改名后会找到下一张同名表，撤销后恢复为原来那张表。另核对扩展协议的二进制结果中 `regclass` 和 `oid` 使用同一个四字节编号。

上一版创建表并写入文本表名和数值后，分别正常关闭、在未提交改名时强制停止、在提交改名后强制停止。新版打开同一数据目录，从文本列查到恢复后的表和原有编号，旧名或未提交的新名按事务结果返回 `42P01`。三次重开后的服务都正常退出。C++ 测试从清空缓存的独立实例读到已保存的目录记录，查询后缓存仍为空。 [C++ 用例](../tests/regclass_value_test.cpp)

26 套定向协议测试和 11 套 C++ 测试通过。新增查询用例在 PostgreSQL 18.6 通过。另核对简单和扩展协议都能读取已授权的列，对未授权列返回 `42501`。全仓测试未运行。受测程序 SHA-256 为 `596a7cb926a4b1c8a58d42e864cd0ab9bc0bab1d8094e8737923316157e9a002`。 [性能对照](performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

<a id="regclass-catalog-filter-20261126"></a>
## 2026-11-26 · 用字面表名筛选列目录

简单和扩展协议分别查询 `::regclass`、带类型名的字面量、限定为 `pg_catalog.regclass` 的 `CAST`，以及继续转换为 `oid` 的写法。检查了临时表、参数传入的名称和运行时文本转换。搜索路径中有用户创建的同名类型时，仍按实际类型解析。不存在的字面表名即使出现在 `false AND ...` 中，也在绑定阶段返回 `42P01`。 [协议用例](../tests/format_type_protocol_e2e_test.py)

用同一个有名字的预编译语句查询不同模式中的同名表。改变搜索路径会切换目标，事务内改名后也会选中仍存在的那张表。回滚改名后，上一版和本次的本项目程序重新选择原先排在搜索路径前面的表。PostgreSQL 18.6 的同一个预编译语句继续使用第二张表，新提交的查询则使用第一张表。再切换两次搜索路径后，两边的预编译语句均按当前顺序选择。该差异已经存在于修改前的本项目版本。

用上一版创建表并写入数据，分别在正常关闭、改表名和列名未提交时强制停止、提交后强制停止后，用新版打开。核对恢复后的表名、列名和已写入的数值。已提交改名的场景用旧名时返回 `42P01`。三次重开后的服务均退出 0。

18 套定向协议测试和 7 套 C++ 测试通过。全仓测试未运行。受测程序 SHA-256 为 `6aa41f9cd7ed5d3ab3eb889ee21f9d9ff4e9be3b041b060b2f3087ae429999e9`。 [性能对照](performance-report-2026-10-30.md#regclass-catalog-cost-20261126)

<a id="typed-oid-catalog-filter-20261126"></a>
## 2026-11-26 · 读取列信息时显式转换表编号

从各自数据库查出真实表编号，然后用 `::oid`、`::pg_catalog.oid`、`CAST` 和带类型的字符串查同一张表的九列。核对十进制、八进制、十六进制、左右交换、空值、超出范围及错误输入。也用扩展协议传递 OID 参数。项目端检查了前置除零错误，以及 `EXPLAIN ANALYZE` 中只有目标表的 15 个目录行进入后续筛选。旧版将 `CAST` 内前导零字符串按十进制筛选，导致少返回列。 [协议用例](../tests/format_type_protocol_e2e_test.py)

新版和 PostgreSQL 18.6 均通过这套用例的共同检查。本项目另用旧版建表，分别在正常关闭、改列名未提交时强制停止、改列名提交后强制停止后，用新版打开同一数据目录。新版用十进制和八进制编号读回符合事务结果的列名和类型，并核对原有行的数据。三次重开后的服务均退出 0。

15 套定向协议测试和 5 套 C++ 测试通过。全仓测试未运行。受测程序 SHA-256 为 `84a3c73059e98565a89b7d83b5afd95db0b2483186b4337c6add7b98d2af8847`。 [性能对照](performance-report-2026-10-30.md#typed-oid-catalog-cost-20261126)

<a id="catalog-shutdown-20261126"></a>
## 2026-11-26 · 回滚改列后关闭数据库

旧版的 C++ 目录默认值测试完成 22 项断言后，进程因段错误退出，数据目录的关闭标记仍为 `RUNNING`。调用栈显示，关闭时刷新目录会查找已经释放的内置类型表。单独延长类型表的寿命后，调试器又捕获到关闭时访问已经释放的线程缓存。本次同时延长内置类型表的寿命，并在关闭时直接读取表结构和索引名称文件。原测试通过相同的 22 项断言、正常退出，并将关闭标记写为 `CLEAN`。 [原生回归](../tests/catalog_default_snapshot_demand_test.cpp)

用真实服务端执行 `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT`。分别在提交、回滚、回滚后读目录和回滚到保存点后正常停止，并重开同一目录。另在提交后及未提交时用 `SIGKILL` 停止。新版和旧版的网络测试都通过这六种结果核对。重开后检查列默认值，插入一条不指定任何列的记录，再检查旧记录和新记录的实际数值及 `regclass` 引用。两次强制停止的退出码均为 `-9`，各次重开后的服务都正常退出。另用 8 个并发线程验证内置类型表的首次访问均得到同一份已初始化数据。

10 套定向协议测试和 9 套 C++ 测试通过。全仓测试未运行。受测程序 SHA-256 为 `815a408cc3cb6115eba8a5d9d291b3d2f47f14305915ce982c6a3ac863e8dc93`。 [性能对照](performance-report-2026-10-30.md#catalog-shutdown-cost-20261126)

<a id="catalog-cold-read-20261124"></a>
## 2026-11-24 · 一次性读取系统目录

只读加载仍逐个检查目录文件在读取前后的身份和时间。Linux 在每一轮检查中借用同一个目录描述符，开启数据流前释放。用系统调用拦截在检查中替换整个目录，读取返回 `58030`。恢复原目录后可重新读取。另把文件描述符限制到只剩一个可用，成功读回关系记录。已有只读和可写测试覆盖损坏目录文件、旧文件格式、读取失败后恢复、脏数据与其他写入方冲突，以及两个进程间的目录更新。破损记录测试通过 691 项检查，含并发目录替换的测试通过 169 项检查。 [目录替换和描述符测试](../tests/catalog_publication_scan_test.cpp) · [破损记录测试](../tests/catalog_complete_read_test.cpp)

12 套协议测试和 7 套 C++ 测试通过。索引定义与索引列的两套协议测试也在 PostgreSQL 18.6 通过。两会话测试仍在未提交的改列期间返回查询超时，回滚后读到旧名，提交后读到新名。索引升级和恢复流程完成七次重启。目录默认值测试在本次与上一版的原生测试环境中均出现段错误，全仓测试未运行。受测程序 SHA-256 为 `ea4b96064c1f6f8ae5d38c3c4963d27ee6f0015150bdaf0bec1baa2c15c1dd5f`。 [性能对照](performance-report-2026-10-30.md#catalog-cold-read-cost-20261124)

<a id="witnessed-index-files-20261124"></a>
## 2026-11-24 · 读取已缓存的表定义和索引名称

在真实库中预热索引详情查询。替换表定义时保留文件长度和修改时间，新文件中缺少被索引的列，查询返回 `XX001`。在原索引名称文件中改写记录后恢复修改时间，查询同样会报告实际的定义错误。删除文件也会报错。还核对了同名记录按原有顺序查找，以及大于 256 KiB 的文件仍能读到最前面的有效记录。恢复原文件后再次得到正确的列名。协议用例在本项目和 PostgreSQL 18.6 都运行，直接改文件的部分仅在本项目的测试库运行。 [协议用例](../tests/pg_get_indexdef_protocol_e2e_test.py)

同一库的两个会话先准备查询，再由另一个会话在事务中改列名。未提交时读取一方正常等到语句超时，两版都返回 `57014`。回滚后读到旧名，重新更改并提交后读到新名。另用旧库升级、原版 `psql` 和强制重启验证了索引字段、未提交的类型更改、已提交的类型更改及删除附带列后的结果。

本次通过 15 套定向协议测试、7 套 C++ 测试及包含 7 次重启的旧库和恢复流程。全仓测试未运行。受测程序 SHA-256 为 `bcfec99e13df65642974e12c7876c883771df2fca9985e94a5a903b451949989`。 [性能对照](performance-report-2026-10-30.md#witnessed-index-files-cost-20261124)

<a id="bound-catalog-results-20261124"></a>
## 2026-11-24 · 同名自定义函数与系统目录函数

将一个自定义模式放在 `pg_catalog` 前面，在其中创建与内置函数同名、参数相同、返回整数数组的函数。同一条查询同时调用自定义函数和限定为 `pg_catalog` 的函数。旧程序误把内置函数的文本结果当成数组，返回 `22P02`。新版与 PostgreSQL 18.6 都返回各自的类型和值。用例覆盖索引定义、类型名、外键定义，以及 SQL 空值和改变搜索路径后再次执行已准备的查询。 [索引及类型名](../tests/pg_get_indexdef_protocol_e2e_test.py) · [外键定义](../tests/pg_foreign_key_catalog_protocol_e2e_test.py)

索引条件测试继续核对实际的 `pg_node_tree` 字段、文本结果和二进制结果。用 `pg_node_tree` 声明自定义函数的参数在本项目仍返回 `42704`。协议用例核对了列改名后的索引定义。用旧版创建测试库后换用新版，原版 `psql` 18.6 可读取索引详情。更改列类型后强制重启，未提交变更回滚，已提交变更保留。

12 套定向协议回归和 6 套 C++ 测试通过。未运行全仓测试。受测程序 SHA-256 为 `5dce7eceacc560cef7ef3f6e19fa64cbe910f678252550036faa07f08a7d1f58`。 [性能对照](performance-report-2026-10-30.md#bound-catalog-results-cost-20261124)

<a id="system-attribute-validation-20261124"></a>
## 2026-11-24 · 核对系统列及旧库读回

系统列按对象编号分组，再按列序号逐一核对。原生用例验证打乱记录顺序仍能通过校验，也验证缺行、重复序号、越界序号、错误长度、不允许系统列的索引、缺失或重复内置类型都返回 `XX001`。旧库中后面一张表存在保留列名冲突时，前面各表的待补记录也不会写入。 [原生用例](../tests/builtin_type_properties_test.cpp)

分别用新版和上一版重开旧程序生成的目录，比较表编号、索引编号、普通列、系统列和 `pg_attribute.cat` 文件。两版均能读取正常目录。另在副本中分别删除一条系统列、重复一个负的列序号、为索引添加系统列。两版均拒绝启动，损坏文件未被改写。恢复原文件后可正常读出同一批列。另用原版 `psql` 18.6 验证索引的列和条件，以及改列事务提交前后强制重启的结果。

从 PostgreSQL 18.6 复跑系统目录和索引列协议用例。两套均通过，覆盖列类型和来源、SQL 空值、二进制字段及临时索引。新版 13 套定向协议回归和 8 套 C++ 测试通过。另一个目录默认值事务测试在两版同样的原生测试环境中均遇到段错误。全仓测试未运行。受测程序 SHA-256 为 `dcb3a4e334ad884b388de23a2689cd782c9c3822899af9678d3f58cfac9c36c7`。 [性能对照](performance-report-2026-10-30.md#system-attribute-validation-cost-20261124)

<a id="index-attributes-20261124"></a>
## 2026-11-24 · 查看索引的列

同一套协议用例在本项目和 PostgreSQL 18.6 上通过。核对列名、类型、长度、数组维数、排序规则、键列数和总列数，覆盖单列及多列 B 树、附带列、带筛选条件的索引、哈希索引和临时表索引。用例还检查了重复列名的编号、二进制列序号和类型编号、字段来源，以及原版 `psql` 用于显示索引列的 SQL。 [协议用例](../tests/pg_index_attribute_protocol_e2e_test.py)

表列改名时，索引编号和索引列名保留，定义显示新的表列名。更改索引键或筛选条件中引用的列类型时，受影响的普通索引获得新编号。删除附带列或条件引用列时，相关索引一并删除。回滚会恢复原索引及其列。

用上一版建立库后正常关闭，改用新版打开。索引编号和保存的索引文件字节相同，实际 `psql` 18.6 的 `\d` 输出显示了五列、键列标记和筛选条件，哈希索引也显示了列和类型。模拟目录已写入而升级标记尚未发布的情况，重开没有产生重复目录记录。上一版可读升级后的测试表数据，读取带附带列的索引目录返回 `XX001`。

用新版分别在改列类型未提交及提交后强制停止服务。重启后，前者恢复原索引编号和类型，后者保留新编号和类型。提交删除附带列后再强制停止服务，重启后被删除的索引仍不存在，原表和无关的哈希索引仍可读。

13 套协议回归和 6 套 C++ 测试通过。另对照了视图列依赖的 242 项 C++ 检查，上版失败 100 项，本版失败 1 项。剩余问题是查询给目录列起别名时，视图未保存该列的依赖。全仓测试未运行。受测程序 SHA-256 为 `a5f31c9dfdfd63d881b251aa0cb2ab51b36d5e4851b24b346dd74085d1826933`。 [性能对照](performance-report-2026-10-30.md#index-attributes-cost-20261124)

<a id="index-predicate-20261124"></a>
## 2026-11-24 · 读取部分索引条件

在本项目和 PostgreSQL 18.6 上对照同一套 SQL。核对单列和多列 B 树部分索引、整数比较、负整数、布尔逻辑、空值判断以及列名带引号的条件。直接读取简单谓词时，两边的 `pg_node_tree` 文本相同。简单和扩展协议核对字段类型及来源，扩展协议还核对二进制结果。改列名后读到新名称，回滚后恢复原名称。条件恒真的索引返回 SQL 空值。 [协议测试](../tests/pg_index_predicate_protocol_e2e_test.py)

通过 SQL 建索引，再直接核对索引中的记录。对条件 `gate > 2 AND (r = 8 OR r = 9)`，上一版会误收录 `gate=1, r=9` 的记录。新版在建索引和插入时排除该记录，更新为满足条件后才收录。 [C++ 测试](../tests/index_predicate_membership_test.cpp)

新版打开上一版建立的部分索引时，保留索引编号和目录文件字节。分别在改列名未提交和已提交时强制停止服务。启动后，未提交的改名恢复为旧名称，已提交的改名保留。两种情况下都核对了条件和表中数据。

这一版的原版 `psql` 18.6 `\d 索引名` 能显示测试中的单列和多列索引条件。显式索引的列清单已在后续版本补上。`\d 表名` 仍停在规则目录。直接要求输出不支持的函数条件会返回 `0A000`。按编号查看其他受支持的索引时，目录可避开该条件。 [索引列测试](#index-attributes-20261124) · [性能对照](performance-report-2026-10-30.md#index-predicate-cost-20261124)

13 套协议回归和 8 套 C++ 回归通过。本轮未运行全仓测试。受测程序 SHA-256 为 `550cd6dada0ad6774da5065a268363aff363b135ad5045b6049e0b1909fb117c`。

<a id="catalog-join-filter-20261124"></a>
## 2026-11-24 · 按表编号查询索引列表

原版 `psql` 18.6 发出的索引列表 SQL 在本项目和 PostgreSQL 18.6 上返回相同的测试结果。简单和扩展协议均核对了主键索引、普通索引、未找到约束时的空字段、找不到表编号、带 `OR` 的筛选和绑定参数。本项目还在新旧两版对照含除零表达式的 `ON` 和 `WHERE`，核对错误码和返回状态。另一组两索引测试通过 `EXPLAIN ANALYZE` 核对筛选前最外层连接输出由 972 行降到 36 行，最终都返回 2 行。 [回归用例](../tests/catalog_oid_join_filter_protocol_e2e_test.py)

用上一版建立表和两个索引，正常启动新版后核对目录文件字节、对象编号和查询结果。分别在删除普通索引未提交及提交后强制停止服务。重启后，未提交的删除恢复原索引与编号，已提交的删除保留。两次均能查到主键索引以及原表数据。

17 套协议回归和 6 套 C++ 回归通过，本轮未运行全仓测试。原版 `psql` 可执行索引列表 SQL。完整的 `\d 表名` 仍停在规则目录查询，`\d 索引名` 仍缺索引谓词字段。受测程序 SHA-256 为 `fd0f7e1db2aef8e308a2fcda379f38fd66c3ab6beca837a964540736ff010966`。 [性能对照](performance-report-2026-10-30.md#catalog-join-filter-cost-20261124)

<a id="primary-constraint-20261124"></a>
## 2026-11-24 · 查询主键及关联索引

核对普通非临时表的主键约束编号、列号和索引编号。`pg_get_constraintdef` 由列定义生成主键语句。外键以不同顺序引用同一组键列时，仍能读到同一个主键索引编号。协议测试还执行原版 `psql` 用来列出表索引的查询，并检查编号和列数组的二进制结果。重命名及切换模式保留编号，主键列由整数改为大整数后重新分配约束和索引编号。 [协议回归](../tests/primary_key_catalog_protocol_e2e_test.py)

同一套用例在本项目和 PostgreSQL 18.6 上通过。本项目的 12 套协议回归和 9 套 C++ 回归通过。本轮验证未运行全仓测试。受测程序 SHA-256 为 `4fdfb8c043227ea23b5a383fd83d034e46e7bdcd0a3dce653db5692cd94b0a2d`。

新版分别打开已有主键索引编号和还未登记索引编号的旧数据目录，保留已经存在的编号。分别在删除主键未提交和已提交时强制停止服务。重启后，未提交的删除恢复原编号，已提交的删除保留，表数据始终可查询。已有主键目录版本标记但约束记录缺失时，新版会在启动阶段报 `XX001`。上一版程序打开含新记录的数据目录时也会拒绝启动。

原版 `psql` 18.6 单独执行索引列表查询时，返回索引定义和主键定义。完整的 `\d 表名` 随后停在 `pg_policy`，`\d 索引名` 仍无法读取索引谓词 `indpred`。单独测试外键引用其他唯一键时，`conindid` 返回 SQL 空值。 [性能对照](performance-report-2026-10-30.md#primary-constraint-cost-20261124)

<a id="primary-index-20261124"></a>
## 2026-11-24 · 查看普通表的主键索引

同一套用例在本项目及 PostgreSQL 18.6 上通过。用简单和扩展协议核对复合主键的索引编号、列类型、列顺序和索引定义。表、列和约束改名及更换模式保留索引编号。主键列由 `integer` 改为 `bigint` 后得到新编号和正确列类型，原订单数据仍能查到。测试还覆盖列内命名主键、索引名称冲突、回滚、删除及重建。 [协议回归](../tests/primary_index_catalog_protocol_e2e_test.py)

从上一版的数据目录启动，表编号不变，主键索引获得独立编号，表定义、参数和索引文件的字节一致。分别在删除主键未提交及提交后强制停止服务。重启后，未提交的删除恢复原编号和文件，已提交的删除保留，表中两行数据都能继续读取。旧库的主键名称和其他关系冲突时，升级保留双方，主键约束改名后可查询索引。单独测试用上一版程序打开已登记新索引的库，表数据可读，扫描 `pg_index` 得到 `XX001`。

原版 `psql` 18.6 的 `\di pk_catalog.*` 列出主键索引 `accounts_key`、所属表 `accounts` 和所有者 `alice`。`\d` 查看该表或该索引时仍缺 `conindid`。受测程序 SHA-256 为 `cf6b3114af7fcf1a37a26d206c5c3c99e6857d82303ff2fbae3a0ea0dd0b1fba`。 [性能对照](performance-report-2026-10-30.md#primary-index-cost-20261124)

11 套协议回归和 9 套 C++ 回归通过。现有建表校验测试已改为核对重复列和列数超限的 SQLSTATE，更新后在上一版和本次程序上均通过。本轮验证未运行全仓测试。

<a id="pg-index-20261124"></a>
## 2026-11-24 · 按表查询索引

本项目与 PostgreSQL 18.6 通过同一组正向用例。核对单列 B 树、多列唯一索引、附带列和哈希索引的编号、列数及状态，也核对 `CLUSTER ON` 与 `REPLICA IDENTITY` 设置。普通和扩展协议都验证了按索引号和表号筛选，以及和 `pg_class` 连接后读取索引名称及定义。二进制结果核对编号、列数、布尔值的字节，以及 `pg_index` 的实际目录编号和列序号。本项目的整表星号查询和未支持字段会明确返回 `0A000`。 [协议回归](../tests/pg_index_catalog_protocol_e2e_test.py)

从上一版已创建索引的数据目录正常启动新版，在 `pg_index` 中读取到原索引和表编号。定义文件字节一致。分别在删除索引未提交和已提交时强制停止服务，重启后核对索引是否存在、其余索引及目录编号。

原版 `psql` 18.6 的 `\di idx_catalog.*` 列出三个显式索引及其所属表，所有者一栏显示 `unknown (OID=0)`。原版 `\d` 在约束目录的 `conindid` 字段处停止。受测程序 SHA-256 为 `fa2bede3328494be55659186eb24ae1048855e2740928bfcf1ed37d575d20cfd`。 [性能对照](performance-report-2026-10-30.md#pg-index-cost-20261124)

新增用例在内的 11 套协议回归和 5 套 C++ 回归通过。本轮验证未运行全仓测试。

<a id="index-definition-20261124"></a>
## 2026-11-24 · 查询索引的定义

同一套用例在本项目与 PostgreSQL 18.6 上通过。核对单列 B 树、带附带列的多列唯一索引、哈希索引、列序号、找不到的编号和空值。普通和扩展协议都能使用目录中的索引编号。测试也核对带类型的参数、二进制模式下的文本结果、有同名表时保留模式名、表和列改名，以及回滚后恢复原列名。部分索引的条件含有 `:INCLUDE:` 字样时，列查询不会误读出附带列。 [协议回归](../tests/pg_get_indexdef_protocol_e2e_test.py)

用上一版创建带附带列的索引，正常启动新版后核对原编号、索引定义及定义文件字节。分别在删除索引未提交及已提交时强制停止服务。重新启动后，前者保留原索引及编号，后者已查不到该索引。两个场景的其他索引和表数据均可读取。

原版 `psql` 18.6 可单独运行函数。运行 `\d` 仍在查找 `pg_index` 时停止。受测程序 SHA-256 为 `89dd2944bad3c5455f4c90934d967c525bd133a02ff5cb891fc667705d0a7c05`。 [性能对照](performance-report-2026-10-30.md#index-definition-cost-20261124)

新增用例及 8 套相关协议回归通过，另外 5 套 C++ 回归通过。本轮验证未运行全仓测试。

<a id="array-subquery-20261124"></a>
## 2026-11-24 · 把查询结果收进数组

同一套测试在本项目和 PostgreSQL 18.6 上通过。覆盖普通及扩展协议、有类型的空数组、重复值、SQL 空值、多维数组下标、关联子查询、`INSERT` 和 `UPDATE`。二进制结果核对 `integer[]` 的字段类型、数组维度、元素字节，以及重用查询时传入不同参数的结果。测试同时核对缺少列、返回多列、不同维度和除零时的错误码。`ANY` 和 `ALL` 接收构造出的数组时会先算完整数组。 [协议回归](../tests/array_subquery_protocol_e2e_test.py)

用原版 `psql` 18.6 执行查询得到 `{1,2,3}`。用 `VALUES` 提供三组真实角色编号后，`\d` 中整理角色名的表达式在两个数据库上均给出相同结果。普通表目前不能保存 `oid[]`。实际执行 `\d` 时，无索引表仍缺 `pg_policy`，有主键的测试表在更早的 `pg_index` 查询处停止。

用上一版建立普通表，新版首次打开后按外层记录收集并核对结果。分别在插入未提交及已提交时结束服务进程，再打开同一数据目录。未提交的行没有进入数组，已提交的行仍在正确位置。受测程序 SHA-256 为 `691776f692cb02fe10b6a02472500aca9b309894747e1b4c2bcd2400e329b5c0`。 [性能对照](performance-report-2026-10-30.md#array-subquery-cost-20261124)

本次运行的 5 套 C++ 测试全部通过，12 套协议测试中有 10 套通过。两套协议测试在上一版也有同样的差异。一套在方括号数组 `ARRAY[...]` 的维度出错时多发结果列说明，共六处。另一套在扩展协议执行 `SELECT 1 IN(SELECT 1/0)` 时多发结果列说明，共一处。全仓测试仍待运行。

<a id="roles-view-20261124"></a>
## 2026-11-24 · 查询数据库角色

对照 PostgreSQL 18.6 核对 `pg_roles` 的 13 列、真实角色编号和选项。简单与扩展协议覆盖按编号查询、原版 `psql` 列出角色的 SQL、带时区和小数秒的有效期、无限及空有效期。二进制结果核对字段类型、编号、密码掩码、连接数和密码有效期的字节。普通权限角色同样只看到掩码。 [协议回归](../tests/pg_roles_catalog_protocol_e2e_test.py)

原版 `psql` 18.6 的 `\du` 和 `\du role_catalog*` 均通过。`\du+` 仍缺用于读取角色注释的 `shobj_description`，`\drg` 仍缺 `pg_auth_members`，普通表的 `\d` 仍缺 `pg_policy`。从另一张数据库查询同一角色时，编号和密码掩码一致。 [性能对照](performance-report-2026-10-30.md#roles-view-cost-20261124)

从上一版建立的库启动新版，校验共享角色文件字节一致。改名及删除角色成功后强制结束服务，重启仍能查到原视图编号、已改名角色的原编号和密码掩码，已删除角色保持不可见。受测程序 SHA-256 为 `784d5bc1727dbcd562ee3bf13f87ab33f7d885decb327451f894684648d96deb`。

主协议在内的 11 套协议测试及 5 套 C++ 测试通过。同名用户表和视图在显式将 `public` 放到 `pg_catalog` 前面时仍可查询。全仓测试仍待运行。

<a id="partition-ancestors-20261124"></a>
## 2026-11-24 · 查询分区归属

在本项目和 PostgreSQL 18.6 上核对范围、列表和哈希分区根表，以及普通表、继承表、系统表、空输入和不存在的表。测试覆盖表名、编号、命名参数、同名表和函数、改名回滚、`WITH ORDINALITY`，也核对扩展协议中的 `regclass` 列描述和二进制编号。PostgreSQL 测试另从三级分区树的叶子查到根。 [协议用例](../tests/pg_partition_ancestors_protocol_e2e_test.py)

在原生测试中，按旧版目录格式登记子分区，使用真实父表分区定义和持久化的表编号。只有同名分区文件时，普通表仍返回零行。增加旧版标记后检查父表重复及缺失时报错，并验证有效的三级关系可在退出目录缓存后读回。 [原生用例](../tests/partition_ancestry_catalog_test.cpp)

用上一版创建范围分区根表及同名普通表。正常启动新版后，分区定义文件和表编号一致。分别在改名提交前和提交后强制结束进程，重新读取同一目录，核对根表名称、原表编号及普通表的两行数据。

原版 `psql` 18.6 的 `\d fk_child.payments` 已执行查找引用方的查询，随后在 `pg_catalog.pg_policy` 处报缺少目录。另以实际被引用表的编号运行 `psql` 发出的 SQL，两种协议都返回预期的外键定义。独立分区子表仍无法用 SQL 创建或挂载。显式 `LATERAL` 以及函数自行引用前面表中的列还有差距。 [性能对照](performance-report-2026-10-30.md#partition-ancestors-cost-20261124)

主协议用例在内的 13 套协议测试及 6 套 C++ 测试通过。验证覆盖独立执行的 `UNION ALL VALUES`，以及合并结果后再应用 `OFFSET` 和 `LIMIT`。最终验证程序 SHA-256 为 `a15e1d36223478a87a916213f02f6c912be8b0876965653b6d5e936e6483b156`。全仓测试仍待运行。

<a id="foreign-key-definition-20261124"></a>
## 2026-11-24 · 显示普通表外键的 SQL 定义

同一套用例在本项目和 PostgreSQL 18.6 上通过。普通和扩展协议核对原版 `psql` 用于查看本表外键的 SQL。`pg_get_constraintdef` 的一参数和两参数形式均返回 `text`。测试覆盖组合外键、带引号的表名和列名、搜索路径中遮挡同名表和同名函数、显式 `RESTRICT`、`CASCADE`、`SET NULL`、默认 `NO ACTION`、延后检查及 `NOT VALID`。找不到约束编号或参数为空时返回 SQL 空值。校验了以 `oid` 为参数的已准备查询，以及动作字段的来源、类型和值。 [协议用例](../tests/pg_foreign_key_catalog_protocol_e2e_test.py)

使用上一版生成的库，核对升级后的表定义文件字节和原约束编号。已合并保存的动作显示为原记录中的 `RESTRICT`。在增加外键和改名尚未提交或已提交时强制结束服务，重启后逐项核对定义、动作及原行值。上一轮的建表撤销及旧日志恢复用例也通过。 [升级说明](PACKAGING.md#外键目录升级)

主协议在内的 9 套协议测试及 5 套 C++ 测试通过。既有 `NOT VALID` 套件的 154 项检查全部通过。

用原版 `psql` 18.6 执行 `\d fk_child.payments`。上一版在查询当前表的外键时报缺少 `pg_get_constraintdef`，本次继续执行到查找引用当前表的外键，报告缺少 `pg_partition_ancestors`。已实现的函数适用于已登记的普通表外键。其他约束类型和更新或删除被引用行时的完整延期行为仍需补齐。受测程序 SHA-256 为 `dcaf0da3e9768b6ac5bd264cea85aa0ae8086a65c0596a8f639df19443d53a1b`。 [性能对照](performance-report-2026-10-30.md#foreign-key-definition-cost-20261124)

<a id="foreign-key-catalog-20261124"></a>
## 2026-11-24 · 查询普通表外键

用同一套 SQL 在本项目和 PostgreSQL 18.6 核对 17 个字段的名称、类型、来源和结果。用例覆盖跨模式的组合外键、延后检查、`NOT VALID`、验证旧数据、按引用方向查找、同名用户表、改名及删除后重新创建。扩展协议对声明为 `oid` 的参数执行查询，并核对 `smallint[]` 的二进制维度、元素类型和列号。上一版查询同一目录时返回 `42P01`。 [协议用例](../tests/pg_foreign_key_catalog_protocol_e2e_test.py)

从上一版创建并写入的库开始。正常重启后第一次登记旧外键，表定义文件的字节和表编号一致。分别在约束改名和删除尚未提交、已提交时强制结束服务，按各自预期核对约束记录和旧行。另在事务内建带外键的表，强制结束后核对新表及对应目录记录一同撤销。用上一版实际留下的 `CTUC2` 记录验证过原有建表恢复路径。 [部署说明](PACKAGING.md#外键目录升级) · [性能报告](performance-report-2026-10-30.md#foreign-key-catalog-cost-20261124)

单独删除被引用的表并使用 `CASCADE` 后，引用方的表保留，外键定义和目录记录一同删除。主协议在内的 7 套协议测试及 4 套 C++ 测试通过。既有 `NOT VALID` 套件在规定的 15 秒连接超时下完成 154 项检查。

原版 `psql` 18.6 的 `\d` 继续执行到约束定义函数处，报告缺少 `pg_get_constraintdef`。其他约束类型、分区约束、完整的外键动作和索引字段仍需补齐。受测项目程序 SHA-256 为 `f7d16aefa72313804ad0555fc695bc06122b0ce4320445da9455663bf5201fd7`。

<a id="catalog-oid-lookup-20261124"></a>
## 2026-11-24 · 缩小列信息查询的读取范围

上一版和本次版本均用普通及扩展协议执行原版 `psql` 的五列信息 SQL，逐项核对 7 个结果字段的名称、类型和值。PostgreSQL 18.6 通过同一用例。另用实际 `oid` 列验证两张目录各自查找、交叉连接、反向等号、重复编号、找不到的编号、SQL 空值、`OR` 和同名用户表。以普通表为外层的对照用例显式转换为 `text`。另行去掉转换后，旧版和本次版本的扩展协议把三个 `name` 结果描述为 `text`，这处类型差异仍待处理。 [协议用例](../tests/pg_collation_catalog_protocol_e2e_test.py)

本项目还检查能观察到的求值顺序。出现在编号条件之前的除零错误，以及编号为空而后续条件仍需计算时的除零错误，均返回 `22012`。正常升级及两次强制重启后重新执行完整列信息 SQL。未提交的新列没有出现，已提交的新列可继续查到，旧表编号及旧行结果通过核对。原版 `psql` 18.6 仍在后续外键查询报告缺少 `pg_constraint`。 [性能报告](performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

主协议测试在内的 9 套协议测试及 2 套原生测试通过。还有两套测试在上一版和本次版本上同样失败。`quantified_query_demand_protocol_e2e_test.py` 的扩展协议除零用例正确返回 `22012`，但比预期多一个结果描述。`owned_type_catalog_query_test.cpp` 的两项检查预期新库还未初始化目录，但建库时目录已经存在。全仓回归仍待验证。受测程序 SHA-256 为 `bebab18e7b16b2e02ef14adfb81dfff30e7418b21d8cb4b99615ca91489c1e40`。

<a id="collation-catalog-20261124"></a>
## 2026-11-24 · 查询列的排序规则

在本项目和 PostgreSQL 18.6 上核对 `default`、`C`、`POSIX`、`ucs_basic` 的 12 个目录字段。普通与扩展协议核对全部列名、编号、长度、来源及空值。二进制用例检查编号、名称、实现方式、布尔值、编码和区域设置。项目自带的三种规则核对各自编号，用户模式中名为 `pg_collation` 的表仍按搜索路径选择。 [协议回归](../tests/pg_collation_catalog_protocol_e2e_test.py)

用原版 `psql` 18.6 测量同一张五列表。旧版在列信息查询处报告缺少 `pg_collation`。新版通过了该查询，按原 SQL 分别核对五列的类型、默认值、可空信息和排序规则。完整 `\d` 仍会在下一条外键查询报告缺少 `pg_constraint`。 [查询示例](MANUAL.md#查询列的排序规则)

从旧版建立的库开始，正常升级后核对表编号、表定义文件字节与排序规则编号。分别在增加列尚未提交和提交后强制结束进程，重启后核对列是否存在、排序规则及原行的排序结果。原生执行检查还确认，前置表编号等值条件可先缩小读取的列范围，等值条件放在后面或出现在 `OR` 中时走完整读取。 [部署说明](PACKAGING.md#排序规则目录升级) · [性能报告](performance-report-2026-10-30.md#collation-catalog-cost-20261124)

主协议测试、另 8 套相关协议测试及 5 套 C++ 测试均通过。初版并行测试中有一次名称查找的测试连接关闭，旧版与初版的单独复测及最终版的并行运行均通过。全仓回归仍待验证。受测程序 SHA-256 为 `ed0defb48b7d7a596dba62d1969b0c4344e610415bb59334fb7ff39b3327eb37`。

<a id="column-default-expression-20261124"></a>
## 2026-11-24 · 查询常见列默认值

同一套回归在本项目和 PostgreSQL 18.6 核对实际默认值，包括正负整数、大整数、布尔值、含引号及空的文本、对象引用及含空值的对象数组。普通和扩展协议逐行核对节点、显示的 SQL、列类型及完成消息。二进制结果核对 `adbin` 的编号 194、来源列号 4 及完整数据字节。对象改名、查询不存在的关系、通过列别名和谓词读取、空参数及事务回滚也有覆盖。 [协议回归](../tests/column_default_expression_protocol_e2e_test.py)

原版 `psql` 18.6 可以通过 SQL 查询上述默认值。该轮 `\d` 找到列默认值所需字段和函数后，报告缺少 `pg_catalog.pg_collation`。普通运算、序列调用和生成表达式需要更多节点支持。选择尚未支持的表达式会报 `0A000`，只查该默认值的编号或对应列号仍可成功。 [后续排序规则验证](#collation-catalog-20261124) · [查询示例](MANUAL.md#查询列的默认值)

从旧版建立的数据目录开始。一次正常升级与两次强制重启均核对实际默认值及编号。首次读取前后目录文件字节一致。修改默认值但未提交时退出，恢复旧值和旧编号。提交后退出，恢复新值和新编号，原来写入的行仍可读取。并发测试核对写入线程和其他线程各自看到的目录。验证程序 SHA-256 为 `d494e0afa8c51bcc59eda4d45b13ef31271ab52b5f4feddd8822014951cbcf80`。 [并发回归](../tests/default_catalog_projection_concurrency_test.cpp) · [性能报告](performance-report-2026-10-30.md#column-default-expression-cost-20261124)

主协议测试、另 8 套目录及类型协议测试、6 套相关 C++ 测试均通过。全仓回归仍待验证。

<a id="format-type-20261124"></a>
## 2026-11-24 · 查询列类型、长度和精度

同一套测试在本项目和 PostgreSQL 18.6 上通过。用实际的 `pg_attribute.atttypid` 和 `atttypmod` 查询 9 列，核对整数、字符长度、负小数位、带时区的时间、时间戳、时间间隔、位串和数组。普通和扩展查询分别核对行、列类型和完成消息。扩展协议检查自动推断的 `oid` 与 `integer` 参数、二进制输入和输出、SQL 空值及未知类型编号。类型名核对包含受搜索路径遮挡的枚举及内置类型、带引号的名称、基于数组的域、临时模式以及事务内删类型和回滚。 [协议回归](../tests/format_type_protocol_e2e_test.py)

原版 `psql` 18.6 可运行相同 SQL 并显示 9 个列类型。旧版的 `\d format_a.format_probe` 因缺少 `format_type` 结束，受测版本执行到列默认值处，报告缺少 `pg_attrdef.adbin`。PostgreSQL 18.6 完整显示该表。受测版本另通过 5 种 `\dt` 用法。 [后续默认值验证](#column-default-expression-20261124) · [查询示例](MANUAL.md#查询列的类型)

从旧版建立的数据目录启动，核对全部列类型编号及长度信息。分别在增加 `varchar(24)` 列尚未提交和已经提交时强制结束进程。恢复后，未提交的列消失，已提交的列保留类型 `character varying(24)`，原来的列及记录可读取。5 项相关 C++ 测试、主协议测试及 10 套相关协议测试通过。全仓回归未运行。受测程序 SHA-256 为 `96018500e7fcc33b0480ff4a1e93ea4321288ac3116886ce8530081db095061a`。 [性能报告](performance-report-2026-10-30.md#format-type-cost-20261124)

<a id="pg-access-method-20261124"></a>
## 2026-11-24 · psql 列出普通表

原版 `psql` 18.6 在本项目和 PostgreSQL 18.6 上都通过五种列表示例。验证内容包括直接运行 `\dt`、按表名匹配、指定模式、改变搜索路径及当前连接的临时表。`\dt` 正确显示所属模式、名称、类型和所有者。在这次验证中，`\d` 可读取表访问方式，但列详情因缺少 `format_type` 结束。受测的 `\di` 缺 `pg_index`，`\d+` 的详细查询报告语法错误。 [后续列类型验证](#format-type-20261124)

同一套协议用例在两套数据库均通过。共用的七种访问方式核对编号、名称、种类和实际来源列编号。表、视图、B 树、复合 B 树、Hash 和 BRIN 索引核对 `pg_class` 的实际关联。项目另外核对 Bloom、全文索引、未开放的 `amhandler` 以及同名用户表。表转让所有者后，列表返回新所有者。单字节目录字段分别核对文本和二进制结果，二进制参数覆盖 0、非 ASCII 字节、引号、反斜线、SQL 空值及错误宽度。 [协议回归](../tests/pg_access_method_catalog_protocol_e2e_test.py)

从旧版创建的目录开始，首次升级后保留表和索引编号，表定义文件的字节保持一致。分别在 BRIN 索引创建后尚未提交和已经提交时强制结束服务。重启后，未提交索引消失，已提交索引仍有相同编号并能查到访问方式。原表数据可正常查询。主协议回归、12 套相关协议用例及 6 套 C++ 测试通过。全仓测试未运行。受测程序 SHA-256 为 `e4325c0fa6e14f05c71eeae60d90f0343990a1d156e683dfafecd77f030dc722`。 [部署说明](PACKAGING.md#访问方式目录升级) · [性能报告](performance-report-2026-10-30.md#pg-access-method-cost-20261124)

<a id="psql-catalog-discovery-20261124"></a>
## 2026-11-24 · psql 查表的名称和搜索路径

新增同一套协议回归，在本项目及 PostgreSQL 18.6 均通过。测试使用真实表编号，覆盖同名表、临时表在搜索路径中的优先级、表改名与回滚、删除后的编号、空值和未知编号。普通与扩展查询均核对结果行、列类型及完成消息。另检查正则筛选、隐式参数类型、带 `COLLATE` 的参数，以及关系编号输入和布尔结果的二进制报文。非法输入返回 SQL 错误，原连接能继续查询。事务内报错后可通过回滚恢复。 [协议回归](../tests/psql_catalog_discovery_protocol_e2e_test.py)

使用原版 `psql` 18.6 和 `-E` 在两个数据库中执行 `\d catalog_probe`、`\d+`、`\dt` 和 `\di`。旧版的 `\d` 和 `\d+` 在名称查找时失败。新版的这两条命令查到了目标表，继续读取表结构。`\d`、`\dt` 和 `\di` 报告缺少 `pg_am`。`\d+` 仍在第二条查询遇到语法错误 `42601`。

旧版建立的表在三次启动后均保留原编号。第一次正常升级启动，随后两次分别在表改名未提交和提交后强制结束服务。重新启动分别找回旧名称和新名称。主协议回归通过，中间版本还通过 16 套相关协议用例。另验证 5 套相关 C++ 测试通过。`expression_evaluator_test` 的正则检查通过，随后在新旧版均因 `between(unknown, integer, integer)` 中止。全仓测试未运行。受测程序 SHA-256 为 `691f9e12cc1881b038c12cbce4d97c05dfe00813d0cb6e31263bd2806d67fa16`。 [使用说明](MANUAL.md#按名称查找表) · [性能报告](performance-report-2026-10-30.md#psql-catalog-discovery-cost-20261124)

<a id="scram-libpq-20261124"></a>
## 2026-11-24 · 原版 psql 的 SCRAM 登录

通过 8 项定向检查，其中 4 项与 PostgreSQL 18.6 结果一致。测试分别使用空的认证用户名和与启动用户名一致的名称，确认能登录并执行查询，错误密码均返回 `28P01`。缺少用户名字段、用户名字段重复和空随机串均返回 `08P01`。显式填写的认证用户名与启动账户不符时仍拒绝登录。测试还逐字节验证身份验证挑战和服务端签名。 [协议回归](../tests/scram_libpq_protocol_e2e_test.py)

原版 `psql` 18.6 在旧版先因认证用户名为空而失败。在仅修复用户名的中间版本中，随后因认证响应多了一个结束字节而失败。正式版使用本地 TCP 的 `scram-sha-256` 规则成功登录，运行查询和 SQL 预编译分页，并在密码错误时拒绝连接。同一客户端也在 PostgreSQL 18.6 上验证了正确及错误密码。 [连接说明](MANUAL.md#18-网络服务)

15 步恢复检查从旧版目录开始，包含 2 次强制退出。两次启动后均核对原账户、错误密码、数据行和密码验证器文件字节。通过完整协议回归、另外 6 套相邻协议测试及 4 项原生测试。受测程序 SHA-256 为 `4013b757572de6296c61b40cc8cca17e2973bd3a316dc2849bba38435a8cbe8c`。 [性能记录](performance-report-2026-10-30.md#scram-libpq-cost-20261124)

<a id="sql-bound-page-20261124"></a>
## 2026-11-24 · 用 SQL PREPARE 和 EXECUTE 翻页

新版通过 57 项定向检查，其中 56 项也在 PostgreSQL 18.6 上通过。旧版 `dc3bc9b7` 有 35 项差异。检查覆盖未声明的参数类型、空值、负偏移优先报错、小数取整、二进制绑定、列的来源及 SQL 与扩展协议共用同一个预编译语句名。实际执行计划核对了编号范围、偏移和三条相同编号组成的并列组。即使结果列含有 `nextval()`，取 0 行时序列也保持原值。 [协议回归](../tests/sql_prepared_page_protocol_e2e_test.py)

另用 PostgreSQL 18.6 对照 792 组执行请求，覆盖正序和倒序的两种空值位置、普通分页及并列分页、有单边或双边范围的编号筛选、空边界、极大行数和负数错误。44 步恢复核对从旧版数据目录启动，包含 4 次强制重启。保存点回滚、旧快照、未提交修改、已提交修改以及重建索引与重写表之后均验证了实际结果和读取方式。 [重启回归](../tests/oid_column_recovery_protocol_e2e_test.py)

另通过 28 套相邻协议回归与 4 项原生测试。用 `psql` 18.6 在隔离目录中通过本地密码认证执行了手册示例。当时的两个分页版本均拒绝该客户端的 SCRAM 登录，随后已修复。受测程序 SHA-256 为 `ac71546a4b0f6af0ab269185e4e6cc8677b96f5d0fb8807262b25c24976b44fd`。 [SCRAM 登录修复](#scram-libpq-20261124) · [使用说明](MANUAL.md#对象编号) · [性能报告](performance-report-2026-10-30.md#sql-bound-page-cost-20261124)

<a id="bound-row-count-20261124"></a>
## 2026-11-24 · 通过客户端参数翻页

新版通过 50 项定向检查。43 项客户端行为与 PostgreSQL 18.6 对照一致，另外 7 项核对本项目的执行计划。旧版 `8c5e00c3` 有 43 项差异，包括未推断参数、缺少结果列说明、拒绝带参数的 `EXPLAIN`，以及同时遇到负行数与负偏移时的错误顺序。新测试覆盖复用同一条查询、文本和二进制输入、列的来源和类型、带括号与注释的参数、空值、零行、最大 `bigint`、小数取整、两处使用同一个参数及显式事务中的错误。三条相同编号跨过页尾时全部返回，按计划多查一条不同编号确认并列组已结束。 [协议回归](../tests/bound_row_count_protocol_e2e_test.py)

44 步恢复核对从旧版目录启动，包含 4 次强制退出重启。绑定查询在保存点回滚、未提交和已提交的键修改、旧快照、索引重建与 `VACUUM FULL` 后均返回预期的二进制结果。旧快照、串行化事务、存在不可由索引提供的空值时使用原有扫描路径。 [重启回归](../tests/oid_column_recovery_protocol_e2e_test.py)

另通过 27 套相邻协议回归及 4 项原生测试。手册中的分页语句已用客户端参数执行。当前验证覆盖最外层 `SELECT` 的直接参数，其中任意行数表达式和嵌套参数仍有兼容差距。受测程序 SHA-256 为 `30a0dcb6f8e4fb4f6113e4676d8c08ad0bce9760020a43564b48958d062109fa`。 [性能报告](performance-report-2026-10-30.md#bound-row-count-cost-20261124)

<a id="oid-page-20261124"></a>
## 2026-11-24 · 对象编号的排序分页

新版通过 92 项定向检查，其中 62 项也在 PostgreSQL 18.6 上通过，其余 30 项核对本项目的执行计划和读取行数。旧版 `8ef8b131` 有 24 项差异。测试覆盖正序和倒序、范围和偏移、按别名及列号排序、无符号编号跨过 2,147,483,647、带并列记录的分页、索引省略空值、部分索引和行级安全。160 条并列记录跨 B 树叶页读取，513 条并列记录使用表扫描。带参数的客户端请求核对类型编号 26、4 字节二进制结果、原表编号、列号和实际索引计划。 [协议回归](../tests/oid_ordered_page_protocol_e2e_test.py)

44 步恢复检查从旧版数据目录启动，包含 4 次强制退出并重启。测试核对旧事务快照、另一连接尚未提交的修改、保存点回滚、提交前后崩溃、重建索引及重写表。隔离目录里还单独核对了索引键与表行不一致，以及读取外部文本超出 `work_mem` 时的扫描回退。 [重启回归](../tests/oid_column_recovery_protocol_e2e_test.py)

4 项原生测试和 28 套相邻协议回归通过。既有时间和数组对照的 2,563 项输出与旧版逐字节一致，保留 240 项已知差异。手册示例执行通过。受测程序 SHA-256 为 `3043408918f941d34b9d0a538c0b54704c9010425cab357ac351572161de8ed1`。 [时间和数组对照](../tests/timetz_binary_result_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#oid-page-cost-20261124)

<a id="oid-range-20261124"></a>
## 2026-11-24 · 对象编号的范围查询

新版通过 80 项定向检查，其中 58 项也在 PostgreSQL 18.6 上通过，其余 22 项核对本项目的实际执行计划。旧版有 29 项差异，包括索引使用、十六进制比较和客户端参数类型。覆盖含端点和不含端点的比较、端点写在列名之前、十六进制和八进制输入、结果为空、上限 4,294,967,295、跨越 2,147,483,647、重复键、`NULL`、部分索引和大范围回退。行级访问策略下只返回有权读取的记录。`BETWEEN` 及大小比较会推断未声明的参数类型。客户端测试核对类型编号 26、4 字节二进制值、绑定后实际使用的索引及非法文本绑定的 SQLSTATE。 [定向回归](../tests/oid_range_protocol_e2e_test.py)

50 步恢复检查从旧版数据目录开始，包含 4 次强制退出并重启。覆盖保存点回滚、另一连接未提交的修改、提交前开始的旧快照，以及重建索引和重写表后的范围结果。旧快照和串行化事务使用表扫描。自动重启测试同时核对等值和范围查询。 [重启回归](../tests/oid_column_recovery_protocol_e2e_test.py)

4 项原生测试和 29 套相关协议回归通过。时间范围和分页、整数和位串范围参数、对象编号的已有连接及表写入均有覆盖。手册里的建表、建索引及查询示例执行通过。测试程序 SHA-256 为 `0f3a51f06865c6df916e7af7976e71918fb974e0d241f57396ca1687853da5ee`。 [性能报告](performance-report-2026-10-30.md#oid-range-cost-20261124)

<a id="oid-column-20261124"></a>
## 2026-11-24 · 在表中保存和恢复对象编号

新版和 PostgreSQL 18.6 均通过 77 项定向检查。旧版有 71 项差异，其中多数来自建表时不识别 `oid`。覆盖 0、空值、跨越有符号整数上限的值、十六进制和八进制输入、主键去重、普通索引，以及新增和转换列。写入检查覆盖文本导入失败后的整批回滚、`UPDATE FROM`、`MERGE` 和冲突时更新。二进制收发逐项核对值字节、列的来源、类型编号 26 和长度 4。 [协议回归](../tests/oid_column_storage_protocol_e2e_test.py)

重启回归检查未提交和已提交的索引键修改，并在重写表、重建索引后再核对二进制结果。另从旧版创建的目录起步，完成 54 步检查，包含保存点回滚及独立的旧程序降级试验。旧程序在恢复涉及新表定义时拒绝启动。新版保留未转换表的原定义字节。 [重启回归](../tests/oid_column_recovery_protocol_e2e_test.py) · [升级说明](PACKAGING.md#对象编号列的表定义)

4 项原生测试和 21 套相邻协议回归通过，覆盖已有对象编号连接、目录、时间列、文本导入和合并写入。测试程序 SHA-256 为 `0dad4f6e86ac0a06221dc2b8fd733358df91ae84306570542c59cfda2cc6c318`。 [性能对照](performance-report-2026-10-30.md#oid-column-cost-20261124)

<a id="integer-cast-join-limit-20261123"></a>
## 2026-11-23 · 用转换后的整数连接时只读取需要的行

新版通过 32 项定向检查，其中 29 项也在 PostgreSQL 18.6 通过。旧版有 11 项差异，包括连接后筛选失效、越界转换、二进制结果的列说明和执行计划。覆盖 `::oid`、`CAST(… AS pg_catalog.oid)`、整数转换、重复匹配、空值和完整外连接。另查了 `WHERE`、排序、`OFFSET`、只读事务和错误后继续查询。 [定向回归](../tests/integer_cast_join_demand_protocol_e2e_test.py)

执行计划显示 `LIMIT 0` 没有读两侧数据，第一对就匹配时 `LIMIT 1` 在两侧各读 1 行。若后续行的 `bigint` 无法转成 `oid`，第一条有效匹配仍可返回。排序需要该行时返回 `22003`。二进制检查比对两条记录的实际字节，也核对两个结果列的原表编号、列号、类型长度和格式。 [执行与计时对照](performance-report-2026-10-30.md#integer-cast-join-limit-cost-20261123)

30 步恢复检查使用旧版目录，包含三次强制退出和重启。覆盖保存点回滚、未提交写入、提交后恢复、只读事务和删除匹配行。5 项原生测试和 18 套相关协议回归通过。另一套派生查询与 `WITH` 回归的 139 项输出逐项相同，其中有 96 项既有差异。受测程序 SHA-256 为 `cdce8911323957c066e2e01ead054b6f74881066bfbc6a4f0193a6ff0b603e26`。

连接键为子查询输出中的直接整数转换时可以用这条路径，域、任意计算及派生连接外层的参数筛选仍需要单独处理。后续版本已支持普通表存储 `oid`。 [已有参数用例](#oid-join-20261123) · [列存储](#oid-column-20261124)

<a id="oid-join-20261123"></a>
## 2026-11-23 · 用对象编号直接定位连接候选行

新版通过 40 项定向检查，其中 35 项对照 PostgreSQL 18.6，也在旧版通过。其余 5 项核对执行计划。覆盖内连接、三种外连接、两侧交换、重复编号、空值、零、跨越有符号整数上限的编号，以及最大的 32 位无符号编号。用同一个语句分四次传入二进制参数，逐次核对返回的值字节和类型。 [定向回归](../tests/oid_equality_join_protocol_e2e_test.py)

普通测试中，右侧访问次数从 30 降到 9。右侧为连续编号时从 20 降到 6。在目录查询中从 160 降到 27。带 `LIMIT 0` 时访问零行，带 `LIMIT 1` 时访问到第 4 行命中后就停。原生检查核对了以实际对象编号为准、降序接近编号上限，以及无法解码时继续原比较。

27 步恢复检查以旧版数据目录开始，共三次强制退出并重启。核对保存点回滚、未提交写入退出、提交后恢复及删除右侧匹配行。上轮 43 步继承恢复检查及 16 套相关协议回归也通过，包含已支持的整数、数组和多表连接。受测程序 SHA-256 为 `c811be72f80fcd7e4e238e6b2c0bc05b83c02c6522f91eba7e048e6af0f2c3f7`。 [性能实测](performance-report-2026-10-30.md#oid-join-cost-20261123)

本轮连接回归使用保存为 `bigint` 的值，在查询里转为 `oid`。扩展协议另测过把参数筛选放在两个派生表连接的外层 `WHERE`，当时两个版本在该用例都返回了未筛选的行。通过检查的二进制用例把参数放在连接输入里。 [后续的列存储](#oid-column-20261124)

<a id="pg-inherits-20261123"></a>
## 2026-11-23 · 查询一张表的直接父表

新版和 PostgreSQL 18.6 均通过 37 项定向检查。旧版有 17 项差异，包括系统目录缺失后的后续失败。用例检查普通表的直接关系、跨 schema 同名表、一级和多级继承、真实的表编号、父表顺序、改名和删除。解除中间父表后，剩余序号保留为 `1` 和 `3`，重新加入时取 `4`。扩展协议检查系统表编号 `2611`、四列的原始列号及 `oid`、`integer` 和 `boolean` 的二进制字节。另测同名用户表在默认搜索路径和显式指定搜索路径下的解析。 [定向回归](../tests/pg_inherits_protocol_e2e_test.py)

43 步恢复检查从旧版的数据目录启动，包含四次强制退出和重启。逐项核对旧格式、未提交变更、保存点回滚、提交后的关系和父表改名。父表扫描仍返回子表数据。独立检查确认读取者不会见到另一连接未提交的继承关系。本轮在 100 毫秒锁等待设置下收到 `55P03`，提交后读到新关系。文件出现重复的父表序号时返回 `XX001`，恢复有效文件后能再次查询。 [升级说明](PACKAGING.md#继承目录格式)

三项原生测试及 14 套相关协议回归通过。另一套带引号的目录回归原有 20 项差异，逐项比较结果相同。单独执行手册中的查询，并验证移动表所在的 schema 或改名 schema 后，表编号和父表查询结果保持一致。显式插入和删除系统表均被拒绝，本项目在受测用法分别返回 `42P01` 和 `3F000`。

系统目录覆盖有 SQL 表编号的普通继承。独立分区、分区索引和正在解除分区的状态仍待实现。行类型编号由本地目录分配。受测程序 SHA-256 为 `0e19d2c9481fbd926e523e2ac30b65bbd714e5b44f817b01381c50e7c0e84f40`。 [性能对照](performance-report-2026-10-30.md#pg-inherits-cost-20261123)

<a id="qualified-inheritance-20261123"></a>
## 2026-11-23 · 继承关系使用完整的父表名

新版和 PostgreSQL 18.6 均通过 52 项定向检查。基线 `027f0cd7` 有 33 项差异，其中包含继承未建成导致的后续失败。用例覆盖同名父表、未加引号的大小写折叠、含点和双引号的名称、多个父表的列及默认值合并、扩展协议建表、在同一条 ALTER 中加入继承和新增列、解除继承，以及找不到 schema、找不到父表、重复父表和无效列表。普通视图和物化视图返回 `42809`。比对错误码、完成与就绪消息、查询行值和列类型。 [定向回归](../tests/qualified_inheritance_protocol_e2e_test.py)

从基线的数据目录开始完成 52 步恢复核对，包含 4 次强制退出并重启。检查旧继承关系、未提交建表撤销、在保存点内加入第二个父表并回滚、提交后恢复、父表改名、解除并改接同名父表，以及删除子表后的图清理。直接核对持久化的物理父子表名。两个原生测试和七套相邻协议回归通过。 [原生回归](../tests/alter_inherit_test.cpp)

独立目录检查确认两个 schema 下同名表的 `relhassubclass` 值彼此独立。表名含竖线时，建立关系返回 `0A000`，继承文件保持原字节，失败的建表也未留下子表。受测程序 SHA-256 为 `5e1227cf7c738e6ea9a0f18dfc41a3de63a808067d8954909dc60e7794149a21`。 [性能报告](performance-report-2026-10-30.md#qualified-inheritance-cost-20261123)

<a id="timetz-ties-20261123"></a>
## 2026-11-23 · 带偏移时间的并列分页

新版通过 81 项分页检查，其中 52 项在 PostgreSQL 18.6 上也通过。其余 29 项核对本项目的执行计划和实际读取量。旧版 `e481670a` 的五项计划没有使用提前停止的分页索引路径，返回值检查通过。新增用例覆盖正序、倒序、跳过并列组中的部分行、按别名和列号排序、同一 UTC 时钟但偏移不同、空值排在开头或结尾、范围刚好结束，以及 513 行并列时的完整回退。文本和二进制时间参数返回同样的三个并列值。序列值检查表明页尾后第一条不同记录仍会由现有分页执行器读取。 [定向回归](../tests/timetz_ordered_page_protocol_e2e_test.py)

4 项原生测试通过，覆盖 B 树跨叶页的并列组、逆向读取、首次不同键和页数或候选数不足时清空结果。独立隔离测试用一个完整但值已过期的索引替换文件，核对页尾后本应并列的记录仍能通过表扫描返回，重建后恢复索引分页。 [原生检查](../tests/bptree_topology_corruption_test.cpp)

65 步恢复验证从旧数据目录开始，包含四次强制退出并重启。覆盖并发写入后的旧事务读、保存点回滚、已提交和未提交更新、索引重建、`VACUUM FULL`、串行化读取和边界探测行超出 `work_mem`。10 套相邻协议回归通过。时间和数组对照中的 2,563 项逐条比较，240 项已有差异没有变化。 [时间和数组对照](../tests/timetz_binary_result_protocol_e2e_test.py)

投影计算若在第一条不同记录上除以零，新版和 PostgreSQL 18.6 都返回 `22012`。该用例中 PostgreSQL 先发出三行，本项目在排序准备时报告错误。位于探测行之后的除零在两边的索引分页计划中都未触发。受测程序 SHA-256 为 `b8626e328529440657ed10238487ffc5027730abfbfc4c05ef0a22623453b589`。 [性能报告](performance-report-2026-10-30.md#timetz-ties-cost-20261123)

<a id="timetz-page-20261123"></a>
## 2026-11-23 · 按带偏移的时间排序翻页

新版通过 53 项定向检查，其中 32 项也在 PostgreSQL 18.6 上通过。其余 21 项核对实际计划和读取行数，旧版有 14 项未使用排序分页路径。覆盖主键、普通索引、两种方向、`OFFSET`、按别名和列号排序、范围、空值、较大页、部分索引和 `WITH TIES`。单独核对一次文本和二进制返回的列来源、列号、精度与值字节。 [定向回归](../tests/timetz_ordered_page_protocol_e2e_test.py)

4 项原生测试通过。B 树测试核对了正反向只读一个叶页、反向穿过包含重复键的边界，以及损坏叶链的报错。另在隔离数据目录中核对索引键与表值不一致时回表排序、重建后重新用索引，以及外部文本超过 `work_mem` 时完整回退。 [原生测试](../tests/bptree_topology_corruption_test.cpp)

72 步恢复核对从旧版目录开始，经过 4 次强制退出。覆盖保存点回滚、已提交和未提交更新、并发写入后的旧快照、索引重建及 `VACUUM FULL`。串行化事务和强制行访问策略的直接列读取仍使用表扫描。

旧有时间等值、范围、精度和存储回归通过，复合主键和既有范围判断回归也通过。时间和数组对照仍有 240/2,563 项既有差异，逐条核对没有新增失败。 [时间和数组对照](../tests/timetz_binary_result_protocol_e2e_test.py)

初版程序 SHA-256 为 `d6924a446c6886fa5395bfff989d1005adcc26f0536d4368431df33633ca404b`。该版覆盖普通表的单列排序小页。带并列记录的分页见上方更新。 [实现对照](postgresql-comparison.md#timetz-page-comparison-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-page-cost-20261123)

### 排序分页去掉重复的表结构查询

修改后的版本和 `46288d88` 都通过 56 项分页回归。新增的 3 项核对文本和二进制返回的列来源、列号、类型长度、精度与值字节，以及同表整数主键分页。35 项共享检查在 PostgreSQL 18.6 上通过。另有 15 项检查覆盖带引号的限定名、输出别名、源列改名、继承、`ONLY`、非法列名后的连接复用，两个版本和 PostgreSQL 18.6 均通过。 [分页回归](../tests/timetz_ordered_page_protocol_e2e_test.py)

新版通过 13 套相邻协议回归、4 项原生测试、包含 4 次强制重启的 72 步恢复检查和 4 项回退检查。时间和数组对照的 2,563 项逐条复核，既有的 240 项差异没有变化。受测程序 SHA-256 为 `646470b4683694cd7fc6f28ba7ee54ea5539ae97f6d4b2bd18bc168f65d50696`。 [时间和数组对照](../tests/timetz_binary_result_protocol_e2e_test.py) · [性能复测](performance-report-2026-10-30.md#timetz-page-dispatch-cost-20261123)

<a id="timetz-range-20261123"></a>
## 2026-11-23 · 带偏移时间的范围查询

新版通过 56 项定向检查，其中 36 项也在 PostgreSQL 18.6 上通过，其余 20 项核对本项目的实际执行计划。旧版有 14 项差异，其中 11 项没有使用索引，1 项对具有相同 UTC 时钟的值过滤错误，2 项把无效输入当成没有匹配结果。用例覆盖开放和闭合端点、反向谓词、`BETWEEN`、`SYMMETRIC`、`NOT BETWEEN`、空值、舍入后再比较、矛盾范围、部分索引和候选很多的范围。文本和二进制协议都核对了两个范围参数及其返回值。 [定向回归](../tests/timetz_range_protocol_e2e_test.py)

原生 B 树测试覆盖分隔键两侧的重复值、找不到结果、读取预算和平级链损坏。恢复从旧版建立的数据目录开始。72 步检查包含 4 次强制退出和重启，覆盖已提交与未提交的索引键修改、保存点回滚、`REINDEX`、`VACUUM FULL` 和旧事务版本。串行化事务及强制行访问策略下的直接列读取继续走表扫描。 [原生检查](../tests/bptree_topology_corruption_test.cpp)

4 项原生测试通过。时间等值索引、存储、精度、常用 `BETWEEN` 和复合主键协议回归通过。时间等值回归第一次在建表阶段超时，改用内存盘复跑通过 44 项。较大的时间和数组对照仍有 240/2,563 项既有差异，逐条核对无新增失败。 [时间和数组对照](../tests/timetz_binary_result_protocol_e2e_test.py)

受测程序 SHA-256 为 `0ed26b1a0a70404e2f9da19c6882b69ae6f83a5b6b28408c8a1498d8386f016a`。本轮覆盖普通表的单列范围，附加复杂表达式和 `NOT BETWEEN` 仍由常规筛选计算。 [实现对照](postgresql-comparison.md#timetz-range-comparison-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-range-cost-20261123)

<a id="timetz-index-20261123"></a>
## 2026-11-23 · 按带偏移的时间使用索引

新版通过 44 项定向检查。PostgreSQL 18.6 也通过其中 34 项 SQL 和协议检查，其余 10 项核对本项目的实际执行计划。旧版有 11 项结果不同，其中 8 项未选到索引，3 项把无效时间当作查不到数据。测试覆盖主键、普通单列索引、重复值、微秒与秒级偏移、反向比较、显式舍入、空值、无效偏移和索引删除。扩展协议核对文本与二进制参数，以及在同一命名语句上反复绑定不同值后的返回行和列格式。 [定向回归](../tests/timetz_index_protocol_e2e_test.py)

另有 6 项计划检查，覆盖扩展协议下实际执行 `EXPLAIN ANALYZE`、拒绝冲突的索引文件名以及拒绝后仍能查询原表。旧版建立数据目录，新版从同一目录接手。72 步恢复核对包含 4 次强制退出和重启，覆盖已提交与未提交的时间键修改、保存点回滚、`REINDEX`、`VACUUM FULL`、另一个连接写入后的旧快照，以及串行化读和强制行访问策略下的表扫描。策略核对使用直接列读取。表达式投影仍有既有的策略执行差异，属于暂缓的权限范围。 [暂缓范围](deferred-scope.md)

另用独立目录模拟同名的普通索引与表达式索引记录。无论两条记录如何排序，重启后均使用表扫描并返回正确结果。恢复为唯一索引记录后重新使用索引，共通过 4 项检查。

4 项原生测试通过，覆盖时间存储、排序和 B 树损坏处理。此前的时间存储和精度协议分别通过 39 项和 90 项。空索引等值与长文本主键回归也通过。16 套相邻协议回归中 13 套通过，另外 3 套仍分别有 203/1,806、18/408 和 215/2,362 项差异。原有 2,563 项时间和数组对照仍有 240 项差异，逐条核对通过与失败的结果，未发现新增失败。 [原有时间对照](../tests/timetz_binary_result_protocol_e2e_test.py)

受测程序 SHA-256 为 `e41a854900d04acf85b882d672d1b43a187adcd7b45fb133f233044b4bc2bab4`。本次验证集中在普通表的单列等值查询。复合索引和部分索引的条件推断仍待覆盖。单列范围查询见上方本轮验证。 [实现对照](postgresql-comparison.md#timetz-index-comparison-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-index-cost-20261123)

<a id="timetz-storage-20261123"></a>
## 2026-11-23 · 普通表保存带 UTC 偏移的时间

新建 `TIMETZ` 标量列使用 `TCM1` 标记 `2`。固定行和含变长字段的行都保存 8 字节本地微秒加 4 字节向西的偏移秒数。写入按列精度舍入。排序和索引键按换算后的时钟、再按偏移秒数排序。等值查找按真实值匹配 `12:00:00.1` 和 `12:00:00.10`，查找条件的小数位数独立于列声明。

新版和 PostgreSQL 18.6 均通过 39 项定向测试，旧版有 28 项差异。覆盖默认值、`INSERT`、`UPDATE`、`DELETE`、精度修改、主键冲突、`REINDEX` 和 `COPY FROM STDIN`。二进制结果核对原列位置、类型、声明精度及数据字节。另用 137 行固定输入核对 72 组交换，涵盖 0、2、6 位精度以及简单查询、扩展查询文本和二进制结果。 [定向测试](../tests/timetz_storage_protocol_e2e_test.py)

另通过 4 项原生测试和 16 套相邻协议测试。既有的 2,563 项时间类型与数组对照仍有 240 项差异，逐项比对没有新增失败。独立的 1,806 项和 2,362 项时间对照分别仍有 203 项和 215 项差异，物理微秒存储对照仍有 18 项排序差异。 [原有时间对照](../tests/timetz_binary_result_protocol_e2e_test.py)

46 步磁盘核对包含四次强制退出。新版读回旧版写入的空值、整数占位和相邻字段。直接升级含占位整数的旧列会拒绝，数据与原表定义可继续读取。将该占位值改为空后，重写列即可写入带偏移的时间。随后验证保存点、未提交与已提交写入、重建索引及 `VACUUM FULL` 后的重启读回。原生布局测试直接核对存储字节与无效标记的处理。 [原生布局测试](../tests/temporal_storage_layout_test.cpp) · [版本边界](PACKAGING.md#时间列存储与版本边界)

受测程序 SHA-256 为 `c50349aa6416e00d29bb7cddb90a2e8fe1445b3d3a6336468d7ea987765059a7`。会话时区、命名时区和完整数组存取仍有差距。 [实现对照](postgresql-comparison.md#timetz-storage-comparison-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-storage-cost-20261123)

<a id="timetz-precision-20261123"></a>
## 2026-11-23 · 带时区时间的精度和二进制参数

SQL 转换把带数值偏移的本地时钟先读到微秒，再按 `TIMETZ(p)` 的 0 到 6 位精度舍入。偏移按秒独立保存到结果，可保留 `-00:00:07` 等值。比较、标量二进制结果和已声明的文本参数共用同一个解析器。协议中明确声明为 OID 1266 时，二进制参数的 12 字节内容是本地微秒和向西偏移秒数。

定向测试共 90 项，核对文字结果、二进制值、字段类型与精度、语句完成消息和连接就绪状态。用例包括午夜 `24:00:00`、两次不同精度的转换、多个偏移写法、空值、无效值后重新绑定，以及二进制输入的长度、时钟和偏移范围。 [定向测试](../tests/timetz_precision_protocol_e2e_test.py)

新版与 PostgreSQL 18.6 均通过 90 项，旧版有 49 项差异。已有的 2,563 项时间类型与数组对照中，差异从 313 项降至 240 项，没有新增失败。该对照包含之前独立运行的 2,362 项和 1,806 项，二者的差异分别从 252 降到 215 项和从 214 降到 203 项。此外，13 套相邻协议测试和 4 个原生测试通过。物理微秒存储测试中的 18 项既有差异与旧版日志一致。 [全量对照入口](../tests/timetz_binary_result_protocol_e2e_test.py) · [原生存储测试](../tests/temporal_storage_codec_test.cpp)

在旧版写入的 `text` 表上做 27 步恢复核对，使用三次强制退出。新版在旧数据目录中读取原值并转换成 `TIMETZ(2)`，核对文本与二进制结果。测试还检查保存点回退，以及提交前和提交后重启的数据可见性。

另与 PostgreSQL 直接交换 38 组请求，旧版有 33 组差异，新版有 5 组差异。五组分别属于 `TIMETZ` 列写入及读回、客户端未声明类型时的参数描述。命名时区、会话偏移推断和其他时间声明也仍有差距。

测试程序 SHA-256 为 `96ef09e2fb31d54a2a81b2b31515feee9070f9a3e2c748fe047ea31a4cce2738`。 [实现对照](postgresql-comparison.md#timetz-precision-comparison-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-precision-cost-20261123)

<a id="temp-prepare-subqueries-20261123"></a>
## 2026-11-23 · 准备语句时检查临时表引用

原版对部分新查询写法漏记了准备阶段访问的临时表。新版遍历 `IN`、`NOT IN`、`ANY`、`SOME` 和 `ALL` 的两侧，覆盖多行 VALUES 的行数表达式、`WITH` 写入、表函数参数及协议 `EXPLAIN` 查询。SQL `PREPARE` 和后续执行保留原始语句正文。字符串中的 SQL 外观文本及同名公共表表达式在测试中都可正常使用。只准备含序列调用的语句时，序列没有消耗编号。 [协议回归](../tests/temp_prepared_access_protocol_e2e_test.py)

与 PostgreSQL 18.6 对照 55 个准备和事务组合，含 43 个拒绝和 12 个允许继续的用例。核对语句准备状态、事务命令结果、SQLSTATE、就绪状态和普通表的写入回滚。旧版有 32 个组合错误地允许准备事务，新版全部匹配。扩充后的定向协议入口在两端均通过。共通过 20 个定向及相邻协议入口和 4 个原生测试。

31 步磁盘验证包含 4 次强制退出和重启。新版可完成旧版落盘的已准备事务，拒绝临时访问后没有生成已准备事务文件。在保存点回滚、拒绝后重启以及准备事务前重启的用例中，普通表没有新增记录，临时表也按连接生命周期清理。最后核对另一笔已准备的普通事务可以在重启后回滚。 [两阶段事务回归](../tests/prepared_transaction_test.cpp)

另行插桩记录准备阶段临时表检查中调用分词函数的次数。计时使用没有插桩的程序。

| 查询 | 旧版 | 新版 |
| --- | ---: | ---: |
| 常量查询 | 1 | 0 |
| 带 32,640 字节字符串 | 1 | 0 |
| 256 行 VALUES | 256 | 0 |
| 引用临时表的子查询 | 2 | 1 |
| 按普通表主键取一行 | 1 | 0 |

受测程序 SHA-256 为 `0ed7f982a01f3201b9bdcfb89204de13bd7de37083f44e8eed0073a093efe664`。 [性能报告](performance-report-2026-10-30.md#temp-prepare-subqueries-cost-20261123)

<a id="extended-query-syntax-20261123"></a>
## 2026-11-23 · 扩展查询消息内共用语法分析

验证语法、识别查询形状和准备字段说明时，能共用同一条原 SQL 的解析结果。语法树随本条消息结束而释放。类型和目录检查仍在各自原有阶段执行，绑定后的 SQL 仍走原来的路径。

单独为解析函数加计数，逐条统计完全相同的原 SQL 经过 `parseForBinding` 的调用次数。数字包含仍需独立解析的类型绑定步骤。绑定阶段一列涵盖 `Bind + Describe + Execute + Sync`，只计原 SQL。实际计时使用常规构建。

| 查询 | 准备 | 描述 | 绑定、描述和执行 |
| --- | ---: | ---: | ---: |
| 常量查询 | 28 → 5 | 12 → 4 | 44 → 27 |
| 整数范围与未声明参数 | 25 → 4 | 9 → 2 | 21 → 6 |
| 位串范围与两个未声明参数 | 25 → 4 | 9 → 2 | 21 → 6 |
| 48 个分支的 CASE | 25 → 5 | 11 → 4 | 24 → 9 |
| 128 行 VALUES | 27 → 5 | 12 → 4 | 33 → 16 |
| 整数主键范围取一行 | 31 → 9 | 12 → 5 | 45 → 30 |

40 个协议入口和 4 个原生入口通过。用 104 条整数及位串范围语句核对 736 次交换，结果与上一版本和 PostgreSQL 18.6 一致。成功响应逐字节核对，错误核对 SQLSTATE、消息顺序和就绪状态。另用六条计时语句核对三阶段全部报文，包括长 CASE 和多行 VALUES。37 步恢复用例覆盖旧版落盘数据、未提交更新及已提交更新后的强制重启，重启后用文本和二进制参数读回正确结果。 [范围参数回归](../tests/integer_between_parameter_protocol_e2e_test.py) · [网络协议回归](../tests/postgres_protocol_test.py)

两项既有差异仍可复现。临时表查询的一项 `PREPARE TRANSACTION` 测试在两版均意外成功，去掉随机表名后日志一致。时间类型和数组协议入口两版均为 2,362 项中 252 项差异，日志逐字节一致。受测程序 SHA-256 为 `d4357eb19933d0ad087ecabe97d8c38aacb04e6822b3a9485df34f5ae93523b9`。 [计时与复现方法](performance-report-2026-10-30.md#extended-query-syntax-cost-20261123)

<a id="between-bind-types-20261123"></a>
## 2026-11-23 · 查询范围时根据第一项比较确定参数类型

对于只返回一个范围判断、没有 `FROM` 的受支持查询，数据库在处理 `Parse` 时可根据整数或位串的比较确定未声明的参数类型，再按 SQL 中的编号返回参数描述。相同参数重复使用时，后面的转换沿用已确定的输入类型。缺少类型依据的参数仍返回 `42P18`，没有匹配比较运算符的输入返回 `42883`。 [整数参数回归](../tests/integer_between_parameter_protocol_e2e_test.py) · [位串参数编号回归](../tests/bit_between_parameter_position_protocol_e2e_test.py) · [重复参数与转换](../tests/bit_between_cast_parameter_protocol_e2e_test.py)

三个此前失败的协议入口共 640 项，另有显式转换入口 90 项。四个入口在新版和 PostgreSQL 18.6 上都通过。另用 104 条语句比较了 736 次协议交换，成功响应的消息类型与正文逐字节相同，24 个错误响应的 SQLSTATE、消息次序和就绪状态一致。基线有 29 条语句的交换结果不同。测试覆盖普通、`ASYMMETRIC`、`SYMMETRIC` 及其否定形式，以及反向参数编号、同一参数重复出现、未使用的参数、文本和二进制输入、空值。全部 12 个范围协议入口、3 个相邻协议入口和 4 个原生入口通过。

37 步持久化核对包含从旧版写入的数据目录启动新版、一次未提交更新后的强制退出，以及一次提交后的强制退出。每次从持久表取回整数和位串，再通过文本及二进制参数执行范围查询。提交状态、编号、参数类型和结果均符合预期。受测程序 SHA-256 为 `455b67b18eacf77b0e98729b49b1b5226f22635650895653bfb29eda1a05f1de`。 [对照计时与复现方式](performance-report-2026-10-30.md#between-bind-types-cost-20261123)

<a id="primary-key-projection-20261123"></a>
## 2026-11-23 · 主键分页按需读长文本

普通表用单列有符号整数主键读取一页或符合条件的小范围时，可以跳过未用列的外部长值。读取仍检查行位置、主键、空值和事务可见性。无法确认所需列时保留原来的完整读取，包括返回虚拟生成列或执行相关子查询。测试使用 64 KiB 的 `work_mem`，核对只取编号、只取一个长文本列、在预算不足时回退读取全列，以及对短标签判空，检查 `EXPLAIN ANALYZE` 是否实际使用索引及其读取的列数。 [分页回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

长文本取页接口在宽表上只取 128 个编号时从 245 次降到 0 次，两版均核对 128 行，并各调用普通表取页接口两次。只取短标签时从 123 次降到 0 次。倒序返回一列长文本的查询从 67 次降到 32 次。对长文本列判空、只返回编号的查询从 46 次降到 22 次。返回全列仍为 62 次。上述计数包括缓冲池命中。

40 组查询与参数共核对 134 份响应，旧版、新版和 PostgreSQL 18.6 逐字节一致。覆盖三个整数宽度、正反向和范围读取、CASE、空值及命名语句的文本和二进制参数。通过 28 个定向协议入口和 6 个原生入口。另有 9 个既有范围协议入口通过，3 个继续输出与旧版逐字节相同的参数阶段差异。

90 步持久化验证覆盖旧版写入的数据、并发更新、事务快照、保存点、强制退出、行级权限和重建旧版索引。隔离故障测试在停机后暂时移走专用表的长文本文件。旧版的编号查询报 `XX000`，新版仍返回完整编号。两版选取长文本都报 `XX000`。原文件恢复后重新启动，两版都能返回编号和完整长文本，原文件标识和内容校验值吻合。受测程序 SHA-256 为 `fa0b6d22b9ecb4c833d4b14ba09c878c47acae4d6b8d70c44efe369e9e95a42c`。 [性能与复现 SQL](performance-report-2026-10-30.md#primary-key-projection-cost-20261123)

<a id="ordered-heap-pages-20261123"></a>
## 2026-11-23 · 分散存放的记录按表页分组读取

按单列整数主键分页时，一批最多 256 个候选。只有一张表页会在本批被重复访问时，才尝试按表页分组。每条记录继续核对行位置、主键、空值和事务可见性。读完一批后按原索引顺序返回。需要边读边用空值条件填满页面的查询沿用原来的分批读取。 [分页回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

用同一组数据记录读取阶段的取页接口调用次数，包含从缓冲池取得的页。分散表正序取 128 行从 128 次降到 10 次。倒序跳过 19 行再取 512 行从 531 次降到 28 次。倒序跨两段翻页从 117 次降到 19 次。同时返回 600 字节文本列时，从 136 次降到 26 次。顺序存放的 512 行均为 3 次，分散表判空分页均为 207 次。

127 组语句及参数共得到 463 份响应，和旧版及 PostgreSQL 18.6 逐字节一致。用例涵盖三个整数宽度、极值、命名语句的文本和二进制参数、正反方向、跨批次和区间分页，以及空值和单独存放的大字段。额外核对上一轮 `OR` 查询的 803 份响应，结果与上一版一致。

23 个定向协议测试入口和五个原生测试通过。另有九个已有范围协议测试通过，三个继续报告与上一版相同的参数错误阶段差异。 [原生索引检查](../tests/bptree_topology_corruption_test.cpp)

90 步磁盘测试使用分散写入的数据，覆盖旧快照、并发提交、保存点、两次强制退出、行级权限、旧索引以及重建。受测程序 SHA-256 为 `8ccbf5b5124990f8fef17023cb75ac21b9ddbacab3ebc153f68baf900d71e524`。 [测试用时与复现 SQL](performance-report-2026-10-30.md#ordered-heap-pages-cost-20261123)

<a id="integer-primary-or-20261123"></a>
## 2026-11-23 · 合并 `OR` 连接的整数范围

普通表上，同一整数主键的等值、大小比较和 `BETWEEN` 可以在 `AND` 与 `OR` 中组合。重叠或紧邻的范围合并后才读表。读取全部结果时，每次最多检查 256 个候选，候选跨过半数表页时改走表扫描。无排序的小页沿用表内顺序，按主键分页时可以跨段读够 `OFFSET` 和 `LIMIT` 后停止。已编好的整数范围也可用于普通列的表内筛选和计数，`IS NULL` 按实际空值判断。 [分页与计数回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

8,192 行的测试表中，读两段并返回 32 行的查询从三次表扫描累计 8,224 行降到一次索引读取 32 行。三段查询只读 63 行。去重后有 256 个集中候选时仍可用索引，257 个候选或分散存放的 128 行改为读表。倒序取 8 行读 8 行，倒序跳过 16 行再取 24 行读 40 行。跨段并筛掉空值后取 20 行读 173 行。

230 组语句及参数共得到 803 份响应，全部与 PostgreSQL 18.6 逐字节一致。涵盖整数最值、重叠、混合宽度、`NULL`、嵌套条件、随机边界、参数复用和有副作用的对照。旧版在 12 条排序查询上曾返回文本顺序，对应 36 份响应不同。新版对两类无法使用整数区间的条件仍用整数排序，覆盖跨列条件和小数端点。

23 个定向协议测试入口和六个原生测试通过。额外核对普通和显式 `BETWEEN` 共 1,476 份响应，与基线一致。另有九个现有范围协议测试通过，三个继续报告与基线逐字节相同的参数错误阶段差异。

共 90 步磁盘验证，覆盖并发更新把主键移到另一段后两个快照的可见结果、旧快照回退、行级权限、保存点、两次强制退出、旧格式索引和重建后的读取。受测程序 SHA-256 为 `eb960d0e6ef26f24ca23e1d6809c38097c374ea01f078b522bd77bbacdd48c37`。 [索引损坏回归](../tests/bptree_topology_corruption_test.cpp) · [复现 SQL 和耗时](performance-report-2026-10-30.md#integer-primary-or-cost-20261123)

<a id="explicit-between-20261123"></a>
## 2026-11-23 · `BETWEEN` 可以显式指定是否交换端点

`2 BETWEEN SYMMETRIC 3 AND 1` 返回 `true`，两端都包含在范围内。`2 BETWEEN ASYMMETRIC 3 AND 1` 返回 `false`。两种形式都支持 `NOT`。`2 BETWEEN SYMMETRIC NULL AND 1` 返回 `NULL`。`2 BETWEEN ASYMMETRIC NULL AND 1` 因为 `2` 大于确定的上界而返回 `false`。只有能确认两端为非空常量整数或已绑定的非空整数参数时，读取计划才预先排列对称范围的端点。 [原生谓词测试](../tests/between_predicate_type_test.cpp)

235 组语句及参数与 PostgreSQL 18.6 对照，648 份成功响应逐字节一致，72 份错误的消息顺序、SQLSTATE 和会话状态一致。用例包括整数、小数、文本排序规则、日期、位串、`NULL`、子查询、序列求值次数、聚合的 `FILTER`、无效语法，以及命名语句的参数类型推断和文本、二进制绑定。普通 `BETWEEN` 与 `NOT BETWEEN` 的额外 756 份响应和上一版一致。 [索引和参数回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

磁盘验证复用上一版建立的数据目录。新版创建的视图和 `CHECK` 约束在重启后仍可读取与执行。更新与删除覆盖保存点回滚，以及已提交和未提交时的强制退出。25 项读取、写入及约束检查与 PostgreSQL 对照一致。原生分区测试确认对称范围可以跳过损坏的无关分区，反向非对称范围可提前判断为空。 [分区回归](../tests/partition_test.cpp)

23 个定向协议测试入口和九个原生测试通过。另有 12 个范围比较测试，九个通过，三个继续报告与旧版相同的参数错误阶段差异。受测程序 SHA-256 为 `3cbda69412329a420c7ffd200fbdc8418ecd03ec334a19acc0dee3776ac511a7`。 [性能与查询样例](performance-report-2026-10-30.md#explicit-between-cost-20261123)

<a id="disjoint-integer-primary-20261123"></a>
## 2026-11-23 · 按整数主键读取排除范围后留下的记录

普通表的单列有符号整数主键可以把 `NOT BETWEEN` 留下的几段键交给同一次索引读取。完整读取时，各段共用 256 个候选的上限。候选位置跨过半数表页时改走表扫描。没有 `ORDER BY` 时按表内顺序返回。按主键翻页时按指定方向查找，应用空值筛选，读够 `LIMIT` 加 `OFFSET` 所需的记录后停止。 [协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

在顺序写入 8,192 行的表上，普通查询排除 1 至 8,176 号后排序，实际读行数从 8,192 降到 16。两段都有结果时，查回 128 行只读 128 行。三段查询再合并只读 96 行。256 个集中候选仍可使用索引，257 个候选和跨越多数表页的 128 个候选都回到表扫描。倒序取 8 行只读 8 行，倒序跨段跳过 16 行再取 24 行只读 40 行。跨段筛选非空值再取 20 行读了 173 行。

234 组语句及参数共取得 756 份响应，新旧版本一致。与 PostgreSQL 18.6 对照，747 份成功响应逐字节一致，三份错误的消息顺序、SQLSTATE 和会话状态一致。六份既有的除零错误仍在不同协议阶段返回。23 个定向端到端入口与五个原生测试通过。另有九个已有的 `BETWEEN` 协议测试通过，三个仍报告与上一版相同的参数阶段差异。 [索引损坏回归](../tests/bptree_topology_corruption_test.cpp)

磁盘验证共 90 步。覆盖把主键从一个区间移到另一个区间后，提交前后的快照差异、行级权限、保存点、两次强制退出，以及旧索引回退和重建后的读取。受测程序 SHA-256 为 `f98a264560c7447865752d1521167157214375df99ab773972d45ced5c147e61`。 [用时和复现 SQL](performance-report-2026-10-30.md#disjoint-integer-primary-cost-20261123)

<a id="integer-not-between-20261123"></a>
## 2026-11-23 · 直接筛选整数范围之外的记录

两端为可确认的非空整数时，可在读行时直接判断 `NOT BETWEEN`。当两端反向时，非空整数值均满足条件。普通表达式筛选在扫描开始时绑定整数端点，紧凑条件接口也可以直接比较精确解析的端点。小数或超出有符号 64 位整数范围的字面量仍按高精度数值比较。空端点或动态表达式仍按原规则求值。

单列整数主键的类型范围与其他条件可以消掉一侧区间。所测的正序查询从读取 8,192 行降到 8 行，带其他边界的倒序查询降到 16 行。这一版在两个区间不相连时仍读整表。普通计数可先证明原范围和它的否定互相矛盾，测试中未读任何记录就返回了 `0`。 [普通协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py) · [整数及小数比较](../tests/integer_numeric_predicate_test.cpp) · [后续的多段读取](#disjoint-integer-primary-20261123)

已有的整数范围分区用对应区间选择叶文件。把无关叶文件替换为无效文件后，其他区间仍可正常读取。条件选中该叶文件时仍报告 `58030`。独立替换默认分区的文件后，包含 `OR k IS NULL` 的查询仍检查默认分区。分区夹具使用原生接口创建现有磁盘格式。SQL `CREATE TABLE … PARTITION OF` 仍返回 `0A000`。 [原生分区回归](../tests/partition_test.cpp)

读取 8,192 行的普通整数查询中，上界 `8176` 的高精度转换从 8,192 次降到 0 次，16 行结果一致。把下界换成 `1.5` 后，仍进行 8,192 次转换并返回正确结果。

对同一份正常关闭的分区目录做文件追踪，带 `LIMIT 36` 的查询返回 36 行，打开的叶文件从 60 个降到 8 个，单次 8 KiB 读取从 120 次降到 16 次。去掉 `LIMIT` 后仍打开 60 个叶文件。分区查询的 24 份协议响应与旧版及 PostgreSQL 18.6 逐字节一致。另核对 12 步更新、删除及保存点回滚，返回值和命令状态一致。

普通整数表的 213 组语句与参数共返回 672 份响应，新旧两版一致。与 PostgreSQL 18.6 对照，663 份成功响应逐字节一致，三份错误的消息顺序、SQLSTATE 和会话状态一致。六份除零响应仍在不同协议阶段出现。23 个定向端到端入口、五个原生测试通过。12 个已有 `BETWEEN` 协议测试中，九个通过，三个继续报告和旧版逐字节相同的参数阶段差异。

90 步磁盘验证覆盖正常重启、旧快照、并发提交、保存点、两次强制退出、旧索引与重建索引。受测程序 SHA-256 为 `f10d9281210590fe8f9df516d243e9b5e1fb67a367489262bbff4f7c03970f18`。 [用时和复现 SQL](performance-report-2026-10-30.md#integer-not-between-cost-20261123)

<a id="integer-between-range-20261123"></a>
## 2026-11-23 · 整数 `BETWEEN` 使用范围读取

对普通表的内置有符号整数列，读取路径可以把 `BETWEEN` 的两端用于原有范围判断。适用端点为可确认的非空整数，支持匹配类型的语句参数。两端均包含，起点大于终点时范围为空。单整数主键可以做有序读取或按原表顺序读取小范围。普通整数列也可以用同一组边界筛选和统计数量。这一版对含小数、空值、动态表达式、子查询或 `NOT BETWEEN` 的条件沿用原表达式求值。

8,192 行的对照中，合并前 128 行从全表读取降为索引读取 128 行。按主键正序取前 16 行实际读了 16 行，倒序判空再取 12 行并跳过 3 行时实际读了 134 行。边界反向时读取 0 行。257 个候选和分散在多数页上的 128 个候选回到表扫描。非主键计数仍读取全表，直接用存储中的数值比较。正式测试另核对了混合整数类型的绑定、空值与倒序、无排序的原表行序以及负向条件。 [正式协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

123 组语句与参数共 402 份相同请求的响应在新旧版之间一致。与 PostgreSQL 18.6 对照，393 份成功响应逐字节一致，另有三份错误的消息顺序、SQLSTATE 和会话状态一致。六份常量除零的扩展查询响应仍在不同阶段返回 `22012`。额外用序列生成动态上界，新旧版与 PostgreSQL 都返回 64 条匹配并将序列推进 64 次。

普通协议与端到端回归 23 个入口通过。另有 12 个现有 `BETWEEN` 测试入口，九个通过，三个仍报告和旧版逐字节相同的参数阶段差异。三个原生测试通过。

90 步磁盘验证覆盖旧快照、并发提交、回滚至保存点、已提交和未提交写入后的强制退出、行级权限、旧格式索引和重建索引。验证程序的 SHA-256 为 `c88eee748283ee1df6d2247a4ecdb12cc702d9a29a0af2fb09aa132f0ed1634b`。 [性能与复现 SQL](performance-report-2026-10-30.md#integer-between-range-cost-20261123)

<a id="integer-primary-page-reuse-20261123"></a>
## 2026-11-23 · 主键查询共用同一张表页

普通表的单列整数主键读取中，相邻候选记录位于同一页且预算允许时，共用一份临时页副本。数据库在释放页锁后再还原单独存放的大字段，仍逐条核对行位置、主键值、可见性和空值。若结果占用的内存增加到无法容纳这份副本，就释放副本并继续读取。无排序的小范围继续按表原有顺序返回，有序翻页继续按主键方向返回。

正式协议回归使用每条 5,000 字节的文本。在 `work_mem=64kB` 时，按主键取 12 条仍走索引，取 14 条回到表扫描。额外核对了倒序、跳过空值以及 `OFFSET` 的实际大文本内容。旧版和新版均通过此用例。 [正式协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

测试专用程序统计索引读取期间的取页调用。连续 128 条从 128 次降为 1 次，跨两页的 128 条从 128 次降为 2 次，正序取 512 条从 512 次降为 3 次，倒序筛空值时检查 642 条，取页从 642 次降为 7 次。只取一条和分散排列的 128 条，分别仍为 1 次与 128 次。取页次数包含向缓冲池取已缓存的页。

84 组 SQL 与绑定参数用例共 273 份响应，和 PostgreSQL 18.6 对照结果逐字节一致。23 个协议与端到端入口以及三个原生存储测试通过。90 步磁盘验证覆盖正常重启、旧快照、并发修改、保存点、已提交和未提交修改后的强制退出、行级权限，以及旧索引重建。正式验证程序的 SHA-256 为 `d7bd3a726b88c9ab99e191b22c37c746fc62fca93ae589e4ae888a5d1c4bc30e`。 [性能与复现 SQL](performance-report-2026-10-30.md#integer-primary-page-reuse-cost-20261123)

<a id="complete-integer-range-20261123"></a>
## 2026-11-23 · 查找主键索引中的完整小范围

已绑定的普通表查询和集合分支可以用单列有符号整数主键定位范围。先读取候选键，确认索引覆盖完整区间，候选不超过 256 条且分布在至多一半的表页上时，再按原表的页和槽顺序读取记录。读取前检查快照、表定义、索引格式与权限，读到记录后核对键值和可见性。无排序的固定 `LIMIT` 和 `OFFSET` 只读取满足条件所需的条数。其余情形沿用表扫描。

正式回归在 1,536 行表上检查加零的范围比较、空值过滤、空范围、256 与 257 条候选的分界，以及打乱插入顺序后的普通 `LIMIT`、`OFFSET`。在另一个 2,048 行的集合查询夹具中，读取统计确认聚集的 128 条和 256 条分别经索引读取相应条数。257 条及分散在多数表页中的 128 条仍扫描 2,048 条。取首行实际读一条，`LIMIT 2 OFFSET 1` 读三条。 [正式回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)

84 个语句与参数用例在旧版、新版和 PostgreSQL 18.6 上共核对 273 份响应，全部逐字节一致。包括三种整数宽度和边界值、正反向比较、空值、重复绑定及 `UNION`、`INTERSECT ALL`、`EXCEPT ALL`。另有 23 项端到端和两项原生测试通过。

90 步磁盘验证覆盖正常重启、旧快照、可串行化事务、自身未提交写入、保存点、两次强制退出和行级安全。旧格式 `0xC552` 使用表扫描，重建索引生成 `0xC553` 后可走范围读取。验证程序 SHA-256 为 `1ecb7f04ce439082f3f16edb2e905e9b58df9e46c83ff92df833ebb35aad9b30`。 [性能与复现 SQL](performance-report-2026-10-30.md#complete-integer-range-cost-20261123)

<a id="stored-integer-identity-20261123"></a>
## 2026-11-23 · 直接比较加零、减零、乘一和除一的整数值

普通表筛选可将定宽有符号整数的加零、减零、乘一和除一交给扫描检查。加法和乘法支持常量在任一侧，减法和除法要求常量在右侧。条件也可以嵌套，或者用 `CAST` 和 `::` 标注内置整数常量类型。原表达式留在查询计划中供回退使用，结果列类型沿用现有的类型分析。

正式回归插入 70 行，核对筛选与 `COUNT(*)` 都得到同样的 65 行。执行计划确认这些行在扫描时通过条件检查，具有行级安全限制的角色只返回授权的 3 行。反向减法、非零加数和小数仍按原表达式计算。溢出和除零分别返回 `22003` 和 `22012`。 [正式测试](../tests/stored_literal_filter_protocol_e2e_test.py)

281 个 SQL 和参数用例共比较 1,094 份响应，新旧两版的记录一致。其中 1,070 份成功响应与 PostgreSQL 18.6 逐字节相同，另有 20 份的错误码、消息顺序和会话状态一致。`ord+'bad'` 的四种协议流程与 PostgreSQL 的报错阶段仍有差距，项目会在查询执行阶段返回 `22P02`。对照包括重复绑定 0、1、负数和 `NULL`，以及排序和集合运算。另用三种整数类型的实际最小值、最大值和空值检查 36 份响应，均与 PostgreSQL 逐字节相同。

19 项端到端测试和两个原生测试通过。新版打开旧版的磁盘数据目录，21 步验证涵盖保存点、正常重启及两次强制退出，核对带整数运算的合并、差集和已提交或未提交修改。验证程序 SHA-256 为 `83cd965a1847452009d31f8099cee82ae0f6c84eedbbc480d8a270dacc24f7a0`。 [性能与复现 SQL](performance-report-2026-10-30.md#stored-integer-identity-cost-20261123)

<a id="stored-where-reuse-20261123"></a>
## 2026-11-23 · 避免对同一行重复检查整数条件

在普通表扫描确认一行满足整条 `WHERE` 后，上层只对该行和同一条表达式复用检查结果。适用条件是已有物理筛选支持的定宽有符号整数比较、空值判断及它们的 `AND` 组合。混有文本运算的条件、行级安全、缓存行和联接行仍通过原来的筛选流程。

正式回归中，两版扫描 70 行并返回相同的 65 个值。新版在执行计划中报告这 65 行都复用了扫描检查。使用文本长度的用例及启用行级安全后的用例均无复用记录，受限角色只收到它能读取的 3 行。 [正式回归](../tests/stored_literal_filter_protocol_e2e_test.py)

142 个 SQL 和参数用例共对照 559 份响应。新旧两版均有 551 份成功响应与 PostgreSQL 18.6 逐字节相同，其余 8 份的错误码、消息顺序和会话状态一致。覆盖三种整数类型的边界、六种比较运算、可空列、重复绑定、同一张表在多个集合分支中使用不同条件及不合法的整数字面量。19 个端到端测试和两个原生测试通过。从旧版磁盘目录启动后，21 步恢复验证覆盖正常重启、保存点以及两次强制退出，核对已提交与未提交更新的可见性。验证程序 SHA-256 为 `8cfef7c1d12b5e4b82331d0e325f1bf50c967ad90aa82eba924ebaa1ff9c2607`。 [其他数据库的做法](postgresql-comparison.md#stored-where-reuse-comparison-20261123)

<a id="stored-filter-prefix-20261123"></a>
## 2026-11-23 · 连续匹配后仍继续筛选

适用的定宽有符号整数比较及空值检查会在现有表扫描中持续执行。含文本读取或长度计算等开销较大的条件仍可在开头连续匹配后停止提前筛选。查询上层保留完整条件，权限、行级安全和当前表定义检查继续生效。

正式回归写入 70 行，开头 64 行匹配，之后的 5 行分别被负数、空值或不符合的整数条件排除，最后一行匹配。两版都返回 65 个预期值，含大于 2<sup>53</sup> 的整数。旧版向下一层提供全部 70 行，由下一层再排除 5 行。新版扫描同样的 70 行，提前筛选实际向上提供 65 行。另有 23 个 SQL 或参数用例与 PostgreSQL 18.6 对照，逐字节检查普通查询、语句描述、文本和二进制结果及参数，共 83 份响应一致。覆盖整数边界、可空列、混合文本条件、合并、求交、求差及结果行数限制。 [正式回归](../tests/stored_literal_filter_protocol_e2e_test.py)

磁盘恢复夹具以旧版建表和写入，使用新版正常重启，再分别强制退出带未提交和已提交修改的实例。21 步验证检查修改前后行值、保存点、空值、命令标签和会话状态。包含正式回归在内的 15 个相关端到端测试、主网络协议测试及两个原生测试通过。验证程序 SHA-256 为 `a2c50eef74000771157a62b3bf35f2191cd8e88c178733223ea32fd1ff6c2bb4`。 [性能与复现 SQL](performance-report-2026-10-30.md#stored-filter-prefix-cost-20261123)

<a id="ordinary-set-20261123"></a>
## 2026-11-23 · 普通集合查询的类型与结果说明

普通常量查询和受支持的表查询可以直接使用共同类型做 `UNION`、`INTERSECT` 和 `EXCEPT`。括号和多层集合运算按各自的范围确定共同类型。只读 `WITH` 和普通子查询的外层投影可以报告集合结果的类型，零列集合结果会报告零列，并返回实际匹配的空行。[协议回归](../tests/set_operation_structured_protocol_e2e_test.py)

39 条 SQL 分别做普通查询、语句描述和扩展执行。117 份响应中，旧版有 64 份与 PostgreSQL 18.6 一致，新版有 116 份一致。对照包括结果值、完整列说明、错误码、消息顺序和会话状态。剩余一份是带 `LIMIT 0` 的常量除零，两个数据库都返回 `22012`，项目的扩展查询在发送列说明后报告错误。

30 条正式回归分别在项目和 PostgreSQL 上运行三种协议流程。另测缺失列的 `42703`、无效整数的 `22P02` 和不兼容类型的 `42804`。对带 `LIMIT 0` 的无效整数，序列计数确认检查发生在查询读取之前。列级权限和行级安全测试核对允许的列、拒绝的列及实际可见的行。

五条声明参数类型的查询共 15 份语句描述、文本执行和二进制执行响应与 PostgreSQL 逐字节相同。另用普通表联接集合结果，核对两端分别返回普通表自身的列来源，集合的列来源为零。上一批 90 份类型对照中，两份 `42804` 改为返回整数与空值，其他 88 份一致。另一批 84 份集合响应全部一致。

19 步恢复验证从旧版的磁盘数据目录启动，涵盖正常重启、保存点和两次强制退出。恢复后再次将持久化表与字符串字面量、`NULL` 和普通查询结果合并，检查已提交数据及未提交数据的可见性。磁盘等待升高时有测试在建表阶段超时，主协议和相关端到端测试改用内存文件系统复测。主协议和两项原生测试通过。26 项相关端到端测试中 23 项通过，其余三项复现已有的数组边界、数组元素长度和精度、量化查询失败。最终使用的程序 SHA-256 为 `5e0042a58dee06bff2dbaea0bd10a2c1a3b3c7a5b6871e6fa5337f19343693cd`。[测量与复现 SQL](performance-report-2026-10-30.md#ordinary-set-cost-20261123)

<a id="set-input-types-20261123"></a>
## 2026-11-23 · 合并、求交和求差使用共同列类型

适用的集合运算读取已绑定的输入，保留上下文为 `NULL` 和字符串字面量选定的类型。按共同类型匹配重复行，`ALL` 按出现次数计算。测试覆盖整数、布尔值、十进制小数、浮点正负零和 `NaN`，并检查真正的空值、空字符串、列名和结果类型。新版和 PostgreSQL 18.6 各通过 19 条查询的普通查询、语句描述和扩展执行流程。序列检查确认，非法输入在实际读取前报错，即使查询写有 `LIMIT 0`。[协议回归](../tests/set_operation_structured_protocol_e2e_test.py)

30 条 SQL 在三个阶段的 90 份响应中，旧版有 45 份与 PostgreSQL 18.6 一致，新版有 88 份一致。对照包括完整列说明、行值、SQLSTATE、消息顺序、命令标签和会话状态。剩余两份来自 `SELECT 7 AS v UNION SELECT NULL ORDER BY v NULLS FIRST` 的普通与扩展执行，项目仍返回 `42804`。

四条带声明参数类型的查询分别做语句描述、文本执行和二进制执行。新版的 12 份响应与 PostgreSQL 逐字节相同，旧版有 10 份相同。重放之前的 117 份数组响应全部一致。之前的 84 份集合运算响应中，两份从 `42804` 改为返回正确的整数和空值，其余 82 份一致。

从旧版数据目录启动，完成 19 步恢复验证。检查正常重启、保存点和两次强制退出后的提交与回滚，并对恢复后的表使用多层集合查询，核对带类型的空值、字符串到整数的转换和 `EXCEPT ALL` 的结果。[性能与复现 SQL](performance-report-2026-10-30.md#set-input-types-cost-20261123)

主协议套件和两项原生测试通过。20 项相关端到端测试中 17 项通过，包含集合排序溢写和整数排序。其余三项复现已有的数组边界、元素长度与精度、以及量化查询失败。最终程序 SHA-256 为 `b824f98b22d30c5b6c7f21d0ae6c285bfe2f3563786e42df418124eab47fa39d`。[绑定测试](../tests/query_binding_test.cpp) · [查询来源测试](../tests/prepared_source_context_test.cpp)

<a id="array-set-20261123"></a>
## 2026-11-23 · 数组展开参与集合运算

数组构造表达式经过旧版 SQL 转换时保留完整括号。已有的 `UNION ALL` 算子可以逐行读取受支持的函数来源。九条回归在本项目和 PostgreSQL 18.6 各通过普通查询、语句描述与扩展执行三种流程，核对完整列说明、行值、空值、消息顺序和命令标签。用序列确认 `LIMIT 1` 达到行数后，另一边的 `nextval` 没有执行。覆盖左右两侧的数组来源、括号内 `LIMIT`、`bigint`、`INTERSECT ALL`、`EXCEPT ALL`、文本 `'NULL'`、空字符串和带类型的 `NULL`。[协议回归](../tests/set_operation_structured_protocol_e2e_test.py)

另选 28 条查询与 PostgreSQL 做三种流程的对照。检查行、完整列说明、SQLSTATE、消息顺序、命令标签与会话状态。84 份响应中，旧版有 44 份一致，新版有 78 份一致。其余六份涉及三个差距。整数与另一边无类型的 `NULL` 去重会报 `42804`。未指定排序规则时，两端对大小写混合文本的顺序不同，显式使用 `COLLATE "C"` 则一致。两个常量除零用例的错误码一致，扩展查询发出错误的消息阶段有差异。

四条带声明参数类型的查询分别做语句描述和扩展执行。两版共 16 份响应与 PostgreSQL 18.6 逐字节相同，覆盖整数数组、空值数组、`bigint` 标量和 `EXCEPT ALL`。此前 117 份数组响应逐项一致。84 份词法及语法响应中有两份从 `42703` 改为返回数组合并的行，其余 82 份一致。

19 步恢复验证从旧版数据目录启动，核对正常重启、保存点、两次强制退出后的事务可见性，以及持久化表和数组结果的合并与求差。函数协议套件通过 288 项。[性能与复现 SQL](performance-report-2026-10-30.md#array-set-cost-20261123)

主协议套件首次在创建同名临时表时超时，新版重跑通过。旧版同轮在读取 `pg_settings` 中的 `statement_timeout` 时断言失败。针对同名临时表的独立用例在新旧两版各三次通过。17 项相关端到端测试中 14 项通过，包含复测通过的集合运算套件。两版仍复现数组边界、数组元素长度与精度，以及量化查询套件中的既有失败。最终程序 SHA-256 为 `e6e4e74d94a19920162574dd3e5129c53aff1cce7ad34971e453b331cf8114a3`。

<a id="query-syntax-reuse-20261123"></a>
## 2026-11-23 · 在一次查询中共用语法信息

协议层检查时间精度提示、`EXPLAIN`、系统视图和一些查询的列定义时，共用当前调用的语法树。受支持的 `FROM unnest` 可提前进入表函数执行流程。函数协议测试在新旧两版各通过 288 项，在 PostgreSQL 18.6 通过适用的 284 项。[函数协议用例](../tests/generate_series_protocol_e2e_test.py)

45 条新旧版响应逐字节一致，覆盖批量语句、保存点、提示、系统视图、不同角色、嵌套查询和 CSV 导出。另有 117 份数组响应和 84 份解析边界响应逐项一致，检查行值、空值、列说明、错误码、消息顺序、命令标签及会话状态。新增除零回归核对普通查询先交付已完成的两行再报错，同一批次中先前的写入被回滚，后续写入没有执行。`LIMIT 2` 可以在到达出错行之前结束。19 步恢复检查从旧版数据目录启动，覆盖正常重启和两次强制退出后的事务数据。[除零回归](../tests/simple_query_runtime_result_protocol_e2e_test.py)

主协议及 12 项相关端到端测试通过。另一个维护进度用例在两版中都未通过同一处 `VACUUM` 角色可见性断言，复测两版均在预先查询同名视图时超时。集合查询中的两种数组展开写法仍报 `42703`，`SELECT INTO ... FROM unnest(...)` 仍报 `XX000`，三条语句在 PostgreSQL 18.6 均成功。[维护进度用例](../tests/maintenance_progress_protocol_e2e_test.py) · [测量与复现 SQL](performance-report-2026-10-30.md#query-syntax-reuse-cost-20261123)

最终程序 SHA-256 为 `1e3f724aa8e109f297db51e2e8ba3a2d32fa051b3b2cf27f23bc12f44b09ac36`。

<a id="array-query-startup-20261123"></a>
## 2026-11-23 · 复用 SQL 分词结果

入口复用已分出的词法标记，做词法错误、重复 `WITH` 名称和语句开头检查。数组里的单独数字保留原文和值的位置，计算式、类型转换和参数仍使用完整表达式语法。原生回归核对嵌套注释之后的原文位置、前导零、指数写法、算术节点和参数槽。相同协议用例在项目新旧两版各通过 288 项，PostgreSQL 18.6 通过适用的 284 项。[原生解析测试](../tests/parser_phase1_test.cpp) · [函数协议测试](../tests/generate_series_protocol_e2e_test.py)

上一版 117 份数组展开响应和另测的 84 份词法与语法响应逐项一致。后者覆盖几种引号和注释、重复或独立作用域中的 `WITH`、关键字作为数据、未闭合字面量、连接和集合查询。对照字段包含结果值、列说明、SQLSTATE、命令标签和消息顺序。19 步恢复验证从旧版目录开始，覆盖两次强制退出、事务保存点和数据可见性。CSV 输出逐字节一致。[性能与复现 SQL](performance-report-2026-10-30.md#array-query-startup-cost-20261123)

主协议测试、10 项相邻端到端测试和 7 项原生测试通过。最终程序 SHA-256 为 `33dcfcad93d05fd7e519cc702e7a7ab5f32a2a46528267f51f1154d089fc53c7`。

<a id="integer-array-cast-20261123"></a>
## 2026-11-23 · 直接使用内置整数类型

查询转换 `smallint`、`integer`、`bigint` 和它们的数组时，使用固定的内置类型。转换保留格式和范围检查，数组保留元素顺序和空值。新增普通查询、语句描述和扩展执行用例覆盖三种整数的上下限、空值、显式数组下界和行号。新旧版各通过 285 项函数协议检查，PostgreSQL 18.6 通过适用的 281 项。上一版 117 份数组展开响应逐份一致。[协议回归](../tests/generate_series_protocol_e2e_test.py)

在两版分别创建一个名为 `number_types.int4` 的整数数组域，并把该模式放在 `pg_catalog` 之前。`int4` 继续解析到该域并检查约束，`integer` 和 `pg_catalog.int4` 继续返回内置整数类型。19 步验证覆盖新版打开旧版目录、保存点和两次强制退出。CSV 查询输出逐字节一致。[测量与复现 SQL](performance-report-2026-10-30.md#integer-array-cast-cost-20261123)

主协议测试、11 项相邻端到端测试和 8 项原生测试通过。相邻的数组元素长度与精度套件在两版中均有相同的 54 项差异，630 项记录逐项一致。最终程序 SHA-256 为 `cc276a311d588efc8b4bfcfb27f822eccd8b00db49090c9a0b58de55e44894d3`。[数组类型修饰测试](../tests/array_constructor_typmod_protocol_e2e_test.py)

<a id="unnest-from-20261123"></a>
## 2026-11-23 · 直接在 FROM 中展开数组

用 39 条 SQL 分别做普通查询、语句描述和扩展执行。比较结果值、完整列说明、消息顺序、命令标签、SQLSTATE 和会话状态。基线 `516a4a3a` 在 117 份响应中有 0 份完全一致，旧版连正常展开的整数列也报告为文本。新版每种方式各有 38 条与 PostgreSQL 18.6 一致。余下的一条用来源别名引用整个多列结果，当前返回 `42703`，PostgreSQL 返回 `record`。

项目的函数协议套件通过 276 项，PostgreSQL 通过适用的 272 项。新增用例覆盖多维数组、不同元素类型、空数组、真实空值、空字符串、文本 `NULL`、编号、排序、分页、连接、参数和非法语法。通过序列确认语句描述和 `LIMIT 0` 无需求值数组中的表达式，真正展开时每个元素只求值一次。还核对了 `public` 下的同名函数与内置函数的选择。前一批 74 份 `ROWS FROM` 响应逐份一致。CLI 的五项展开测试全部通过。[协议回归](../tests/generate_series_protocol_e2e_test.py) · [命令行回归](../tests/unnest_e2e_test.py)

19 步恢复验证从旧版数据目录开始，核对正常重启、保存点、两次强制退出后的已提交与未提交记录，以及持久化表和展开结果的连接。`COPY` 导出的字节、消息顺序和 `COPY 3` 标签与 PostgreSQL 及基线用 `ROWS FROM` 的写法一致。

广覆盖的 `postgres_protocol_test.py`、八项相邻端到端测试和四项原生测试通过。另一个数组下标套件在两版中复现相同的六条失败，首个失败发生在把 `integer[]` 改为 `bigint[]` 的目录更新，后续断言受该语句结果影响。[数组下标测试](../tests/explicit_array_bounds_protocol_e2e_test.py)

直接参考同级列、记录列定义以及多列结果的整行引用仍待补齐。最终程序 SHA-256 为 `4ecee69377b8f1a14529ace8b4e247767c8a2cc43844ef5fde79e439d14ebde7`。[功能用法](MANUAL.md#把数组展开成行) · [性能与复现 SQL](performance-report-2026-10-30.md#unnest-from-cost-20261123)

<a id="function-projection-20261123"></a>
## 2026-11-23 · 直接取函数来源中的列

已绑定的函数列直接使用当前行的值。测试同时检查交换列顺序、重复取同一列、列别名、`DISTINCT`、筛选、分页、行号、真正的 `NULL`、字符串 `NULL`、空字符串、中文和布尔值。普通查询、语句描述及扩展查询的列类型和结果均纳入断言。来源行和内部游标复用已确定的类型名称，保留实际值与声明类型的核对。[协议回归](../tests/generate_series_protocol_e2e_test.py)

带表达式的查询仍由表达式执行器求值，并共享来源行的类型核对。函数来源的支持范围见下节。[函数来源](#rows-from-20261123) · [性能](performance-report-2026-10-30.md#function-projection-cost-20261123)

新版和基线各通过 202 项函数协议检查，PostgreSQL 18.6 通过适用于它的 198 项。上一版记录的 74 条普通与扩展协议响应逐项一致。用同一条 `COPY` 查询核对空字符串与空值，三端的 CSV 字节、消息顺序及 `COPY 3` 命令标签一致。

从旧版数据目录启动后完成 19 步验证，覆盖正常重启、两次强制退出、已提交记录保留、未提交写入回滚、保存点、补空值和最大 `bigint` 附近的查询。另有 12 项相关协议回归、5 项原生测试和广覆盖的 `postgres_protocol_test.py` 通过。最终程序 SHA-256 为 `b8d3427ea1330ae26d29eaf8168e4617ffd0dfe84c12a9f8f4c1cd9730629d30`。

<a id="rows-from-20261123"></a>
## 2026-11-23 · `ROWS FROM` 对齐多组结果

普通协议和扩展协议各用 28 条 SQL 与 PostgreSQL 18.6 对照。旧版各 1 条一致，只有常量查询对照。新版两组均 28 条一致。对照包括列名、类型、结果值、命令标签、错误码、消息顺序及会话状态。覆盖不同长度、全部为空、数组里的真实 `NULL`、补出的 `NULL`、编号、列别名、联接、筛选和 `LIMIT`。另外 18 条边界对照有 16 条逐项一致，其余两条查询同一个普通表，字段来源使用各自创建的表 OID。

用两个 `nextval` 测试参数求值顺序。描述语句时查看列类型，执行返回的序列值证明每个调用只求值一次。`ROWS FROM` 成员或参数中出现有效的聚合签名时返回 `42803`，签名不匹配时仍返回 `42883`。单个序列来源的 78 条普通和扩展协议响应与基线一致。注册的函数协议测试在本项目通过 190 项，在 PostgreSQL 通过 186 项，额外四项检查本项目的大范围提前停止与超时设置。[协议回归](../tests/generate_series_protocol_e2e_test.py)

19 步恢复检查从旧版正常关闭的数据目录启动。用持久化表和并排函数结果联接，检查保存点、零步长错误、未提交数据回滚、已提交记录保留、行号、补空值和最大 `bigint` 附近的序列。查询能从 `bigint` 上限范围只取前三行。

另有 10 项相关协议测试及 3 项原生测试通过。覆盖普通查询的错误消息、只读与写入 CTE、超时、集合操作、带引号的别名、类型绑定和原有序列生成器。广覆盖的 `postgres_protocol_test.py` 在一次启动连接中断和一次等待建表响应超时后，以 30 秒读取时限复跑通过。

引用同级其他表的列、返回记录及指定多列类型、带多个结果列的整行引用仍有差异。最终程序 SHA-256 为 `fdd6c3fd00162100f502f28c7a36765f1b670ce27065d973fcd0aae544a4f83a`。[性能与复现 SQL](performance-report-2026-10-30.md#rows-from-cost-20261123)

<a id="series-source-20261123"></a>
## 2026-11-23 · `FROM generate_series` 的值和行号

对照使用 PostgreSQL 18.6。覆盖空范围、`NULL` 参数、零步长、整数边界、小数、时间、带引号的函数与列别名、`WITH ORDINALITY`、筛选、排序和分页、联接、`UNION ALL`、零列结果和只读 CTE。比较消息顺序、结果值、列名与类型、命令标签及会话状态。扩展协议用 `Parse`、`Bind`、`Describe` 和 `Execute` 核对声明的参数类型与实际结果。另用 `nextval` 验证描述语句时序列尚未推进，执行时求值一次。[协议测试](../tests/generate_series_protocol_e2e_test.py)

39 条相同 SQL 中，普通协议由旧版 14 条一致增至 37 条，扩展协议由 3 条增至 37 条。剩余两条涉及同一个写入 CTE，旧版和新版都返回 `42P01`，随后读回的表也都保留旧值。注册的序列协议测试在 PostgreSQL 通过 129 项，在本项目通过 132 项。本项目另外验证了从 `bigint` 上限范围只取一行的查询和前后的超时设置。

19 步恢复验证从旧版正常关闭的数据目录启动新版。用序列联接读出已存表的记录和序号，在事务内插入后重复读取，再验证零步长错误、保存点回滚和强制退出。重启后检查未提交写入已回滚、已提交记录保留，并重新读取最大 `bigint` 附近的序列。

另有 10 项相关协议测试及 3 项原生测试通过。`postgres_protocol_test.py` 在旧版和新版均完成。新版第一次运行达到 150 秒的外部时限，在 300 秒时限内复测通过。CTE 窗口的 747 项历史协议观察在两版逐条一致，其中 29 项与保存的 PostgreSQL 结果有差异。最终程序 SHA-256 为 `97b2eca9b442ab47fcd2c5f4b918e7d611f2bff063a212b40419dbb629e63447`。

该版对相关函数来源、`ROWS FROM`、带多个输出列的函数整行引用、部分分组查询和写入 CTE 组合仍有差异。[后续 `ROWS FROM` 验证](#rows-from-20261123) · [性能与复现 SQL](performance-report-2026-10-30.md#series-source-cost-20261123)

<a id="cte-command-visibility-20261123"></a>
## 2026-11-23 · 先检查能否读取写入结果

测试用 `INSERT`、`UPDATE` 和 `DELETE` 构造没有 `RETURNING` 的写入 CTE。普通协议的非法引用在写入前报 `0A000`，错误消息包含 CTE 名称。检查发送的消息、源表及目标表的行、序列的下一值和会话状态。覆盖 `LIMIT 0`、内层查询、集合查询、排在前面的其他 CTE、同名实体表、引号内的名称、已用作内部名字的 `__cte_0`，以及同一请求内前后还有其他写入的情况。合法的未引用写入、带 `RETURNING` 的写入和内层同名的只读定义都有对应对照。[协议回归](../tests/dml_cte_protocol_e2e_test.py) · [SQL 用例](../tests/compat/cases/cte_command_visibility.sql)

51 条对照 SQL 中，普通协议与 PostgreSQL 18.6 一致的数量从 29 增至 50，扩展协议从 20 增至 31。比较消息顺序（忽略通知）、SQLSTATE、行值、列名和类型、命令标签及会话状态。普通协议剩余一处为外层 `FROM generate_series` 的既有 `42P01`。另有 23 条语法及别名对照，普通协议由 8 条一致增至 17 条。三种无法完整绑定的 `LATERAL` 或函数形式在写入前返回 `42601`，PostgreSQL 返回 `0A000`，两边的后续序列值一致。合法的同名表别名和输出列别名另用同一套协议断言对两端验证。

使用基线数据目录完成 26 步检查。保存点之后的非法写入保持表和序列不变。强制退出后只保留原有三条记录，首次取出的序列值为 100。合法且未引用的更新在提交后强制退出，重启读回新值 101，下一序列值为 102。测试也核对了带 `RETURNING` 的删除结果。[性能与文件访问](performance-report-2026-10-30.md#cte-command-visibility-cost-20261123)

11 项相邻协议回归与 3 项原生测试通过。74 条零列查询、68 条只读 CTE 和 344 条复合主键响应与基线一致。139 条历史派生表记录也逐项一致，其中 96 条与保存的 PostgreSQL 记录有差异。另一项原生 `RETURNING` 声明套件在两版的同一条带引号的 `extract` 用例失败。最终 CMake 程序 SHA-256 为 `d6ea9f67e9de61e5165da0ca61dfafb4ed5302e62376a219e1d4c607b96195cb`。

<a id="zero-width-read-20261123"></a>
## 2026-11-23 · 查询不选列时保留结果行

普通查询可以逐行发送零字段结果。`SELECT FROM` 保留符合条件的行数，单独的 `SELECT` 返回一行。结果列说明和每条数据行的消息正文均为两个零字节。执行中除零时，前面已完成的空行先发出。没有输出列时，`DISTINCT`、投影列表尾部多写逗号和按输出序号排序分别按 PostgreSQL 的规则报错。[协议回归](../tests/simple_query_runtime_result_protocol_e2e_test.py) · [语法回归](../tests/select_projection_terminator_test.cpp)

39 条对照 SQL 中，普通协议从基线 `61365895` 的 9 条一致增至 37 条，扩展协议从 3 条增至 6 条。比较消息顺序（忽略通知）、错误码、行值、列名及类型、命令标签和事务状态。37 条普通协议一致项收录为 SQL 回归，涉及普通表、无来源查询、CTE、派生表、连接和 `UNION ALL`。同批对照中，`FROM generate_series` 仍漏发空行，零列 `UNION` 去重仍报错。该版还复现了写入前遗漏 `RETURNING` 引用校验的问题，后续一批修复了受支持的普通语句。[SQL 用例](../tests/compat/cases/zero_width_read.sql) · [写入 CTE 复测](#cte-command-visibility-20261123)

使用旧目录完成 27 步恢复及大字段检查。暂时隐藏私有表的大字段文件，直接读取该字段返回 `XX000`，没有筛选或排序的零列查询仍返回全部三行，并且遵守 `LIMIT`。文件恢复后确认设备号、inode、内容哈希和查询读出的字段值一致。查询失败后强制退出只保留原三行，提交后强制退出则读取四行。

权限回归核对无表权限、仅获准读取编号和行级安全策略。只获准读取编号时，按编号筛选可以返回空行，按未授权备注筛选返回 `42501`。行级策略仅允许读取一条记录时，零列查询也只返回一行。

8 项相关协议回归、3 项原生测试通过。上一批 68 条 CTE 响应、620 条计数和复合主键响应及 139 条历史派生表记录均与基线一致，后者仍有 96 条与保存的 PostgreSQL 记录有差异。零列表的写入与恢复仍待补齐。带筛选或排序的普通扫描可能仍需读取大字段。最终程序 SHA-256 为 `9707f4e0c2a5f5e457d2451f9f859cb8ce093d6450ee21c8e9e92d80c39095f0`。[性能与读取量](performance-report-2026-10-30.md#zero-width-read-cost-20261123)

<a id="logical-read-demand-20261123"></a>
## 2026-11-23 · 只读子查询取够结果后停止

用四行表验证外层计算只取得需要的行。前两行可以算出商，第三行的除数为零。`LIMIT 2` 返回两行，`LIMIT 3` 先返回相同的两行再报告 `22012`。用 `WITH`、单次引用的 `MATERIALIZED` 和 `NOT MATERIALIZED`、以及 `FROM (SELECT ...)` 验证此行为。普通查询的计数和求和遇到行里的除零时先发送列说明，参数是常量 `1/0` 的 `COUNT`、`SUM` 和 `AVG` 在规划时直接报错。[SQL 用例](../tests/compat/cases/logical_read_demand.sql) · [协议回归](../tests/simple_query_runtime_result_protocol_e2e_test.py)

34 条新 SQL 的普通协议响应全部与 PostgreSQL 18.6 一致，基线 `be1418e0` 有 17 条一致。比较消息顺序（忽略通知）、SQLSTATE、会话状态、列名和类型、命令标签及数据。扩展协议有 11 条一致，基线有 10 条一致。另用 8 条聚合相关 SQL（含建表、写入与清理）与 PostgreSQL 对照，普通协议由 4 条一致增至 8 条，扩展协议由 3 条增至 5 条。前一批 33 条原始诊断的普通协议由 28 条一致增至 33 条，扩展协议仍为 24 条。此前 35 条专门核对错误阶段的 SQL 在两种协议下均与项目基线一致。

专门的协议回归在本项目和 PostgreSQL 上都通过，包括 `LATERAL` 内引用外层列的对照。本项目另核对 `LIMIT 0` 的扫描和可见行读取数均为零，`LIMIT 2` 只读两行。`EXPLAIN ANALYZE` 也实际只读两行。另有 11 项协议回归和 5 项原生测试通过。139 条历史派生表协议记录逐项与基线相同，其中 96 条仍与保存的 PostgreSQL 记录有差异。276 条筛选与计数响应和 344 条复合主键响应继续匹配基线，20 条独立二进制参数记录也匹配 PostgreSQL。[性能与读取量](performance-report-2026-10-30.md#logical-read-demand-cost-20261123)

使用旧版目录完成 23 步重启和恢复检查。事务内查询失败后强制退出，重启确认只保留原来的三行。提交新行后强制退出，重启后读到四行。前两行的值、NULL、列说明和第三行错误在重启前后一致。最终 CMake 程序 SHA-256 为 `911bd0393746400efd5fa77f1190095060ff8e1892d70ad6e02210a2b2c96967`。

该版保留三个普通协议反例。一条以 `VALUES` 为来源的 CTE 在 `LIMIT 2` 时仍触发第三行的除零。两条零列投影分别缺少成功结果中的空行，以及错误前的列说明和空行，已在下一批复测并修复。扩展协议的常量报错阶段和部分列来源说明仍有差距。[零列查询复测](#zero-width-read-20261123)

<a id="simple-query-runtime-result-20261123"></a>
## 2026-11-23 · 普通查询的执行错误

35 条普通查询响应均与 PostgreSQL 18.6 一致，旧版有 27 条一致。含除零或溢出的计数在执行错误前返回 `bigint` 列说明。条件表达式投影在第三行失败时，返回两行已经完成的数据，第二行的 SQL NULL 仍保留。`LIMIT 0`、`LIMIT 2` 和 `LIMIT 3` 分别覆盖零行、成功的两行以及带错误的两行。常量除零在计数参数或 `FILTER` 内也于规划阶段报错。语法、列绑定及常量错误没有先返回结果列说明。[SQL 用例](../tests/compat/cases/simple_query_runtime_result.sql)

专门的协议用例在本项目和 PostgreSQL 上均通过，核对结果列名、类型 OID、长度、类型修饰、文本格式、数据行、SQLSTATE 和 `ReadyForQuery`。它覆盖普通多语句请求的回滚、失败事务、保存点恢复以及同一连接继续执行。35 条扩展协议对照均匹配旧版，其中 11 条与 PostgreSQL 有既有差异，涉及 Bind 阶段常量错误、CTE 列说明或执行错误前的行。[完整协议用例](../tests/simple_query_runtime_result_protocol_e2e_test.py)

先前两批计数对照的五个普通协议错误都已对齐。186 条筛选及计数响应和 90 条整数条件响应，除这五处消息顺序修正外，与上一版一致。344 条复合主键响应和 20 条二进制记录继续匹配。原始诊断中的五处普通 CTE 差异在下一批修复，涉及直接算术投影、该投影的两个 `LIMIT`、过滤计数和常量计数。[后续验证](#logical-read-demand-20261123)

另有 5 项原生测试和 18 项已有协议回归通过。使用旧版创建的数据目录执行 19 步重启与恢复检查。失败事务强制退出后仅保留原有三行，提交后强制退出则读回四行。两次恢复后的结果列说明、已完成行及错误与首次打开一致。[性能](performance-report-2026-10-30.md#simple-query-runtime-result-cost-20261123)

<a id="ordinary-count-constraints-20261123"></a>
## 2026-11-23 · 无解条件和整数筛选计数

45 条 SQL 分别用普通和扩展协议运行，90 条响应均与旧版一致，其中 88 条也与 PostgreSQL 18.6 一致。两处既有差异出现在普通协议的算术溢出和除零，错误码分别一致为 `22003` 和 `22012`，PostgreSQL 会先发送列描述。256 组固定种子的整数范围、空值和过滤组合也与独立的整数计算结果一致。[SQL 用例](../tests/compat/cases/ordinary_count_constraints.sql)

回归核对了同一命名语句换用多组二进制整数参数时的结果与读计数。越界和矛盾条件都返回零且读行计数为零，合法范围找不到数据时仍读表。`WHERE` 与不同 `FILTER` 组合分别验证有计数需要扫描和全部计数为零。权限不足时仍返回 `42501`。已有的可重复读、行级权限和表继承回归继续通过。[协议用例](../tests/stored_literal_filter_protocol_e2e_test.py)

7 项原生测试和 12 项协议回归通过。此前的 186 条筛选和计数响应、344 条复合主键响应及 20 条二进制记录继续匹配。旧索引 `0xC552` 和 `0xC555` 分别通过 66 步重建和恢复检查。使用 8,355 行的 `0xC556` 目录核对 93 项操作和检查，覆盖保存点及提交前后强制退出，确认重启前后的矛盾计数仍准确。[性能](performance-report-2026-10-30.md#ordinary-count-constraints-cost-20261123)

<a id="ordinary-stored-count-20261123"></a>
## 2026-11-23 · 单表计数

38 条 SQL 分别用普通和扩展协议运行。新版的 76 条响应与旧版一致，其中 73 条也与 PostgreSQL 18.6 的消息顺序、状态、命令结果、列类型及数据一致。其余 3 条均为普通协议的除零错误，两边都返回 `22012`，PostgreSQL 在错误前发送列描述。覆盖空表、空字符串、NULL、多字节文字、长文本、整数边界、多列计数、`FILTER`、`DISTINCT`、`LIMIT/OFFSET` 和保存点。[SQL 用例](../tests/compat/cases/ordinary_stored_count.sql)

协议回归确认两条七行表查询从 `TableScan` 直接进入 `StoredCount`，各读 7 行并返回一行。命名语句换用四组二进制文字和整数参数，核对两个 `bigint` 结果的字段类型、数据字节与消息顺序。另用两个连接验证可重复读，覆盖自己的更新、保存点回滚和另一连接已经提交的插入。受权限策略限制的用户仅计入可见记录，继承表查询和 `ONLY` 各自返回预期结果。[协议回归](../tests/stored_literal_filter_protocol_e2e_test.py)

六项原生回归和十二项协议回归通过。此前复合主键的 344 条普通及扩展协议响应和另 20 条二进制协议记录继续一致。恢复测试在 `0xC552` 和 `0xC555` 旧索引上各完成 66 步。使用 8,355 行的 `0xC556` 目录另核对 79 项操作和检查，覆盖提交前后强制退出、重启和保存点回滚。提交后的全表行数为 8,354，`COUNT(payload)` 为 8,353。提交前退出再重启后，两项计数都为 8,355。[性能对照](performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

<a id="ordinary-stored-predicate-20261123"></a>
## 2026-11-23 · 准备比较条件后再逐行筛选

新增 29 条 SQL。旧版和新版共各 58 条普通和扩展协议响应，与 PostgreSQL 18.6 一致。覆盖多字节文字、空字符串、NULL、反向比较、`smallint` 与 `bigint` 边界、分页、计数、保存点和填充空格的 `char`。此前 344 条复合主键响应和 20 条独立的二进制参数记录仍匹配。另有 52 条旧筛选响应与本项目基线完全一致，其中先前两条扩展协议报错的消息发送顺序仍与 PostgreSQL 有别，错误码匹配。[新增 SQL 用例](../tests/compat/cases/ordinary_stored_predicate.sql) · [旧筛选用例](../tests/compat/cases/ordinary_stored_literal_filter.sql)

七行普通表测试中，`EXPLAIN ANALYZE` 确认表扫描交给提前筛选的七行中，有三行进入后续执行。命名语句用二进制参数重绑并按字节核对结果。另验证同名自定义函数由自己的实现执行。复合主键回归继续覆盖批次续读、并发更新、同物理键冲突、稀疏分页和成本限制。八个原生测试和十三个客户端回归通过。[协议回归](../tests/stored_literal_filter_protocol_e2e_test.py) · [分页回归](../tests/composite_primary_range_protocol_e2e_test.py)

从 `0xC552`、`0xC555` 各完成 66 步重建与恢复。用 8,355 行的现有 `0xC556` 目录完成 51 步。提交前退出并重启后，普通表筛选计数为 129，提交后为 128。保存点回滚、索引分页结果和行访问统计也核对一致。三个恢复记录 SHA-256 依次为 `90293c67cd82332d0ef05d6e349fe74349de11f84f53026c7c6cd9ac7d3a437d`、`b769047f06c616695050bd3f9e297f0e86e620559a7934a0e19d6844f16e0cc0` 和 `f822a200459451e8283085d6582b5e1dc79d6d9f5bdf6213004ba646e6b5d92f`。CMake C++17 `-O2` 程序 SHA-256 为 `995905f172ec74c3689d89c04234cf8788233e0454f265df32e4a2103b001631`。[性能对照](performance-report-2026-10-30.md#ordinary-stored-predicate-cost-20261123)

<a id="composite-primary-refill-20261123"></a>
## 2026-11-23 · 分批找够一页订单

此前六组复合主键 SQL 的 344 条普通及扩展协议响应，与 PostgreSQL 18.6 的消息顺序、事务状态、错误码、命令结果、列类型和完整数据一致。独立的 20 条二进制参数记录继续匹配。七个原生测试和十三个客户端回归通过。[SQL 对照](../tests/compat/cases/composite_primary_filtered_order.sql)

在 6,340 行表上，升序和降序分页分别检查 251 条和 160 条候选后得到一条。命名语句以二进制参数绑定后复现降序结果。空结果读取区间内的 80 条候选后结束。提高 `random_page_cost` 会触发回到表扫描，结果和读计数均核对。原生测试向同一物理键加入 300 条来自其他店铺的候选。无论升序还是降序，跨多次续读都精确检查 304 条候选，返回正确订单。B+ 树回归也核对正常读取及触及页上限时的访问计数。[协议回归](../tests/composite_primary_range_protocol_e2e_test.py) · [重复物理键测试](../tests/composite_primary_order_test.cpp) · [索引页测试](../tests/bptree_topology_corruption_test.cpp)

分别在 `0xC552` 和 `0xC555` 旧索引上完成 66 步重建与恢复。8,355 行的现有 `0xC556` 目录另完成 41 步，涵盖保存点回滚、提交前后强制退出和重启，降序筛选跳过一条后取五条时检查 4,006 条候选。三个恢复记录的 SHA-256 依次为 `c914a3c5ae675072999ed857d9b1e9562d166bbf50d4a7dca1a78238d8490811`、`6527b836186754d40aa86eeedf58ce8f0036f3e80773da489f8f83de15631a6d` 和 `5719937c76d0bdb1382173a2f1b5a0bbdd11b19cf7a43633bdf05163f7dcef06`。CMake C++17 `-O2` 程序 SHA-256 为 `f2a1edf0507f15e7c4655e9c732dbde65557db65784dd0388ef289bb7e90676f`。[性能对照](performance-report-2026-10-30.md#composite-primary-refill-cost-20261123)

<a id="composite-primary-filtered-order-20261123"></a>
## 2026-11-23 · 按索引顺序筛选并取一页

新增 25 条 SQL，基线和新版各有 50 条普通及扩展协议响应与 PostgreSQL 18.6 一致。验证空值、空字符串、多字节字符、反向比较、别名、大整数、空页、保存点和重建索引。之前复合主键相关的 294 条响应及 20 条单独的二进制参数记录也全部匹配。[SQL 对照](../tests/compat/cases/composite_primary_filtered_order.sql)

在 6,340 行表上查备注长度大于一的订单。空字符串、NULL 和单字符被跳过，按订单号降序读取 8 条即得到所需行，应用 `OFFSET 1` 后返回 3 条。以二进制参数绑定宽区间和窄区间分别读取 8 条和 3 条。核对指定备注、空值、长文本的字符数和 `bigint` 边界。测试还验证匹配稀少时会读完整表，旧快照可读到另一会话改动前的备注，同名自定义 `length` 按自己的定义运行，除数为零仍返回 `22012`。七个原生测试和十三个客户端回归通过。[协议回归](../tests/composite_primary_range_protocol_e2e_test.py)

两种旧索引 `0xC552`、`0xC555` 各完成 66 步重建与恢复。另在 8,355 行的既有 `0xC556` 目录完成 41 步，覆盖保存点撤销、提交前后强制退出和重启。提交后的降序查询读 8 条，跳过刚提交的 NULL 和空备注后返回正确分页。三个恢复记录 SHA-256 依次为 `b21b7b442476d89f24070eb1ca33db879850665f268193b6194c8251db5e21dd`、`fd079dfef584fccec3cab9a720afedfad16749383611ba4ce0646a3bf4258619` 和 `1071627ffb29857234561edce53b24d97cf30a8a6078349acb7595b8641a7223`。CMake C++17 `-O2` 程序 SHA-256 为 `571de0657826d65f8968513f31ba180eeafe6795815db7123a7115d48d43fa6e`。[性能报告](performance-report-2026-10-30.md#composite-primary-filtered-order-cost-20261123)

<a id="composite-primary-prefix-20261123"></a>
## 2026-11-23 · 大组内按索引顺序分页

五个复合主键用例通过普通和扩展协议执行。294 条响应与 PostgreSQL 18.6 的消息类型、事务状态、错误码、命令标签、列名、类型和结果一致。另有 20 条命名语句二进制记录一致。[SQL 对照](../tests/compat/cases/composite_primary_order.sql)

协议测试将同一家店增加到 4,288 条。在 6,340 行表上，升序或降序跳过两条再取五条都只读取七条。带末列区间的普通语句取一条时读取一条，命名语句绑定大区间后只读三条。使用 `64kB` 的 `work_mem` 触发分页缓存预算，另用 `OFFSET 4100` 超出候选上限，两者均回到表扫描并返回正确的五条。测试同时覆盖旧事务快照、并发改键、末列边界和额外筛选。原生测试验证两个读取方向各跨多页取 161 个索引项，冷读少于 12 页。还核对跨页同键、页数限制、首条候选的错误行位置，以及摘要冲突导致候选不足时重新排序后返回正确行。七个原生测试和十二个客户端回归通过。[协议回归](../tests/composite_primary_range_protocol_e2e_test.py) · [索引页测试](../tests/bptree_topology_corruption_test.cpp) · [行位置与冲突测试](../tests/composite_primary_order_test.cpp)

分别从 `0xC552` 和 `0xC555` 的旧索引起步，各跑 66 步，确认重建前的表扫描和重建后的索引分页。另用 8,355 行的既有 `0xC556` 目录完成 41 步，核对从基线直接启动、保存点回滚、提交前和提交后强制退出。两个读序在冷启动后分别按查询要求读取六条和三条，提交后结果包含新键并排除已删键。三个恢复记录的 SHA-256 依次为 `7eafc6073403fbdb5d978a7993e505b9b6a5558e5f9c344da64028af1e36b79d`、`50cd5f23811efd826934afd4d857b64c40b82db1e4fdac350342d09247f3e18c` 和 `76fe2ae5f07ae72438916cc5d0258f8895971e05dd7b0c0b8852140604a29c58`。CMake C++17 `-O2` 程序的 SHA-256 为 `7625b0f42bd090400a9be5a6006cae280b2578410403526e92ff5e462ba6a7dd`。[性能报告](performance-report-2026-10-30.md#composite-primary-prefix-cost-20261123)

<a id="composite-primary-order-20261123"></a>
## 2026-11-23 · 用复合主键顺序分页

28 条 SQL 分别运行普通和扩展协议，基线和新版各有 56 条响应与 PostgreSQL 18.6 一致。核对消息类型、错误码、事务状态、命令标签、列名、类型和完整结果。覆盖正反序、别名、按列位置排序、NULL、相邻大整数、末列闭区间、多排序键、额外条件、`DISTINCT`、`WITH TIES`、零行窗口和保存点。原复合主键的 238 条响应及 20 条独立二进制参数记录继续匹配。[SQL 对照](../tests/compat/cases/composite_primary_order.sql)

在 2,180 行表上核对实际扫描。降序 `LIMIT 3 OFFSET 2` 取 5 条候选，升序闭区间 `LIMIT 2 OFFSET 1` 取 3 条。命名语句用二进制参数分别绑定宽区间和窄区间，取 3 条和 2 条候选。附加文本条件或另一会话在读事务期间改键时，仍按正常表扫描和排序产生正确结果。新事务能用索引找出改键后的最大值。原生回归还将两个索引键的行位置对换，`LIMIT 1` 在读取错误记录时返回 `XX001`。[协议扫描计数](../tests/composite_primary_range_protocol_e2e_test.py) · [原生排序与校验](../tests/composite_primary_order_test.cpp)

七个原生测试和十二个客户端回归通过，覆盖单列整数主键、索引损坏、排序落盘、排序后的行身份和分页边界。另将同一店铺增至 4,256 条，超过已设置的 4,096 条索引候选上限。降序分页通过扫描 8,355 行返回预期的五个值。

用 `0xC552` 和 `0xC555` 两份旧索引分别做 66 步恢复测试。重建前降序分页扫描全表，重建到已有的 `0xC556` 格式后只读取所需候选。恢复包含保存点撤销以及提交前、提交后强制退出。两份记录 SHA-256 为 `f3b6a38ed6c31ca79bcc8c90c160fe99608c471722c56a16a26e555f4cef157c` 和 `2b1c7f043c48e8d0e12495ffbc08fcca84f2318155003271083eb0ef8e8716e4`。本轮 CMake C++17 `-O2` 程序 SHA-256 为 `1b8014ee4ef8150501780249a2663d5b62af03d14da8a20457f11b0590b75050`。[性能报告](performance-report-2026-10-30.md#composite-primary-order-cost-20261123)

<a id="stored-literal-filter-20261123"></a>
## 2026-11-23 · 扫描前准备文本和整数比较

普通表扫描在开始时准备受支持的列与常量比较。文本相等和不等使用完整字节，整数比较保留完整 64 位值。原生回归直接检查准备结果，再通过查询执行器和存储扫描的公开接口验证结果。用带引号的文字、空字符串、文本 `NULL`、SQL NULL 及相邻大整数核对分支。无效整数、越界转换、函数和显式表达式排序规则保留原来的求值路径。[原生测试](../tests/stored_literal_filter_test.cpp)

26 条 SQL 分别通过普通和扩展协议运行。基线及新版的全部 52 条归一化响应相同，与 PostgreSQL 18.6 比较有 50 条一致。另两条的错误码分别是 `22P02` 和 `22003`，两端一致。PostgreSQL 在扩展协议中直接返回错误，新旧两代本项目均已发送解析、绑定和列描述消息后再返回错误。原复合主键的 238 条协议响应继续与 PostgreSQL 匹配。[SQL 对照](../tests/compat/cases/ordinary_stored_literal_filter.sql)

八次重新绑定同一个命名语句，核对二进制文本和整数参数、完整二进制整数结果及消息顺序。普通表没有索引，非空有效筛选仍分别检查 7 行。另做相关回归，七个原生测试和十七个客户端回归通过。整数反向比较回归在新旧两版都保留一个已知计划差异，`'1'=i` 走表扫描，返回值符合预期。[二进制参数测试](../tests/stored_literal_filter_protocol_e2e_test.py) · [反向比较回归](../tests/integer_reverse_comparison_protocol_e2e_test.py)

旧数据目录重启、索引重建、保存点、提交前和提交后强制退出及冷启动共完成 60 步。恢复后核对真正重复的键、已提交的改键和删除，并用显式内置类型的参数值检查范围和前导筛选的结果。恢复记录 SHA-256 为 `8034a516983b3cc760cad189a50814f9d91716f52de3c7cec4c50410b3d6fa65`。本轮 CMake C++17 `-O2` 程序 SHA-256 为 `079098d87f21c26f55c76ea9e2592d990c611c241b98baaf14aafc294667adf2`。[性能报告](performance-report-2026-10-30.md#stored-literal-filter-cost-20261123)

<a id="composite-primary-range-20261123"></a>
## 2026-11-23 · 按前导键和末列整数区间查找

29 条 SQL 分别用普通、扩展协议执行，上一版和新版的 58 条响应都与 PostgreSQL 18.6 一致。比较消息类型顺序、错误码、事务状态、命令标签、列名及类型和完整结果。覆盖两端包含与排除、反向比较、`BETWEEN`、空串、NULL、最小和最大 `bigint`、相邻大整数、多个前导列和主键列顺序与表定义不同的情况。原复合主键读写的 180 条响应、20 条命名语句二进制参数记录也全部匹配。[SQL 用例](../tests/compat/cases/composite_primary_range.sql)

在 2,180 行的协议测试表中，通过 `pg_stat_tables` 计数验证区间只核对 4 条候选、只给低频前导键读 3 条、查空读 0 条。宽范围改用表扫描。命名语句用二进制参数连续绑定不同店铺、范围和 NULL。另验证旧快照在并发改键后仍能读到旧行。五个相关原生测试和十三个客户端回归通过，包括缺失索引、离线校验及计划缓存失效。B+ 树原生测试验证了跨叶页的同键行位置、空叶页、闭区间边界及超出读页和行数限制时清除部分结果。旧的次级索引创建测试继续验证新旧计划的替换。[协议回归](../tests/composite_primary_range_protocol_e2e_test.py) · [B+ 树回归](../tests/bptree_topology_corruption_test.cpp)

分别用旧程序写出三种索引后冷启动新版，每种格式完成 58 步。旧文件按原格式读写，范围查询重建前读表，重建后由 `0xC556` 索引定位。验证插入、改键和删除的保存点回滚，以及分别在提交前、提交后强制退出并启动同一目录。重启后的等值和区间查询、重复键拒绝及删除结果均符合预期。按 `0xC552`、`0xC554`、`0xC555` 顺序，恢复记录 SHA-256 为 `945db08afc0639226c3ece26bcf6bf5de02c2308f6db0cc415b00ae85f531f98`、`42c37d49d295c52d753fe27a90bd6c3050a9d2e44f90159b77c3a408c01d87fe`、`28d6b86394b7f5cba574784f27dcec180c8ccfca4d990fd10b9973f97e17b022`。

新版离线校验检查了重建夹具中的 156 个堆页和 92 个页号绑定索引页。上一代程序在同一夹具上报未知 B+ 树格式标记。本轮 CMake C++17 `-O2` 程序 SHA-256 为 `f85805bbdb542f85e73d3231abb7851af1a0042a04091601a2cf2f3ae0599124`。[索引格式](PACKAGING.md#复合主键索引格式) · [性能报告](performance-report-2026-10-30.md#composite-primary-range-cost-20261123)

<a id="composite-primary-fingerprint-20261123"></a>
## 2026-11-23 · 用完整复合主键缩小查找范围

与 PostgreSQL 18.6 逐条比较普通及扩展协议中的消息类型顺序、错误码、事务状态、命令标签、列名、类型和完整结果。复合键读写、查询、修改和删除三组分别匹配 66、58 和 56 条响应。另有 20 条命名语句二进制参数记录一致，涵盖空串、字节 `01` 和约 2.4 KiB 的多字节文本。单列文本主键的 112 条对照全部匹配。[复合键写入](../tests/compat/cases/composite_primary_keys.sql) · [复合键查询](../tests/compat/cases/composite_primary_lookup.sql) · [复合键修改和删除](../tests/compat/cases/composite_primary_mutation.sql)

原生测试用事先独立算出的 SHA-256 结果核对三组固定索引键，覆盖空字符串及原来拼接后相同的两组非等值主键。测试主动把另一条记录的位置放进同一个索引键下。查询从索引读到两个候选后只返回匹配的一行，真正重复的写入被拒绝，仅共享索引键的不同记录仍可写入。五个索引与回滚原生测试和九个客户端回归通过，覆盖重复读、并发条件重查、保存点撤销、索引重建与页校验。另有三个认证及备份摘要的原生测试通过，其中备份摘要专项验证了 864 项。[原生回归](../tests/composite_primary_fingerprint_test.cpp) · [查询计数](../tests/composite_primary_lookup_protocol_e2e_test.py) · [写入目标与并发](../tests/composite_primary_mutation_protocol_e2e_test.py)

从旧程序创建的 `0xC552` 和 `0xC554` 两份数据分别启动，每次核对 47 步。两种旧索引均可读写，重建后确认写入 `0xC555`，命中和无结果分别读取 1 条和 0 条候选。对插入、改键和删除分别核对保存点撤销、提交前强制退出和提交后强制退出的同目录恢复。重启后再次验证重复键报 `23505` 和删除目标计数。两份记录 SHA-256 依次为 `d321d5b977a021e673b451a74f319577f05ed3dad14ac56478cc8887c10f9104`、`502751fe841e09703dda8328a21a1da26244978376d15e0c0f645665b8d0a44f`。

另在 `PREPARE TRANSACTION` 后强制退出。新版分别恢复带 `0xC554` 和 `0xC555` 索引的事务，提交和撤销各验证一遍。每个场景的 14 条回复与旧程序的对应场景一致。待决事务存续时重建返回 `XX000`，索引标记保持原值。处理完事务后重建成功，数据库按处理结果查找记录并判断重复。记录 SHA-256 为 `05acb56877b82b5a8971d33a6799c0d3369290cc11a2ebf255ea7d9bc505c7ee`。

新版对 544 行重建夹具运行离线页校验通过，校验了 24 个堆页和 36 个页号绑定索引页。旧程序在同一夹具上报未知的 B+ 树格式标记。本批 CMake C++17 `-O2` 程序的 SHA-256 是 `7254e913b92830a84c1a5cb59a64263c63c6b929a9d03bfaa9d5bdd67364c211`。[索引格式](PACKAGING.md#复合主键索引格式) · [性能报告](performance-report-2026-10-30.md#composite-primary-fingerprint-cost-20261123)

<a id="composite-primary-mutation-20261123"></a>
## 2026-11-23 · 按复合主键修改或删除

28 条 SQL 分别经普通和扩展协议执行。基线 `1f9defd7` 和新版的 56 条归一化响应均与 PostgreSQL 18.6 一致。覆盖命中、无结果、空文本、引号、相邻大整数、改键冲突、外键级联、保存点和 `RETURNING`。新版记录 SHA-256 为 `9049b0a0e82d8f0dab558c6926ebfa504a9580a1d81e0af3c4727b8cd0cc042b`。[SQL 用例](../tests/compat/cases/composite_primary_mutation.sql)

独立协议回归用当时的 `0xC554` 索引核对了读取计数，普通和命名语句重新绑定的修改或删除均能用索引。带空格的列名也可以用完整键定位，两个键拼接后字节相同的情况只会删掉两个列值都匹配的记录。两连接测试验证了等待期间改键后命令返回零行、未改键时更新最新版本、重复读遇到并发更新时报 `40001`。另将这三组等待行为与 PostgreSQL 18.6 实际执行的 23 条协议记录逐条核对，结果一致。记录 SHA-256 为 `11043d3971761f86bd31cd288a60ed1d404de203817d3286e10cee816e150408`。[索引与并发回归](../tests/composite_primary_mutation_protocol_e2e_test.py)

从旧版的 `0xC552` 索引打开数据目录时，写入仍通过表扫描。重建索引后，用计数核对首次写入走索引、同一事务已有写入时使用原路径。分别在提交前和提交后强制结束进程，再核对更新、删除和索引使用。34 步恢复记录 SHA-256 为 `0d5da476b00bca28d240da8b1b55ccc3b121e93a8e64d45d94f60d6746ddfefe`。另外通过四个原生测试和九个相关协议回归。新版程序 SHA-256 为 `c65c4826ae398887aaba5caa17de311381c54ee38cad6b83f94f78d784f1249b`。[性能报告](performance-report-2026-10-30.md#composite-primary-mutation-cost-20261123)

<a id="composite-primary-lookup-20261123"></a>
## 2026-11-23 · 用完整复合主键查找记录

29 条 SQL 在普通和扩展协议分别运行，新旧两版的 58 条归一化响应都与 PostgreSQL 18.6 一致。覆盖条件顺序、复合主键列顺序、同前缀查询、空字符串、相邻大整数、SQL NULL、附加条件、部分键、事务改键及重建索引。新版对照记录 SHA-256 为 `7af3c51771547071347aa3d834357554691ef719620bcc8688e01f3023d8a6c1`。[SQL 用例](../tests/compat/cases/composite_primary_lookup.sql)

另用 131 行的独立表核对 `pg_stat_tables` 计数。当时的 `0xC554` 索引在普通查询及命名语句的二进制参数按同前缀键探测时只读 2 条候选，唯一前缀命中读 1 条，前缀无命中读 0 条。两连接间提交改键后，重复读事务通过表扫描读到原键，新事务通过索引读到新键。串行化事务和大小写不敏感的比较规则继续使用表扫描。前一批复合主键的 20 条二进制参数记录仍与 PostgreSQL 18.6 一致。[协议回归](../tests/composite_primary_lookup_protocol_e2e_test.py)

从旧版创建的 `0xC552` 文件启动，逐次核对查询结果和 `EXPLAIN ANALYZE` 中的实际路径。重建前使用表扫描，重建后使用索引。分别在事务提交前、提交后强制结束进程，重新启动后核对正确的键和查询路径。37 步验证记录 SHA-256 为 `509017685903f7c421d302c632f875b3b4adb5a850a70dab6a6117e842dac1d0`。新版程序 SHA-256 为 `1e13fce9214c5e9ae946613e70d047f368f0b5d0db470e31eaef3de5655ec82d`。[性能报告](performance-report-2026-10-30.md#composite-primary-lookup-cost-20261123)

<a id="composite-primary-keys-20261123"></a>
## 2026-11-23 · 普通表的复合主键

旧版 `c061dae1` 的生产源码与 `35900198` 相同。在复合主键测试里，它有 30/66 条普通及扩展协议响应与 PostgreSQL 18.6 一致。不同键共享索引里的前 20 字节，或两组列拼在一起得到相同的字节时，写入会错误失败。给已有表加主键同样会失败。新版 66/66 条一致，覆盖正常写入、真正重复时报 `23505`、冲突时跳过、部分列筛选、多行更新撤销、外键引用、保存点和重建索引。[SQL 用例](../tests/compat/cases/composite_primary_keys.sql)

另用两个二进制文本参数绑定命名语句。测试键涵盖空串、含字节 `01` 的两组列值和两个共用开头的约 2.4 KiB 多字节文本。重建后逐一验证重复写入、查找命中和无结果。核对错误码、消息顺序、结果字节及列描述，两端 20 条归一化记录一致。该记录 SHA-256 为 `e966d6d7d290eccaaeba73f22da3b127d66ec15403e4475dc79ec1e9f9687e09`。

并发回归将 160 行写到同一索引前缀并跨越多个叶页，重建后验证两端的重复键。使用两个连接验证重复读事务的插入和修改都能查重，删除回滚后仍拒绝重复键，改键提交后可以重用旧值。忽略大小写的排序规则也能检测到落在不同物理键中的重复值。旧版数据目录的升级恢复测试完成 40 步，涵盖保存点、重建前后的未提交强制退出，以及改键提交后强制退出。记录 SHA-256 为 `7c8e9995a0c550e0fcd7d6ec6df86c338fb209afaa172d4b59d36275370a4e41`。[并发回归](../tests/composite_primary_key_protocol_e2e_test.py)

另外通过七个相关原生测试。单列文本主键的 112 条对照响应继续全部匹配。重建后的 1,056 行数据副本通过离线堆文件和索引校验。构建产物 SHA-256 为 `8acdfa78efdd703f5f005f9e72f8311270428c2204eca8b2b39fff2095c8324d`，66 条新版响应记录 SHA-256 为 `d265c8971dc74c30f5135edb4ca5fed0dd6012446506c115398a0737c90f0833`。[重建原生测试](../tests/reindex_single_pass_test.cpp) · [性能报告](performance-report-2026-10-30.md#composite-primary-keys-cost-20261123)

<a id="long-text-primary-keys-20261123"></a>
## 2026-11-23 · 单列长文本主键

两组 SQL 在普通和扩展协议各执行一遍。新版的 112 条响应全部与 PostgreSQL 18.6 一致，基线 `978fd588` 为 50 条。其中，原长文本主键的 16 条复现已全部通过。扩展用例包括已有表加主键、直接建表、命中与无结果、完整键重复、空字符串、`CHAR` 尾部空格、更新、删除、级联及未命名的延迟外键。[原复现](../tests/compat/cases/long_text_primary_key_collision.sql) · [扩展用例](../tests/compat/cases/long_text_primary_keys.sql)

命名语句接收二进制文本键，覆盖同前缀的 150 个短值、两条约 2.4 KiB 的多字节长值和空串。重建索引后，取跨页的多个位置和两个长值，并验证两个未命中的键。忽略两端各自的表来源编号后，二进制结果、列描述和消息顺序与 PostgreSQL 18.6 一致，记录 SHA-256 为 `05074e874fb0b20bf58b0aa0f9525274a6f02fe4a1eb164939895efd3196cbd5`。

从旧版创建的 `0xC552` 索引和表启动，完成 45 个步骤。先验证旧索引遗漏的行仍能查到，再核对保存点回滚、提交前强制退出、重建索引、提交后强制退出。重启后索引保持 `0xC554`，提交的改键和删除生效，外键接受新的完整键并拒绝旧键。对重建后的独立数据副本运行离线校验通过。恢复记录 SHA-256 为 `250fc044ac4aa62307dde42bfef8f3bf42ecd09ababf332f704a4a0d95e2d288`。

两连接并发写入同一个长键时，后一个写入等待。先前的插入提交后，后一个写入报 `23505`。先前的删除回滚后，重用该键同样报 `23505`。先前的改键提交后，旧值可以重新插入。另验证重复读事务仍能看到其他连接改键前的值。并发写入和重复读记录 SHA-256 分别为 `938ce622b5703570f1a70b27540ab1c4e7d1603df8b01e0b1b7948f012ebe929` 和 `36f3f45e881b6ad093ac1017993dcad5d78aea6efd0410f4ed182c33f48c16bc`。[并发回归](../tests/long_text_primary_key_protocol_e2e_test.py)

另跑七个通过的原生测试和十二个通过的客户端回归。基线和新版的建表原生专项均在重复列名处抛出 `42701`，测试预期接收布尔值。新版程序 SHA-256 为 `47342060804ac82970f02f644c8b5a98b1c5d4ebe153a048cd5316b7a1c6a502`。两组新版对照记录 SHA-256 分别为 `726d2ddc70d80812ec2984bcb6b9e140ba47b0f458b4b0e1832955f053843f31` 和 `31d00091c2def5bf4d1e53aefc11cbd54fa28182c3f6d3bb42b88b7741c95dda`。[建表专项](../tests/create_table_primary_key_validation_test.cpp) · [性能报告](performance-report-2026-10-30.md#long-text-primary-keys-cost-20261123)

<a id="bounded-btree-equality-20261122"></a>
## 2026-11-22 · B+ 树多行等值查找

新原生用例构建 275 条同前缀记录，再写入 2,000 条更大的键。移除 101 个指定位置后，重新打开索引，找回剩余 174 个位置并逐项核对。旧版同样找回 174 个位置，但读取了 45 个缓冲池未命中页，新版为 6 个。另检查前段和中间无结果、最后一个键，以及已有的叶链循环和页类型损坏用例。[原生回归](../tests/bptree_topology_corruption_test.cpp)

旧版建立的 768 行表可由新版重新打开。恢复检查完成 58 个步骤，分别在提交前、提交后和重建索引后强制结束进程。重启后，已提交的更新和删除准确反映在重复键查询中。记录 SHA-256 为 `b1d1d19777b7f006e67a3394e9e34f4744a3f11f3f56259f56ffa7684f1b6b23`。

六个原生测试和六个客户端回归通过，包含 B+ 树并发、索引完整值检查、缺少索引、损坏页、命名语句参数、重复前缀和完整协议。等值查询代价专项在新旧两版同样于 GiST 用例失败，返回行正确，实际使用了顺序扫描。[索引损坏](../tests/index_corruption_protocol_e2e_test.py) · [完整值检查](../tests/index_scan_full_value_protocol_e2e_test.py) · [等值查询代价](../tests/equality_scan_cost_protocol_e2e_test.py)

表内文本比较的 92 条普通与扩展响应仍与 PostgreSQL 18.6 一致。当时长文本主键冲突用例的 16 条响应中有六处与 PostgreSQL 不同。该用例在 11 月 23 日通过。该轮程序 SHA-256 为 `aaf50a8d7bd1653f668ba4c0acdd777360aac5d1cece1b62bb5f90c8ca1bec0c`。[文本对照](../tests/compat/cases/stored_text_equality_keys.sql) · [长主键测试](#long-text-primary-keys-20261123) · [性能报告](performance-report-2026-10-30.md#bounded-btree-equality-cost-20261122)

<a id="stored-text-equality-20261122"></a>
## 2026-11-22 · 表内文字比较和约束检查

普通和扩展协议各跑 46 条语句。新版的 92 条响应全部与 PostgreSQL 18.6 一致，基线 `83123620` 为 90 条。两条差异来自同一次建索引操作。已有 `CHAR` 值忽略尾部空格后相等时，新版返回 `23505`。对照包含逐行筛选、两列比较、空字符串与 `NULL`、显式二进制排序、更新删除和回滚、单列与复合唯一索引、给已有数据加主键和验证外键。另核对一个唯一二级索引中具有相同前缀的两个长文本键。[对照 SQL](../tests/compat/cases/stored_text_equality_keys.sql)

从基线数据目录启动新版，完成 29 个步骤。在提交前和提交后分别强制结束进程。第一次重启后，子表仍有原来的孤立引用，外键验证再次失败。第二次重启后，已提交的修复和唯一索引仍有效。补齐后的外键能验证，并拒绝无对应记录的引用。恢复记录 SHA-256 为 `ce86a2d6d8a4e687219087e4c7001b538148140dffee06fee72bac20682ecc75`。

九个原生测试和十一个客户端回归通过，包括自定义排序规则、唯一索引失败后清理、空文本、完整外键值、历史数据验证和完整协议。外键历史数据验证专项核对了启动时的 142 条及重启后的 12 条操作。[排序规则](../tests/collation_test.cpp) · [唯一索引](../tests/unique_index_enforcement_test.cpp) · [历史数据验证](../tests/constraint_not_valid_protocol_e2e_test.py) · [外键完整值](../tests/foreign_key_full_value_protocol_e2e_test.py)

当时给已有数据加主键，如果两个文本键的前 20 字节相同，等值查询会漏掉第二个键。当轮的新旧版对这组测试的 16 条响应完全相同，查询漏行、新键插入失败和合法外键引用被拒绝分别在两种协议中复现。[原复现](../tests/compat/cases/long_text_primary_key_collision.sql) · [11 月 23 日修复](#long-text-primary-keys-20261123)

新版程序 SHA-256 为 `96aae6a18a53df8758e1911ddda42b944c63bab83c574e09edf1af693babdc3a`。PostgreSQL、基线、新版对照记录的 SHA-256 分别为 `28ca54114edfba287c6df71491ed384e7917e5e9f27d1d75f8b6e4385003d17d`、`0cd6da6f4b6476c21f429cd5e1464cc3720f061bfb9adbc877db9385b1808038` 和 `26204c02a2dff2822a3a305656d65820a1cdabdb8bf969261abd659a0aae4399`。[性能对照](performance-report-2026-10-30.md#stored-text-equality-cost-20261122)

<a id="ordinary-text-function-filter-20261122"></a>
## 2026-11-22 · 用文本函数筛选行

普通和扩展协议各执行 46 条语句。新版的 92 条响应全部与 PostgreSQL 18.6 一致，基线 `9a2f5b24` 为 82 条。对照核对返回行、列名、类型编号、完成标签、错误码、消息顺序和事务状态。用例涵盖多字节字符、列别名、`NULL`、`LIMIT 0`、负长度、无效列名、同名用户函数、表达式索引和主键筛选。[对照 SQL](../tests/compat/cases/ordinary_text_function_filter.sql)

命名预编译语句接收二进制整数和文本参数，按参数筛选后分别返回整数 7、19 和空结果。二进制返回值、输出类型和协议消息均与 PostgreSQL 一致。描述中的表编号和列位置随实例而异，比较前排除这两个来源字段。匹配记录 SHA-256 为 `ff94ce22baa3954676eb72ff4fc1989489afab59dabd39dc4eed9e19b8318ba7`。

从旧版创建的数据目录启动并完成 25 个恢复步骤。用文本函数检查已读行，分别在提交前、提交后强制结束进程。重启后只保留已提交的修改，已保存的同名用户函数仍可调用，新连接恢复默认查找顺序。恢复记录 SHA-256 为 `c64fa5920591821263666388c7b4c2ca9844926508084bf64654fa53be85bd14`。

八组既有 SQL 用例的 346 条响应与基线一致。另通过六个原生测试及十一个客户端回归，涵盖解析器、文本截取、表达式索引、普通表筛选、字符串函数、区域设置、数组类型、设置视图、连接、导入导出和完整协议。`starts_with` 与 `strpos` 专项分别通过 444 和 294 项客户端检查。[解析器](../tests/parser_phase1_test.cpp) · [表达式索引](../tests/expression_index_test.cpp) · [普通表筛选](../tests/ordinary_scalar_where_protocol_e2e_test.py) · [starts_with](../tests/starts_with_signature_protocol_e2e_test.py) · [strpos](../tests/strpos_signature_protocol_e2e_test.py)

自定义函数声明专项的 956 条响应在新旧两版一致，均有 162 条检查失败。带复合类型的声明首先出现 `42704` 类型找不到，后续调用也受影响。仅替换测试随机标识后的两版记录 SHA-256 均为 `be08892e4561a461134de3f94001560f6a4b03296b0a8d7f560882f197f4ed05`。[自定义函数声明测试](../tests/custom_scalar_routine_declaration_protocol_e2e_test.py)

新版程序 SHA-256 为 `1dd82fd52ef08e17276da77ae38067d53004de55e3810ba6b7f3d2568b9c080b`。PostgreSQL、基线和新版对照记录的 SHA-256 分别为 `b1fdd04bac00581c01044a883181a684359c236494cd987fffdd60791ba9d3af`、`889d71ccf474fc3ae82a4a093993effae9f5073514b5e27505cf93ae654d307e` 和 `18358f8a4db0777935f03489d5b8dd1dd6f58bfaf3a85a61cfdae547bf502e05`。[性能报告](performance-report-2026-10-30.md#ordinary-text-function-filter-cost-20261122)

<a id="text-equality-deterministic-20261122"></a>
## 2026-11-22 · 文本相等比较

普通和扩展协议各执行 25 条语句。基线 `e0344dfc` 与新版逐条一致，各有 48 条与 PostgreSQL 18.6 一致。核对两种 Unicode 重音写法、大小写差异、末尾空格、空字符串、`NULL`、筛选、更新、连接结果和排序。两处既有差异都在扩展协议。一处排序规则冲突在两端都返回 `42P21`，本项目先发送列描述，再报告错误。另一处文本连接的行和值正确，游标描述仍缺列信息。[对照 SQL](../tests/compat/cases/deterministic_text_equality.sql)

从基线创建的数据目录启动新版，完成 19 个恢复步骤。用两种 Unicode 写法分别筛选同名文本，一次在未提交更新后强制结束进程，一次在已提交更新后强制结束进程。重启后只有已提交的更新可见，两种写法仍匹配不同的行，`NULL` 所在行仍可读。恢复记录 SHA-256 为 `c3673d8ec7d8c7423241fde9e7379891b32eacb6429454e7b34a07b7f2298244`。

九组既有 SQL 和设置视图用例共 174 条响应，与基线逐条一致。另通过 6 个原生测试及 9 个客户端回归，覆盖忽略大小写、显式系统区域设置不可用时的错误、`CHAR` 尾部空格、位串、内部字符、枚举、窗口、设置读取和完整协议。设置视图命名语句的二进制响应重现此前与 PostgreSQL 一致的字节。[文本比较测试](../tests/text_comparison_type_test.cpp) · [大小写测试](../tests/text_case_locale_protocol_e2e_test.py) · [连接排序规则测试](../tests/join_collation_role_protocol_e2e_test.py)

新版 SHA-256 为 `4ca96f7e266803553a3a102d9bb44a1ca0f784b7ac0240b3a2932bc7644d79b3`。PostgreSQL、基线和新版协议记录的 SHA-256 分别为 `6b2f8c622e465e4c97b99ef4d5634fcb423805b61f26017a7da10ddeee29d1c7`、`8e9deaca6c79e0247ffe20f52706b11ba8ba9e98bc14035cd76084a7034ca1d6` 和 `ddf29dd56b7733a3ae868fc0c8ab93a1782bdf9a4568775159181a042b14a827`。[性能报告](performance-report-2026-10-30.md#text-equality-deterministic-cost-20261122)

<a id="pg-settings-expressions-20261122"></a>
## 2026-11-22 · 用 SQL 查询当前设置

普通协议和扩展协议各执行 39 条语句。与 PostgreSQL 18.6 对照，基线 `d4ecc910` 有 39 条一致，新版有 76 条一致。对照核对返回行、列名、类型编号、完成标签、错误码、消息顺序和事务状态。用例覆盖 `CASE`、数值转换、排序、去重、计数、外连接、子查询和列别名，以及 `SET LOCAL` 在保存点和事务回滚后的值。两条剩余差异来自同一条 `GROUP BY` 聚合。本项目返回 `0A000`，PostgreSQL 返回两个分组。[对照 SQL](../tests/compat/cases/pg_settings_expressions.sql)

另以带文本参数的命名语句查询 `work_mem`。每次更改设置后重新绑定，二进制结果按顺序返回整数 4099 和 8195。PostgreSQL 与本项目在该用例的完整协议字节一致，SHA-256 为 `79d3161d9808fe2efa1e173f337a316aa34f699e19aea9ac1731014f31851dbd`。

从基线创建的数据目录启动新版，完成 16 个恢复步骤。用用户表连接设置视图，分别在未提交和已提交的插入后强制结束进程。重启后仅保留已提交的行，设置恢复为新连接的默认值，本次连接临时设置的值没有持久化。恢复记录 SHA-256 为 `169a244f6fa588ef26efe8574afe1f037a51c462a39b188629f3d7eb3ebc3fb2`。

此前 490 条既有 SQL 对照响应及 104 条序列和 schema 改名响应与基线逐条一致。设置视图、普通 `CASE`、设置启动与事务回归、类型目录、完整协议、导入导出和 schema 改名专项通过。[设置测试](../tests/pg_settings_query_protocol_e2e_test.py) · [普通 CASE](../tests/ordinary_case_prepared_protocol_e2e_test.py) · [超时设置](../tests/timeout_settings_protocol_e2e_test.py)

新版 SHA-256 为 `0e12a08709122fe9eecf8bad35105cf6b598ad2b808bcdd1dc3849d9bc5b6286`。PostgreSQL、基线和新版的协议记录摘要分别为 `9a7c277682e0dec15622b36f4e2c30ffbff4ecbf9cb194ab0f148e780bd37f62`、`4054a9379d43626921ad13f923f5cd4d526575c46f156fa1fc96f6fbbc2bb647` 和 `c5fe080d2baf18e2b001cdcd13e72ef8fab62f4cfd46ea5e5f0ab798d8b196f0`。[性能报告](performance-report-2026-10-30.md#pg-settings-expressions-cost-20261122)

<a id="schema-rename-sequences-20261122"></a>
## 2026-11-22 · schema 改名后继续使用序列

普通和扩展协议各执行 52 条语句。104 条响应中有 103 条与 PostgreSQL 18.6 一致，基线 `23b47855` 有 51 处差异。用例覆盖独立序列、`SERIAL`、`IDENTITY`、其他 schema 中的列默认值和视图、带点或空格的名称、回滚，以及重建旧同名序列。普通视图还分别验证保存时确定序列和使用 `text` 在执行时查找序列。删除自增列所在的表后，双方对旧序列都返回 `42P01`。扩展协议中 PostgreSQL 在解析阶段返回错误，本项目先发送列描述，再在执行阶段返回错误。[对照 SQL](../tests/compat/cases/schema_rename_sequences.sql)

从基线创建的数据目录启动新版，完成 38 个恢复检查步骤。旧视图中无法确定归属的序列名会阻止改名，旧文件保持原样。替换该视图后，在同一目录分别强制中止未提交改名和已提交改名的服务进程。前者恢复旧名称、授权记录和视图定义，保留改名期间已取出的值 43，下一次取号为 46。后者恢复新名称和同一序列编号，下次取号为 52。两个视图重新启动后仍可读取原序列，使用中的序列拒绝被直接删除。另用原生测试核对不含目录默认值记录的旧表定义，改名后原列默认值保存为序列对象编号。

此前七组 SQL 用例的 490 条响应和表、视图改名的 126 条响应与基线一致。序列回滚、所有权、带引号的改序列选项、文件同步失败恢复、完整协议及客户端导入导出测试通过。普通 `CASE` 协议套件在两版都出现同一处 `pg_settings` 查询错误，涉及错误码、返回行和列类型三个断言。[文件碰撞和序列检查](../tests/rename_schema_guard_e2e_test.py) · [文件同步测试](../tests/sequence_namespace_durability_test.cpp) · [CASE 套件](../tests/ordinary_case_prepared_protocol_e2e_test.py)

新版程序 SHA-256 为 `bb31973c66d8c759baea4930170490e1ae8efeb07d6a5dfa8f032b826ea77744`。原始记录留在本地，PostgreSQL、基线和新版协议记录的 SHA-256 分别为 `b16340114b8cf8405f3f3d267e9b9ceadf719a5ba451f2d3cc3d2a83f6a5a6d8`、`cc03b260cd2e485074bdde18e90bb9a440ed67b31469558efc99670034baa956` 和 `f054e9859c954c9192664761b10893571af8b580e7acfb25ebb76bbcd82934ee`。恢复记录为 `fe1b9755f81d2e2e419bc1216d80b19c8a1548f326f88721ebac9d9d290050e2`。[性能报告](performance-report-2026-10-30.md#schema-rename-sequences-cost-20261122)

<a id="schema-rename-20261122"></a>
## 2026-11-22 · schema 改名

普通和扩展协议各执行 63 条语句，125 条与 PostgreSQL 18.6 一致，基线有 74 处差异。核对空 schema、带引号的名字、跨 schema 视图、外键、目录冲突、只读事务和默认权限。普通和扩展协议的授权、撤销授权和修改默认权限均返回 PostgreSQL 使用的完成标签。剩余一处差异出现在撤销表读取权限后，双方都返回 `42501`。PostgreSQL 在绑定阶段拒绝查询，本项目先返回列描述，再在执行阶段拒绝。[对照 SQL](../tests/compat/cases/rename_schema_with_views.sql)

从基线创建的数据目录启动新版，验证 27 个恢复步骤。强制终止一个含未提交改名的进程后，原 schema 名称、对象编号和视图文件字节恢复。已提交的改名经历强制重启后仍可导出报表，原外键仍拦截无效记录。重新创建旧 schema 时分配了新编号。恢复记录摘要为 `51408f33dc4a54527ff1a23eb224cf75fd14ec7b26ba6e1a51b4f05903f3eb78`。

双连接验证中，改名事务能通过新名字读取数据。另一个连接在提交前使用新旧名字查询都返回锁等待错误 `55P03`，提交后能用新名字查询，也能从原报表读到同一条记录。

七组既有 SQL 用例的 490 条响应与基线一致。另通过原生视图和碰撞测试、完整协议、表迁移、授权和客户端导入导出测试。在这一版，schema 改名专项验证了拒绝序列、受影响的物化视图、目标表文件冲突及带点的目标物化视图键冲突。拒绝改名后，旧对象仍可查询。[客户端碰撞测试](../tests/rename_schema_guard_e2e_test.py) · [原生碰撞测试](../tests/rename_schema_collision_guard_test.cpp)

新版 SHA-256 为 `e63bac2b8298f894d7701622011e248cb2ca7578de212c4c2da4550ce148d55c`。三份协议记录的摘要分别为 PostgreSQL `3e1abac75e0f1b3d6e43d6db58ab7c33dd17c6c379b62a3131a44318cd3fbb25`、基线 `020143c3935128e2baf618a7366048fc9978cf5596e81d972e21909678e1c222` 和新版 `5638564a0e4788c6cd249e9808186182fde883adf67dbb3ae9cae4f7fd42b796`。[性能报告](performance-report-2026-10-30.md#schema-rename-cost-20261122)

<a id="view-table-rename-20261122"></a>
## 2026-11-22 · 表改名或迁移后仍可查询视图

两种协议各执行 76 条语句。新版 152 条均与 PostgreSQL 18.6 一致，基线有 48 处差异。核对完整结果、列名、类型、命令标签、错误码、消息顺序和事务状态。用例覆盖带引号的表名、原同名表仍存在、改名后重建旧同名表、别名冲突、连接、带限定名的星号、子查询及事务回滚。[对照 SQL](../tests/compat/cases/rename_table_view_sources.sql)

从 `f7a27e14` 生成的数据目录启动新版，执行 26 个验证步骤。未提交的改名和移动表各经历一次强制退出，重启后读取原来的数据并逐字节校验视图定义。提交的移动在重启后继续有效，客户端导出的两列与原表相同。外层视图的文件在两次修改前后保持一致。恢复记录 SHA-256 为 `5e7d06c439e970fbc6ff566ecd404dfb3e44f312c4c44b39f62a27a6abf40a02`。

六组既有 SQL 用例共 410 条普通和扩展协议响应，与基线逐条一致。完整协议、视图替换、命令标签和触发器测试通过。两份既有 schema 移动测试改为验证已支持的行为，检查表的数据和文件留在原数据库，新的 schema 与另一数据库同名时也能正常移动。更新后的测试在基线和新版都通过。原生视图测试也通过。[原生迁移测试](../tests/alter_table_set_schema_guard_test.cpp) · [客户端迁移测试](../tests/alter_table_set_schema_guard_e2e_test.py)

新版 SHA-256 为 `c49154ac59d119ede429c92c72054bd97c1a605ae681f99456392283adf5bb94`。PostgreSQL、基线和新版对照的记录摘要分别为 `5041d6920bd87041ee82708259bcb870930c50215499207f0f23dcb61a833b4f`、`7f0d6a91e6602a0bdd927db727d2372c1184d4d11649a8aefe46866a710891c0` 和 `25890d013624045f4284ba8c5b7d0d2239ae4a900eef7cc6c996ae69cf23a97f`。[性能报告](performance-report-2026-10-30.md#view-table-rename-cost-20261122)

<a id="view-source-identity-20261122"></a>
## 2026-11-22 · 新建视图固定其来源

普通和扩展协议各执行 40 条语句。结果行、列名、类型、命令标签、错误码和事务状态都与 PostgreSQL 18.6 一致。基线每种协议有 15 处差异，会受同名表或临时表影响，随后也无法改原表的列名。用例覆盖嵌套视图、显式连接、公用表表达式、派生表、标量子查询和集合查询。替换视图可选择新来源，回滚后恢复原来的来源。[对照 SQL](../tests/compat/cases/view_source_identity.sql)

五组既有 SQL 用例在两种协议上共 310 条，新旧版响应一致。覆盖视图连接、列改名、分组集、带引号的视图和查询路径。

在未提交的视图替换后强制终止进程，重启后还原了原视图的来源。后续提交替换并正常重启，返回了新来源的行。共验证 24 次操作，其中普通与扩展协议的导出都检查了完整数据。另从旧版数据目录启动新版并验证列改名和恢复，共记录 21 个步骤。两份恢复记录摘要为 `06b0ca9701a5631b9999c345b4158f01b6cd1db4be03a712a2cc384b2843b9ab` 和 `74b3f03a175e187dabc7ab2ec325dadda9c202c81388cd4d856b6821626f95a1`。

完整客户端协议、视图替换、命令标签、视图触发器、时间类型查询和客户端导入导出共六套回归通过。初次并行执行有套件等待响应超时，使用 60 秒等待上限完成了复测。原生视图测试通过。视图列依赖原生测试在新旧两版的 242 项检查中各失败一项，带列别名的 `pg_class` 来源缺少预期的列编号。[性能报告](performance-report-2026-10-30.md#view-source-identity-cost-20261122)

新版 SHA-256 为 `d488672a9cb029f6c0a0fd77ba01c87639ef295755897e73761adc6952f983b0`。PostgreSQL、基线和新版对照的记录摘要分别为 `b23e5f69ddd6648d11b3fafb15a858d81972149872e95eea50d48715d67ae72f`、`96ebb46a9262b64eb4e42ca27339ce28615df248df4a69b14d04b007bc3cb1e9` 和 `ee0897ac24db418fda1f216f8fa3392d6d1a3828aed39d5a12c01df0fe587478`。

<a id="join-ordinary-views-20261122"></a>
## 2026-11-22 · 查询时连接普通视图

普通和扩展协议各执行 46 条语句。新版共 92 条与 PostgreSQL 18.6 一致，基线共 54 条一致。覆盖表和视图两侧交换、自连接、外连接、`USING`、`NATURAL`、空值、空字符串、分页及透过另一层视图读取。核对错误码和消息顺序，包括准备时拒绝歧义、缺列和非布尔连接条件。带序列的视图在 `LIMIT 0` 时没有取号。[对照 SQL](../tests/compat/cases/join_ordinary_views.sql)

同一项二进制用例在 PostgreSQL 和新版上都通过。描述语句和描述游标提供两个整数列及正确的格式，绑定二进制参数后可暂停、继续并读取两个二进制批次。前一轮基础表改列名的 138 条协议对照也在新版通过。[协议测试](../tests/postgres_protocol_test.py#L622) · [基础表改名对照](#rename-dependent-views-20261122)

从前一版创建的数据目录启动新版。新执行器可立即查询旧视图，在事务中可以看到刚修改的数据。强制退出后回滚未提交的更新，之后提交的表改名和新数据可在重启后查询。共记录 21 个步骤，核对了视图文件的摘要。[性能报告](performance-report-2026-10-30.md#join-ordinary-views-cost-20261122)

额外检查了指定模式的视图和空值、文本布尔连接条件。只有基础表读取权限的角色能查询基础表，通过普通视图连接或直接读连接视图时返回 `42501`。

11 套客户端回归通过，包括完整协议、多表与自连接、引用带引号的列、空值比较、数组合并键、整数连接、视图替换、导入与事务隔离。

新版程序 SHA-256 为 `67442d1ff7647ba643d6b2947a4946d450ac86b63d515df32c4a0fbd981b376d`。PostgreSQL 对照、新版对照和重启记录的 SHA-256 分别为 `e07aff53aec6be97d75fcca5f68cc150395c1a8f3e581de9469af3042d3cef60`、`ed9cd31474149311723f88ed4bd6f6a3ec34ac9384a825b7b1fea6f3b13ee132` 和 `8fe708965da45cd0ee9ad9b2aa18de2402024ed99957ee040fd661fd2f536ab7`。

<a id="rename-dependent-views-20261122"></a>
## 2026-11-22 · 基础表改列名后查询普通视图

普通和扩展协议各执行 69 条语句。新版共 138 条与 PostgreSQL 18.6 一致，基线共 108 条一致。核对行值、列名、类型、命令标签、错误码和事务状态。覆盖带引号的目标名、连接中相同的新名字、带表名限定的字段、星号、派生表、相关子查询和依赖另一视图的计算。改名事务和保存点都能撤销。重新绑定含有 `nextval` 的视图后，首次取号仍为 1。[对照 SQL](../tests/compat/cases/rename_column_dependent_views.sql)

用前一版建表和视图，再打开同一数据目录。强制退出前未提交的改名会恢复旧列名和视图文件。已提交的改名可在重启后继续查询，间接依赖的视图定义没有被重写。共记录 24 个步骤，并核对视图文件的摘要。[重启后的写入和邻表回归](../tests/drop_multiple_tables_protocol_e2e_test.py)

该版在查找顺序影响原视图来源时返回 `0A000`，在重命名 `JOIN USING` 正使用的列时返回 `42703`。失败后原视图继续可查，已保存的另一视图定义随改名撤销。PostgreSQL 18.6 可以完成两种改名。 [普通视图连接的后续测试](#join-ordinary-views-20261122) · [保留连接键的后续测试](#rename-view-star-and-join-20261126) · [初版性能报告](performance-report-2026-10-30.md#rename-dependent-views-cost-20261122)

九套客户端回归通过，包括替换视图、视图触发器、物化视图刷新、导入和事务隔离。C++ 视图依赖测试的 242 项检查中有一项失败，涉及用别名引用系统表 `pg_class` 时的预期列号。提取同一检查在基线和新版重跑，均复现该失败。后续核对发现，该断言沿用了旧的目录列序。修正后的用例按第六列和第七列分别检查依赖关系。[后续的列号核对](#relation-publication-20261126) · [C++ 视图依赖测试](../tests/view_column_dependency_test.cpp)

新版程序的 SHA-256 为 `40d6105e685a84323f734036201fc2ebcaf5c0e6644b14d3470727b710edffef`。PostgreSQL 对照、新版对照和强制重启记录的 SHA-256 分别为 `d203522cd2e3e2ad107ea91e38333d3389a2c38b79266f59b9ee784a00ea4aa9`、`03eddaf33413ecc17c22a044e5600386c8452adf3b3fe2ce110bd23b7f61abd4` 和 `f9f05608d5a29a96e256ef311fe9a0e0fbbd86a342eb400d00f95424f9d6bdec`。

<a id="rename-quoted-column-references-20261122"></a>
## 2026-11-22 · 改列名后保留检查和计算

同一份 SQL 对照普通与扩展协议各执行 24 条语句，共 48 条与 PostgreSQL 18.6 一致。比对行值、列名、类型、错误码、命令标签和事务状态。流程包含在一条检查中混用 `"d"` 和 `d`，表级检查用表名限定列，保留另一列 `"D"`，把列改为包含点或双引号的名字，以及修改、拒绝和读取记录。基线只有 30 条一致，混用引号的改名报 `XX000`，只用引号的旧检查会在后续写入时报错。[SQL 对照](../tests/compat/cases/quoted_alter_rename_column.sql)

C++ 回归保存了带同名函数、类型、排序规则、字符串和嵌套注释的表达式。只改实际引用该列的位置。已保存的默认值、表级检查和生成列在重读表定义后使用新名字。[表达式回归](../tests/rename_column_expression_dependency_test.cpp)

从基线建立的数据目录启动新版，先在一笔未提交的改名事务中插入记录并强制退出。重启后旧列名和检查恢复。重新改名并提交后再强制退出，生成列用新名字继续计算。另在同一目录改名带域和表检查的列，验证 CSV 导入可跳过违反域约束的值，独立表检查仍会拒绝非法值。恢复共记录 28 个步骤。常规协议回归也在强制重启后执行混用带引号与不带引号引用的检查，并核对相邻索引文件。[协议与重启回归](../tests/drop_multiple_tables_protocol_e2e_test.py) · [耗时](performance-report-2026-10-30.md#rename-quoted-column-references-cost-20261122)

另外通过 11 套 C++ 和客户端回归，覆盖检查与外键、删列、生成列、长默认值、索引文件、临时表目录、导入及事务隔离。

新版程序 SHA-256 为 `ad2e1075b4d86112e08af192a0308e379f7ae2e93a53455ecc7c13c3e199e5cd`。PostgreSQL 对照、新版对照和恢复记录的 SHA-256 分别为 `84e1ccc6baa00993c38c5c051da746489114b71a35abdcbe6ceda95318d5ae12`、`5107ce17af4c1ba91c0e22e5b36c3d5bc1ba246d412683317c0de6a03f71c755` 和 `be60f47b264670ad8664b2c53a2f4d2652390a1738f90d8d42daa3a706662a98`。

该版改列名后，显式引用原列的视图会报 `42703`。普通和扩展协议各复现两次，同一对照中的 `SELECT *` 视图保留原列名和数据。PostgreSQL 18.6 三个视图均可继续查询。对照记录 SHA-256 为 `58aaba9c857968f85f50a98d6d06e28a9e06570cc69d18e2a17b727bdd0b1086` 和 `3114703039bd65f4fc0505b9412c5f3cdeffdf03673f47264614e7a68efcff88`。[后续修复](#rename-dependent-views-20261122)

<a id="copy-domain-input-20261122"></a>
## 2026-11-22 · 导入时检查域约束

普通和扩展协议各新增 14 次导入。用例覆盖继承的整数域、只接受两个元素的数组域、显式空值和省略列。跳过坏行时仍对省略列求取默认值。超过坏行上限后，已经写入的好行会撤销。无效的标记默认值、省略列默认值、域表达式除零和表级检查失败各有单独用例。[协议回归](../tests/copy_protocol_e2e_test.py)

测试用会取号的域检查核对每个新建列的同一个值只检查一次。删除域检查后，独立的表检查仍会拒绝无效值。在表检查的 SQL 中写入与标记相同的注释也会照常执行该检查。[性能报告](performance-report-2026-10-30.md#copy-domain-input-cost-20261122)

PostgreSQL 18.6 和新版均通过。另有 17 条请求核对行值、标签、SQLSTATE 和协议消息顺序，结果一致。基线遇到域的非空错误 `23502` 时停止了首批导入。完整协议、事务隔离和定向检查共 12 套通过。

强制重启后的 11 项常规检查和 14 项带取号副作用的检查通过。提交的好行保留，超限的导入和未提交的记录撤销，重启后每个输入值仍只触发一次带取号的域检查。另有 6 项检查从旧程序创建的数据目录启动新版，确认可以跳过域值错误，旧表自身的检查仍会拦截写入。

旧表中未区分来源的列检查会继续执行。域约束变动后，这类旧表可能仍带有建表时的检查。该版还复现了旧有的列重命名问题。`CHECK` 同时使用 `"d"` 和 `d` 时，重命名返回 `XX000`。只使用 `"d"` 时，重命名成功，后续插入却因检查仍引用旧列而返回 `22023`。[后续修复](#rename-quoted-column-references-20261122)

新版程序 SHA-256 为 `8649488865d76a4b7752c77c236c344c0126fcfe9902174f167045daf66a1d66`。PostgreSQL 对照、新版对照、带取号的重启检查和旧表兼容记录的 SHA-256 分别为 `e6cebf0a8f4e909a44512abec1b4c08ef0f5a05d9675464a21ff0eae0a5ac422`、`33d697ea6ed974ea5800060c4b7ec4a93b52dfed93eecc2e4ae2524860625153`、`c2dea63e829f3b0ab76c4de449ad646c858da87c1cd88d033ee897ad93171bb8` 和 `d7d9145780c1005f4247300e1a2ac5700417a53f2bb8e385572835a93b88276f`。

<a id="copy-ignore-bad-rows-20261122"></a>
## 2026-11-22 · 导入时跳过坏行

普通和扩展协议各加入 16 次实际导入与 8 项选项校验。测试把每字节放进独立的 `CopyData` 消息，核对带换行字段的行号、普通和详细通知，以及静默模式。可转换的记录写入表，命令标签只计写入的行。上限刚好用尽时可以提交，超过上限返回 `22P02` 并撤销此前写入。

重复主键、非空和表的检查约束、缺列、多列、无效 UTF-8 与默认表达式失败都包含错误用例。测试确认跳过的行可以执行列清单之外的默认值，已经处理的标记可以取号，而其后的标记由下一行重新处理。序列耗尽时详细通知先报告转换失败，再返回 `2200H`。[协议回归](../tests/copy_protocol_e2e_test.py)

PostgreSQL 18.6 和新版均通过上述检查。另对照了 14 种类型，共 42 条请求，核对成功行的编号、命令标签和协议消息顺序。范围包括指定精度的小数、字符长度、UUID、JSONB、整数数组、日期、时间间隔、二进制值、点和对象引用。每个用例都只保留原来的两条好记录。基线在首条启用 `ON_ERROR` 的导入命令返回 `0A000`。

外键错误在两端都返回 `23503` 并撤销整批导入。在坏字段出现在外键错误之前的用例中，PostgreSQL 会在外键报错前发出跳过汇总，本项目先报告外键错误。该版在整数域 `CHECK (VALUE > 0)` 失败时仍返回 `23514`，域值的跳过行为在后续版本已对照。另一个对照使用 `RETURNS TRIGGER` 定义触发函数，本项目在创建函数时返回 `42704`，该触发器的行为仍有差距。[后续域约束测试](#copy-domain-input-20261122)

完整协议、事务隔离和定向检查共 11 套通过。强制重启用例共 10 项，确认已提交的好行保留，超过上限的导入和强制退出前尚未提交的导入均未留下记录。重启后可以继续跳过坏行。[性能报告](performance-report-2026-10-30.md#copy-ignore-bad-rows-cost-20261122)

新版程序 SHA-256 为 `1de8d7dbd53f09614fe588d1c2cc09cfd027bc1e24867f1e50bf28c7e73f90b6`。PostgreSQL 对照、新版协议和重启检查的记录 SHA-256 分别为 `2497392d3139aa00a2e82125851ecac28edc88e7e1e45594da642c808909fea1`、`b220a7d62108b5b8b99236b81f0fc8dfc9279c968621a3bcad93aa4f15d932d9` 和 `ce4ee789dde4af6b4405778d877cd1619d95c1b705bfbb0da842b604a5ff5929`。

<a id="copy-default-evaluation-order-20261122"></a>
## 2026-11-22 · 导入失败前已经使用的默认值

每种协议各加入 11 次导入。测试重新排列了列清单，并让两个默认值标记从同一个序列取号，核对它们按指定顺序求值。标记后的整数错误或字符长度错误保留已取的号。错误字段之前没有默认值标记时，后面的标记不取号。文本和 CSV 的缺列用例保留缺列前取得的编号。多列或标记指向无默认值的列会在取号前报错。旧版首个用例报出相同的 `22P02`，随后取号仍返回 30，PostgreSQL 18.6 返回 31。[协议回归](../tests/copy_protocol_e2e_test.py)

新版与 PostgreSQL 18.6 均通过新增检查。完整协议套件、事务隔离和定向测试共 11 套通过。重启用例先提交一行，再在一个事务中导入一行并触发后续字段错误，随后强制终止服务。重启后只找回首行，下一次自动取号为 16，已取过的 12 和 14 都保留在序列进度中。恢复检查共 8 项。[性能报告](performance-report-2026-10-30.md#copy-default-evaluation-order-cost-20261122)

另测整数域 `CHECK (VALUE > 0)` 失败时的取号顺序。两端都会报 `23514` 且不留下记录。该版在检查域约束前已处理右边的标记，随后取号返回 71，PostgreSQL 在检查失败后停止处理字段，随后取号返回 70。[后续域约束测试](#copy-domain-input-20261122) · [跳过坏行](#copy-ignore-bad-rows-20261122)

新版程序 SHA-256 为 `eff07c5c2acc19c830acccf22d9e2efba4be9a7f8c3a33524063dc4b2b40019b`。PostgreSQL、新版与恢复检查的记录 SHA-256 分别为 `d0ffae234b2775787f11d6e249ed3de64150fe9ca93bd043acf83f254ba757ab`、`a50beed109b9188dd07b36ad9a2b562d55d7c5476dd5615560db43ac6f0c6fcb` 和 `d4be3adf91445c828bbed92eab39ce58825a538869d3697d953c2ff704be002d`。

<a id="copy-identity-input-20261122"></a>
## 2026-11-22 · 导入已有编号和自动生成编号

普通和扩展协议各验证九次导入。PostgreSQL 18.6 与新版均通过。对照表同时使用小整数 `GENERATED ALWAYS` 列和大整数 `GENERATED BY DEFAULT` 列，覆盖按指定顺序导入显式编号、用默认值标记取号和省略两列取号。空值、重复主键和小整数溢出分别返回 `23502`、`23505` 和 `22003`。失败的批次没有留下记录，显式事务回滚后序列仍保留已经取过的编号。普通 `INSERT` 向 `GENERATED ALWAYS` 列直接写值仍返回 `428C9`。基线在首条包含身份列的导入命令返回 `0A000`。[协议回归](../tests/copy_protocol_e2e_test.py)

用强制结束进程并重启的 8 项检查，确认已提交的显式编号和自动编号都保留，未提交的记录均被撤销。序列在重启后继续分配编号。完整协议、事务隔离、身份列和三套 COPY 协议回归通过。[性能报告](performance-report-2026-10-30.md#copy-identity-input-cost-20261122)

该版另测一行 `GEN,bad`，第一列的标记要求从 40 开始取号，第二列要求整数。两端都返回 `22P02`。重新导入一行并省略身份列时，PostgreSQL 分配 41，该版分配 40。[后续修复](#copy-default-evaluation-order-20261122)

新版程序 SHA-256 为 `2ef0765da9408434c4dcc84d4fe209941c841c150f23f6bed958747f7834effe`。PostgreSQL 对照、新版测试和恢复检查的记录 SHA-256 分别为 `0ef42ccdcfbd9c91afb3fa9ff59be4c584cb80b24960b881c431b110d9b58bdb`、`5bef5d7e0644b7b7dad290ca33f153be52d5c8cafa2f963e96a889b28a89004e` 和 `22b522c496c62b501c020277c87a74018fee6103c7c41034520fadfa5b58691a`。

<a id="copy-default-marker-20261122"></a>
## 2026-11-22 · 导入时使用列默认值

普通和扩展协议各测试了四次成功导入、一次导入失败后的回滚和六种无效选项。PostgreSQL 18.6 与新版均通过。测试区分未加引号的 CSV 标记、同名的带引号内容和空值，也验证了文本字段的转义、空 CSV 标记和表头匹配。序列为每行单独取值。回滚撤销了写入的行，已经取过的序列编号保留。旧版执行第一条有效导入命令时返回 `0A000`。[COPY 回归](../tests/copy_protocol_e2e_test.py)

另用 14 条请求核对类型相关行为。两版都能使用修改后的域默认值和 `SERIAL` 序列。声明为 `DEFAULT NULL::text` 的普通文本列有一处差异：新版会写入空值，PostgreSQL 将该定义当作没有默认值，遇到导入标记时返回 `22P04`。

完整 PostgreSQL 协议测试、事务隔离及三套 COPY 回归通过。强制结束进程并重启后的 8 项检查通过，确认已提交记录保留、未提交记录撤销，并可再次使用默认值标记导入。[性能报告](performance-report-2026-10-30.md#copy-default-marker-cost-20261122)

新版程序 SHA-256 为 `073cbd7be6f717d0b75b2fcac549bea16e2e457227427d54ac01f46c5dab6a08`。PostgreSQL 对照、新版协议检查和恢复检查的记录 SHA-256 分别为 `d38fbd120d88a13a695286c34ae213616a778a0a9b62e98c79b1e4c87daa547f`、`4ce85c5d9a4af77784912a5566aedb8bd3f5b1168eb2516c4a3d058e65b0ffa0` 和 `687b42671f6bc77f0a6f0448c3003b6507e664b5dabfb1ea239dec4979974fcc`。

<a id="copy-csv-in-20261122"></a>
## 2026-11-22 · CSV 导入

两种协议各验证 13 次 CSV 导入，均在 PostgreSQL 18.6 和新版通过。测试用完整的 `CopyData` 消息逐字节发送，覆盖跨消息的 CRLF、双引号、UTF-8 字符和带换行字段。核对了 `HEADER MATCH` 按选定列的顺序检查列名、空值与空字符串、自定义转义字符，以及组合使用 `FORCE_NULL` 和 `FORCE_NOT_NULL` 的结果。基线在第一条导入命令返回 `0A000`。[COPY 回归](../tests/copy_protocol_e2e_test.py)

错误检查包括缺列、多列、混用行结束符、坏 UTF-8、整数溢出、空表头、列名顺序错误和未闭合引号。先写入一条合法记录再出现错误时，该次导入的记录会撤销。显式事务进入失败状态，回滚后连接和表仍可使用。重启检查共 8 项，确认已提交的多行字段和空字符串保留，未提交的 CSV 行被撤销，重启后可以再次导入。

另将包含空值、空字符串、引号、换行和 UTF-8 字符的 4 行数据导出并重新导入，二次导出与原始字节一致。一条记录超过 16 MiB 时返回 `54000`，同批此前写入的记录也一并撤销。回执 SHA-256 为 `fa9a98baf5023601ef7b4498d144c00322362c6da936b1cee5f7a9ed58b0d0c1`。

完整协议套件、事务隔离及三套 COPY 回归通过。新版程序 SHA-256 为 `d9f454a4f231c96bfb1d96e053ec64c556c772df6d4eb146802acfdaca86e6ab`。PostgreSQL、新版及重启回执的 SHA-256 分别为 `180d72334c2fdff9ccba8a9559280cac79b7f9d65d4fd01964cb40c97c6197df`、`5ffa043b40b726c58644ea6dd68e553a79a7c0d23d6bff7f8d9ad32ae68eb595`、`d3495e0ee0964af634c6c433e567421b1b870bae497238e9b6d06219165500aa`。[性能报告](performance-report-2026-10-30.md#copy-csv-in-cost-20261122)

<a id="copy-csv-out-20261122"></a>
## 2026-11-22 · CSV 导出

新增 32 项 COPY 协议检查，每种协议 16 项。逐字节核对了表的列顺序、查询别名、仅列名的空结果、默认与自定义空值、字段内的引号和换行、单列 `\.`、自定义转义和指定列加引号。对无效选项、格式冲突及不存在或未导出的列核对了 SQLSTATE，并确认报错时没有开始输出。PostgreSQL 18.6 和新版均通过。基线在首条 CSV 导出命令返回 `0A000`。[回归入口](../tests/copy_protocol_e2e_test.py)

完整协议、事务隔离、COPY 和另外两套 COPY 回归通过。重启检查共 11 条请求。提交的数据仍可导出为带列名的 CSV，强制退出前未提交的记录已撤销。新版程序 SHA-256 为 `f25fbe1948e5fa94ed1520b1a11cff301cb806d98f9d7eeb6223e939812df4da`，PostgreSQL、新版及重启回执 SHA-256 分别为 `bc3a86086be81f01d4ab0791e0f66d0e57b0a9b9d936ec51a9407abded10b435`、`cde71f312f0f3b635e01f059538a1f80b21e2f8b8a7ef9514656a48e7161f9c3`、`1fd992f1e10728a1bf9cf360ca7540c941525e8a6fd34ea2252253307939e077`。[性能报告](performance-report-2026-10-30.md#copy-csv-out-cost-20261122)

<a id="begin-catalog-contention-20261122"></a>
## 2026-11-22 · 并发事务等待目录保存

复查上一轮完整协议测试里的角色查询，实际回复为 `58030 could not start statement transaction`。用 6 个已连接的客户端交替运行 `BEGIN`、`ROLLBACK` 和普通查询，可以独立复现事务启动失败。源码确认旧版将同一进程内的目录写入竞争和目录文件错误合并成同一个失败结果。

新版在实际开始事务或为已开始的事务取得数据库访问权时，释放本次取得的数据库锁后重试。原生回归让一个线程持有目录写入权，另一个线程等待。前者仍能取得独占数据库锁并提交，后者在释放后读到新模式。超过等待期限返回锁冲突，目录文件缺失仍然返回文件错误。4 套原生测试通过，回执 SHA-256 为 `68979e759cea9fbf3ae1d8401f1311398f8a6324326b34295a1db19560e6475f`。[原生回归](../tests/native_schema_peer_catalog_test.cpp)

PostgreSQL 18.6 完成相同并发查询与事务形态的 360 次操作，所有查询均返回预期值。新版两轮完整协议测试通过，COPY、事务隔离、语句超时和会话设置协议测试也通过。另有 11 条强制结束服务及重启后的检查，确认已提交的记录保留，未提交的记录已撤销。新版程序 SHA-256 为 `72af48e41e7504b521a2b21c486899c845ed214d66ae1cd837f757222274f920`，PostgreSQL 和重启回执的 SHA-256 分别为 `0ee2699cc692c6e183acf437abeabff9a7bd39825ceb019928bee331c644ee06` 和 `a86621445b301bc75e801b8bb71e5701326892511c0727f75b9ea14d191f4fb5`。[完整协议测试](../tests/postgres_protocol_test.py) · [性能与错误率对照](performance-report-2026-10-30.md#begin-catalog-contention-cost-20261122)

<a id="copy-query-stdout-20261122"></a>
## 2026-11-22 · 导出查询结果

在普通和扩展请求中核对了筛选、计算列、倒序、重复行、`VALUES`、只读 `WITH`、嵌套括号与注释。零行结果仍报告查询列数，默认空值标记和自定义分隔符均按原始字节核对。41 条对照请求中，38 条的结果与协议顺序和 PostgreSQL 18.6 一致。查询形式的 `FROM STDIN` 两方都返回 `42601`，本项目在扩展请求执行时报告，PostgreSQL 在解析时报告。另两条确认本项目仍拒绝把 COPY 混在同一条普通请求的多个语句中，且前面的写入未执行。[协议回归](../tests/copy_protocol_e2e_test.py) · [PostgreSQL COPY 消息](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-COPY)

15 项追加检查覆盖写入型 `WITH`、数据行计算失败和扩展请求参数。写入型 `WITH` 在开始输出前被拒绝，原记录保留。除数来自数据行时，客户端先收到成功输出的一行，再收到 `22012`，显式事务随即进入失败状态。测试中的带类型整数参数可由本项目正常绑定，PostgreSQL 18.6 对这组写法返回 `42P02`。

有列授权的角色可以导出被授权的列，也可以按被授权的列连接两张表。限制角色对照中，6 条允许的 COPY 正常输出，14 条使用未授权的列或表的 COPY 在开始输出前返回 `42501`。检查覆盖选择列、筛选、排序、`ON`、`USING` 和自然连接。另有一条行级规则用例，对受限角色只导出规则允许的记录，表所有者可读取两行，两方结果一致。

布尔值、浮点特殊值、二进制数据的十六进制表示、几何值、本地时区和时间精度均与 PostgreSQL 对照了原始输出。`0::oid::regproc` 沿用本项目输出 `0`，PostgreSQL 输出 `-`。

重启检查完成 11 条请求。同一事务内可导出尚未提交的更新和插入。强制结束服务并重启后，已提交的数据仍能导出，未提交的数据已撤销。候选程序 SHA-256 为 `1c290842758aa951140154da94549b38113d24f16d4951b52c19850426da557b`。协议、权限和重启回执的 SHA-256 分别为 `850579332221f48130f5933444d7fe3329a765f7d458f1e28c6c11e7610c0faf`、`95606384b6242c6fa93bd5a391177db5d5629c92c10469f2d79bb8eb5a94bd5f`、`93eccb46ea82ffde05f91723f1ce7707c470e15d4b18f426990396b8ff735806`。[性能结果](performance-report-2026-10-30.md#copy-query-stdout-cost-20261122)

COPY、目录查询、预编译语句和事务隔离的定向套件通过。此轮内存盘复测中，基线和当轮新版都在第 3649 行的角色查询断言处返回空结果。此前的运行还出现过通知用例等待超时和断开连接后的 `BEGIN` 断言失败。角色查询的实际错误及后续修复见[事务开始测试](#begin-catalog-contention-20261122)。[完整协议套件](../tests/postgres_protocol_test.py#L3649)

<a id="pg-type-oid-source-20261122"></a>
## 2026-11-22 · 按编号查询系统类型

匹配条件来自绑定后的系统表和列。单表查询的直接常量编号等值条件可先缩小目录记录，再由原表达式判断结果。筛选编号时只解析十进制文本，转换错误和其他条件继续由原来负责计算 SQL 表达式的代码处理。回归检查了命中、查不到、空值、复合条件、用其他编号列筛选以及新建类型的实际编号和列来源。[系统目录回归](../tests/system_catalog_metadata_protocol_e2e_test.py)

额外的连接查询用例让一个 SQL 函数在语句内创建新类型。用于连接的 `pg_type` 按原时机取得目录记录，这条连接查询不会提前返回新记录。下一条 SQL 可以读到该类型。最初候选在首次转换行时才读取目录，提前返回了新类型。回归在基线和 PostgreSQL 18.6 都验证了预期结果。

33 个独立用例中的行、结果类型、来源列和协议阶段与基线一致。其中 28 个也与 PostgreSQL 18.6 的对照一致，5 个旧差异涉及部分类型字段、未支持的列、同名 `WITH` 结果描述和参数溢出的报错时机。额外对照包含复合条件、无效或超出范围的类型编号、带前导零的显式转换和 3 种连接写法，23 条回复与基线逐字节一致。

保存点回滚后，按编号查询不到已撤销的类型。结束进程并重启后，已提交的类型仍可按原编号读出，未提交的类型消失。46 条请求的回复与基线逐字节一致。5 套原生测试、7 套定向协议测试和两轮完整协议套件通过。基线完整套件一次通过，另一次在既有角色查询断言处返回空结果。最终程序 SHA-256 为 `a51fe67e4f86b4d955c8afcd33b280baf24ce99c4fcc5f24b1d038e258cca903`，33 项比对和冷启动回执的 SHA-256 分别为 `82efd449a0be0a790fe8c49306250b6f2826e492edda0fac5bd0551e2903eeb5`、`08cf24a1eb93bacedf47d93b16e876b28db6eb37a9959fab4dd55e14e290a3d7`。[完整协议套件](../tests/postgres_protocol_test.py) · [性能报告](performance-report-2026-10-30.md#pg-type-oid-source-cost-20261122)

<a id="copy-relation-selection-20261122"></a>
## 2026-11-22 · COPY 的选表和表结构

简单协议和扩展协议分别检查默认系统表、显式优先的公共同名表、临时表顺序和只读事务。请求系统表中不存在的列时，在发送复制响应前返回 `42703`。按列导出系统表核对真实的 `int4` 和 `text` 记录。有效的系统表导入仍返回 `0A000`。PostgreSQL 18.6 允许有权限的用户导入系统表，无相应权限时返回 `42501`。基线 `9a4a1423` 在系统表优先时错误地导出或写入公共同名表。[COPY 协议回归](../tests/copy_protocol_e2e_test.py) · [PostgreSQL 18 COPY](https://www.postgresql.org/docs/18/sql-copy.html)

两个连接在真实事务中验证了表结构的可见性。一个连接删除列并暂不提交，另一个连接请求复制该列。基线在拿到访问权前就返回缺列 `42703`。修复后与 PostgreSQL 一样，在约 50 毫秒达到 `lock_timeout` 时返回 `55P03`。另一次把超时设为 5 秒，复制请求在改表事务持锁的约 120 毫秒内没有返回数据。改表事务回滚后，同一个请求继续导出原值。该组 13 条请求全部通过，回执 SHA-256 为 `4706368fe8aefbbdf4b1c346656f9a43fba5a511c51cb97056af20124e1f227d`。

67 条请求与 PostgreSQL 18.6 对照，190 项断言中通过 177 项。其余来自两个配置项、查询形式的 `COPY` 和系统表导入。双方系统目录的条目数不同，119 个共有内置类型的编号和名称一致。另有 29 条请求核对了本项目自身的系统导出和 `SELECT`，包括新建类型，以及指定公共、自定义和临时模式的文件复制。67 条请求的新版回执 SHA-256 为 `0e7dd82719b26c94eae445c7658d20f155ac8dee52d41c8ff9afcda0d7379083`。

冷启动测试通过 19 条请求。文件名包含 `from` 的导出可以成功执行。进程被强制结束后，已提交的文件导入和客户端导入保留，另一模式中未提交的导入撤销。完整协议套件、3 套 COPY 协议回归及 3 套目录协议回归通过。最终程序 SHA-256 为 `330856e706c18910a1405d8783450a49a681bfc940892c0f5cc2f2dda54c3fdc`，冷启动回执 SHA-256 为 `522dd42a45aa9a0a104024847929efeb294ee89fb7a85a85acf51a4b65bc7359`。[完整协议套件](../tests/postgres_protocol_test.py) · [性能报告](performance-report-2026-10-30.md#copy-relation-selection-cost-20261122)

此前 `pg_class` 测试预期 `relhasindex` 不可读取。现按真实列描述检查布尔类型，分别验证有索引和无索引的表。已知未实现的 `relallfrozen` 及不存在的列仍分别检查 `0A000` 和 `42703`。调整后的用例在本项目基线和 PostgreSQL 18.6 通过。[pg_class 回归](../tests/pg_class_query_protocol_e2e_test.py)

<a id="pg-type-search-path-20261122"></a>
## 2026-11-22 · 查找同名的 `pg_type`

现有协议回归核对默认系统表、显式优先的用户表、临时表和调整前后的列描述。普通和扩展请求都检查写入系统表的错误码及同名用户表的实际记录。`MERGE RETURNING` 在只查看结果列时不会写入。执行后仅实际目标表中的一行更新。基线 `ccfbc827` 在有同名用户表时会把系统表读成错误的列数，第一版候选修复查询后仍会把部分 `MERGE` 写入用户表。最终版的同一组检查通过。[目录和同名表回归](../tests/pg_catalog_unavailable_sqlstate_protocol_e2e_test.py) · [目录来源回归](../tests/system_catalog_metadata_protocol_e2e_test.py)

473 个请求检查了结果、行、命令标签和事务状态。基线与 PostgreSQL 18.6 有 135 处差异。最终版通过本项目的全部预期检查，其中 8 个系统表写入按本项目能力返回 `0A000`，PostgreSQL 因请求的列不存在返回 `42703`。另有 4 个带写入的 `WITH` 扩展请求在正确的数据前发送了 `NoData`。同一问题已在旧版的普通表对照中复现。单独的参数描述检查还发现，未显式指定的部分参数类型仍以零返回。473 项对照回执的 SHA-256 为 `1b0afa7e1e53cc3626132871e867dd0dcd297fa00220710465963d807ec4ca4c`。

冷启动用例核对 19 条请求。进程被强制结束时，自定义模式下的修改和删除还未提交。重启后这些改动撤销，已经提交的公共同名表记录保留，默认仍读系统表。重新设置搜索顺序后可以继续写入自定义模式的表。另有 16 条双连接请求验证临时表隔离，以及按不同顺序删除公共表和临时表中的行。拒绝删除系统表中的行时，服务器在返回列描述前报错。

6 套原生用例、9 套定向协议回归及完整协议套件通过。另一套 `pg_class` 检查仍预期 `relhasindex` 不可查询，在基线与最终版都读到了布尔列描述并返回零行。最终程序 SHA-256 为 `33177ea3de3abece1bc674ef62aa8c50ae278bb1149b4e48f1bce56e4436c2ed`，独立冷启动回执 SHA-256 为 `adc1bd87ed1dc29c0c8e7a03a8888611e09c0fda7af06b568bf71e97d83548a0`。[完整协议套件](../tests/postgres_protocol_test.py) · [性能报告](performance-report-2026-10-30.md#pg-type-search-path-cost-20261122)

<a id="explain-filter-statistics-20261122"></a>
## 2026-11-22 · 复用查看查询计划时读到的统计

普通过滤节点在文本和 JSON 计划中使用同一段估算代码。长 `IN`、`NOT IN`、重复列和混合列各有明确的行数及代价断言，并核对实际查询结果。已读取的统计和表结构仅在该过滤节点本次估算中复用。发生重新估算时读取当时的统计。[协议回归](../tests/analyzed_planner_statistics_protocol_e2e_test.py) · [性能报告](performance-report-2026-10-30.md#explain-filter-statistics-cost-20261122)

基线与最终版有 253 组原始回复逐字节一致。其中 70 组 JSON 计划含实际过滤节点。12 次旧格式和新格式统计文件检查一致。事务内重新 `ANALYZE` 后读取一个文本值的计划估算从 41 变为 1，回滚恢复 41，提交另一组新统计并重启后读到 19。另有 60 条普通 `SELECT` 与 PostgreSQL 18.6 对照，结果、命令标签、错误码和事务状态一致。两个系统分别分配的物理表编号按各自来源核对。

链接实际执行器的原生对照额外检查了 5 组文本和 JSON 计划，覆盖前缀和非前缀 `LIKE`、同列和跨列条件及空过滤节点。原始输出与基线逐字节一致。最终程序 SHA-256 为 `367137eca70633141a644164318a076d1eeaed686d6f7a36efb5f89463a52534`，独立协议对照回执为 `b83845e170fde702d2f64869cd8c9d1418a490c60e95c5a4381a7018b2e1b767`。

7 套原生用例和 12 套定向协议用例通过。内存盘完整协议套件首轮在角色查询断言处失败，随后最终版复测两次通过。相同条件下基线一次通过、一次在并发连接的 `BEGIN` 断言处失败。两个版本的失败继续保留，回执 SHA-256 为 `07a8faed269c0c7077eed611746c5adc22da49c4cd8d172da482aad33f5c8a55`。[完整协议套件](../tests/postgres_protocol_test.py)

<a id="pg-stats-wire-expectations-20261122"></a>
## 2026-11-22 · 校正 pg_stats 协议断言

两处旧断言仍认为 `pg_stats` 不可查询。现在核对空结果的完整列描述，以及 `ANALYZE` 后普通查询、查看结果类型和扩展执行返回的实际列及行。直方图测试核对 20 个双精度值按升序返回，只有一个取值时返回 SQL 空值。其余不支持的目录和同名用户表断言继续执行。[目录能力测试](../tests/pg_catalog_unavailable_sqlstate_protocol_e2e_test.py) · [直方图测试](../tests/pg_stats_histogram_extent_protocol_e2e_test.py) · [PostgreSQL pg_stats](https://www.postgresql.org/docs/18/view-pg-stats.html)

新增用例也在 PostgreSQL 18.6 上执行通过。通过 `pg_stats` 用例后，当时的基线和候选版都在非限定名的 `INSERT INTO pg_type` 上返回 `XX001`。显式使用 `public.pg_type` 时，独立对照的读写成功。后续修复见[同名表回归](#pg-type-search-path-20261122)。对照回执 SHA-256 为 `7094a6e63a93b53b60eac81b636ab5b610c84e03637c689981ae7e3c2bb04776`。

<a id="catalog-publication-one-scan-20261122"></a>
## 2026-11-22 · 开始事务时只检查一次目录文件

普通事务开始时会检查并按需保存已加载的数据库目录。原版先检查文件版本，再为实际保存重新检查同一批文件。新版用一次完整检查作出保存、换用新目录版本或报告冲突的决定。直接调用目录管理器仍允许更新当前对象，连接从目录服务已经取得的旧版本可继续使用。保存失败或中途更换目录时，已校验的状态不会被新对象覆盖。[目录扫描测试](../tests/catalog_publication_scan_test.cpp) · [性能报告](performance-report-2026-10-30.md#catalog-publication-one-scan-cost-20261122)

158 项带系统调用拦截的检查通过，确认热目录的一次保存只检查 11 个目录文件。基线对同一组文件检查 22 次。独立复现中，基线接受了扫描途中替换目录的操作，向替换目录发布 11 个目录文件并重写对象编号文件。新版拒绝这次保存，保留两边的文件。另一个实例在新目录交给读者前再次写入时，本次保存失败并保留原引用，重试取得最新版本。普通测试还覆盖了其他实例更新目录的同时丢失已知文件的情况。恢复丢失的文件之前，保存会报告冲突。[保留旧目录引用的测试](../tests/native_schema_peer_catalog_test.cpp)

与基线的 55 组协议回复及 4 次磁盘注释检查逐字节相同。正常重启及强制终止后的恢复均保留已提交的表结构、记录和注释，未提交的建表、改列、更新和注释都被撤销，重启后可继续写入。PostgreSQL 18.6 共执行 60 组对照。在竞争建表的场景，本项目仍可能在查目录时返回 `55P03`，PostgreSQL 返回空结果。另外五组差异涉及系统目录结果列的来源标识。

15 套原生用例通过。13 套定向协议用例有 12 套通过，余下一套仍要求拒绝已经可查询的 `pg_stats`。该断言在基线和新版上的错误输出逐字节相同。使用内存盘目录运行完整协议套件，退出码为 0，标准输出与基线相同。[目录错误测试](../tests/pg_catalog_unavailable_sqlstate_protocol_e2e_test.py) · [完整协议套件](../tests/postgres_protocol_test.py)

最终程序 SHA-256 为 `876904a51a33b85116b805982e2f4bae4b968d4ef76b0bb26a933239f4dfc97e`。目录诊断和独立协议审计回执分别为 `fe71b9e0802745c6a98f5ab658dcc620d92ecbfeca2b6d687671a0ad3d20cd45` 和 `5cb1751070a658d1179d215680c7f9e6df8d776fba38988dda655890b646fd95`。

<a id="varchar-width-wire-20261122"></a>
## 2026-11-22 · VARCHAR 长度的协议测试

现行版本和 PostgreSQL 18.6 都接受 `VARCHAR(65536)` 和 `VARCHAR(10485760)`，在普通查询和预编译查询的列说明中分别返回长度标记 65,540 和 10,485,764。零和超过上限的 `VARCHAR(10485761)` 返回 `22023`。原断言使用了早期的 65,535 字节存储宽度。现测试保留该边界的建表和修改列定义检查，并检查了实际声明上限。独立对照还验证了 65,536 个 `é`（131,072 字节）的写入，以及多出的非空格字符返回 `22001`。[协议测试](../tests/postgres_protocol_test.py) · [PostgreSQL 字符类型](https://www.postgresql.org/docs/18/datatype-character.html)

从 `/dev/shm` 的新数据目录运行更新后的完整协议套件，退出码为 0。此前仅替换旧断言的两次重放已越过长度检查，随后均在暂缓的临时表建表用例超时。两次回放的错误堆栈一致，相关记录保留。更新后完整套件的标准输出 SHA-256 为 `4c9bae331fb4dc2f6e120bdc98695eeb13a9195566aad2514a377eb25c1539a8`。[暂缓事项](deferred-scope.md)

<a id="session-setting-path-20261122"></a>
## 2026-11-22 · 改表竞争下读写连接设置

另一个连接执行 `ALTER TABLE` 后保持事务开启。基线 `f5870363` 在这段时间内执行普通和扩展请求的 `pg_catalog.current_setting`、`pg_catalog.set_config` 均收到 `55P03`。实际读表也会等待。PostgreSQL 18.6 允许这四种设置请求完成，仍按锁等待设置处理读表。扩展请求先成功更改设置、后续读表遇到锁超时时，会在同步时恢复原值。[执行与并发回归](../tests/session_setting_functions_protocol_e2e_test.py)

直接执行的条件是单个 `pg_catalog` 设置函数以及基础文本、布尔值、空值或相应绑定参数。解析无效布尔文本时返回 `22P02`，无效设置值在执行时返回 `22023`。显式事务内仅解析或绑定查询后即不能改隔离级别，仅查看已准备的结果类型仍可改。命令行回归核对了持久设置、单独调用的临时设置和事务回滚。[性能报告](performance-report-2026-10-30.md#session-setting-path-cost-20261122)

最终版在改表事务保持开启时完成了上述四种设置请求，实际读表约等了 52 毫秒后仍返回 `55P03`。回归与 PostgreSQL 18.6 比对了 497 组请求以及 69 组锁竞争请求。前者有 13 组普通查询在报错前少发列描述，后者只有一组独立建表产生的表编号不同，其他受比对字段一致。同名用户函数仍按搜索路径选择。合法的命令行输出与基线逐字节相同。

漏写别名（包括 `AS ;`）、用数字或字符串作别名、漏写参数却保留逗号，都会在更改设置前返回 `42601`。普通请求一次发送多条语句时，先拒绝该批，前面的语句也不会返回结果或改值。扩展请求可在失败后重用原语句名。显式事务进入失败状态，回滚后恢复原值。24 组带分号、注释及合法别名的对照与 PostgreSQL 一致。通用解析器仍可能接受别名后的多余单词，显式 `varchar` 转换的参数推断也仍有差异。

20 项执行检查通过。33 组重启前后请求核对了 16 条带校验的预写日志记录。冷启动后保留已提交的数据，撤销未提交的写入，新连接使用默认设置。23 套既有检查有 22 套通过。当时完整协议套件在 `VARCHAR(65536)` 的旧断言处停止，基线和最终版的错误输出逐字节相同。[后续协议测试](#varchar-width-wire-20261122)

最终程序 SHA-256 为 `7a6371bd6d6306748fa03a7e9341c6da173889192adae9b5b4b1c54cb69027a8`。集中审计回执为 `b04451d54963d1075de8f094668be43dc6319adb6f7f7fa734eaf11cba53a1fe`，既有测试回执为 `0cca1a026b1792369d6d44c0ed6ec281972e3f1e4702a73ed81b6020e241975e`。原始请求与回复保存在本地构建目录。

<a id="session-setting-functions-20261122"></a>
## 2026-11-22 · 查询读写连接设置

基线 `531e7860` 对两个函数均返回 `42883`。最终版与 PostgreSQL 18.6 比对了 354 组请求，342 组在比对的字段中一致。其余 12 组是普通查询中的运行时错误，PostgreSQL 在错误前多发一条列描述。错误码和事务状态一致。覆盖文本与布尔参数推断、绑定和描述阶段的无副作用、预编译语句重复执行读到新值、启动默认值、管理员权限和保存点恢复。[协议回归](../tests/session_setting_functions_protocol_e2e_test.py)

第一次构建会在 `current_setting` 碰到字面量 `NULL` 时错误地执行另一个参数里的 `set_config`。第二次构建还会在扩展协议绑定 `NULL` 时出现这类副作用。最终版在参数已知为空时跳过修改，在运行时从数据行读到空值时仍执行另一个参数。两种参数顺序均有回归。20 项额外检查通过，涵盖未选中的 `CASE` 分支、`LIMIT 0`、只解释查询、逐行修改、语句失败以及提交时唯一约束检查失败后的恢复。

另有 19 条 PostgreSQL 对照验证同名用户函数按搜索路径和参数类型解析。显式调用 `pg_catalog` 会命中内置函数。事务一旦执行过读取设置的查询，后续改变隔离级别时会收到 `25001`。旧式直接写 SQL 的触发器使用会话副本。修复前，外层 `SHOW` 仍为 `0`，实际锁等待却在约 107 毫秒时失败。修复后，另一连接持锁约 501 毫秒，释放后外层事务成功取得锁，触发插入的记录正常保留。

独立恢复检查核对了 33 组请求和 16 条带校验的预写日志记录。强制退出后冷启动保留已提交的数据并撤销未完成的写入。新连接使用默认设置，可以再次加锁并写入。20 套既有检查中 19 套通过，完整协议套件在基线和最终版上都停在同一条 `VARCHAR(65536)` 旧断言，错误输出逐字节相同。

协议和恢复审计回执 SHA-256 分别为 `05884926f0498ee20ee1a92d17d6779a3ebb68c43e089ab077ea14acfd5f3014` 和 `3cee6fb066c17ad7b9c8af0d43742620624d019f9a6d8547c58a776c34c60d45`。最终程序 SHA-256 为 `78891ccd8376c0314e5780f4649bd81342703ace2bc8fffddb9e7a9de5e3b564`。[使用手册](MANUAL.md#在-sql-表达式里读取和修改设置) · [性能报告](performance-report-2026-10-30.md#session-setting-functions-cost-20261122)

<a id="transactional-timeouts-20261122"></a>
## 2026-11-22 · 三项超时参数、锁竞争和恢复

旧版 `9cbaa3b4` 中，`BEGIN` 后设置 `lock_timeout=200` 再回滚，下一次本应等待的表锁仍在约 200 毫秒返回 `55P03`。测试让持锁连接继续持锁 650 毫秒，正确的行为是等该连接释放后成功取得锁。相同控制还用语句超时和两连接升级死锁核对恢复后的有效计时值。锁等待超时返回 `55P03`，语句超时返回 `57014`，死锁对照每次有一方收到 `40P01`、另一方取得锁。[协议回归](../tests/timeout_settings_protocol_e2e_test.py)

普通与扩展请求涵盖 `SET`、`SET LOCAL`、`RESET`、`SHOW`、`FROM CURRENT`、重名保存点、失败的隐式批次和 `PREPARE TRANSACTION`。扩展请求第一次执行 `SET LOCAL` 会报告 `25P01` 警告，同一组后续语句在 `Sync` 前可以读到临时设置。已执行过其他语句的组使用当前事务。连接启动值和显式会话值在配置重载后仍生效，回滚到继承默认值的状态时使用新的服务器值。普通角色可以更改锁和语句超时，单独更改与重置死锁检查时间限管理员。

命令行回归先用长语句验证超时，随后在事务里暂时把语句超时设为零，再回滚到保存点并提交。SQL 从登录到事务结束一直在同一线程执行。会话的等待时间设置保存在内存中。[命令行测试](../tests/statement_timeout_cli_e2e_test.py) · [使用示例](MANUAL.md#在事务里临时调整超时) · [性能报告](performance-report-2026-10-30.md#transactional-timeouts-cost-20261122)

与 PostgreSQL 18.6 逐组核对了 590 组相同请求的状态、行、列类型、命令标签和通知。PostgreSQL 异步重载后还多轮询了一次才读到新值。原生工作内存检查通过 136 项，进程间锁转换通过 241 项，线程间锁回归通过。20 套既有协议与命令行检查有 19 套通过。完整协议套件在 `VARCHAR(65536)` 的历史断言处退出，新旧程序的失败输出逐字节相同。此前拦住该套件的搜索路径语法错误和 `pg_type` 列来源断言已按 PostgreSQL 行为更新。[完整协议套件](../tests/postgres_protocol_test.py)

恢复用例独立解码了 35 组请求及回复。强制结束服务后冷启动，已经提交的记录保留，未提交的改动撤销。重连使用默认超时，并可再次取得排他锁和写入。协议比对与恢复审计的回执 SHA-256 分别为 `6b0f31e2a8882a02d77aa5f2f7cf9e109ffa168857f88abd1ebfafb91a09a41d` 和 `0ca08632d6e01d77f360de784c6b9dd174df27b19cb52bc50c93a285693a3a4f`。最终程序 SHA-256 为 `1c5b533d9fb54a0fedfd7adaa57ef724d01c7a03926607155b1336178d6f838a`。

<a id="table-page-lock-upgrade-20261122"></a>
## 2026-11-22 · 表锁和页锁升级、事务边界及恢复

三组 `LOCK TABLE` 并发对照覆盖标准 `ACCESS` 写法、省略排他模式及本项目旧别名的等价模式。升级超时后原锁有效，成功升级后回滚到保存点会恢复原模式。`NOWAIT` 立即报告冲突，同一进程内的两个升级者中恰有一方收到 `40P01`。与 PostgreSQL 18.6 核对了状态、命令标签、事务状态及消息顺序。五组共 246 份本项目原始回复完成了独立解码。

标准写法和默认模式在单条普通请求和单条扩展请求里缺少事务时返回 `25P01`。多语句请求和同一扩展请求周期内已经执行过语句时可使用事务。只准备或绑定过查询的情况也已核对。旧 `SHARE` 和 `EXCLUSIVE` 简写保留原有的事务外行为。双升级测试先在两个连接中明确设置超时，分别检查死锁和超时结果。当时发现的回滚后 `lock_timeout` 残留已在后续修复。[超时恢复报告](#transactional-timeouts-20261122)

原生转换诊断共 241 项，表锁、行锁和页锁各 76 项全部通过。对照旧版的表锁和页锁各有 14 项失败。测试通过真实跨进程竞争检查超时、取消、对端释放、转换期间排他探针和立即拒绝。另验证核实原锁的内核行为、本地双升级、重入次数、保存点还原和已准备事务的锁。[进程间转换](../tests/lock_upgrade_process_test.cpp) · [本地并发](../tests/lock_manager_concurrency_test.cpp) · [重入深度](../tests/lock_upgrade_depth_test.cpp)

最终程序另通过六套相关原生测试及 13 套既有协议检查。表锁恢复测试核对了 72 组请求和回复，包括三次强制退出及三次冷重启。未提交的同分区更新被撤销，已提交的跨分区更新保留。升级失败时原表锁仍会阻挡另一连接，且没有写入数据页日志。独立的数据页用例在实际分区的第 1 页重现冲突，强制退出后重新读取原记录并再次加锁，两个分区文件和预写日志的字节保持一致。表锁及页锁回执 SHA-256 分别为 `6c4414ff31f7d6938432118fce434394ed1aac4f9974f957a38124c1669fd132` 和 `82cbae32dd6d6ad1fdd79881ae445c9b21ef9ea9b65858620d215c2d98fd6020`。最终程序 SHA-256 为 `49f86628f647abe229b3cd007d94a2fd573ed9661ce309fa83049985f6fb2bad`。[性能报告](performance-report-2026-10-30.md#table-page-lock-upgrade-cost-20261122)

<a id="row-lock-upgrade-20261122"></a>
## 2026-11-22 · 行锁升级与保存点

普通表和分区表各用五个场景对照 PostgreSQL 18.6。覆盖锁超时后保留原共享锁、单持有人 `NOWAIT` 升级、竞争时 `NOWAIT` 拒绝、更新后回滚并恢复原值和共享锁，以及两个共享锁持有人同时升级。最后一个场景始终是一方收到 `40P01`，另一方完成一行更新。分别独立重解码本项目的 78、77 组响应。两组各有七项错误帧差异，PostgreSQL 在失败的 `SELECT` 前发送列描述，本项目直接发送错误，SQLSTATE 和锁行为一致。

五套完整原生用例通过，覆盖线程内、跨进程、长资源名、两阶段提交及分区。释放本地读者后，待提交事务的共享锁仍有效。还验证了恢复保存点时存在其他共享持有人，不会卡住锁管理器。当时的进程间转换诊断中，76 项行锁断言全部通过，旧版同组有 14 项失败。表锁和页锁的故障控制当时仍有 36 项失败。12 套既有协议检查通过，涵盖 `NOWAIT`、死锁、锁超时、保存点、语句取消和失败后释放锁。[线程回归](../tests/lock_manager_concurrency_test.cpp) · [跨进程回归](../tests/cross_backend_lock_test.cpp) · [后续表锁和页锁修复](#table-page-lock-upgrade-20261122)

恢复用例核对 61 组请求和回复、三次强制结束及三次冷启动。未提交的同分区更新被撤销，已经提交的跨分区更新得以保留。升级失败的场景中，实际分区文件逐字节不变，日志包含冲突事务的中止记录，重启后可重新锁住原记录。独立检查还核对了成功写入角色的实际分区编号、页映像、日志校验值和提交状态。恢复回执 SHA-256 为 `b82516c2ec2c897a78ad5ff619d37881b2e14e70ecb9349b1083cfd7f6cb7db0`。最终程序 SHA-256 为 `a92516bf118bf7b1d8a14bc9e1e414b9ddfa3367d7bac5a95deb5d50ab554635`。[性能报告](performance-report-2026-10-30.md#row-lock-upgrade-cost-20261122)

<a id="partition-share-20261122"></a>
## 2026-11-22 · 分区共享行锁、分页和重启

13 个两连接场景的等待、SQLSTATE、返回行和事务状态与 PostgreSQL 18.6 一致。共享锁可同时持有，同一行的更新和删除需等待，另一实际分区中的相同槽仍可独立加锁。反向等待可重新检查同分区的新版本，跨分区移动和可重复读返回 `40001`。还核对了普通回滚和保存点回滚释放锁。119 个执行回复中有 116 个的比较字段和帧顺序一致。其余三个出错时 PostgreSQL 先发送列描述，本项目直接发送错误。

追加的分页和只读事务检查有 54 个执行回复一致，带参数的扩展协议检查另有 27 个一致。独立分页检查核对了 `LIMIT 0`、`LIMIT 2`、`OFFSET` 和 `SKIP LOCKED` 后补行。9 个既有协议用例通过，其中一个普通表锁超时测试在原版本会漏掉冲突。原生回归用不同连接实际取得共享锁和排他锁，核对相同页槽、空结果、锁数和跳过后的补行。[原生测试](../tests/partition_test.cpp)

强制结束持锁的数据库进程后，60 个分区文件逐字节不变。冷重启读回全部记录，并再次锁定原先发生冲突的记录。独立日志检查验证了 1,657 条日志校验值，包括测试期间的一个事务中止记录和零条数据页写入日志。恢复回执 SHA-256 为 `b764a1bdf8a9e179b38630bd45c3c6df8467ee40980f0d9b3a3985c18d27055d`。最终程序 SHA-256 为 `12acf6992e20c37a4fe55b23753589e85bc2a677225ee14166b37e6782cc00ee`。

三连接对照复现了当时的锁升级缺口。两个连接持有共享锁，其中一个在保存点后尝试更新并超时。回滚到保存点，另一个持锁者提交。此时 PostgreSQL 中第三个连接仍不能取得排他锁，当时的本项目版本却可以。分区复现回执 SHA-256 为 `574069fdb576cad8d36d4b108fbeee1235d3f05a65622e1821b308370b54c58e`。[后续修复](#row-lock-upgrade-20261122) · [性能报告](performance-report-2026-10-30.md#partition-share-cost-20261122)

<a id="partition-update-20261122"></a>
## 2026-11-22 · 分区表更新、行锁和恢复

读取并锁定真实分区中的旧版本，再计算同一行的全部赋值。同分区更新关联实际的新版本。跨分区移动保存来源分区的旧版本和目标分区的新版本。更新和撤销都按物理分区、页号和槽号区分记录。原生用例覆盖两个分区中的相同页槽、NULL 和空字符串、长文本、新旧返回行、真实移动、保存点以及冷打开。普通表的 8 套相关协议测试也通过，涵盖默认值、更新表达式、带来源的更新与删除、返回列及锁错误后的保存点恢复。[原生测试](../tests/partition_test.cpp)

普通查询消息中，列表、默认、哈希分区和普通表的 300 项对照与 PostgreSQL 18.6 一致，范围分区另有 104 项一致。核对了返回值、列类型、命令标签、SQLSTATE 和事务状态。`UPDATE ONLY` 对三个分区布局均返回零行，并保留原数据。另有 14 项扩展协议对照验证了参数和 NULL 的绑定、返回值及类型、行移动和两层保存点。

两连接更新或删除的 8 个场景中，72 个执行回复与 PostgreSQL 对照一致。持有 `FOR UPDATE` 的连接会阻塞同一行的更新，另一分区的相同槽仍可更新。反向等待检查验证了读取同分区新值、重新检查筛选条件、跨分区和可重复读的 `40001`、`NOWAIT` 的 `55P03` 以及 `SKIP LOCKED` 的跳过行为。反向的三个错误用例仍有协议差异，PostgreSQL 在错误前发送列描述，本项目直接发送错误。当时的 `FOR SHARE` 没有拦住另一笔分区写入。[后续共享行锁验证](#partition-share-20261122)

恢复测试核对了 100 条请求和回复，包括六次强制结束私有进程后重启。提交前的同分区更新和跨分区移动会撤销，确认提交的结果会保留。还核对了对自己刚插入的行更新后回滚到保存点，以及多行更新途中找不到分区时撤销较早的写入。独立检查核对了 918 条原始预写日志和新增 40 条记录的校验值、链接、分区编号和事务结束记录，回执 SHA-256 为 `1251589dfe71e104db66031c4bdda3c5527a79e5770e8fda7377160b08519225`。最终测试程序 SHA-256 为 `e4b1734ec4dcf75c6097d668ec6dcc9b329c1f56e364354b02227d1eb2ec1f6a`。[性能对照](performance-report-2026-10-30.md#partition-update-cost-20261122)

<a id="partition-delete-20261122"></a>
## 2026-11-22 · 分区表删除、回滚和恢复

删除时保存父表物理身份、实际叶分区和页槽。提交写入实际叶页面，回滚按原位置恢复完整的旧记录，包括空值标记和事务信息。原生测试确认两个叶分区各有同页号和同槽号的一行，单条语句能删除两行，也能只删除其中一行。测试还覆盖空字符串、NULL、先插入再删除、保存点回滚、完整回滚、长值和冷打开。[原生测试](../tests/partition_test.cpp)

PostgreSQL 18.6 的 313 项可比结果一致。列表、默认和哈希分区及普通表占 237 项，范围分区占 49 项，`ONLY` 和 `RETURNING` 占 27 项。核对了返回值、列描述和类型、命令标签、SQLSTATE 和事务状态。第一版对简单整数等式出现空值标记初始化错误，且 `ONLY` 错误访问了子分区。最终版重新执行相同用例，`ONLY` 返回 `DELETE 0` 并保留所有子分区行。

两连接的 21 项检查覆盖删除前后可见性、可重复读、等待同一行的并发删除及来自不同叶的相同页槽。31 项中断与重启检查包括四次强制终止私有数据库进程。未提交的删除恢复旧行，已确认的提交保留删除结果，保存点撤销后再提交保留应有的前缀修改。同一叶页上交错发生的提交和未提交删除在重启后得到正确结果。独立 WAL 检查核对了校验值、实际叶编号、页号和提交记录，回执 SHA-256 为 `2006797882bf046f6d74707797f3881a01eae1e5f2986ae8a18bdf290800e950`。

外部表空间的 60 个叶文件通过实际提交、回滚和冷读。原生对照删除了 6,201 字节的长值和 NULL，再回滚读取完整旧值，提交删除空字符串所在行后验证了其他记录及长值文件。另通过 8 套相关原生测试和 5 套既有协议测试。最终程序 SHA-256 为 `6239f58c30a51669f86fff14b833b55acdf91f5f354c7381ab4a892469d77f9f`。[性能和写入量](performance-report-2026-10-30.md#partition-delete-cost-20261122)

<a id="partition-scan-reuse-20261122"></a>
## 2026-11-22 · 普通分区查询复用表结构

查询扫描分区时可以使用已经加锁读到的表结构和数据目录。查询仍按实际文件身份打开分区，并按原有规则判断行是否可见。查询区间已落在整数类型允许的范围内时，直接使用已有区间。没有默认分区时省去了为其判断保留的边界副本。

同一套定向检查中，8 套原生测试和 6 套已有协议测试通过。82 份分页对照、262 份分区对照和 48 项冷启动与行级规则检查通过。31 项 PostgreSQL 18.6 对照、3 项混合条件、26 项事务与冷启动以及 14 项旧整数边界检查通过。带尾部空格的旧目录和 `BIGINT` 零值的回归结果与基线一致。原有的 `Execute(1)` 最后一行协议差异仍可复现。[原生测试](../tests/partition_test.cpp)

两版的外部表空间对照均检查 60 个实际叶文件、整数和非分区列条件、空值、空字符串及 6,201 字节长文本。测试更换一个叶文件后，查询读取新文件里的值。恢复文件并冷启动，再次读回原值。外部表空间独立核验的 SHA-256 为 `05e4b6e91bfedd379b4c2d5d05394ee8891dd1c1db7526daa229843e2ac039a3`。最终程序 SHA-256 为 `249bad16d0db0a079f92963c5e02dd65932c42e75353b8e4f4e28c6e900713f2`。[性能对照](performance-report-2026-10-30.md#partition-scan-reuse-cost-20261122)

<a id="integer-range-pruning-20261122"></a>
## 2026-11-22 · 按整数范围跳过无关分区

直接比较一个有符号整数分区键时，数据库根据上下界选出可能有结果的分区，再对读取的记录逐条检查原条件。测试覆盖半开边界、空值、范围间隙、默认分区、反向比较、`AND` 和 `OR`，以及整数极值。已知落盘位置可能与现有边界不同的旧数据使用保守的读取范围。

PostgreSQL 18.6 的 31 项对照通过，涉及普通查询和带参数的查询。另有 3 项检测取模、两列比较和混合 `OR` 条件。14 项用同一份旧数据对照直接查询的整数边界，26 项两连接检查覆盖提交前后的可见性、可重复读、事务内写入、回滚和冷启动。PostgreSQL 对照、混合条件和事务检查共 60 份请求及答复经独立核对，回执 SHA-256 为 `d4eb1e15765c074057429f0db73eec8d08f8f31827796f3884b77d55711ab610`。14 项整数边界的新旧原始协议核验回执为 `9000d04db6fef81dca5033dfc525103f22a97fe1159a142f93bc05dc6193f1f0`。

原生测试在无关分区放入一份无效文件，确认查询其他范围仍返回正确记录，真正选中该分区时返回 `58030`，还原后可以读取该分区。第一版未识别缺少类型编号的实际整数列，仍打开了无关文件。后续测试又发现带尾部空格的旧分区上界，以及旧接口写入后保存在默认分区的 `BIGINT` 零值。最终版读取这两份旧数据的结果与基线一致。原生回归还核对了旧接口接受长数字写法后实际保存的值。零值测试最初使用了会建成文本列的测试助手，已改为明确构造 `BIGINT` 列并复测通过。[原生测试](../tests/partition_test.cpp)

另通过 8 套定向原生测试、6 套已有协议测试、82 份分页对照和 262 份分区对照。冷启动和强制行级规则的 48 项检查覆盖可见行、隐藏行和长文本。带批次大小的 `Execute(1)` 在最后一行仍有既有的 PostgreSQL 报文差异。最终程序 SHA-256 为 `74b1132c49c955bb392953e3d43db580c04463b366e2b613dfc0b2c8e57e3b60`。[性能和读取范围](performance-report-2026-10-30.md#integer-range-pruning-cost-20261122)

<a id="partition-offset-output-20261122"></a>
## 2026-11-22 · 跳过分页行后再读取长值

符合条件的分区查询保存自己的原始行和空值标记。排序需要落盘时，临时文件保存同样的信息。`OFFSET` 跳过这些行时只推进有序结果，当前页仍用原有的类型和空值规则生成输出。

与 PostgreSQL 18.6 的 14 项对照一致，覆盖较大 `OFFSET`、超出数据范围、空值、多个排序键和序号、`LIMIT 0`、长文本及一个预期的除零错误。排序查询中有易变函数时，继续对被跳过的行求值。重复排序键的 64 条同键结果保持本项目基线的逐行顺序，与 PostgreSQL 比较行集合。两连接的 25 项检查验证了事务可见性、回滚和冷启动。

原生回归暂时移走测试表的长值文件。按整数排序并跳过该行时，查询仍能返回其后的空值行。跳过全部记录时返回空结果。选中缺失值本身会收到 `58030`，直接按该长值排序也会报错。还原文件后，查询再次返回完整长文本和正确的空值标记。[原生回归](../tests/partition_test.cpp)

`work_mem=64kB` 的大 `OFFSET` 对照在候选中实际创建并清理一个排序临时文件。34 组独立协议帧检查和文件追踪回执 SHA-256 为 `f88823992bf257063036c5a07355ce84d226d0ecf39b764ad2776f06178049a6`。最终程序 SHA-256 为 `f17136abfc91dfea0b73637edda3f0fb8d9d94ad70cbcd30cc00d2d7113ee152`。[性能和读取范围](performance-report-2026-10-30.md#partition-offset-output-cost-20261122)

另外通过 8 套定向原生测试和 6 套已有协议测试，并重放了 82 份分页和 262 份分区对照答复。强制行级规则下的冷热查询通过。扩展协议 `Execute(1)` 在最后一行的既有行为差异仍存在。

<a id="partition-order-input-20261122"></a>
## 2026-11-22 · 分区查询按页送入排序器

分区 `ORDER BY ... LIMIT` 查询在直接投影普通列、直接按列排序，并且能够在内存中选择候选时，可以先读取排序键，再为保留的候选解析其他字段。排序仍会检查所有分区。候选行的空值、输出类型、排序规则与顺序由原有排序和投影处理，之后按 `OFFSET` 和 `LIMIT` 输出所需区间。

四组 PostgreSQL 18.6 对照涵盖 19、6、10 和 7 条语句，均得到相同记录、列信息、命令标签和 SQLSTATE。用例包括整数空值和并列、多列排序、别名和列序号、`OFFSET`、排序表达式求值、长文本和 64 KiB 的排序内存限制。测试保留两端一致的除零和无效别名错误。另有 25 组两连接事务检查，验证快照、提交、回滚和重启后的结果。共 109 组原始请求和响应已独立核对，回执 SHA-256 为 `b30f5b9b611be67e7190d37546940b5640e171c4b949ec88d0c71e73fd2f0d25`。

排序内存设为 64 KiB 时，跟踪单条长值排序实际创建并清理了两个临时文件，返回值与 PostgreSQL 一致。暂时移走长值文件的原生测试中，按整数排序且长值所在行被淘汰时返回另一条正确记录。需要该行作为结果时返回 `58030`，按长值排序也报告错误。还原文件后再次核对完整长文本。[原生回归](../tests/partition_test.cpp)

通过 8 套定向原生测试和 6 套已有协议测试，另重放了 82 份分页对照答复、262 份保留的分区对照答复及带强制行级规则的冷热查询。另测 `owned_compound_physical_spill_test` 时，基线和最终版均有 12 项失败，报同样的数组声明和系统目录不匹配。扩展协议 `Execute(1)` 最后一行仍有此前已知的行为差异。精确受测程序 SHA-256 为 `7eb7c5efc1a4065a10916a52daeb7c975621b7911899de5a9e6539018fcab86c`。[性能和读取范围](performance-report-2026-10-30.md#partition-order-input-cost-20261122)

<a id="partition-limit-prefix-20261122"></a>
## 2026-11-22 · 分区表取够结果后停止读取

单张分区表的普通列查询可以在收集到 `OFFSET + LIMIT` 条符合条件、在当前事务中可见的记录后停止。`LIMIT 0` 可以直接返回空结果及列信息。筛选、空值和结果输出使用原有处理。排序、去重、继承、需要应用行访问策略以及显式锁行的查询走各自的现有路径。

用真实客户端请求跟踪查询，确认使用的是按需打开实际分区的执行计划。原生回归给第二个分区放入一份无效文件。`LIMIT 0 OFFSET 1` 返回空结果，`LIMIT 1` 返回第一条记录及其空值标记，`LIMIT 1 OFFSET 1` 读到第二个分区时返回 `58030`。还原文件后，最后一条语句返回第二条记录，保留数字零。[原生回归](../tests/partition_test.cpp)

与 PostgreSQL 18.6 比较的 41 条普通 SQL 在两次独立启动中均通过，涵盖范围、列表和哈希分区及过滤、空值、重复值和分页。另重放了上一批次的 262 份对照、6 套原生测试及 6 套已有协议测试。强制行访问策略的冷热查询检查了可见行、隐藏行及长文本。两连接的 25 组测试核对了 `READ COMMITTED`、`REPEATABLE READ`、事务自身写入、回滚及冷启动后的结果。

19 项边界对照和 6 项 `LIMIT 0` 绑定对照的查询结果和 SQLSTATE 与 PostgreSQL 一致。遇到负数 `LIMIT` 或 `OFFSET` 时，PostgreSQL 在报错前发送列描述，本项目直接报错。扩展协议的 4 组固定请求保留另一个既有差异。单行查询的 `Execute(1)` 发完该行后，PostgreSQL 暂停等待下次请求，本项目当次完成。

最终 CMake 程序 SHA-256 为 `611a1a7493da3d5cfb70df369c2f58ab25ca7e012a4431c8258c807bf5338ecf`。41 条 SQL 对照回执 SHA-256 为 `5ffcb7f85b64541ff05fb348eee8bed58f9fe3a740f915c1b2a4b331ca27b215`，事务及边界报文的独立核验回执为 `b7ab07d1aec73b3832254f44cfb26d5836a466b3b45b4173e791488a34bc500e`。[性能和读取范围](performance-report-2026-10-30.md#partition-limit-prefix-cost-20261122)

<a id="partition-scan-schema-20261122"></a>
## 2026-11-22 · 分区扫描复用表定义

分区扫描在持有关系锁时使用同一份表定义确定访问策略、磁盘位置、行布局和空值标记。打开每个分区时仍检查当前文件。固定宽度的行直接进入缓冲区，扫描向上层移交已读的行；长文本仍在原来的位置展开。重开同一个扫描对象会重新读入所有记录。[分区原生回归](../tests/partition_test.cpp)

独立原生回归为外部表空间创建了 30 个范围分区，每个下有两个哈希子分区。通过实际扫描核对所有 60 个叶中的空值、空字符串和长文本。进程重启后再次核对完整记录。将已经缓存的叶文件换成不同的 inode，扫描读到替换后的文件，放回原文件后也读到原来的内容。

20 条冷热查询和 11 条强制行级权限查询通过，涵盖空值、空字符串、6,201 字节长文本、类似内部引用的普通文本以及权限限定下的长文本筛选。对这 31 组原始协议请求和响应重新解码并核对行、列、SQLSTATE、命令标签、事务状态和进程退出。独立审计回执 SHA-256 为 `58869ce867c6eb8f5ce5728a86dc9e03c45eb19799c16284c3283e203d1c4aad`。

上一轮的 74 条普通分区查询各在两次新启动中重放，先前的 114 条事务及空值对照也通过，与 PostgreSQL 18.6 共核对 262 份候选回复。另有 6 套 C++ 和 6 套已有协议回归通过。最终受测程序 SHA-256 为 `83d433aff4f7129847c9358d5f9486aa2a21fecf94c20a8ffc203a84ebd812c4`。[计时与文件访问统计](performance-report-2026-10-30.md#partition-scan-schema-cost-20261122)

<a id="plain-partition-or-20261122"></a>
## 2026-11-22 · 分区表普通列查询

数据库逐行判断全部 `OR` 条件，保留命中行自己的空值标记。重叠条件只返回同一条记录一次。不同记录即使位于相同的页槽或投影成完全相同的值，也各自返回。隐藏的排序列使用同一条记录的空值标记。

以 `9ca0cfc7` 为基线。范围、列表、哈希分区均有两份实际分区文件，测试保证不同文件中存在相同页槽。与 PostgreSQL 18.6 对照的 45 项中，基线有 19 项差异。两次独立冷启动得到相同结果。普通表的 13 项对照均通过。原始协议独立解码检查查询行、列描述、命令标签和事务状态。初次准备数据缺少范围分区表，该轮单独保留。最终基线复现使用完整夹具。

最终程序在两次独立启动中运行 74 条对照 SQL，148 次查询均与 PostgreSQL 18.6 一致。覆盖跨分区同位置记录、重叠条件、相同结果值、隐藏排序列、`NULLS FIRST/LAST` 和分页。无排序查询按保留重复记录的行集合核对。基线的 14 条备用路径对照有 5 条错误，最终版均通过。

另有 24 条分区键对照全部通过，包括 `k = 05 OR k = 15`。首轮代码已通过 45 条主对照，但这组额外测试发现哈希分区仍漏掉两个整数键匹配项。当前父表的列表和哈希分区会根据原值写法存放记录。最终版在这两种分区上逐行核对条件，范围分区在字面值等式能确定分区时继续剪掉无关分区。

20 项冷热查询核对了真正的空值、空字符串、文本 `NULL`、换行、重复结果和 6,201 字节长文本。强制行级权限的另 11 步用例也通过，包括用长文本条件查询时保留应可见的记录、隐藏其他记录，以及冷重启读回。独立审计重新解码这两组和分区键对照共 79 份请求与响应。回执 SHA-256 为 `f990eb3a7b4c344ed255e923f608909dae9e4838070ea502deb84f7d7ed60db2`。

6 套 C++ 回归、6 套已有协议用例和上一轮的 114 项 PostgreSQL 对照通过。最终受测程序 SHA-256 为 `d64513f50dd6c0ab7d63201f624aec99006769b5460972067ad9825bda7b9d95`。分区行锁、并行扫描和其他跨分区执行路径仍需各自验证。[原生分区回归](../tests/partition_test.cpp) · [性能报告](performance-report-2026-10-30.md#plain-partition-or-cost-20261122)

<a id="transactional-partition-insert-20261122"></a>
## 2026-11-22 · 分区表插入、回滚与重启

对照在 PostgreSQL 18.6 中用 SQL 创建子表，在本项目中通过原生接口创建父表管理的实际分区文件。SQL 对照检查返回行与空值、列描述、命令标签、错误代码和下一条命令可否继续执行。两套数据库的内部关系编号各自核对。哈希测试对照父表看到的完整结果，物理分区编号由各自的哈希规则决定。

前一版 `329e33db` 的主对照有 78 步，其中 36 步有差异。6 步空值和无匹配分区的边界检查也均有差异。首轮实现主对照全部一致，边界检查仍有两处差异。另用旧版原生接口和实际分区文件证实了旧有读路径的问题：整数列的空值标记正确，SQL 查询显示成 `0`，按 `IS NULL` 筛选时漏行。首轮实现还复现了撤销所有分区写入后删表成功、提交却报 `58030` 的问题。

最终程序与 PostgreSQL 18.6 的 114 项对照全部一致。包括 78 项插入和事务用例、6 项分区键为空或没有匹配分区的用例、18 项同位置行的空值投影和排序用例，以及 12 项表达式投影结合 `WHERE`、重复 `OR` 或 `LIMIT` 的用例。各组响应独立解码，受测数据库均正常退出。另有五步行级权限验证，策略只允许第一行，普通投影读到 SQL 空值，表达式投影得到指定的替代值。

五套持久性检查核对了 54 组真实协议请求与应答。整数和 6,201 字节长文本都在两个实际分区使用了相同的页槽。干净重启和收到提交确认后立即强制退出的重启均保留应提交的数据，提交前强制退出的重启撤销未提交写入。保存点检查确认同页较早的插入可以提交，保存点之后的行会被撤销。全部撤销后执行删表和提交，冷重启仍找不到该表。独立的持久性回执 SHA-256 为 `f6191b1702527823db9ea9bbbd5f1324b898366f1fb36d1c41a2b794f7b26cf5`。实际断电和时间点恢复仍待验证。

14 套 C++ 回归和五套已有的协议用例通过。综合协议套件和旧版在同一处失败，校验非法 `search_path` 时返回 `42601`，测试要求 `22023`。最终受测程序 SHA-256 为 `65a17ac952b9e52974e6058617535ef85672b95ab0f973366477ed66f497c329`。

该轮还记录了普通列投影的漏行。在同页同槽的两个真实叶分区上，`SELECT id,v FROM null_list WHERE id=1 OR id=2 ORDER BY id` 应返回 `(1,NULL)` 和 `(2,200)`。该轮新旧两版都只返回 `(1,0)`，原始应答逐字节一致。此后的检测和修复见本报告上方。[分区表普通列查询](#plain-partition-or-20261122)

原生回归用两个持久分区验证同页槽、跨两个分区的长文本读回、保存点和整笔事务回滚，并检查已撤销写入后可以删表和提交。带主键的分区表仍拒绝事务插入，尚缺独立子表的 SQL 定义、分区行索引、`UPDATE`、`DELETE` 和两阶段提交。[原生回归](../tests/partition_test.cpp) · [性能报告](performance-report-2026-10-30.md#transactional-partition-insert-cost-20261122)

<a id="truncate-partition-undo-20261122"></a>
## 2026-11-22 · 分区表清空、回滚与日志重放

旧版完成清空后，已经读过的分区仍持有被删除文件的描述符。一张带默认分区和哈希子分区的表保留了 6 个旧描述符，另一张哈希分区表保留了 2 个。下一次扫描会打开新的文件。新版在重建文件前根据当前分区布局和实际存储路径释放缓存，日志重放也会核对缓存是否仍指向当前文件。[原生存储回归](../tests/truncate_storage_test.cpp)

独立清空默认位置的受支持持久分区父表时，恢复记录包含其分区、索引、长字段以及需要的共享统计。分区文件仍由父表标识，已提交清空的日志位置约束所有叶分区的重放。外部表空间、`UNLOGGED`、显式事务和重置自增编号继续由全库备份处理。[性能报告](performance-report-2026-10-30.md#truncate-partition-undo-cost-20261122)

26 步故障回归通过。范围分区与哈希子分区、两分区哈希表、列表与默认分区在清空后均立即释放旧描述符。提交前后强制退出分别恢复原数据、保留空表，写入完成标记报错则恢复原文件并记录一次中止。恢复六个叶分区时，在其中三个已还原后再次强制退出，重启继续还原其余分区。长字段、共享统计、邻表和新插入的数据均逐项核对。故障回执 SHA-256 为 `6f884064338bb85ce4dd84dd22fc1642c933d5a5296a867a809609457e65c546`。

15 项 C++ 回归通过。外部表空间的测试检查了清空后立即释放的旧文件。另一项回归完成分区清空和原生重插，再移除一个范围分区文件，验证连续两次重启都只读到清空后的新数据和长字段。[原生恢复回归](../tests/truncate_recovery_test.cpp)

使用真实归档日志分别恢复到提交前后，三个范围分区各自读到原来的记录或空结果。再次冷重启后逐分区核对了完整值。使用原生接口准备分区和事务，回执 SHA-256 为 `40f589820c2967fb32e04bef8dce7b16d5454e698e5cb6455334f7c50129399c`。实际断电仍待验证。

11 套协议测试通过。与 PostgreSQL 18.6 对照的 92 步全部一致，覆盖既有清空表和恢复流程。最终受测程序 SHA-256 为 `b55fab54a3a7e7672b44112a367e89cccf98ae6387d35ed9bb2581f13acdd998`。

分区 SQL 对照用原生接口准备和重插本项目的数据，用 SQL 验证范围分区父表的查询和清空。与 PostgreSQL 比较的行集和命令标签一致。该轮基线在清空前后的 SQL 分区插入都返回 `22023`，随后补上的事务插入另有测试。创建独立叶分区的 SQL 仍有缺口。[分区插入测试](#transactional-partition-insert-20261122)

<a id="truncate-multi-table-undo-20261122"></a>
## 2026-11-22 · 一次清空多张普通表

独立执行的 `TRUNCATE ... CONTINUE IDENTITY` 为全部符合条件的目标表保存一份恢复记录，各表仍分别记录物理编号和日志位置。数据库确定完整的继承和外键目标后才保存旧文件。全部表清空后统一更新一次共享统计，整组共用一个提交结果。单表仍使用原格式，混入外部表空间、分区、临时、不写日志或旧存储布局的表时使用全库备份。显式事务、保存点和 `RESTART IDENTITY` 继续使用原流程。[性能报告](performance-report-2026-10-30.md#truncate-multi-table-undo-cost-20261122)

故障回归的 23 个步骤通过。第一张表清空后强制退出，第二张表保持原有文件和清空记录，重启后第一张表也恢复。第二张表写清空记录报错时，整组在本进程回滚，日志只有一次中止。恢复第一张表后再次强制退出，下一次启动可以继续恢复第二张表。提交落盘后退出则保留两张空表，两表均可重插。每个过程都核对了长字段、索引、共享统计、近似表名的邻表及事务日志。

第二张表的一个备份文件损坏时，启动在覆盖任一张表之前报错。还原正确备份后可以继续恢复。上一版留下的真实单表未决记录，也能由新版在原数据目录恢复。故障回执 SHA-256 为 `4ae03b3e53ea733b6e17e996887217c1d429440613396931107f06393afed3b0`。

15 项 C++ 回归和 11 套协议测试通过。与 PostgreSQL 18.6 对照的 92 步全部一致，两套数据库的 184 份响应均独立解码。其中一项 C++ 回归要求拒绝只清空第一张表就尝试提交，并核对两张表原有行均可读取。[原生回归](../tests/truncate_recovery_test.cpp)

另有 32 条 SQL 的独立检查。三张普通表用 `CASCADE` 一起清空，三条清空日志由同一笔提交生效。`TRUNCATE ONLY` 保留受测子表的数据，普通清空则清空父子两表，两个物理编号共用一条提交记录。普通表、外部表空间表和 `UNLOGGED` 表混合清空时，文件事件记录了全库备份的发布。最终受测程序 SHA-256 为 `7c2081a283a1fbfe72c16ce70f79e53c682fd8b0c338e96b4ba02776ed059cc1`。故障验证范围为进程中断与注入的 I/O 错误，实际断电仍待验证。

<a id="truncate-table-undo-20261122"></a>
## 2026-11-22 · 单表清空和日志同步

单独清空默认位置的一张普通持久表时，数据库在修改前保存目标表数据、索引、长字段、上一次清空状态和恢复所需的共享统计。提交前退出时恢复这些文件，提交后退出时保留空表。显式事务、保存点、多表清空、重置自增编号、分区、外部表空间及旧长文本目录继续使用全库备份。[性能报告](performance-report-2026-10-30.md#truncate-table-undo-cost-20261122)

故障回归验证了提交前中断、恢复中再次中断、提交后中断，以及写统计文件报错后的本进程回滚。对提交同步报错，分别保留已写完的提交记录和在私有副本中删除该条记录，重启后分别得到空表和原表。两种结果都核对索引、长字段、邻表、统计文件及实际提交状态。另验证未发布回滚记录时遗留的临时副本会被清理，以及带旧长文本目录的表仍可用全库备份清空。故障回归的 22 个步骤全部通过，回执 SHA-256 为 `816204a4f7a8c98de513ee12cc27658cc8e3b5edf3ec93fc3c3f4a26c4406889`。

旧版的第一条待写记录正好从已同步区间末尾开始时，可能跳过实际同步。新版从该边界同步完整记录。故障注入时，旧版直接返回成功，新版在同步报错时返回失败，重试后可从重新打开的日志读出记录。已经写完的记录可以复用同步结果。包含新边界用例的日志故障套件通过了 247 项检查。清空表的原生回归另外核对了回滚后上一次清空记录的原始字节及索引查询。[日志回归](../tests/wal_append_failure_test.cpp) · [清空表恢复回归](../tests/truncate_recovery_test.cpp)

最终程序 SHA-256 为 `ee2c80970a9c9297074a694eecf5e713dfdc2816c09921c829e5ddc7123373a1`。15 项 C++ 回归和 11 套协议测试通过，与 PostgreSQL 18.6 的 92 步对照全部一致，独立解码了两套数据库的 184 份响应。另核对真实 SQL 生成的五条清空记录、两条提交记录和冷重启结果。故障覆盖进程中断和注入的 I/O 错误。真实断电仍待验证。

<a id="transactional-truncate-wal-20261121"></a>
## 2026-11-21 · 按提交结果恢复清空表

独立执行 SQL `TRUNCATE` 时，持久表的清空记录包含表的物理编号和当前事务号。已有事务、老格式表和原生维护继续使用原有清空日志格式。恢复先从日志确定事务结果，在恢复时间点内已提交的清空才能确定需要重做的位置。如果被跳过的记录仍对应一份已经清空的完成文件，恢复会拒绝继续，以免误把丢失的回滚数据当作有效结果。[性能报告](performance-report-2026-10-30.md#transactional-truncate-wal-cost-20261121)

原生日志回归验证无终态、已中止、已提交、提交时间晚于恢复目标四类记录。前两类和晚于恢复目标的记录保留原行及索引，已提交记录可以补做缺失的清空。后续中止的清空不会掩盖先前已提交的边界，重插大字段后再次重启仍可读。日志缺少物理编号，或回滚未还原清空完成文件时，测试确认启动拒绝处理并保留原数据文件。[原生回归](../tests/truncate_recovery_test.cpp)

在同一真实 SQL 路径上，于清空完成文件落盘、尚无提交记录时强制结束进程，也在提交日志落盘、回滚备份尚未清理时强制结束进程。逐条解码日志并核对校验值。两次测试的清空记录均带有同一语句的事务号，只有第二次存在后续提交记录。前者重启后恢复原行、长文本和索引。后者保持空表，重插后再次重启仍可读取。故障回执 SHA-256 为 `d82859e1276007ed86fbeb8df713537e67c992d60b321d55f703a8c52677a6fa`。

真实协议测试还核对了单表和双表清空的事务号与后续提交记录一致，显式事务和保存点路径保留旧标记。与 PostgreSQL 18.6 的 92 步清空表和恢复对照全部一致。受测 CMake 程序 SHA-256 为 `2452d4b6ba6fb5c6a93c38e9abd64b564691caa435165c316b47fb72210ff3f5`。

11 套协议测试和 12 项 C++ 回归通过，覆盖事务备份、保存点、物化视图、外部表空间、`UNLOGGED`、时间点恢复和旧清空日志读入。故障验证使用进程中断，物理断电仍待验证。全库回滚备份继续参与这一轮验证。

<a id="backup-manifest-sync-20261121"></a>
## 2026-11-21 · 核对备份文件和写入顺序

备份生成时，读取文件计算校验值和同步文件共用同一个文件描述符。把逐文件同步移到清单生成期间后，故障注入复现了启动误识别：进程在写入完成标记前退出，临时目录已经有表清单，重启尝试在其中重放日志并失败。最终版在复制前持久化未完成标记。子目录先同步，再写入清单和完成标记，最后公开备份。恢复仍核对原有清单中的完整文件集合、文件大小和 SHA-256。[性能报告](performance-report-2026-10-30.md#backup-manifest-sync-cost-20261121)

受测程序 SHA-256 为 `39d0531caed12ebe85d7741279ef48ea0953ee8b3f82e775ae39550b3e91e1dc`。故障试验在文件同步、子目录同步分别注入 `EIO`，两次都保留原备份。正在同步备份文件时强制结束进程，重启跳过残留的临时目录，恢复命令拒绝该目录，原备份仍可恢复。还检查了旧版生成的清单、空文件、空目录及含空格和非 ASCII 字符的路径。恢复校验未对原备份文件调用 `fsync`。故障回执 SHA-256 为 `6efe480900681780cd7ce09e66c4517b1b972fc78ab16aefc9845fdb42425658`。

11 套协议测试和 11 项 C++ 回归通过。替换备份的回归会在复制表清单期间检查临时目录仍未成为数据库，并在文件清单和完成标记都已写出时注入发布后的父目录同步失败，确认旧备份可以换回。另有 151 步新旧协议对照，覆盖外部表空间、`UNLOGGED`、级联、多层保存点、整笔回滚和未提交时强制重启。与 PostgreSQL 18.6 的 92 步清空表和恢复对照全部一致。故障验证范围是注入的同步错误和进程中断。[备份替换回归](../tests/physical_backup_replacement_test.cpp)

<a id="truncate-single-index-rebuild-20261121"></a>
## 2026-11-21 · 清空有多种索引的表

用主键、长值索引和 12 个显式索引验证清空表。显式索引包含普通、唯一、部分、表达式和复合 B-tree，以及 Hash、Bloom、全文、GIN、GiST、SP-GiST 与 BRIN。测试核对事务回滚后旧数据仍可读取，提交后表和索引为空，索引定义的字节保持一致。冷重启后复用旧键，仍会拒绝违反唯一约束的新写入，同时确认各索引文件已接收新记录。第二次重启后也能读取重插的数据。[协议回归](../tests/drop_multiple_tables_protocol_e2e_test.py)

与 PostgreSQL 18.6 的 92 步对照全部一致，独立核对了 184 份原始协议回复。50 步覆盖普通表、外部表空间表和不写日志的表（`UNLOGGED`），包括多表清空后的回滚、正常重启和未提交时强制结束进程。另 42 步在提交清空后立即强制结束进程，验证表仍为空、可以重插，重启后能够查询并删除原来的索引。

定向的 11 套协议测试和 13 项 C++ 回归均通过，覆盖物化视图和物理恢复。另在存储接口中分别于交换记录发布前、记录同步后、主索引与附属文件交换之间、BRIN 文件发布后以及清空完成记录发布前强制结束进程。五个用例都能重启到空表，保留各类索引和 BRIN 每 3 页一组的设置，并在重插长值及再次重启后查询新数据。故障测试使用 `SIGKILL`，验证范围是进程中断。

受测 CMake 程序 SHA-256 为 `3feb4a029d8fa042b1ea67a5bfccbc58ac077f760c8137a80b27a11f7b458772`。五处故障的回执 SHA-256 为 `a29c3006b142560fe5dd7feb2d807866d43da808da857c6b0d8716c31c197172`。[性能报告](performance-report-2026-10-30.md#truncate-single-index-rebuild-cost-20261121)

<a id="truncate-column-ownership-20261121"></a>
## 2026-11-21 · 清空表和改列名时保留邻表数据

旧版 `c87d6425` 清空一张表时会误删名称相近的表的索引。改列名如果碰到另一张表的长文本索引，也会覆盖文件，导致后续查询失败。普通改名还可能漏移索引的附属文件，Bloom 索引及表达式索引也出现过改名后无法重建或插入的情况。

在默认表空间及两个表共用的外部表空间，用 PostgreSQL 18.6 对照了 113 步，其中 107 步的查询结果、列类型、命令状态和协议顺序一致。两次改列名会覆盖已有索引时，本项目返回 `XX000`，两个索引逐字节保留。PostgreSQL 允许改名，双方随后各两步访问新列名的结果因此不同。新版另外检查了两处原列名仍能使用。228 份协议回复的独立审计 SHA-256 为 `69eec2df255b938d6516f56ad20565578bfbd57a0b20c1a36cc9e7240847e185`。

九套定向协议测试和七项 C++ 回归通过。清空短表名或长表名都验证了邻表的主键、二级索引、长文本查询和文件内容，强制重启后再次读取。改列名覆盖 B-tree 主文件和附属文件、Bloom、表达式索引、部分索引及复合索引。用例按对应类型核对了重启读取、更新、插入或重建索引。[协议回归](../tests/drop_multiple_tables_protocol_e2e_test.py)

受测 CMake 程序 SHA-256 为 `d20acaaf0acd4776ba2e1c41f0dca9a4f160f26e98a9316622b488b3781c02e3`。这轮验证覆盖上述操作，完整测试和改名途中每个文件写入点的断电验证仍待完成。[性能报告](performance-report-2026-10-30.md#truncate-column-ownership-cost-20261121) · [存储布局差距](issue-sto-02-relation-storage-namespace.md)

<a id="index-file-ownership-20261121"></a>
## 2026-11-21 · 建索引时保留其他表的文件

旧版允许不同表的索引写到同一个文件。B-tree、Hash、BRIN 和 SP-GiST 都复现了同路径。B-tree 用例中，第二次建索引改写了原文件，删除第二个索引后，第一张表的按键查找返回 `XX001`。带点号的列名还可以让普通索引路径与邻表的长文本索引重合。旧版返回成功，同时改写了该长文本索引。

最终程序用 78 项和 54 项协议步骤与 PostgreSQL 18.6 对照。7 次真正同路径的建索引在 PostgreSQL 成功，本项目返回 `XX000`，原索引的大小和 SHA-256 均保持一致。其余 125 项对照一致，包括错误状态、行值、列类型、命令标签和协议消息顺序。`EXPLAIN` 对照检查实际行数。第一阶段只挡住冲突写入，后续 BRIN 和 SP-GiST 邻表更新仍会在提交时失败。最终版按已登记的索引定义识别所有者，两张表可以分别更新。264 份协议回复的独立审计 SHA-256 为 `fe347014839d1b1c22b49eb422ba38ad909fde1bcbb716d95fdee599067f9371`。

十套定向协议测试和七项定向 C++ 测试通过。旧库已有两份索引定义指向同一路径时，删表、删索引和重建索引会拒绝修改，保留双方的文件和目录记录。另核对错误归属的 GiST 文件会回退到读取真实表行，以及含点号的表名和列名使用独立的 Hash 和 Bloom 缓存。[删表和索引冲突协议测试](../tests/drop_multiple_tables_protocol_e2e_test.py) · [GiST 回退](../tests/gist_owner_collision_test.cpp) · [Hash 和 Bloom 缓存](../tests/bloom_index_test.cpp)

该轮 CMake 程序 SHA-256 为 `7dd560f463c955fd4f313c39d3b6e58530c95a040513688bc1212e72076f0eec`。直接建索引、删索引及 `REINDEX TABLE` 共用归属检查。该版仍能复现清空表或改列名破坏邻表长文本索引，复现回执 SHA-256 为 `5f01583c72ba1649cd0bd50163bac1b7158efbce83f6f94ee03b406e95c13244`。后续已修复这两条操作路径。[清空表和改列名测试](#truncate-column-ownership-20261121) · [性能对照](performance-report-2026-10-30.md#index-file-ownership-cost-20261121)

<a id="rename-table-file-ownership-20261121"></a>
## 2026-11-21 · 表改名和旧名重用

旧版 `38e1034f` 将短名称的表改名后，错误移动了邻表的索引文件。邻表读取长文本，或按主键和二级索引读取时失败。原表名再建表也失败。默认表空间的 45 项对照有 8 项差异，同一外部表空间的 19 项对照也有 8 项差异。

新版与 PostgreSQL 18.6 的两组对照全部一致。独立核对了 128 份原始协议回复，检查行值、空值、列类型、错误码和消息顺序。`EXPLAIN` 对照检查状态和实际行数。默认及外部表空间回执 SHA-256 分别为 `df9a6a6327048f032f828ef162c91ceb444b789012e7435c9c8f3b233babb93e` 和 `8182ad7d839a43ea753ed3a5c6be1c3fe30ab1ebad930ea6a99f3cd803b1520d`。

重启回归覆盖两个改名方向。未提交的改名在强制重启后撤销，已提交的改名及随后新建并删除的原名保持各自结果。测试核对主键、二级索引、完整长文本及表和索引文件的字节。另一项回归先验证 `UNIQUE` 即将写入的索引名与邻表索引实际相同时，建表会失败且邻表文件不变。随后用较短的原名建表，在提交前强制结束进程。重启会用建表撤销记录清理新表。邻表文件逐字节一致，原名能重用，提交后再次重启也仍可读取。[改名重启回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [建表撤销回归](../tests/ordinary_create_transaction_crash_protocol_e2e_test.py)

最终 CMake 程序 SHA-256 为 `3bda07d4c8a471b50e05423b7621b714b1449605823c909ece0e608662b63976`。七套定向协议回归和四项定向 C++ 回归通过。原生回归覆盖分区、表定义文件保护、重命名列的外键处理和表空间目标保护。全量测试、改名过程中逐个文件操作的断电注入及直接建索引的真实同名路径仍需验证或处理。[同结果计时](performance-report-2026-10-30.md#rename-table-file-ownership-cost-20261121)

<a id="drop-table-file-ownership-20261121"></a>
## 2026-11-21 · 删表时保留邻表的文件

在旧版中建表 `cut` 和 `cut_long`，向后一张表写入 6,000 字节文本并建立二级索引。`DROP TABLE cut` 返回成功，却删除了 `cut_long` 的主键、长值和二级索引文件。随后读取长值返回 `XX000`，通过主键或二级索引查找返回 `XX001`。新版先核对同目录下可能的所有者，再选择要删除的文件。[存储布局差距](issue-sto-02-relation-storage-namespace.md)

已登记的协议测试逐字节比较邻表的三个索引文件，同时核实短表确实删除了一个也以长表名开头的自有索引。它通过两种索引读取，还强制结束进程并重新启动，核对被删表仍不存在、邻表的 6,000 字节文本仍完整。反向用例删除长名称的表，验证以长名称开头但属于短表的索引仍可读取。旧版在这个用例中也会误删短表索引。另一个用例用正常 SQL 创建两个指向同一物理路径的索引，分别尝试对两张表执行 `DROP TABLE` 的 `RESTRICT` 和 `CASCADE`。四次操作均返回 `XX000`，两张表、共享文件及对应目录记录逐字节保持。最终脚本的复跑回执 SHA-256 为 `93c3268ef19a462907de1ca746f4097655199a2f8128e93a6824bda56f2fef79`。[协议测试](../tests/drop_multiple_tables_protocol_e2e_test.py)

与 PostgreSQL 18.6 的 46 项直接对照中，26 项使用默认表空间，20 项使用同一个外部表空间。旧版两组各出现 5 项差异，新版全部一致。核对包括两个删除方向、主键和二级索引读取、完整长值、后续 `UPDATE`，以及协议消息的顺序、列类型、空值和状态。独立核对 92 份原始回复的回执 SHA-256 为 `8083e750cf2588f1c5ed34b2a74c6cec0ca80c85bcf14993fa189536ed9f2792`。

新版普通 CMake 程序 SHA-256 为 `1b0fc1d2d14d5823a828cddb44ca34416ef8e475a26c032bcd79a002fa59833f`。七套定向协议回归通过，回执 SHA-256 为 `49d76bda73284a31d61a6d783133ada50f516d49b134595e30688bd27af73d38`。单独强制重启也验证了已提交删除及显式回滚两个场景，回执 SHA-256 分别为 `a711140bf8a6126223387f2851d34575acb03845be80a3405a5edca713a5c599` 和 `bbea4e0bc633b25bfb08b35e6f8d87fc3ca74c28ed705cd5738426d3cd14d344`。

五项定向 C++ 回归中四项通过。`tablespace_semantics_test` 在并发创建同名表空间时有断言失败。增加状态输出的测试副本在旧版和新版均观察到一个线程成功、另一个返回锁冲突，而原断言要求另一个线程返回表空间已存在。两版共用这条加锁路径，原失败运行未打印实际状态。对照回执 SHA-256 为 `10cd9af3ecfb68f2874998bd4e25df7148da596e65bb72daef55ecf99f368a69`。全量回归尚未运行。

这轮直接验证的是已有表的删除。文件名冲突仍可能在创建索引时产生，表重命名以及备份和恢复中的其他文件筛选仍需分别处理。仅凭文件名记录定义的部分专用索引，如果两张表都存在可匹配的列名，删表会拒绝操作。

<a id="declared-binary-comparison-20261121"></a>
## 2026-11-21 · 普通文本列直接比较

用 `b06344c8` 和默认排序规则为 `en_US.utf8` 的 PostgreSQL 18.6 核对 73 项普通查询和协议步骤，另核对 10 项长文本操作。新版重新执行全部 83 项，逐帧核对 166 份 PostgreSQL 和新版响应。结果、空值、错误码、列类型、命令标签和消息顺序一致。两条 `EXPLAIN ANALYZE` 核对状态和实际行数。

验证覆盖六种比较运算及两侧互换、相邻字符串 `'01'` 与 `'1'`、UTF-8、空字符串、`NULL`、尾部空格以及不同目录规则对象使用同一种排序方式的冲突。普通 `TEXT` 和 `VARCHAR` 保留尾部空格。定长 `CHAR` 的对照仍忽略填充空格。独立夹具中有 6,000 和 6,001 字节的外置文本，两侧完全相同和最后一个字符不同的比较均通过。

第二版把直接比较接入带 `LIMIT` 等条件的普通表筛选。扫描打开后会核对表的实际定义，使用当前行的空值信息。额外 46 项检查覆盖长文本、列别名、不同物理列顺序的新表、`LIMIT 0` 及不同规则冲突。37 项和 PostgreSQL 一致，另 9 项均由同一个已有问题引起。重命名表后按原名重建返回 `XX000`，后续访问原名返回 `42P01`。该问题在精确基线、第一版和第二版中均复现。

最终 CMake 程序 SHA-256 为 `d0dd864d90da6f52ab7aad03697b042f18691378bee7725785286025669fa6d0`。四组全部 129 项的 258 份原始响应核查 SHA-256 为 `deb898650d9379a517f341e39989bcf8849b51b75f0b7a172d493fa1a8519548`。第一版的 83 项核查 SHA-256 为 `e48519cfb5f6b6eab9ed9a3b2226990eb39ad2d1724a028350533defa01af1eb`。[协议回归](../tests/join_collation_role_protocol_e2e_test.py)

恢复测试在索引创建前、创建后和强制终止重启后三次比较两列，保留正向、反向和不等值的正确结果。已提交的写入保留，未提交的索引键更新被撤销，重启后单列查询仍使用索引。最终版恢复测试共通过 16 项检查，回执 SHA-256 为 `6d3ab086b6d3323cda31621166ea88c934eeeea5446b039d319ce99f7e7a98bb`。

最终版 37 套相关协议测试和 15 项原生回归通过。36 套协议、单独的 SQL 与 C++ 接口边界检查及原生回归的回执 SHA-256 分别为 `562b80aff40342e2d4b15665a04c667ec09dca30312aa227c5414ce8c8adda43`、`a7c5ffc77e0b439568864a3dbc5fcf4b59113d7ea839bf89d1a10ad270cdf554` 和 `1399b640eff8a5b0c5bea758e2769a85612bc216adf567a07fce35ee8dbde1d6`。

<a id="implicit-collation-filter-20261121"></a>
## 2026-11-21 · 筛选时处理两列的排序规则冲突

用 `395e12ae` 的程序和 PostgreSQL 18.6 在 `en_US.utf8` 下对照 181 项 SQL 和协议步骤。60 项普通比较有 29 处差异，49 项自定义规则有 19 处差异，45 项表达式有 22 处差异，27 项默认规则与 `CASE` 分支有 10 处差异。旧版有时返回显式规则冲突的错误码 `42P21`，有时在两个不同规则使用相同语言设置时错误地返回了行。

PostgreSQL 在实际比较两个非空值时返回 `42P22`。空表、`LIMIT 0` 以及能跳过冲突比较的条件仍可正常返回。查询还可能先发送列信息和已匹配的行，遇到下一行的冲突后再报错。第一版修复在 181 项中仍有 22 处差异，独立核查保留了全部请求和响应，SHA-256 为 `d550e1ce31520521ac89a97eeca8acd90b8dc82160c264417530c347114eacc1`。其中显式声明为 `default` 的列被误拒绝，部分 `CASE` 漏报错误或丢失错误前的列信息，`NULL AND` 也曾执行应该跳过的比较。

第二版重放了四组 181 项。逐帧核对 362 份响应，SQLSTATE、行内容和空值、列类型、命令标签、消息顺序及已返回的行均与 PostgreSQL 一致。对 `EXPLAIN` 核对了状态、消息和实际行数。另复跑了先前显式排序规则的 117 项检查，核对了 351 份 PostgreSQL、旧版与新版的原始响应。其中一处旧版错误已修复，其他检查保持通过。两份独立核查的 SHA-256 为 `9fe760b6a2c3d6bbe919df820f28b350fbdb8cd24e5df9589206aa32a9915754` 和 `3395322e92786aef34d37787f2febf67d8aee421e2b96aa7c359c0586a37e8c1`。

36 套相关协议测试和 15 项原生回归通过。进程被强制终止后重新启动，两个分别创建的自定义规则仍能正确报冲突，显式覆盖仍返回正确的行。该检查还验证了提交的索引键更新得以保留、未提交更新被撤销、重启后实际用索引点查。恢复测试通过 9 项检查，SHA-256 为 `71dea67d409da4be9db7ba4f5e22f90032093730e055df19306706a267512efd`。另一组 1,024 行对照中，两条独立的文字筛选条件各自使用列声明的规则，返回同样的记录并继续使用索引，SHA-256 为 `9c1b17698ba9648c5f1dd007971229fc2c2da45aa0428968a4f46413e597358b`。

测试使用第二版程序 SHA-256 `eccb666612e44cf459581d0d9689be993bd57bd1528b891c3323e594faf7966c`。协议和原生测试回执分别为 `bd3432c3b04942f33b16e57d5667ce168c7777afa7d78835bbe5ab58b5643f46` 和 `cc62c01cedb78d304e08b754781ccac1d3f9648dda81283a86ef911382368c5f`。覆盖范围是普通单表筛选。多常量 `IN` 转为数组后的规则推导、跨表比较和更多使用规则的函数仍需独立验证。[协议回归](../tests/join_collation_role_protocol_e2e_test.py)

<a id="explicit-collation-filter-20261121"></a>
## 2026-11-21 · 筛选时使用查询指定的文本排序规则

用 `99e02bbc` 和默认规则同为 `en_US.utf8` 的 PostgreSQL 18.6 对照。56 项普通筛选中有 29 项差异。右侧 `t < u COLLATE "C"` 在旧版返回全部 7 行，参考返回 4 行。左侧和双侧写法也有报错或漏筛。旧版对空表的未知规则、非文本参数和两种显式规则冲突会给出其他错误或直接成功。另有 28 项自定义规则检查，旧版有 12 项差异。表定义已声明 `COLLATE`、部分有 `LIMIT` 的查询和实际协议绑定已有正确结果。[协议回归](../tests/join_collation_role_protocol_e2e_test.py)

第一版修复通过全部 56 项和 28 项。额外 33 项复合条件及 28 项空表、`LIMIT 0` 和显式覆盖测试，保留了一处既有的纯隐式规则冲突。PostgreSQL 返回 `42P22`，项目返回 `42P21`，错误响应前的列描述也不同。第一版的 145 对报文独立核对 SHA-256 为 `f5c3f0a88564aa4f699c7b9c5e9f16f5b3570c348c366f50fafae1d8fdd166f5`。

第二版在执行中复用同一份自定义规则目录。原生测试先读取规则，然后删除并以不同配置重建同名规则。旧解析器读到同一规则的旧定义，新解析器读到新定义。第二版仍通过上述 145 项核对中的显式规则检查。扩大范围后，`CASE` 的四条同规则检查及锁定读取和几个比较函数仍有差异。第二版的报文回执 SHA-256 为 `ef98bfcabc9f13588474c5125c704a1f1c11ced74330d9a32d45fe27a1ec9bd6`，新增两组独立核对为 `100c8e6874faa2720f2d11b057d6639626053034221d306fe2ae59f538ee92ea`。

第三版修复了同一规则的 `CASE` 返回值、`GREATEST`、`LEAST`、`NULLIF` 和 `FOR UPDATE` 的 11 项扩展差异。另有一条 `CASE WHEN TRUE` 仍漏掉未选分支对排序规则的影响，会多返回一行。最终版在简化 `CASE` 和 `COALESCE` 后保留整个表达式的规则，常量和动态 `WHEN` 两条查询都与 PostgreSQL 返回相同的空结果。无效未加引号的 `COLLATE C` 在锁定读取中也正确报错。

最终版的六组共 193 项及额外的 4 项原样复跑。195 项与 PostgreSQL 一致。两组各记录了同一项既有差异，即两列只靠声明得到不同规则时的错误码和错误前列描述。程序 SHA-256 为 `752115798b924926dbab9548d0f79b78eeec452f7b39e80149182f2495df8a0c`。独立核对的三份回执 SHA-256 为 `e7788f41a2cbec5157ab982ba9dea4b28fb7298521290b1b0ed29b6da5b8dc9e`、`01ff4cbfea39193d66599cbd5a3b3dd5d4f8c0189a1df0acb14b262e4d8c95f8` 和 `117d841c47a82bd9da113eddab730f851a140a53fc598f53e358c7399c91c013`。

1,024 行的独立恢复验证在声明为 `C` 的真实索引表上执行。已提交的索引键修改在 `SIGKILL` 后保留，未提交的修改已撤销。重启后普通文本点查使用索引，显式 `COLLATE` 筛选仍返回正确结果。另一份数据使用持久化 schema 自定义规则，重启前后共 9 项检查均通过。两组恢复回执 SHA-256 为 `d2ce6a53c7a5460a1bcf62e565b4e8bbddcc3d424bbda6ef9176a3e75aaacf6b` 和 `e573d0b882456e14459935c0cdbec10e17ad95253677e4fc0684fdee201b57f0`。

36 套相关协议测试和 15 项原生测试均通过，覆盖筛选、声明级排序规则、同一执行内规则目录的一致性、排序、事务及恢复。优化后的文本比较还保留 `VARCHAR` 尾部空格、`NULL` 及原生接口传入的 `NOCASE`。原生大小写规则测试在第五版失败，最终版通过。协议和原生回执 SHA-256 为 `892be340c96d8cb6e3086bc50480f0f24a4b63718d938a3ab4bb9ddde0c492f1` 和 `118a69feb3cfdb6057ab60ba5f7260fbc7ade846d4bf40fe7282ee27972dc42c`。

<a id="same-row-select-20261121"></a>
## 2026-11-21 · 普通查询准确比较同一行的两列

在 `9161e714` 与 PostgreSQL 18.6 上运行 51 条相同的 SQL。旧版在 18 项检查中出现差异，涉及相邻 `BIGINT`、文本 `'01'` 和 `'1'`、组合条件及实际行数。给 `id` 建索引后，`id = peer` 被当成按固定值 `peer` 查找，四条匹配记录全部漏掉。注册协议回归也在旧版复现了大整数等值查询多返回一行的问题。[协议回归](../tests/quoted_column_predicate_protocol_e2e_test.py)

第一次修复在这 51 项全部与 PostgreSQL 一致。实际执行计划显示，`id = peer` 扫描 8 行并筛出 4 行，字面量查询 `id = 1` 使用索引返回 1 行。独立解码核对行值、空值、列名、类型编号、错误码、命令标签和事务状态。基线和第一次修复的独立核对回执 SHA-256 分别为 `fd03ea16aadb704f84fa117ebce446036882a5dbf7ffe613d038be47b78070ce` 和 `0516df80b7165977494c3ff8ead640c5cfb6127e63483a1d2be43a508c83f762`。第一次修复会逐行解析比较，在整数等值查询中明显变慢，因此继续改为在执行前确定列位置。[性能报告](performance-report-2026-10-30.md#same-row-select-cost-20261121)

最终版重放 51 项均一致。`id = peer` 仍扫描 8 行并返回 4 行，`id = 1` 仍使用索引。`id = 1 AND id = peer` 先按 1 查索引，再检查取到的行，实际返回 1 行。另在 PostgreSQL 创建 `en_US.utf8` 数据库，对照 53 项跨整数宽度、空值、默认文本和显式 `C` 列比较，51 项一致。剩余差异是 `SHOW lc_collate` 的错误码，以及项目在 `WHERE t COLLATE "C" < u` 中返回 `42703`。原测试 PostgreSQL 库使用 `C`，它和 `en_US.utf8` 下的文本顺序不同。C++ 接口用普通文本 `peer` 查询时，即使有同名列也能按该文本查值。[C++ 接口测试](../tests/compact_rhs_type_binding_test.cpp)

独立恢复检查覆盖有二级索引的普通表。正常重启保留了已提交的写入。未提交的更新、删除和插入遭遇真实 `SIGKILL` 后，连续两次启动都能读回应保留的完整 6 行，包括 `BIGINT` 最小值、相邻大整数、数字样文本和 `NULL`。最终程序 SHA-256 为 `733fcce40a0ab1877d860a0e5faa2a2fbccdf0da504aba91cfd20952df34d7fc`。51 项报文和计划、补充报文和混合计划、恢复的独立回执 SHA-256 分别为 `57edbdc58252f65f8acd94a860ae7e3c0efa046cb44197a2ff01b7b3da3f6548`、`836877018d48a9d253b84732967954be93578f9520865859b60ad6b06591885f` 和 `cf4dfa3017233c6d8bc95def02c4fd95e1953eec66c4f383faee497cf8efb49a`。

18 项原生回归全部通过，44 套相关协议回归有 43 套通过。余下一套有 121 项检查，只有 `EXPLAIN ANALYZE` 检查 `'1' = i` 的索引断言失败。旧版和最终版在该条件都走全表扫描，均返回正确的一行。该执行计划差异留待修复。原生和协议回执 SHA-256 为 `0e87d4c926ffe602750a91a6ab7e7b1b78267674509268a2d51e6565740d64b6` 和 `254c4ca031a93d681cb9f843c7d64dd973d3b79bb6f23161803d7c4af579a35b`。[反写比较回归](../tests/integer_reverse_comparison_protocol_e2e_test.py)

<a id="narrow-select-20261121"></a>
## 2026-11-21 · 普通查询在筛选中保留数字和列名的区别

在旧版 `b85cc036` 和 PostgreSQL 18.6 各运行 45 条冻结 SQL。旧版有 9 项差异，覆盖数字被误当成列名、带引号列无法找到、比较运算及 `AND`、`OR` 和排序。注册回归的无索引表上，`id=7` 应只返回一行。旧版返回了四条按另一列比较得到的记录。空表和有数据的表里，缺失的列都返回 `42703`。有 `LIMIT` 的查询等对照在旧版已经正确。[注册回归](../tests/quoted_column_predicate_protocol_e2e_test.py)

第一次修复通过了 45 条 SQL，但独立的大表检查发现 `EXPLAIN` 对真实列比较报 `0A000`，旧版可以显示计划。根因是计划入口也需要知道比较左侧的实际列。新版保留这项信息，比较本身仍按两个列值执行。两轮中间结果均已保存。[耗时对照](performance-report-2026-10-30.md#narrow-select-cost-20261121)

最终版与 PostgreSQL 18.6 的 45 条对照逐条一致。独立解码核对了实际行、空值、列名、类型编号、错误码、命令标签和事务状态。另一份协议检查分别计算 `id=7` 和 `id="7"` 的实际行数。两版都返回正确值，`EXPLAIN ANALYZE` 各报告一行。

两张各 1,030 行的表分别在首次打开和冷重启后检查，16 项查询和 12 项计划检查均通过。受测 B-tree 可执行 `id=7` 的索引扫描。`id="7"` 的普通和带分析计划都包含逐行筛选，正确区分了相差 1 的两个相邻大整数。该比较也保留了空值语义。普通和带分析的计划验证还加入了注册回归。

最终程序 SHA-256 为 `d068f393dc587096ce69c90fd13f34c2ab94d564681fa7f1b03f8e9f643eac92`。45 条独立报文核对、PostgreSQL 执行计划对照和冷重启回执分别为 `d16d6645568782bc6adec63932a6a46979c2467c5e2b0556a9a6fbe519358cd9`、`773825d55707e88a041abaf2b99fa7755af03683eb43ddba7f49d665b74c9568` 和 `3c32ae1af1fd71da0d60dfec42f15d86ae2c6e3981ff31b347d82ce7c3baf39d`。

另有 36 套相关协议回归和 13 项原生测试通过，包括常量和复合表达式、NULL、位串、索引检查、DELETE、事务隔离和崩溃恢复。协议回执及原生回执的 SHA-256 分别为 `fd86827c8e695616302318abd3c1277e706256f79cb4b7839a6061fc147b33c0` 和 `fe8c169240c3a0302cdb807077823d218a987d9d65b8e3f95b60a16290d78291`。

<a id="narrow-delete-20261121"></a>
## 2026-11-21 · 删除按整数常量筛选和并发重查

在 `470b83a6` 的普通表中同时定义整数列 `id` 和名为 `"7"` 的列。数据含 `id=7` 但 `"7"=99` 的行。PostgreSQL 18.6 在 `WHERE id=7` 或 `WHERE 7=id` 下删除一行，旧版返回 `DELETE 0`，两种隔离级别和 `RETURNING` 均复现。新版与 PostgreSQL 的 45 项冻结对照一致，包含真实列比较、带别名的比较、绑定参数及回滚。扩展协议绑定参数在本次旧版对照中已经正确。原注册测试增加了两个重复匹配行和 SQL 空值，旧版在两种隔离级别各漏删两行，新版能删到两行并读回剩余数据。[注册回归](../tests/delete_bound_returning_protocol_e2e_test.py)

用两个连接先让事务 A 把 `"7"` 的值从 7 改成 99，另一事务 B 执行 `DELETE ... WHERE id=7`。B 在 A 提交前一直等待。提交后，旧版误留 `(7,99)`，新版重新检查到 `id` 仍为 7 并返回 `DELETE 1`。如果 A 改的是实际筛选列 `id`，两版都等待后返回 `DELETE 0`。

另一组 65 个测试标签检查重复值、BIGINT 极值、部分索引、保存点、触发器副作用和外键。两版项目各执行 64 条。PostgreSQL 多执行一条定义触发函数的命令。共享检查里仍有一处已知差异，涉及 `ON DELETE RESTRICT` 的错误码。两边都阻止该删除并保留父子行。多行 `RETURNING` 按无序行集合核对。两个候选测试的 109 组请求及回复均独立解码。

基线与新版均通过真实 `SIGKILL` 和两次冷启动。三条已提交删除的记录保持删除状态，三次触发器写入仍可读取。之后未提交的删除、触发器写入、更新和插入都被撤销。新版程序 SHA-256 为 `b34a858c18191696e88b139432d9a840ee3d431cded022cc7996ee7c5b79cd00`。独立报文核对、并发数字列用例、恢复回执分别为 `4babeb150cc84079da666c4dffa09f96740e1b7f36ec99f0f2f20e2f106397ec`、`8a9e9c52c7269d5f825297555f93fa1efeb15d8ad601e69d3ca72e7aa90fbfc1` 和 `dda2018af4e7c1943c5188e8f15bb4f86515c8a8985bf4bc1453a8311053e21f`。[性能报告](performance-report-2026-10-30.md#narrow-delete-cost-20261121)

24 套相关协议回归和 13 项原生测试通过，覆盖 `USING`、`ONLY`、事务隔离、外键、触发器，以及在数据页、日志和索引发生错误时撤销删除。协议和原生回执的 SHA-256 分别为 `ef064db303892dd83bf2245d9bbce6db1af5700663ce074df438b8a685583a64` 和 `4f0dbb31c9c0d8832b03d3bc883ccdb33bfe72397eac943f628b956f70a44f2b`。

另有三端各 20 项交叉检查。普通 SELECT 的类似问题在两版项目上都可复现。无 `LIMIT` 的 `WHERE id=7` 返回了 `42`，实际列比较 `id="7"` 返回空。PostgreSQL 分别返回 `7` 和 `42`。加 `LIMIT 1` 的检查一致，普通 UPDATE 也正确。独立回执 SHA-256 为 `9af372222bde1630b1f26290c666d32f1a60b685c823b42ab8cdcacb007627a4`。 [后续查询修复](#narrow-select-20261121)

<a id="narrow-query-write-20261121"></a>
## 2026-11-21 · 普通查询复用列类型，整数条件更新先筛选

新版在已绑定的直接列引用上复用列的声明类型。基线和新版的 1,024 行受测表上，普通 `LIMIT 1` 都只报告一次扫描和一行读取。`LIMIT 0` 都没有增加扫描或读行数。新版省去的工作在确定输出列类型的阶段。41 条冻结的 PostgreSQL 18.6 对照逐项核对了行、空值、列名、类型编号、错误状态、命令标签和事务状态。基线和新版均通过，另有 28 套相关协议回归通过。[性能报告](performance-report-2026-10-30.md#narrow-query-write-cost-20261121)

普通表在 `READ COMMITTED` 和 `REPEATABLE READ` 下执行受支持的非主键整数等值 `UPDATE` 时，扫描先用该列筛选。后续仍用原查询的条件判断和更新候选行。回归包括前面有变长字段的整数列、重复值、SQL 空值、BIGINT 两端、部分索引、保存点和整笔事务回滚。部分索引只包含一个重复键，受测更新仍覆盖两个匹配项。另有串行化事务、别名和本事务先前写入的对照。[更新测试](../tests/update_typed_predicate_protocol_e2e_test.py)

双连接实验中，第一个事务把目标行的筛选列从 1 改为 2，第二个事务按等于 1 尝试更新。一秒内第二个事务仍在等待。第一个事务提交后，第二个事务重新检查最新的行，返回 `UPDATE 0`。基线和新版均通过，最终保留 `(1,2,10)`。两版还经历了实际 `SIGKILL` 和两次冷启动。三条用重复编号匹配的已提交更新仍可读。其后未提交的更新和插入都已撤销。两版 17 条请求和完整回复逐字节一致。

八项原生测试通过，涵盖有符号整数条件、已准备的标量表达式、事务发布和崩溃恢复。事务发布测试第一次链接时缺少测试需要的 `fsync` 包装选项，补齐后运行通过。原生回执和重试回执的 SHA-256 分别为 `5bf3961d3984edb1662d1090205b60a47542c3e6987ca8b4013a582635a349f1` 和 `dd7c648d0852974ad6266eae2c9c73b9c07d29db03448ed3bb9e890877e56a96`。

新版程序 SHA-256 为 `a840b59c5edebe7ed475ef42435fdf28b1bd637d6c8de105f94ab13452dcdd7a`。独立 PostgreSQL 对照、并发更新及异常恢复回执分别为 `3734247038567de4de400d3934809d3595904e09d97b1caa25394cf7f0c7f368`、`cd626da559d250065a048803542137177a50f04697668bfcba64aa3a30e81fa4` 和 `14909e80c8501c49ff3db77bf80113ccf89393fa30a731e71bd92919be99147f`。

<a id="wide-table-20261120"></a>
## 2026-11-20 · 普通宽表的建表、读写和恢复

在精确基线 `8d9ea4a6` 上，29 列和 30 列的普通表可建表及读写，31 列起的受测建表返回 `XX000`。PostgreSQL 18.6 的 31、32、65、160、256 和 1,600 列建表均成功，1,601 列返回 `54011`。两版旧有的 29 列表加入第 30 列时，旧行读取到空值。基线尝试建 31 个命名外键的表时报告成功，但停服后检查定义文件发现只保存了前 30 条。[协议回归](../tests/wide_table_protocol_e2e_test.py)

新版通过已注册的全部 47 项协议检查。与 PostgreSQL 18.6 公共的 41 条 SQL 逐条核对了实际值、空值、列名、类型编号、命令标签、错误码和事务状态。覆盖 31、32、64、65 和 1,600 列、全整数和含空值的行、在末列建索引、给旧行加列及正常重启。超出 1,600 列报 `54011`，重复列名报 `42701`。第 31 个外键现在会明确报错 `54000`，失败的表不存在，表名可安全重用。两边的部分列来源编号仍有差异。[协议回归](../tests/wide_table_protocol_e2e_test.py)

用旧版实际生成的 29 列表加到 30 列并建立末列索引。新版打开同一份数据副本时，原表定义文件的哈希保持一致。随后再加到 31 列，更新并重启，旧行和新值均读回。40 列混合类型也能读写，单个 12,000 字节文本逐字节读回。由 40 个 300 字节文本构成的超页行报 `58030`，表中没有留下失败写入，随后能插入短行。这项补充检查只核对 SQL 层的值和失败结果。

初版候选在 65 列表的一笔未提交事务跨多个页面时被强制结束，重启失败。用旧版和 29 列表，在一笔写入更多行的未提交事务中复现了同类失败。两份现场都有通过校验的日志记录指向尚未落盘的页面。最终版先重放已提交的分配，再撤销未提交的修改。撤销时仍不存在的页面无需重建。最终版通过新建的 65/1,600 列场景和旧版的 29/30 列多页场景，也能打开两份原失败目录的副本。强制结束后，已提交的旧行与宽表内容均可读取，未提交的修改没有出现在结果里。相应原生测试在强制结束前核实日志确实指向超出磁盘文件范围的页，重启后检查已提交行、主键索引及检查点。[原生恢复回归](../tests/redo_crash_recovery_test.cpp)

另外通过 30 套相关协议回归和 15 项原生测试，覆盖表定义的读写、结构变更的回滚、外键、分区、生成列、索引和恢复。两个回执 SHA-256 分别为 `426c9de46f9d68e7dbb077f63889ce2160e94918dad77475fc31b36be3566cd9` 和 `d9b005d2077c98e076a9cd9ecfac9886f3fd8c23ac40d09a8c07f46f9ae8d685`。初版原生验证曾漏传一个测试需要的链接选项，使用正确选项重新验证后，该最终版测试通过。

最终程序 SHA-256 为 `8ca236355694884f8c1ce76e62729501ec50f49effa19abdcfa450290dab168b`。47 项协议、独立 PostgreSQL 对照、旧数据升级和原生恢复回执依次为 `301b6fcc448c5ab20a1450e1c314834a66887eac57af9932a1c86c23e498f6b1`、`6396ebc06f388b34bce4b4cb15cff2cd177b7e054cb2cf23d21f05baa22c70ec`、`8f6b820468cf9ea85eee4556d36d5aa981321d453c31ff1eb50395b01f5dcc11` 和 `47558f3cbac4a0db8676f3e9a740a62ab0c7cea3d30c2a74a2001d9e30730916`。宽表的复杂分组、不同索引键宽度和所有可变宽字段的组合仍需各自验证。[耗时对照](performance-report-2026-10-30.md#wide-table-narrow-cost-20261120)

<a id="legacy-join-explain-reuse-20261120"></a>
## 2026-11-20 · 两表等值连接的计划缓存和表结构校验

以 `d0179e4b` 为基线。测试重复执行 `SELECT * FROM a JOIN b ON a.k=b.k` 的普通和带运行分析的 `EXPLAIN`，覆盖带引号的表名及别名、反向等值条件、自连接、注释、分号和搜索路径。表结构变化控制包括改名连接键后回滚、删表后复用原表名，以及正常停服重启后再次查询。测试也核对普通计划缓存的文本提示、JSON 文档和实际行数。[回归测试](../tests/explain_json_cache_protocol_e2e_test.py)

扩展缓存测试和 24 套相关协议回归通过，另有 4 套原生测试通过，覆盖行数估算、实际执行和缓存失效。事务内改名连接键后，原查询报 `42703`，回滚后恢复。删表后报 `42P01`，同名但缺少连接键的表仍报 `42703`，重新创建兼容表后读取新数据。

独立解码了项目与 PostgreSQL 18.6 各 95 组请求和回复。与项目旧版逐项核对，普通 SQL 的完整回复相同，成功返回的执行计划结构和 `ANALYZE` 的实际行数也相同。跨 PostgreSQL 的 8 项既有差异保留，包括部分复杂连接无法查看计划，以及带引号的 schema 在普通查询和 `EXPLAIN` 中的行为差异。两个数据库均经过正常停服再启动。

在 1,024 行专用夹具中，用文件追踪分别查看缓存未命中、命中和实际执行。普通文本 `EXPLAIN` 未命中时，新旧版各读取统计文件 8 次。命中时均输出相同的缓存提示，读取次数由 4 降到 0。`EXPLAIN ANALYZE` 各读取 6 次，实际行数均为 1,024，计划节点和循环次数一致。追踪记录的是文件读取次数。[性能报告](performance-report-2026-10-30.md#legacy-join-explain-reuse-cost-20261120)

程序 SHA-256 为 `95245f66d80cc1ff98227dce405fe72ed88af080b1106f2bdc0a377aa3a79425`。协议对照、旧版一致性核对、原生回归及文件追踪回执依次为 `ce36556287ab4d5ab95443d4d1d21ad9a5ce4c9d2df7876bfc6a580d2918667b`、`51c6df3a532d65e2d798202e7358bfe70a315bfbb419fb50ea6482cb754d9080`、`f6ae80c79000aee43a17f582d0096ac33c9777e9b9e55690afd0c9b10056578b` 和 `9d49b1072f61035ff312d1921aa01dcaa264004305f6c4e361578b4860c14edf`。

<a id="integer-join-explain-20261120"></a>
## 2026-11-20 · 带筛选和分页的整数等值连接执行计划

以 `563a9617` 为基线。对照使用相同的普通 SQL 与 `EXPLAIN (ANALYZE, FORMAT JSON, TIMING FALSE)`。基线中有七种查询正常执行，却在 `EXPLAIN` 中返回 `0A000`。这些写法分别用到单个筛选、单列排序、`LIMIT` 及简单派生表中的筛选。PostgreSQL 18.6 为七种写法都返回计划。新增回归还覆盖整数等值的外连接、空表、排序后截取以及同名输出列。[回归测试](../tests/explain_join_protocol_e2e_test.py)

新版补齐这七种查询的计划。注册测试通过 88 项计划检查、4 项相关子查询检查、7 项负例和 1 项会话检查，另有 21 套相关回归通过。普通查询的行值、重复次数、空值、类型和命令结果也经过核对。另用 `pg_stat_tables` 观察普通执行，`LIMIT 0` 两侧均未扫描。首批记录就匹配的 `LIMIT 1` 两侧各扫描一次，各读取一行。只查看计划时读行计数不变，加入 `ANALYZE` 后各读一行。基线的旧连接路径在此用例未更新表统计，无法用这组计数确定旧版读取了多少行。

1,024 行夹具的投影连接可以直接查看计划。`LIMIT 1` 在读到首条右侧记录后停止，未建立查找结构。`LIMIT 8` 和完整输出分别访问右侧节点 1,031 次和 2,047 次，其中包括读取缓存记录的次数。两者都采用连续编号直接定位。

独立 PostgreSQL 18.6 对照解码了两端共 120 对普通 SQL 和计划请求及回复，各类已验证的连接条件维持一致的有序输出和错误状态。另有 56 对协议请求及回复覆盖正常停服重启、有序输出和序列副作用。五次序列读数确认普通 `EXPLAIN` 和 `EXPLAIN ANALYZE ... LIMIT 0` 均未执行目标列表，普通 `EXPLAIN ANALYZE` 为两条输出各求值一次。部分输出字段在本项目中的来源编号仍为 `0/0`，PostgreSQL 提供物理来源编号。

程序 SHA-256 为 `4cfc568da382972db23e8752a8af93c2d414f7c4f45c95a2563cefd0c1979460`。注册回归、计划对照和表统计的独立回执分别为 `dd1d60d1f687d6c999d77a72604be7e252c8dda3a5a78d978a385c419f466c74`、`be2454725f8cd6745c22a1c12ac67c484d561e792d0658c4ac151fa43952417c` 和 `5e406f2da2dffa8eb48a2e15bc684e2aecfb113a13eb0efd38b2ec3af307102e`。[性能报告](performance-report-2026-10-30.md#integer-join-explain-cost-20261120)

<a id="integer-join-direct-20261120"></a>
## 2026-11-20 · 连接按连续整数键直接找到记录

83 项普通查询协议检查和十套相关回归通过。连续升序和降序都触发直接定位。遇到间隔、重复和空值时，在有足够内存的用例中使用有序查找。`work_mem` 为 64 KiB 时，4,097 条带间隔的右侧编号继续顺序比较，访问 8,194 次。把同一批编号除以 2 得到连续键后，直接查找只需访问 4,098 次，两种用例均返回两条匹配。138 项独立原生检查通过，涵盖跨零、整数极值、不完整扫描、无法读取的键和重新绑定。[回归测试](../tests/integer_join_prefilter_protocol_e2e_test.py)

与 PostgreSQL 18.6 对照 41 条普通查询协议语句，并检查本项目的 33 份执行计划请求。带 `ORDER BY` 的结果一致，未指定顺序的 `LIMIT` 返回完整结果中允许出现的行，核对时也检查了重复次数。固定数据重复执行时，新旧两版的行序相同。短查询如果从首条左记录就取得足够的匹配，读取右侧行数随 `LIMIT` 停止。首条左记录完全没有匹配时，`LIMIT 1` 仍可能读完整个右侧并为后续左行启用查找。

同一份 1,024 行数据的派生表连接中，`LIMIT 1` 只访问右侧一行，两版均未启用查找。`LIMIT 8` 和完整输出分别访问 1,031 和 2,047 次，新版改用直接定位，访问次数相同。64 KiB 上限下，5,120 条连续右侧键的计数查询两版均返回 64，新版把右侧缓存行访问次数从 327,680 降到 5,183。此数据的 `LIMIT 8` 查询返回八行，两版均不支持为该写法生成执行计划（`0A000`）。

程序 SHA-256 为 `3acda19940a9a0461597ccfe83eff1950f3dba309c8684eb6e63381a755e77d1`。协议计划、对照审计和原生回执分别为 `3791fcef3c1dc0a684a1716c18137467ad86e0b6628e2e1e2df0f3c4da0421ba`、`959622a895a1dc4061fd86943aaba412c92f69c2c2db161bb1e5f0650526a3b3` 和 `dc1592fa592628587cecba04552bb5dc6e9ac128b8c5b6448fa82b8a5ca26e60`。[性能报告](performance-report-2026-10-30.md#integer-join-direct-cost-20261120)

<a id="integer-join-lookup-20261120"></a>
## 2026-11-20 · 整数等值连接按键查找已缓存的行

57 项普通查询协议回归通过，覆盖整数极值、重复键、`NULL`、内外连接、带表达式的连接条件和相关子查询重新绑定。小表的完整连接仍返回相同结果，执行计划中右侧缓存行的访问次数由 25 次降到 8 次。`LIMIT 0` 和 `LIMIT 1` 分别访问 0 次和 1 次，两者都未建立查找表。`work_mem=64kB` 时，右侧 4,097 行的用例继续顺序比较，完整访问 8,194 次，计数为 2。[回归测试](../tests/integer_join_prefilter_protocol_e2e_test.py)

1,024 行继承表的计数连接，两版都确认 1,024 条匹配。旧版执行计划报告右侧物化节点返回 1,048,576 次，新版为 2,047 次，两版底层物理扫描各返回 1,024 行。这个计数记录的是读取缓存行的次数。该计划回执的 SHA-256 为 `68654a87957b41bab6b9b4b5e1578d3cf9ba78ac943d4f42b9cc76104f550669`。

独立 PostgreSQL 18.6 对照执行 39 条 SQL，包含正常重启后读回。结果、空值与错误状态一致。发生 `22012` 除零时，PostgreSQL 在错误之前发送字段描述，本项目仍省略该描述。对照范围内，项目新旧两版的 39 对 SQL 请求和回复逐字节一致。另有十套相关回归通过，包括数组连接、继承连接和更新删除的连接查询。

原生检查首次误用了仓库目录，启动校验中止。改用独立空目录后，47 项检查全部通过，涵盖不合法的整数输入回退、重复键原行顺序、重新绑定和内存上限。候选程序 SHA-256 为 `2adba2adb9c2008fa6af7c226dfbbfa5e8a9303c64bdd284ddf6e0c2f86f8cdd`。协议计划回执为 `6c7cd62327e57f6ff515cd31a0c6b8c0040b1ad4c411d0e17ce0f272ba148f53`，原生回执为 `9b8be4e3d293ed9beef3f498a3cb03f84f65bf91c61863ec7c39714bf015e940`。[性能报告](performance-report-2026-10-30.md#integer-join-lookup-cost-20261120)

<a id="nested-inherited-tables-20261120"></a>
## 2026-11-20 · 连接和子查询中的继承表及 ONLY

同一套 61 项普通查询协议检查在 `d0d6dc04` 上通过 40 项，新版和 PostgreSQL 18.6 均通过 61 项。测试包括派生表和公共表表达式、内外连接、`USING`、`NATURAL JOIN`、相关子查询，以及同一父表用不同别名分别读取全部后代和 `ONLY`。还覆盖重复行、子表列顺序不同、空值和正常重启后读回。新版两次测试进程均正常退出。[回归测试](../tests/inherited_nested_source_protocol_e2e_test.py)

旧版的派生表会忽略其中的 `ONLY`。连接和相关子查询也会漏读子表。第一个中间版本修复了这些结果，但只有不等式的 `FULL JOIN` 仍会返回数据。第二个中间版本的同一套 61 项检查还发现四处差异，涉及派生表里的不等值连接和可提前确定的常量条件。最终版本对受测的不等值写法返回 `0A000`，并保留 `ON 1=1`、`AND FALSE`、等值条件附带其他限制以及 `FULL JOIN ... USING` 的正确结果。原有顶层继承查询、类型、普通连接、字符串和排序等十套相关回归通过。

独立解码比较了两侧共 122 组请求和回复，行值、列名、类型 OID、命令标签、SQLSTATE 和事务状态一致。82 个输出字段中有 63 个在本项目中的来源表编号和列编号为 `0/0`，PostgreSQL 报告真实来源。类型长度、类型修饰值及传输格式一致。旧版能返回的 76 个字段在上述来源和格式属性上未变化，另外六个字段对应旧版报错的查询。

程序 SHA-256 为 `1ba9ebb57ab131a9126d1d31b2bc42eadcbabb965a5d895cef94942ea970c863`。新版回执为 `af3c0561b2b019220f61a4da0894e787abc5717c7a91ea268943c003ceb48f21`，独立解码回执为 `6f2fc5b7b28f1531f1ef941ef8608f3eea7076cd32bd5a4faf77a56e7ec51d37`。扩展协议、复杂连接条件、分区、视图组合和异常退出仍需单独验证。[查询耗时](performance-report-2026-10-30.md#nested-inherited-tables-cost-20261120)

<a id="inherited-table-source-20261120"></a>
## 2026-11-20 · 普通父表查询读取完整的继承关系

同一套 69 项普通查询协议检查在 `4b587610` 上通过 38 项，新版和 PostgreSQL 18.6 均通过 69 项。检查覆盖三层继承、同一后代有两条继承路径、子表的列顺序不同、空字符串和 SQL 空值，以及带条件的汇总、引用外层列的子查询、排序分页、`ONLY` 和正常重启后读回。新版两次私有进程均正常退出。用第二个解码器核对了两套程序的 138 组请求和回复，验证行值、列名、类型 OID、命令标签、SQLSTATE 和事务状态。[回归测试](../tests/inherited_table_source_protocol_e2e_test.py)

中间版本仍漏算 `COUNT(*)`。独立的 240 行对照也发现 `COUNT(t)`、`SUM(id)` 和引用外层列的子查询只读取父表。新版让这些写法使用同一继承扫描。解除继承后两套数据库都返回 120 行，重新连上子表后都是 240 行。`work_mem` 设为 64 kB 时，本项目确实创建并删除了两个排序临时文件，全部 240 行及文本值仍与 PostgreSQL 一致。

双连接对照各执行 25 条 SQL。写入未提交时，读取端看不到父表和子表中的新增记录。提交后，`READ COMMITTED` 的下一条语句看到两处新增记录，`REPEATABLE READ` 在原事务内仍读取旧值，结束事务后才看到新增记录。另有十套相关回归通过，包括原有的 60 项继承类型、93 项字符串参数、67 项汇总、190 项聚合排序和 108 项排序落盘检查。

本次程序 SHA-256 为 `d3424b12c1696c4b855d764a13f92b4b02ae05ae31d2bc01e8ff9a51bc4ee057`。新版和 PostgreSQL 的 69 项回执分别为 `5b5f5e39ab7df8eaecacf7c05a7de9971cfebf66bf6a7adc17b6d407a56c54c0` 和 `2678f5f9149bb867dea14447bd5d2e4c1d24e67bc90f91ad2a93acf6c1ea0e1f`，独立解码回执为 `3a3bc0f5fcc96ae9701fed6bda8d5d2710f6959672a635cca0bbe1af6b96ef13`。这些检查覆盖普通顶层查询和正常重启。继承表出现在连接或子查询内时，以及异常退出、分区和扩展协议的组合，仍需单独验证。[查询耗时](performance-report-2026-10-30.md#inherited-table-source-cost-20261120)

<a id="scalar-string-arguments-20261120"></a>
## 2026-11-20 · 单表查询使用完整的字符串函数参数

以 `34ad5374` 为基线复测原有 67 项协议检查，47 项通过，20 项失败。加上列限定名、提前可确定的空值、空结果中的常量除零和同名函数后，基线通过 66/93，新版和全新 PostgreSQL 18.6 都通过 93/93。检查包含行值、空值、类型 OID、返回行数、命令结果、错误码和事务状态。新测试已接入脚本入口。[协议测试](../tests/scalar_argument_expression_protocol_e2e_test.py)

独立解码还核对了列名。替换各实例的随机测试对象前缀后，仍有 14 条原始回复存在差异，分别涉及来源表 OID、错误诊断字段、`search_path` 的状态消息和删模式时的通知。基线和新版主测试回执的 SHA-256 分别为 `b3f309ad3cac32e3af69842d5514a0fc1749e46ed346e46a4f64ddbf36a8b4e8`、`d2345614bc9c6d8d114eaa6c0ac0aefc14b0399fd36face7bbd35656bcf42b4d`，独立解码回执为 `d000a61c8c9240a78bbb5edf542fc8f731cd96ff81eb9acb766c2c40844b0886`。

检查确认带引号的文本不再被截断，拼接保留了行数据和 SQL `NULL`。从表里读到空值时，后续参数仍能推进序列或报告除零。提前确定的空值可以消除严格调用的运行时参数计算，常量 `1/0` 仍在空结果和 `LIMIT 0` 下报告 `22012`，未知函数仍会报错。修改 `search_path` 后，非严格的同名 PL/pgSQL 函数执行了参数和函数体的序列操作，显式调用内置函数或把同名函数改为严格后，序列值保持预期。原 SQL 对照中未引用参数的 SQL 函数被 PostgreSQL 跳过求值，该夹具改为带独立序列的 PL/pgSQL。前一轮 87/90 的记录保留。

现有 `INSERT SELECT`、`UPDATE`、列默认值、回滚后的读回和正常重启检查通过。另外通过七套相邻协议测试和六套原生测试，含本机回调替换、字符类型、排序和聚合参数。程序 SHA-256 为 `268b2e497338635fdcf09a5f49df90a7c748a86e0689e7f1458850013bc3f073`，原生回执 SHA-256 为 `59ec129dd0dbb290f148baedbed8cd31283b3c1eca364ae42eae744d68c598b5`。最早的 PostgreSQL 扩展用例和最终用例回执 SHA-256 分别为 `98ec446f4aedb5289b423dc39012f8dff41fd7af68ba9b775e90366957a38c2e`、`9e2693b1c1762bbe2946fca5be5dd544db2b168f28dbfa7fe3576562c0add237`。这批改动的覆盖范围是受测的普通单表查询，其他函数、连接和继承等组合仍需逐项验证。[性能报告](performance-report-2026-10-30.md#scalar-string-arguments-cost-20261120)

<a id="create-undo-cleanup-20261120"></a>
## 2026-11-20 · 重试删除建表恢复文件

给 `851226e3` 实际创建的建表恢复记录注入一次删除错误。提交仍成功。下一次打开数据库时，内容相同的记录仍留在随机暂存目录里，正常启动没有清理它。基线回执的 SHA-256 为 `5baea685f556097f14dc01e4c778adf4f0b8cb2c6a997da8e422646782c72c17`。[原生故障测试](../tests/create_table_undo_ownership_test.cpp)

修复版先同步固定位置的独立清理凭据，再删除用完的文件。原生测试让提交和回滚都遇到实际文件的删除故障，再用这批文件构造部分删除、目录已空、只剩目录外凭据和旧版本固定目录四种状态。再次打开数据库都能完成清理，提交的表和已有表的行保持可读，回滚的表仍不存在。额外用例先保留上个事务的清理记录，再开始下一次事务备份。早期候选会把尚未清理的目录复制进备份，最终版先把旧目录清理掉。早期候选失败回执的 SHA-256 为 `de5c281bb49965c5b2270d2e9c50deed0907d57c190afb363f5634e84c2e9d65`。

最终构建通过五套原生测试、十个主要崩溃场景和四套相邻协议测试。强制结束进程后，主协议测试还检查了启动完成时无建表恢复文件残留。程序、原生回执和主协议日志的 SHA-256 分别为 `91c838762e535a87b01491d6184f8731c4eff28900d62f37a2ccdae5e38563f8`、`2204d40fc45ff2a2bf9da844524eac4edff84089c43f7f898ae1f39403248c81` 和 `bbeee406f9259d13ff7776422f90715a8946d64e85239c58b3caa70d5b9ee772`。[主协议测试](../tests/ordinary_create_transaction_crash_protocol_e2e_test.py)

PostgreSQL 18.6 私有实例对照了显式事务建表后提交和回滚。正常停止并启动后，已提交表和原有数据可查，回滚的表不存在。这项对照只验证事务结果。回执的 SHA-256 为 `6de4fb81c0da43562cb4ff362ae55d5f3f55930e4e3194976a8a30df67c80544`。原生测试注入的是删除错误，随后构造可重开的中间状态。断电、复制已经中断的原始数据目录、首次建立撤销记录时的暂存目录清理，均未在本轮验证。[事务耗时](performance-report-2026-10-30.md#create-undo-cleanup-cost-20261120)

<a id="external-create-recovery-20261120"></a>
## 2026-11-20 · 外部表空间暂时不可用时的建表恢复

基线 `90bf9ebf` 的私有实例在事务中创建外部表后被强制结束。仅暂时移走该表空间里的数据库子目录。旧版启动后丢掉了新表定义和撤销记录，移走的目录仍有新表数据文件。原目录放回后，已提交的对照表仍可查询，但同名建表失败。基线回执的 SHA-256 为 `0c8a02d9c1e4309270a865d3a9aba14c670d262612208c4379d3320f7b8408f7`。

注册测试在同一事务中改写已提交的外部表，再创建一张默认表空间的表和两张外部表。外部目录缺失时，新版启动报错，撤销记录、表清单和表定义仍在。恢复原目录后，三张未提交表及其文件均被清理，已提交的外部表读到原值。同名重新建表并提交之后，再次强制结束进程并重启，数据仍在。共通过 10 个主场景、4 套相邻协议测试和 3 套原生测试。主测试日志及原生测试回执的 SHA-256 分别为 `bbeee406f9259d13ff7776422f90715a8946d64e85239c58b3caa70d5b9ee772` 和 `798d3f4a366d8e5c35771b0454dbbe98768a37155d1838ef004264efc4405bac`。[注册测试](../tests/ordinary_create_transaction_crash_protocol_e2e_test.py)

另外在三个独立副本上做到精确中断。实际删除首个外部表文件、同步外部目录或删除首个表定义之后，立即对启动中的服务器发送 `SIGKILL`。三次均保留撤销记录，下一次启动都清理了未提交表和残余文件，已提交表保持可读。同名重建和再次重启全部通过。程序及中断测试回执的 SHA-256 分别为 `8dcd853a03cd75c3f407f403982287918c7751255ff0bc044544073874ca0818` 和 `b757d24e5796ed62ea49fa8dbbd9b7bc31d16000260545a045014304d6f1a5a7`。

PostgreSQL 18.6 私有实例实际执行 28 条 SQL 和三次强制退出。已提交的外部表保持可读，未提交的表在前两次恢复后都返回 `42P01`。其旧文件此时仍存在，同名新表使用了新的文件编号并在第三次恢复后仍可查询。对照回执的 SHA-256 为 `793ef831e8a90bbd96607399bd7b5dac1c3230093fd6d73b832c31e26e212ff6`。这轮覆盖进程中断及同一个外部表空间暂时不可用的情况。断电、多个外部卷及与时间点恢复组合仍待验证。[启动耗时](performance-report-2026-10-30.md#external-create-recovery-cost-20261120)

<a id="ordinary-create-durable-undo-20261120"></a>
## 2026-11-20 · 重启撤销普通建表

对 `92146be9` 运行九个独立的协议场景，其中七个发现未提交的表在重启后仍可查询。两个控制场景通过，分别涉及自有序列和回滚到保存点后提交。新版本在启动时先处理后续整库备份，再用建表前保存的目录记录和新表物理编号清理此前创建的关系。九个场景覆盖普通建表、保存点处同名重建、继承、无日志表以及后接改表、建索引或创建自增序列表。检查了原表数据、后续同名重建，以及再次重启后的已提交数据。[协议回归](../tests/ordinary_create_transaction_crash_protocol_e2e_test.py)

另在 PostgreSQL 18.6 的私有实例上运行同类对照，完成 118 条 SQL、17 次强制退出和一次正常关闭。报告的所有行、命令状态和错误码与预期一致。同样的普通重启中，未提交的新表无法查询，表名可再次使用。旧版主测试及 PostgreSQL 对照清单的 SHA-256 分别为 `804174e1d63c0eaecb2864b408c2c9ee23b172c756143ea3044986fb5db8eb23` 和 `bd64b9068c26fc2fbd4bcab03c5d1b78165fcbed1f7fa3c2b9c6c42b9129290b`。

原生所有权测试检查了另一个后端在事务结束前无法改写表清单、注释或发布索引，事务结束后可以继续写入，且新数据在冷重开时可读。启动遇到缺少有效凭据的同名目录会停止，并保留其中的原始内容。早期候选在全局退出期间访问已销毁的线程局部对象，AddressSanitizer 的独立复现报错。改用无析构的线程编号后，相同复现及原始表清单原生测试均正常退出。[所有权测试](../tests/create_table_undo_ownership_test.cpp) · [日志格式测试](../tests/create_table_undo_format_test.cpp)

最终 CMake 构建通过九个主崩溃场景、九套相邻协议测试和七套链接完整存储实现的原生测试。主协议、相邻协议和原生结果清单的 SHA-256 分别为 `6f0871edcd025205b9a38a50251e72ba94c375234ed99ba31c759d0a4df5b40f`、`7290ef17718e3d16509f4409e9f4c3a893a1306829236d963f9f0a5f05be0869` 和 `bfebbe3e00ae7ca7aea2dd959bbf5970ba9b5813972b87981e005992267b6b88`。程序 SHA-256 为 `b0ca5fdb249046cc2fd3259a4c5ebcfd2affd009bf94ab464aa36920599e2fa2`。

本轮主要崩溃用例在语句返回后结束服务器进程。关于外部表空间和恢复步骤之间的中断，见后续验证。旧版崩溃副本如果从未写过建表撤销记录，仍缺少可核验的清理依据。[后续验证](#external-create-recovery-20261120)

<a id="table-list-directory-sync-20261120"></a>
## 2026-11-20 · 表清单更名后确认写入

表清单使用同目录的临时文件。只有文件同步和更名都完成后，才会在首次目录同步失败时重试一次。旧版 `2e9b0d56` 在这个窗口进入失败清理，原生故障测试因清理开始前没有观察到预期的目录同步重试而退出。使用原有测试和扩充后的测试均复现了这一点。[原生测试](../tests/table_list_atomicity_test.cpp)

新版在建表和删表遇到一次目录同步故障时，均完成重试并返回成功。更名失败时直接报错，原表清单和已有数据保持原样。故障持续时，建表返回 `IO_ERROR`，日志同时记录回滚清单也未能同步。解除注入并成功同步目录后，旧清单和已有数据可重新读出，最终用独立进程重开验证了后续成功建表与删表的结果。新版原生测试回执 SHA-256 为 `520fe7d2c3189df805a2fe391855edcfa7c2c2d831cae64393f612a8e666e4b1`。持续故障期间的断电结果仍待验证。

目标测试及 5 套相邻原生测试通过，5 套协议测试通过，覆盖启动撤销事务备份、表空间、提交失败和恢复作业。CMake 构建程序、相邻原生结果和协议结果的 SHA-256 分别为 `241bcdb0a15f08ce608d65578d337175b670e5368fca6d0c3999bb203d922ce8`、`10c4442cddabe2c018cb1f07eece9498c0adcf62bb16df01fd7f47a82c099e75` 和 `e18db7de0b9c2ba7f3492b397ba84ec004aaf7630268a24118d47d8b9ac4f177`。

继续用 `2e9b0d56` 复现了普通建表后的五个强制退出场景。普通表后接改表、建索引或新建带自增序列的表，都会保存一份晚于第一次建表的事务备份，重启仍会留下第一张未提交表。继承表和无日志表也复现了未提交表残留。五种情况下都能重新读取先前提交的记录。另用八种实际建表语句核对文件变化，分别看到了表和列目录、默认值和依赖目录、继承记录、列注释和默认权限的变化。测试结果与文件清单的 SHA-256 分别为 `beb7ad311be9812acc13995924fa04ed5b8a46789546e793846be005fd711701` 和 `708d0bdbce7be16016fb3839403a71b96e791ffac3bce334f082cf3afc2dba79`。

在另外三份私有副本中，离线恢复建表前的目录文件并清除本次新建的文件，随后用当前程序执行正常启动回放。带长文本和默认值的普通表、继承表和无日志表均未残留。原表撤销了未提交更新，三种用例均能同名重建、提交并再次重启。每份实验保存了 14,208 字节的目录内容。实验由夹具指定待清理的文件，当轮尚未接入正常的启动恢复。结果清单 SHA-256 为 `7da307b5a1968360e1ff52b9ac7ae63d1e484fc126d1c9cc8f629e5fc4b07022`。[正常建表耗时](performance-report-2026-10-30.md#table-list-directory-sync-cost-20261120)

<a id="create-schema-publication-20261120"></a>
## 2026-11-20 · 先完整写入新表定义

建表会把完整的定义写入同目录临时文件并同步，再以正式名称发布。保存表定义时发现路径已被占用，退出建表并保留原路径。与旧版相比，表定义的磁盘格式相同。[存储测试](../tests/create_table_io_status_test.cpp)

原生故障注入在路径预检后创建一个同名目录。旧版返回 `58030` 并误删该目录，新版返回同样的错误并保留它。新版还通过了发布后目录同步失败、路径已被悬空链接占用、建表失败后冷读和同名重试的检查。10 套原生测试中有 8 套通过。表清单的目录同步重试和序列重命名断言在两版均失败。单独运行检查默认值引用的独立序列的子项，两版均通过。5 套相邻协议测试通过。新版程序、原生结果和协议结果的 SHA-256 分别为 `7a791e141c0b7f06176c124fb199d8d3b4275df7f1be5f8899e4b3e619483211`、`a0b54610d4e55c28d878a10fe8cc215cd7b6679b1991c7f2f51dd49260c0f913` 和 `55e26d0b67113723d31051479204d9edc6798d8c5a2b046c5f09f578ebd5e5d4`。

另外用真实 SQL 和强制退出复核显式事务的恢复缺口。在 `11eea29c` 上，事务中先改动原有表再新建普通表，重启会撤销原有表的改动，新建表却仍可查询。带保存点的事务也复现了残留表。带自有序列的场景，以及回滚到保存点后提交的场景，通过了对照。PostgreSQL 18.6 的四组测试共执行 53 条 SQL、7 次强制退出，未提交的表均不可查询，同名重建后的已提交数据可再次读到。基线日志和 PostgreSQL 对照回执的 SHA-256 分别为 `16fae6f2c894c6929e71929885db3cdf95fec75ae9084895a20adea13519bab3` 和 `1b5c57856e14633f762d26f0145e632a174cd62c63ad77585c0e16fd78c2dee9`。当轮还需补齐普通建表的撤销记录。[先前的整库复制对照](#ddl-image-sequence-recovery-20261119)

<a id="pitr-stage-archive-20261120"></a>
## 2026-11-20 · 时间点恢复的归档预检和暂存

从同一份已停服数据库复制两份数据，起始记录均为 `(1,10)`、`(2,20)`。归档目录缺失时，旧版报错前已经把当前数据库换成只含第一行的基础备份，重启后仍只有一行。新版报错后可以立即查到两行，重启后仍保留两行。[协议测试](../tests/restore_parameter_status_protocol_e2e_test.py)

用真实的 SQL 写入、备份和两次时间点恢复生成分叉日志。旧版与新版均从基础备份选定的时间线恢复到指定时间，得到编号为 1、3、6 的预期记录。恢复后仍可写入并再次重启。原生回归还检查了本数据库的 `.archive` 路径和归档中的最大事务编号。目录缺失、同一日志段的内容冲突、段尾损坏以及备份中含有伪造的旧时间线日志段，均会使作业失败并保留当前数据。[原生测试](../tests/pitr_forked_backup_archive_test.cpp)

使用 SHA-256 为 `12ef07921f1c37cedd23df4c41793d20d6cbaaa3777d0b5c242cfdd23da57055` 的 CMake 构建运行定向回归。8 套原生测试及 5 套协议测试通过，强化后的分叉测试也通过了一次独立重跑。原生、重跑和协议结果清单的 SHA-256 依次为 `62cf1f96fa071afb60f226d0792b817ae0cd957440dc214b8f7accca370ed983`、`36c69fbe654fdeb9bfb6d2b475f2a181081983888efe3adca2738b6c50ff2873` 和 `3aa0ab3863b4cfa833f8d593c673a84c03eed166907cbc9406d1677e7e059448`。从时间线历史选择恢复分支仍待实现，跨目录断电恢复仍待验证。

对同一份小数据集各恢复 6 次。新版的作业耗时中位数从 609 毫秒增加到 667 毫秒，服务进程的 CPU 中位数从 380 毫秒增加到 415 毫秒。[性能报告](performance-report-2026-10-30.md#pitr-stage-archive-cost-20261120)

<a id="wal-switch-terminal-recovery-20261119"></a>
## 2026-11-19 · 切换日志后恢复已提交的修改

用基线 `55e7a340` 实际执行改表和提交，然后插入第二行、更新第一行。停服后将这次改表原样保存的事务备份放回，模拟提交后清理中断。两份封存副本分别保留活动日志和在 `SWITCH WAL`、`CHECKPOINT` 后留下的归档日志。旧版在两份副本上都还原了旧备份，新增列读取报 `42703`，后提交的第二行也丢失。修复版在相同副本上保留新增列、改过的第一行和第二行，移除旧备份。再插入第三行并重启，三行均可读取。活动和归档对照的修复版摘要 SHA-256 分别为 `84071023f91c31ec1f23c389e0415e29635042be0a3b3945cfbdd71ab82edbba` 和 `82d565cbaabf2d8a941052060052b94411ec4bad098daf74fa668951f6064b53`。

注册协议回归覆盖活动日志提交、归档提交和归档回滚三种事务结果。另从同一测试库暂时移走需要的归档，以及单独改坏归档段尾的一个字节。两次都在启动时报错并保留事务备份，归档恢复后可重新启动。[注册协议回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py)

旧版多次切换日志后重启再写入，可能让新记录指向较早的段尾。受测旧库中该记录的校验和正确。修复版打开同一副本，保留原有三行，追加记录接到实际的最后一条记录，再次重启后读取四行。旧日志字节保持原样。原生 WAL 测试的 29 项检查还覆盖空段切换、两次切换、校验错误、缺段、段末只有 8 字节的填充，以及一个写入者追加后另一个写入者执行切换。旧跳跃链接只在能够从连续活动记录中验证其前驱时接受，归档证明继续要求完整链。[原生 WAL 测试](../tests/wal_checkpoint_prefix_test.cpp)

7 套原生回归、额外的普通 `pitr_recovery_test` 和 6 套协议回归通过。当时的 `pitr_forked_backup_archive_test` 在基线和新版均因第二次 `pitrRestore` 返回失败退出，后续验证用真实分叉日志补齐了该用例。新版程序 SHA-256 为 `af2c8ecee2262dba644075cd3cf38e4a906db8c7265f3b34b0b12fa93d620d21`。七套原生回归和六套协议的结果清单分别为 `21226206a883f60121d539d3a8e9350158e4df3b02dd9c8025683f75395fcb45` 和 `11a8897a2745450488994165d98255ad0ccafcbd49d81141513ca2bd7c878c61`。[分叉恢复验证](#pitr-stage-archive-20261120) · [启动耗时](performance-report-2026-10-30.md#wal-switch-terminal-recovery-cost-20261119)

<a id="create-validate-before-backup-20261119"></a>
## 2026-11-19 · 自动提交的普通建表先做检查

同一份已停服的 3,200 行数据库分别用 `f44e193c` 和新版执行 12 次 `CREATE TABLE IF NOT EXISTS`、12 次填充比例越界的建表，以及 6 次实际创建。通过 Linux 文件事件检查事务备份的发布。三组的发布次数旧版为 12、12、6，新版为 0、0、6。51 条请求和响应逐字节一致。已有表的定义、堆和两个索引的散列保持一致，停服后校验通过。[成对计时](performance-report-2026-10-30.md#create-validate-before-backup-cost-20261119)

原生回归在延后备份的前后分别检查独占锁，另一个事务直到回滚后才取得锁。用占位参数目录制造约束持久化错误，普通表及带自增列的表均正确回滚，自增列对应的序列也消失。6 套原生测试和 9 套协议测试通过，包含填充比例、表空间、序列、目录、提交失败和崩溃恢复。新版程序 SHA-256 为 `347c0bfb2e07b6e9dae44d6519393a4290c66f6b8777a0b1dcf920f05538bd5b`，原生和协议结果清单为 `23fe250e412edc19bea19e51ae2957c61b167406892c617f0de0844c5102fcef` 和 `059ab08ef3a10f55a342c7ad49eacd02d86ad552b8f00894b661b5c65a4ba06a`。[原生回归](../tests/ddl_transaction_skeleton_test.cpp) · [填充比例协议回归](../tests/tablespace_protocol_e2e_test.py)

另在 PostgreSQL 18.6 核对 10 条 SQL，包括跳过已有表时先发提示、重复建表报 `42P07`、新表填充比例非法报 `22023`、原表内容保持以及新建自增列可分配编号。对照摘要 SHA-256 为 `4cf39b7a343c15fc520f086f264c3d30bfd89c7e5f360c76afbe8cf941d7ae81`。成功建表仍使用现有备份恢复机制。显式事务尚缺少普通建表的持久撤销记录。[已知恢复差距](#ddl-image-sequence-recovery-20261119)

<a id="ddl-image-sequence-recovery-20261119"></a>
## 2026-11-19 · 恢复表结构时保留已发出的序列值

用旧版 `0ffce60c` 建一张表和一个序列。序列先发出 `71`，再在显式事务中修改表结构，在事务备份创建后取出 `72`，随后强制结束服务。旧版还原表后再次发出 `72`，修复版发出 `73`。两版均恢复原有列和已提交的两条记录。修复版还拒绝在共享数据库锁下生成供整库回滚的副本。[冷启动回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py) · [备份所有权回归](../tests/database_backup_target_guard_test.cpp)

注册回归也模拟了序列状态损坏。临时破坏测试副本的当前序列分配文件后，服务在恢复时报错退出，事务备份仍在。还原该文件后重新启动，已提交的行可以读取，未提交的新增列消失，序列发出 `73`。这些用例使用了能够通过校验的事务备份。事务备份清单损坏及日志回收后的终态识别仍需单独验证。

6 套原生测试和 6 套协议测试通过，包含临时表、表空间和提交失败的相邻用例。受测程序 SHA-256 为 `23cb27bdbce526e9e67b9d36564a3b12442c4da66f917026915570f79bd345c4`，原生和协议结果清单分别为 `f85ade46063fc717c7a214cde66c4b1189c07dac9a9338a9e1dadab4629e6f05` 和 `2174d895840e7598372ff60c719f2d090e79e16f94c89aacf3cd0fcc160bd30c`。[启动耗时对照](performance-report-2026-10-30.md#ddl-image-sequence-recovery-cost-20261119)

当轮还复现了普通建表在异常退出后残留的问题。先更新已有表并插入新记录，再建带主键、长文本列和填充比例的新表。旧版在未提交时被强制结束，下一次启动恢复了已有表的记录，新表却仍可查询，返回零行，数据及参数文件仍在。整库复制原型能够撤销新表和此前未提交的写入。同名重建、回滚到保存点后提交、再次强制结束和重启也通过。原型读取旧版崩溃副本时仍会留下旧空表，因为旧版没有保存事务备份。原型的 10 套原生测试和 11 套协议测试通过，建表成本过高，未合入。[正常建表耗时](performance-report-2026-10-30.md#ordinary-create-recovery-cost-20261119)

PostgreSQL 18.6 的独立对照执行了 29 条 SQL 和两次异常退出。第一轮恢复时，先前对已有表的修改已回滚，两张未提交的新表均返回 `42P01`。同名重建并提交后，新表在第二次重启后仍可读取。参考结果 SHA-256 为 `0a15bac1d1b9b90799ca618dab24c57aa3fbc819f0464209e8d01b43efb2ba18`。旧版崩溃副本在旧版及原型上的对照摘要分别为 `bd827efcfac8fa87225bbc3d5919d02c4e3009adf385d47091663f64ea2f7e98` 和 `fb8ef23c82625c697795f73e3e81cc3697d1420dffc9043872a60a52c7ff2388`，原型创建并恢复自身崩溃副本的摘要为 `a880e5d3bea04628c3caa331dee46e7a9d5345a3795f27a515893110760c1fdd`。

<a id="temporary-table-crash-recovery-20261119"></a>
## 2026-11-19 · 写过临时表后的崩溃恢复

在同一个事务中向普通表和临时表插入，提交后重命名临时表，再发出未提交的两张表写入。连接保持打开时向独立测试服务发出 `SIGKILL`。基线 `6df19049` 因找不到临时表的物理关系编号而退出。修复版启动成功，普通表的两条已提交记录可读取，按主键查找的结果正确，未提交记录消失。原名和重命名后的临时表均返回 `42P01`，旧文件清除。随后用原名建立普通表，插入并提交，再次强制结束并重启，可以读取该表。停服时的页校验通过。[注册协议回归](../tests/cold_start_transaction_backup_protocol_e2e_test.py)

第二组在临时表创建后执行 `SWITCH WAL` 和 `CHECKPOINT`，确认创建记录所在日志段已从活动目录移入归档，之后继续写入。包含完整归档的旧目录副本在修复版连续两次启动成功，只复制活动日志的副本会保护性地停止启动。归档验证按实际前驱位置读取记录，校验和与日志段切换留下的零填充都需要符合格式。完整归档与缺失归档结果的 SHA-256 分别为 `300422da28e6161b1c90ac5954de19ce2d9c9f302da2e61eb32a8a3a9dbaeb51` 和 `a03b793b6541c96b799432fd23c324b89debe68550396ea9de44087af8ba57b2`。

另外在 PostgreSQL 18.6 上实际执行了 25 条 SQL 和两次进程异常退出，对照已提交与未提交的普通表数据、重命名后的临时表消失及同名普通表的再次恢复。结果清单 SHA-256 为 `128a7bf36a30d43c42800f9b9e141193e73d6be6647ef47ce8e7fec4b7af594f`。本项目修复覆盖可以核对物理关系编号和创建记录的日志。普通表未提交建表时的崩溃清理另有已知缺口。[启动耗时对照](performance-report-2026-10-30.md#temporary-table-crash-cost-20261119)

15 套原生测试和注册崩溃回归通过，覆盖普通表数据文件缺失、关系编号重复、旧格式日志、归档与未记录表恢复。10 套相邻协议中有 9 套首轮通过，整数索引写入测试在普通建表阶段超时，按原超时设置单独运行通过。基线注册回归重跑也确认了同一临时表启动失败。受测程序 SHA-256 为 `50eda0f728e5349f378af075cc25533b7addaf5b966fc84e2c2209db2934055b`，结果汇总为 `c396297945818696407347651c97fc6a5af14d3488d322338dc9557abda776ce`。

<a id="create-table-fillfactor-20261119"></a>
## 2026-11-19 · 建表时保存并应用填充比例

基线 `742240c1` 接受 `CREATE TABLE ... WITH (FILLFACTOR = 50)`，建表后和正常重启后都找不到该设置，用 `ALTER TABLE ... SET (FILLFACTOR = 50)` 则能保存。新版在建表过程中原子写入参数文件，读取该文件的插入操作会按设置保留空间。用一个非空目录阻止参数文件发布时，原生测试确认建表失败后没有表目录记录或数据文件，原目录中的文件仍在。解除故障后，同名表可成功创建。[原生回归](../tests/fillfactor_test.cpp)

在 PostgreSQL 18.6 和新版分别运行相同的 23 条声明与错误检查。覆盖合法取值、引用名称和值、越界、语法不完整、重复声明以及 `IF NOT EXISTS` 跳过已有表。受测 SQLSTATE、命令标签和跳过已有表的提示一致。`BEGIN` 中创建带设置的表后回滚，表和参数文件都消失。[注册协议回归](../tests/tablespace_protocol_e2e_test.py) · [PostgreSQL 选项检查源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/common/reloptions.c)

正常停止并重新启动后，分别用三张表写入 36 行。新版在建表和事后设置两种 50% 场景中各用 6 个数据页，逐页行数都为 7、7、7、7、7、1。默认值和基线的建表设置场景均用 3 个数据页，逐页行数为 15、15、6。核对了所有行和两个版本的数据页校验结果。新版受测程序 SHA-256 为 `f544a1430d4dbac25b9964765fe94ac2103dc39c18fa3b8014697bfe25da1653`。注册测试与协议、物理对照结果清单的 SHA-256 分别为 `8ce5dc7cd254c60d027160dc3383e1e5c3ce17f0d798d277122c8ae5d4dfa337` 和 `ba00250754f20f84934a100a6382222793468e1686912f837df1a0dd30bac79b`。[性能报告](performance-report-2026-10-30.md#create-table-fillfactor-cost-20261119)

补充检查覆盖了分数取整、未加引号的十六进制、八进制和二进制写法、临时表、未记录表、重置填充比例及分区父表的拒绝。强制退出前已提交的普通表、记录和填充比例在新版重启后仍可读取。

故障恢复对照还复现了两处既有问题。该轮两版在没有提交建表时被强制终止，重启后都能查到本应消失的空表。未提交的记录不可见，保存填充比例的版本还留下了该表的参数文件。在连接中保留已写入的临时表时强制退出，该轮两版都因找不到日志中的表标识而停止启动。普通表严格恢复结果与基线的 SHA-256 为 `5d5455e52fd1f8bfeda096c41e88cfc9a511afcbb6c2b7cd377c302bec1e4817` 和 `4d0d943b16527caed86f50800a51cbcb63a22a6b7cca5fda58dbaab0885227a6`。临时表结果与基线的 SHA-256 为 `7904b9ee3e1d092e317859769d24b3789ecbe725fabf56dd8f02d3a2340d1a9e` 和 `76ea8f419714ddb801eac9b5e9da39b79dc0bedf51f96acacb2fccf4942c3499`。[临时表问题的后续修复](#temporary-table-crash-recovery-20261119)

注册回归和 10 套邻接协议测试通过。12 套原生测试中有 10 套通过，`table_list_atomicity_test` 的同步断言和 `ddl_ast_bridge_test` 的例程查找错误在基线与新版均复现。新版邻接协议和原生结果清单的 SHA-256 分别为 `eb715e89678f8617b202522a26680b9ae490e6a7f79f718ed3e405015916d3b5` 和 `12930ed583d835be9a6d7e9793d1a670ecaf219739164fb7d8b361cffe5cb079`。

<a id="insert-page-choice-20261119"></a>
## 2026-11-19 · 插入遇到忙页后的选页和恢复

用 SQL 写入 44 条记录，生成三个数据页，分别剩余 214、214 和 744 字节。空闲空间记录依次为 2%、2% 和 9%。独立进程持有第一页的锁时，两版都能直接返回重复主键错误。插入新主键时，基线 `c8c91657` 打开第一页锁文件后等待。新版在该锁仍持有时完成写入，实际把记录放在第二页。[注册协议回归](../tests/integer_index_write_protocol_e2e_test.py)

五组物理检查还覆盖前两页同时被锁住时写入第三页、缺少空闲空间文件时使用尾页、提示高估空间时按实际容量扩页，以及所有候选被锁住时回到原有等待。检查了实际记录位置、提交、回滚和带未提交插入的 `SIGKILL` 恢复。重启后通过主键和普通索引核对已提交记录和应当消失的记录。

另对数据文件的实际读取注入三组 `EIO`。第一个推荐页读取失败仍返回 `58030`，没有插入记录。第二个推荐页或尾页读取失败时，按原顺序检查第一页，等第一页释放后在该页插入。对照基线也在第一页插入，新尝试触及的其他页字节保持一致。专项检查和读取故障结果清单 SHA-256 分别为 `fd3b9c5c4551c9d7a32edea40adbb0b6a5b1957835e2627a6bcd38115c8f4c9c` 和 `ac4ba86cda670a884bfb5c66cc5249b3b922c8d3ce508a115d8f2381271f32fa`。

使用 `ALTER TABLE ... SET` 实际设置 50% 和 100% 填充比例后，两版的 40 组 SQL 请求与回复逐字节一致。同样的数据分别占 6 页和 3 页，关闭后的堆文件和页内分布在旧版和新版中一致。检查了普通索引、回滚、干净重启和未提交插入期间的一次崩溃。此轮所用的两版都没有保存受测 `CREATE TABLE ... WITH (FILLFACTOR = 50)` 的设定，后续已修复。两版的 `CREATE TABLE ... PARTITION OF` 均返回 `0A000`。分区和子分区路由由原生分区套件另行覆盖。填充比例对照的 SHA-256 为 `242e4b842ac81d1f1cdf2c0c5156f616737953fbbea0d1998bc38c36cc7def7e`。[建表设置修复](#create-table-fillfactor-20261119)

新版共通过 11 套定向协议测试和 13 套原生测试，包括写入日志失败、保存点、分区路由、未记录表恢复和空闲空间文件。基线也通过了其中 10 套邻接协议和 11 套邻接原生测试。新版程序 SHA-256 为 `c3ed8f988216905fd578676b4c4378eb3d55f7b2d50a7c16a32d4e328a677a11`。邻接协议与原生结果清单 SHA-256 分别为 `98c9645756905c3b0a5bc105374d2728b6c853a93b3252d45829dae85f41727b` 和 `3cd61d5433b56048ab29f4ebc0139c31ce08486db1d793fe7d3252818065452b`。[性能报告](performance-report-2026-10-30.md#insert-page-choice-cost-20261119)

<a id="update-version-placement-20261119"></a>
## 2026-11-19 · 更新时如何找到新版本的写入位置

独立进程锁住无关的第 2 页，其余空间仅有 4 字节。短记录目标在第 4 页，可用 8,082 字节，写入新记录需 41 字节。基线 `707dbeff` 的整数主键删除对照在该锁仍持有时返回，说明按键找目标不依赖第 2 页。相同目标的更新会尝试打开第 2 页的锁文件，释放锁后才完成，证明等待发生在为新版本找位置的阶段。[锁页回归](../tests/integer_index_write_protocol_e2e_test.py)

另一个数据集的较长目标在第 3 页，页内余量不够容纳替换记录，第 4 页则足够。关闭服务器后，为相同数据目录分别准备有效、缺失和过期的空闲空间记录，并另外测试推荐页被占用。独立核对实际数据页、命令结果和提交后的行链位置。

修复版能在第 2 页一直被锁的情况下把短记录保存在原页，能通过有效的空闲空间记录把长记录从第 3 页移到第 4 页。缺失或过期的记录继续走原扫描。第 2 页和推荐页同时被锁时，跟踪显示修复版尝试推荐页一次便继续扫描，随后在原扫描中的第 2 页等待。检查了新旧版本的页号和槽号，以及同页和跨页的版本链。

注册回归验证提交、回滚和重启后的数据。补充测试在有未提交更新时强制结束进程，再核对主键、旧版本指向的新位置和页校验和。另在关闭的副本上只改动第 2 页的一个字节。基线和修复版的离线校验都定位到同一页，两版也都在冷启动恢复时拒绝打开这个损坏副本。该损坏对照覆盖离线校验和冷启动。

10 套协议测试和 10 套原生测试通过，覆盖日志写入失败、保存点、准备提交的事务、故障恢复、更新索引、空闲空间文件和维护。受测程序 SHA-256 为 `c55f331dca68248d215cc08c963ec239c6c84067995339ef629dc9077eee78dd`。专项验证、协议邻接、原生及冷损坏对照的结果清单 SHA-256 分别为 `de18c31317c827ebd47efb2e3554005829091ad94197a3d78168f7a678b41019`、`69aaefa00f33e5988192afab5bc29265b7db1e3d7e07fa361400e506e3e27ab5`、`445638ce8ca9d02c376b1eeeb01243d22f5adf82b118172e6e547b33115b327a`、`352b8ee92a0b316b5f096721db3918f79a299ec9080176b06d4f73089e45b8b0`。[性能报告](performance-report-2026-10-30.md#update-version-placement-cost-20261119)

<a id="joined-primary-key-target-20261119"></a>
## 2026-11-19 · 带来源表的更新和删除按整数主键找目标

用独立进程锁住一个和目标无关的真实堆页。目标在第一页，页内有 261 字节可用，写入一个新版本需 41 字节。被锁的第三页只含其他主键。旧版 `5f425db3` 在九个对照命令中都等待该页，释放锁后得到预期的结果。这一对照区分了找目标时的扫描和写入新版本时的空间查找。[锁页回归](../tests/integer_index_write_protocol_e2e_test.py)

来源读取也单独核对。对非空目标表，旧版在主键未命中时仍会计算来源查询。在受测语句中，来源调用序列两次，来源除零也会返回 `22012`。PostgreSQL 18.6 在这些未命中场景没有执行来源查询。项目把等值条件用于核实索引命中，未命中继续原来的扫描和来源处理。[PostgreSQL 索引扫描说明](https://www.postgresql.org/docs/18/using-explain.html)

修复版的五个已知键命中在无关页仍被锁住时完成。它们覆盖有符号整数、更新与删除，以及来源表为空时的零行结果。主键未命中、主键条件靠后和首个等值条件属于来源表时，仍等被锁的数据页释放。另有 14 个来源计算对照，核对了 `nextval`、空目标或空来源、来源抛错和数据修改 CTE。修复版保留了这些对照中项目原有的来源计算行为。

两个真实并发用例在等待期间把目标主键从 `1` 改为 `2`，并保留来源字段的匹配值。PostgreSQL 18.6 和项目修复版都返回 `UPDATE 0` 或 `DELETE 0`。正式回归还把受影响的记录提交后强制终止进程，再从原目录启动，核对已更新、已删除和已换主键的记录。

又用两个独立页锁控制了索引命中以后的并发顺序。无关目标页上锁时，跟踪确认语句已经到达被锁住的来源页，证明查找目标已经跳过该目标页。随后释放无关目标页并从另一连接提交主键修改，最后放开来源页。原 `UPDATE` 和 `DELETE` 都返回零行，已改键的行保持原值。这两次顺序测试的结果清单 SHA-256 为 `8c71acd47cb9c024c596673aebb069c7f4414099cdc9730a2b390e4c6e22df19`。

13 套协议测试和 8 套原生测试通过。受测程序 SHA-256 为 `a249d2270b83ea12a3dc4554cd5b4f1031b60ef835ba4938c99d5c844af7ba0c`。注册测试、隔离锁页和原生结果清单的 SHA-256 分别为 `ae06271a948e39c536489cd734f4a36a2c7bdca223ab5568675e163bd2db8f6e`、`f8405a905411080f578fc53a37eadbd4f8679e7d0578f2cef860e166642e0e34`、`f056711eae4ae05be6465e10c27933ab63c02bf76679f8794d6f228e0a27a8b5`。[性能测试](performance-report-2026-10-30.md#joined-primary-key-cost-20261119)

<a id="joined-row-writes-20261119"></a>
## 2026-11-19 · 带来源表的更新和删除遇到并发写入

PostgreSQL 18.6 在重查连接条件时，会将最新的目标记录与原查询已经选中的来源记录组合。第一条组合失效时，可以继续处理原查询中的其他组合。一条只在目标改变之后才匹配的来源记录不会被加入。来源表中的记录在等待期间被更新或删除时，重查仍用原来读到的来源值。[PostgreSQL 执行器说明](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/README)

用两个连接验证了上述区别。持锁连接改变目标主键和连接键。若新连接键只有一条原先不匹配的来源记录，`UPDATE` 和 `DELETE` 都影响零行。若第二条来源在原先就匹配，新记录仍可用它完成写入。测试也在持锁事务中替换已匹配的来源记录，验证更新的赋值和 `RETURNING` 是否保留原来源值。旧版 `430a69ec` 在受测的默认隔离级别冲突中返回 `40001`。[协议测试](../tests/update_delete_from_protocol_e2e_test.py)

正式回归在 PostgreSQL 18.6 和修复版各完成十次实际锁等待。核对命令标签、事务状态、结果列类型、修改前后的目标值和来源值。外连接补出的空值仍以 SQL `NULL` 返回。持锁事务回滚后沿用原值，`REPEATABLE READ` 和 `SERIALIZABLE` 的受测冲突返回 `40001`。向服务端发送 `SIGKILL` 并重新打开原目录后，目标与来源全量结果和原有及新主键的查询结果都一致。

补充的两行更新同时验证了目标值从 SQL `NULL` 改为 `20` 和从 `7` 改为 SQL `NULL` 的情况。等待者用新值计算，得到 `23` 和 `2`，且 `OLD` 保留相应的 SQL 值。执行器只为当前目标保留备用来源位置，并从同一次页读取复制字段与空值位图。

修复版程序 SHA-256 为 `225dabab85cf9b0a89172ece7c4840ccd8f39d05c257b4ccc58df466f3172500`。正式回归、两行空值对照和其他 12 套协议回归的结果清单 SHA-256 依次为 `74332238818cfc7305275efdb43c8cfebff4d9f0339f1dd320e64171541b1c59`、`c4b56ba84b98ddc74df80b126e23d14d32acf244365b57e8388dad33394fe5d0`、`d289244add7ee72d4c94d454648600aadbbe3c31f0e6916507255eec9cd025bb`。[性能测试](performance-report-2026-10-30.md#joined-row-write-cost-20261119)

9 套原生回归同时通过，覆盖来源绑定、`RETURNING`、外键动作、保存点以及更新和删除的日志写入故障。结果清单 SHA-256 为 `e79966fa64ba2bf2c62d77ce9a6548fc9b3178d5dca2d4427b37f35d9a6902b5`。

用构建的程序执行下面的用例。PostgreSQL 对照在专用测试库上用 `--reference18` 运行，连接设置与下节相同。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/update_delete_from_protocol_e2e_test.py
```

<a id="same-row-writes-20261119"></a>
## 2026-11-19 · 两个连接先后修改同一行

测试让第一个连接先写入并继续持有行锁。第二个连接发出写入语句，测试在看到实际的锁等待后，才让第一个连接提交或回滚。PostgreSQL 18.6 使用 `pg_blocking_pids()` 确认阻塞来源，项目测试从 `pg_locks` 检查等待和持锁记录。[协议测试](../tests/dml_lock_error_savepoint_protocol_e2e_test.py)

PostgreSQL 18.6 在默认隔离级别下使用最新记录重查 `WHERE`。提交 `v=20` 后，等待的 `SET v=v+1` 返回 `21`。主键和其他列不再满足条件时跳过该行，删除返回当前版本。先前写好两次再一起提交时，后来的语句可以继续找到最后一个版本。原写入回滚时沿用原值；在 `REPEATABLE READ` 或 `SERIALIZABLE` 下遇到已提交的并发写入时返回 `40001`。[PostgreSQL 隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html) · [PostgreSQL 18.6 的修改执行器](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c)

旧版 `2e81f67c` 在 11 种同一行的写入顺序中有 10 种返回 `58030`，仅持锁者整笔回滚的用例按预期返回。持锁者改主键或删除的用例中，旧版还会重新显示已经失效的旧记录。旧版先找行、后等待锁，等待结束后仍用原来找到的位置写入，和已经移动的索引条目冲突。

新版在拿到行锁后读取记录头，使用提交日志判断前一个写入是否提交。每次查找新版本都核对它是否由前一个版本记录的事务创建，并对新版本加锁。保留最初选中的候选范围，只对被改过的行重查谓词。没有并发修改的行无需额外查提交日志。

11 个注册用例全部通过。验证了有无显式事务、主键改变后仍满足或不再满足条件、普通列条件变化、删除当前版本、先前删除、隔离级别冲突、回滚和连续更新两次。核对命令标签、返回值和事务状态，并用逐行查询和逐主键查询比对最终值。实际向服务端发送 `SIGKILL` 并用原目录重新启动后，两种查询仍一致。

另外核对了 9 个场景，包括 `SERIALIZABLE` 下的更新、删除和不同记录的写入冲突，持锁者撤消第二次更新，结束显式事务后的默认隔离，`WITH UPDATE` 以及实际扩展协议的参数执行。当时 `UPDATE FROM` 和 `DELETE USING` 返回 `40001` 并保留已经提交的值，后续已补齐受测写法的重查。[带来源表的复测](#joined-row-writes-20261119)

精确候选在 14 套协议测试和 11 套原生测试中通过。原生测试还覆盖日志写入失败、外键动作、保存点、准备提交的事务，以及主键与次级索引保持同步。受测程序 SHA-256 为 `d3147c82d32d6034d6becfaa0d9a1ae0708c21c45ec3ea62064af270ff2845e6`。注册协议、补充协议和原生结果清单的 SHA-256 依次为 `fd8b05f38f29f72e711d6844eefb300a08f5c382794a06f4d7d6a5ebb7e0f201`、`df73b4028faacfbe31c045a880db41cc3101a6ab86fb53955efde5c0e1224ff9`、`a59020822f321bdee99132152b3ea4aa55487677fcce2dd3ab214149417ccbbf`。[性能报告](performance-report-2026-10-30.md#same-row-write-cost-20261119)

在仓库根目录可以用构建好的程序重跑注册用例。

```bash
DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 tests/dml_lock_error_savepoint_protocol_e2e_test.py
```

对照端使用同一测试加 `--reference`，通过 `PGREF_HOST`、`PGREF_PORT`、`PGREF_USER`、`PGREF_DATABASE` 和 `PGREF_PASSWORD` 指定 PostgreSQL 18.6 测试库。完整仓库回归和完整的 PostgreSQL 行锁行为待验证。

<a id="integer-primary-key-mutation-20261119"></a>
## 2026-11-19 · 按整数主键更新和删除

旧版在首次写入时就把事务标记为写入状态，常见主键等值更新和删除也因此读取整张表。在隔离测试中，命中的行位于第 1 页，旧版仍等待与目标无关的第 4 页解锁。新版保持原有事务写入标记，在确认当前快照可使用现行索引时，只把经过核对的索引命中交给原有写入流程。[整数主键协议测试](../tests/integer_index_write_protocol_e2e_test.py)

在真实 PostgreSQL 18.6 和项目新旧版上核对了同一组 50 条 SQL。覆盖三种带符号整数的边界值、命中与未命中、空值返回、主键和次级索引键修改、已有写入、保存点回滚以及旧快照。核对了命令标签、结果值、列类型、错误码和事务状态。对照按列序及类型比较，数据库各自分配的表编号单独记录。

新旧版各完成 156 条预检 SQL，每类操作后的堆文件、主键与次级索引文件逐字节一致。冷重启后的次级索引查询实际读取一行。六项原生回归通过，包括写入日志故障、回滚和重试。[性能报告](performance-report-2026-10-30.md#integer-primary-key-mutation-cost-20261119)

六项协议回归也通过。注册测试把目标行放在第 1 页，为新版记录预留 261 字节。新增记录需要 41 字节。锁住后面的满页时，正负主键更新及主键删除能够返回结果。未命中、旧快照、已写入的事务、范围、普通列和复合主键用例仍等待该页。回滚保留原主键，强制结束服务进程并重新打开原目录后，提交的更新和删除仍正确。[协议测试](../tests/integer_index_write_protocol_e2e_test.py)

本次主键优化验证时，同一行的并发写入仍返回 `58030`，随后观察连接在读回结果前关闭。后续版本已修复受测的普通更新和删除。[并发写入复测](#same-row-writes-20261119)

受测程序 SHA-256 为 `7d2b611d11457b4f53d60253668704eedadd6551b26f136ca941a30afc6f3e97`。完整回归套件待验证。

<a id="partition-analyze-vacuum-parallel-20261119"></a>
## 2026-11-19 · 分区表统计进度与并行清理选项

在真实 PostgreSQL 18.6 服务上，父表有两个含数据的分区和一个空分区。454 组协议交互确认父表编号在采样期间保持不变，当前分区编号和采样页数随扫描切换。`ANALYZE ONLY` 更新父表继承统计，普通 `ANALYZE` 还更新各分区的统计。另有 50 组协议交互核对清理参数，`VACUUM FULL` 拒绝正数 `PARALLEL`，允许 `PARALLEL 0`。有效的重复选项以最后一个为准。[PostgreSQL 采样实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/analyze.c) · [PostgreSQL 清理选项实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/vacuum.c)

项目旧版接受 `VACUUM (FULL, PARALLEL 1)`，在所测保留三行的表上将 24,576 字节的堆文件重写为 16,384 字节。新版拒绝时保留测试中的堆和长值文件。先指定正数再指定零时，长值文件仍可从 188,416 缩至 57,344 字节，主表保持 16,384 字节且逐字节一致，冷重启后读取的值全部一致。[清理参数协议测试](../tests/vacuum_relation_options_protocol_e2e_test.py)

分区原生用例用真实页锁控制扫描顺序。第一分区只有一页，第二分区为空，第三分区有多页。旧版在第一页锁处显示普通采样以及零个子表。新版依次报告已完成 0 个和 2 个分区，并从第三分区的第一页开始计数。取消操作以 `57014` 退出，清除进度行。完整读取仍得到 31 行。[分区原生测试](../tests/partition_test.cpp)

在单独的真实客户端对照中，两个版本读取同一个现有格式的三分区表。新版在第一个分区报告已完成 0/3 个分区、已读 1/20 页，到第三个分区时报告已完成 2/3 个分区、已读 0/59 页。旧版第二次观察仍显示普通采样、20/79 页和零个分区。两版成功或取消后都清除了进度行，仍可读出 3,200 行。这个旧格式样本的父表没有目录编号，`relid` 为 SQL `NULL`，当前分区编号为 `0`。

共通过六项原生回归和八项协议回归，包括重写后的 33 个冷恢复阶段。受测程序 SHA-256 为 `125a9ad6a69c821ce2807d01ccae19a24705c9a5dbfcffb94c6292d1e45b5fb9`。完整回归套件待验证。[性能报告](performance-report-2026-10-30.md#partition-analyze-observation-cost-20261119)

<a id="vacuum-full-placement-20261119"></a>
## 2026-11-19 · 重写表时减少取页

`VACUUM FULL` 用内存中的空位记录选择第一个能容纳该行的目标页。每个分区有自己的空位记录。写入前先设置行的新物理位置，然后只写入一次。[使用手册](MANUAL.md#分开清理主表和长值)

PostgreSQL 18.6 把堆重写的记录依次放进当前页，空间不足时批量写出该页。SQLite 将数据复制到临时数据库后替换原文件，DuckDB 通过检查点整理符合条件的已删除数据。[PostgreSQL 堆重写](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/rewriteheap.c) · [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) · [DuckDB 空间回收](https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/reclaiming_space)

- 原生测试保留了 14 行不同长度的记录，最后一行能放进两处空位。新旧版都把它从第 14 页移到第 1 页，保留同一槽位顺序。直接拦截取页接口测得，写入这 14 行时，新版访问 14 次目标页，旧版访问 92 次。两版的页校验和、行物理位置和重建后的主键均通过检查。[取页回归](../tests/vacuum_full_test.cpp)
- 模拟目标堆的第三次取页失败后，原始主表和主键文件逐字节恢复，可以继续读取。另有 33 个原生冷恢复阶段通过，包含长值存储、BRIN 和新旧列统计。[冷恢复回归](../tests/vacuum_full_cold_recovery_test.cpp)
- 独立检查从三个样本的原始堆页推导出 9,335 行应写入的页和槽。两版的实际结果都与计算一致，13 份重写后的堆、索引和长值文件逐字节相同。两版独立冷启动后，三个样本都实际使用重建的次级索引，返回正确的值。

共通过八项原生回归和五项协议回归。受测程序 SHA-256 为 `0ea3d92b534db10cfa2694aab115ae961d451142978255d5f23ad1c0ff6012dd`。完整回归套件待验证。[性能报告](performance-report-2026-10-30.md#vacuum-full-placement-cost-20261119)

<a id="maintenance-progress-views-20261119"></a>
## 2026-11-19 · 实时查看表维护进度

PostgreSQL 18.6 的参考服务完成了 471 组协议交互，独立复核比对列名、类型、计数和权限。普通清理实际进入扫表和清理索引阶段。分析采样读到 600 页。一次 FULL 扫描并写入了 4,500 行，只在重写进度视图中出现。在参考库中，无权查看详情的角色仍能看到进程号和数据库身份。三个命令在等待表锁时以及结束后没有进度行。[PostgreSQL 18.6 视图定义](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/system_views.sql) · [权限实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/pgstatfuncs.c#L235-L301)

项目协议测试用实际页锁暂停三个命令。每次暂停时保留四个数据页，已扫描一页。并行清理可报告其他工作线程完成的三页。另一连接通过简单和扩展协议读取 FULL 进度，校验了真实进程号、表编号、列类型及角色可见性。取消、锁超时、断开和正常完成后，进度行均清除。同名的查询内临时结果保持原有解析。三个手册查询也都通过。[协议回归](../tests/maintenance_progress_protocol_e2e_test.py)

正式测量前还观察了三个无人工暂停的维护命令。所见进度行的表编号与目录一致，命令完成后视图为空。受测程序 SHA-256 为 `5d7b08aa17927b85915b12034b1a7c025aa5823d9e979367b8938d997dbb276f`。[性能报告](performance-report-2026-10-30.md#maintenance-progress-views-cost-20261119)

七项协议回归及三项原生回归通过。原生回归覆盖 33 个冷恢复阶段、并行清理和页锁。较广的协议脚本在对照版和第一版候选中都因既有 `search_path` 用例失败。它预期错误码 `22023`，两版实际都返回 `42601`。完整回归套件待验证。

SQLite 通过连接级回调报告虚拟机指令进度。DuckDB 的连接级接口提供处理行数和百分比。[SQLite 进度回调](https://www.sqlite.org/c3ref/progress_handler.html) · [DuckDB 查询进度](https://duckdb.org/docs/current/clients/c/connect#duckdb_query_progress)

<a id="vacuum-target-columns-20261119"></a>
## 2026-11-19 · 只更新指定列的统计

分析阶段按表绑定列名，再读取并汇总指定列的数据。未选列继续使用各自上次分析的行数。表重写提交前会为既有统计记录新旧两套表文件的身份和表定义摘要。重启恢复决定哪组表文件生效，两种身份都使用同一份统计值。[使用示例](MANUAL.md#只更新指定列的统计)

- PostgreSQL 18.6 完成两组共 111 次协议交互。已核对指定列、多表、带引号的名字、重复或缺失列、保留其他列统计和空表。参考库中，指定列更新后，所测等值查询的行数估算从 1 变为 540，实际返回 540 行。后续列名无效时，已完成的前一张表分析或当前表重写会保留。[PostgreSQL 分析实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/analyze.c)
- 项目协议测试用两次重写和两次冷启动核对指定列、其余列和实际查询结果。无效列的 FULL 样本实际从 57,344 缩至 16,384 字节，旧统计仍可读。另测显式事务回滚以及表行数从 80 增至 160 后的旧统计回退，未选列仍使用原先 80 行的统计。[协议回归](../tests/legacy_forced_analyze_protocol_e2e_test.py)
- 原生恢复测试在统计文件目录同步后、事务提交前终止进程，恢复旧表与索引。另一场景在事务提交、清理恢复记录之前终止进程，保留新表与索引。各两次冷启动都读回原样的统计文件内容和正确的剩余行。读取测试同时覆盖两个统计文件版本。[恢复回归](../tests/vacuum_full_cold_recovery_test.cpp) · [统计文件测试](../tests/analyzed_statistics_snapshot_test.cpp)

七项协议回归、572 项统计文件检查、33 个原生恢复阶段和 13 条手册命令通过。持有同一数据库的独占事务时，原生分析返回未完成，统计文件保持原样。受测程序 SHA-256 为 `992ef052e5031af62ec2d59560dbb60003f719d3f25e2c6520570eb6f8e08de7`。完整回归套件待验证。[性能报告](performance-report-2026-10-30.md#vacuum-target-columns-cost-20261119)

SQLite 的 `ANALYZE` 可以指定库、表或索引。DuckDB 的 `ANALYZE` 重算供连接顺序使用的表统计。[SQLite ANALYZE](https://www.sqlite.org/lang_analyze.html) · [DuckDB ANALYZE](https://duckdb.org/docs/current/sql/statements/analyze)

<a id="vacuum-combined-full-20261119"></a>
## 2026-11-19 · 默认重写同时整理主表和长值

新版在重写主表时记录保留行引用的长值编号，随后只把仍在使用的值复制到新的数据文件。主表、长值文件、索引和配套的加密文件共享一次提交与恢复记录。[使用示例](MANUAL.md#分开清理主表和长值)

- 协议测试用默认 `VACUUM FULL` 将主表从 57,344 缩至 16,384 字节，长值文件从 188,416 缩至 57,344 字节。收到完成消息后立刻终止服务，重启后逐字检查保留值和主键查找。只重写长值的命令也继续通过。[协议测试](../tests/vacuum_relation_options_protocol_e2e_test.py)
- 原生恢复测试通过全部 27 个子进程阶段。两项新增场景都在新主表、新 BRIN 索引和新长值数据文件就位后触发。一项让长值索引替换返回 `EIO`，另一项在同一处用 `SIGKILL` 结束进程。每项经过两次独立冷启动，均恢复原始文件、加密配套文件、索引和行内容。普通长值清理的物理引用测试通过 16 组场景、182 项检查。[恢复测试](../tests/vacuum_full_cold_recovery_test.cpp) · [物理引用测试](../tests/vacuum_toast_physical_reference_test.cpp)
- PostgreSQL 18.6 参考服务完成 217 组协议交互。项目新版与参考服务在八项共同检查上取得相同的结果，核对了保留行、按键查找和已删除的键。新版冷启动后实际使用重建的次级索引读回长文本。两边均观察到主表和长值文件缩小，物理尺寸各自记录。SQLite 通过重建整个数据库文件腾出空间，DuckDB 通过检查点回收符合条件的已删除空间。[PostgreSQL 重写实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/cluster.c) · [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) · [DuckDB 空间回收](https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/reclaiming_space) · [性能报告](performance-report-2026-10-30.md#vacuum-combined-full-cost-20261119)

合计通过八项原生回归、四项协议回归和十一条手册命令。相邻测试覆盖主表重写、旧快照、并行清理、锁、统计更新和 BRIN 查询。受测程序 SHA-256 为 `cc9dcba1f6482a436a2c5d75595e2311352771c6dc794ca1d310767413e72d8a`。完整回归套件和跨越该重写的时间点恢复待验证。

<a id="vacuum-toast-full-20261118"></a>
## 2026-11-18 · 只重写长值文件

`VACUUM (FULL, PROCESS_MAIN FALSE)` 在排他维护期间检查主表引用。确认记录在当前视图中不可见且事务状态已经确定后，才跳过相应的引用。仍被使用的长值按原编号复制，新索引指向复制后的数据位置。重写只替换长值堆、索引和各自的配套文件，一次提交决定整组保留或恢复。[使用示例](MANUAL.md#分开清理主表和长值)

PostgreSQL 18.6 对照样本有 160 个 6,144 字节的长值。删除其中 156 个后，独立长值重写将数据文件从 1,310,720 字节缩至 32,768 字节，索引从 32,768 字节缩至 16,384 字节。主表和主键文件逐字节一致。相同样本上的普通长值清理保留数据文件长度。SQLite 的 `VACUUM` 重建整个数据库文件，DuckDB 通过检查点整理符合条件的已删除数据。[PostgreSQL 维护实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/vacuum.c) · [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) · [DuckDB 空间回收](https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/reclaiming_space)

- 本项目在同样删除 156 行后，主表仍有 160 个物理行槽。只重写长值使数据文件从 663,552 缩至 24,576 字节，索引从 28,672 缩至 8,192 字节。主表和主键文件逐字节一致，4 个保留长值和 2 个新插入长值均原样读回。8 条共同操作与 PostgreSQL 18.6 的结果和错误码一致。总共 102 条语法与协议对照中，100 条一致，差异来自带列清单的两条 `VACUUM`。[性能报告](performance-report-2026-10-30.md#vacuum-toast-full-cost-20261118)
- 协议回归另测实际删除后的长值空间、没有长值文件的定长表和只有短文本的表。收到命令完成消息后立即用 `SIGKILL` 结束进程，首次冷启动读回相同值，并能写入新的长值。[协议回归](../tests/vacuum_relation_options_protocol_e2e_test.py)
- 原生故障回归在新数据文件已就位时模拟索引替换返回 `EIO`，并分别在数据文件替换后、索引文件替换后用 `SIGKILL` 结束进程。六次重新打开恢复了原始数据、索引及对应的加密文件，主表、长值编号和内容保持一致。共 21 个子进程阶段通过，另有五项原生回归、三项相邻协议回归和十条手册命令通过。完整回归套件待验证。受测程序 SHA-256 为 `b708ea44cf49d455c6bf5aad8698f3f96912a17890612c2c1c0736ff561b000c`。[恢复回归](../tests/vacuum_full_cold_recovery_test.cpp)

<a id="vacuum-process-options-20261118"></a>
## 2026-11-18 · 分开清理主表和长值

普通 `VACUUM` 默认清理两种文件。新的选项可关闭任一阶段，`ANALYZE` 的统计收集仍独立运行。只清理长值时，同库有活跃事务会延后回收。实际检查文件时，发现一侧文件缺失会返回 `58030`。原本没有长值文件的定长表仍可正常处理。[使用示例](MANUAL.md#分开清理主表和长值)

PostgreSQL 18.6 的两组参考测试核对了 204 组协议消息。主表和长值附表的维护计数可独立变化。特别是 `FULL, PROCESS_MAIN FALSE` 只重写长值附表，`FULL, PROCESS_TOAST FALSE` 报 `0A000`。SQLite 的 `VACUUM` 重建数据库文件，DuckDB 通过检查点回收一部分已删除数据占用的空间。[PostgreSQL 清理实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/vacuum.c) · [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) · [DuckDB 空间回收](https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/reclaiming_space)

- 真实协议回归在同一张表同时准备了主表空闲空间和孤立长值。分别执行主表清理、长值清理和两者一起清理，检查主表可用空间、长值数据块和索引文件。单独清理时，跳过的文件保持逐字节一致。两个阶段都关闭只更新统计时，主表和长值文件保持一致。[协议与磁盘回归](../tests/vacuum_relation_options_protocol_e2e_test.py)
- 已经读取旧长值的可重复读事务继续读到原值。另测不含长值文件的定长表，以及单独缺失长值索引的表。重新打开同一数据目录后，保留的长值和清理后的文件与关闭前一致。
- 102 次命令与 PostgreSQL 18.6 比对消息类型、命令标签、事务状态和 SQLSTATE，共 89 次一致。其余 13 次涉及长值单独重写和带列清单的 `VACUUM`。六项 C++ 回归、三项协议回归及九条手册命令均通过，其中包含现有的 `ANALYZE = true` 写法。完整回归套件待验证。受测程序 SHA-256 为 `7e987e0b59234aae202aaa0065896ad8f2028530df8e1fcc037ed036f9efd3b2`。[性能报告](performance-report-2026-10-30.md#vacuum-process-options-cost-20261118)

<a id="vacuum-empty-toast-20261118"></a>
## 2026-11-18 · 清理表时跳过无用的扫描

普通 `VACUUM` 会先清理主表，然后检查单独存放的长值。新版本在第二步先确认长值文件是否有数据页。两份文件齐全且长值文件只有文件头时，直接核对索引，无需再读取主表。存在长值时，仍会检查主表和分区的所有物理行，确认哪些值可回收。[使用示例](MANUAL.md#清理表占用的空间)

PostgreSQL 18.6 根据表目录中的长值附表标识决定是否另行清理。SQLite 把放不下的数据连到溢出页。DuckDB 的 `VACUUM` 主要更新部分统计信息，删除后的空间回收由检查点处理。[PostgreSQL 清理实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/vacuum.c) · [SQLite 溢出页](https://sqlite.org/fileformat2.html#cell_payload_overflow_pages) · [DuckDB VACUUM](https://duckdb.org/docs/stable/sql/statements/vacuum) · [DuckDB CHECKPOINT](https://duckdb.org/docs/stable/sql/statements/checkpoint)

- 回归捕获实际主表页读取。针对不存在长值文件的定长表，以及长值文件只有文件头的短文本表，两种情况都由读取 1 页降至 0 页。整数、短文本、空字符串和 SQL `NULL` 原样读回。旧版只有这两项取页断言失败。[物理读取回归](../tests/vacuum_toast_physical_reference_test.cpp)

- 真正写有长值的 16 个既有用例继续通过。普通表和分区表都只回收失去引用的值，保留仍被引用的字节。历史快照、并行清理和页锁的相邻回归包含在本次验证中。[快照回归](../tests/vacuum_toast_test.cpp) · [并行清理回归](../tests/parallel_vacuum_test.cpp)

- 六项 C++ 回归全部通过。新旧版本执行手册示例并清理实际存有长值的表。在 `VACUUM` 返回后各用 `SIGKILL` 结束进程，重新打开同一数据目录，读取并再次清理。两版 16 组命令和回复逐字节一致。初次和重启后的结果都保留有效行和 `NULL`，已删行未出现。另有 65 组协议操作与 PostgreSQL 18.6 对照。完整回归套件待验证。受测程序 SHA-256 为 `1dcf8e2bad29c4fa7d5f69ffc4fd45d58f1aa7db82327114148833e5a4356fb7`。[性能报告](performance-report-2026-10-30.md#vacuum-empty-toast-cost-20261118)

<a id="brin-vacuum-full-generation-20261118"></a>
## 2026-11-18 · 整理表后可立即使用范围索引

`VACUUM FULL` 会重写表。旧版先重建 BRIN，再保存新表标识，导致查询发现索引与表不匹配。新版保存新表标识后重建 BRIN，提交前继续持有表锁和回滚所需文件。[使用示例](MANUAL.md#重写表后的-brin-查询)

PostgreSQL 18.6 更换表文件后重建索引。SQLite 的 `VACUUM` 重建整个数据库文件。DuckDB 使用数据块的最小值和最大值跳过不符合条件的区块，与 BRIN 的范围过滤原理类似。[PostgreSQL 表重写](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/cluster.c) · [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) · [DuckDB 范围过滤](https://duckdb.org/docs/stable/guides/performance/indexing)

- BRIN 维护测试执行 42 条 SQL，检查 12 份真实索引文件和 4 份执行计划。38 条非 `EXPLAIN` 回复与旧版逐字节一致。两份重写后的索引文件改为记录新表标识和表定义，其余十份逐字节一致。首次重写后的范围查询依然返回 8 行，扫描行数从 767 降至 24。另一张表连续重写两次，每次查询从扫描 319 行降至 22 行，返回的 6 行相同。[BRIN 维护测试](../tests/brin_maintenance_options_protocol_e2e_test.py)
- 故障测试在新表定义已写入后让索引文件替换返回 `EIO`，并另测索引文件替换成功后、提交前用 `SIGKILL` 结束进程。两种情形都恢复旧表定义、旧索引的原始字节及原有查询结果。分别用两个新进程再次打开数据，恢复后的索引都可用。旧版通过原有冷启动用例，但无法到达新增测试要求的发布顺序。[冷启动恢复测试](../tests/vacuum_full_cold_recovery_test.cpp)
- 六项 C++ 回归、四项相邻协议测试及手册示例均通过。另有 42 条共同操作与 PostgreSQL 18.6 对照，并对 27 条性能测试准备和读取操作再次核对结果。完整回归套件待验证。受测程序 SHA-256 为 `e7593c3f28d68c3236d03390ff3dc4b5f656ffaca4d0d96b2262e52fe49e0e9e`。[性能报告](performance-report-2026-10-30.md#brin-vacuum-full-generation-cost-20261118)

<a id="specialized-index-discovery-20261118"></a>
## 2026-11-18 · 写入时减少重复的索引查找

PostgreSQL 用关系缓存复用从系统目录取得的索引清单。SQLite 从表定义中的索引链表生成打开索引的指令。DuckDB 的文档将维护 ART 索引列为写入额外成本。本项目的这五类索引仍通过磁盘文件查找，因此把重复遍历合并成一次。[PostgreSQL 关系缓存](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/relcache.c) · [SQLite 插入实现](https://raw.githubusercontent.com/sqlite/sqlite/master/src/insert.c) · [DuckDB 索引维护](https://duckdb.org/docs/stable/guides/performance/indexing)

全文、GIN、GiST、SP-GiST 和 BRIN 共用一次目录遍历。插入、更新和删除前仍根据索引文件和已有失效标记决定是否发布失效状态。重建按原先的类型顺序处理。已有索引定义、表空间位置和文件格式继续使用。加列、删列、截断表和 `VACUUM FULL` 在改写前也共用同一份文件清单。目录读取错误沿原路径返回。[使用示例](MANUAL.md#写入后的索引维护)

- 新增原生回归在基线和新版上的完整输出逐字节一致。覆盖同目录中其他表的文件、大小写不同的扩展名、备份文件、目录和空列名。无法取得目录项状态时，写入在添加表行前失败。全部五类实际索引文件随提交更新，回滚保留原值。[索引写入回归](../tests/specialized_index_dml_test.cpp)
- 新旧版本与 PostgreSQL 18.6 的维护和恢复对照共核对 122 组请求与回复，其中 40 组共同操作同时通过。项目版检查了五类索引的实际文件和失效标记。强制结束进程后，新进程恢复出已提交的值。加列、删列、`VACUUM FULL` 和截断后重新插入也通过所测文件和行检查。
- 七项 C++ 回归、四项相邻协议测试及手册示例通过。另有一项 BRIN 测试在精确基线和新版均退出 1。两版都在 `VACUUM FULL` 后的第一次窄范围查询使用普通扫描，后续三个用例使用范围摘要。两版 38 组非 `EXPLAIN` 回复及 12 份实际 BRIN 文件逐字节一致，四份计划去掉计时字段后相同。完整回归套件待验证。最终程序 SHA-256 为 `55f726cc3b1b595630d0656e24e8a3171f477d837587b02a90b5ce3f29dd8476`。[BRIN 维护检查](../tests/brin_maintenance_options_protocol_e2e_test.py)

<a id="presorted-integer-primary-key-page-20261118"></a>
## 2026-11-18 · 保留整数主键页的已有顺序

PostgreSQL 和 SQLite 可以用符合 `ORDER BY` 的有序索引省去独立排序。DuckDB 用 `TopN` 减少带 `LIMIT` 的排序工作。本项目在实际取得已经有序的整数主键页后，复用该顺序。[PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 按索引排序](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB TopN](https://duckdb.org/2024/11/14/optimizers#topn-optimizer)

排序节点在首次取行后检查数据源实际打开了哪条路径，并核对绑定的表、列和方向。普通条件筛选保留相对顺序。经过校验的旧索引数字前缀也可交付有序结果。表达式排序、旧快照或索引不可用而回退到表扫描时，按原方式排序。`TypedSort` 仍负责逐行解码和求值，复用顺序时报告 `presortedInput` 和 `spilled`。[使用示例](MANUAL.md#查看分页是否复用索引顺序)

达到排序内存预算后，已排序的批次按同一顺序写入一个临时文件。读取沿用已有的行编码和完整性检查，只读下游需要的行。原有的 `OFFSET` 求值顺序和错误位置保留。[性能报告](performance-report-2026-10-30.md#presorted-integer-primary-key-page-cost-20261118)

- 新增协议回归覆盖升序、降序、别名、序号，以及大于 `2^53` 的相邻主键。验证序列会为 `OFFSET` 跳过的结果行求值，依赖表行的排序转换错误仍返回 `22P02`。24 组功能回复与项目基线逐字节一致，其中 23 组规范化关系编号后与 PostgreSQL 18.6 一致。余下一组的错误代码相同，字段描述帧仍有既有差异。[协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)
- 重新绑定同一条查询覆盖成功取页、空页、可串行化事务改用表扫描、再次成功取页及空参数。一个实际的关联 `ANY` 子查询复用同一计划，在三次重新绑定中按主键顺序交付六行。另核对全新与旧库的 325 组请求和回复及 64 次执行路径。`0xC552` 旧库打开后保持索引字节，成功读取的无条件分页仍可沿用其数值顺序。旧快照与正在写入的会话照常排序。实际强制结束进程后，已提交行可继续查询，需要重建时生成 `0xC553`。
- 实际跟踪临时文件创建、读写和退出时的清理。五项 C++ 回归、六项相邻协议测试和手册示例通过。排序组件的 20 项检查中，新增三项验证有序页不触发比较、超宽数据使用一个临时文件、损坏的临时文件头报 `58030` 后清理。完整回归套件待验证。最终程序的 SHA-256 为 `f0cd56c2b5278c4b44c88370d74d9e06855f4e536c551d77b5ac3a269f7d4c48`。[排序组件回归](../tests/bounded_sort_runs_test.cpp)

<a id="integer-primary-key-null-filter-20261118"></a>
## 2026-11-18 · 翻页时筛选空值

PostgreSQL 的有序索引扫描能用索引限制范围，再逐行筛选，取够 `LIMIT` 所需记录就停止。SQLite 也能沿索引的排序顺序读取，同时应用查询条件。DuckDB 用筛选下推与 `TopN` 减少进入排序的记录。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 查询计划](https://www.sqlite.org/queryplanner.html) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers)

项目沿有序的单列整数主键读取。可以独立使用 `IS NULL` 或 `IS NOT NULL`，也可以用 `AND` 与同一主键的范围条件或其他直接判空条件组合。目标和同表的其他列限于普通有符号整数、布尔或文本类型。NULL、空字符串、布尔假分别处理。`OFFSET` 从通过筛选的记录中跳过指定数量。原有的筛选、排序和输出计算仍会处理选出的记录。[手册示例](MANUAL.md#翻页时跳过空值)

读取过程中使用同一事务快照。检查过的表记录按存储的 NULL 标记筛选，索引分批继续读取，直到取够或确认范围结束。每批与上一批重叠一个索引键，用于核对跨批次的叶页链接。`heapRowsFetched` 含被筛掉的全部表行，`indexNullFilter` 表示实际使用该路径。旧格式索引、旧快照、超出读取预算、数组和域等复杂列、生成列以及带函数或计算的筛选沿用原查询计划。沿用现有磁盘格式。[性能报告](performance-report-2026-10-30.md#integer-primary-key-null-filter-cost-20261118)

- 六组新增分页分别读取 22、4、25、4、5 和 80 行，最后一组超过首批索引读取量。覆盖空字符串、布尔假、符合条件的记录不足一页和 `OFFSET` 后无结果。复杂条件、生成列、域与数组继续走普通路径。25 组功能请求与回复和 `26bd4e47` 逐字节一致，其中 24 组的行与字段描述经关系编号映射后也与 PostgreSQL 18.6 一致。余下一组两者都返回 `22P02`，PostgreSQL 在错误前会先发送字段描述，本项目仍沿用已有行为。[普通排序协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)
- 900 行的稀疏数据分别在升序、降序和无匹配时读取 438、773 和 11 行。把 `work_mem` 降到 64 KiB 后，降序用例改用普通扫描读取 900 行，结果和已有索引统计保持正确。另一张表的 1,024 行全部不符合条件，沿索引逐行检查后返回零行。序列测试确认，只有通过筛选的行会调用 `nextval`，也包括 `OFFSET` 跳过的行。
- 新库和旧库的事务及恢复检查共核对 521 组请求与回复和 108 次执行路径观测。旧事务在其他连接提交后仍能读到原先匹配的行，新事务看到更新后的空值。旧索引正常打开时内容一致。实际强制结束服务进程后，重启保留已提交记录并清理未提交写入，需要重建时按现有规则生成 `0xC553`。另有五项 C++ 回归、五项相邻协议测试和手册 SQL 示例通过。完整回归套件待验证。最终程序的 SHA-256 为 `461917e6536ac3f30e2bdc6eba2570bd0774a25f6d3820f1d43281b2b33c0a53`。

<a id="prepared-integer-primary-key-range-20261118"></a>
## 2026-11-18 · 同一条查询用不同的整数主键翻页

PostgreSQL 的 `PREPARE` 支持每次用不同参数执行，也区分可按实参选择的计划和通用计划。SQLite 的翻页示例用参数传入上一页的最后一个键。DuckDB 同样允许应用保留已准备的语句，每次重新绑定参数。[PostgreSQL PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html) · [SQLite 翻页示例](https://www.sqlite.org/rowvalue.html#scrolling_window_queries) · [DuckDB 参数绑定](https://duckdb.org/docs/api/c/prepared)

在默认表空间的普通单列有符号整数主键上，`PREPARE` 后的每次 `EXECUTE` 和网络客户端每次绑定的非空整数都可以确定本次索引起点或终点。支持 `smallint`、`integer` 和 `bigint`，也接受已验证的内置整数常量转换。查询仍使用原有筛选、排序和输出计算。空参数、小数、含列引用或函数的转换、额外筛选条件和不符合索引可见性条件的查询保持原有执行方式。磁盘格式沿用 `0xC553`。[使用示例](MANUAL.md#重复执行带参数的分页)

- 扩展[普通排序协议测试](../tests/ordinary_scalar_order_protocol_e2e_test.py)。同一条语句反复绑定不同值，覆盖三种整数宽度的文本和二进制参数、上下界、反写比较、极大和极小值、空值、非法整数，以及跳过记录时的序列调用。39 组回复与基线逐字节相同，规范化用例中的关系编号后，与 PostgreSQL 18.6 的行、字段描述和协议消息一致。网络测试中的两次实际范围分页从各读 7 行降至 3 行和 2 行，小数条件仍读 7 行。
- 另用真正的 SQL `PREPARE/EXECUTE` 检查三个整数实参。实际读取 4、2、4 行，基线每次读 10 行。序列参数只求值一次，`EXPLAIN` 不执行带副作用的表达式。两个交错执行的查询各用自己的边界，暂停后继续读取也未再次扫描。独立复核新旧和 PostgreSQL 共 195 组请求与回复。
- 新数据库和由 `0xC552` 数据目录打开的场景各完成 196 项协议检查和 28 项普通 SQL 检查。正常打开保留旧索引的字节，恢复需要重建时沿用现有格式规则。实际强制结束进程后重启，已提交的记录仍可查询。两个会话交错读写时，旧事务快照和正写入的会话回到普通扫描，新快照恢复范围读取。另有五项 C++ 回归、四项相邻协议测试和本节手册示例通过。
- PostgreSQL 对照仍有已有差异。客户端未声明参数类型时，本项目的语句描述可能保留 OID 0，二进制绑定返回 `0A000`，非法文本在执行时才报错。暂停后恢复的查询返回相同行，但测试中的完成标签为 `SELECT 3`，PostgreSQL 18.6 为 `SELECT 2`。完整回归套件待验证。最终程序 SHA-256 为 `fc24f96a672692a25f8755651044f5bdeefa422ca1f2c7ce820238b571f8a792`。[性能报告](performance-report-2026-10-30.md#prepared-integer-primary-key-range-cost-20261118)

<a id="integer-primary-key-range-20261118"></a>
## 2026-11-18 · 从上页主键继续读取

PostgreSQL 的 B 树能用整数范围限制扫描起点和终点，也能按查询顺序交付记录。SQLite 的翻页示例把上一页最后一个键写入 `WHERE` 后再查下一页。DuckDB 则可用每批数据的最小值和最大值跳过与条件无关的记录组。[PostgreSQL B 树](https://www.postgresql.org/docs/18/indexes-types.html#INDEXES-TYPES-BTREE) · [SQLite 翻页示例](https://www.sqlite.org/rowvalue.html#scrolling_window_queries) · [DuckDB 选择性读取](https://duckdb.org/2025/05/14/sorting-for-fast-selective-queries)

项目复用有序整数主键索引。符合条件时，它按上下界选择子节点，到达叶页后定位起始键，顺向或反向取到当前页结束。条件只接受同一主键与整数字面量的 `<`、`<=`、`>` 和 `>=` 比较，可用 `AND` 组合。返回前仍执行原来的筛选。旧索引、旧事务快照、参数、其他字段条件和非整数条件保持原查询路径。该改动使用已有的 `0xC553` 格式。[使用示例](MANUAL.md#从上页主键继续读取)

- 直接测试 B+ 树的 678 个范围。在 18,002 条记录的树中覆盖两种方向、正负整数边界、已删空的叶页、访问预算耗尽和叶页链接异常。遍历全树访问 261 个节点，测试中的窄范围最多访问八个节点。
- 普通 SQL 的独立检查通过 93 项，旧十进制索引打开场景也通过 93 项。合并 PostgreSQL 18.6 和基线，共核对 467 组请求与回复及 2,066 个回复帧，其中 60 条普通语句的结果一致。升降序跨叶页各读取 152 行、访问四个节点。严格极端条件和矛盾区间返回零行。两个会话交错读写时，旧快照继续扫描原表，当前查询恢复后使用范围读取。
- 用旧程序生成并关闭的 `0xC552` 文件由新版直接打开，文件内容一致，条件分页继续走原路径。两组项目进程均在尚有未提交写入时收到 `SIGKILL` 并实际退出 `-9`。新进程打开原数据目录后，已提交行可见，未提交行消失，可以继续写入。需要重建索引的恢复场景按现有创建规则生成 `0xC553`。
- 11 条支持的普通 `SELECT` 分别与 `EXPLAIN ANALYZE` 核对，实际表统计都记录索引读取。六种不符合条件的查询和四次带参数的重复执行继续记录普通扫描。两次复用带固定字面量的预编译语句仍走范围读取。独立核对 295 组请求与回复，其中 31 个普通及扩展协议操作在 PostgreSQL 18.6、新版和基线上返回相同的行、完成标记、事务状态和所核对的字段类型。
- 八项 C++ 回归、五项协议测试和手册示例通过。[普通排序协议测试](../tests/ordinary_scalar_order_protocol_e2e_test.py)新增范围、反写条件、页末、空区间和被 `OFFSET` 跳过的表达式求值检查。最终程序 SHA-256 为 `016c6d8ee4a3556fd29069f22f9a93b77661750547757cfa17a9f20f7de11c56`。完整回归套件待验证。[性能报告](performance-report-2026-10-30.md#integer-primary-key-range-cost-20261118)

<a id="signed-primary-key-prefix-20261118"></a>
## 2026-11-18 · 整数主键索引取够就停

PostgreSQL 的 B 树可以按索引顺序向两个方向读，凑够 `LIMIT` 所需记录即可返回。SQLite 也支持按索引顺序读取，覆盖索引可以省去读表。DuckDB 在部分 `ORDER BY … LIMIT` 查询中只保留排名靠前的候选。[PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 索引排序](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB TopN](https://duckdb.org/2024/11/14/optimizers#topn-optimizer)

默认表空间的普通单列整数主键索引在创建或重建时使用新格式。它把有符号整数变成按数值排列的等宽键。分页从所需方向进入 B+ 树，取到前 `OFFSET + LIMIT` 个键就停止。检查访问到的节点、分隔键、叶页链接和表行，结果仍通过已有的排序和输出求值步骤。已有的十进制索引仍用原分页方法，直到重建该索引。旧快照、正在写入、外部表空间等条件继续走普通读取路径。[格式与部署](PACKAGING.md#整数主键索引格式)

- 新建数据库通过 93 项检查，覆盖三种整数宽度、正负数、`bigint` 边界、更新主键和 NULL、重复查询、回滚与崩溃恢复。旧库升级场景通过 123 项。用旧程序写入并正常关闭，换新版打开后读写原有 `0xC552` 文件，再用 `REINDEX TABLE` 重建为 `0xC553`。在尚有未提交写入时中断进程，重启后保留已提交行，撤销未提交行。两组最终数据目录都通过离线校验。含 PostgreSQL 18.6 与基线的独立审计共核对 404 组请求与回复及 1,933 个回复帧。
- 384 行用例用 `LIMIT 3 OFFSET 289` 测试跨叶页读取。升序和降序均从索引取得 292 个候选键，各访问五个节点，并与 PostgreSQL 结果相同。小数或超出整数范围的等值查询按 PostgreSQL 的行为返回空结果。无法转换的文本仍报 `22P02`。外键、更新与删除级联和保存点回滚的独立对照核对 187 个回复帧。
- 对已提交的 `ALTER TABLE … ADD PRIMARY KEY`，在成功回复后立即用 `SIGKILL` 中断进程。基线和修复前候选重启后，按主键查找报 `XX001`。最终版在返回成功前同步索引及其目录。同一数据目录由新进程打开，按主键查到 `2, b`，分页返回 `-10, a` 和 `2, b`，重复键插入仍报 `23505`。另用直接打开索引文件的 C++ 用例确认，返回成功时索引已经落盘。
- 九项 C++ 和六项协议回归通过，覆盖 B+ 树结构、并发、整数写入、冲突处理、离线校验、重建、物理恢复和未记录表。重建恢复用例覆盖八次冷启动和五次主动中断。直接添加主键及事务内清空表回滚的 12 条 SQL 也通过。最终程序 SHA-256 为 `5c769b7edae9143de4ce1cf2a726514f0fa18972c8846b5312f90dc24d83bee9`。完整回归套件待验证。[性能报告](performance-report-2026-10-30.md#signed-primary-key-prefix-cost-20261118)

<a id="integer-primary-key-page-20261118"></a>
## 2026-11-18 · 在旧索引上减少整数主键分页的表行读取

PostgreSQL 可以顺向或反向读数值有序的 B 树，取得所需行后停止。SQLite 也能按索引顺序取表行，覆盖索引可直接交付结果。DuckDB 可将 `ORDER BY` 和 `LIMIT` 合并成只保留前几行的操作，它的 ART 索引用于部分等值条件。[PostgreSQL 索引顺序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 按索引排序](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers) · [DuckDB 索引](https://duckdb.org/docs/current/guides/performance/indexing)

该批的整数索引键以十进制字节保存，需要遍历索引并按数值选择候选。B+ 树读取同时检查子节点和叶链，限制访问的节点数和收集的键数。随后只读取分页需要的表行，从同一张加锁的页取得行数据和空值标记，再取出外置的长值。原有排序、计算输出和分页步骤负责交付结果。读取方需要能证明索引对应当前可见数据。旧快照、活动事务、外部表空间、空索引和超出预算的索引使用原扫描。可以继续读取原有磁盘格式。

- PostgreSQL 18.6 通过 77 项分页和事务检查，基线与新版各通过 76 项，另有一项 PostgreSQL 版本查询。独立核对三版的 229 组请求与回复及 1,069 个回复帧。实际比较 48 条普通 SQL 的行、类型、命令完成标记与事务状态。覆盖三种整数类型的边界值、排序别名和序号、空字符串、NULL、数组，以及 24,576 字节的长值。两个会话交错提交、更新主键、删除、插入和回滚时，旧的可重复读快照与写入中的会话都使用原扫描。
- 16 项独立用例比较被 `OFFSET` 跳过的表达式、`LIMIT 0` 和错误位置。三版共核对 168 个回复帧。另有 7 项二进制协议检查，通过同一个已解析语句重新绑定参数，并在两次执行之间提交主键和 NULL 的更新。新版的返回值与 PostgreSQL 一致。
- 表空间检查在 PostgreSQL 上通过 24 项，在项目版上通过 23 项。五项查询的完整结果回复一致。隐式和显式默认表空间都检查八个键并读取三行。确认文件确实在外部表空间后，检查到该表走普通扫描并读八行。新空表和删除后为空的表都走普通扫描并读零行。
- PostgreSQL 的正常回滚和重启通过 25 项。新旧项目版各通过 23 项。私有项目进程在事务尚未提交时收到 `SIGKILL` 并以 `-9` 退出。两个版本各自用不同 PID 打开原数据目录，保留已提交的主键更新、删除和插入，丢弃未提交的改动，仍能提交新写入。独立核对 240 个回复帧。
- [注册协议回归](../tests/ordinary_scalar_order_protocol_e2e_test.py)新增六项查询和两项实际计划检查。B+ 树结构、锁、快照、空值和排序的十二个 C++ 测试入口均通过。稀疏索引用例插入 4,096 个键，再删除中间 4,094 个，验证预算小时可以停止、充足时能读回两个保留键。另有三组原有协议测试通过，覆盖读快照、表扫描表达式和排序溢写。运行了手册中的三条 SQL，按预期返回 `-2, b` 和 `2, NULL`。
- 最终程序由 GCC 13.3、C++17、CMake 和 `-O2` 构建，SHA-256 为 `b1d2328eb2e98d62531ec68d66640cb60dc59e2dfa136e58d7fd2e5bec00e538`。完整回归套件待验证。原始记录保存在本机。[读取量和实际耗时](performance-report-2026-10-30.md#integer-primary-key-page-cost-20261118)

<a id="ordered-projection-20261118"></a>
## 2026-11-18 · 排序后计算查询结果

PostgreSQL 的 B 树可以提供顺序，也可以由优化器选择堆扫描后排序。显式排序时，它仍会提前计算排序键和一部分简单表达式，较昂贵的非排序表达式可以延后。SQLite 可让带排序的子查询按需交付行，以便外层只计算实际收到的行。DuckDB 对部分小结果查询先保留行编号，再补取输出所需的数据。[PostgreSQL 索引顺序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [PostgreSQL 18.6 排序规划](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/planner.c#L6112-L6282) · [SQLite 子查询执行](https://www.sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 延后读取源码](https://github.com/duckdb/duckdb/blob/main/src/optimizer/late_materialization.cpp)

本项目用已有的类型化行数据完成排序。按基表单列整数主键排序时，剩余输出等到取行时再计算。普通堆表排序带 `LIMIT` 时，已识别的高成本内置整数数组与文本转换也延后。实际排序键继续提前求值，别名和序号共享实际排序值。`OFFSET` 经过投影算子，因此仍会计算被跳过行的表达式。该改动沿用现有排序，无需改变磁盘索引格式。

- [注册协议回归](../tests/derived_array_domain_protocol_e2e_test.py)新增 41 项，保留原 149 项。PostgreSQL 18.6 和最终版均通过 190 项，旧版通过 182 项。覆盖升降序、普通和派生输入、`LIMIT 0`、排序别名与序号、跳过行和实际取到的错误。原有联接与相关查询的 59 项对照全部通过，先前四项有序来源的差异已修复。
- PostgreSQL 的实际堆表计划中，简单数组转换和用作排序键的转换在排序前执行。在有限行数查询的实测形态中，七次数组和文本转换被放到排序之后。两种转换写法各通过 12 项独立检查。最终版显式保留排序键对应输出的原求值位置。额外的八项含两个潜在错误的用例与 PostgreSQL 回应一致，覆盖排序列别名、序号和重复表达式。
- 一组 22 项溢写对照在 64 KiB 下实际创建并清理两份临时文件，16 MiB 下没有创建，两种预算的完整回复一致。另一组使用转换后的值更少，低预算下从两份临时文件降为零份。[性能实测](performance-report-2026-10-30.md#ordered-projection-cost-20261118)
- 项目通过 61 项崩溃恢复检查，PostgreSQL 正常回滚和重启通过 62 项。独立核对 366 个回复帧。写入进程在事务未提交时收到 `SIGKILL` 并以 `-9` 退出。重启后保留五条已提交的带下标数组与同域空值，未提交的五行消失，可以重新写入。实际取到无效数组时，整条写入无部分结果。既有三组 29、53、53 项恢复对照复跑通过。
- GCC 13.3、C++17、CMake、`-O2`，关闭 OpenSSL。三个候选各只重编 `ExecutionPlan.cpp`，复用 61 个经核对的对象。最终程序 SHA-256 为 `2e7cdd79c5a14d02fe9df57fe72120b043d9cedc100340927412bc61d01aac12`。八项相邻排序、集合与协议回归及手册五条 SQL 检查通过。完整套件待验证。

受测主键排序仍由项目的排序算子完成。有序索引读取和 PostgreSQL 的完整代价选择仍待实现。所测普通堆表的低成本转换仍可能在实际取行前报错。原始记录保存在本机。[使用示例](MANUAL.md#排序后再转换数组)

<a id="nested-insert-20261118"></a>
## 2026-11-18 · 从包含联接的子查询写入

PostgreSQL 的普通 `LIMIT` 每次向子计划请求一行，达到上限后返回。SQLite 的部分子查询每算出一行就把控制权交回调用者，按需继续。DuckDB 的流式 `LIMIT` 按批接收行，达到上限后结束。本项目复用已绑定的普通联接计划，每次向写入查询交付它请求的一行，并在查询结束或报错时关闭输入。[PostgreSQL 18.6 LIMIT 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [SQLite 子查询执行](https://www.sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 流式 LIMIT 源码](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/helper/physical_streaming_limit.cpp)

- [注册协议回归](../tests/array_domain_join_using_protocol_e2e_test.py)新增 37 项。旧版通过 260/273，新版与 PostgreSQL 18.6 均通过 273/273，分别核对 1,135 个新版和 PostgreSQL 回复帧。覆盖一层和多层来源、数组下界和空元素、同域不重复检查、混合域重查、`LIMIT 0`、`LIMIT 1` 和 `OFFSET 2 LIMIT 1`。原 236 项全部复跑通过。
- 在真实 PostgreSQL 上核对三个执行计划。所测 `LIMIT 1` 和 `OFFSET 2 LIMIT 1` 分别执行一和三次序列调用，旧版各执行八次。另一个联接条件在第二次调用时报 `22P02`。只取一行会成功，要求第二行时报错并且该语句不留下部分写入。该用例的各个候选行输出相同，错误只取决于调用次数。旧版在只取一行时就报错。
- 独立的扩展协议对照用一次 Parse 和两次参数绑定执行同一条嵌套写入。新版与 PostgreSQL 均通过 10 项，分别写出同域 NULL 和带下界的数组，再读回两行。旧版两次执行都返回 `0A000`，目标为空。
- PostgreSQL 正常回滚和重启通过 54 项，项目进程在事务未提交时收到 `SIGKILL` 并以 `-9` 退出。新进程读取同一目录，53 项检查通过，独立比对 346 个回复帧。保留七行已提交数据，移除六行未提交数据，并可重新写入。实际覆盖目标列 `NOT NULL`、混合域 NULL 拒绝，以及延迟除零错误时目标表无部分写入。第一版私有测试夹具过早排除一行，修正筛选后重新对照。
- GCC 13.3、C++17、CMake、`-O2`，关闭 OpenSSL。重编 `DmlExecutor.cpp`，复用 61 个逐一核对的对象，新版 SHA-256 为 `4fcd987e5699b516aecf7d19d70125d60fff60834db4d78ddddfbe58b18d11bd`。既有 128、149、218、236、244 项协议用例、两组崩溃恢复及八个 C++ 测试入口复跑通过。手册示例执行了十条 SQL，末尾写入并读回预期的一行。完整套件待验证。

本次范围是普通写入 SQL 中直接给出的 `FROM` 子查询。视图、带 `WITH` 的写入、集合操作组合和其他需要不同执行计划的来源仍待验证。原始协议与恢复记录保存在本机。[使用示例](MANUAL.md#从包含表连接的子查询写入) · [实际性能](performance-report-2026-10-30.md#nested-insert-cost-20261118)

<a id="array-lookup-20261118"></a>
## 2026-11-18 · 按整数数组查找联接行

PostgreSQL 的哈希联接根据 `work_mem` 和 `hash_mem_multiplier` 设定内存限额，必要时分批。DuckDB 用哈希值划分输入，暂存尚不能匹配的分区。SQLite 可以为一条查询临时建索引，在预计有多次查找时省去反复扫描。[PostgreSQL 哈希联接源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeHash.c) · [DuckDB 哈希联接源码](https://github.com/duckdb/duckdb/blob/main/src/execution/join_hashtable.cpp) · [SQLite 临时索引](https://www.sqlite.org/optoverview.html#automatic_query_time_indexes)

本项目读完右侧且确有后续左侧行时，可以按比较摘要定位候选，候选按原来的右侧顺序返回，再逐个比较实际数组。提前停止的查询可以在读完右侧之前返回。新建的查找表以当前会话的 `work_mem` 为上限，超过限制时逐行查找。已读的右侧行和已有的摘要缓存仍有各自的内存开销。每次重新执行相关查询时使用该次读取的数据。

- [协议回归](../tests/array_domain_join_using_protocol_e2e_test.py)从 218 项扩展到 236 项。PostgreSQL 18.6、已提交基线和新版均通过，每版核对 1,025 个回复帧。新用例覆盖重复键、多键、排序后分页，以及右侧为空的内联接、左联接和全联接。注册回归可用 `DBMS_MAIN="$PWD/build/cmake/dbms_main" python3 -B tests/array_domain_join_using_protocol_e2e_test.py` 在仓库根目录运行。
- 另有 108 项对照，新旧版完整协议回复逐字节一致。三个不同的 `bigint[]` 产生相同的摘要，实际比较仍只返回真正匹配的行。行序检查覆盖同一摘要下交替出现的相等和不等数组，以及多次停止和恢复读取。右侧 4,099 行时，`work_mem='64MB'` 会建查找表，`'64kB'` 使用逐行查找，两种设置均返回同样四行。`LIMIT 0`、提前满足的 `LIMIT 1` 和只有一行左侧输入的控制也已核对。
- 两组项目崩溃恢复分别通过 29 和 53 项，独立复核 286 和 296 个回复帧。新增的全联接写入控制含重复键、摘要相同的不等数组、非默认下界和 NULL。进程在事务未提交时收到 `SIGKILL`，冷启动后保留已提交的 10 行，未提交批次消失，同一批可重新写入。PostgreSQL 的正常回滚及重启对照分别通过 30 和 54 项。
- GCC 13.3、C++17、CMake、`-O2`，关闭 OpenSSL。相对已提交基线首先重编七个对象，随后为避免在右侧为空时读取左键又重编一个对象。最终程序 SHA-256 为 `8061258031357b8a03ca8f05fe9bf8ecb6748ef22ca9bb436e15631ccf6dc1ab`。此前的 128、149、218、244 项协议用例和八个选定 C++ 入口复跑通过。149 和 244 项套件首次遇到本地证据路径重名，改用新路径后完成。完整套件待验证。

普通 `RIGHT JOIN` 的已测查询可以执行，部分 `EXPLAIN` 仍返回 `0A000`。原始协议和构建记录存于本机。[实际性能](performance-report-2026-10-30.md#array-lookup-cost-20261118) · [嵌套写入后续修复](#nested-insert-20261118) · [排序取数后续修复](#ordered-projection-20261118)

<a id="integer-array-join-20261118"></a>
## 2026-11-18 · 整数数组联接与带域类型的空值

PostgreSQL 的哈希联接先筛选候选，再执行联接条件并记录外联接需要补出的行。DuckDB 会复用部分编码列里的重复键，并只在需要时读取实际候选行。SQLite 可给一次查询建立临时 B 树，避免为每条外表记录重复扫描全部内表键。项目沿用现有联接的读取顺序，只为已经读到的整数数组计算一次摘要。摘要包含真实整数、元素中的 NULL、维度和下界。不同摘要的行对可在复制整行前跳过。相同摘要的行对仍由原数组比较决定匹配，因此重复键和摘要碰撞都由原比较处理。[PostgreSQL 哈希联接源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeHashjoin.c) · [DuckDB 哈希联接源码](https://github.com/duckdb/duckdb/blob/main/src/execution/join_hashtable.cpp) · [SQLite 临时索引](https://www.sqlite.org/optoverview.html#automatic_query_time_indexes)

PostgreSQL 在值转换为域时执行域的 `NOT NULL`。普通 `INSERT … SELECT` 复制外联接产生的空值时，如果值本身已具有目标数组域类型，允许存入仅由域声明 `NOT NULL` 的列。目标列自身的 `NOT NULL` 仍然拒绝这种空值。普通 NULL、转换成基础类型或来自其他域的 NULL 仍需通过目标域转换。触发器替换目标列时使用修改后的值重新检查。[PostgreSQL 域约束说明](https://www.postgresql.org/docs/18/sql-createdomain.html#SQL-CREATEDOMAIN-NOTES)

### 实际验证

- [协议回归](../tests/array_domain_join_using_protocol_e2e_test.py)由 128 项扩展到 218 项，保留原来的 SQL 和预期。最终程序和 PostgreSQL 18.6 均通过 218 项，分别核对 925 个回复帧和 74 项字段来源。旧版通过 216 项，剩余两项是同域空值写入被拒绝及随后读不到该行。
- 三种整数数组的内联接和全联接，以及多数组键联接，都确认执行了筛选。重复键、相邻大整数、NULL、维度和下界各有实测。标量与数组混合作键的查询也通过对照，走现有比较。`LIMIT 0` 未打开联接，两种 `UNION ALL` 和扫描来源的实际需求测试共通过 34 项，包括先返回一行，再按需报告后续非法数组。四个改变输入的相关子查询和 PostgreSQL、旧版回复逐字节一致。
- 使用 GCC 13.3、C++17、CMake、`-O2` 构建，关闭 OpenSSL。相对于已提交基线重编七个对象，复用并核对 55 个对象。程序 SHA-256 为 `bc8f3f42b11ce6b8a56d68761ef7e95fe58e8e78cac1a7dd67d8afe2449eae4f`。此前的 128、149、244 项协议套件分别复跑通过。另外通过 11 个插入、默认值、约束和触发器协议入口，以及七个选定的 C++ 入口。完整套件待验证。
- 已提交的同域空值在实际 `SIGKILL` 后保留，未提交的值消失，原键可在冷启动后重新插入。域有无额外 `CHECK` 约束的两种情况均覆盖。项目通过 53 项，PostgreSQL 的正常回滚和重启通过 54 项。独立审计匹配了 53 对请求与回复、296 个回复帧。目标列自身的 `NOT NULL` 和普通无效空输入在重启前后仍返回 `23502`。

当时需要先排序的派生来源仍有四项取数顺序差异，原失败回复与旧版逐字节相同。普通 `RIGHT JOIN` 的 SQL 对照通过，所测语句的 `EXPLAIN` 仍返回 `0A000`。原始协议、进程和构建记录保存在本机。[实际性能](performance-report-2026-10-30.md#integer-array-join-cost-20261118) · [两种嵌套联接写入的后续修复](#nested-insert-20261118)

<a id="array-using-20261118"></a>
## 2026-11-18 · 数组列联接后保留类型

`JOIN … USING` 在绑定时分别确定两列怎样比较，以及合并列来自哪一侧。PostgreSQL 在两个输入确实同类型时保留类型，只有两边的类型和长度限制都相同时才沿用该限制。`LEFT JOIN` 取左侧，`RIGHT JOIN` 取右侧，`FULL JOIN` 用有值的一侧。`INNER JOIN` 会优先选无需转换的原列。DuckDB 也在绑定时记录 `USING` 的主侧和两边的来源。SQLite 对左右联接分别取保留侧，`FULL JOIN` 用两边列的 `coalesce`。项目按 PostgreSQL 的规则选择实际数组类型、输出表达式和字段来源。确认联接键全是所支持的数组时，只有要返回的行才生成合并列。[PostgreSQL 18.6 联接绑定](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_clause.c#L1553-L1646) · [PostgreSQL 18.6 类型修饰符](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_coerce.c#L1551-L1576) · [DuckDB 联接绑定](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/tableref/bind_joinref.cpp) · [SQLite 联接规则](https://www.sqlite.org/lang_select.html)

- [新增协议回归](../tests/array_domain_join_using_protocol_e2e_test.py)在 PostgreSQL 18.6 和最终程序上均为 128/128。已提交基线为 69/128，第一版候选为 124/128。两边实际核对各 464 个回复帧，含 46 项严格的字段来源预期。覆盖四种联接、自然联接、限定星号、嵌套查询、同域和不同域、普通数组长度限制，以及两个相等的 `numeric[]` 值带有不同小数位时应返回哪一侧。
- 已检查的同域值写入允许空值的目标域时省去重复检查。混合域、普通数组和值类型不同的限定列在写入时重新检查。序列计数、实际写入内容和零行插入都已核对。不同基础数组类型在绑定时返回 `42883`，包括 `LIMIT 0`，回复先发错误，随后发客户端可继续使用的状态。显式转换为相同数组类型后联接成功。
- 最终版使用 GCC 13.3、C++17、CMake、`-O2`，关闭 OpenSSL。最后一轮重编三个对象，复用 59 个逐一核对过的对象，程序 SHA-256 为 `d9c9c5913fc6721a6b5c4b87e6b187f234d808f6f8de5b32db910474b12a92fd`。上一批 149 项派生数组和 244 项数组域回归均通过。九个既有协议入口通过八个，七个选定 C++ 入口通过五个。其余三个入口的原始失败输出与基线逐字节相同，涉及 `pg_settings`、引用字段的返回声明和部分系统目录视图。完整套件待验证。
- 在客户端仍持有未提交事务时，测试向私有服务进程实际发送 `SIGKILL`，进程退出码为 `-9`。新进程用同一目录启动后保留三条已提交记录，两条未提交记录消失，原主键可以重新插入并提交。项目 32/32，PostgreSQL 的正常回滚重启对照 33/33。独立审计核对了 32 组共同查询的回复和 190 个回复帧。
- 别名与权限检查保留了原目录实际记录的属性编号。删除列后本项目压缩了字段编号，PostgreSQL 保留原编号。该批向 `NOT NULL` 数组域写入外联接补出的同域 NULL 时仍报 `23502`，后续修复见上节。另有部分嵌套联接写入、跨数组独立比较与 `JOIN ON` 显式转换未通过原有预期。[实际耗时](performance-report-2026-10-30.md#array-using-cost-20261118)

<a id="derived-arrays-20261118"></a>
## 2026-11-18 · 派生表里的数组

派生表把数组值与真正的类型声明一起交给外层查询。客户端收到正确的基础数组类型，`pg_typeof` 仍能区分数组域。直接选取原表字段时，结果描述保留来源表和属性编号。已经验证的同一域的值可以原样复制；混合普通数组、不同域或无类型 NULL 的 `UNION ALL` 和 `VALUES` 会按共同类型绑定，在写回域列时执行应有的检查。

PostgreSQL 会展开符合条件的子查询，将域转换复制到每处引用。带 `OFFSET 0` 或显式物化的来源可以共享转换结果。真实 PostgreSQL 18.6 的计划和序列对照证实了这两种行为。SQLite 可展开子查询、用协程按需提供行或存到临时表。DuckDB 用带类型的列向量传递中间结果。这一批沿用项目现有的带类型子计划，并保留实际依赖的取数顺序。[PostgreSQL 18.6 子查询展开源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/prep/prepjointree.c#L1939-L1948) · [PostgreSQL 域转换的易变性源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/clauses.c#L636-L650) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 执行格式](https://www.duckdb.org/docs/preview/internals/vector)

PostgreSQL 先比较数组元素，再比较元素个数、维度和下界，数组内的 NULL 排在非 NULL 值后。DuckDB 的变长列表也按位置和元素类型比较。SQLite 的五种存储类别没有原生数组。项目的数组排序沿用类型各自的比较规则，已解析的元素可直接参与比较。带时区的时间先比较换算后的微秒数，再比较偏移。JSONB 使用自身的类型和结构顺序，嵌套数组先比较元素个数。同一套排序规则用来判断参与 `DISTINCT` 的这些数组是否相等。[PostgreSQL 数组比较源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c) · [时间偏移比较源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/date.c#L2368-L2400) · [JSONB 比较源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/jsonb_util.c#L175-L279) · [DuckDB 列表比较](https://duckdb.org/docs/current/sql/data_types/list#comparison-and-ordering) · [SQLite 存储类别](https://www.sqlite.org/datatype3.html#storage_classes_and_datatypes)

### 实际验证

- GCC 13.3、C++17、`-O2`、CMake、关闭 OpenSSL。最终版重新编译 7 个依赖受影响的对象，复用 55 个逐一核对的对象，程序 SHA-256 为 `abd8c5f1bec6cf69c867ff4635accc27dce3a769db268418e20f93a10e0da960`。第二版因 `Session` 前置声明的命名空间错误未编过，第三版已修正。
- [新增回归](../tests/derived_array_domain_protocol_e2e_test.py)在 PostgreSQL 18.6 和第三版上均通过 101/101。已提交基线通过 35/101，第一版候选通过 93/101。覆盖普通数组、数组域和引用数组的派生查询与写入，含嵌套、联接、维度、NULL、事务回滚和重启。相邻的 244 项原数组域协议回归全部通过，独立验证的 54 项取数和错误响应、35 项集合及 `VALUES` 对照也全部通过。各组覆盖可能重叠。
- 第三版的独立测试发现，部分旧版可用的数组 `ORDER BY` 和 `DISTINCT` 在新路径报错。第四版通过整数、精确数值、浮点、字符数组的 129 项扩展回归。第五版加入日期、时间、微秒和 `24:00:00`，通过 136 项。最终版加入带时区的时间及 JSONB，与 PostgreSQL 18.6 均通过 149 项，每边核对了 721 个实际回复帧。144 行排序在 64 kB 的内存设置下实际创建并清理两份临时文件，16 MB 下无此文件，两种设置回复逐字节一致，域检查没有重复执行。
- 错误响应检查保留了发生阶段。无效数组字面量在绑定时返回 `22P02`，包括 `LIMIT 0`。从实际行转换时发生的错误先返回列描述，再返回错误。成功的 `LIMIT 0`、假条件和空来源保留数组列描述，序列确认这些场景未执行域检查。
- 三个选定 C++ 入口退出 0。五个既有派生查询协议入口中四个通过。派生 WITH 测试的 139 个动作仍有 96 项失败，最终版与已提交基线的完整输出逐字节一致。另运行八个二进制结果及数组专项入口，七个退出 0。TIMETZ 的 2,563 个动作有 313 项与 PostgreSQL 不同，旧版为 314 项，唯一变化是 `12:34:56Z` 的二进制结果现在与 PostgreSQL 一致。完整套件待验证。
- 单独的崩溃恢复通过 43 项，PostgreSQL 18.6 的正常回滚和重连对照通过 44 项。测试进程收到 `SIGKILL` 后以 `-9` 退出。重启保留已提交的数组下界、空元素和引用编号，未提交的行消失，原主键可重新写入。独立审计核对了 87 对请求和回复及 282 个回复帧。

原始 106 项派生对照保留完整预期。PostgreSQL 18.6 通过 106 项，已提交基线通过 58 项，这一批通过 95 项。余下差异涉及可展开派生表被多次引用时的检查次数，以及视图结果类型和写入。显式物化与 `OFFSET 0` 的共享转换行为已通过所测控制。补充测试还保留同一数组域 `JOIN … USING` 的类型、两种同类型转换的字段来源、普通 JSON 数组排序的错误码，以及超宽 JSONB 数值的 `array_position` 差异。原始失败、实际回复和计划留在本地。[运行性能](performance-report-2026-10-30.md#derived-array-cost-20261118)

<a id="array-domains-20261118"></a>
## 2026-11-18 · 数组域

数组域是在已有数组类型上定义的一套可复用规则。表记录实际域类型，客户端查询使用相应的数组类型返回值。插入、更新或显式转换时，先按元素声明转换数据，再检查整个数组。支持所测普通数组和引用数组、域继承、默认值、元素 NULL、非默认下界、字符和位串长度。原样复制已检查的值时，读取和排序应保留已检查的域身份。切片和混用普通数组的条件表达式会产生普通数组，写回域列才重新检查。

PostgreSQL 用 `pg_type.typbasetype` 表达域的直接基础类型，并在输入转换后执行域规则。SQLite 的列类型亲和性控制常见转换，DuckDB 则区分固定长度 ARRAY 和变长 LIST。这两种设计有助于比较元素存储与类型约束的归属。项目选择按 PostgreSQL 的外部行为处理域，在自己的存储格式中保留数组元素及其类型信息。[PostgreSQL CREATE DOMAIN](https://www.postgresql.org/docs/18/sql-createdomain.html) · [PostgreSQL 18.6 类型定义源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/typecmds.c) · [SQLite 类型亲和性](https://www.sqlite.org/datatype3.html) · [DuckDB 类型文档](https://blobs.duckdb.org/docs/duckdb-docs.pdf)

先前版本可能写入基础类型登记错误的数组域。所测旧错误声明在建表或转换等用途中会返回 `XX001`，原目录字节和所测旧标量域保持可读取。现有非空表添加数组域列、改成或改出数组域、域的约束修改及重命名会返回 `0A000`。数组元素本身为域、触发器前后检查顺序、已带类型的空值写入 `NOT NULL` 域和长数组容量仍有差距。

当时的派生表正向对照在 PostgreSQL 18.6 通过 106 项，同批第六版通过 58 项。失败涉及列类型、派生来源的绑定和写入。上方的新一轮对照记录了后续修复和剩余差距。

### 已验证的操作

- 用 GCC 13.3、C++17、`-O2` 和 CMake 构建，关闭 OpenSSL。最终程序 SHA-256 为 `8fd1006f4a76fa11c5d65e5a5e5f5ff8118192288144a2bd74f8709b408fc234`。八个候选按依赖变化增量构建，最后一版只重编入口文件，复用了 61 个逐个核对过的对象。
- [新增协议回归](../tests/array_domain_protocol_e2e_test.py)在 PostgreSQL 18.6 和最终程序上均为 244/244。比较了查询结果、列类型和修饰符、SQLSTATE 以及事务状态。包括两种 `CASE` 转换写法、查询写入、长度限制、派生域、回滚和重启。非法默认值在声明时被拒绝。通过序列确认 `ARRAY[...]` 中的调用只在实际插入时发生。基线执行 7 项、通过 4 项，在创建派生域时中止，剩余 237 项未执行。
- 前一候选对全部 244 项通过 241 项，余下差异都来自旧的 SQL 改写把默认值里的 `ARRAY[...]` 当成了数组下标。最终版从语法树取得这段默认值。各次失败和回复都保留在本地。
- 16 个选定 C++ 入口和 16 个既有客户端回归通过。原有 108 项引用查询和数组域检查全部通过，保留了原预期和重启步骤。新增 C++ 回归验证类型目录、实际元素长度、拥有类型的转换及排序临时值的校验。

- 5 项旧目录兼容与 25 项恢复检查通过。真实测试进程在客户端和未提交事务仍存活时收到 `SIGKILL`。重新启动后已提交的类型、表、默认值与数据仍可使用，未提交的类型与表均未留下。保留了拒绝旧目录前后的字节比较。
- 排序写入的 15 项通过。当排序内存为 64 kB 时观察到两个临时排序文件，64 MB 时没有排序文件。两组各正确复制 128 行，包含 25 个全数组 NULL 及带非默认下界的数组。两组均未额外调用域检查。两个结果的协议来源属性与 PostgreSQL 仍有差异。
- 表结构保护的 77 项及非法默认值的 6 项通过。前者覆盖 8 处拒绝操作，比较了类型、表结构、堆及索引文件。拒绝前后观察到的文件哈希一致。该组包含 16 处有意保留的 PostgreSQL 功能差异。非法默认值的 6 项在两边预期相同。

完整套件与生产负载待验证。既有视图写入、继承 CAST 和协议来源属性差异仍保留。与上一版的实际查询、写入和建表成本另见[性能报告](performance-report-2026-10-30.md#array-domain-cost-20261118)。

<a id="stored-reference-output-20261117"></a>
## 2026-11-17：修复类型、表引用的查询显示和数组比较

普通物理列输出现在把 REGTYPE、REGCLASS 的存储编号转换成对应名称，例如类型编号 `23` 显示为 `integer`。排序、去重和内部临时结果继续使用原始编号；最终返回客户端时才转换，同一次输出缓存已经查过的名称。空结果、全 SQL NULL 或已经生成显示文本的字段不会为这个转换额外读取目录。数组保留元素 NULL、OID 0、未知编号、维度和非默认下界。

同时修复引用数组的普通排序与 DISTINCT；补齐无目录属性的内部临时表中引用字段的真实类型信息；父子表的所测普通列查询合并后统一排序、分页，包含隐藏排序字段、别名、序号、重叠 OR 和通配符。`LIMIT 0` 保留原来的类型绑定与空接收路径，序列检查确认 WHERE 未被求值。WITH 的子查询在拆分前保留原始表达式，避免把数组构造误写成取下标操作。所测普通视图和括号查询可以正常展示名称，物化消费者仍接收原有存储值。

### 实际验证

- **构建**：GCC 13.3、C++17、`-O2`、正常 CMake，关闭 OpenSSL。初次重编 13 个受依赖影响的目标，后续按改动增量重编；其余对象逐一核对源码、依赖、选项和哈希。最终程序 SHA-256 为 `e994f74d7d792181550851ac1993cd812f2246a192984872d7bc55535dd2d363`，旧版为 `b31537087e7a377992157670f01874cc1f069f164e93b6535b64401afc075174`。这不是全量清空重建，没有替换根目录程序或重启现有服务。
- **C++**：29 个选定入口全部通过。新增[文本输出](../tests/stored_reference_output_test.cpp) 88 项、[真实存储及执行计划](../tests/stored_reference_provenance_test.cpp) 347 项、[数组排序与去重](../tests/stored_reference_sort_test.cpp) 527 项、[内部临时表类型](../tests/internal_reference_metadata_test.cpp) 192 项，共 1,154 项新增检查。覆盖真正的元素 OID、原始行不被改写、NULL、错误不部分发布、低内存排序预算及类型来源阴性条件。
- **既有客户端入口**：14 个中 13 个通过；`cte_window_owner_protocol_e2e_test.py` 的 747 个动作仍有 29 个失败。旧版与各候选的未过滤结果一致，涉及固定来源表编号、错误发生阶段及嵌套 CTE 窗口缺少列描述；未修改预期，也未修复用户暂缓的规划或输出策略。
- **SQL、事务与恢复**：独立对照保存 PG18.6/旧版/新版 160/159/159 组回复，连同 3 条 PG 启动查询共审计 481 对请求与完整响应。新版通过 156/159，剩下三条都是继承表的 CAST 查询遗漏子表，分别在正常、冷启动和恢复阶段复现。48 个回滚/恢复控制全部通过；7 次正常停止、两个项目版本各一次真正 SIGKILL，客户端在杀进程时仍保持连接。重启后所测已提交引用保留、未提交修改消失。PG 对应控制使用回滚和正常重启。

新增自动协议入口均使用真实 PostgreSQL 18.6 核对，并用另一份解码器复核保留的请求、回应：

| 入口 | 旧版通过 | 最终版通过 | PostgreSQL 18.6 |
| --- | ---: | ---: | ---: |
| [类型引用](../tests/regtype_direct_projection_protocol_e2e_test.py) | 61/86 | 86/86 | 86/86 |
| [表引用](../tests/regclass_direct_projection_protocol_e2e_test.py) | 47/62 | 62/62 | 62/62 |
| [父子表查询](../tests/regtype_inherited_projection_protocol_e2e_test.py) | 28/60 | 60/60 | 60/60 |
| [派生表、视图与括号查询](../tests/regtype_materialization_protocol_e2e_test.py) | 32/35 | 35/35 | 35/35 |

合计 243 条检查全部通过并接入脚本测试入口。新克隆可构建后设置 `DBMS_MAIN` 为程序的绝对路径，逐一运行表中的 Python 文件；测试使用独立目录。其检查包含行值、SQL NULL、列名、类型 OID、命令标签和事务状态，不等于全部 PostgreSQL 列来源属性一致。完整 SQL 对照另保留 24 项既有属性序号差异，REGCLASS 专项也保留相同类别的差异。

### 保留的失败和未完成范围

[108 条完整诊断](../tests/regtype_direct_projection_known_gap.py)仍要求数组域及继承组合全部成功：PG108/108；最终版实际执行 51 条，50 通过，数组域建表返回 `0A000`，后 57 条未执行。[40 条完整物化诊断](../tests/regtype_materialization_known_gap.py)仍要求从视图 INSERT SELECT 成功：PG40/40；最终版实际执行 32 条，31 通过，该写入返回 `0A000`，后 8 条未执行。两个脚本保留全部原始正向预期，手动运行仍会失败；它们与自动入口共用用例/运行器，分组后的 SQL、预期、顺序和清理步骤已逐字段核对，没有失败允许名单。

前期候选曾漏掉数组 DISTINCT、继承通配符、全局排序以及临时表数组转文本。私有调用诊断确认，临时标记只在建表时存在、不写入 schema；最终改用实际命令登记、会话、schema 与 heap 验证来源。一个新增测试初用 C++20 默认比较运算符，改为等价 C++17 实现；原编译失败、运行失败、源码和修正记录均保留。测试驱动也曾误列旧文件名，该次未算通过，剩余入口改用实际文件重新执行。

参考 [PG18.6 的结果输出](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/common/printtup.c)、[引用名称转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/regproc.c)、[数组比较与输出](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c)。SQLite 的[类型值和文本访问](https://github.com/sqlite/sqlite/blob/master/src/vdbeapi.c)、DuckDB 的[有类型的 Value 与文本转换](https://github.com/duckdb/duckdb/blob/main/src/common/types/value.cpp)仅作为数据与显示分离的实现参考，不表示两者实现 PostgreSQL 引用类型。

完整测试套件未运行；数组域、视图写入、继承表达式及来源属性等仍需继续工作。原 273 项事项及用户暂缓范围不变。性能测量见[本批报告](performance-report-2026-10-30.md#stored-reference-output-cost-20261117)，未证明稳定提速。原始源码快照、协议、故障与计时记录只保存在本机忽略目录 `build/stored-reference-output-20261117/`，不进入 Git。

<a id="scalar-storage-demand-20261117"></a>
## 2026-11-17：减少未引用字段的转换，并记录函数参数缺口

现有表达式 helper 保留行数据、列名绑定和类型提示的原有来源，只省去未被当前表达式引用字段的 REGTYPE/数组存储转换。已引用的字段仍按原来的顺序，在执行函数之前完成转换；生成列和输出值强制转换保留原路径。遇到尚未识别的语法节点时，也保留原转换。这没有省去底层表字段读取，更没有替换旧式函数参数解析。

另外新增独立的按需取列接口：类型分析使用声明，只有实际求值时才调用取值回调；一次 helper 调用内缓存已读取的字段，返回值拥有数据。生成列表达式仍使用原有声明和读取规则。回调生产者仍须保证源数据与 NULL 信息的寿命，接口本身不是表快照、TOAST 文件租约或并发存储修复。

- **构建**：GCC 13.3、C++17、`-O2` 的正常 CMake 构建，关闭 OpenSSL。按依赖重编 16 个目标，为实际转换裁剪再重编 helper；其余对象在源码、依赖、选项和哈希核对后复用。最终程序为 `b31537087e7a377992157670f01874cc1f069f164e93b6535b64401afc075174`，不称为全量清空重建。
- **C++ 回归**：[基础按需读取](../tests/lazy_scalar_columns_test.cpp)通过 27 项检查，[真实存储类型与生成列](../tests/lazy_scalar_metadata_test.cpp)最终通过 163 项检查。覆盖 OID 0、REGTYPE 身份、数组边界与元素 NULL/文本 NULL/空串、返回值寿命、限定列名与重名优先级、未引用损坏输入、已引用转换错误先于副作用，以及生成列/输出强制转换的保守处理。选定的 20 个 C++ 入口最终版本均通过；扩展后的类型测试单独重跑，原 102 项版本和初次失败记录仍保留。
- **客户端回归**：8 个既有入口通过，包含 REGTYPE、REGTYPE 数组、domain、行构造、numeric 默认值冷启动、复合类型、带引号目录字段和拥有实际类型身份的目录查询。测试驱动曾误列一个不存在的 Python 文件；该次不是通过的测试，改用现有类型目录入口单独完成，原错误日志保留。
- **实际查询与恢复**：相同性能数据的 PG18.6/旧版/新版保存 46/45/45 组请求和回复。另一份解码器核对 45 组新旧完整回复一致、90 组 PG 语义对照一致（只排除来源表 OID）。7 次服务正常退出，两个项目版本各执行一次真实 SIGKILL 后重启，已提交数据保留，所测未提交文本和 REGTYPE 修改消失。额外的裸 `SELECT id,t,r0,r7` 控制发现旧版与新版仍会显示内部 OID 23/25，而 PG 显示类型名；这个既有缺口单独保留，匹配的恢复控制明确使用 `r0::text`/`r7::text`，没有把不同结果归一化成通过。

这里的“新版”指当时的 `b3153708…`。上方[后续查询输出修复](#stored-reference-output-20261117)已覆盖所测普通引用投影；本段保留该批历史反例和测量，不代表当前仍有相同显示缺陷。

[严格参数对照脚本](../tests/scalar_argument_expression_protocol_e2e_test.py)在当轮保留了全部 67 项预期。真实 PG18.6 全部通过，当轮旧版和候选版均通过 47 项、失败 20 项。第二解码器复核后，两版 67 份完整回复逐字节一致。失败涉及转义引号、字符串拼接、带引号字段、序列副作用、运行时除零和失败事务状态。该脚本在当轮仍未纳入通过的测试列表。后续版本增加了测试并通过这一范围。[后续验证](#scalar-string-arguments-20261120)

直接把旧式函数调用切换到完整 AST helper 的方案没有接入：单独实验表明，它会让常量 NULL 调用产生额外序列副作用；PG 在执行前可消除这种严格调用，但运行时 NULL 列仍须求值其他参数。常量错误的处理顺序、实际选中重载的严格性和一次语句的程序所有者仍需完成，不能用函数名名单或每行探测值代替。用户暂缓的规划/portal 等范围不变，普通参数缺口仍开放。

初版新增基础测试误把 `upper(t,t)` 的既有运行时拒绝当成分析阶段拒绝；最终仍要求 `42883`，并核对重复实参只读取一次，不声称修复该错误阶段。扩展类型夹具也曾漏开 owning value 捕获，修正调用参数后保留全部原断言。所有失败版本均保留。完整测试套件未运行；[性能结果](performance-report-2026-10-30.md#scalar-storage-demand-cost-20261117)单独列出，没有把新增接口测试当作整个数据库提速证明。

原始数据、独立解码与构建记录保存在本机忽略的 `build/scalar-lazy-input-20261117/`、`build/scalar-argument-protocol-20261117/`、`build/scalar-demand-research-20261117/`，不进入 Git。

完成复核后删除了 23 个可重建的重复测试程序和 24 份成功计时数据副本，文件逻辑大小合计 412.1 MiB。普通构建程序、对象文件、两个新增测试的最终程序、初始化/恢复数据和全部回复仍保留。

<a id="namespace-snapshot-20261117"></a>
## 2026-11-17：减少函数查找的复制，并修复目录写入时的内存故障

函数查找只需要 schema 列表，现改为复制这部分信息；已有事务所有权、目录物理身份和发布状态检查仍执行。第一次读取及其他服务修改目录后的读取仍经过完整加载，公共完整快照接口仍返回原有内容。这里没有增加跨查询缓存，也没有改变函数选择规则。

故障测试另外发现：目录转换成文本时，输出流会吞掉部分缓冲区分配异常，随后可能发布不完整文件。旧版的独立写入控制在一次分配失败后退出 1，实际 `pg_namespace.cat` 变成只有 15 字节的 `10000,"rrrrrrrr`；新版本在同一个控制中退出 0，失败时保留全部原文件，重试后可重新打开完整内容。现在序列化输出流会明确抛出异常，所有目录内容完成转换后才进入文件发布。

- **构建**：正常 CMake、C++17、GCC 13.3、`-O2`，关闭 OpenSSL。先重编受头文件影响的 12 个目标，再为序列化修复重编 1 个；其余对象逐一核对源码、依赖、选项和哈希后复用。最终程序 SHA-256 为 `9d83cd45f29fcb54b041972d5ad4ffa87d1f296cbb9fe6774ee80803a07539ae`，不是全量清空后的构建。
- **新增 C++ 测试**：[快照测试](../tests/catalog_namespace_snapshot_test.cpp)完成 74 项检查，覆盖冷热读取、只读文件、返回值存续、其他线程的已提交视图、保存点、回滚、目录文件缺失/符号链接/目录替代，以及物理数据库替换。[内存故障测试](../tests/catalog_namespace_exception_test.cpp)完成 492 项检查、236 个实际分配故障点；短读取路径逐点注入，较长的完整加载路径各选 64 点，序列化的 13 个分配点在只读比较和实际发布中全部检查。
- **已有回归**：所选 26 个 C++ 入口通过 25 个。`schema_routine_namespace_identity_test.cpp:33` 在旧版和新版本均以 `-6` 失败，仍要求原有的 `app_aux.bump.func` 路径；未修改测试，也未恢复用户暂缓的原生参数/例程约定工作。8 个既有客户端协议入口全部退出 0，覆盖 schema 来源、schema 原子性、复合类型、过程、枚举、类型目录、numeric 默认值冷启动和损坏行目录。
- **实际 SQL 与恢复**：PostgreSQL 18.6、旧版、新版本分别保存 89/88/88 组请求和回复；另一份解码器重读全部回复，88 组新旧完整帧逐字节一致。每个项目版本有 82 组与 PG 的语义一致，另外 6 组差异保留：转义引号、字符串拼接、两条空结果查询的常量错误阶段，以及两条 namespace 查询的来源字段编号。7 次服务正常退出；两个项目版本各执行一次真实 `SIGKILL`（`-9`）并重启，提交的数据和函数保留，未提交的数据修改、schema 和函数替换消失。PG 对应控制使用回滚和正常重启，没有宣称执行了 PG 崩溃恢复对照。

初版故障夹具只接受 `bad_alloc`，过窄地拒绝了既有加载器返回的目录读错/校验错误；最终测试也接受 `58030`、`XX001`、`53200`，仍要求实际故障触发、返回失败、没有部分结果且能够重试。原来的失败、改进夹具后的失败和独立旧版写入反例全部保留在本机。选定无效目录文本仍可能被原有加载器接受，本次不是所有目录损坏、内存不足或并发情况的全面修复。完整测试套件未运行，原有查询问题及用户暂缓范围保持开放。

性能方法和逐项结果见[性能测试报告](performance-report-2026-10-30.md#namespace-snapshot-cost-20261117)。原始帧、测试程序、构建记录和测量脚本仅在本机忽略的 `build/namespace-snapshot-20261117/`，不进入 Git；仓库保留源码、回归测试和文字报告。

清理了本轮可重建的重复测试程序和成功计时数据副本；源码、对象文件、最终普通程序、两个新增测试程序及全部回复仍保留。

<a id="row-directory-reuse-20261117"></a>
## 2026-11-17：字段目录复用候选未采纳

两个未采纳候选尝试在完整行的大字段展开和直接选列解码中，各自在当前函数调用内复用已经校验的目录，并在遍历表结构时记录变长字段序号。仍在第一个实际需要读取的非 NULL 变长字段处检查完整目录，后续字段直接读取已验证的位置；只读固定字段或 NULL 时保持原来的读取需求。读取器借用当前不可变行，函数返回后销毁，没有跨行、跨连接或跨线程保留缓存。通用字段接口仍独立检查，虚拟列求值和其他调用者保留原路径。

两个候选均未证明稳定收益，生产改动与候选组件测试扩展已撤回。269 个生产输入恢复为 `624c365f`，只保留新增的 22 项现有解码接口回归，已与该生产版本链接并在新私有目录执行通过。以下记录最终候选的实验验证，不作为当前产品增加了读取器的声明：

- CMake 增量构建成功，C++17、`-O2`、关闭 OpenSSL；重编 TableManage.cpp，复用并核对 61 个未变化对象。269 个生产输入的构建前后哈希一致，最终程序为 `f0df0eae…`。这不是重新编译全部生产文件或 TLS 验证。
- 目录组件的普通与 ASan/UBSan 测试各通过 8,479 项，增加了读取器的反向取值、嵌套读取和异常、下一行及 32 位大字段目录控制。插桩仅覆盖目录组件。
- 新增并保留 `variable_row_bulk_decode_test.cpp`，22 项检查在最终候选和当前生产版本均通过：选列、完整行、失败后不发布部分结果、NULL／固定字段需求、嵌套位图恢复，以及固定与变长字段交错、未选字段和 NULL 字段的序号。首次夹具把整数的类型编号误当作字节数，声明了 8 字节、却只编码 4 字节，被目录检查正确拒绝；修正声明并增加宽度断言后通过，保留原失败。
- 26 个既有 C++ 入口中 25 个通过；TOAST 仍在既有 `toast_test.cpp:604` 断言失败，未删除或放宽。8 个协议入口全部通过，包含 51 项真实损坏页检查、多大字段、域、引用类型、数组、行构造、numeric 默认值重启和复合类型命名空间。完整套件未运行。
- PostgreSQL 18.6／旧版／最终候选记录 32／44／44 组 SQL 请求与回复；第二个解码器核对全部 120 组。新旧版 44/44 完整回复相同；与 PostgreSQL 的 64 组可比回复在值、NULL、列描述（排除来源表 OID）、标签、错误码和事务状态上相同。无 ORDER BY 的查询按保留重复次数的结果集合比较；首次对照误要求相同顺序，修正后完成，未把顺序差异当成数据库缺陷。
- 旧版与最终候选各有一次真实 SIGKILL，等待状态均为 `-9`；重启后已提交数据保留，所测未提交更新和插入消失。另有六次正常服务退出，仅证明这些终止点和数据形状。

单独的链接包装诊断使用相同生产对象，观察到有序宽表查询每个实际行调用完整行读取，直接选取五列的查询每个实际行调用部分列解码，三项各 256 行；返回地址对应 TableScanOp::nextRow。诊断程序只用于确认调用路径，未用于性能计时；它没有直接计数每次目录校验，也不证明所有查询都使用这两条路径。

参考了 [PostgreSQL 的字段偏移处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/common/heaptuple.c)、[SQLite 的列头解析与游标状态](https://github.com/sqlite/sqlite/blob/master/src/vdbe.c)和 [DuckDB 的字符串目录检查](https://github.com/duckdb/duckdb/blob/main/src/storage/compression/string_uncompressed.cpp)。三者的格式和复用范围不同；本次候选只在明确的一行解码范围内减少重复工作，未采用全局指针缓存。

[性能报告](performance-report-2026-10-30.md#row-directory-reuse-cost-20261117)保留两个实现的全部查询类别和慢项；未证明时延稳定改善，候选未合入生产源码。原 273 项状态及用户暂缓范围保持不变。原始请求回复、测试输出、构建和诊断记录仅在本机忽略的 `build/row-directory-reuse-20261117/`；已清理 54 个可重新链接的测试程序，释放约 863 MiB，源码、对象和日志保留。

<a id="variable-row-directory-20261117"></a>
## 2026-11-17：损坏的变长字段目录明确报错

此前，字段偏移越界、长度越界或指向行内其他区域时，查询可能成功返回空字符串或错误文本。现在读取非 NULL 变长字段时会校验完整的内联目录：目录必须完整，字段按存储顺序连续排列，不能重叠、越界或遗留未归属字节。损坏返回 `XX001`；已经带有展开标记但结构不合法的临时行也会报错。检查只读取行内目录，不加载未选中的外部大字段；只选固定字段和已由位图确定的 NULL，仍按各自读取路径处理。

实现复用同一套检查处理磁盘行的 16 位目录和大字段展开后临时行的 32 位目录。一次取值已完成检查后，外层只检查编码标记，避免再次遍历目录。现有磁盘布局、TOAST 指针、页校验和及日志格式保持原样。

验证结果：

- 完整 CMake、C++17、`-O2` 构建成功。本轮关闭 OpenSSL，与旧版使用相同编译配置；没有替换根目录程序或重启已有服务。
- 新增 `variable_row_directory_test.cpp`：普通构建和 ASan/UBSan 构建各通过 4,304 项检查，包含全部截断前缀、目录与固定区重叠、其他字段别名、零长度值、嵌入 NUL、1～64 个变长字段以及展开后超过 64 KiB 的值。插桩范围是目录组件，未对整个数据库插桩。
- 新增并注册 `variable_row_corruption_protocol_e2e_test.py`：在私有库停服后，修改真实页中的偏移或长度，并重新计算有效页校验和。5 类损坏均被查询和主键条件查询拒绝；错误后事务状态、回滚、另一张表的 NULL／空字符串、恢复原页后的读取通过，共 51 次检查、11 次正常服务退出。旧版运行同一测试失败，保留其错误成功值作为负向对照。读取另一个变长字段也会检查该行完整目录；这与读取未选字段的外部内容不同。
- PostgreSQL 18.6、旧版、新版分别记录 30、41、41 条 SQL 请求与完整响应。第二个解码器重新检查全部 112 组记录：新旧版 41/41 完整响应相同，与 PostgreSQL 的 60 组可比回复在值、NULL、列描述（排除数据库内部分配的来源表 OID）、命令标签、SQLSTATE 和事务状态上相同。覆盖 64 行窄表、30 列表、70/80 KB 长文本、更新和删除的 RETURNING、保存点与回滚，以及正常重启。
- 旧版和新版各另有一次真实 `SIGKILL`（退出 `-9`）：已提交数据在重启后保留，未提交的更新和插入未出现。其余六次对照服务正常退出。这仅验证两个终止时点，不代表所有断电、日志位置或并发恢复情况。
- 26 个选定既有 C++ 测试中 25 个通过，涉及长 TEXT/VARCHAR/BYTEA、多大字段、NULL、数组、域、REGTYPE、虚拟生成列、页引用、增删列、修改类型、分区及读取失败；`toast_test` 保留下述既有失败。7 个既有协议入口全部通过，覆盖多大字段、域、REGTYPE 及其数组、行构造、numeric 默认值重启、复合类型命名空间；加上新增的损坏页入口，共 8 个协议入口通过。首次私有原生测试脚本漏用了测试注明的链接包装参数，导致 VACUUM 测试链接失败，补齐原参数后该测试通过。完整测试套件未运行。

首次新协议测试把 BEGIN 后的期望状态误写为空闲态，5 项失败均来自这个测试断言；修正为事务态后完成上述 51 项。首次宽表对照尝试创建 33 列，旧版返回“不能超过 30 列”，故没有产生该场景的新旧性能对照；失败记录保留，后续使用当前支持的最大 30 列。这个列数限制仍未解决。TOAST 既有测试在旧版和新版均于 `toast_test.cpp:604` 的同一断言失败；未删去或放宽断言，也未将该问题标为修复。

本次仍沿用现有临时行编码标记，尚未为所有调用者引入独立的编码身份。结构合法的内容替换、固定字段或 NULL 位图损坏、全部历史数据格式、并发表结构变化和 TOAST 生命周期均不在这些检查的证明范围内。原 273 项状态和用户暂缓范围保持不变，不能称作 PostgreSQL 存储格式或整库兼容。原始页、请求回复、构建记录及专用测量脚本仅在本机被忽略的 `build/variable-directory-20261116/`；新克隆通过已提交的两个测试复现回归，不能直接读取本机记录。

实现参考：[PostgreSQL 18.6 的字段读取与偏移缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/common/heaptuple.c)、[SQLite 的记录格式](https://www.sqlite.org/fileformat2.html#record_format)及[列读取检查](https://github.com/sqlite/sqlite/blob/master/src/vdbe.c)、[DuckDB 未压缩字符串的目录边界检查](https://github.com/duckdb/duckdb/blob/main/src/storage/compression/string_uncompressed.cpp)。PostgreSQL 按空值、变长格式及属性描述取值；SQLite 将字段类型／长度存入记录头并检查记录范围；查阅时 DuckDB 的实现对字典边界、重叠和偏移顺序报损坏异常。本项目采用目录边界检查的思路，保留自己的格式；上述源码不证明三个数据库具有相同的损坏处理策略。

<a id="native-lock-fault-review-20261108"></a>
## 2026-11-08：原生锁升级与两阶段锁交接复核

对冻结的 `LockManager` 原生代码运行既有锁升级失败测试，实际退出码为 1：866 项测试断言中 258 项失败，涉及等待时和失败后旧锁、重入深度及保存点恢复等检查。这是原生测试断言统计，不是 258 条 SQL 失败，也不代表已对 PostgreSQL 做并发对照。原生分配注入的 43 对单一共享表锁场景中，原实现的第 37 点由 alarm 终止（实际退出 `-14`），第 38、39 点退出 `3`；隔离候选没有进入产品，不能据此称问题已修复。

另一组真实进程锁抽样覆盖新取共享、排他、意向和元数据锁及部分升级：在所测部分新取锁分配失败后，测试记录普通线程和外部进程未能取得锁。外部 `flock` 结论基于夹具的 `PROCESS_FREE` 布尔结果和源码路径复核，未保留该子探针的 syscall、errno 或原始 wait 状态；不得把它扩展为全部模式或 SQL 故障结果。43 对注入与这组跨进程抽样是不同测试。

原生两阶段交接诊断在真实私有锁文件上注入一次分配失败，调用栈定位到 `suspendCurrentLocksForPrepared` 的 prepared 映射分配；原有共享锁计数从 2 变为 0，另一表锁仍在。普通 `unlockAll` 后独立进程的排他锁请求仍在约 100 ms 超时；测试显式调用 `releasePreparedLocks` 后该请求成功。这只是原生接口与进程锁结果，未执行 SQL PREPARE、WAL 或冷重启，不能由此断言数据库持久化损坏。构建、哈希、退出及私有进程组终态记录只在本机忽略的 `build/`，不随 Git 分发。

这些缺口尚未修复；需要继续验证锁升级失败和中断时的所有权、死锁处理与两阶段事务交接和恢复。既有功能账目保持开放，用户暂缓的 R51 DROP DATABASE/cache contention 等范围不变。

<a id="ordinary-scalar-effects-20261108"></a>
## 2026-11-08：普通标量参数副作用对照

最新扩展对照使用 PostgreSQL 18.6 和含页 pin 修复的冻结程序 `7d484f5a…`：84 条热态及 5 条冷重启动作中有 13 条语义差异，其中 12 条是目标参数用例，1 条是动态 DDL 重入观察。以同一未修复程序充当候选的负向验证按预期拒绝通过；独立审核重解码了 267 组请求／回复，六次私有服务记录的退出码均为 0。对非 NULL 行执行 `replace(t,nextval('arg_non_null')::text,nextval('arg_non_null')::text)` 后，下一序列值在 PostgreSQL 为 `3`、项目为 `1`。在所测事务内，函数通过动态 DDL 替换 schema 中的 `upper` 后，同一 SELECT 在 PostgreSQL 返回 `done, shadow-reentrant`，项目返回 `26000` 且事务进入错误状态；本观察不确定其内部原因，也不改变用户暂缓范围。所测 INSERT SELECT 值、回滚以及冷重启值两边一致，不能据此推断持久化错误。

扩展套件还在两个项目私有实例中暂时隐藏各自真实 TOAST 文件：所测选中列返回 `XX000`，未选该列的 `upper(t)` 返回 `ABC`；恢复后再次读出 20,480 字节值并与健康控制一致。运行时记录的文件设备号、inode、大小与哈希恢复前后一致；成功清理后文件不再保留，无法独立重新读取其物理哈希。该单一夹具不证明所有表达式都按需读取 TOAST，PostgreSQL 文件未作同类故障注入。

较早私有 PostgreSQL 18.6 与冻结程序 `70f941e0…` 的 55 条 simple-query 动作中，15 条的结果、类型 OID、SQLSTATE、命令标签或事务状态存在差异。冻结程序的二进制、源码快照与原构建收据相符；这轮测试针对当时的冻结基线。两个服务和监督进程实际退出码均为 0。独立审核重新解码了 110 组请求及回复，核对动作顺序、响应字段和记录的进程终态；这不是独立重新执行。完整帧及本地测试脚本仅在被忽略的 `build/` 中，不进入 Git。

对 `t` 为 NULL 的真实表行，`replace(t,nextval('arg_a')::text,nextval('arg_a')::text)` 在两边都返回 NULL，但紧接着读取序列时 PostgreSQL 返回 `3`、项目返回 `1`；将 `t` 放到第二、第三个参数，所测结果相同。另一真实行上，`replace(t,nextval('err_a')::text,(1/(id-1))::text)` 在 PostgreSQL 返回 `22012`，下一序列值为 `2`；项目返回 `Abc`，下一序列值为 `1`。这些结果证明上述调用路径遗漏了实测参数的副作用和错误，不能单凭结果推断内部漏算机制。将查询放入所测 `WITH` 外层后，差异仍存在；该 SQL 形式本身不能证明使用了哪条内部执行路径。

作为范围控制，所测 `VOLATILE STRICT` PL/pgSQL 双参数函数在 NULL 行调用另一个递增序列的函数时，两边下一序列值均为 `2`；因此上述差异**不能泛化为所有严格 UDF**。所测 CASE、COALESCE 和零行序列控制一致。`CASE WHEN id=0 THEN 1/0 ELSE 19 END` 在两边均报 `22012`，不能把常量错误是否被屏蔽当作一般短路结论。转义字符串、拼接和含逗号引用标识符的三个旧错误值也再次复现。PostgreSQL 18.6 的 [ExecInitFunc](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) 对非常量参数生成求值步骤，再插入严格函数的 NULL 检查；实际规划可能提前化简常量。

这些缺陷尚未修复，现有功能账目状态不变；分析与内存原型不能替代真实 SQL、存储、恢复和并发验证。

<a id="active-relation-ddl-20261108"></a>
## 2026-11-08：活动查询中的表结构修改

在私有 PostgreSQL 18.6 与较早冻结程序 `70f941e0…` 的 26 条普通 SQL 对照中，所测函数在同一 SELECT 扫描目标表时执行 ALTER、TRUNCATE 或 DROP：PostgreSQL 均返回 `55006`，项目均成功；后续查询分别证实新列出现、数据被清空或表不再存在。对同表 UPDATE、未触发的 CASE 分支及修改另一张表的控制不应被统一拦截：所测两边均成功。独立审核重新解码了 52 组请求／回复并核对进程退出；此次不是对最新程序或并发、冷重启的验证，也未研究用户暂缓的 DROP DATABASE 问题。

随后针对冻结程序 `7d484f5a…` 的 100 个 SQL 动作进行对照并复核保留的 200 组请求／回复：94 项具备可比前置条件，另外 6 项因项目不支持测试所需的 `PARTITION OF` 而不可比。共 20 项响应字段存在差异，其中包括两项分区子表创建、两项 EXPLAIN 计划文本和一项除零错误的 RowDescription 差异，不能把所有差异归因于活动关系。别名、CTE、JOIN 和所测子查询内的同表 ALTER 仍表现不同；空表、LIMIT 0、未执行的 CASE、修改其他表和同表 UPDATE 等控制在所测条件下相符。含函数的主键查询在项目中的计划为 TableScan，未通过运行时追踪证明索引扫描路径已覆盖。

另有 79 个动作检查 DDL 检查顺序和多目标操作，独立解码 158 组请求／回复发现 26 项响应字段差异。例如，活动表上的重复列或缺失列 ALTER 在 PostgreSQL 返回 `55006`，项目分别返回 `42701` 或 `42703`；多表 TRUNCATE 和 DROP 遇到活动表时，PostgreSQL 拒绝操作并保留各表，项目在所测例中成功修改各表。外键依赖的 DROP RESTRICT 两边均返回 `2BP01`，该项仍计入字段差异，因为错误响应前的 RowDescription 不同。以上结果来自私有单连接测试及保留记录的复核，并非对并发 DDL、崩溃恢复或所有分区行为的验证；PostgreSQL 版本由日志和配置记录，版本查询响应帧未单独保留。

另用私有 PostgreSQL 对照活动关系的生命周期：外层 SELECT 经普通视图或派生表读取时，所测函数修改底表均返回 `55006`；独立函数内的 SELECT 已结束后，再修改该表则成功。这 11 项仅在 PostgreSQL 执行并经独立解码，不能证明项目或隔离原型已有相同行为。隔离组件的引用转移与失败清理只经手工夹具测试，尚未连接真实 SQL 调度。

独立原型观察到，同线程持有的表共享锁可以升级，ALTER 后 physicalRelationId 不变；事务回滚后声明还可能恢复成原样，简单比较声明或 ID 无法识别中间变化。原型尚未接入产品，也未证明全局类型、排序规则或 TOAST 的生命周期。PostgreSQL 的 [CheckTableNotInUse](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c) 会检查当前会话的活动关系引用和待处理触发器；项目对应缺口仍未修复。

<a id="row-variable-directory-corruption-20261108"></a>
## 2026-11-08：变长字段目录损坏的私有对照

在私有项目数据库中，先写入 `(42, 'alpha', '')` 并正常关闭，再分别修改变长字段目录的偏移、长度和重叠位置，重算项目页校验和后重新启动。三种损坏页的 Fletcher-16 校验和均经独立重算有效：前两种 `SELECT payload` 成功返回非 NULL 空串，重叠位置返回 `*`；原始值是 `alpha`。恢复原页后，三种查询均重新返回 `alpha`，同一夹具的 `id` 与空字符串控制正常。隔离的按需读取草稿在这三个样例中也返回了相同错误值。

独立审核检查了保留的修改前后页、23 组 SQL 请求／回复和退出记录；六次私有修改／恢复助手及七次服务进程均正常退出。这个故障注入只针对项目自身磁盘格式的一行和三种变长目录损坏，**不涉及 PostgreSQL 磁盘格式比较**；正常校验和不能证明元组内部目录合法。当前损坏检测缺口尚未修复，也不能由此推断所有损坏类型的行为。

<a id="row-read-page-pin-20261108"></a>
## 2026-11-08：按行号读取的页帧生命周期复核

旧版 `readRowByRid` 在复制行数据前解除页帧 pin；若解除后该帧被淘汰或重新使用，指向页内数据的指针存在失效风险。本次未动态复现该失效窗口，不能称已证明发生过数据错误。旧版原生测试使用实际 16 帧、400 行和 18 个页，普通读取及可见行读取在分配失败时均出现目标页 pin 从 0 留在 1；测试显式解除遗留 pin，两个独立进程分别以退出码 1 记录缺陷。早期一次两帧配置请求未生效，实际使用了默认 256 帧；该记录保留，不作为 16 帧结果。

修复使普通读取在复制结束前保持 pin，两个读取方法均在异常退出时释放 pin。同一原生测试中，NULL 位图、普通行和可见行的三个分配失败点均保持 pin 0→0，随后重试成功；测试已加入 `tests/`。私有 PostgreSQL 18.6、基线和候选的 31 条查询／事务／冷重启动作中，基线与候选完整响应帧 31/31 相同；除两条 EXPLAIN 计划文本外，其余 29 条与 PostgreSQL 的所测结果、类型、SQLSTATE、标签和事务状态一致。检查包含 NULL、空串、索引查询、更新、删除、回滚和 20 KB 大字段；独立审核重新解码了完整帧并核验实际退出及输入哈希。成功路径已清理私有 TOAST 文件，无法事后重新读取其文件哈希。

另在三个私有实例分别提交数据、执行未提交的 UPDATE／DELETE／INSERT 后，终止自有服务并冷重启：三次被终止服务的实际等待状态均为 `-9`，重启后正常退出；已提交行、NULL 和 20 KB 大字段保留，未提交变更消失。23 条动作中基线／候选完整响应帧相同，除一条 EXPLAIN 计划文本外，另 22 条与 PostgreSQL 的所测语义一致；独立审核重新解码了全部帧。该测试只覆盖一个进程终止时点，不能代表断电或全部 WAL 崩溃位置；PostgreSQL 后台进程未逐个记录崩溃等待状态。

pin 防止缓冲帧在复制时被淘汰，并不单独提供页内容读写锁或 MVCC 可见性；并发写入、页池关闭和损坏元组的 NULL 位图校验等仍需分别验证。故障注入只覆盖所测分配点，不代表整库异常安全。此记录不改变功能账目状态。

## 2026-11-08：普通表达式按需读取隔离原型

隔离内存原型采用单次求值会话传递列读取，尚未接入产品。原生正向测试及 14 项反例测试通过；其中 3000 次求值样例的求值器长期生成列缓存条目保持为零，不能据此推断所有工作负载的内存行为。生成列绑定曾改变求值器引擎引用，成功、异常和重入三个反例先失败、修订后通过；但测试的初始引擎引用均为空。独立复核了源码与测试产物哈希、实际退出记录和补丁快照，未独立重建二进制。原型仍拒绝真实引擎和生成列函数，尚未验证真实 SQL、存储、TOAST、并发、元数据变化、sanitizer 或 PostgreSQL 对照，不代表相关缺陷已修复。隔离源码与测试材料只保存在本机忽略的 `build/`。

<a id="zero-projection-argument-audit-20261108"></a>
## 2026-11-08：零宽查询与函数参数差距复核

以 PostgreSQL 18.6 和完整 CMake 基线 `70f941e0…` 运行 52 项普通 simple-query：45 项具备可比夹具，其中 12 项语义一致、33 项有差异；另 7 项因本项目零列表 INSERT 前置失败而不可比。普通表的 `SELECT FROM` 在命令标签分别为 `SELECT 3` 和 `SELECT 2` 时没有发送对应的零字段 DataRow；PG 分别实际发送 3 行和 2 行。空零列表的 `SELECT DISTINCT *` 和尾逗号错误在 PG 为 `42601`，项目却成功。零列表的写入、撤销和恢复问题仍未修复。

私有大字段故障控制中，先确认选中 TOAST 列可读取，再暂时隐藏自有 TOAST 文件：选中列查询和不选该列的空投影均返回 `XX000`，说明当前空投影受未选字段影响。文件已恢复到相同设备、inode、大小与 SHA；没有在恢复后再次执行 SQL 读取。此测试只涉及私有目录，不证明所有列需求路径。独立审核重新解码全部请求／帧，参考 PG 与候选服务、监督进程正常退出。

普通表 49 条查询对照还发现两个错误成功值：`upper('we''ird')` 和 `length('we''ird')` 返回 `WE`、`2`，PG 返回 `WE'IRD`、`6`；`upper('prefix:' || t)` 在所测各行均返回 `PREFIX:`，未保留行值与 NULL。另两条空结果中的常量除零在 PG 报 `22012`，项目返回空结果。所测 INSERT SELECT、UPDATE 和 DEFAULT 及冷重启后的数据与 PG 一致；这不证明所有写路径均无类似缺陷。

两个隔离候选均未进入产品：单次查询语法缓存的 49 条完整协议帧与基线一致，193 个单点 C++ 分配故障检查通过，但未证明性能收益；单独修正参数切分则引入 `replace('a' || '', 'x', 'y')` 回退，PG／旧版返回 `a`，候选返回错误值。候选的首轮驱动源码后来被覆盖，原 SHA、请求、完整回复帧和退出收据仍保留；独立审核依据这些帧确认反例，不能把现有驱动冒称当时源码。语法缓存故障测试限于单线程辅助对象，不代表整库内存故障；完整测试套件未运行。原始数据只在忽略的本机 `build/`，不随 Git 分发。

<a id="numeric-log-decimal-20261108"></a>
## 2026-11-08：numeric 十进制对数验证

`ln(numeric)`、`log(numeric)`、`log10(numeric)` 和双参数 `log` 使用十进制算法，浮点重载保留浮点路径；旧版高精度默认值曾写入错误成功值。完整 CMake 单线程构建禁用 OpenSSL 以匹配本次旧版配置，实际退出 0；源码快照和 3,491 个输入哈希已核对，程序 SHA-256 `70f941e01de551dcaa0ea58586d4c8ecb5661de71f9b611c9a395564d5228b0c`。根目录默认程序未替换。

算法参考 [PostgreSQL 18.6 numeric.c](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) 的十进制对数实现。[SQLite 数学函数](https://www.sqlite.org/lang_mathfunc.html)使用近似结果并在域错误时返回 NULL；[DuckDB 对数实现](https://github.com/duckdb/duckdb/blob/v1.5.6/extension/core_functions/scalar/math/numeric.cpp)使用 double，因此二者不能作为 PostgreSQL numeric 的逐位参考。

最终程序对此前真实 PostgreSQL 18.6 捕获的 318 条 SQL 逐条重放：316 条的值和 scale、OID、SQLSTATE、命令标签与 Ready 状态一致，其中 285 条完整响应帧相同，31 条错误诊断帧不同；`ln('1e-999'::numeric)` 与 `log10('1e-999'::numeric)` 因项目 Numeric 容量限制返回 `22003`，PG 可返回结果。该轮复用已捕获的 PG 帧，并未重新启动 PG。最终程序的 54 条整数、浮点、numeric 混合重载与 PG 逐项语义字段一致，42 条完整帧相同，另 12 条错误诊断字段不同。最终程序另通过 52 项普通 SQL、DEFAULT 写入、事务回滚和冷重启检查；私有 PostgreSQL 参考测试通过 49 项，成功响应未逐条留存。

另用 v2 混合链接候选与真实 PG 对照 20 条舍入边界、8 条最高 997 位输入以及 12 条内部半位构造，完整响应分别为 20/20、8/8、12/12 一致；后二组只作正确性检查，不作性能结论。原生侧选定的 8 个测试均通过，其中数值超越函数范围入口检查 57 项；它们使用混合链接候选，格式整理前后非注释 token 相同。最终源码的除法、平方根等原语以独立整数参考重算 1,528 项，普通及 ASan/UBSan 构建各通过 1,528 项；插桩范围限于隔离原语，不代表整库 sanitizer。上述主要结果均经独立审计；完整回归套件未运行。

首次协议测试因就绪检查漏认通配地址而退出，服务实际正常退出；新增消息断言的两次测试也因项目错误文本有时附加 SQLSTATE 后缀而失败，修正测试后通过。失败记录均保留。部分现有错误传递路径在消息正文附加 SQLSTATE，PG 的消息和其他诊断字段仍不同。PostgreSQL 的长除数近似除法与本实现的精确除法在内部模型上可以不同，所测 SQL 一致不证明全输入末位一致；精度和 scale 仍各限 1000 位。零列缺陷仍未修复。数据、原始帧及审计只保存在本机忽略的 `build/`，不随 Git 分发。

<a id="d43-signature-cache-20261108"></a>
## 2026-11-08：函数签名缓存验证

D43 冻结程序 SHA-256 `f183e701bf15d8ebb7f5f5f700455ebb4da939974d60cc9c1a8f1043265c1997`，按正常 CMake 单线程构建、实际退出 0；62 个冻结对象重新链接后与候选 SHA 一致。64 项选定原生入口均实际退出 0，包含 48 线程首次函数解析、不同参数类型与本地回调隔离；完整套件未运行。D40 与 D43 的 27 组既有协议对照共 1,105 对查询；双解码及独立原始帧逐字节复核均未发现差异，96 个所记录的服务进程均正常退出。 四项端到端回归分别为 130、15、951 和 18 项，均无失败；测试助手对内部服务的末次退出/日志记录仍有限制。 64 行真实列值工作集的 7 条查询在 D40 与 D43 之间完整帧一致，独立 PostgreSQL 18.6 功能预检的 7 条查询也与 D43 完整帧一致；首次 PostgreSQL 预检因客户端不支持 trust 握手而在查询前失败，改为临时 SCRAM 后通过。

函数签名提取组件的分配失败注入中，较早 D42 草稿的 14 个失败点中有 13 个遗留分配，D43 的 18 个失败点均清理干净并可在同一进程成功重试；这是组件测试，不能表示全库 OOM 行为。D41 构建因宿主内存压力主动终止，实际退出 -15；D42 的 27 组内部收集完成但外层包装进程中止，相关记录保留，不作为 D43 的退出证据。

<a id="numeric-log-gap-20261108"></a>
## 2026-11-08：numeric 对数错误成功值（D40/D43 历史）

PostgreSQL 18.6 与 D40 实测：`ln('2.0000000000000000000000000000000001'::numeric)` 分别返回 `0.6931471805599453094172321214581766` 和 `0.6931471805599453`。D40 将其作为 DEFAULT 提交后，错误结果在冷重启后仍存在；`ln`、`log`、`log10` 和双参数 `log` 的高精度输入均有差距。测试及压缩证据（可选本地文件 `benchmarks/numeric-log-gap-evidence-20261108.tar.gz`）包含 PostgreSQL／D40 原始帧、事务和冷重启，以及首次鉴权失败和因内存压力终止 profiling 的记录。

独立 C++ 十进制草稿的 293 项测试中 289 项与 PG 一致、4 项触及项目输入或输出的 1000 位限制；110 项特殊值及边界对照一致。另 112 项半位与进位样本的 C++ 草稿重放实际退出 0，均与捕获的 PG 帧一致；这仍是组件级有限样本，组件二进制与草稿源码的链接关系未独立重建。草稿尚未完成所有舍入、错误映射、数据库协议、持久化和性能验证，**尚未进入生产代码**；PG 近似除法的末位边界仍需审计。D42 与 D43 各自和真实 PG 的 20 项动作复测确认该 DEFAULT 错误跨冷重启保留；驱动均实际退出 0，两轮各自的两个候选服务均 wait 0，PG 分别正常停止。

<a id="zero-column-gap-20261108"></a>
## 2026-11-08：零列查询与零列表的未解决差距

针对 PostgreSQL 18.6 和 D40 的零列生命周期对照中，`SELECT FROM generate_series(1,3)` 在 PostgreSQL 返回三条零字段 DataRow，D40 虽报告 `SELECT 3` 却未发送这些行。对合法的 `CREATE TABLE t()`，D40 的 `INSERT ... DEFAULT VALUES` 失败，`COUNT(*)`／`DELETE` 又把零列表当成不存在。43 项热态、事务和冷重启对照及 11 项初始查询、6 项 UPDATE 控制的原始结果保存在压缩证据（可选本地文件 `benchmarks/zero-column-gap-evidence-20261108.tar.gz`）。

隔离草稿仅证明某些空元组可以写入、扫描和删除；插入回滚曾失败，缺列数据损坏检查、元组身份复用、SAVEPOINT、崩溃恢复及完整 SQL 尚未验证。零宽投影的 DISTINCT 顺序和读取未选中 TOAST 列也存在待验证风险。为避免数据错误，草稿未进入产品；D42 与 D43 各自和真实 PG 的 15 项补充复核确认相同主要缺口，双方服务实际 wait 均为 0；两次因测试 socket 路径和 PG 尚未 ready 而失败的启动也保留，未执行 SQL。不能把局部存储通过当作零列表支持完成。

<a id="d40-numeric-exp-20261108"></a>
## 2026-11-08：numeric 指数与浮点重载验证

D40 冻结程序 SHA-256 `25dad0eef51b8af34e628ead2a9633696cf6847ba026a66954ba3b1c1d53fc7e`。62 个冻结对象依 CMake 的链接顺序重新链接，生成程序 SHA 与候选一致。实际运行的 PostgreSQL 18.6 简单查询文本协议矩阵共 317 条：293 条可表示结果的数值、scale 和类型一致，23 条因本项目 1000 位限制返回 `22003`，1 条两端均为 `22003`；非预期差异 0。原始帧分别以两个解码器核验，服务返回码由 `Popen.wait()` 获得且为 0；该采集未保留服务日志或进程组记录，驱动和独立审计的外层 wait 收据也未保存，历史审计中的 `driver_exit` 字段是硬编码，不作为退出码证据。

浮点签名与持久化的独立协议对照包含 272、18、36、15 项动作，检查数据、SQLSTATE、命令标签、事务状态和类型描述，结果与 PG 一致；四项端到端回归分别为 float 重载 130/130、float 默认值重启 15/15、既有 float8 签名 951/951、numeric exp 默认值重启 18/18，覆盖 `DEFAULT`、回滚和冷重启。端到端控制器记录测试子进程退出，部分内部服务输出由旧测试助手丢弃；独立协议对照另行保存服务日志、退出码和原始帧。高精度组件的 1,018 条随机样本中，994 条可表示结果与 PG 文本及 scale 一致，24 条因项目表示限制返回范围错误；组件级 ASan/UBSan 测试通过，不代表整库插桩。 317 项 numeric exp 的原始帧、1,018 个组件样本及 sanitizer 证据经内容去重后保存在压缩证据包（可选本地文件 `benchmarks/numeric-exp-evidence-20261108.tar.gz`），约 0.94 MiB；解压后运行 `python3 verify_bundle.py`。

27 组既有协议族对照包含 D39 与 D40 各 1,105 条配对简单查询，双解码独立审计未发现变化。63 项选定原生入口全部实际退出 0，涵盖 61 项既有入口及新增的浮点重载所有权和 decimal exp 组件测试；完整测试套件未运行。 本轮协议帧、原生测试终端记录及性能收据另存于附加压缩证据包（可选本地文件 `benchmarks/numeric-exp-validation-performance-20261108.tar.gz`），约 2.41 MiB；包内说明其对既有归档和指定 Git 历史对象的依赖与校验方式。

这些测试是有限样本，numeric 精度/scale 上限仍为 1000；例如 PostgreSQL 可计算 `exp(2303::numeric)`，本项目返回 `22003`。D40 的 numeric `ln`／`log` 高精度计算存在差距，当前状态见本报告首节。D39 曾将一个包含 251 个 base-10000 数字组的合法 binary Numeric 输入拒绝为 `22P03`；D40 尚未重新验证该例，该路径与暂缓的协议范围有交叉。

<a id="d39-numeric-20261108"></a>
## 2026-11-08：定点格式、除法和超越函数验证

D39 冻结程序 SHA-256 `3bf6a4eabb9d6ee0a2a3236ec80d69f1a455ad7af7924ba6a5e30e16fd8e31df`，正常构建实际退出 0。61 个选定原生入口和独立审计实际 0；新增 `numeric_division_inplace_test`、`numeric_tochar_fixed_exact_test`、`numeric_transcendental_range_test`，另按真实新语义调整一项既有默认值测试。完整测试套件未运行。

定点格式的 PG18.6／D37／D38／D39 四方对照每版本 1,365 个动作：1,286 个直接格式、51 个既有默认值事务和 28 个 FMPL 写入／回滚／冷重启动作。D38 在 FMPL 等符号边界曾真实产生错误成功值并持久化；D39 的 28 项目标语义与 PG 一致，修正扩展矩阵中 D38 的 11 项错误。51 项中仍有 6 项既有 PG 差异，复杂模板并非全面兼容；历史 D38 结果和原生失败记录均保留，未被新结果覆盖。

超越函数的 8 组 246 项候选对照、32 项额外类型／默认值对照及 5,997 次直接 evaluator 回放已完成。这 5,997 项回放是 1,999 个 10 的整数次幂分别测试 `log`、`log10` 和二参数 `log`；其中 5,991 项可表示结果的整数值与 PG scale 一致，6 项因当前精度限制明确报错；不等于通用精度兼容。早期经 ExprHelper 绑定的回放真实退出 1，376 项出现 `55P03`，原因尚未归因；随后直接 evaluator 回放范围不同，不能替代那次失败。新增旧版／原型中的无穷符号及模板反例和真实失败均保留。

**D37／D39 历史数据正确性问题：** D37 和 D39 均会对部分合法输入产生错误成功值，例如 `exp(100::numeric)` 与 PG 的数值不同，部分 integer／float8 的极小 `exp` 错误地变为零；这些结果可经 DEFAULT 在热态和冷重启后持久化。部分 numeric 输入已改为明确 `22003`，但 PG 可计算非零结果；不能称为已完整修复。PG 的实际数值范围见[数值文档](https://www.postgresql.org/docs/18/datatype-numeric.html)，格式规则见[格式函数](https://www.postgresql.org/docs/18/functions-formatting.html)。

除法原生旧／新对照及独立 Fraction 样本包含长位数、符号、scale、NaN、无穷和零；正式组件回归 10,045 项通过，Numeric 组件完整 ASan／UBSan 插桩通过，不代表整个数据库经插桩。D37→D39 的 27 个既有协议族独立双解码无未解释变化；不代表全部 SQL／客户端兼容。

本轮压缩证据（可选本地文件 `benchmarks/numeric-func-division-evidence-20261108.tar.gz`）为 17,457,096 字节，SHA-256 `e38a030b4f165f530d1807942790652be18b135635542a31deaefc6f18c71b01`；按内容摘要去重，保留真实回复、失败、源码和测量，不含数据库镜像或 ELF。恢复引用内容需要此前 D34（可选本地文件 `benchmarks/numeric-attribution-evidence-20261108.json.gz`）、D35（可选本地文件 `benchmarks/numeric-tochar-performance-increment-20261108.json.gz`） 和 D37（可选本地文件 `benchmarks/numeric-catalog-evidence-20261108.json.gz`） 三档。三个来源清单未保存历史文件模式，本包只记录生成时的模式；一份旧清单误带且字节已变的无关脚本按包内说明剔除，现行脚本另存。

在仓库根目录校验证据（默认只读，不恢复文件）：

```sh
verify_script=$(mktemp)
tar -xOzf docs/benchmarks/numeric-func-division-evidence-20261108.tar.gz blobs/7f520b3a4e59427d64bcf529a4717f0554793c48d3f40a603f7b8371cba29fb2 > "$verify_script"
python3 "$verify_script" docs/benchmarks/numeric-func-division-evidence-20261108.tar.gz --repo-root .
rm -- "$verify_script"
```



<a id="d37-numeric-catalog-20261108"></a>
## 2026-11-08：NaN、科学数字格式和目录扫描验证

D37 冻结程序 SHA-256 `7b57e3acdfd9b3f3cce8bfbb2ccccdbfa1943ad43c3c9dbd81e09854f8ca0a4f`，正常 CMake 构建实际 0。58 个选定标准原生入口及独立审核实际 0；新 `catalog_publication_scan_test`／`numeric_tochar_scientific_exact_test`／`numeric_div_nan_precedence_test` 分别通过 34／35／25 项。D36 的 56 个选定入口也实际 0；D35 上新增 NaN 回归曾真实退出 1，25 项中 4 项失败；科学格式回归曾真实退出 1，35 项中 23 项失败。未运行完整测试套件。

`div` 专项在 PG18.6、D35、D36、D37 上各执行 82 个 simple-query 动作，D37 与 PG 的行、SQLSTATE、命令标签及 Ready 状态一致；D35 的 9 个差异动作包括 2 个 NaN／±0 与 7 个默认值／事务／冷态派生结果。表行描述存在 10 项原始 T7 差异，不是全协议等价。另有 11 项失败事务／保存点控制以及 12 项有效格式的扩展协议与二进制数值控制；NaN 的 numeric OID1700、格式1和载荷与 PG 一致，3 项已存在的除零错误描述／帧仍不同，不推断其内部阶段。

简单科学格式按类型选择精确十进制：numeric、decimal、bigint／int8 使用精确舍入，int2／int4 和浮点保持原路径。PG、D35、D36、D37 各 210 项简单模板查询中，D37 与 PG 的行、状态、标签、Ready、T7 均一致；相对 D36 有 151 项行为变化。另有各 47 项默认值、UPDATE、批量插入、ADD 回填、保存点和冷重启控制，D37 目标场景匹配 PG；4 项非目标复杂模板仍有 PG 差异，表描述仍有 17 项原始 T7 差异。G1–G7 的额外研究以及 D35 旧失败均保留。

目录扫描只在 Linux 的 `O_PATH` 可用时使用单次打开目录、逐文件 `fstatat(..., AT_SYMLINK_NOFOLLOW)` 与结束前路径身份核对；打开或 `fstat` 失败回退旧扫描。D35 与 D37 原生控制分别 34／34，D37 的定向扫描切换控制 40／40；涵盖跨进程文件发布、dirty 冲突、缺失／软链／目录替换、可遍历但不可读目录和描述符耗尽。初始原型在描述符耗尽时真实失败，回退方案修正后通过。一次扫描过程中换出又换回目录，以及某文件被检查为不存在后才出现，仍可能本轮未察觉，后续扫描才发现；它不是线性一致的证明。两服务同时打开同一隔离库的尝试被原有独占锁拒绝，单服务三连接、DDL提交／回滚及冷重启对照共34份回复一致。

27 个既有协议族的 D36→D37 1,105 对回复逐动作核对，无未解释变化；记录不等于所有客户端和 SQL 路径均兼容。1000 位内部上限、普通 `to_char` 的超长定点模板、复杂科学模板以及无结构 DEFAULT 回退仍是差距。数值范围参照 [PostgreSQL 18 数值文档](https://www.postgresql.org/docs/18/datatype-numeric.html)，格式语义参照 [PostgreSQL 18 格式函数](https://www.postgresql.org/docs/18/functions-formatting.html)。

本轮压缩证据（可选本地文件 `benchmarks/numeric-catalog-evidence-20261108.json.gz`）为 12,424,374 字节，SHA-256 `788ec9321d87e402eedc569ebed4fc59dbe495a0aeaea1716660ff8bf65eea11`；包含专项原始帧、失败、源码差异、性能与审计，不含数据库镜像和 ELF。部分内容按摘要引用此前 D34、D35 两档，完整恢复需同时保留 D34 基准（可选本地文件 `benchmarks/numeric-attribution-evidence-20261108.json.gz`）和 D35 增量（可选本地文件 `benchmarks/numeric-tochar-performance-increment-20261108.json.gz`）。



<a id="d35-numeric-tochar-20261108"></a>
## 2026-11-08：数值范围、余数和 to_char 默认值验证

D35 候选 SHA-256 `057eec81c559a80e0d416a84a578bdedfeab5c849b0bf7866b91c9f01a7b3006`，正常 CMake 构建和外层协调进程实际退出 0。55 个选定标准原生入口、一个独立二进制入口实际退出 0；包括新 `numeric_tochar_default_range_error_test` 的 13 项、`numeric_div_range_error_test` 的 89 项和 `numeric_arithmetic_range_error_test` 的 55 项检查。未运行完整套件。

11 组协议计划包含原九组每版本 232 个 SQL 动作，外加 `to_char` 14／35 动作；对照、原始回复和独立双解码审计均完成。下表的差异是测试动作数，不是独立缺陷数；多条查询可能因同一根本原因而不同。

| 协议组 | 每版本 SQL 动作数 | D35 相对 PG 的差异动作数 |
|---|---:|---:|
| 数值范围与 DEFAULT | 51 | 28 |
| ADD COLUMN 原子性 | 21 | 4 |
| div/mod 默认值 | 14 | 5 |
| 条件求值 | 25 | 8 |
| 条件求值 EXPLAIN | 7 | 5 |
| 截断商与余数边界 | 58 | 6 |
| 合法 1000／1001 位 | 15 | 5 |
| 带符号余数与事务 | 21 | 0 |
| NaN、无穷和零 | 20 | 1 |
| to_char 原始专项 | 14 | 9 |
| to_char 扩展专项 | 35 | 21 |

D30 与 D35 的 26 项既有 numeric 入口各自构建及运行，52 次程序实际退出均为 0，独立审计完成。原生 DEFAULT 的 11 类对照仅 `to_char` 范围错误由写入原文改为 `22003`；已测的 `(`、`[]`、`[1,2)` 和 `[one, two` 等旧式字面量字节保持。

原九组 D35→D34 动作无变化；原 27 族对照完整 T7、错误与通知无未解释变化。`to_char` 两组 D35→D34 分别有 9／21 项预期变化，包含事务状态和后续读取的派生变化。D34 对 `to_char('1e999'::numeric,'9.9')` 的默认值插入及 ADD 回填会成功保存 SQL 源文，热态、保存点和冷重启复现；新增原生测试在 D34 真实退出 1，13 项中 6 项失败。D35 对已测输入返回 `22003`，直接查询、INSERT／UPDATE DEFAULT、多行插入、失败事务与保存点均核对；ALTER ADD 失败后列未发布、两条旧行不变，冷重启仍保持。PG 对此输入返回 ` #.#`，并非等价行为。

原九组仍有既有差异：项目可能先在输入或中间计算触及 1000 位限制，令后续错误优先级、ADD 列存在与否及查询结果和 PG 不同；EXPLAIN 的 5 项差异为计划输出比较，不能推断运行阶段或性能。合法 1000 位 `div`、`mod`、`%` 的选定结果和冷热 DEFAULT 现可与 PG 对齐；1001 位 `div` PG 成功、D35 返回 `22003`。`div(NaN, 0)` PG 为 `NaN`，D35 为 `22012`。

数值解析存在其他吞掉范围异常或无结构失败回退路径；本轮不声称所有 numeric 函数或所有默认值安全。对 native 中恰似越界 SQL 表达式的旧原文字面量，处理结果会从写入原文变为报错。普通和 SERIALIZABLE 活动事务退出、恢复与 SSI 仅为选定控制；ASan 为运行时库拦截，不是全核心插桩。

D31 原始启动器遗漏测试曾失败，单项补测不代替原始失败；D32 的大商测试曾真实失败；D33 的大数余数／默认值错误及 D34 的 `to_char` 原文写入均保留。D34 自包含压缩证据为 numeric-attribution-evidence-20261108.json.gz（可选本地文件 `benchmarks/numeric-attribution-evidence-20261108.json.gz`），19,503,240 字节，SHA-256 `f58db3aec6bcbb5a0da4309bc8c99010c4b87a444153d715c989fe0d44ef0828`；包含真实协议帧、失败和源差异，不含 ELF／数据库镜像。D35 结果、正式性能窗口和后续回归另存于增量证据（可选本地文件 `benchmarks/numeric-tochar-performance-increment-20261108.json.gz`），6,771,752 字节，SHA-256 `6b8fa6d5369bc5ec130af882955de5696b2db6ffb98d0be6800dd4558a3154c5`；其中相同内容按 SHA 引用前述 D34 档，完整恢复需要两档。为控制体积，3,822 条旧版已通过测试的逐项日志／fixture 明细未入包，汇总与精确省略清单保留；首次过大归档尝试真实失败也有记录。



## D30 目录投影及事务退出验证（2026-11-08；full suite=false）

本轮对普通 `pg_attrdef`／`pg_depend` SELECT 使用实际目录字段的按需快照，声明与数据在同一把锁下复制；公共完整快照仍保留默认表达式和依赖。`pg_attrdef.adbin` 的 PostgreSQL 节点树仍未实现，不声称目录完整等价。活动事务与 SSI 登记改为进程寿命，避免全局数据库对象退出时访问已析构的登记容器。

D30 实际通过 52 个选定标准原生入口及 1 个独立二进制入口，合计 53；23 组协议与 D28 的 994 条成对回复在行、tag、SQLSTATE、Ready、T7 和错误／通知上相同。针对投影的 PG／D27／D28／D30 热冷对照共 76 条回复，按实际 OID 对应后选定行、tag、SQLSTATE、Ready 无差异，但 PG 原始行描述符 T7 仍有 4 项差异。完整发现审计的 2,023 条回复包含历史和参照，不能说成 2,023 条新测试；未运行完整测试套件。

D28 新投影测试因误以为 ALTER 后目录行顺序不变而断言失败，原进程真实退出 `-11`；隔离 ASan 运行时拦截重放实际退出 `-6`（未强杀），报告活动事务登记容器在退出时二次释放。D29 修正测试的列身份断言，但未修生产退出问题；D30 对普通及 SERIALIZABLE 活动事务正常退出、重启后未提交行不可见／已提交前缀保留、后续写入提交作了实际控制，普通和 ASan runtime-only 均实际退出 0。后者仅加载 ASan 运行时库，不是全核心插桩；记录保留原有失败。

已知缺陷仍未修复：合法默认表达式 `(('1e500'::numeric * '1e500'::numeric)::text)` 在 PostgreSQL 18.6 得到 1001 位结果，而 D27／D28／D30 会把 SQL 源文写入 TEXT；现有无约束 numeric、持久默认值来源和无 SQLSTATE 回退均需继续修复。并发对照中 PostgreSQL 可在另一会话 DDL 未提交时立即读取旧目录，D27／D28／D30 的同类查询等待超过 5 秒，ROLLBACK 后才返回；未采集线程等待栈，库级锁路径只是依据代码和时间顺序的推断。

D28／D30 的 SSI 三个同源入口各实际退出 0，6 份输出及退出状态一致；这是选定对照，不证明全部并发语义。两份正式协议脚本实际退出 0。完整恢复、异常、协议和性能记录见[性能报告](performance-report-2026-10-30.md#d30-catalog-transaction-evidence-20261108)。


## D27 DEFAULT 运行时错误与快照验证（2026-11-08；full suite=false）

本轮修正 INSERT 遗漏列 DEFAULT 求值中已有 SQLSTATE 或有效结尾 SQLSTATE 标记的错误传播，并对 substring 负长度保留 `22011`；目录声明读取按需省去 DEFAULT 对象图复制，公共默认快照仍完整。没有 SQLSTATE 且没有有效标记的旧/native 求值失败仍可退回原始字面量；域、旧数据及全部错误类型不构成全面兼容承诺。

D24 的 `catalog_default_snapshot_demand_test` 实际退出 `-11`，诊断指向进程退出时内置目录声明生命周期问题；D27 的 ASan 只注入运行时库而非全核心插桩，该控制正常退出 0，不能称为完整 ASan 构建。D26 的 `regexp_replace('abc','[','z')` DEFAULT 在热态和冷重启后均错误写入表达式文本；D27 返回 PostgreSQL 的 `2201B` 且未写入行。历史失败记录保留。

最终 D27 49 个常规原生入口加 1 个二进制控制，共 50 个实际退出 0；22 个协议族独立审计覆盖 1,998 SQL、76 个正常结束 Main。五族 DEFAULT 错误独立对照记录 342 SQL、48 个正常结束 Main，所比较语义字段没有候选差异；两个族的原始行描述符 T7 仍有差异，不能称为完整 wire 或 PostgreSQL 等价。未运行完整测试套件，功能仍为未接受草稿。

五族的 D23/D24 标记错误、substring 类型、无结构错误没有捕获 trace，归档明确记作 `NO_TRACE_CAPTURED`，不能推断运行或通过。测试涉及真实插入、事务/保存点、失败后的可见行和重启；各边界以压缩包内原始脚本、请求、响应、退出回执为准。性能另见[完整报告](performance-report-2026-10-30.md#default-runtime-snapshot-evidence-20261108)，不将个别样本推及整体。


## 最新 P43/D23 草稿验证（2026-11-07；full suite=false）

46个选定原生入口实际0；新回归目录36、绑定26、生命周期61项均通过，包括真实DDL／DML、所属表保留、失败TEMP创建清理、SERIAL默认依赖、savepoint／外层回滚及冷目录读。身份35条、目录9条正式协议脚本通过。

主50条对照取得选定语义闭环，扩展32条保留两处差异；15族既有模型和所有原失败继续记录。新审计核对214份SQL回复观察（含先前D20主对照50份）、10个正常Main及4534个闭库文件，实际OID和完整T7差异单列。真实旧数组控制61条观察、594行／4018单元，21条操作链的全T7在真实表OID对应后相同。新系统目录增加的21条本地声明依赖独立核对，旧依赖完整保留；未宣称该系统图与PG相同。全套未运行、性能NOTRUN。[完整证据与边界](performance-report-2026-10-30.md#attribute-default-objects-draft-20261107)。


<!-- P43-D20 unaccepted draft checkpoint -->
## 最新 P43/D20 草稿验证（2026-11-07；full suite=false）

42个选定原生入口全部actual0。新增数组回归的56项及新进程首次启动通过，覆盖完整预检、已发布冲突拒绝、存储／排序规则和typmod保留、已有依赖及逻辑类型声明。身份35条、目录9条正式协议脚本实际0。

真实闭库D16映像经完整字节／模式／SHA核对后升级；专项共61条SQL观察、594行／4018单元／6NULL、41398请求回复字节和9个正常Main，两个独立解码器核对。旧库21条完整操作链在实际表OID对应后全7字段T7及值／状态／tag／Ready与PG一致；原D19在第10条断连的93B不完整回复原样保留，不补造Ready。宽范围15族对照仍保留既有差异，不能称为全部PG兼容。详见[本轮报告](performance-report-2026-10-30.md#physical-array-catalog-upgrade-draft-20261107)；性能NOTRUN。


<!-- P43-D18 unaccepted draft checkpoint -->
## 最新 P43/D18 草稿验证（2026-11-07；full suite=false）

39个不同原生入口（38个常规入口加 REGCLASS 二进制回归）均实际退出0；新增目录排序规则测试60项、类型物理属性测试50项均通过。两份正式简单查询脚本分别验证35条身份冲突和9条目录协议用例，均实际0。已登记686个唯一驱动／666份独立E2E，库存检查通过；这不是全套686项或全部C++测试通过的声明。

主对照保留1701条 PG／D18 SQL观察、48个正常Main、1979行／11185单元／208NULL及411247请求回复字节。专项 PG／旧D17／新D18／真实旧库升级另有67条SQL观察和1条版本控制；当前17条及升级后16条的完整7字段T7／值／状态／tag／Ready匹配实际PG参照，旧D17的10处差异（含2次CTE错误）保留。宽范围对照仍有未映射真实OID和实际功能差异，不称全部PG模型相同。

测试文件现2422份：原2405份中2399份逐字节不变，6份按真实PG契约调整（身份START10预期、4份旧冷目录夹具、34普通字段与6系统字段的分别检查），原失败记录保留；新增14份CPP、2份Python、1份头文件。P43/D14编译失败、D15错误候选、D16／D17夹具失败及审计器首轮假设错误均保留，未改写为成功。完整范围和数据见[草稿报告](performance-report-2026-10-30.md#identity-sequence-catalog-draft-20261107)与压缩证据（可选本地文件 `benchmarks/identity-sequence-catalog-draft-20261107.json.gz`）。


## P42 最新有限验证（2026-11-07）

新正式`read_transaction_publication_test.cpp`：旧版38项中15个新增优化要求失败、冷开数据成功；C1的38项全部成功。独立核对两版16份完整原生观测与55条WAL记录。另32个既有原生入口旧／新各30个0，TOAST在604行断言-6、WAL追加故障测试300s未完成并由本任务执行器终止-15，两版全部保留且不计通过。加新回归后C1的33个不同入口为31个0、2项未通过，full suite=false。

实际PG18.6／旧／新各95条SQL完整模型通过，旧新95份请求回复逐字节相同；六份产品闭库WAL共475条CRC／prev链核对0。TEMP提交动作、序列、事务DDL、读后写、失败事务、RR并发与崩溃后完整值／NULL均保留严格检查。性能前还有10个不计时场景、366条完整SQL、20个Main0通过。621次新正常成本及全部135行比较在[报告](performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)，任何负向不排除、不重采。

原2404测试字节不变、新增1后2405（顶层CPP1138／全部CPP1143）。源251、Markdown754及725保护记录保持；原273状态及291条历史不变，只追加partial第292条，Goal active。

<!-- P41 large-varchar-toast-search begin -->
<a id="large-varchar-toast-search-current"></a>
## 2026-11-07：长VARCHAR全值、冷开及性能验证

两个新正式原生测试验证完整数据。large_varchar_toast_test在C6三种模式各setup／cold1／cold2，共9个新进程子阶段全部0，覆盖更新返回完整行、回滚、越界原子拒绝、删除、VACUUM／FULL、提交后DML、TRUNCATE、索引RID与NULL位图。独立解码C6的29份完整观测及旧版2份成功部分观测，共31份／140行／420单元／106 NULL／11,200,242字节；旧版三种setup为1、六次冷开NOTRUN，属于不支持准入，未写成数据损坏。新TOAST布局测试在旧bf9与C6均0，两版各2个实际新子进程，180个数据页／544个存活分块的全部二进制值、头、Fletcher-16、页槽RID与朴素串行first-fit模型相等，短末块复用早期空洞，删除及冷开正确。其原始二进制API输入包含NUL，不能理解为SQL TEXT允许NUL。

相关48个原有正式测试按当前要求：46个actual0；toast_test仍在604行 !corruptScan.open() 断言actual -6、后续NOTRUN；declared_type_cold_binding_test旧bf9与C6都actual1，12项中2个初始catalog条件失败，保留OPEN。全套未运行，full suite=false。原type_registry_test把65536声明当错误，旧源码在C6实际-6的首次观察保留；依据已冻结PG声明范围，扩充为65536／10485760成功及10485761／非法修饰符拒绝，更新源码在旧版-6、C6为0。没有删除负向或改掉其余要求。加上两个新测试，共50个不同正式测试，当前48个0和上述两个失败；另外的历史原断言失败单列保存。旧26项对照来自相同bf9正常核心／源码的P40实测，另外22项旧版在本批真实重跑；70个原源码终态及全库文件／模式独立核对。

新141条VARCHAR SQL在独立PG18.6、旧bf9、候选C6均完整执行，三角色共423条核心SQL、305行／1249单元／132 NULL、228,538,937字节；10个正常Main0及2个预期SIGKILL -9。全值、顺序、重复数、NULL、状态／tag／Ready和全部七个描述字段与实际PG核对，关系OID只用各自真实探针映射。C6普通数据要求通过，仍有17个pg_class来源描述差异，以及3个大常量ADD DEFAULT的PG实现限制差异：PG对70000字节常量报54000，随后读取／DROP列报42703，项目接受并正确存取；这些差异保持开放，strict PG=false。137条V1参考模型的4个假设被真实PG否定，首次actual1及全部原始数据保留；141条V2在任何候选执行前冻结，另加4097字节默认值成功控制，没有按候选结果降低要求。

原72条TEXT／VARCHAR SQL另用本批新PG参照核对，三角色216条核心SQL、600行／2292单元／96 NULL、96,178,911字节；7个正常Main0与2个预期-9。原3个VARCHAR声明／写入差距修复，4个catalog来源描述差距仍在。22／62／72／28及wide OID控制共185条新完整请求，2588行／11613单元／969 NULL、45,817,003字节、8个正常Main0与1个预期-9。相对P40只有上述3条VARCHAR成功结果改变，其余请求回复逐字节一致；62条原9项与28条原3项PG差距保留。以上计数按各队列给出，72条复用于185桥接，没有重复计算成新的SQL执行。

六种既有FULL专属有限故障计划在C6均通过，保留同一真实透传钩子字节：120条完整SQL、4条中断FULL、10400行／48966单元／3696 NULL、64,393,755字节、4个预期-9与8个正常Main0、6285映像文件。6087条／47,972,984字节WAL的CRC32C／prev链及COMMIT／ABORT／未提交边界独立核对。它们没有重开用户已暂缓的通用IO／分配器／保存点矩阵。

所有正常窗口关闭后，项目DUMP扩展补测15条完整SQL、3个正常Main0：有界／无界VARCHAR及两类数组的真实逻辑导出，在全新数据库恢复并再次冷开，全值／NULL／全部七个描述字段正确。只验收这组类型声明与值，不声称项目DUMP已完整保留所有PG对象／约束。

诊断不计正常成本：C2和C3在141条计划中均完成60条，第61条ALTER请求已发且60秒无回复，其后80条未发、全部冷开NOTRUN；两个Main均正常关闭0。C2／C3闭库失败映像和全wire分别保留；映像在超时后正常关闭保存，不能当作故障瞬间或零检查点崩溃证明。C3只对自己的Main允许父进程后代GDB附加，四次真实栈显示writeToast反复访问并校验缓存页，不能写成死锁证明。系统sudo非交互安装失败，GDB由下载包解到自有临时目录，未更改系统ptrace设置。C6全部141条在无调试器下完成。另一次相同原生数据的strace，两版toast.dt pread64都是364次，请求2,981,888字节、实际读1,499,136字节；没有磁盘读调用数减少的证据。新正式测试最初日志写CRC，窗口后仅修正为实际Fletcher16并重新运行两版；断言、模型、生产程序和1680个时钟未改变，原日志保留。

本轮1680次新正常计时：159个实际正常Main0、3288条完整SQL、467859行／1695258单元／121014 NULL、1,090,713,993请求回复字节、22881个闭库文件。五组采集器和五组独立归约器实际0；窗口内没有本任务编译、调试、插桩、压缩或其他SQL，自然缓存、不绑定CPU，不声称宿主机全空闲。墙钟／客户端CPU覆盖发包到ReadyI，服务器CPU为整个Main并包括后台线程。全部样本一次执行、0排除／0重采；P40原1545次观察保持关闭和原样。本轮是新的程序／时间窗口，不能替代旧负向。

负向保持OPEN：新长值DELETE RETURNING墙钟43.553088ms，+9.954%／+23.830%，服务器CPU+67.962%／+39.067%；首次VACUUM墙钟25.753918ms，+22.574%／+1.265%；FULL墙钟218.226818ms，+32.204%／+21.215%，服务器CPU+7.756%／+1.774%。新增完整值读取墙钟+2.080%／-2.014%，结果混合。通用270项矩阵的30个区域，墙钟6低于两旧／18高于两旧／6居间；服务器CPU10／8／12，客户端CPU6／14／10。没有排除、重采或把漂移归因为已证实的产品原因；全部负向与原因继续开放。

正式库存2404个文件（1137顶层／1142总C++），2401个旧测试逐字节不变、一个类型注册测试按上述范围扩充、另加两个新测试；注册E2E684／独立E2E664不变。生产251个文件，改6个cpp并加CharacterColumn.h，正常CMake C++17/O2程序C6为587f898d，旧bf9ad7ae、更早c8ca0215，61核心对象冻结；没有靠升级C++23宣称提速。默认425165af不变。754个Markdown路径／725份保护记录保留，仅已有8文档插入说明；原273项及22 complete／166 partial／70 unverified／15 deferred_by_user不变，290条旧历史原样，新增partial第291条，IDX-07仍unverified/evidence[]。全部用户暂缓范围不变。Goal active，直接master提交，未推送或替换默认程序。下方各批均为各自历史版本。 [全部225行性能及原始证据](performance-report-2026-10-30.md#large-varchar-toast-search-20261107)。
<!-- P41 large-varchar-toast-search end -->

<!-- P40 vacuum-full-relation-snapshot begin -->
<a id="vacuum-full-relation-snapshot-current"></a>
## 2026-11-07：FULL关系快照、回退与全部成本验证

新增vacuum_full_relation_snapshot_test，以完全相同源码链接旧c8ca与正常C1核心。两个模式各有256行目标表／删除后16行、12行无关表、真实脏缓存、主键／二级／hash／bloom索引、70003字节以上TEXT、UTF8、空串／字面NULL／SQL NULL。旧版父actual1：6个优化断言失败，两次setup为1、四次冷开均0；所有热态／冷态完整值和RID NULL位图已正确，不是旧版数据损坏复现。C1父actual0且6子阶段全部0：成功模式实际10份同inode／nlink≥2物理备份；故障钩子对10次硬链接实际返回EXDEV，随后完整复制回退并通过热态及两次新进程冷开。无关堆同步2→0，无关脏页保留给自身owner，之后自身flush正常完成。所有拦截实际调用真实系统同步，未跳过fsync；EXDEV是显式故障控制，不冒充真实跨文件系统部署验证。

C1本批重新执行26项相关原生测试：12项WAL／身份／出生／退休／redo／UNLOGGED／TRUNCATE、10项长字段／VACUUM／投影／视图、热态vacuum_full_test及既有两个FULL恢复测试通过，合计25项actual0。既有toast_test仍在604行 `!corruptScan.open()` 断言actual -6，后续NOTRUN；未修改预期，full suite=false。旧c8ca的26个对照终态来自P39已认证实际运行，逐项核对相同冻结源码、250生产文件、61核心对象和正常ELF后复用，没有声称本批重跑旧版26项。

既有vacuum_full_cold_recovery_test在C1的6子阶段实际为0／0／0／-9／0／0：包括一次预期强杀，不能写成6次全0。堆352256字节（43页）压到32768字节（4页），随后提交1MiB TEXT更新、插入、删除，关闭／强杀后连续两次新进程冷开全值通过。两种模式各597条／4986712字节WAL，共1194条CRC32C与prev链核对；旧代次578镜像、最大块42，新代次7镜像，0个checkpoint。既有generation测试10子阶段均0，覆盖首次堆WAL前有效空09 schema、三次FULL／重命名、空表两次FULL／后续DML；最终身份2／4／3、0x23提交边界及计数器核对通过，0个checkpoint。

原22、62、72、28条SQL及实际wide OID控制全部重新执行，共185完整请求／2588行／11613单元／969NULL／45,817,233请求回复字节，8个正常Main0和1个预期SIGKILL -9，2315个闭库文件核对。全部完整请求与回复逐字节等于P39真实c8ca观察，再由独立解码器检查完整值／NULL／全部T7／错误／NOTICE／tag／Ready。原PG18.6参照逐字节复用，未声称本批新跑PG；62条中的9项、72条中的7项、28条中的3项SQL子分区差异继续开放，strict PG=false。

六种FULL专属有限故障控制在C1均首次尝试通过：schema发布前强杀、发布后提交前强杀、COMMIT后清理前强杀、发布报错后回滚schema期间再次强杀、提交后清理失败、回滚后清理失败。共120条完整SQL与4条真实中断FULL、10400行／48966单元／3696NULL／64,393,755字节，4个预期SIGKILL -9、8个正常Main0，6285个实际映像文件，一个预期XX000。6087条／47,972,984字节WAL独立核对CRC／prev链、COMMIT／ABORT／未提交边界和代次不可复用；两种清理失败后的后续DML与显式CHECKPOINT顺序及冷开全值正确。使用P39已接受V2钩子的同一字节，仅初开进程插桩，冷开正常C1；P39原V1漏拦截remove的失败属于历史保留，不是本批重试，未覆盖原记录。

在正常计时前，使用真实fsync／fdatasync／msync透传钩子核对FULL工作量。旧c8ca固定／单长／多长各58次同步，其中8／6／6次属于无关关系；C1为50／52／52次，无关关系均0。逐路径原始日志、实际PID／线程、返回值、完整SQL与闭库映像保留。C1诊断墙钟438.800／458.549／502.184ms，明显高于旧版；诊断时可能与本任务编译重叠，明确不能作为正常成本或线程独占成本证据。只从这些诊断接受实际工作量减少，不能用减少的系统调用数代替运行时间结果。

全部正常计时1545项／129个正常Main0／3003完整SQL／467094行／1693173单元／120549NULL／911,125,308请求回复字节／19656闭库文件，四个采集器及四个独立归约器实际0。窗口没有本任务编译、压缩、插桩、剖析或其他SQL；自然缓存、不绑定CPU，不声称宿主机全空闲。墙钟和客户端CPU覆盖socket至ReadyI；服务器CPU为整个Main并包含后台线程。所有原始计时一次执行，0排除／0重采。

明显负向保持OPEN：首次普通VACUUM多长字段墙钟C1中位67.010218ms，旧c8ca首测30.951480ms／回测25.722458ms，即+116.501%／+160.512%。原三次样本分别为C1 [71.510152,26.679347,67.010218]ms、旧首测[35.992784,30.951480,25.821788]ms、旧回测[25.722458,23.927581,29.365169]ms，全部保留。单长字段大批重新插入的墙钟也+51.70%／+58.00%。未因负向重跑、排除样本或更改预期。

正常窗口全部关闭后，因上述负向另做一次有界同步诊断：同一after-DELETE种子、旧c8ca与C1各单长／多长普通VACUUM一次，共28条完整SQL、3576行／14874单元／1098NULL／8,603,834字节、2个正常Main0、652个闭库文件。四次维护各实际两次同步，均为目标.toast.dt与.toast.idx，无额外无关同步。多长诊断旧版墙钟39.305ms（同步24.028ms），C1墙钟11.593ms（同步3.656ms）；这个反向诊断结果只说明本次同步延迟不同，不证明原正常负向的原因，不替换原样本，也不用于宣称提速。诊断和独立校验均actual0，无编译重叠。

本批仍只验收未来普通关系FULL的有限重写／关闭／强杀／回滚恢复。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际损坏库继续保留。跨FULL的PITR／物理基备未验收；数据库排他锁范围仍大于PG表级锁，未验收分区FULL冷开或高并发等价。硬链接需要文件系统支持，实际失败会走复制回退；不宣称所有平台／文件系统已验证。原15项安全／TDE及额外用户暂缓范围保持，这六种FULL故障不是已暂缓的通用IO／分配器／保存点矩阵，也未恢复执行图／child-provider或retained planning／portal工作。

正式测试库存2402个文件（1135顶层／1140总C++），2401个旧测试逐字节不变；注册E2E684／独立E2E664不变。250个生产文件只改TableManage.cpp，正常CMake C++17/O2 C1为bf9ad7ae，旧c8ca0215、更早84bbadb4；61核心对象冻结。默认425165af不变。754个Markdown路径、725份保护记录保持，只在已有8文档插入说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变；289条历史保持，新增partial第290条；IDX-07仍unverified/evidence[]。Goal active，直接master提交，未推送或替换默认程序。下方各批是各自历史程序的记录。 [完整性能与归档](performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)。
<!-- P40 vacuum-full-relation-snapshot end -->

<!-- P39 vacuum-full-wal-generation begin -->
<a id="vacuum-full-wal-generation-current"></a>
## 2026-11-07：FULL新代次、恢复与完整性能验证

新增vacuum_full_cold_recovery_test使用同一源码对照：旧84bb两种情形均在首次冷开出现重复可见主键（父actual1，4个子阶段已执行／2失败／2后续NOTRUN）；C1为6个子阶段全部符合实际终态，正常关闭或主动SIGKILL -9后连续两次新进程冷开全值／NULL／主键通过。原堆352256字节（43页）压到32768字节（4页），之后真实UPDATE到1MiB TEXT、INSERT、DELETE并提交。两份WAL共1194条独立CRC32C核对，旧代次578个页镜像最大块42、新代次7个镜像，退休完成及提交顺序正确，0个检查点，不能归因于checkpoint绕过。

新增vacuum_full_generation_recovery_test进一步覆盖有效空09 schema在首次堆WAL前加载、三次FULL／中途重命名、空表两次FULL及后续插入。C1实际10个子阶段均0，完整值／NULL与两次冷开通过；旧版在3次新代次检查失败（父actual1，4阶段执行／3失败／6冷开NOTRUN），不把未运行阶段计为冷开复现。09 fixture保留format2堆格式，不代表所有历史堆版本已迁移。独立解码验证legacy的0x23提交边界、重复重写退休、最终身份2／4／3及不可回退计数器，0个检查点。

12项恢复相关原生测试在旧84bb与C1均本批实际0，覆盖身份codec／保护、退休完成、出生与崩溃、redo、基础WAL／全页／截断、UNLOGGED强杀／恢复和TRUNCATE恢复。C1另10项长字段／VACUUM／投影／视图相关测试实际0，既有vacuum_full_test的4组热态、分区、备份失败与中途失败恢复也实际0。既有toast_test仍在第604行 `!corruptScan.open()` 断言中止（actual -6），后续NOTRUN；保留P38同位失败，未修改预期，full suite=false。该计数为有限相关原生测试，未宣称全套通过或原生分区FULL冷开已验收。

原先因冷开退出-6中断的同一旧库22条SQL计划，现在C1完整执行22条／2130行／9813单元／738NULL／12,433,869请求回复字节，两个正常Main实际0，944个闭库文件核对。初开16条完整请求和回复与P38旧84bb原观察逐字节一致，新增完成原先未运行的6条冷开。原始旧库种子334个名字／模式／字节不变；P38原失败、被旧观察器遮蔽的旧终态及缺失阶段保持原记录。

六种FULL专属有限故障控制全部经独立完整值／NULL／全部T7／错误／tag／Ready核对：schema发布前强杀、发布后提交前强杀、COMMIT后清理前强杀、发布报错后回滚schema期间再次强杀、提交后清理失败、回滚后清理失败。共120条完整SQL、4条确实发出后被中断的FULL、10400行／48966单元／3696NULL／64,393,755字节，4个预期SIGKILL -9和8个正常Main0，6285个实际映像文件；一个预期XX000保留。6087条WAL／47,972,984字节独立CRC与prev链核对，并核实各自COMMIT／ABORT／未提交及不可复用代次。两种清理失败后继续UPDATE，再显式CHECKPOINT，检查点确实晚于该DML提交；冷开值未被旧备份覆盖。只在初开Main加载版本化syscall钩子，冷开使用未插桩的同一正常C1。

首轮测试钩子漏拦截libstdc++实际使用的libc remove：after_commit未按预期断开，采集器actual1且未启动冷开；两种cleanup_fail虽各完成24条SQL，独立故障核对均actual1。所有首轮源码、日志、计划、完整wire、实际终态及NOTRUN保留。V2只增加remove拦截，三个原计划字节不变，正常生产ELF不变，再实际完成相应故障控制；没有改成忽略故障的预期，也没有重采或筛选任何正常性能样本。

原62、72、28条SQL及一条实际wide OID控制在本批C1重新执行，共163请求、458行／1800单元／231NULL／33,383,364字节，6个正常Main0和1个预期SIGKILL -9。所有完整请求与回复均与P38实际84bb逐字节一致，独立第二解码器核对全部值、NULL、T7、错误、NOTICE、tag和Ready；复用的是已认证归档中的真实PG18.6参照，没有本批新跑PG的声明。原62的9项差异、72的7项差异及28的3项SQL子分区差异继续保留，strict PG=false。

全部正常计时共1545项／129个实际正常Main0／3003完整SQL／467094行／1693173单元／120549NULL／911,125,308请求回复字节／19656闭库文件。窗口无本任务编译、压缩、插桩、剖析或其他SQL；自然缓存、不绑定CPU，不声称宿主机全空闲。墙钟／客户端CPU覆盖socket至ReadyI；服务器CPU为整个Main并含后台线程。

本批验收只覆盖未来普通关系FULL的有限重写／关闭／强杀／回滚恢复情形。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际失败库仍保留。跨FULL的PITR／物理基备重建未验收，不能仅凭新生命周期记录重建重写后的完整堆。内部事务暂时使用数据库排他锁，再取表锁和cache锁，并非PG表级并发等价；热态分区既有回归通过，不宣称分区冷开闭环。原始15项安全／TDE暂缓与额外用户暂缓记录保持；这六项不是已暂缓的通用IO／分配器／保存点故障矩阵，也未修改执行图／child-provider、retained planning／portal或CPU-sort interrupt。

正式库存2401个测试文件（1134顶层／1139总C++），2399个旧测试逐字节不变，注册E2E684／独立E2E664不变。源码250个文件，正常CMake C++17/O2候选C1为c8ca0215，旧84bbadb4、更早56aad0c0；默认425165af不变。754个Markdown路径和725份保护记录保持，只在8份已有文档插入本批说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变，既有288条历史保持、新增partial第289条；IDX-07仍unverified/evidence[]。Goal active，直接master分批提交，未推送或替换默认程序。下方各批均为对应历史程序的记录。 [完整性能与归档](performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)。
<!-- P39 vacuum-full-wal-generation end -->

<!-- P38 scalar-text-logical-limit begin -->
<a id="scalar-text-logical-limit-current"></a>
## 2026-11-07：TEXT全值、普通恢复与1500项完整成本

新增large_text_toast_test在同一冻结源码上形成33检查：旧版21失败／actual1，当前0失败／actual0。全字节覆盖65535、65536、70003、UTF-8 90012字节／30006字符、可压缩131076字节、随机1MiB、NULL、空串、文本NULL及类似marker的普通串；同时验证第二长字段100003字节、旧式和optional更新的完整返回值、事务回滚／提交、普通VACUUM、热态VACUUM FULL、TRUNCATE后重插1MiB，以及有界VARCHAR的字符数和尾空格约束。

10项相关原生测试在旧版与当前均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test、vacuum_toast_physical_reference_test、alter_column_toast_generation_test。旧版前9项使用既有相同源码／对象／ELF的真实终态，第10项重新执行；当前10项均本批执行。既有toast_test两版仍在第604行 `!corruptScan.open()` 断言中止（actual -6），后续检查NOTRUN，未改预期，full suite=false。

新增72条SQL分别在真实PG18.6、旧版56aad0c0和当前程序执行：216条核心请求、507行、1935单元、80NULL、73,199,459请求／回复字节，7个Main正常0、2个主动SIGKILL终态-9。独立解码器核对完整值、NULL、全部T7、tag、Ready、错误及NOTICE，当前目标TEXT用例通过；严格PG比较仍有7项差异：4项系统目录列来源OID元数据，以及大声明／无界／多字节大VARCHAR的3项差异。初轮强杀前已删除1MiB行，其最大存活TEXT为200006字节；该组1MiB重写后的冷开来自正常关闭，不把它计作1MiB崩溃恢复证据。

实际旧版30412452创建、正常闭库并冷开验证的after-DELETE种子，334个名字／模式／字节在本批前后完全一致，固定／单长／多长字段人口241／241／113。另做不含FULL的18条普通维护控制，每角色18条，共36请求／3070行／14670单元／1110NULL／16,337,172字节，4个Main正常0；当前在旧模式中写入70003字节及1MiB TEXT后，普通VACUUM和新Main冷开全值／T7通过，未改动固定／单长字段完整wire。再以相同原始种子做独立18条崩溃控制，共36请求及相同全值工作量，2个主动SIGKILL -9、2个新Main正常0，确认提交后完整1MiB TEXT存活并读回。两项控制各有1600个闭库／崩溃映像文件核对；它们不替代下面失败的原始FULL测试。

新发现的普通VACUUM FULL／WAL恢复缺陷仍OPEN，属于下一项必须处理的非暂缓工作。原始旧模式22条矩阵，两版各完成初开16条并正常退出0；当前16条全值正确，但之后冷启动失败，两版各6条冷开SQL未运行。旧版首次观察器的cleanup断言遮蔽了已退出子进程的wait状态，因此其冷开actual exit未记录；修正观察器后只继续原先未启动的当前角色，实际冷开退出-6，未重跑或补写旧版状态。提前运行的独立审计也因缺少完整receipt实际退出1，失败保留。独立CRC32C核对定位LSN6784528的有效8192字节页镜像：cv_sig、物理身份3、旧块22；FULL后同身份的堆仅18页，重放拒绝跨越4页的缺口。CRC为0xd116b066，名义行宽0是合法format2而非本次原因。本批未修改恢复代码；需要正确的重写物理代次／恢复边界，不能靠忽略错误或无界补页关闭。实际失败快照和正常旧模式混合长值种子均保留在本地。

原62条SQL重新用旧版和当前执行，共124请求、4个Main正常0，完整请求与回复逐字节一致，真实PG18.6原始oracle和既有9项差异保持。P37原28条维护SQL计划字节不变，另在真实PG／旧版／最终C2重新执行，共84核心请求、144行、553单元、129NULL、2,873,498字节、6个Main正常0；额外4条实际OID／PG版本控制单列。原TEXT70003插入、立即读回、冷开读回3个确切缺口现与PG完整值和T7相符，其余25条旧／新完整回复字节不变。28条中24项值／状态／tag匹配、1项按各库真实正OID核对，仍有SQL子分区创建0A000、子表目录身份及冷开身份缺行3项差异，strict PG=false。

正式1500计时／114正常Main，全部162项比较、完整raw20/raw3、首轮、长尾及负向保留。源码、进程终态、原始wire和闭库文件可按SHA重建，C2与实际功能测试C1的61对象／完整ELF逐字节相同。

正式库存2399个测试文件（1132顶层／1137总C++），注册E2E684／独立E2E664不变。754个Markdown路径、725份保护记录保持，8份既有文档只插入本批说明。原273项、22 complete／166 partial／70 unverified／15 deferred_by_user不变，既有287条历史保持并新增partial第288条，IDX-07仍unverified/evidence[]。 [完整性能与压缩证据](performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)。
<!-- P38 scalar-text-logical-limit end -->

<!-- P37 vacuum-physical-references begin -->
<a id="vacuum-physical-references-current"></a>
## 2026-11-07：物理TOAST引用、完整协议与1500项实际成本

新增 vacuum_toast_physical_reference_test 在同一冻结源码上执行全部16种情形：旧版160检查／48失败／actual1，C1为160／0／actual0。覆盖普通表与原生范围分区存储、vacuumToast及外层vacuum、真实同库／跨库同名表调用者、跨位图字节的NULL、空串、文本NULL、UTF-8、类似marker的普通字符串、TEXT11003／40003及BYTEA70003／11009。独立完整值物理解码核对16种情形中的80个存活对象全部原始字节，以及每个真实孤儿的回收、调用者绑定恢复和第二次维护幂等。

独立oracle使用实际DataFileHeader及校验、PageAllocator、PageWrapper和既有完整值解码器；不复用新引用收集算法，也不使用前置失败的逻辑分区读取来判定通过。物理长字段NULL/空串/二进制/全长值及真实调用者绑定均核对。

8项相关原生测试在旧版和C1均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test。其中旧版后3项复用相同源码／冻结对象／ELF的既有正常终态，其余均本批实际执行。既有toast_test在旧版与C1仍于第604行 `!corruptScan.open()` 断言中止（actual -6），保留失败，后续断言未运行；未修改测试预期，full suite=false。

原62条SQL在旧版30412452和C1全部执行，4个初开／冷开Main正常0，完整请求／回复逐字节相同，沿用并核对真实PostgreSQL18.6原始oracle，既有9条协议差异仍在。另以真实PG18.6、旧版和C1各执行28条新维护SQL及冷开读取，共84请求／142行／549单元／129NULL／2733516字节，6个Main正常0；第二套解码器核对全值、NULL、完整T7、tag、Ready和原始错误／NOTICE。28条中旧／新完整wire一致；21项值／状态／tag与PG相符，1项用各库真实正OID分别核对，另6项PG差异保留，strict PG=false。

本批实际PG缺口包括：TEXT70003字符INSERT在产品返回22023而PG成功，立即读取与冷开读取缺该行；SQL `CREATE TABLE ... PARTITION OF` 返回0A000，子表目录身份及冷开身份读取缺行。原生分区物理存储控制不代表这项SQL功能已实现，也不代表逻辑分区扫描已通过。

正式1500计时／114正常Main／2733完整回复，另1536诊断查询／3正常Main；不剔除首轮、尾部、CPU回退或既有失败，所有冻结源码、原始wire、三时钟、完整闭库文件和首错可从压缩证据重建。

全部试验失败原样保留：v1因不存在的makeByteaColumn编译actual1；v2/v3用70003字符TEXT建原生数据时拒绝，目标情形NOTRUN；v4较大原生列声明在首行遇IO_ERROR、回滚未完成，退出actual -6／double free，原因OPEN，未调查或修改用户暂缓模块；v5真实SQL声明下原生写TEXT70003仍拒绝。v6的前8个“绑定”控制实际未绑定，不能作为NULL安全证据，后续SQL子分区DDL为0A000并停止。v7改用真实正RID后普通表复现失败，但逻辑分区读取的初始全值前置检查失败，余8种情形NOTRUN；未将其改称通过。v8调用私有路径／行头接口而编译actual1。最终v9改用受控默认路径与既有完整物理解码器作为独立oracle，才完整执行16种情形并形成160／48旧版红测；全部初稿源码、编译／运行终态和首错均留存。

正式库存2398个测试文件（1131顶层／1136总C++），注册E2E684／独立E2E664不变。754个Markdown路径和725份保护记录保持，8份既有文档仅插入本批说明。原273项及22 complete／166 partial／70 unverified／15 deferred_by_user不变，历史增至287，IDX-07仍unverified/evidence[]。 [完整正负结果与归档](performance-report-2026-10-30.md#vacuum-physical-references-20261107)。
<!-- P37 vacuum-physical-references end -->

<!-- P36 physical-row-null-reuse begin -->
<a id="physical-row-null-reuse-current"></a>
## 2026-11-06：物理位图复用、完整协议及真实成本

新增 sorted_projection_null_bitmap_cost_test 在相同冻结测试源码上，旧版 1156 检查／8 失败／exit1，C1 1156／0／exit0；每 64 行排序后投影的文件校验从 353 降到 0，两个回退控制仍为 233／353。覆盖内存与真实落盘排序、升降序、NULL/空串/文本 NULL、UTF-8、二进制、长字段、过滤来源、schema 不匹配、子类虚调用、LIMIT 与虚拟列错误。

7项旧／新均exit0的既有程序为 ordinary_project_toast_demand_test、sort_null_binding_lifetime_test、typed_sort_operator_test、bounded_sort_runs_test、sort_final_merge_demand_test、view_column_dependency_test、scalar_result_null_bitmap_test。两代均使用各自冻结249源码、61core及stub。

另外 7 项相关原生回归在旧版和 C1 均实际 exit0。既有 toast_test 在两版均于第 604 行 `!corruptScan.open()` 断言中止（actual -6）；保留为失败，后续断言未运行，未修改测试预期或调查／修复该故障模块。首个原生控制器因此停止，后续仅执行原计划尚未启动的 11 个运行，没有重跑已完成项，也没有宣称全套通过。

原 62 条 SQL 在旧版与 C1 全部重新运行，初开／冷开 4 个 Main 正常0，完整请求／回复逐字节一致；全部 T7、值／NULL、SQLSTATE、诊断、tag 与 Ready 保留。既有 9 条 PostgreSQL 差异仍在，strict PG=false；沿用并核对真实 PostgreSQL18.6 的固定原始 oracle，没有运行 PG 速度对比。

新正式性能270+720操作共72个Main正常0，1926完整回复逐值核对；定位阶段另720操作／18Main正常0，采样另1536查询／3Main正常0，全部原始错误、尾部、时钟括号与文件核对保留。

正式库存 2397 个测试文件（1130 顶层／1135 总 C++），注册 E2E 684／独立 E2E 664 不变；754 个 Markdown 路径与 725 份保护记录保持。原 273 项及 22 complete／166 partial／70 unverified／15 deferred_by_user 不变，历史增至 286，IDX-07 仍 unverified/evidence[]。 [正负结果与归档](performance-report-2026-10-30.md#physical-row-null-reuse-20261106)。
<!-- P36 physical-row-null-reuse end -->

<!-- P35 view-column-dependencies begin -->
<a id="view-column-dependencies-current"></a>
## 2026-11-06：视图依赖、旧库与事务回归

最终 C4 正常 CMake C++17/O2（程序 SHA 前缀 77418e9c）通过新增原生 242 项检查；同一最终测试旧版实际 120 项失败，中间 C3 实际 2 项失败。7 个既有相关原生测试在旧版及最终 C4 均实际 exit0。28 条真实依赖删除返回 2BP01；29 条普通事务／保存点对照的值、tag、SQLSTATE 和 Ready 与 PostgreSQL18.6 一致，保留先前写入、失败 CASCADE、恢复与冷重启均有记录。

新增 `view_column_dependency_test.cpp` 覆盖真实列／别名／表达式／谓词／排序／分组／窗口／CTE／派生／相关子查询／USING／NATURAL／自连接／CASE/ARRAY/ROW/FILTER/UNION、星号后加列、兼容替换、编译目录列身份、保留注释、列重映射、递归 CASCADE、多子命令失败恢复、真实旧式关系依赖及纯元数据校验。旧版最终 242/120失败/exit1，C3 242/2失败/exit1，C4 242/0/exit0；初版六次 abort 未改为通过。

7 项既有程序为 view_test、view_replacement_contract_test、serial_owned_sequence_test、ddl_rollback_restart_test、temp_alter_column_catalog_test、with_dml_native_command_view_test、catalog_snapshot_test。旧版记录实际复用并核对，最终 C4 全部重新运行 actual0，61 core 与各代冻结源码／stub 对应。

新 201 条协议矩阵仍有 3 条别名运行查询差异，真实旧库升级 42 条仍有 5 条嵌套／字面量运行差异；整表／视图删除 13 条的值与状态匹配 PG，编译目录视图 12 条仍有 1 条别名执行 0A000。全部请求、完整 T7、NULL、诊断和 Ready 原样保留，完整 PG 协议等价仍为 false。原 62 条 SQL 完整回复在旧／C4 间逐字节相同，41 条目录查询及 7 条控制回复相同，原有 9／24 条 PG 差异保持。另保留完整 pg_attribute 89 条调研。

普通事务补充 29 条在 PG／旧版／C4 全部运行，初始及冷开 Main 均实际正常0；C4 的所有值/tag/SQLSTATE/Ready 匹配 PG。前期 C1 首查询超时的 42 条 NOTRUN 保持失败；两个单独 source-first 诊断、旧版完整 42、后续候选完整 42 均有原始记录，未归因为已修复。

正常 270+27 操作的 72 个 Main 正常0，1197 完整回复独立核对。正式库存为 2396 个测试文件（1129 顶层／1134 总 C++），注册 E2E 驱动 684／其中独立 E2E 664 不变；本批没有声称全套通过。原 273 项、22 complete／166 partial／70 unverified／15 deferred_by_user 保持，历史记录增至 285，IDX-07 仍 unverified/evidence[]。754 个 Markdown 路径、725 份保护记录及旧 35 个压缩包保持。 [全部原始值、负向与压缩证据](performance-report-2026-10-30.md#view-column-dependencies-20261106)。
<!-- P35 view-column-dependencies end -->

<!-- P34 projected-toast-demand begin -->
<a id="projected-toast-demand-current"></a>
## 2026-11-06：按需求读取 TOAST 验证

新增原生回归 14 组、83 项检查全部通过；同一测试在旧版实际失败 6 项。另 5 个既有相关原生测试在旧版及最终 C2 均通过，包含多 LOB 正常冷开/恢复生命周期、缺文件错误、BYTEA 和目录声明 550 项检查。原有 62 条完整协议回复、额外 41 条目录查询及 7 条控制回复，在旧版/C1/C2 间逐字节一致；原 9 项与新 24 条 PostgreSQL 查询差异继续保留。

新测试 `ordinary_project_toast_demand_test.cpp` 在旧版为 14 组/83 检查/6 失败/实际 exit1，C1 与最终 C2 均 83/0/exit0。检查真实正常值、NULL/空串/字面 marker、10KiB BYTEA、缺失未选中 LOB 的正向读取、选中 LOB 行输出前失败、Filter/错误 schema 回退、恢复原 LOB 文件和虚拟依赖；没有放宽旧断言或将 NOTRUN 算通过。5 项既有测试为 ordinary_project_bitmap、multilob_storage_lifecycle、shared_toast_runtime_missing_file、pg_class_declaration、bytea_large_toast。

最终 C2 的 6 个原生程序均实际 exit0，完整匹配 61 core/本代 stub/冻结源码。原协议仍 strict CLI exit1；新 41 查询 PG 参考 41/41，产品 17/41、24 条差异不变。最终 C2 新运行 4 个初始/冷 Main 正常 exit0，旧版原始完整记录复用并独立重新解码。

C1/C2 各 270 个正常计时/54 Main、1098 完整响应/96624 行/386388 单元/27864 NULL 独立校验；CPU 诊断另有 2100 回复和 4 个正常 Main。正式库存 2395 文件、1128 顶层/1133 总 C++；注册 684/664 standalone E2E 保持，本批不代表整套通过。[全部原始值与边界](performance-report-2026-10-30.md#projected-toast-demand-20261106)。
<!-- P34 projected-toast-demand end -->

<!-- P33 pg-class-declaration begin -->
<a id="pg-class-declaration-current"></a>
## 2026-11-06 pg_class declaration validation

Final C2 normal CMake C++17/O2 builds successfully. `pg_class_declaration_test.cpp` passes all six groups/550 checks with the exact61-core objects and own test stub. It covers real34 fields/type closure, ordinary DDL, cold CSV/read-only absence, startup idempotence, qualified user type shadows, unavailable selected inputs (NULL included), and finite class/type/attribute/dependency bootstrap conflicts before mutation. It compares complete declared class/type/attribute values, rather than relying on abbreviated `toString()` summaries. The old generation executes the same final test with48 checks,31 failures and one unavailable-capability NOTRUN; it is not counted as a pass.

`catalog_snapshot_test`, `declared_type_physical_catalog_test` and `pg_stats_histogram_extent_test` each pass on old and C2. Earlier C1/native fixtures and both launcher failures remain in the archive. Initial quoted raw-native DDL fixtures retain four failed checks each; the normalMain41-query run confirms the corresponding quoted CREATE/ALTER/index operations succeed. C1's wrong12-byte type and TEXT25 NULL output are rejected, not accepted fixes.

The original58 targets plus four cold controls run unfiltered on before/C1/C2: all strict drivers exit1 with the same9 PG difference IDs. Before/C2 has60 full replies byteexact; only two self-identity replies gain the actual row. C1/C2 all62 replies are exact. Every frame/NULL/T7/error/tag/Ready is independently decoded from the saved bytes.

The additional frozen41-query matrix runs on real PostgreSQL18.6 and each product generation. PG passes41/41; before and C2 each match17/41, while24 queries differ (258 before/246 C2 failed field/shape checks, not246 different queries). Another seven controls per product preserve `pg_attribute`42P01 and type input limitations. Five returned type rows match PG on nine fields; independently decoded catalog files match all34 attribute rows on six fields. Input/result codec completeness is not asserted.

The actual old-image upgrade and cold restart run20 requests with fresh-C2 byteexact replies and normal actualwait0 for both servers. Old class/type/attribute rows and the original old image stay unchanged. Full ordinary performance validation runs270 timed requests/1098 replies, independently checks96624 rows/386388 cells/27864 NULLs, and closes54 Main processes normally. All raw values, tails and regressions are retained in the [report](performance-report-2026-10-30.md#pg-class-declaration-20261106).

Inventory:2394 test files,1127 top-level/1132 total C++ files;684 registered drivers/664 standalone E2E drivers unchanged. The full inventory is not represented as an all-tests pass.
<!-- P33 pg-class-declaration end -->

<!-- CURRENT_LEGACY_LOG_APPEND_20261106 -->

## 普通日志追加与实际查询成本（2026-11-06，P32-C1）

正式只新增1个CPP回归，最终源码 `d2669466…`。完整61对象/core加本代stub的实际配对中，before为6组普通行为通过、7组新机制能力缺失NOTRUN；C1共13组、105项检查通过，测试作用域内观察38次writev封装层命中（含控制返回，非物理写盘次数），两代最终测试编译stderr均0字节。覆盖NUL/UTF8/空串/换行/长值、追加、轮转、权限、symlink、实际打开错误和有限EINTR/短写/零进展/EIO控制；128条并发短记录比较完整无序集合，不宣称任意大记录跨短写原子性。两项既有TRUNCATE测试两代均正常0，完整stdout/stderr逐字节一致，实际分别记录5次/3次TRUNCATE日志。

原58个严格协议目标及4个额外冷锚控制全部保留，两代产品各完成62请求、目标各53/58，原9项普通差异未关闭，strict CLI仍为1；全部62请求/响应原始字节一致。每代实际207行/848单元/156个NULL，4个初始/冷Main均取得真实子进程wait0、PID/组消失。复用此前真实PG18.6参考，没有重跑PG，没有把目录来源元数据或选中错误的TEZ/EZ差异改成PASS或暂缓。

本批固定成本另有270计时/54正常Main，不能与native检查数相加冒充全仓测试。正式测试2393，源248/头177；仅新增1CPP，不宣称全套重跑。[本批完整报告](performance-report-2026-10-30.md#legacy-log-append-20261106)与可逆原始证据（可选本地文件 `benchmarks/legacy-log-append-20261106.json.gz`）。以下为各代历史。

<!-- CURRENT_FIXED_ID_PROFILE_20261106 -->

## 主键查询路径的独立诊断（2026-11-06，P31）

复用P30真实三表闭库状态，P29-C2→P30-C2→同一P29-C2三个实际正常进程，各512次原样主键查询。外层及3个Main实际wait0、PID/组退出，零重试。独立重解1,575个完整响应：1,536个目标的394,752个ID、18次前后完整三表模型、1,560次物理SELECT的全部7项描述字段/标签/ReadyI均相符；合计400,179行观测、412,533单元、1,230个NULL。6次EXPLAIN旁观均为TableScan→Project；6次pprof渲染和独立原始PC解码全部真实退出0。

这是CPU8/libprofiler诊断，不是新增正常性能矩阵或功能验收。原P30正常负例、58个严格协议目标和9项差异保持，回退原因仍OPEN。pg_class完整34列声明及来源补全只有依赖审计和未运行方案，未应用生产补丁，不计功能通过。正式测试仍2392、源248/头177、原功能273项状态与history281不变；没有新正式测试或重跑既有native/PG参考。完整定义见[本批报告](performance-report-2026-10-30.md#fixed-id-query-profile-20261106)与压缩原始证据（可选本地文件 `benchmarks/fixed-id-query-profile-20261106.json.gz`）。

<!-- CURRENT_ORDINARY_PROJECT_BITMAP_20261106 -->

## 当前行NULL位图复用与按需求捕获（2026-11-06，P30-C2）

普通物理表的直接投影现在按选中列需求，复用当前行已有的完整NULL位图；局部作用域在正常或异常退出时恢复，只选非空物理列时不再复制。既有值提取、虚拟列求值顺序、TOAST处理、文件身份校验函数和暂停范围保持。

正常CMake C++17/O2的最终C2，在固定/单BYTEA/多LOB三类直接完整查询中，墙钟中位数对前后两次旧版降低约9%–32%，服务器CPU降低约11%–35%；这是本机各三样本的有限结果。主键投影负控仍有回退，固定表服务器CPU为+26.19%/+25.84%，单BYTEA主键查询墙钟为+8.03%/+3.65%。跳过多余复制没有消除这些回退，其根因未证，不能据此归因频率、负载或噪声，也不能称全库提速。

本批仅优化真实物理 TableScan→Project 的当前行 NULL 读取：选中列需要 NULL 信息时，借用该行已拥有的完整位图，并在局部作用域退出或异常时恢复；C2 在既未选中可空物理列、也未选中虚拟列时不复制位图。新增的普通 native 回归在 before 执行13组并明确保留6组能力缺失 NOTRUN，C1、最终C2各19组全部真实通过。NULL、空串、文本 NULL、TOAST及标记字面量、相反位图、虚拟列需求、嵌套和异常恢复均保留完整值与真实RID观察。外部 current-file lookup 的有限机制计数不等于 SQL 耗时或整体提速。

真实 PostgreSQL 18.6 参考完成全部58个固定目标及7个控制，观测205行、846个单元、156个NULL；before、C1、C2分别完成全部58个目标及4个冷锚控制，各为53/58，观测204行、845个单元、156个NULL。三代产品全部62组查询的请求、响应及差异保持原始字节一致。既有9项普通差异未关闭：4个初始目录源锚和4个冷目录锚涉及 pg_class 自身行及目录RowDescription源OID/列号，另一个是选中虚拟列除零时PG发送TEZ而产品发送EZ。它们不是PASS，也不是用户暂缓；没有删例或放宽期望。PG启用fsync，所有初始及冷上下文都取得实际子进程wait0，PID和进程组消失。

六个既有native测试在before、C1、C2三代共18次全部真实通过，stdout/stderr逐字节一致；C1与C2新增native的完整stdout也一致。正式只新增1个CPP测试，完整58条portable协议草稿仍以known_gap形式保留，未运行、未注册，不能计为通过。本批不改参数帧、provider生命周期、retained规划或暂停的输出format2边界，不宣称目录/协议错误帧已与PG等价，也不据这些功能回归单独宣称全查询性能提升、默认程序晋升或服务重启。

原273项仍为22 complete/166 partial/70 unverified/15 deferred_by_user，`IDX-07`保持`unverified`且`evidence=[]`。完整PG参考58/58；三代产品均完成全58目标与4冷控制，目标各53/58，另4冷锚控制仍失败。原9项目录/普通错误帧差异完整保留、没有改为PASS或新增暂缓。仅新增1个正式CPP回归；whole58 known-gap协议草稿未运行、未登记。Goal active，默认程序未替换，无服务重启、分支切换或推送。

本批实际清单：源248/头177；测试2392，原2391逐字保持，新增1个CPP；顶层CPP1125/全部CPP1130（nested5）；E2E登记684 driver/664 standalone保持；Markdown754/保护725保持；旧29份gzip保持，新归档后总30。原280条历史原文保持，追加第281条partial。

完整原始分布、既有差异、许可和验收边界见[本批性能报告](performance-report-2026-10-30.md#ordinary-project-bitmap-20261106)与可逆压缩证据（可选本地文件 `benchmarks/ordinary-project-bitmap-20261106.json.gz`）。以下P29及更早内容为对应代别的历史记录。

<!-- CURRENT_MULTILOB_20261106 -->

## 多个大字段存储与真实命令结果（2026-11-06，P29-C2）

原七列建表同时含两个 BYTEA 和两个 TEXT 时，类型逻辑上限之和会超过堆头的 uint32 字段。现在仅对 format 2 中这种确实含变长列且最小实际元组可装页的溢出定义，将堆头名义宽度记为 0；可表示的旧宽度、列上限、实际变长元组和 TOAST 格式保持。UNLOGGED 初始化分叉在原有维护入口校验自身宽度，不匹配时重建。执行结果另显式标记无 RETURNING 的计数命令，普通 WITH DML 也据实际执行结果发送命令帧。

原19项定义/排序规则诊断在C1及C2均完整通过：每代父进程2154项检查，两个工作进程合计604项（452+152）。原失败发生在旧七列建表前置阶段，不能把它写成19项全已执行。另C1/旧P28C4双代12工作进程共2662项检查、6组真实冷重启RID对照全过；C2正式物理生命周期用例为10工作进程2483项、父进程17809项，覆盖真实大值/NULL/RID、备份恢复、分区、UNLOGGED及维护路径。以上是不同固定夹具和进程角色，不能相加冒充全仓测试数。

固定SimpleQuery文本格式0的37+3条、七列全值/NULL/十六进制BYTEA/列描述七项/命令与Ready检查，PG18.6首次40/40，C1为38/40，C2为40/40；C2自包含正式协议用例另一次同40控制也通过。C1保留的两项是DELETE多发空RowDescription帧，行值/NULL/状态/命令原本正确。C2按真实DML命令角色修正该帧形状，并保留SELECT/RETURNING结果形状；没有靠搜索字符串中的RETURNING判断。PG与本地分别读取真实关系OID进行来源锚定，不要求两个数据库的原始OID或整段原始协议字节相同。

原constraint154协议回归在C2完整通过。独立结果形状mini21参考PG21/21，C1为13/21，C2为19/21，仍保留两个普通缺口：零列一行SELECT缺少一个零列DataRow；零列表RETURNING *的错误代码实际42P01而PG为42601。它们未被改为PASS。

两个产品专属普通WAL角色共实际12条动作：COMMIT确认后强杀与未提交UPDATE确认后强杀，各自退出为预期-9，随后正常Main首先打开同一目录完成恢复并正常退出0；没有由原生读取器抢先恢复，也没有PG崩溃参考。后续在4份正常关闭后的独立副本上运行真实公共HeapScanCursor，34行/238单元/44个NULL和全部真实RID身份检查通过，四观察者均正常0且PID/进程组消失。初始到冷开共同键1..7不变，未提交角色全部8个旧键恢复，提交角色7个未修改旧键保持，实际修改键3及新键使用真实唯一RID。原WAL回执不回写；独立sidecar补充可见性证据，绝不把LP_NORMAL或虚构SQL ctid当可见行。

正常 CMake C++17/O2 固定成本对照已完整执行：旧版—C2—同一旧版各三轮，固定表及单 BYTEA 表各256行，另有C2专属多LOB表128行。168句实际计时、546个响应、24个正常Main及42个只读副本观察者均完成；全值/NULL/来源/冷开与真实RID验证通过。结果不支持本批普遍提速：16个可比操作中，墙钟与服务端CPU各为1项低于两旧、12项高于两旧、3项介于两旧；固定表查询在原双表流程中服务端CPU中位数15.667→30.044→18.536ms，C2增加91.76%/62.08%。全部变慢项、原三样本、长尾及漂移保留。DELETE旧版还多一个空T帧，不能当完全相同协议工作量；新多LOB因旧版建表失败，仅描述新版成本，不计算提速比。

后续固定CPU8的单表、三代正常构建窄诊断另有12次目标观测与24个正常Main；C2查询墙钟中位数22.086ms，对两旧24.181/26.336ms，服务端CPU14.326ms，对两旧15.406/16.605ms；C2相对C1的CPU中位数仍增加4.40%。这个更窄条件未重现原流程的大幅差异，但不能冲销原负向结果、归因于CPU亲和性或证明稳定收益，回退原因仍未确认。四角色用户态CPU采样的512次完整查询均通过，显示共同热点在逐列NULL检查及文件身份核验；采样计时没有混入正常性能表。

最终验证对象是候选C2（SHA `b53f853b356e9c8cf1e8fedf9832201d9bf705cf81d817b35314b4660e334594`），默认安装程序未替换，未推送或切换分支。原53.45MiB性能JSON当前保留为5.70MiB gzip，未压缩基准文件已被Git忽略；本批完整证据同样采用可逐字节还原的gzip归档。只对核验可恢复的生成副本安排清理，Git历史不重写。性能目标继续，不能把功能修复称为全库优化完成。

实际清单：源248/头177；测试2391，原2388逐字保持，新增2个CPP和1个协议测试；顶层CPP1124/全部CPP1129（nested5），登记684 driver/664 standalone E2E；Markdown754/保护725保持；旧28份gzip不变，总计29。原279条历史原文保持，新增第280条partial。

这是有限的 partial 进展，Goal active。原 273 项状态保持 22 complete/166 partial/70 unverified/15 deferred_by_user；`IDX-07` 仍为 `unverified`、`evidence=[]`。零列行集、零列表和原 TOAST 损坏夹具的普通缺口仍保留，用户暂缓边界保持。本批不证明完整 PostgreSQL 数据类型上限、文件格式、WAL 或协议等价。

完整定义、首轮失败与测试边界见[本批报告](performance-report-2026-10-30.md#multilob-storage-20261106)和可逆压缩证据（可选本地文件 `benchmarks/multilob-storage-20261106.json.gz`）。下方 P28 及更早段落是对应代别的历史记录。

<!-- CURRENT_CONSTRAINT_VALIDATION_20261106 -->

## CHECK/FK NOT VALID 与真实历史验证（2026-11-06，P28-C4）

`ADD CONSTRAINT ... NOT VALID` 仍在真实元数据锁下绑定 CHECK/FK 定义，只跳历史行验证；后续写入仍由原真实约束执行链检查。`VALIDATE CONSTRAINT` 对未验证的 CHECK/FK 扫描真实可见历史行，仅在成功后发布 validated 标记；失败保留定义和未验证状态，已验证约束不重复求值。真实 SQL NULL 与非 NULL 空字符串分别处理。CHECK 的 volatile 函数不因 volatility 标记被一律禁止；定义绑定不执行用户函数，实际验证仍按到达的行求值。

正常候选 C4 为 CMake C++17/O2，程序 SHA256 `5cd5fd9e15f72257d13f2622e180d643e5cc93fffe8a128cbf8e820f64caf539`；before 为 P27-C2 `dd5d9b85…`。原生父测试 4,896 checks/0 failures（含文件快照断言），其中真实 lifecycle worker 779/cold worker 158；两 worker 正常退出，捕获两份当时文件映像，不能将这些层级的计数相加。真实目标 PageAllocator fetch 38 个观测中 18 个为零、20 个为非零 fetch，另有真实读取正对照证明 hook 确实生效；这只说明历史验证访问路径，不代表整句无 I/O。原协议 142 主流程+12 冷控制共154条全部匹配 SQLSTATE、完整值/NULL、真实本地 relation OID 的 T7、tag 和 Ready；58份参数快照、5项保留标志检查通过。修改前同源用例实际83条（56匹配/27差异）及71条 NOTRUN；C3全部154条中有4处不匹配，原失败保留，C4修复后原断言未放宽。独立 append10 全10条通过：已经 validated 的带 nextval CHECK 不再求值，PK/UNIQUE VALIDATE为42809、缺失名42704。新增真实 PostgreSQL18.6 mini20 全20条符合首预测；产品对应19条+6条冷控制全25条、13项真实 `.params` 检查通过，ASCII collation 只比较大小写语义角色，PG使用真实 ICU、本地使用 nocase，不声称 provider/OID/Unicode 等价。mini19 v1接收器在启动前缺少 Path import：0SQL/0owner，原首错误保留后仅修接收器，不称产品重试或产品失败。原159参考的3个预期行快照错误及 reserved RESET 首预测错误都保留，后续 oracle 仅从已记录 PG 离线更正。完整原始帧不是逐字节 PG 等价：mini19主流程12组 raw 相同、7组不同（错误文本字段或真实本地 OID），不抹掉差异。

普通 ADD CHECK/FK 与同样有效数据的旧实现可比较所需验证成本。NOT VALID 可描述去掉不需要的历史扫描，但旧版多做扫描，不能称同扫描工作量提速；旧 VALIDATE 仅改标记，其耗时不是正确验证的性能基线。整个普通 ALTER TABLE 仍有 DDL 物理回滚快照、文件复制/摘要/同步成本，目标 PA fetch=0 不表示整句 O(1)、无堆文件读取或无 I/O。

固定0/128/1024行×三轮before-first/candidate/before-return，27个独立主流程+27次同数据冷重启均正常0；216个ADD/VALIDATE计时点、3024份响应、2384640个完整单元格（157950个NULL）、18360份物理文件映像（其中2700份堆映像）全部独立核对。1,024行时，CHECK NOT VALID wall中位数对前/后旧版分别−63.939%/−61.677%、server CPU −71.962%/−72.695%；FK NOT VALID wall −40.047%/−39.400%、CPU −15.482%/−13.469%，这两项是消除旧版多做的历史扫描。普通ADD CHECK wall −18.399%/−14.808%，CPU +0.124%/−4.360%；普通ADD FK wall −38.575%/−35.423%，CPU −4.131%/−0.022%。补上真实历史检查的CHECK VALIDATE wall +52.762%/+43.290%、CPU +260.317%/+251.282%，属于新增正确性工作成本，不能与旧假验证比较成等价速度。

负结果也保留：空表普通ADD CHECK CPU +29.920%/+35.993%；1,024行已验证FK重复VALIDATE wall对首/返旧版为−36.791%/+51.673%。全样本最长单点17.977415s，旧版wall中位数往返漂移−58.325%～+60.792%，server CPU漂移−28.186%～+4.689%。完整72行metric统计含各角色raw3/min/p50/max、双基准差值与旧版漂移，没有剔除负值/长尾，没有稳定倍数、因果结论或PG速度等价声明。计时是普通socket请求至Ready，包含DDL物理快照成本；process CPU与proc快照非原子、含所有服务线程，不是独占算子成本。

本批四个生产文件、两份新增回归、原登记入口和既有文档在 master 做本地版本管理，使用 `Palpitate-xus <palpitate.xus@outlook.com>`。正常验收程序独立冻结，根目录运行程序仍为 `425165af…`。原始证据只以完整可逆 gzip 入库；53.45MB 的旧 analyze/reindex JSON 已由约5.7MiB gzip替换，旧提交历史未重写。恢复步骤和逐流SHA保存在归档内，构建目录中的原始文件不再直接进入Git。

当前实际清单：源248/头177；测试2388（原2386逐字保持，新增1 CPP与1协议）；顶层CPP1122（含链接桩）/全部CPP1127，其中nested 5；登记683 driver/663 standalone E2E。Markdown 754/保护725保持，旧27份gzip保持，归档总计28。原278条历史原文保持，prepend第279条partial。

本批为有限普通约束生命周期的 partial 进展，Goal active。原 273 项状态保持（22 complete/166 partial/70 unverified/15 deferred_by_user）；`IDX-07` 仍是 `unverified`、`evidence=[]`。本批 GiST 页树资料只是未实现研究，不能将 P27 的 batch partial 记录当作 IDX-07 已部分验证。原用户暂缓边界保持。

完整代别、首轮失败、普通成本全表与范围见[本批报告](performance-report-2026-10-30.md#constraint-validation-20261106)和压缩原始证据（可选本地文件 `benchmarks/constraint-validation-20261106.json.gz`）。下方 P27 及更早段落保持历史口径。

<!-- CURRENT_GIST_PROBE_READER_20261106 -->

## GiST 读取开销与空文件回退（2026-11-06，P27-C2）

同一机制源码在旧版和C2各实际52219检查/20探测/4096真实行通过；每端六个真实分配、read和目标堆阳性控制命中，20个完整RID集合都精确且目标堆fetch为0。独立归约16614项通过，只核既有输出，没有重跑机制程序。正式reader夹具保留八组110探测：旧版2217检查中4项失败均属零字节文件的两API合同，C2为2215检查/0失败，110次目标堆fetch均0，另有10次真实堆fetch阳性。检查数随实际分支有所不同，未改同源SQL或预期。

新82命令/93动作协议旧版12项失败仅在零字节文件的等值、范围、LIKE结果与路径；C2全部通过。完整原始帧、三列七字段描述符、实际关系OID、NULL/空串/UTF8/DEL、命令tag和Ready均保留。坏CRC/部分头各自从同一健康代损坏并恢复，不是失败后重试；合法非空旧文本与24字节V3零记录是独立正例。原120命令C2通过，PG75复用对照保留73/75原始帧一致及两处DELETE严格差异。

C1生命周期原source_unchanged=false回执原样保留：独立核对正式源、冻结源、计划和基线SHA完全相同；旧运行器source变量被循环中的数据文件遮蔽。C2改用captured_source。该离线核验没有重跑原生测试或改写旧回执。首次归约脚本的诊断参数名冲突也单独保存，修正只影响离线脚本。

这些是有限专项与相关入口，不是全部测试文件重跑，不是PG全功能验收。最终注册数量、完整相关名单、所有首次失败和成本分布见[本轮报告](performance-report-2026-10-30.md#gist-probe-reader-20261106)；下方历史完整保留。

生产解析器7个原文字节片段及4个完整依赖（含真实Numeric实现）单独使用ASan/UBSan编译并实际运行一次：12,355检查/8组/2021帧/4042次解析全部通过，含217个非零截断、1744个单bit变异、CRC合法结构异常、1MiB两侧、数值及两个visitor形状；开启泄漏检测，stderr为空。它是解析器组件检查，完整SQL/堆行为由上述真实引擎夹具分别验证。

6个旧协议入口全部正常0；生命周期all2879检查及独立冷启183检查通过，各阶段统计文件在冷启前逐字捕获。

当前为2386个测试文件：原2383份逐字保持，新增两份CPP和一份协议测试；顶层CPP1121（含链接桩）、全部CPP1126/子目录5，登记682个driver/662个独立E2E。源248/头177，754份Markdown路径和725份保护记录保持；26份旧gzip逐字保持，新增第27份。原273项及22complete/166partial/70unverified/15用户暂缓状态、277条历史保持，仅增加第278条partial。

<!-- CURRENT_GIST_EMPTY_BOUNDS_20261106 -->

## GiST 空字符串、边界与 LIKE 检索（2026-11-06，P26-C4）

最终C4普通CMake C++17/O2构建退出0。格式组件O2与ASan/UBSan（含泄漏检测）各8434检查；现有API生命周期2879检查及独立进程冷启183检查通过；typed接口806检查/9组/68探测全部目标堆fetch为0，并有4次真实堆fetch正控制；文件归属冲突四个语义探针通过。17个有限native入口（其中2个新、15个旧）和6个旧协议入口全部正常0；迁移后的all-AM native实际12168检查/17场景，恢复实际3579检查/18workers（5次预期SIGKILL、13次正常0，36份完整输出及真实marker/event保留）。新协议120条命令、15个索引图像记录及六阶段真实heap RID/NULL见证通过，含正常双进程冷启。

真实PG18.6安装并加载btree_gist后重放75条共享SQL；最终C4逐项比较3231行/19382单元（661个NULL）、248列描述符的1736个元数据字段。75/75语义及描述符一致，73/75完整帧一致；两次DELETE本项目额外发送零字段T，PG只发CZ，严格全协议通过仍为false。两端关系OID各由真实目录锚定；PG正常退出、PID已回收，未比较PG访问方法格式、路径或速度。

首次结果全部保留：旧版现有API夹具183检查中21失败；文件名冲突v1先因设置顺序失败，v2真实执行后旧版1失败、C1四失败，C2及最终C4修正通过。C2首次协议的117个RID见证解析错误与1个真实全宽索引浪费分开记录；C3旧LIKE严格性能路径失败由C4独立LIKE角色修复。PG首次启动角色设置错误时0条共享SQL；修正initdb角色后才执行首次75条SQL。三个生命周期冷启前.runtime_stats只有原始长度/SHA清单、未保当时字节，明确标为metadata-only；所有成本459图像、实际捕获流与其余可用阶段字节完整归档，不凭冷启后统计伪造早期图像。

当前清单为2383个测试文件：原2378中2374份逐字保持，4份只迁移当前GiST格式断言并加强V2兼容/空串真实RID检查，另增4个CPP及1个协议测试。顶层CPP1119（含链接桩）、全部CPP1124/其中子目录5；登记681个driver/661个独立E2E。源248/头177，754份Markdown、725份保护记录保持；25份旧gzip逐字保持，新增第26份。原273项及22complete/166partial/70unverified/15用户暂缓状态、原276条历史逐字保持，仅prepend第277条partial。

这些是有限专项检查，不是2383文件全量重跑或PG全功能验收。未运行R151原341/103矩阵，未扩展已有用户暂缓范围。完整源码、计划、首轮失败与性能证据见[本轮报告](performance-report-2026-10-30.md#gist-empty-bounds-20261106)。以下 P25 及更早段落均保留当时的实现、计数和未完事项；本轮状态以本节为准。


<!-- CURRENT_REINDEX_ACCESS_METHODS_20261106 -->

## 普通访问方法 REINDEX 与空文本生命周期（2026-11-06）

本批补入普通 `REINDEX TABLE` 的 B-tree/Hash/Bloom/FTI/GIN/GiST/SPGiST/BRIN 重建、物理 Bloom NULL/空文本维护与 UPPER/LOWER 表达式索引 SQL 桥接。有效旧头的 BRIN `pages_per_range` 与 Bloom `k` 保留；`m` 随真实新键集按既有 loader 默认128 bitsPerEntry重算。旧头损坏/缺失时回退宽64/k7。默认程序仍为 `425165…`，没有服务重启或默认升级。

当前统计：2378 测试文件（原2375字节不变加2 CPP及1协议），顶层CPP1115（含链接桩）、总CPP1120/其中子目录5；登记680个driver/660个独立E2E。源248/头177，754 Markdown、725保护记录；24份旧gzip逐字保持，归档总计25份。原273项22/166/70/15及275条历史保持，仅新增partial第276条。

C2 主 native 实际 12096 检查/17 场景通过，恢复 native 实际 3183 检查、8 控制/18 workers （5 次预期 SIGKILL、13 次正常退出）；24 条 PG18.6 共享命令比较 1343 行/8058 单元及全部字段声明。31 个既有 native 与 5 个相关协议及 auto3 通过；另一个相关协议仍失败，旧版配对尚未到相同阶段。

GiST 空文本编码、native-only 丢失定义、虚拟 Bloom NEW NULL 和上述失败均保留普通未完；不关闭原273项。

本批本地专项协议实际69条命令/40个文件图像通过；PG共享24条、7次完整人口结果共1,343行/8,058单元（441个NULL），42个列描述符逐项检查7个字段。这些是6个数据列的描述元数据，并非7个数据列；两端tableOID各自真实锚定。PG保留4个实际BRIN metapage，损坏/丢失时本地宽64与PG intact宽1明确分列；事务内1个ReadyT图像没有CHECKPOINT或物理页读取。

恢复控制覆盖真实V2持久标记、首次辅助文件旧代备份/新代发布、全部rename及目录fsync后的进程中断，并保留V1兼容控制、私有文件fsync/发布rename的定点EIO与正常控制。5次预期SIGKILL不是普通退出；18个worker的36份完整stdout/stderr均保留。该控制不覆盖发布标记前崩溃的临时文件回收，也不等价完整PG事务WAL/并发恢复；原有混合reindex_atomicity回归仅原样观察一次，不扩展安全/TDE范围。

完整代别、首轮失败、工作量差异与全部成本表见[本批报告](performance-report-2026-10-30.md#普通访问方法-reindex-与空文本生命周期2026-11-06)。以下P24及更早段落保留当时历史，不把旧数字当作当前统计。

下方 P24 及更早段落为历史记录。


<!-- CURRENT_BRIN_OPERATOR_CONSISTENCY_20261106 -->

最新P24-C2将普通BRIN摘要比较改为运算符专用路径；仍校验min<=max、所有文件/CRC/identity/dirty/snapshot fences与完整heap Filter复核，NULL flags不新增求值，legacy timestamp原路径保留。实际功能门禁及全部首次结果、固定9进程的完整维护/查询wall、CPU、长尾、负数与漂移见[性能报告](performance-report-2026-10-30.md)和压缩证据（可选本地文件 `benchmarks/brin-operator-pruning-20261106.json.gz`）；不称完整PG BRIN、所有SQL提速或因果已隔离。性能外层runner因label覆盖退出1、九backend正常0，二者分开记录；原source/plan/complete=false回执保留，后续仅离线finalize，不重采样、不当产品故障。默认425保持，partial、Goal active。旧2374测试逐字不变+1 native=2375；679/659 roster、源248/头177、顶层CPP1113/全部1118、754MD/725保护记录保持，历史275，旧23gzip保持+新24。下方P23及更早段落为历史记录。


<!-- CURRENT_BRIN_MAINTENANCE_OPTIONS_20261106 -->

最新P23-C1修复BRIN在VACUUM FULL、加列、删列和TRUNCATE/reset重建时丢失pages_per_range：健康V3配置在重建前保存，宽度1和SQL默认128均保持；缺失/旧格式/损坏仍沿用64回退。生产只改TableManage.cpp四处捕获/四次传参。新协议42命令/12镜像/4路径检查、25相关原生、6专项协议、3自动统计均正常0；PG18.6共享35SQL/19,327字段、11真实metapage一致；恢复7worker/2477检查。

固定9个正常socket进程测量完整VACUUM FULL及其后7类查询，所有wall/CPU、尾部、控制项和负数见[性能报告](performance-report-2026-10-30.md)及压缩证据（可选本地文件 `benchmarks/brin-maintenance-options-20261106.json.gz`）。该修复保留用户配置，不代表所有操作均提速；REINDEX仅Btree、完整PG BRIN AM/增量维护/WAL、规划重复验证开销、Bloom/GiST非NULL空文本覆盖和P22数组ROLLBACK间歇超时仍开放。前批密集CPU回测+6.64%负面记录保持。本批partial、Goal active。源248/头177，2373旧测试字节不变+1=2374，679注册/659独立E2E；原273item状态不变、历史274；754MD/725保护记录/22旧gzip保持。下方P22及更早段落为历史记录。


<!-- CURRENT_BRIN_TYPED_SCAN_20261105 -->

最新 P22-C10 修复 BRIN 数值边界/NULL 状态并接入真实候选页扫描，支持普通 SQL/绑定后五类比较和 NULL 谓词、反向常量及 pages_per_range。23页 extent 的原生候选 cursor 实际只 fetch1页；完整谓词仍复核。格式组件 O2/ASan各5588、新原生1834、新协议101命令/25路径断言、真实PG18.6共享73SQL/10490字段及7恢复worker/2477检查通过。有限81原生80正常0+1父代TOAST中止；旧32协议29正常0+3父代相同失败，全部保留。

固定9个正常socket进程、4096×4、七类查询，服务器CPU减少（首轮／同旧回测）：高端窄范围 41.19%／42.36%；低端窄范围 48.68%／49.29%；非主键等值 25.78%／20.13%；不存在的范围 94.22%／94.12%；密集范围控制 -7.44%／-6.64%；主键控制 30.31%／28.42%；无对应索引列控制 7.79%／4.38%。所有wall/CPU/控制负数、原始帧和尾部见[性能报告](performance-report-2026-10-30.md)与压缩证据（可选本地文件 `benchmarks/brin-typed-scan-20261105.json.gz`）。新BRIN文件V3，旧1/2只作兼容读取/安全回堆，旧二进制不能读取V3；当前物理heap2保持，暂缓format2仍指wire/output，NetworkServer.cpp未改。REINDEX尚仅Btree、部分重写配置保存、PG opclass/revmap/增量维护/WAL/concurrent、SSI及特殊类型/来源路径等仍开放，不声称全部数据库操作或PG性能等价。本批partial，Goal active。源248/头177、测试2373，678注册/658独立E2E；原273对象状态不变、历史273，754MD/725保护记录和21旧gzip保持。下方P21及更早段落为历史记录。


<!-- CURRENT_INDEX_BUILD_NULL_OWNER_20261105 -->

最新 P21-C1 让索引构建/REINDEX 复用当前行物理 NULL 位图，并修复 BRIN 将真实 SQL 全 NULL 整数摘要写成 `[0,0]` 的问题；空字符串范围保留。新原生13366检查、新协议40命令、真实PG18.6共享35命令/2250字段及7恢复worker/2477检查通过。有限相关79原生78正常0+1父代相同TOAST中止；旧32协议29正常0+3父代相同失败，全部保留。

正常2048行维护9进程、368640字段核对；相对同旧回测CPU中位数减少：Btree 19.30%，复合 19.02%，写事务 45.10%，回滚 47.67%；BRIN -154.76%（退步）。wall波动大且多项变慢，另9进程完整socket查询控制也没有一致提升，详见[性能报告](performance-report-2026-10-30.md)与压缩证据（可选本地文件 `benchmarks/index-build-scan-owner-20261105.json.gz`）。BRIN数值排序及SQL执行算子等仍为普通开放缺口，本批partial，Goal active。当前物理heap版本2保持；暂缓format2指协议/输出所有权。源248/头177、测试2370，677注册/657独立E2E；原273状态不变、历史272，754MD/725保护记录与20旧gzip保持。下方P20及更早段落为历史记录。


<!-- CURRENT_INDEX_CRC32C_20261105 -->

最新P20-C2为共享索引CRC32C加入通用查表和受CPU能力保护的SSE4.2路径，保留完整校验、所有文件字节与C++17基本构建要求。组件44392检查及ASan/UBSan、无SSE4.2模拟35520检查通过；12真实存储worker/3840字段与六类索引旧新双向读写、重建文件逐字节一致。最终68原生67正常0及1项父代相同TOAST中止、旧32协议29正常0及3项父代相同失败全部保留。9正常socket进程wall中位数减少（首轮／回测）：热点前缀 18.62%／-0.48%；热点等值 3.68%／0.90%；低频前缀 11.82%／14.98%；低频等值 -12.80%／-22.17%；不存在等值 6.78%／0.48%；主键控制 -1.07%／-6.83%；控制差异不作因果归因。源248/头177、测试2368，676注册/656独立E2E；原273状态不变、历史271，754MD/725保护记录与19旧gzip保持。Goal active；下方P19及更早段落为历史记录。详见[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_GIST_READ_OWNER_20261105 -->

最新P19-C3修正普通当前读事务被GiST误判为重叠写者的问题，并复用可见元组NULL位图。专项1214检查、新39协议、PG18.6共享37命令/1287字段对照通过；候选检索阶段目标堆页fetch由旧版2021降至0，返回行仍正常回表校验。历史/重叠/自身写入/缺失损坏/空文本范围及SERIALIZABLE保留堆后备。旧60原生59正常0和1项父代相同TOAST中止、旧32协议29正常0和3项父代相同严格失败全部保留。9正常socket进程wall中位数减少（首轮／回测）：热点前缀 2.54%／3.42%；热点等值 -0.42%／-1.44%；低频前缀 56.62%／52.19%；低频等值 -12.42%／-10.29%；不存在等值 2.15%／1.44%；主键控制 -6.09%／-3.54%，负数与控制波动也报告。旧GiSTScan/idx_scan只代表算子，不能单独证明底层物理索引访问；下方旧章节按此限制理解。源248/头177、测试2367，676注册/656独立E2E；原273状态不变，历史270，754MD/725保护记录保持，18旧gzip保留并新增1。仍partial，Goal active；详见[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_TYPED_PLANNER_STATISTICS_20261105 -->

最新批次 P18-C6 将普通等值与二进制文本 LIKE 扫描成本接入拥有真实身份的 typed ANALYZE 统计，并修正事务内显式分析的两份统计文件回滚。新65条协议/15次扫描、原LIKE123/27、最终原生专项及cold exec、组件O2/ASan/UBSan、7个恢复worker和真实PG18.6共享33命令/6732字段对照通过；相关旧协议29通过、3项父代完全相同严格失败，首次自动数组/range回滚超时及后续原deadline固定旧/新/旧六次通过均保留。完整socket性能中位数减少（首轮／回测）：热点前缀 73.72%／73.25%；热点等值 51.25%／15.72%；低频前缀 58.53%／-8.58%；低频等值 44.30%／38.10%；不存在等值 24.66%／24.31%；主键控制 30.77%／29.00%，负数也保留，只代表该负载。原273与22/166/70/15状态保持，历史269，测试2365，源248/头177，675注册/655独立E2E，754MD/725保护记录、17旧压缩包保持。仍是partial，Goal active；事务内ANALYZE需要临时数据库物理备份，旧统计格式、未转换消费者和用户暂缓模块未整体完成。详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据。


<!-- CURRENT_LITERAL_LIKE_SCAN_20261105 -->

## LIKE前缀的真实索引读取与密集前缀成本（2026-11-05，P17-C6）

普通无参数SELECT中的TEXT/VARCHAR字面量LIKE现在可实际使用已有GiST侧索引。已绑定AST提供真实关系/列身份；前缀范围只筛选候选，原类型化LIKE、AND剩余条件和NULL语义继续复查。转义百分号/下划线、多字节ESCAPE、UTF8上界以及打开前删除索引均有回归。可用ANALYZE的MCV与完整覆盖直方图桶识别密集前缀，按真实表extent和成本参数保留堆扫描；未知探测至少计1行成本。

同一4096行×3列、父代／最终C6／同一父代回测各3进程交错运行；wall中位数变化（正数为减少，相对首轮／回测）：热点前缀（3200行）6.88%／-3.83%；低频前缀（1行）68.01%／67.77%；不存在前缀（0行）69.40%／68.72%；显式ESCAPE前缀（1行）71.84%／71.06%。仅代表本负载；C3热点超过3倍耗时的失败尝试完整保留。

最终C6通过新原生310检查、原13068与独立冷读105检查、37个相关原生入口；纯前缀组件O2和ASan/UBSan各72567检查，启用泄漏检测。新123条协议命令含27次实际扫描断言；32个相关旧协议入口29正常0、3项严格失败与父代完整观察相同。真实PG18.6以两个会话重放共享65条SQL，935个完整字段/NULL/OID逐项相同，3个EXPLAIN ANALYZE实际行数相同；未比较PG的AM路径、成本或速度。

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/like-prefix-scan-20261105.json.gz`）。本批仍为partial，Goal active。


<!-- CURRENT_ORDINARY_QUERY_PROFILE_20261105 -->

## 普通查询的规划元数据与解析开销（2026-11-05，P16-C2）

本批在一次普通查询规划内复用关系schema，并按需各读取一次B-tree/Hash/Bloom/GiST列清单；主键与不可能使用位图/GiST的条件省去无用发现。普通表达式先排除不可能的类型常量前缀，避免对数字、表达式分隔符前的列名做推测类型解析及异常处理。真正的限定/引号/修饰/复合类型常量与显式CAST仍使用原声明语法。

交错的8倍调用补测，父代／最终C2／同一父代回测各3进程；wall中位数变化（正数为减少，相对首轮／回测）为：热点等值（3200行）12.15%／-1.12%；低频等值（1行）15.17%／18.32%；不存在等值（0行）17.94%／14.60%；主键等值（1行）25.52%／19.68%。全部短时及补测的正负结果保留，不能推广为全部操作或PG速度。

最终C2通过原生13068与独立冷读105检查、32个规划/存储入口和14个语法入口；另2个冷目录原生入口保留父代完全相同的严格失败。新65条协议命令含10个实际扫描断言，原有73条等值协议通过；另30个相关旧协议入口27通过、3个严格失败与父代完整观察相同。实际PG18.6的共享25条SQL仍为7331/7331逻辑单元格、9/9行估计一致，8/9路径相同；不是完整兼容验收。

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/ordinary-query-profile-20261105.json.gz`）。本批是普通读取partial进展，Goal active。


<!-- CURRENT_EQUALITY_SCAN_COST_20261105 -->

## 普通等值查询的实际扫描选择与完整网络成本（2026-11-05，P15-C7）

本批让普通原生标量堆表查询实际消费基于ANALYZE频率的扫描选择：热点等值可选顺序扫描，低频等值和主键保留索引路径。此前只修改规划器时，无ORDER BY的普通查询仍绕开物理计划；现在结构化输出已接通，并修复无可用索引OR的显示文本合并，以保留重复行、NULL、空串和换行。B-tree、位图AND/OR与GiST在探测前取得语句快照，并在快照不适合当前索引或探测期间提交边界改变时读取完整可见堆候选，再做原条件检查。

这是普通读取的partial进展，使用现有原生 `.stats` 中的MCV/计数；尚未让优化器全面消费新的typed `.analyzed_statistics` 槽。普通EXPLAIN的文本缓存键现包含精确的实时成本设置；没有修改已暂缓的retained/custom/generic规划、参数、portal/format2或mutation/provider生命周期。当前私有普通后端P15-C7 SHA256为 `3ff5f16a9cc3a223d6618db87d8a5bbe85240dfd4c08cfdceafeb6ba49c03d3a`。默认根程序425与既有服务保持；Goal active，PostgreSQL整体功能仍partial。
同一4096行×3列、同一真实SQL与完整网络返回，父代／最终C7／同一父代回测各3进程，固定9个完成测量的进程，不重试计时查询；另两次在基线装载/启动阶段失败、没有计时样本，完整保留。wall中位数相对首轮父代／回测的变化（正值为减少、负值为增加）：热点等值（3200行）12.51%／2.45%；低频等值（1行）-5.57%／-5.47%；不存在等值（0行）77.31%／77.36%；主键等值（1行）-11.11%／9.44%。正负变化均如实保留；仅代表这四个普通读取负载，不能推广为全部操作、通用吞吐或PG速度。

新原生13068检查与独立冷读105检查通过，纯频率组件O2及ASan/UBSan各17检查（启用泄漏检测）。24个相关原生入口实际正常0，含完整7worker恢复1974检查和14份子进程完整输出；这些入口实际链接最终C7的61个核心对象。新73条普通协议命令正常0，验证实际扫描计数、全部行值/NULL及旧快照；26个旧协议入口中23正常0，另3保留与父代一致的严格失败，未称全套通过。真实PG18.6对共享25条命令的7331个逻辑单元格全部逐字相同，9个EXPLAIN行数相同，8个扫描选择相同、1处成本边界扫描选择不同。

原始测量、失败与独立复核见压缩机器归档（可选本地文件 `benchmarks/equality-scan-cost-20261105.json.gz`）和[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_PG_STATS_SOURCE_20261105 -->

## pg_stats 完整基础查询与读取成本（2026-11-05，P14-C6）

本批接通实际 `pg_catalog.pg_stats` 的17列基础SQL查询、参数为零的纯Describe、文本/二进制/混合结果格式，以及实际 owning anyarray 输出；支持已测的过滤、投影、排序、LIMIT、别名、CTE和JOIN。每次查询只读取当前数据库的真实统计与目录，重用本次查询内的关系/属性索引和每关系一次的物理模式校验，减少逐列重复扫描、模式复制和文件散列。

本节更新下方P13当时“17列SQL尚未接通”的结论；下方历史批次保留当时事实，当前状态以本节为准。当前私有普通后端P14-C6为 `9362b02aba17d45038702211ba42a6a1d797ef3580d97edb8ffabce80e0f63b6`。默认根程序425和既有服务未切换，Goal保持active；整体PostgreSQL功能仍为partial。
同功能未索引C2／最终C6／同一C2回测各3进程，每进程先1次不计时完整查询，再计时3次完整17列SQL查询API。16张表×30列×32行，实际512行/15360存储单元格/1696个NULL；每次查询返回480行×17列。wall中位数384.334／245.178／379.841ms，降低36.21%／35.45%；process CPU中位数392.205／254.151／387.508ms，降低35.20%／34.41%。这是该负载的完整原生SQL API对照，不是任意查询、网络端到端、已发布父代或PostgreSQL速度对照。所有9个样本及长尾保留。

新原生109检查与独立冷读90检查、投影组件O2和ASan/UBSan各548检查通过；34个相关原生入口全部正常0，包含完整7worker恢复1974检查及14份完整子进程输出。普通后端新协议26条SQL及旧标量25/数组19/范围19条自动统计协议通过。真实PG18.6同26条协议命令991个字段值：938逐字相同、53处严格差异保留；17列二进制153项中145相同、8处为实际存储宽度差异，六种范围的24个直接二进制值全部相同。另510个有限float4输入的文本和二进制身份均与PG一致。没有全库SAN或整体PG等价结论。

原始测量、失败及逐字复核见压缩机器归档（可选本地文件 `benchmarks/pg-stats-source-20261105.json.gz`）与[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_RANGE_COLLECTOR_20261105 -->

## 范围统计采集与完整 ANALYZE 成本（2026-11-05，P13-C2）

本批新增六种内置范围类型int4range/int8range/numrange/daterange/tsrange/tstzrange及实际范围域的ANALYZE采集：独立排序下界和上界、保存范围边界与长度直方图、空范围比例、NULL比例和实际存储宽度。边界保留包含关系、无界端点和子类型语义；本次样本局部缓存解析键，避免排序时反复解析。

最终私有普通后端P13-C2为 `3593b23e5e142605fe71149daec3347015003fb7a84d8a2505c80578e4e77a5d`，默认根程序425保持。完整pg_stats目录/17列SQL及output-only anyarray尚未接通，两条实际探针仍严格失败0A000。多范围尚缺真实目录/存储拥有者；本批仍为采集阶段的partial进展，Goal active。
本批同功能未缓存C1／缓存C2／同一C1回测，各3进程；每进程2048行、1个整数和六种范围，先1次不计时预检，再计时3次完整ANALYZE API。process CPU中位数388.224／201.363／391.997ms，降低48.13%／48.63%；wall中位数441.019／250.031／456.067ms，降低43.31%／45.18%。所有9次原始测量均保留；这不是任意SELECT、父代已发布后端或PG速度对照。

原生范围845检查及冷读262通过；组件O2和ASan/UBSan各43检查（启用泄漏检测，非全库SAN）。21个相关原生入口含完整7worker恢复1574检查全部正常0。原数组786+冷读191、标量641+冷读2、范围19条/数组19条/标量25条协议SQL通过。真实PG18.6同一520条SQL对照18列243项：229相同，14处严格差异保留（13处存储宽度、1处numeric NaN长度排序）。没有PG整体通过结论。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-range-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_ARRAY_COLLECTOR_20261105 -->

## 数组统计采集与完整 ANALYZE 成本（2026-11-05，P12-C3）

本批把真实数组存储输入接到同一次ANALYZE采样：保存整数组MCV/直方图/相关性，以及常见元素、按非NULL数组计算的成员频率和不同元素数直方图。实际验证integer/text/numeric/boolean/float8数组的NULL、空数组、字面NULL、重复值、多维/下界和冷读；其他元素类型及全部PostgreSQL功能仍需分别验收。

最终私有普通后端P12-C3为 `7d3cc2a1353c105ecac62579a919ec96d088cd325fa74234bc47252061e1029a`，默认根程序425保持。完整pg_stats目录/17列SQL与output-only anyarray尚未接通，两条实际探针仍严格失败0A000；本批是采集阶段的partial进展，Goal active。
完整ANALYZE对照为本批同功能未缓存C2／缓存C3／同一C2回测，各3进程；每进程2048行、1个整数和3类数组，先1次不计时预检，再计时3次完整API。process CPU中位数1243.545／164.180／1296.411ms，降低86.80%／87.34%；wall降低85.86%／86.87%。最终版685.690ms wall长尾保留。此结果限于该负载，未测任意SELECT或PG速度。

原生数组786检查及冷读191通过；计算组件O2和ASan/UBSan各32检查（启用泄漏检测，非全库SAN）；17个相关原生入口含完整7worker恢复1574检查全部正常0。原标量641+冷读2、数组19条协议SQL和原标量25条协议SQL通过。真实PG18.6同一554条SQL对照14列325项：301相同，24处严格差异保留（11宽度、11collation OID、2处相同频率元素的截断选择）。没有PG整体通过结论。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-array-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_SCALAR_COLLECTOR_20261105 -->

## 标量统计采集与 ANALYZE 优化（2026-11-05，P11-C4）

本批把真实ANALYZE扫描接入标量统计快照：保留NULL、实际存储宽度和原始扫描顺序，按统计目标维护有界样本，生成signed float4 distinct、MCV、排除MCV后的直方图及相关性。数组/范围专用采集、完整继承/表达式索引统计、真实pg_stats目录源和anyarray输出仍待完成；不是完整17列SQL功能验收。

最终私有普通后端为P11-C4 `e1cab6f6…`；默认根程序425保持。原生641检查及fresh冷读2检查通过，统计计算组件O2与ASan/UBSan各22检查通过（启用泄漏检测，非全库SAN），16个相关原生入口全部正常0。普通Main的CREATE/INSERT/ANALYZE/SELECT四条命令通过，464B实际快照独立解码核对两列；两条完整pg_stats SQL探针仍严格失败0A000，服务器正常0。

相同输入、匹配en_US默认排序规则的真实PG18.6对照共189项：184相同，保留3处实际存储宽度差异和文本槽2处collation OID差异（本地0/PG100）。样本边界按独立样本检查有效范围，不要求随机结果相同。原C-locale参考的文本相关性差异也保留；没有修改SQL语料以取得通过。

本批新增三个永久入口：analyzed_scalar_statistics_test（真实DDL/heap/ANALYZE，641检查和独立cold2）与analyzed_scalar_collector_test（22个计算/边界控制）。最终16相关入口均0；计算组件启用leaks的ASan/UBSan通过，非整个Capture/StorageEngine/数据库的SAN。Main4条SQL成功，pg_stats2条0A000仍失败；PG189中保留5个差异。旧2342测试与725保护记录保持，当前2345/顶层1094/去桩1093/子目录5。

原始输入、正常和失败构建/执行、PG两种locale及完整9进程成本见[报告](performance-report-2026-10-30.md)和归档（可选本地文件 `benchmarks/analyzed-scalar-collector-20261105.json.gz`）。

最终C4还修复默认自动分析的可见性：旧C3在批量INSERT达到阈值时生成空列快照；现在普通事务成功COMMIT、清理原命令视图与锁后，按已有改动表集合触发分析。失败/回滚不提前发布；只有分析成功才扣除已统计修改数，保留并发新增计数。维护错误不把已持久提交伪装成失败。25条普通协议SQL验证INSERT55、显式事务提交110、UPDATE110、DELETE50、回滚不改快照、ALTER SYSTEM+reload关闭自动分析后显式分析105，并核对5次EXPLAIN基数；服务器正常0。原恢复入口1574检查及7个worker全部正常0。共享IO/分配失败、两阶段提交的自动统计调度及显式事务内ANALYZE的全部回滚语义仍未完整验收。

按用户清理要求删除93209个旧编译文件，实际空闲增加约658GiB；分区85%→72%、空闲约1.5TiB，项目约111→28GiB。源码、原2342测试、全部已跟踪文件、当前C4/default425及PG18参考工具已核对保持。后续以现有CMake缓存和当前core复用构建，证据归档后清理可重建产物。删除在9样本全部结束后进行；只读du盘点与最终对照的回测段重叠，全部结果保留，不称为无并发负载测量。

第三入口为tests/analyzed_scalar_auto_protocol_e2e_test.py，25条SQL原始wire和5份真实快照均留存。两个配置控制草稿误用SET/SET GLOBAL，被当前SQL模式拒绝，错误原样保留；最终沿用既有ALTER SYSTEM及pg_reload_conf，未改配置策略。


<!-- CURRENT_ANALYZED_STATS_SNAPSHOT_20261105 -->

## 完整统计视图的快照基础（2026-11-05，P10）

P10新增3个生产头文件及 `analyzed_statistics_snapshot_test.cpp`，源234/头164，原2341测试文件保持，新增后2342；顶层1092 CPP含test_stubs（排除后1091入口），另5个子目录CPP。正常CMake没有重编译，62旧对象与后端 `30c57ca8…` 保持；正式原生测试采用冻结的新头文件、经哈希核对的61个旧core对象和实际新编译stub794，既有161头/231源码字节不变。

同一组件测试在未优化O2、最终O2、最终ASan/UBSan和正式core入口分别通过：每次父进程568次检查，3个fresh子进程各1次检查。包含独立Python220B固定字节夹具、逐字节损坏/全截断前缀、修复校验后的非法字段、拥有数组/记录/域身份、冷读、实际OFD阻塞的并发写入、关系整组替换和代别耗尽；这些是组件检查，不是568个SQL场景。SAN覆盖组件与StatsPersistence，启用泄漏检测，不是全库SAN。

真实PG18.6参考核对17字段并采集8列的全部7类槽及实际数组元素OID；仅声明/类型契约对应，不宣称产品统计数值已与PG逐项一致。当前普通Main的两条全17列查询均0A000、server正常0；记录为2严格失败。9次组件成本测试全部正常0且完整payload相同。[完整报告](performance-report-2026-10-30.md#完整统计视图的快照基础2026-11-05p10)及归档（可选本地文件 `benchmarks/analyzed-statistics-snapshot-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果。


<!-- CURRENT_STORAGE_LIFETIME_20261105 -->

## 存储退出期生命周期（2026-11-05，P9-C2）

最终P9-C2正常程序 `30c57ca8…`，源231/头161；C1、C2各按正常CMake重编TableManage一个单元，另61对象依赖及fresh62血缘核对，fresh stub794。新永久 `relation_list_lifetime_test.cpp` 的9控制在main和更早owner析构各执行一次，最终18次检查通过；旧O2在第11次检查失败，旧ASan报use-after-free，新ASan/UBSan通过。原562项名称/列表/WAL组件草稿在旧/新O2与ASan/UBSan四次均通过，仅作兼容性控制，不验收R218功能族。

最终23个相关入口、新生命周期入口及原七阶段恢复均通过；完整七阶段Memcheck父进程+7worker均0错误，未启用泄漏检查。P9-C1的advance134和Memcheck冷进程维护表错误完整保留。正常Main固定22对象与P8-C3/P9-C1相同，含轮询计数为C1 219/224、最终C2 212/217，各5项元数据失败，两个进程上下文各正常0。

原2340测试文件逐字保持，新增1文件后2341；顶层1091 CPP含test_stubs，排除后1090入口，另5个子目录CPP。完整恢复9次/108检查通过，无重采；详见[报告](performance-report-2026-10-30.md#存储退出期生命周期2026-11-05p9-c2)及归档（可选本地文件 `benchmarks/relation-list-engine-lifetime-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user，Goal active。下方旧节保留当时版本的结果。


<!-- CURRENT_RESTORE_TRANSACTION_HORIZON_20261105 -->

## 物理恢复事务号水位（2026-11-05，P8-C3）

本批最终P8-C3 `d778afbd…`，源231/头161；C++17、O2、ICU、zlib及TLS stub保持。正常CMake在C1按真实依赖重编16个单元，C2重编WAL一个、C3重编TableManage一个，追溯原fresh62构建；测试桩794重新编译并冻结。相关21个旧入口通过；独立文件读取19控制、事务分配器8个顶层及3个fresh-peer控制、WAL32控制通过。并发测试的3种语义由5个实际工作进程执行，全部正常退出。

同一七阶段原生控制：P7-C1在较早目标上数据失败；P8-C1七阶段全部通过；P8-C2/C3均在advance阶段出现wait状态134，后四阶段NOTRUN。已有实际写入循环，精确异常位置/原因未知，必须保留严格FAIL。独立低目标数据探针及正确目标计时通过不替代此入口。

正常Main原始固定22操作在C1/C2/C3的完整固定响应逐字节一致，首次探针为4/4；各版均有5项探针描述符/缺目录身份失败，其他值、命令、NULL和冷启动检查通过。含实际轮询的检查计数分别为C1 249/254、C2 234/239、C3 209/214；这三个检查总数不同不代表改变固定SQL。旧版首次1/4及冷启动−6完整保留，未作原因推断或重试。

新增3个原生入口和1个同源夹具头，测试文件2336→2340，原2336字节保持；顶层1090个CPP含test_stubs，排除该桩后1089个入口，另5个子目录CPP。注册时缺夹具头、缺wrap注解的首轮构建失败保留；补齐同源夹具头和首行wrap注解后，并发入口93335实际编译运行exit0；最终夹具头及七阶段入口仅清理原型注释，控制体和断言保持。新入口不能概括为全部通过。两轮公开恢复各12次、各144检查全部通过，所有长尾及完整失败均见[完整报告](performance-report-2026-10-30.md#物理恢复事务号水位2026-11-05p8-c3)和机器归档（可选本地文件 `benchmarks/restore-transaction-horizon-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果，不能覆盖本节的失败与范围。


<!-- CURRENT_BACKUP_ANALYZE_20261104 -->

## 备份摘要与 virtual 列统计（2026-11-04，P7-C1）

本批 P7-C1 `724c1147…`，0.2.0 / C++17 / GCC13.3 / O2 / ICU74.2 / zlib1.3 / TLS stub。ANALYZE永久20控制由旧14通过/6失败变为20/0；摘要永久864/0，独立固定预期全部保留；相关12个原有入口全部通过。原2334测试源字节保持，现2336；顶层1087 CPP（排除桩1086），另5个子目录CPP，未全仓重跑。

PG18.6原34参考全部保留，两处最初帧顺序预测错误亦保留；当前正常Main同34为17匹配/17差异，零服务故障、正常退出。差异为11个qualified pg_stats入口、REINDEX INDEX与ANALYZE列列表各1、错误帧2、DELETE空描述帧2。实际停止后的.stats证实普通/STORED统计存在、virtual统计缺席；不代替缺失的SQL视图。

两代创建备份清单与所有载荷摘要完全一致。首轮旧→旧恢复探针行数失败保留；独立既有探针目标的四组交叉恢复均通过完整1000+4行/真实RID/NULL。完整API9与正常SQL DDL72均成功，wall p50为2快/2慢，ALTER与TRUNCATE慢于两次旧版。预检和所有原始失败见[完整报告](performance-report-2026-10-30.md)及机器归档（可选本地文件 `benchmarks/backup-analyze-20261104.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方按批次保留当时记录，当前状态以本节为准。


<!-- CURRENT_GENERATED_DEMAND_20261104 -->

## 虚拟生成列读值需求与完整 SQL 实测（2026-11-04）

本批源码 P6-C8，对应正常程序 SHA256 `45264111…`，保持 0.2.0 / C++17 / GCC 13.3 / O2 / ICU 74.2 / zlib 1.3 / TLS stub。根目录默认程序仍为 `425165af…`，现有服务未重启。

新永久原生入口[读取需求36控制](../tests/generated_column_demand_test.cpp)与[真实spill身份10控制](../tests/generated_context_spill_validation_test.cpp)通过；实际运行C6的61个核心对象/159头文件与当前C8一致。相关25原入口在C5为24/1，旧C2同一quoted extract普通控制也失败，本批未修，未新增deferred；不称当前全仓重跑。

C8固定258为238通过/20差异（13/3/2/2），较C2新增82整项通过、零整项回退，另有6项描述符组件损失。原767观察仍129差异，完整记录对旧版/C6一致、九enum原始记录一致。所有原始SQL、预期、失败与raw保留。

当前Main15个实际上下文正常退出；72个正常基准请求、7200行/25200单元零失败。原2332测试源字节不变，现2334；顶层1085 CPP（排除桩1084），另5子目录CPP。首批编译/包装器/接收器缺口与拒绝C7见[详细报告](performance-report-2026-10-30.md)及机器归档（可选本地文件 `benchmarks/generated-column-demand-20261104.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧批次保留当时事实，当前状态以本节为准。


## ANALYZE 与 REINDEX 成本优化（2026-11-04）

本批源码 P5-C2（a3baaca6…）优化同次 ANALYZE 的类型/locale 比较和真实行 NULL 位图，以及 REINDEX 逻辑 map 保留。C++17、原维护频率/持久化和用户暂缓边界保持。ANALYZE p50 369–403→74 ms，范围 UPDATE 600–650→389 ms；完整 35 操作为4快/28慢/3居间，36组查询为4快/6慢/26居间，整体性能提升尚未验收，默认仍为425，现有服务未重启。

原相关22入口全过；新比较8规模/240完整字段、bitmap caller新旧各12/0、REINDEX拥有值/RID8/0，私有观察器8/3344与完整PUBLIC60阶段分开。新增3个永久入口，原2329测试字节不变，现2332文件/顶层1083 CPP（排除桩后1082顶层入口，另有5子目录CPP）；未宣称全套重跑。55资源、630动作、1638查询均完整收集；首次预检/编译/观察失败保留。

详见[完整性能报告](performance-report-2026-10-30.md)和本批机器归档（可选本地文件 `benchmarks/analyze-reindex-main-costs-20261104.json.gz`）。下方旧批次保留其当时结论，当前以本节与报告首节为准。

## C4功能与完整成本记录（2026-11-04）

当前源码C4（9d85c688…）补入RETURNING纯声明与真实来源元数据、虚拟列拥有值及部分MERGE来源输出。新增123原生控制122通过/1个严格元数据差异，新132协议对照全过，原56项为55通过/1差异；273项状态未变，Goal继续active。

实际35操作为7快/19慢/9居间，范围UPDATE及REINDEX仍慢；36组完整查询25快/2慢/9居间。未通过本机默认程序的整体性能提升验收，默认仍为425（425165af…），现有服务未重启。独立API512行的分配/CPU收益及空表/单行负值分开报告，不能概括为所有数据库操作已提速。

新增5入口：[声明46](../tests/returning_declaration_api_test.cpp)45/1，[虚拟列28](../tests/virtual_generated_owning_test.cpp)、[语法14](../tests/local_expression_syntax_test.cpp)、[REINDEX16](../tests/reindex_single_pass_test.cpp)、[MERGE19](../tests/merge_returning_source_owning_test.cpp)全部通过。quoted stored extract严格integer预期保留。原2324测试字节未改，现2329文件、1080个cpp文件（排除链接桩test_stubs.cpp后为1079原生入口），未宣称全部重跑。C4选取57原生56/1、31协议24/7，10533共同观察无旧正确变错；严格56旧48/8→55/1，新132旧9/123→132/0，新33生成语义仍27/6。原579为451匹配/128差异，全部raw/canonical/原正确组件连续；暂停enum九项保持，原341/103未执行。

详见[本批报告](performance-report-2026-10-30.md#returning-声明真实行值与操作热路径2026-11-04)及机器归档（可选本地文件 `benchmarks/returning-declarations-hotpaths-20261104.json.gz`）。以下为历史记录。

## 2026-11-03 内置函数注册与复合 RETURNING

最终功能程序C3 `425165af…` 与初期C2宽回归按不同代别记录，不能将所有通过项拼成C3全量验收：

| 实际程序与入口 | 完整终态 | 范围说明 |
| --- | --- | --- |
| C2宽原生147 | 145通过/2既有失败 | 原math、routine失败保留 |
| C2宽协议95 | 86通过/8完整语义失败/1启动失败 | 启动超时103、0 SQL；原记录保留 |
| C8宽协议95参考 | 85通过/10未通过 | 其中2入口未完整观察，不能称10个已完成语义矩阵 |
| C3原生选取56+新增RETURNING1 | 57入口、56通过/1既有math失败 | 新注册14控制与新RETURNING20控制通过 |
| C3协议选取31+CASE准备1 | 32入口、24通过/8既有失败 | CASE准备额外入口保留3项旧差异 |
| 固定301类型协议 | 188匹配/113差异 | 仅第254项INSERT binary RETURNING新增通过，其他300项完整实际响应保持 |
| 固定83/111/68/16 | 278项实际响应与C8相同 | 既有配置、REGTYPE等差异没有改预期 |
| 新PG参考RETURNING56 | C8为36通过/20差异，C3为48/8 | DELETE42内容和事务后状态正确，仍缺描述符 |

新增成本夹具分别记录默认分配器与累计new观察，不把单次局部CPU当作完整SQL分布：

| 局部夹具 | C8→C3实际观察 | 解释范围 |
| --- | --- | --- |
| extra helper，512行×3，捕获关闭 | 1,218,134→213,590次请求；88,677,248→14,491,520B | 累计C++new请求字节，不是live/峰值/RSS |
| 同夹具，捕获开启 | 1,450,070→445,526次请求；126,917,504→52,731,776B | 拥有值捕获的原功能校验保留 |
| 默认分配器extra helper，捕获关闭 | 单次进程CPU466.525→56.841ms | 独立辅助循环，不是整SQL或PG速度 |
| 公开游标512行 | 分配不变；单次冷CPU20.750→35.862ms | 慢值保留，不以helper收益替代 |
| 独立构造器 | 首次多1次请求/96B；预热后64次构造及25,216项检查中29,760→8,704次请求 | 共享表冷成本与常驻成本仍存在 |

原2322测试文件保持，新两个原生文件共34控制接入后为2324文件、1074个原生入口；本批头文件157个，ExprEvaluator实际sizeof保持248B；文件数、入口数与控制数不混算。新RETURNING20同源C8为17失败、C3全部通过。首轮原生20/2源于测试在另一序列会话读取currval，源码/失败保留，仅将原setval/currval观察置于同一真实Session；SQL与20项预期不变。C2公共回调重入诊断的2处回退由C3修复，原3项完整实际观察恢复到C8。

新56项剩余22/23/24/40/41/42只缺OLD/NEW别名描述符，47为虚拟数组载荷，53为历史数组NULL位图；均为普通未完项，未新增暂缓。完整查询S3/C3/S3的1638请求（1296计时、324预热、18 SET/SHOW（9+9））全终态，36组p50均低于两次S3，每预算12/0/0；不是与PG新速度比较。35类操作C8/C3/C8为630样本、每标签210项完整校验、3进程正常结束，18快/2慢/15居间；update_range和reindex为慢项，基线漂移全部保留。

全部证据、旧启动失败及性能结果见[本批报告](performance-report-2026-10-30.md#内置函数注册与复合-returning2026-11-03)；独立机器归档见全部原始统计（可选本地文件 `benchmarks/function-registry-returning-20261103.json.gz`）。以下C8及更早记录保留原始代别、失败和时钟数据。

## 2026-11-03 原始类型行物化分配优化

C8 `91d339db…` 仅重编实际修改的ExecCPP，沿用有效的新ABI对象谱系。选取的26原生入口全部通过；31协议入口仍为24通过/7既有失败入口。固定301观察仍有114差异，83/111各两项配置差异，REGTYPE68仍为57通过/11普通差异，参数16全部通过；这些入口的完整实际响应与C7相同，没有以修改预期刷绿。2322个既有测试文件均未改，不能将选取集称为完整106/95重跑。

实际512行公开游标的累计分配比C7少1536次请求/393216B，比S3少1024次请求、冷次少188256B/重启少188416B。完整查询唯一窗口的36组为5快/18慢/13居间，基线漂移和全部慢项保留；分配减少不是RSS或普遍速度结论。完整收据及原始样本见[本批报告](performance-report-2026-10-30.md#原始类型行物化分配优化2026-11-03)和机器归档（可选本地文件 `benchmarks/owned-datum-primitive-20261103.json.gz`）。下列C7及更早记录按其当时输入保留，原273与既有暂缓不变。

## 2026-11-03 拥有值复合输出与引用类型存储

本节对应基线 `6c27d232` 与最终功能程序 C7 `f135335e…` 的 226 源码输入。先以完整 fresh 构建建立新 ABI，再按真实依赖重编；C7 两个实际 CPP 重编、60 个对象经谱系核对复用，不能称每代均重编全部 62 TU。原始失败、首轮构建/配置问题与后续正确谱系分别保留。

| 批次/入口 | 实际结果 | 解释 |
| --- | --- | --- |
| C5 完整原生 106 | 105 通过/1 既有失败 | 例程数组签名入口的原退出失败保留 |
| C5 完整协议 95 | 86 通过/9 既有失败入口 | 5011 明细比较无新增错误结果，220 完整相等；不是全部通过 |
| C7 最终选取原生 26 | 全部通过 | 包含三个新增入口 38 控制；不是全库全量 |
| C7 最终选取协议 31 | 24 通过/7 既有失败入口 | bit、name、Bind、CTE、nested、interval、143 的完整失败继续保留 |
| 固定 PG18.6 301 观察 | C7 114 差异 | 比 AA52 的 201 差异改善 87，原正例未改成错误预期 |
| 数组位图/CAST 83 | 81 通过/2 差异 | 原 SHOW/UTC 配置预期不放宽 |
| 多态数组 111 | 109 通过/2 差异 | 原 SHOW/UTC 配置预期不放宽 |
| REGTYPE 真实物理 68 | 57 通过/11 差异 | 同数据目录两次进程 epoch，索引/COPY/冷读控制保留 |
| REGTYPE 正常参数 16 | 全部通过 | 文本/二进制、NULL、空值、边界及原错误检查 |

三个新增入口为 `owned_compound_spill_codec_test.cpp`（16）、`owned_compound_physical_spill_test.cpp`（12）、`numeric_special_binary_output_test.cpp`（10），共 38 控制。原 2319 测试逐文件保持，新增后为 2322 文件；文件、入口和观察不是同一种计数，不相加称已覆盖功能数。

C4→C6 的 REGTYPE68 从 29 差异降至 13，C7 再修正 CAST 输入数组声明与实际 PreparedReturningExecution 的行物化，成为 11；C6/C7 完整实际响应仅第 10/42 项改变，其余 66 项逐帧一致。C7 原参数16仍全过；自有两个同目录物理进程和参数进程均正常退出。SHOW、链式 CAST、域重命名/删除/重建连锁及 USING 的 11 差异全部按真实普通依赖列在[本批功能与成本报告](performance-report-2026-10-30.md#拥有值的复合类型输出与引用类型存储2026-11-03)，不笼统称暂停项。

原 273 完整对象/状态及 251 条历史原文须保持；本批新增近期记录只为 partial。资源55与1638请求执行完整通过值校验；四个公开成本进程完整3例/0失败。36组速度为4快/23慢/9居间，默认分配器和计数器分开。原 35 类操作的历史停机失败不重写，也不以本轮正确退出控制代替该验收。

## 2026-11-03 窗口暂存候选与类型协议调研

基线 `3d576b8b` 的S3与scratch1/scratch2严格隔离。两候选均完成既有71原生入口+永久10控制入口（72个不同入口）全部通过，额外cold6每代6/0；没有新增永久测试或修改既有2319文件。
两候选各自完整既有61协议入口为56通过/5保留失败，加220入口为62个不同入口57/5。五失败完整日志或JSON逐字保持S3；原四1641及143/8保持，不调查暂停模块。scratch2首轮220完整值/日志0失败但未持久化外层退出码；同源独立终态复核220/0、exit0且完整响应一致，首轮未覆盖。
固定301新调研观察的独立PG18.6参考完整通过预期阶段/字节/来源锚校验；三版实际响应逐项相同，各有201处PG差异，候选driver退出1但自有服务器正常退出0，不计PG兼容验收通过。误连17.2的版本guard失败和本任务UUID库清理结果保留。
每候选独立55资源请求/40000行118000单元、5正常context及预期只读kill/reopen通过；作用为普通最终Sort与这些实际读取控制，不证明窗口预算/写恢复/R15已修。每候选另一次完整1638请求/1620000行4725000单元、9正常context通过，全部1296计时保留。两版均因未获稳定跨预算收益而拒绝，未安装。
类型输出提案仅有ExprEvaluator/TypedSortSpill/PostgresProtocol统一树syntax-only通过；首轮混头63重定义错误、metadata静态阻断与全部依赖仍保留，未称全生产编译/运行通过。安装程序及生产源码恢复/保持S3，Goal active；数据与复现输入见[本批报告](performance-report-2026-10-30.md#窗口暂存分配与类型输出调研2026-11-03)。

## 2026-11-03 窗口结果共享与排序投影

S3 `aa52b5fe…` 使用冻结216源/62生产对象，147头、Main、网络协议、实际frame/context/provider及原共享比较/R177/R185保持；只在ExecCPP增加私有状态/接线，并扩展私有窗口宿主。
原71个原生入口全部通过，加新10控制入口，共72个不同入口通过。新10直接读取512行物理表，经真实绑定/公开cursor验证重复纯LAG/SUM、完整嵌套record/OID数组、同图重启/提前close、独立命名窗口、LIMIT0及22012。
独立审查后加强错误前缀为完整integer行[[1,0,0],[2,-1,-1]]、3列真实OID23及两次重启一致；冻结a585bd7a源在C1/S1/S2/S3均10/0。先前较弱源和所有日志保留。
新固定220观察包括53条窗口查询及DDL/序列seed/post，独立PG18.6为220/0，原C1为220/27，S1/S2/S3均220/0；三版全部case/fullactual/raw/normalized/match一致。
原155观察完整保留，归一化仅由真实id LIMIT0锚定该物理表OID，不放宽类型/格式/消息次序/返回行/错误/计数。稳定/不可变/易变函数、命名声明、wrapper/CASE、hidden排序及双保留别名反例均严格保留。
S3旧61协议首次56pass/5fail，合并新220后62不同入口57pass/5fail；190项本轮首个完整入口通过。Bind463/40、CTE747/29、nested325/42全文log与S2字节一致；interval106/10及原143/8完整JSON字节一致，原四1641观察不变。
190的全部server observation/rawFrames/compatibility oracle及状态与S2成功独立观察相同；随机自有schema UUID导致请求SQL/frontend packet不同，没有归一化任何服务响应，也不声称整log byteequal。
S2旧61首轮55pass/6fail的连接103、planned190/recorded0/attempted0日志保留；终态后同源同S2独立一次完整190/0（53项预期SQL错误、cleanup/序列基线健康），按实际完成观察合并新220为62入口57/5；不改写S2首轮56/6。
原143恰42/43/85/86/128/129六项改善14→8，余137 fullactual/normalized/match不变。剩余catalog2/record-json错误需求3/compound format1 binary3仍开放，不笼统归入暂缓。

同源512行warm实际cursor的new请求：单LAG226489→226489、双LAG419723→232335、四LAG806565→244394、双SUM44542→43514；接收行和restart/close在计量内，初次建图在外。
单份请求字节只差-3B，是微小对象布局记账，不宣称内存收益。S2单份多1请求/8B的原始结果保留。S3仅对完整stage两套策略均无共享/无外来别名且原producer顺序成立时使用原类型化循环，隐藏重排或共享需求仍走完整通用路径。
请求字节、S2完整36项慢值、另行68/48进程诊断、S3资源和全量时钟分别见[本批报告](performance-report-2026-10-30.md#窗口结果共享与排序投影2026-11-03)，不混用累计请求/时钟/live/truepeak/RSS。
原2316测试文件均未改，新3资产按标准发现/单注册行接入；原273完整对象、249历史、725保护记录保留，新增近期记录为partial。文档后最终检查另按真实收据记录，整体Goal active。

S3实际Main资源55请求/40000行118000单元全部通过；完整1638请求/1296计时、三预算和9正常context成功。重复两/四份LAG(length)降低37.94%–40.83%/63.65%–66.34%，但原common8仍16/24组p50高于两次C1；全部36组11快/19慢/6夹两旧，不能宣称全面提速。完整原始12样本、min/max、漂移与S2历史均保留。

## 2026-11-03 窗口整数键缓存与实际执行成本

C1 `56d06bca…` 使用冻结216源输入、62生产对象；公共147头、Main、ExecCPP/共享Set/R185/R177/真实frame-context-provider均与b04基线字节一致。
原70原生全过，加新实际游标36控制入口全过，合计71个不同原生入口。相同新36在C9有3个成本断言失败，33个语义控制均通过；不是三个新SQL bug。
成本控制的warm实际cursor累计C++new 450603→73176，请求bytes19260574→10314925；原Input外层容量在warm已分配，不能当cold/activepeak/live/RSS下降。
新143在独立PG18.6全过、原C9和C1均14处差异且fullactual逐项相同；首次fixture错误要求用户OID>16383导致多3项失败，已仅改为实际pg_type正OID，原源/143-17/PG原预期保留。
14分类为catalog来源2、secondary record-json的rank错误前缀3、重复volatile window调用共享6、compound binary结果3；没有改期望、删SQL或将它们泛称暂停项。
原60协议仍56/4，Bind463/40、CTE747/29、nested325/42整log及interval106/10完整观察与C9一致；加新143入口后61unique/56pass5fail。没有把观察数当独立缺陷数。

公共API诊断分clocks/allocations/evidence独立进程；before与C1各48进程、144次1000行结果全部0，各144000行/396000单元。
16组owning行/descriptor/typeOID/来源/公开context及图rows/loops完全相同，仅排除跨进程指针数值和运行时间；同一图的重启身份由实际public cursor核对。
CPU p50降低41.85%–61.90%、C++分配请求53.89%–63.96%，未将allocation版时间混入clocks，也未将inclusive节点耗时相减后命名为exclusive comparator CPU。
初次建图每case仅一次、仍约11.6–38.2ms；解析/规划/建图与执行分别报告。C++请求字节不是malloc全量、live、peak或RSS。

实际Main普通finalSort匿名FD/EOF、owned强杀和同目录重开等43请求通过，原1072fixture不变，全部自有进程退出。该资源范围不包括Window partition/stage/cache的预算治理。
本批不重跑C9已有35操作shutdown失败，不把新的只读资源正常退出当作修复该停机问题。
额外allocator18进程/162采样/12006行24012单元全0；整数首/末行uordblks +68160B，文本+22544B，单行+48B，close保留容量/RSS不一致原样报告，不声称truepeak降低。
整SQL864计时+216预热+18SET-SHOW完整1098请求全值通过；4/16MB全部16项p50较两旧低22.3%–39.1%，64kB保留3个较两旧慢项及全部漂移，无重跑。
源码范围pre-doc29项、原273完整对象/raw数组与248历史、2313既有测试、725专属记录和754 Markdown路径均保持；最终版本及完整24项SQL样本见[本批报告](performance-report-2026-10-30.md#窗口整数键缓存与实际执行成本2026-11-03)。整体Goal仍active。

## 2026-11-03 类型化窗口宿主与有序输出复用

最终 C9 `c696d3b2…` 使用同代 61 core、Main 及已重编译且与当前公共头匹配的 stub；主回归 68 原生入口全部通过，另两个独立原生入口也通过，合计 70 个不同入口。
新 kernel 223、宿主 37、异常清理 3、interval 除法 39、计数绑定 30、有序输出执行 16，共 348 个控制全部通过。
覆盖真实行源/过滤、derived/CTE/相关作用域、真实 SourceContexts JOIN、三种参数 origin 同图重启、完整 typed owning 值/描述符、NULL/枚举/OID、提前关闭/EOF、运行错误前缀与 WITH TIES。
通用 Core JOIN lowering 未实现；上述 JOIN 结果不能推广为所有 Core 计划支持。

新永久协议四入口分别为窗口宿主 226、输入键 241、interval 除法 106、有序输出需求 201；完整 SQL/PG18.6 预期/错误阶段和原始响应均保留。
窗口宿主 226、有序输出 201 在最终 C9 全过；键 241 与 interval 106另用同一最终C9完整运行，按实际结果与主58合并为60个不同协议入口。
interval 106 的 10 个差异仅为常量错误的 Bind/Execute 阶段；值、类型、SQLSTATE 和 20 个 AVG 控制均符合严格预期。未改预期、未过滤失败、未恢复 R303 等暂缓调查。
最终同代60个不同协议入口为56通过/4失败；其中主协议回归58入口为55通过/3失败，另键241通过、interval106/10失败。新宿主与有序输出已包含，重复运行的同一 201 不重复累计。
既有失败是 Bind/portal 完整 463/40（日志字节与旧版相同）、CTE/window-owner 747/29 和 nested-window-projection 325/42；后两旧版分别 747/453、325/77。剩余差异仍开放，不能泛称全部属于参数阶段暂缓。
前批 binding58 的实际窗口子查询宿主缺口在当前入口已通过。前批完整910原始观察与其中独立SELECT的9处差异仍保留，本批没有把该历史完整矩阵描述为重新全量验收。

最终运行资源三阶段全过：共同查询旧/新/旧 24 次完整 1,000 行核对；不兼容最终排序在 64kB 实采最多2个匿名排序 FD，16MB 未采到，均验证1,000行/3,000单元且 EOF 清理；
自有进程匿名文件打开时 SIGKILL，原目录重开核对基表1,000行/4,000单元及再次1,000行排序。共43个工作负载请求，28个完成全值读取、1个强杀读取、14个SET/SHOW。
1072个源夹具文件不变。另35类操作每类一次全部数据校验成功，但server context退出时抛std::system_error: Invalid argument，返回-6，driver exit1且complete=false；该入口不能记为通过。原始失败保留，R15既有暂缓保持，未调查/修改停机链或重复挑选通过样本。它不是并发/任意写入崩溃或真实TLS验收。

C1..C9 的不可变二进制、源/对象输入、全部失败及修复前后观察保留；初次 native JOIN 夹具/错误阶段、序列脚本和 metadata 检查器问题单独标记，没有算作产品修复。
实际修复包括窗口子查询宿主、窗口键求值顺序/复用、真实 WindowClause 身份、继承/放置规则、FILTER 与参数需求、ntile 首行NULL、interval 分数级联、异常清理及最终输出排序需求。
C7相对旧58的14个新增回退曾被总失败数减少掩盖；逐观察对比后全部修复，原失败和C7已完成的64kB性能窗口完整保留。
新增原生16控制首轮15/1来自两个新增控制未显式启用低层Core常量规划，真实C8 Main同源PG14/0；只对新增15/16使用真实公开规划owner后16/0，原14逐字保留，没有改变通用Core默认规划策略。
C9仅在私有窗口read减少一次整行上下文复制、删除重复分区/排序键datum；三种origin/真实owner/已有输出快照不变，边界检查时点保留。
原2302个测试、原始273项完整对象/原子条款和725个保护文件字节不变；受保护共享排序助手、原聚合执行与真实参数帧/provider/portal边界审计通过。
方法、研究来源、所有慢值、开放项和本批证据路径见[窗口宿主报告](performance-report-2026-10-30.md#类型化窗口宿主与有序输出复用2026-11-03)。整体Goal保持active。

## 2026-11-02 全局计数表达式与动态排序上限

最终相同61 core的48原生入口全过；新执行33、绑定34、语法840控制全过，同最终源旧ABI分别33/31/572处不符。
新协议75与900在PG18.6/最终58c94e05…全过，旧版61/604处不符；binding58的PG全过、旧53、新1处差异仍是实际窗口子查询宿主缺口。
最终36协议按各入口完整结果34/2，既有Bind完整463/40日志与前版逐字节相同；首候选原33为31/2，普通SELECT超时失败保留，最终同源原超时入口通过，不改超时/连接/重试策略。
原完整910观察最终前900全过，4个独立SELECT的10观察中9处差异未删；没有把接受子集充作全部SELECT计数支持。

旧860中仅2个PG合法括号参数FETCH断言迁移为严格AST/源位置验证，其余858字节/顺序保持；原860/2日志保留。
旧VALUES63中1个K1强制落盘前提修正为动态NULL，保留真实落盘/22012/终止；新增K1控制由PG核定精确源/键计数25/24，最终64/0、旧64仅新成本契约1失败。
新执行最初32中2个同类资源前提错误与所有原源/日志保留，最终33严格验证有限无I/O→NULL落盘→有限不新增I/O、真实异常身份、原图/参数来源、取消/超时/EIO与有限FD。

12项实际Main资源全过，4161行/12483单元及精确描述符全值正确；最多2个排序FD、EOF清理，1072夹具文件未变。
35类操作每类一次是有限正确性检查；匿名动态计数排序文件内强杀、重开1000行/4000单元及再次2000行排序通过，不是任意写入恢复或真实TLS验收。
1620整SQL样本/405预热/36SET-SHOW与独立432执行样本/108预热分层保留，后者10800行/32400单元全部owning及同图校验通过，仍无普遍加速结论。
同代构建、全部失败、完整性能样本及开放项见[全局计数报告](performance-report-2026-10-30.md#全局计数表达式与动态排序上限2026-11-02)，证据目录 `build/pg-feature-global-count-xqbytfo5/`；原273/725与所有用户暂缓不变，整体Goal active。


## 2026-11-02 集合整数键与比较参数优化

原44原生全过，加19真实算子metadata/restart/spool/成本控制，最终45全过；旧19仅6项成本预算失败，功能metadata/resource全过。
新66在PG18.6/前版/新版同源码全过，33协议32/1；原112/143/33/59/52及既有463/40观察不变。
真实integer spool独立arity与公共源宽度错误的XX000/FD0/terminal next均核验，不称私有header破坏测试。
uppercase OID前提共47失败（2个DDL错误、45个级联）及harness错误保留；仅fixture物理BIGINT+真实o::oid，预期不变，未修该DDL。
所有累计分配（非RSS/CPU）、输入顺序计数、1980延迟及慢值、Main资源/35类有限操作/强杀重开见[集合键缓存报告](performance-report-2026-10-30.md#集合整数键缓存与比较参数复制2026-11-02)；原273/725及所有暂停边界不变。

## 2026-11-02 集合排序预算与 VALUES 查询子句

最终相同 61 core 的 44 个原生入口全部通过。新 SetSort 算子 26、语法 860、VALUES 执行 63 共 949 控制全过；同最终源码旧 ABI 基线分别 20/694/63 失败，均为观察数，不是独立 bug 数。
集合 112、VALUES 143、枚举 33、显式类型计数 59 四份固定协议矩阵在严格 PG18.6/最终程序全过，旧版分别 8/127/20/51 处不符；新增类型修饰/语法阶段 52 严格观察全过。
覆盖真共同类型/绑定范围、参数三 origin 同图重启、相关与 shadow 子查询、volatile 求值次数/顺序、NULL/负数/溢出、隐藏键同行、完整递归 metadata、实际匿名文件与有限 FD、提前关闭、取消和超时。

完整 31 协议首轮为 29/2；暂缓 Bind/portal 的 463 项完整日志及其中 40 处差异与前版逐字节相同。
另一失败在 start_ours 的 sock.connect、尚未发送 SQL；同一测试源码和程序独立重跑通过。最终逐入口复核为 30/1，首轮整批结果与原失败日志保留，未改连接策略、超时或重试逻辑。

新增52永久协议入口独立验证通过；全部32个已运行入口按各自最终结果复核为31/1。
首轮 C3 原生两失败源为夹具 collation C/c 及 grammar child/span 预期；C4 的 :: AST 形状与参数槽位四项预期也仅按真实绑定修正。
原失败、源、PG 预期和同源码旧版均留存，不把它们算作生产修复。真实 TIES cancel/timeout 清理、CASE Parse 异常逃逸、缺操作数、类型修饰截断已修复。
该前批全局集合表达式计数曾静默被忽略，随后部分已解析形状明确报 0A000，当时仍列未实现；本批普通 UNION ALL 接入另见最新记录。原始 52 探针的 C4 实际只完成 49 项即 SIGABRT，剩余三项未观察；最终相同严格预期完整 52/0。

实际 Main 全值 4,107 行/12,321 单元的七项资源核验全过；首轮采样曾把 mkstemp→unlink 的瞬时命名 FD 误判，后按同 FD/路径转为 deleted 或确实关闭且路径消失验证，原观察保留、生产文件 helper 未改。
35 类操作有限检查、匿名文件打开时 SIGKILL/重开 1,000 行/4,000 单元及再次集合排序通过，不是任意写入崩溃或真实 TLS 验收。
同代构建/哈希、所有失败与性能数据见[集合排序与 VALUES 报告](performance-report-2026-10-30.md#集合排序预算与-values-查询子句2026-11-02)，证据目录 `build/pg-feature-set-sort-wi9y4qzg/`；原始总账与专属暂缓未变。

## 2026-11-02 普通类型化排序预算与比较缓存

最终 39 个原生入口全部通过；新增 codec 51、通用有界段 17、真实算子 17，共 85 控制。
覆盖完整 owning ExprValue/四类 RowContext 容器、递归 record/OID/NULL、实际低预算文件、TopN/超大行、有限 FD、
多轮归并、短 I/O/EINTR/ENOSPC/EMFILE/损坏输入、主异常清理和 volatile 需求。
真实 SourceContexts 的 JOIN 绑定测试不等于实现新的 JOIN 算法；公共 buildPreparedQueryPlan 的 CTE/derived VALUES 与实际堆另独立执行。

所选完整 26 协议入口为 25 通过/1 失败；新增固定 108 在严格 PG 18.6/最终程序全过，旧版仅 NaN WITH TIES 两处失败。
原 80 控制顺序和预期不变，追加 28 个无 ARRAY/无 LIMIT 的普通入口控制；Simple 与正常 text/binary 不限额 Execute 均保留。
旧 Bind/portal 完整 463/40 观察逐字节相同，不排除失败、不恢复 R197/R303/R304/R305；旧会话 470 等完整回归通过。

首批 38 原生有一入口失败：新普通回调使用 std::sort，使原 80 中 16 项 stable_sort 分配观察未发生；
恢复原稳定批次回调后最终 80 全过，共享模板和全部原断言字节不变。没有恢复 R185 的旧专项调查。
原 TopN 八项的 SQL/排序/NULL/行数/需求断言保留；旧四项要求保留全输入的资源契约被新的严格预算要求替代，
64 KiB 下全部八项要求输入结束活跃分配小于 1 MiB，旧版四项失败、新版全过。原源码/初次四失败与相同默认预算观测均保留。
codec 初次编译缺少实际中断声明、初版 NAME 声明/SHOW 标签/重复二进制 statement 名、
算子夹具的树观察/序列目录/Offset open 时点错误及全部候选失败也保留，不把夹具失败写成已修生产能力。

实际 Main 同一 9 项旧版 6 项资源失败、最终全过：低预算 6 项有匿名文件，高预算 3 项无文件，完整值正确、最多 2 FD 且全部释放。
35 类操作有限检查和类型化匿名文件内 SIGKILL 后重开 1,000 行/4,000 单元格通过；不是全库恢复或真实 TLS 验收。
构建、全部原始记录、1,584 个完整延迟样本及限制见[类型化排序报告](performance-report-2026-10-30.md#普通类型化排序的预算与比较缓存2026-11-02)。
证据目录为 `build/pg-feature-typed-sort-zm9x0zst/`；原始 273 项与专属暂缓保持原文。

## 2026-11-02 会话 work_mem 与实际排序预算

36 个原生入口全部通过；新增解析/状态 136、真实 Sort/Config 27 控制，共 163，覆盖会话/启动默认、事务/保存点及预算打开时快照。
现有搜索路径/时区语法、扫描/MVCC、TOAST/索引、恢复和排序错误控制重跑通过。
实际 Main 所选完整 25 协议为 24 通过/1 失败；新增完整 470 在严格 PG 18.6/最终程序全过，旧版完整 404 处不符。
保留原 391/448 所有断言与步骤，追加缓存、语法和警告/错误顺序，验证 Simple 与正常格式不限额 Execute、OID/text/binary、原始帧和 Ready。

首候选完整 448 有 8 处不符；b190 虽通过 448，新增 22 个错误边界仍有 4 处不符，随后移动警告至值校验前再完成 470。
第一版 PG 检查器的 143 个 bytes/str 字段名差异也保留原源码/日志；没有将错误前缀/帧断言改为多个可接受值。
最终唯一失败仍为暂缓 Bind/portal 的完整 463/40，与前版全部观察逐字节相同；b190 的完整 25 另有部分 COPY 帧关闭失败，
最终入口通过不改写原失败，也不恢复或关闭 R197/R303/R304/R305。

实际 Main 的 31 个会话预算/FD/重载控制全过：低预算落盘、高预算不建文件、两个连接互不改值，最终核对 4,000 单元格。
35 类操作有限 smoke、匿名文件内 SIGKILL/重开及再次排序通过；不作全库、完整例程 GUC 或真实 TLS 验收。
CMake 21 次成功编译/16 个不同 CPP、链接 62 对象；最终 Main-only 变化后核对相同 61 core，复用不链接 Main 的 36 原生，实际 Main 另完整重跑。
504 个独立 SQL 样本与 600 次 CPU 诊断均保留，未证明全面提速或无回退，见[会话工作内存报告](performance-report-2026-10-30.md#会话工作内存与实际排序预算2026-11-02)。
证据目录 `build/pg-feature-workmem-_a2m0fg2/` 的 `native-final.json`、`protocol-final.json`、470 旧/PG/各候选完整日志与 `final-provenance.json` 记录来源。

## 2026-11-02 最终归并按需输出与排序绑定恢复

最终 31 个原生入口全部通过；新增 8 个归并控制和 32 个真实堆 NULL 绑定生命周期控制，旧版分别 6/26 不符，新版全过。
现有 I/O 16 个控制也通过；输出 EIO 从旧 0 行改为精确 1 行后报 58030，原失败日志保留，未放宽为任意前缀。
错误后立即清理，重复 next 无额外 I/O；失败 open 的诊断、主异常身份、嵌套/析构和后来绑定均检查。

实际 Main 所选完整 22 协议为 21 通过/1 失败；同一排序完整 47 条在严格 PG 18.6/新版全过。
既有暂缓 Bind/portal 的完整 463 中 40 处差异与前版逐字节相同；完整 timeout 入口通过，不据此恢复或关闭 R197。
实际匿名文件内 SIGKILL、重开 1,000 行/4,000 单元格、再次排序及 35 类操作有限 smoke 通过。

本批只改 ExecutionPlan.cpp，CMake 两次成功重编该单元并链接 62 对象；原生链接 61 core，未称 fresh 全部编译。
新测试的首版旧程序未捕获预期 EIO 而中止、原输出 EIO 断言失败均保存，之后完整重跑所有控制，没有删除失败观察。
宽行原生 15 样本约快 1.78–1.86 倍；504 个 SQL 样本未证明稳定提速，960 混合诊断另存，详见[最终归并报告](performance-report-2026-10-30.md#最终归并按需输出与排序绑定恢复2026-11-02)。
原始 273 项、原子条款、专属问题/暂缓记录及共享排序中断 helper 未改；这不是整库或完整 PG 验收。
证据目录 `build/pg-feature-query-oxy0qhou/` 的 `native-final.json`、`protocol-final.json`、新旧完整日志与 `final-provenance.json` 记录实际来源。

## 2026-11-02 普通物理排序预算与外部归并

该历史批次的 61 个 core 对象通过 29 个原生入口：前批 24、三个新排序入口及 redo_crash_recovery/recovery_integrity。
新入口完整 39 控制（17 内存、16 I/O/清理、6 真堆/TOAST），冻结旧版分别 13/15/4 不符，新版均全过；不是 32 个独立缺陷。
逐输入调用边界及 EOF 的分配观察分开记录，完整消费所有结果；另验单个 256 KiB 超大行。
真实 syscall 包装只用于测试程序，验证短传输、EINTR、ENOSPC、EMFILE、EOF/EIO、截断失败、取消及原异常/清理次数；没有生产故障注入 hook。
新测试的链接注解由整批、单项及 sanitizer 构建脚本共同读取，现有构建路由检查通过；本批没有运行整库 sanitizer。

随后只改 Main 接入和函数拆分，全部 61 个 core 哈希仍相同，因此复用这些明确不链接 Main 的原生结果；
最终 O2 实际 Main 另完整跑 22 个协议入口，结果 **21 通过、1 失败**。
新增完整 **47 条**在严格 PG 18.6/最终程序全过，冻结旧版 1 条 ORDER BY 1 整数按文本排序失败。
覆盖实例配置 64 KiB、NULL 顺序/空串/文本 NULL、浮点特殊值、日期/时间、BIGINT、参数/二进制结果、投影重排、别名/序号、AND 及未扩大的其他分流。
NUMERIC >2^53 控制继续走原比较所有者，没有因接入物理 Sort 变成 double 比较。

未通过的是既有暂缓的 Bind/portal 完整 463：旧/最终 40 处差异、全部观察逐字节相同。
前一 `1865fddb` 候选的完整 22 为 20/2，另一项为 statement_timeout 的部分 COPY 帧关闭；
隔离旧/新/旧也均未通过，失败点不同，不能认定同一根因。最终该完整入口通过，不擦除前述失败、不声明 R197 修复。
专属 R197 记录中的既有 COPY 响应/中断暂缓补入[中央索引](deferred-scope.md)，没有继续相关实现；NetworkServer 和共享 CPU 排序中断 helper 保持原字节。

初始 37 条的 `pg_settings.setting::integer` 在 PG 全过、本项目一处 0A000；该目录表达式缺口保持未修复。
配置核验改成原生 text 列后保留全部其他 36 控制，并扩展为 47；最初失败和 PG 对照没有删除。
首个仅算子候选虽然通过原生/协议控制，却在真实 SQL 文件观察中失败；补 SQL 接入后才捕获实际匿名文件。
O0 Main 的快速功能构建只作预验，最终声明使用另行 O2 构建的真实 Main。

最终 Main 的实际匿名文件内 SIGKILL、无命名残留、重开 1,000 行/4,000 单元格及再次全值排序通过。
35 类操作也完成预热和一轮现有检查，只作有限 smoke；后续独立最终延迟 504 样本、前期 756 样本及 900 查询 CPU 诊断分开保存。
收益与较慢控制完整列于[报告](performance-report-2026-10-30.md#普通物理排序的内存预算与外部归并2026-11-02)；不据此通过全仓库、真实 TLS、全故障恢复或完整 PG 行为验收。
证据目录 `build/pg-feature-sort-1be1avdu/` 的 `native-final.json`、`protocol-final.json`、旧/PG/新日志、
`timeout-isolated.json`、`main-sort-crash-outlined.json`、`operations-outlined/operations.json` 和 `final-provenance.json` 保存范围与来源。

## 2026-11-02 普通 LIMIT 需求与运行错误前缀

最终 24 个原生入口通过。新增结果前缀原生完整 16 项验证 SQL 错误、hasError、open/close 错误、非 SQL 异常身份、
close 恰好一次、NULL/空串/文本 NULL/UTF-8，以及保留前缀与默认 checked 清空之间的独立契约。
原 23 项扫描、MVCC/快照、TOAST、索引、聚合、排序取消等入口全部重跑通过。

完整所选 21 个协议入口 **20 通过、1 失败**。新增 `physical_limit_demand_protocol_e2e_test` 完整 62 条在严格 PostgreSQL 18.6/候选全过，冻结旧版有 9 条失败。
覆盖 Simple/text Bind/binary Bind 与结果、LIMIT 0/超量/OFFSET、未请求行中的错误、序列及存储写函数调用次数、DISTINCT/聚合、
FETCH、负数/负零计数、单列星号/NULL，以及 OID/typmod/属性来源。另检查错误前 5 行的原始帧与二进制值，随后 22012 且没有 CommandComplete。
首份 54 条夹具误用“错误前无行”的通用 helper，实际 PG 在第 6 行失败前发送 5 行；保留该失败，改成明确校验 PG 原始行前缀及帧顺序后扩展为 62 条，没有放宽断言。
仅执行分流的中间候选仍有错误前缀和负数 LIMIT 2 条失败，后续才补生产修复。

未通过项为既有 `bind_portal_lifecycle_protocol_e2e_test`：完整 463 中旧/新各 40 处不符，全部观察逐字节一致；不算 40 个独立 bug。
专属 [R304](issue-review-r304-bind-portal-lifecycle.md)/[R305](issue-review-r305-result-format-demand.md)已记录用户暂缓，此次只保留未过滤回归，不修改 Bind/格式策略或恢复调查。
额外有限行数 portal 观察共 6 条，PG 全过，旧/新各有相同 2 条差异；没有接受该观察为修复，不以本轮不限额 Execute 的前缀通过关闭共享 portal 能力。
R303/R304/R305 既有范围补入[中央索引](deferred-scope.md)，专属暂缓记录与原始 273 项状态保留。

35 类操作完成预热及一轮现有检查；该 smoke 与相邻编译/回归重叠，不用于性能结论。
另有隔离的六类 216 个旧/新/旧延迟样本，见[性能报告](performance-report-2026-10-30.md#普通-limit-按需执行与错误前缀2026-11-02)。
本批不是全仓库、恢复/故障注入、真实 TLS 或完整行为兼容验收；默认持久化和 15 秒协议期限未放宽。
证据目录 `build/pg-feature-limit-20261102-tafn38be/` 的 `native-final.json`、`protocol-final.json` 包含实际退出码，
`portal-existing-failure-comparison.json`、`protocol-before-reference-62.json` 和 `final-provenance.json` 保留未通过范围、参考版本及当前源/对象/程序核对。

## 2026-11-02 按页物理扫描与固定快照

最终候选通过 23 个原生入口、17 个协议入口，既有 35 类操作也完成预热及一轮现有 oracle 检查。
新增物理扫描原生 6 项：冻结旧版有 1 项 open 内存失败，其余值/NULL/重开控制通过；新版完整 6 项通过。
新增跨后端快照 8 项：autocommit、READ COMMITTED、REPEATABLE READ、SERIALIZABLE 四种场景中，
游标打开后另一后端提交 UPDATE/DELETE/INSERT，原扫描仍得到 192 行旧值及旧 TOAST，随后新扫描得到新值。
统计专项验证提前停止、EOF、重复 close、析构和未打开子算子的 NULL 绑定；增加真实 allocator 关闭故障后验证 58030、页/表锁释放与重开。

新增写函数排序协议完整 13 条，在 PostgreSQL 18.6、冻结旧版和最终候选均全过；
覆盖同一语句中的后续页修改、显式事务及回滚。前批完整 48 条 Top-N、80 项原生排序取消、190 条聚合排序和 69 条参数索引均再次通过，
相邻原生还包括并行执行、MVCC、索引快照/损坏、丢失堆文件、TOAST 失败、VACUUM/快照导入导出；协议包括事务特征、完整值和 NULL 谓词。

公共头变化触发 CMake 13 个生产单元重编，另明确重编两次 ExecutionPlan 以核验资源释放及统计锁边界，当前 62 个对象链接；不是重新 fresh 编译全部 62。
PG 参考首次在监听后、就绪前收到 57P03，未执行任何专项 SQL；保留日志，并用 pg_isready 在原 15 秒启动期限内判断就绪后才完成参考检查。
初次四类 144 样本、扩展六类 216 样本及最后统计锁边界修正后的六类测量分开保存，不合并择优；实际数值、内存口径及剩余普通 LIMIT 分流见[性能报告](performance-report-2026-10-30.md#按页物理扫描2026-11-02)。
证据目录 `build/pg-feature-scan-20261102-i7t0b3bo/` 中，最终原生汇总为 `native-release.json`（前阶段及统计夹具增补原始运行另存），
协议为 `protocol-release.json`，生产输入/实际对象/当前测试源与二进制核对为 `final-provenance.json`。
这不是完整 PG 兼容、全仓库、真实 TLS、长期并发或崩溃恢复验收；分区/RLS 和其他用户暂缓范围未改，273 项原状态不变。

## 2026-11-02 有界排序与类型化执行

- 最终候选通过 11 个原生入口和 11 个真实协议入口；新增 `prepared_topn_memory_test` 完整 8 项，
  `prepared_topn_protocol_e2e_test` 完整 48 条在本项目及 PostgreSQL 18.6 均全过。冻结旧程序跑同一份 48 条有 11 条失败，原始日志保留。
- 协议覆盖 Simple、text Bind、binary 整数 Bind 和 binary 结果、多键/NULL/OFFSET、0/超量 LIMIT、DISTINCT/WITH TIES、
  排序键与投影的序列调用次数、丢弃候选中的除零错误、OID、超出 2^53 的 numeric/bigint、整数最小/最大值、NaN/Infinity 与虚拟生成列的有效值。
- 10 个相邻协议入口包括完整 190 条普通聚合排序检查、69 条参数索引检查、取消、子查询上下文、存储函数与 FETCH 边界；
  10 个其他原生入口包括完整 80 项排序中断及扩展后的 NULL 位图逐列/按行等价与嵌套绑定恢复检查。
- 既有操作驱动的 35 类全部完成一轮检查（另有预热）；该轮与原生编译有重叠，只作为有限正确性回归，不用于提速结论。
  独立旧/新/旧延迟测量含 144 个已校验样本，详见[性能记录](performance-report-2026-10-30.md#有界排序-top-n2026-11-02)。
- 额外三方探针确认既有缺口：虚拟生成列 `b AS (1/a)` 在 `a=0` 且读取 b 时，旧版和新版均返回 NULL，PG 18.6 报 22012；
  只读 a 的控制三方均成功。本批没有关闭生成列表达式错误传播，也不把上述有效值检查视为全部虚拟列兼容。

本批仅重编译有变化的生产单元并链接当前 CMake 对象，不是重新 fresh 编译全部 62 单元。
NULL 位图测试初次编译缺少 DbError 头文件、早期候选的延迟回退、浮点排序失败及 10,000 行夹具加载超时均留有原始记录。
未修改原始 273 项状态、用户暂缓项、R244 Bind 规划、默认持久化或协议期限；未执行完整仓库/TLS/并发/恢复矩阵。
证据目录为 `build/pg-feature-topn-20261102-bc582b_s/`，最终入口退出码见 `native-keycache.json`、`protocol-keycache.json`，
测试源、生产源、对象及程序哈希见 `final-provenance.json`。

## 2026-11-02 PostgreSQL 差距评估与操作对照

复核 273 项总账及功能族分布，没有改变 complete/partial/unverified/deferred 状态。
使用 `scripts/benchmark_postgresql.py` 在两个私有的本机进程执行既有 35 类操作：双方各预热 35 类，
再各完成 210 个计时样本，既有驱动的协议/结果检查均通过，范围及只读事务/序列的有限 oracle 见[性能报告](performance-report-2026-10-30.md#postgresql-186-同机对照2026-11-02)。
参考进程严格核验为 PostgreSQL 18.6；已有默认 `pgref` 实际为 17.2，没有用于本次对照或被修改。
这不是新一轮全仓库回归、完整 PostgreSQL 差分、真实 TLS、长期/并发或生产验收；[差距评估](postgresql-comparison.md)说明尚缺的能力和证据。

## 2026-10-30 数据库性能批次

2026-10-30 数据库性能批次：最终候选通过 **123 项原生入口和 45 项真实协议入口**，WAL 追加故障矩阵完整 246 项检查全 0。
35 类操作的新版本完整完成 315 个样本；前后对照采用双方均完成的前两轮各 210 个样本，旧版第三轮 CHECKPOINT 错误保留。
测量方法、完整耗时表、故障回归、早期失败、构建/源码哈希和复现命令见[性能测试报告](performance-report-2026-10-30.md)。
默认持久化设置与协议 15 秒期限未放宽；这是本轮指定范围，不是全仓库兼容性或历史 R164 根因关闭。下文历史批次继续按原范围解释。

## 2026-11-01 文档与系统一致性核查

版本一致性、兼容性契约、数据目录端到端、`version()` 协议及原生配置测试共 5 个指定入口通过。
另在私有服务执行 23 条协议观察，包括 README 原文 9 条 SQL、保存点回滚结果、配置默认值/重载/重启和模式门控，全部通过。
实际缓冲池参数来源和后台 checkpoint 间隔只经源码追踪确认；首次 CMake 配置因未安装工具退出 127，该失败记录保留。
同日已补装 CMake 4.4.4，按 README 完成配置和完整编译，新编译 62 个单元；增量构建没有重复编译。
对新产物 `build/cmake/dbms_main` 运行数据目录、`version()` 协议两个入口及上述 23 条文档观察，全部通过。
根目录原程序未替换；本次构建采用 TLS stub，没有重跑真实 TLS、完整 CTest、性能或兼容性矩阵。
修订项目、原始证据与其他覆盖限制见[文档核查记录](documentation-inventory.md#文档与系统一致性核查2026-11-01)。

近期修复与历次验证集中见[审查索引](review-index.md#近期修复与验证记录)，当前实现和性能范围见[状态说明](production-status.md#当前状态与验证范围)。

## 历史记录（以下状态与数量均指记录当时）

## 当前版本：R176有限排序修复，完整矩阵仍有失败

[R176](issue-review-r176-ordinary-aggregate-order-keys.md)的有限源码修复已本地提交`a35658c0`：
保留全局SUM/COUNT真实ORDER键，纯绑定及错误阶段、FILTER/NULL需求、缓存typed排序、
共享参数/重复键和方向身份有native61及完整协议190回归，两侧专项均0。
完整PG190对照0；旧版本190次完整观察59通过131失败，不把这些重复模式称为131个独立缺陷。
工作区完整72入口实际全0；干净版两次完整72均外层1，各71项通过，均在R164入口socket超时，
无完整956成功footer，清理出现延迟响应错位。超时根因未确定，也未证明与R176无关；
保留全部失败，不提高超时、不改持久化、不移除断言，不宣称双侧完整矩阵通过。
每侧35native/34协议/3真实Main顺序及原70断言保留；每侧97对象/39程序及源文件独立核对。
三个Main采用accepted测试体的路径投影及显式私有数据目录，不夹带工作区session测试改动。
Root fresh58、normal wrapper复用当前58链接、repeat零编译/零链接；clean fresh2+56当前header
donor源自独立fresh58 V3，未伪造clean常规build/repeat。提交的2198源文件与tested clean逐blob一致。
跟踪597份MD、917native+564注册Python+3Main=1484入口；工作区600份MD、923+570+3=1496，
原12个未纳入版本的测试入口和三份文档分离保留。这不是1484全量、TLS或整库sanitizer通过声明。
R176的GROUP BY排序、更多类型/算子/参数/query owner边界仍开放；R164超时仍普通未解决，非用户暂缓。
原273仍22 complete /166 partial /70 unverified /15 deferred，总目标未完成。
R173、R156及其他用户暂缓分支不恢复；不push，Actions禁用。

## 历史记录（以下状态与数量均指记录当时）

## 当前接受状态：R170/R171/R172/R174/R175

五项有限修复已分别本地提交，版本对应见[审查索引](review-index.md)。
最终组合在工作区及accepted-only clean各完整70入口（34native、33wire、3真实Main）实际全0；
完整791/314/331/906及原956均0，已接受源2195文件与实际测试clean逐字节对应。
首次Root70实际1的清理超时仍保留、原因未确定，复测0不等于超时根因已修；
源码、58生产对象、server及每端96对象/38程序均独立核对，详见[R170最终证据](issue-review-r170-quoted-unqualified-scalar-projection.md)。
已接受596MD、916native+563已注册Python+3Main=1482；工作区599MD、922+569+3=1494，
原12个未接受入口和三份文档保持分离。这不是1482全量、TLS/整库sanitizer或各中间提交独立全矩阵。
原273仍22 complete /166 partial /70 unverified /15 deferred，总目标未完成。
R173函数签名类型依赖及R176真实聚合排序仍独立开放；R156等用户暂缓模块不恢复，不push，Actions禁用。

## 历史记录（以下状态与数量均指记录当时）

当前接受版本包含[R169组合记录](issue-review-r169-simple-query-raw-syntax.md)所列九项有限修复，已逐项本地提交。
Root和accepted-only clean各完整58入口（26native、29协议、三个真实Main）实际全0；
这是组合定向回归，不是每个中间提交独立全矩阵，也不是全部1478入口运行或TLS/整库sanitizer验收。
已接受589MD、916native+559已注册Python+三个Main=1478；工作区592MD、922+565+3=1490，
原12个未接受入口及三份文档仍分开保留。原273仍22 complete /166 partial /70 unverified /15 deferred，
总目标未完成；R156、R151、R106及其他用户暂缓模块不恢复，不push，Actions保持禁用。
用法与限制见[手册](MANUAL.md)，实际错误、修改方法及日志见各专属报告。
以下旧轮次按原输入保留，历史计数、失败和待办不被本次改写。

[R157 普通SET点号目标](issue-review-r157-dotted-set-target.md)完成独立有限修复：
完整目标先于内建分派，LOCAL/SESSION/transaction相似前缀不改变身份；
引用分量保留原拼写，ColId分类、缺失分量、分隔符与FROM CURRENT边界均验证。
PG1538全0；修复前两端各1538/226失败，native Root3075/474、clean3075/3072失败。
修复后两端3075/1538全0，Root52及accepted-only clean37完整入口、严格输入/归属复核全0。
原search_path_values_grammar夹具未改，两端完整跑到254；R152的5197/1675也重新全过，
R152历史clean30终态1及旧R155断言134仍保留，不把旧输入失败改写成通过。
仅一个Parser CPP：Root正常1O2/repeat0，clean fresh1+57已核对R152生产对象；
六Main源/全头flags/对象核对后复用R152三个真实Main对象，新链接当前57库并隔离运行，
不冒fresh TU。未实现全部通用SET值语法或自定义GUC存储，R140/R151等暂缓项不重开。
[R156 REGTYPE物理常量](issue-review-r156-regtype-physical-constants.md)与R150仍开放；
已接受577MD、909native+548Python+3Main=1460；工作区580MD、915+554+3=1472，
仍有12个未接受入口，无新1460全量/TLS/整库sanitizer。
原273仍22/166/70/15，总清单未完成，不push、Actions禁用。

[R152 REGTYPE 最小引用](issue-review-r152-regtype-identifier-output.md)完成独立显示修复：
精确查找串与显示串分离，quote_ident/format %I/路径列表共用既有 ASCII、关键字引用规则。
PG1675全0；修复前两端各1675/66失败、native5197/1718失败；修复后两端5197/1675全0。
Root45完整相邻入口全0；accepted-only clean30完成29通过、1个旧搜索路径AST断言134，
整批终态1，不称全绿。冻结R155旧版同一未改夹具也在第86行退出134，
另列[R157 普通SET目标](issue-review-r157-dotted-set-target.md)开放，原失败/严格检查器终态1保留。
[R156 REGTYPE物理常量](issue-review-r156-regtype-physical-constants.md)另列开放：
PG/旧已接受版/新clean各34条观察，后两者各14条语义差异，不是34项通过；
OID往返身份丢失、内置呈现与JSON语法身份仍需独立修复，不能用本项显示通过关闭。
共享头改变后两端各正常fresh58生产O2/repeat0、各三个真实Main TU fresh，
新链接各自57当前O2库并隔离执行；输入/提交边界审计通过不代表相邻整批通过。
只接受本项五处源/注册、两个完整夹具及文档；R151继续用户暂缓，不重开R140等专项。
已接受577MD、908native+547Python+3Main=1458；工作区580MD、914+553+3=1470，
仍有12个未接受入口。无新1458全量/TLS/整库sanitizer；原273仍22/166/70/15，
总清单未完成，不push、Actions禁用。

以下各轮摘要保留该轮输入和历史计数；后续状态以本段及各问题文档为准。

[R155 枚举辅助名称归属](issue-review-r155-enum-namespace-owner.md)完成有限修复：
DROP SCHEMA 按真实目录 OID 关联识别解码后的标量枚举名，不再重解析/折叠大小写；
public 带点名称保留实际 owner，竞争身份先报 XX001，旧 native fallback 不变。
PG87全过，旧两端各87/25失败、旧native142/42失败；最终两端142/87全0，
Root24完整入口、独立clean10及归属复核通过。仅私有DDL正常1CPP O2/repeat0；
六Main源/全头flags/对象核对后复用R148三Main对象，新链接57当前O2库并隔离执行，
不冒fresh TU。clean fresh1DDL+56已核对R148对象+当前R149 evaluator，无server stubs。
[R152 REGTYPE显示](issue-review-r152-regtype-identifier-output.md)另记开放：
PG1675全过，旧两端各69失败、native5197/1718失败，夹具/注册未接受，尚无生产修复。
R151按用户要求暂缓、不恢复；R150仍开放。已接受575MD、907+546+3=1456，
工作区578MD、914+553+3=1470仍含14未接受入口；无新1456全量/TLS/整库sanitizer。
原273仍22/166/70/15，总清单未完成，不push、Actions禁用。

[R150阈值重载](issue-review-r150-threshold-width-bucket.md)仍开放；实际PG/Root各完成61条
广泛类型观察，保留非数字类型与XML参考构建能力差异，不冒充61项通过。
[R151枚举数组目录](issue-review-r151-enum-array-catalog.md)按用户“skip it”暂缓：
PG103全过，旧Root/accepted clean各103/86失败，旧native341/280失败；
候选两端native341全0，但完整103协议各仍60失败、四入口终态1。
候选源码、两个夹具及注册原样保留，未验收、未提交；普通继续不恢复本项。
独立REGTYPE名称显示问题可另行复现、修复与提交，不以此重开枚举数组或宣称R150完成。
已接受573MD、906native+545Python+3Main=1454不变；工作区576MD、912+551+3=1466，
另含R151两个未接受入口。原273仍22/166/70/15；无新1454全量/TLS/整库sanitizer。
用户暂缓不重开、不push、Actions禁用。

[R149 WIDTH_BUCKET边界与精度](issue-review-r149-width-bucket-boundaries.md)完成四参数路径修复：
按方向处理包含端点，NUMERIC保持十进制精确商，float8保留自身舍入，
count+1超过int4报22003；已声明重载只归实际builtin，原生同名替换不受影响。
PG804+5全过，冻结旧Root/accepted各804/200失败、旧native515/78失败保留；
最终515/804、Root36、accepted-only clean11及定向执行器UBSan515全0。
首轮Root36两处、clean10一处旧SQLSTATE预期错误均保留终态1；按PG核验
校正预期并补quoted超范围22003断言，没有删断言。生产仅1Evaluator O2/repeat0，
fixture修正后正常0/repeat0；核对六Main源输入、全部头/flags及对象字节后
复用R148真实Main对象，新链接当前57 O2库并隔离执行，不冒本轮fresh TU。
已接受571MD、906native+545Python+3Main=1454；工作区574MD、911+550+3=1464。
原273仍22/166/70/15；二参数阈值重载、完整numeric域与其余缺口仍开放。
无新1454全注册/TLS/整库sanitizer证明；用户暂缓不重开、不push、Actions禁用。

[R147日历间隔顺序](issue-review-r147-interval-calendar-order.md)完成有限修复：
日期先按月份调整并截断到月底，再加天，最后处理微秒与跨日；修正月底、闰年、
混合正负间隔及DML中的错值。PG943全过，旧各507/原生890失败与首版11失败保留。
类型依赖先独立提交f59a1098；当前同一Source625帧的Root48完整入口全部通过，
本项核对后复用该证据，不冒再次运行或重编Main。新accepted-base clean4native+
6wire=10全过，原生2043/协议943及类型552全0。clean为fresh1Evaluator O2+
57个核对全头/flags/CPP/原58receipt及前后字节的R148生产donor，server无stubs。
已接受570MD、905native+544Python+3Main=1452；工作区573MD、910+549+3=1462。
原十个未接受入口及R146等用户暂缓不混入；无新1452全注册/TLS/整库sanitizer证明。
完整civil/DST/其它时间算术仍开放，原273的22/166/70/15不变，不push、Actions禁用。

[R148日期算术结果类型](issue-review-r148-temporal-arithmetic-result-types.md)完成有限修复：
共享的已声明运算签名统一DATE/时间戳与INTERVAL、差值及int4天数的结果类型，
不再继承操作数OID或在NULL/零行时猜值。PG552全过，两旧版各259断言失败、
旧147原生70失败均保留；最终147/552、Root48完整入口与独立clean14通过。
共享头改变后双方均58 fresh生产O2/repeat0，三真实Main本轮fresh O0/O2/O0，
新链接57当前O2库、不用stubs并隔离实际执行。相同对象SHA不改写fresh编译事实。
仅本项类型修复独立提交；R147日历字段顺序候选和两夹具/注册不混入本项。
已接受569MD、904native+543Python+3Main=1450；工作区572MD、910+549+3=1462，
仍含原十个及R147两个未接受入口。无新1450全注册/TLS/整库sanitizer证明。
R146/R137/R140及其它用户暂缓保持；原273的22/166/70/15不变，不push、Actions禁用。

[R145搜索路径参数语义](issue-review-r145-search-path-value-identity.md)完成有限修复：
SQL SET按raw AST的独立参数逐项list-quote，不再把Sconst当已格式化列表；
保留逗号、大小写、单双引号、空名字与关键字语义。FROM CURRENT走真实
persistent/LOCAL赋值栈，避免把LOCAL可见值错误当无操作。PG3573全过，
原版各1098断言失败；初稿各4个事务断言失败，均保留原日志。最终Root/clean3573、
Root18完整入口/clean10及独立复核通过，native254和真实session320全过。
共享头改动后首轮Root/clean均fresh58 O2；最后Main修正再正常1Main O2/repeat0，
核对57库未变，fresh三Main TU O0/O2/O0后新链接当前57 O2库、隔离实际运行。
新clean为fresh Main O2+57逐一核对头/flags/CPP/原receipt/字节的生产donor，无stubs。
已接受567MD、903native+542Python+3Main=1448；工作区570MD、908+547+3=1458。
R144/R140/R137与其它用户暂缓保持未修复，原273的22/166/70/15不变；
无新1448全注册/TLS/整库sanitizer证明，不push，Actions禁用。

[R142 quoted SET参数名](issue-review-r142-quoted-set-parameter.md)完成有限修复：
完整单token双引号名称按GUC大小写无关规则解码，LOCAL搜索路径按规范名判断，
原始@变量分支仍用原语法，quoted @目标不改已有变量。PG530全过，原旧版各544/322
失败，初稿136项SHOW metadata失败/14与clean5终态1保留；SHOW先由R143独立提交，
仅含该修复的干净版本仍544/216失败。最终Root/clean544均0，15完整入口/clean6/
独立核对全0。最新Main/头未变，核对后复用R143两fresh前端对象、新编session298
O0，再链接当前57匹配O2库并隔离运行；不冒全3本轮fresh或生产重编。
R140/R137及其它用户暂缓项保留；R144/R145普通开放不关闭，原273的22/166/70/15
不变，无新1446全量/TLS/整库sanitizer证明。不push，Actions禁用。

[R143 普通SHOW协议结果](issue-review-r143-show-guc-protocol-results.md)完成有限修复：
application_name/client_encoding/search_path/lc_monetary固定text描述不再误报NoData；
结构化单行与显式非NULL位保留空串、字面量NULL及路径中的换行/UTF8，不从stdout猜行。
PG150全过，冻结Root/已接受干净旧版各150/111失败；最终Root14完整入口、clean5
与独立核对均0。正常2CPP O2/repeat0，三fresh真实Main TU/当前57库新链接/隔离运行，
session原290控制；未运行R142待定8或R140待定21扩展。检查器跨行标签/转义错误的
首次1保留，独立v2按完整150控制核对0，未改产品/夹具。R142仍为独立待定候选，
R144应用名规范化、R145路径Sconst列表语义另记普通开放及方法，不冒已修复。
原273的22/166/70/15不变，无新1445全量/TLS/整库sanitizer证明；不push，Actions禁用。

[R141 SET参数身份与分隔符](issue-review-r141-set-parameter-identity.md)完成有限修复：
普通值不再误入compatibility_mode分支，相似/带点名称不改模式，TO值内等号不作分隔符；
独立Extended模式设置不再把未执行的规划事务误当BEGIN，真实事务限制保留。
PG普通参数160全过；冻结旧版各389/235失败。初稿81失败、第二稿21失败及各自
Root13/clean4/独立终态1保留，未删断言；最终389、13完整入口、clean4与独立核对均0。
最终仅Network重编O2/repeat0；三个v2fresh真实Main TU经源/头/依赖核对后新链接当前
57库并隔离执行，session为已接受夹具290，不冒最终fresh或重跑R140待定311。
R140/R137继续用户暂缓、候选不混入；原273的22/166/70/15不变，无新1444全量/
TLS/整库sanitizer证明。不push，Actions禁用。

[R140 TimeZone设置语法](issue-review-r140-timezone-set-grammar.md)按用户“skip it”暂缓。
候选实现、4090原生/6403协议夹具及注册保留，但未提交、未验收，不计已修复。
跳过前专项、Root43和clean7完整入口实际全0；独立终态验收未运行，不补作通过。
本次只提交暂缓记录，已接受902native+538Python+3Main=1443不变；工作区另有
未接受候选。R137及其它暂缓项不重开，原273的22/166/70/15不变，不push、Actions禁用。

[R139 TimeZone默认恢复](issue-review-r139-timezone-default.md)完成有限修复：
DEFAULT和专用TIME ZONE LOCAL复用默认值解析，RESET恢复名称及真实offset，
通用TO LOCAL与带引号关键字仍22023。PG280全过，旧Root/干净旧版各280/48失败；
旧Main五观察确认非UTC默认被清成0，原生扩大到290次命令且原17控制保留。
正常1Main/repeat0、三fresh真实Main TU/当前57库新链接/隔离执行、最终12native+
16wire+3Main=31完整入口与clean5均0，独立核对0，原224协议全过。
R140另有22条实际语法观察：合法紧贴等号仍被拒，缺分隔符/专用等号误接受；
新增DEFAULT还放行两条非法语法，明确保留未修复，不冒完整语法/GUC完成。
R137仍用户暂缓；无新1443全量/TLS/整库sanitizer证明，原273的22/166/70/15不变。
不push，Actions禁用。

[R138 SESSION TimeZone](issue-review-r138-session-timezone.md)已有限修复：
显式SESSION仅在时区路由复用既有值解析，其余SET分派不改。PG224全过，
冻结旧Root/干净旧版各224完整/56失败；原112断言保留并增加112个SESSION控制。
正常1Main/repeat0、三个fresh真实Main TU及当前57库新链接/隔离执行通过；
最终12native+15wire+3Main=30完整入口全0、clean4全0，独立核对0。
首次三Main因wrapper日志路径错误未运行、整批1的记录保留，不冒产品失败或通过。
R137仍用户暂缓/未接受；DEFAULT另有13条观察与方法记录、仍普通未修复。
无新1442全量/TLS/整库sanitizer证明，原273的22/166/70/15不变，不push，Actions禁用。

[R137 外键完整父值核对](issue-review-r137-foreign-key-full-value.md)按用户“skip it”暂缓：
候选实现、测试及原始失败保留，未提交、未验收，不计已修复。初稿57/208及clean7
通过不足以验收；扩展后PG364全过，旧版364/96失败，初稿364/48失败、native89/4失败，
暴露合法网络类型被误拒绝。修订版仅正常1TM/repeat0构建通过，未运行其最终门禁。
旧Root45保留44通过/1末尾DROP断言134、终态1；不改R51断言、不重试覆盖。
候选代码/两测试/注册不进入接受版本；只记录暂缓。通用长文本/复合PK写入及
其它普通问题仍未完成，原273的22/166/70/15不变，不push，Actions禁用。

后续[R136 标量微秒持久化](issue-review-r136-temporal-microsecond-storage.md)已有限修复：
新SQL标量TIME/TIMESTAMP/TIMESTAMPTZ采用显式schema-D微秒codec，旧9/A/B/C与native
工厂保持秒；同类型ALTER重写，索引/排序/NULL/epoch0/时区与实际冷重启纳入验证。
PG412全过、冻结旧408/281失败；新916 codec、92布局（同夹具补齐前四处截断失败）、
408协议与4真实CLI全过。两份fresh58 O2后各补两次私有TM/repeat0，干净6入口0；
最终28native+28Python+3本轮新ABI后fresh、核对未变TU再链接当前57库的Main=59
完整入口全0、独立核对0。未跑新1442全量，旧1436的两失败/1TLSskip保留；
原273仍22/166/70/15，不扩大为TIMETZ/数组precision/全部civil范围或安全专项完成。
不push，Actions禁用。

后续[R135 RETURNING时区呈现](issue-review-r135-timestamptz-returning-timezone.md)已有限修复：
PG最终134全过，冻结旧Root/干净旧版各134中73失败，当前134及原微秒266全过。
只在每条语句的协议结果中按OID1184/日期/会话时区呈现，不改DmlResult或heap，
同一Simple Query批次后续SET不能重画先前结果。正常1/repeat0，干净两O2 CPP+
56生产donor含Main的真实server两入口0；最终18native+24Python（23协议/1CLI）+
3核对R132未变TU后新链接当前库并执行的Main=45完整入口全0，独立0，不冒fresh TU。
新1438未全量，旧1436两失败/1TLSskip保留。新表三标量微秒INSERT/UPDATE22023
已另记为普通未修复，不由呈现修复关闭；原273仍22/166/70/15，不push、Actions禁用。

后续[R134 原生回调签名归属](issue-review-r134-core-native-callback-ownership.md)已有限修复：
干净旧实现1320控制/922失败，同一夹具修正后1320全过；只给实际ABS/LENGTH/UPPER/
LOWER builtin callback声明所有权，opaque替换保留原始参数和caller结果提示。
实际PG原132协议全过，干净一CPP+56匹配库的4完整入口0；Root正常1/repeat0，
22native+12wire+3核对R132未变测试TU后新链接当前库并执行的Main=37完整入口全0，
独立核对0。不是fresh Main TU或新1437全量；旧1436的两真实失败/1TLSskip保留。
原273仍22/166/70/15；通用其他callback和微秒heap仍普通开放，不push、Actions禁用。

2026-10-17[干净ecf632e9完整注册回归](issue-full-registered-ecf632e9.md)已结束：
1436个入口各一次、有序唯一、无漏跑/重复；1433实际通过、2失败、1 TLS环境skip。
标准runner/summary/driver及独立终态检查器均实际1；输入与产物独立核对0，不冒全绿。
全部58生产TU fresh O2/repeat0、3真实Main fresh测试TU/新链接57匹配库/无stubs并实际
隔离执行通过。两失败为background_worker的55P03异常和stored_function_engine_owner
末尾DROP断言，分别按原后台专项/R51范围只登记，不删除断言或猜同根因。
R129/R130原完整失败入口本轮通过，R129/R131/R132/R133新增协议入口也全过；
不由此关闭旧R51、普通其余缺口或原273。原状态22/166/70/15保持；下方各轮
“未全量”等保留当时历史，以本节新终态为准。不push，Actions仍禁用。

后续[R133 timestamp binary微秒](issue-review-r133-timestamp-binary-microseconds.md)修复合法
1114/1184非整秒被22P03拒绝：PG266全过、冻结旧版266/204失败，整数解码及负epoch
向下拆分保留精确微秒与R131 UTC标记。正常1/repeat0、核心266和12native+16wire+
3核对R132未变TU后新链接当前库并执行的真实Main=31完整入口全0，独立核对0。
不冒fresh Main、整秒heap升级或完整时间输入域/错误阶段完成；新1436尚未全量。

后续[R132 SET TimeZone TO](issue-review-r132-timezone-set-to.md)已修复旧Main把TO当值：
PG112全过、冻结旧版112/44失败。只消费通用SET的独立TO，不改引号内数据或专用
TIME ZONE值。正常1/repeat0、三个真实Main fresh TU编译/新链接/隔离运行，以及
12native+15wire+3Main=30完整入口均0，独立核对0；旧R124对象此次未复用。
新1435未全量；LOCAL/SESSION/DEFAULT及完整GUC事务/严格语法仍普通开放。

后续[R131 TIMESTAMPTZ binary时区](issue-review-r131-timestamptz-binary-timezone.md)已修复UTC
时刻被再次按会话本地解释：实际PG158全过、干净旧版和冻结Root各158/45失败。
仅在有限1184中间文本明确+00，1114与infinity/NULL不变；正常1/repeat0及12native+
14wire+3核对后新链接当前库并执行的真实Main=29完整入口全0，独立核对0。
新1434未全量；合法SET TimeZone TO拒绝另列普通R132继续，不冒本项已修。

后续[R130 原生函数结果声明](issue-review-r130-native-result-hint-precedence.md)已修复：干净旧库
实际705/1/smallint、168矩阵53失败，当前168全过；PG56参考全过。显式声明不被
UNKNOWN覆盖，真实callee优先，同名原生替换保留自身所有权。正常2/repeat0及
20native+12wire+3核对后新链接当前库并执行的真实Main=35完整入口全0，独立复核0。
F8F-03本项有限修复，旧完整三失败不改写；新1433未全量，R51仍暂缓。

后续[R129 原生数组投影声明](issue-review-r129-native-array-projection-types.md)修复四处类型提示
丢失isArray，并校正旧TEXT夹具；最终typed夹具在干净旧库实际134，PG/干净旧程序
51协议均全过，证明SQL契约与原生API缺陷须分开。正常1/repeat0及14native+
9wire+3核对后新链接当前库并执行的真实Main=26完整入口全0，独立复核0，不冒Main
TU重编或新1432全量。原8f完整三失败保留，F8F-03继续处理，R51不重开。

2026-10-17[干净8f0465fc完整注册回归](issue-full-registered-8f0465fc.md)已结束，实际退出1：
1431入口各一次、按预期顺序无漏跑/重复，1427实际通过、3失败、1 TLS环境skip。
全58 fresh O2/重复0、三真实Main fresh编译执行及输入/产物终态核对完成；
不把环境skip或运行完整当作通过。三项失败及修改方法已登记，普通数组投影
夹具与pg_typeof声明问题分别处理/提交，DROP DATABASE路径按原R51暂缓。
原273状态/勾选不提升，不push，Actions仍禁用；下方各轮保留其历史范围。

新增[R128 TIME二进制参数](issue-review-r128-time-binary-parameter.md)158协议控制全过，实际PG158
全过、旧完整132失败；初版旧fixture112项后缺RowDescription中断保留、强化失败
收集后按同一158期望重跑。NetworkServer实际normal1/repeat0均0，最终24native+
28协议+3核对后新链接当前57库并实际执行的真实Main=55不同完整入口全0。
原122核心匹配（原始2条PG内部来源字段不同保留）、原97精确匹配；本项接受
898native+530Python+3Main=1431，工作区901+533+3=1437含原六候选，554AST/13Bash
另检。无新完整注册/TLS/整库sanitizer证明，不冒重编Main或旧heap升级。

新增[R127 直接TIME过高精度](issue-review-r127-time-excess-precision.md)252原生/276协议全过，
PG276全过、固定旧原生225/协议246失败；2/0及复查1/0增量normal/repeat均0。
最终24native+27协议+3核对后重新链接当前57库并执行的真实Main=54不同完整入口
全0，不冒重编Main。原122核心行为全匹配，原始两条PG内部诊断来源不同不伪造；
原97仍精确匹配。本项接受898native+529Python+3Main=1430，工作区901+532+3=1436
含原六候选；553AST/13Bash另检。以下轮次保留各自历史输入，无新完整注册/TLS/
整库sanitizer证明。

新增[R126 TIME关键字精度语法](issue-review-r126-time-precision-grammar.md)严格549原生/326协议，
实际PG326全过，固定旧原生217/协议296失败。首版协议只完成19项后重置的实际1
保留并修正；末版23native+26协议+3核对后重连的真实Main=52不同完整入口全0。
原122现120匹配/2条TIME(7)通知及typmod差异，原97全匹配。本项接受897native+
528Python+3Main=1428，工作区900+531+3=1434含原六候选；552AST/13Bash另检，
无新完整注册/TLS/整库sanitizer证明，Main对象复用不冒称新TU编译。

新增[R125 合法TIME显式精度](issue-review-r125-time-precision-value.md)339原生/830协议，
PG830全过、旧830协议/317原生失败；最终22native+25协议+3真实Main=50完整入口
均0。未改Main TU核对后重连当前57库并执行，不冒重新编译。原97全匹配、122
仍12边界差异；本项接受896native+527Python+3Main=1426，工作区899+530+3=1432
含原候选，无新完整注册/TLS/整库sanitizer证明。

新增[R123 时间列precision](issue-review-r123-temporal-column-precision.md)782项原生/104项协议，
实际PG104全过、旧218原生/94协议失败；首版原生全过、协议六个R124路由失败保留。
最终匹配产物的有限回归见记录；不把metadata检查当微秒heap、CAST值舍入或新全量证明。

新增[R124 TIMETZ后缀表投影](issue-review-r124-timetz-postfix-projection.md)96项协议控制，
实际PG96全过、旧24失败，原schema回归暴露的六个42703断言保留。
本项重编与匹配产物的有限终态见记录，不冒新完整注册、真实TLS或整库sanitizer证明。

新增[R121 默认TIME文本输入](issue-review-r121-time-input-normalization.md)90native/177协议，
实际PG177全过、旧130协议/65native失败。最终18native+22协议+3真实Main=43入口
均0，Main是核对未改单元后重连当前57库并实际执行，未重编TU。原32对照全匹配，
97仍21显式精度差异。本项接受894native+3Main+524Python=1421，工作区897+3+527
=1427含原候选，无新完整注册回归、真实TLS或整库sanitizer证明。

新增[R119 时间戳binary](issue-review-r119-timestamp-binary-result.md)235低层/232协议，
实际PG232全过、旧144协议/192低层失败；保留首版完整36终态1及8个上游输入失败，
R120独立修复后共享41完整入口全0，原64条观察当前全匹配。本项接受组合
893native+3Main+523Python=1419，工作区896+3+526=1425含保留候选；无新完整注册
回归、真实TLS或整库sanitizer证明，不捏造R120之后又一轮编译/41重跑。

新增[R120 日期逆换算](issue-review-r120-date-cycle-inverse.md)独立枚举3652059天
及152协议控制，实际PG152全过、旧48失败；匹配58单元/三真实Main及有限终态见记录。
本项独立提交后892native+3Main+522Python=1417，工作区896+3+526=1425含尚未提交
R119及原候选；无新完整注册、真实TLS或整库sanitizer证明，组件sanitizer不冒充整库。

新增[R117 TIME binary](issue-review-r117-time-binary-result.md)121低层/144协议
控制，实际PG144全过、旧114协议/58低层失败。最终有限匹配终态见记录；本项
提交后891native+3Main+521Python=1415，工作区894+3+524=1421含保留候选，无新
完整注册、真实TLS或整库sanitizer证明，R118真实Main结果不冒充本项重跑。

新增[R118 时态物化布局](issue-review-r118-temporal-view-materialization.md)186条
协议控制，实际PG全过、固定旧60失败、首版仍36失败均保留。最终匹配回归/真实
Main终态见记录。本项提交后的接受组合为890native+3Main+520Python=1413，
工作区893+3+523=1419含保留候选；未获新完整注册回归、真实TLS或整库sanitizer证明。

新增[R116 视图完成tag](issue-review-r116-view-command-tags.md)54条完整协议
控制，实际180006全过、旧14tag失败。有限匹配回归与真实终态见记录；接受
890native+3Main+519Python=1412，工作区893+3+522=1418含保留候选，无新完整注册、
真实TLS或整库sanitizer证明。原273统计不提升。

新增[R113 INTERVAL binary结果](issue-review-r113-interval-binary-result.md)117低层
及171协议控制，实际PG171全过、依赖修复后旧149失败/原生78失败。最终有限回归
与失败原文见记录；接受890native+3Main+518Python=1411，工作区893+3+521=1417
含未接受R98/R109候选，无新完整注册运行，不证明真实TLS或整库sanitizer。

新增[R114 逻辑长度](issue-review-r114-physical-attribute-length.md)102原生及28协议
控制，PG28全过、旧22失败；候选曾剩5个既有CHAR失败，R115另项修复。最终有限
匹配回归见记录。本项接受889native+3Main+517Python=1409，工作区892+3+521=1416，
含保留候选和未接受R113；尚无新完整注册回归，原273统计不提升。

新增[R115 标量别名投影](issue-review-r115-scalar-alias-projection-metadata.md)228条
完整协议控制：实际180006全过、旧13失败。有限匹配产物回归及逐版失败见记录；
本项接受组合888native+3Main+516Python=1407，R114另项。工作区892+3+521=1416
含未接受候选及R113，未跑新完整注册集合，不证明真实TLS或整库sanitizer。

新增[R110 数组二进制结果](issue-review-r110-array-binary-result.md)110条
协议和182条低层控制，实际180006参考110零失败、旧75失败。有限回归和逐版
失败见记录；本项提交后接受组合888native+3Main+515Python=1406，含保留候选
的工作区891+3+518=1412，均无新完整注册回归。未证明真实TLS或整库sanitizer。

新增[R112 具名数组输入](issue-review-r112-unconstrained-named-array-input.md)
57条协议控制，实际参考180006零失败、固定旧程序44失败；逐版失败、正常/repeat
与有限门禁见记录。只新增一个协议注册入口，本项提交后的注册组合为887native+3Main+
514Python=1404，无新完整注册回归；R109/R110 候选另计，不复用旧全量证明。

当前运行结果、失败明细和复现方法见[代码审查索引](review-index.md)。验证入口为 `bash scripts/build_tests.sh`，只运行其已注册集合；未注册测试需单独运行或补入入口。

后续[R109](issue-review-r109-array-positions.md)已按用户要求跳过，候选源码与
测试保留未提交。其388/248和66有限完整入口全0是候选历史证据，不计已修复
或接受manifest；旧248/160、388/290、242/154与228参考日志均保留。

后续[R108数组元素相等](issue-review-r108-array-position-typed-equality.md)新增
354原生与258协议控制，最终参考258零失败、固定旧版本158失败；旧原生320/183
和早期239/153保留，逐版失败与原生夹具校正细节见记录。第五版
32native/29协议/3真实Main共64完整入口及28补充JSONB均0，核心/最终
fence0。两个新增注册入口对应接受manifest887native+3Main+513Python=1403，
含未接受R98工作区889+3+515=1407；本项有限验收不是新完整注册回归。

后续[R107长度函数签名](issue-review-r107-string-length-signatures.md)增加607
原生及654协议控制；最终参考654零失败、旧程序392失败，旧原生607/440失败。
首两版实际失败和逐版artifact核对分别保留；实际候选与邻接验收以本项记录
为准。新增两个注册入口，本项提交后的组合886native+3真实Main+512Python=1401；
工作区含R98时为888+3+514=1405。两套新组合均无全量终态，R106草稿未注册。

后续[R104 网络值转换](issue-review-r104-network-value-conversions.md)实际PG/
Root649、原738及完整SDK、21native/17协议/3真实Main通过；五CPP实际4/3/2
增量normal/repeat及核心/最终独立核对均0，按单项本地提交。旧649/419、SDK134、
首版582/3与649/58、第二版649/1保留；无新1399/1403全量，原273不变。

2026-10-16后续[R105 限定NAME→INET/CIDR](issue-review-r105-network-name-input.md)
PG/Root738、完整SDK及21native/16协议/3真实Main全过，自身真实全58/
normal/repeat、核心与最终独立核对均0，按单项本地提交。旧738/34、SDK134
保留；无新1398/1402全量；R104后续独立修复，原273未关闭。

2026-10-16后续[R103 NAME→MAC](issue-review-r103-macaddr-name-input.md)实际参考
最终PG/Root366、完整SDK及21native/16协议/3真实Main通过，真实全58/normal/
repeat和独立终态fence全0，单项本地提交。旧366/30、SDK134及首版358/6与
366/12失败保留；75纯组件sanitizer不冒整库证明，无新1398/1402全量。

2026-10-16后续[R102 INET/CIDR输入](issue-review-r102-network-input-notation.md)
最终旧188组件72失败、672协议389失败；当前188/纯组件ASan/UBSan、PG/Root672、
2558对照及21native/16协议/3真实Main通过；最终真实全58/normal/repeat、匹配
核心及最终fence全0，单项本地提交。首版672/23保留；无新1398/1402全量，
R103/R104/R105后续各独立修复，不把本项写成所有网络类型问题均已完成。

2026-10-16后续[R101 MAC输入](issue-review-r101-macaddr-input-and-widths.md)核心75、
PG/Root328及236额外codec差分通过，纯头ASan/UBSan75通过；二十完整native和
十五协议及三个真实Main全0。头依赖修正后全58真实重编0，所有对象/程序字节
相同，新匹配核心2/328及最终fence全0；单项本地提交，不冒新1396或工作区1400
全量。旧75/38、328/186及首版314/5失败保留，不挪用旧1391全量结果。

2026-10-16后续[R100几何输入](issue-review-r100-geometric-coordinate-delimiters.md)
最终232组件、PG/Root230、十个完整native及七个完整协议通过，纯组件ASan/UBSan
通过；旧232/104、230/135、首轮准备超时与旧夹具134均保留。只证明本项范围，
不把下列1391历史全量用于本项后的1394或含未提交R98的1398组合。

2026-10-15最新[冻结5091b39c完整回归](issue-full-registered-5091b39c.md)实际退出0：
881 native、3真实Main及507 Python共1391入口各一次，1390实际通过、1 TLS环境
skip、0失败。源码/生产产物及全部58 receipt、57 test库字节独立终态核对0。
不证明真实TLS、原273全部完成或旧间歇性失败根因已修复；下方保留旧输入结果。

2026-10-13 审查输入为 `a502ffa3`。本轮完整注册回归已终态：普通native 783通过/2失败，真实Main入口3通过，Python驱动436返回成功/8失败，共1232项、10项失败；Python成功数包含一个无OpenSSL的TLS显式跳过。驱动实际exit1，源码及冻结生产二进制终态校验通过，注册集合无遗漏/重复。完整失败清单、实际SQL差分、正常API错值和修复建议见[审查报告](code-review-2026-10-13.md)。前次同源码专项60/60 native、45/46 wire中的ALTER ARRAY超时仍保留，不能用本次单次通过消除；下方历史全绿记录不代表当前HEAD。

## 历史记录：2026-08-14

以下仅保存当时 137 个 C++ 测试和 2 个 E2E 的 PASS=139、FAIL=0 记录，不代表当前 HEAD、当前测试总数或所有功能已验证。
当前功能状态见[原总账](postgresql-18-gap-audit.md)，原始旧依据为[命令手册](commandsList.md)和[历史 TODO](all-gaps-todo.md)。

本轮完成性能与并发硬化轮次的全面复验（13 个提交后）：

- **全量回归**：`./scripts/build_tests.sh` 完整重跑，137 个 C++ 测试 + 协议 E2E + 窗口函数 E2E（13/13）全部通过，0 失败。
- **并发与事务专项独立复跑**：`concurrency_test`（含 INSERT/UPDATE/DELETE 回滚恢复二级/复合/Hash/TOAST、checkpoint 持久化、MVCC 快照隔离、性能子项）、`wal_truncate_test`、`redo_crash_recovery_test`、`prepared_transaction_test` 在独立临时目录中单独复跑，全部通过。
- **线程安全压测（新增，本轮引入）**：针对 `BufferPool` 新的两阶段加载/孤儿帧失效语义，构造多线程压力（8 读者 + 改写者 + 失效器 + 4 帧小池强制驱逐/重载），分别在 TSAN 与 ASAN+UBSan 下运行：**0 数据竞争报告、0 内存错误、0 内容损坏**。修复前同一压测报告约 1 万次内容损坏（`invalidatePage` 在并发读者下重置被 pin 帧导致帧复用污染）。
- **确定性失效语义回归（新增）**：pin → invalidate → unpin → 重取必须返回新鲜正确数据；invalidateAll 后重取同样正确；同线程持 pin 期间重取同页返回不可用而非死锁。
- **性能基准复测**（与优化前同机对比）：事务内带 PK 插入 200 行 86–114ms（1760–2370 行/秒，优化前 11.7 行/秒），commit 12–15ms（优化前 267ms）；并发套件 500 行插入 + COUNT/SUM/MAX/GROUP BY 聚合 1.4ms、插入 265–305ms（优化前约 106s）；索引等值查找 14 次查找 1–2ms。
- **回归发现的缺陷均在当步修复**：removeMulti 二分改造后等值键 RID 扫描、schema 缓存引入期捕获的 RLS/fillfactor/catalog 快照隔离、hashidx 失效误指 secidx 等，均由现有测试套件（gin_brin_index_test、policy_test、fillfactor_test、catalog_snapshot_test 等）拦截后修复，最终保持全绿。

本轮新增 Volcano 执行失败契约回归：合成 `open()` 失败必须由
`executePlanChecked()` 返回 `ok=false` 和错误信息，不能与合法空结果混淆；所有测试调用
方均使用 checked contract，旧空结果兼容入口已删除。

本轮新增运行时统计持久化回归：数据库/表统计可从当前格式快照重载，损坏 magic/版本或
尾随数据会 fail-closed；关系删除标记不会在下一次持久化时恢复旧表统计。

本轮新增协议配置边界回归：不同 backend 的 `statement_timeout` 会话值互不污染，非管理员
不能执行 `SET GLOBAL`，进程级参数不能通过普通 `SET` 修改；planner 参数变化后旧 `EXPLAIN`
缓存不会被复用。

本轮新增配置文件回归：非法键和值、非有限浮点、越界整数和损坏配置加载均拒绝；候选配置
失败不会污染当前对象，成功保存使用临时文件、`fsync` 和原子替换。

本轮新增 typed DDL 类型边界回归：未知列类型和非法类型修饰符在物理变更前拒绝，不再
静默降级为 `varchar`；合法 `SERIAL`、`NCHAR`、`BINARY` 映射及自动序列仍保持可用。

本轮新增 DDL 路由收敛回归：`CREATE/DROP DOMAIN`、`CREATE/DROP SEQUENCE`、
`CREATE/DROP SCHEMA`、角色/用户和数据库均通过 typed bridge 执行，确认标准入口不再依赖
`main.cpp` 旧字符串分支。
同时验证 `ALTER SEQUENCE ... RESTART ... INCREMENT BY ...` 和 `RENAME TO` 由 typed bridge
执行；重命名保持 catalog OID、更新 `nextval` 默认表达式，重启后新名称可用且冲突不会破坏原对象。
存储完整性回归还验证了损坏 heap page、损坏/截断边界被拒绝，以及 page compaction 不覆盖 special space。

本轮新增序列持久化回归：`sequence_full_test` 验证失败的 `ALTER SEQUENCE` 不会遗留启动恢复快照，
重启后 `nextval` 保持已提交状态；序列文件拒绝尾随字段、非法 cycle/范围/cache，写入使用原子发布，
`INT64` 正负边界、`currval`、`setval` 和非循环耗尽行为均通过。

本轮新增 DDL 会话生命周期回归：typed `DdlExecutor` 执行结束后恢复原线程局部会话指针，避免局部
`Session` 销毁后后续嵌入式存储调用解引用悬空指针；完整序列专项测试通过。

本轮新增数据库生命周期持久化回归：新建数据库的 `tlist.lst`、字符集和 public schema 标记必须完整，
checkpoint 文件必须是精确的当前三字段格式且拒绝尾随数据；完整回归继续验证物理备份标记和恢复路径。

本轮新增数据库 DDL 错误传播回归：构造数据库目录创建失败时，`CREATE DATABASE` 返回错误并输出
SQLSTATE，不会伪报成功；`DROP DATABASE` 也只接受 `StorageEngine::OK` 为成功结果。

本轮新增 DDL 路径与重复对象回归：重复 `CREATE SCHEMA` 必须失败，`IF NOT EXISTS` 才跳过；损坏
domain sidecar、非法数据库路径、序列/视图/关系名称路径组件均 fail-closed，schema marker 和
domain 创建使用原子发布。

本轮新增辅助对象 sidecar 回归：view、function、TVF、procedure 的元数据父路径被普通文件占用时
返回 `IO_ERROR`，正常定义使用原子发布，重复定义返回 already-exists 且不会覆盖旧内容。

本轮补强 `DROP TABLE ... CASCADE` 回归：构造 catalog 依赖表及其索引，验证 CASCADE 同时清理
依赖表的物理关系和索引 sidecar，再删除依赖 catalog 行；RESTRICT 预检仍不产生任何修改。

本轮新增索引 sidecar 故障回归：`.secidx` 或 `.idxnames` 被目录占用时，`CREATE INDEX` 返回错误，
不会留下物理索引或名称映射；索引元数据改写采用原子发布，复合索引删除保留剩余元数据选项。

本轮修复 `planner_runtime_stats_test` 的后台 writer 清理竞态：测试 teardown 通过 `dropDatabase()` 释放
数据库缓存与 WAL 所有权后再清理目录；专项测试和完整回归均通过，最终基线保持 `PASS=139 FAIL=0`。

---

## 测试环境

- OS: Linux 6.8.0-117-generic
- Compiler: g++ -std=c++17 -O2 -pthread
- 标准编译命令：`./scripts/build.sh`；规范测试入口：`./scripts/build_tests.sh`；`./scripts/run_all_tests_fast.sh` 是只改变输出形式的安静外壳
- `build_tests.sh` 会在测试前检查 `dbms_main` 的源码、头文件、manifest 和构建配置指纹；二进制缺失或过期时自动原子重建，因此完整回归不依赖调用者预先执行 `build.sh`。
- 生产二进制构建失败时，`build_tests.sh` 会立即 fail-closed，拒绝运行任何可能过期的 E2E 二进制。
- 每个 C++ 测试在独立临时工作目录中运行，回收目录后才进入下一项；顺序回归不再共享 `.txnid`、WAL、catalog 或后台 worker 的相对路径状态。
- 本轮构建质量检查：主程序在 `-Wall -Wextra` 下无编译警告；修复 join cost 参数错误及 parser/测试中的未使用代码。
- schema 格式回归：当前格式 `0x44420009`，长表名、列名和约束名可完整写入/读取；旧格式仍按 fail-closed 策略拒绝。
- 窗口函数端到端测试：由统一回归入口执行 `tests/window_e2e_test.py`（13 用例，包含 Volcano `WindowAgg` 排名/偏移、窗口聚合、`ROWS/RANGE/GROUPS` frame/exclusion、OFFSET 和命名窗口路径，使用隔离临时目录和临时管理员账号）
- Volcano 窗口单元测试：`tests/volcano_select_phase51_test.cpp` 覆盖多窗口独立排序、排名并列、分区边界、`lag`、默认 frame、`EXCLUDE CURRENT ROW`、count/first/last/ntile/percent_rank/cume_dist 及文本/JSON EXPLAIN。
- Volcano 分组单元测试：同一测试覆盖 `GroupAggregateOp` 的常见聚合、`HAVING`、`ROLLUP`/多个 grouping set、省略分组列的 `NULL` 输出及文本/JSON EXPLAIN；主 SQL 手工回归同时验证普通 GROUP BY 与 ROLLUP。
- Semi/Anti/Existence/Quantified/Scalar 回归：`tests/volcano_select_phase51_test.cpp` 验证未关联 `IN`/`NOT IN`、inner 过滤、重复键、NULL 语义、`QuantifiedSubqueryFilterOp` 的 `ANY`/`ALL` 空集与 NULL 语义、`ExistenceFilterOp` 的 `EXISTS`/`NOT EXISTS` 及 `ScalarSubqueryProjectOp` 的 0/1 行与 cardinality error；协议 E2E 验证真实 PostgreSQL 查询路径及 NULL 结果。
- 普通聚合结构化回归：`tests/volcano_select_phase51_test.cpp` 验证带过滤条件的隐式空 grouping set；协议 E2E 验证主 SQL `COUNT(*)`/`SUM()` 已走统一聚合计划路径。
- TOAST 回归：`tests/toast_test.cpp` 验证大值插入/更新/删除、zlib 压缩后的物理体积和解压读取。
- 事务回滚回归：`tests/concurrency_test.cpp` 验证 INSERT、UPDATE、DELETE 的普通 `ROLLBACK` 与 `ROLLBACK TO SAVEPOINT` 一致恢复主键、单列二级、复合、Hash 索引和 TOAST；DELETE savepoint 回滚后在同一事务提交仍可读，UPDATE/DELETE 场景在新 `StorageEngine` 重启后再次校验堆、Hash 与大字段内容。
- 锁管理器并发回归：`tests/lock_manager_concurrency_test.cpp` 使用真实双线程验证等待图死锁只释放一个受害者、表锁重入与共享锁升级、row/page token 归属、等待期间资源生命周期和批量清理；`tests/cross_backend_lock_test.cpp` 验证独立 `StorageEngine` backend 共享同一锁注册表、隔离不同数据库的同名表、backend-local 超时策略，以及独立 fork 进程对同一数据库的表/row/page 锁阻塞、释放后获取和 gap 锁阻塞；重复运行 10 次通过。
- 保存点锁资源回归：`tests/lock_manager_concurrency_test.cpp` 验证保存点后新增的表/row/page/gap token 会在检查点回滚时释放，并验证保存点前共享表锁在后续升级后恢复为共享模式。
- 复制管理器并发回归：`tests/replication_concurrency_test.cpp` 验证复制槽激活/停用、值快照读取、standby/conninfo/sync 状态并发写入及 slot 生命周期；复制槽定义校验和 active slot 禁止删除也有覆盖。
- 锁失败传播回归：`tests/lock_failure_propagation_test.cpp` 持有真实表级排他锁并在另一线程执行建索引，验证调用方收到 `LOCK_CONFLICT`、等待图清理且不会继续发布索引。
- DDL 辅助对象回滚回归：`ddl_transaction_skeleton_test` 验证失败时撤销 view、materialized view、UDF/TVF、procedure、trigger、RLS policy 和 collation；collation 最后一个条目删除后物理文件也会清理。
- DDL 外层事务回归：`ddl_transaction_skeleton_test` 验证多个 CREATE 跨语句由外层 `ROLLBACK` 逆序撤销，并验证 `ROLLBACK TO SAVEPOINT` 只撤销保存点后的 CREATE；含该内存 undo 队列的事务会拒绝 `PREPARE TRANSACTION`。
- 2PC 跨 backend/跨进程重启回归：`prepared_transaction_test` 由独立子进程创建 prepared 事务，验证 PREPARE 前刷出 heap/index 缓存、prepared 文件 durable 原子发布、表/row/page/gap 锁在另一进程完成前持续阻塞、重启后锁 ownership 重建、`COMMIT PREPARED` 后数据可见、`ROLLBACK PREPARED` 后数据不可见、顺序/索引条件查询均不可见，以及事务内拒绝完成 prepared transaction。
- DDL DROP/REPLACE 回归：`ddl_transaction_skeleton_test` 验证 DROP TABLE 与 CREATE OR REPLACE VIEW 的变更前快照恢复，外层回滚先恢复对象再撤销同一事务中的新增行；快照已被 DDL 修改后另一条快照型 DDL 及 SAVEPOINT 会 fail-closed。
- CMake 与脚本构建共同读取 `cmake/dbms_sources.txt`，并在配置阶段校验源文件存在性、重复项和 `src/main.cpp` 入口，避免生产源文件列表漂移。
- CMake 现在提供 `check`/CTest 标准入口；它们调用唯一的 `scripts/build_tests.sh` 完整测试编排器，不再复制 standalone test 的链接、stub 选择或 E2E 调度逻辑。
- `snapshot_export_import_test` 现在覆盖 v2 快照数据库绑定、版本/长度/尾随字节/XID 校验、重复导入、跨数据库导入，以及首次读写后拒绝替换快照；`DELETE`/`TRUNCATE` 也会阻止事务中途导入快照。
- `scripts/build.sh`、`build_tests.sh`、`build_one_test.sh` 和 `run_all_tests_fast.sh` 共同读取 `scripts/build_common.sh`；本轮验证了配置指纹失效与增量单测入口。
- `./scripts/build_tests.sh` 是唯一的完整测试编排实现，会先通过 `build_common.sh` 的共享逻辑检查并构建 `dbms_main`，再缓存生产对象、逐个测试独立链接运行，并自动执行两个 E2E；因此不依赖调用者预先运行 `build.sh`。`run_all_tests_fast.sh` 仅捕获其成功输出并显示 PASS 计数，失败时原样打印完整编译/链接/运行日志。
- 文档一致性检查确认根目录旧版 `MANUAL.md` 已移除，`docs/MANUAL.md` 是唯一受 README 与测试/部署文档引用的完整手册。
- PostgreSQL 协议 E2E 覆盖普通顶层多行 DML 和写 CTE 的 statement atomicity：批量 INSERT 或 CTE INSERT 后续行冲突时，前序行不会残留；成功的 `WITH ... RETURNING` 结果也能通过协议返回。
- PostgreSQL 协议 E2E 覆盖 typed `CREATE TEMP/TEMPORARY TABLE`：临时表在所属会话内持续可用、遮蔽同名永久表，不同 backend 可创建同名临时表，其他会话不可见，断开连接后对象被清理。
- PostgreSQL 协议 E2E 额外覆盖 `ON COMMIT DELETE ROWS` 与 `ON COMMIT DROP`：提交后分别保留空表和删除临时表；parser 单测覆盖 `PRESERVE/DELETE/DROP` AST 状态。
- 新增临时表重启生命周期回归：`tests/temp_restart_cleanup_test.cpp` 模拟临时 relation 已落盘后重启，确认 `tlist.lst`、schema/data/index/TOAST 等残留全部清理；完整测试入口通过。
- 同一回归还覆盖 `CREATE TABLE` 在损坏 heap 初始化失败时的清理：schema、heap 和 `tlist.lst` 均不残留；唯一/索引初始化失败路径同时释放元数据锁。
- `tests/ddl_transaction_skeleton_test.cpp` 新增后处理失败回归：强制约束 metadata 写入失败，验证 DDL executor 的物理表创建会通过事务记录完整回滚。
- 同一测试覆盖 CatalogManager 只读 drop plan 与延后应用边界；`DROP TABLE` 的物理 relation 仍独立于 catalog plan，executor 只在物理删除成功后应用计划。
- 同一测试新增 `DROP SCHEMA` 的 namespace drop plan 延后应用回归，确认 catalog 计划与物理 schema 删除相互独立。
- 新增数据库生命周期回归：`DROP DATABASE` 释放数据库级缓存后，同名重建不会继承旧 CLOG/WAL/page/index 状态。
- 新增 typed `ALTER TABLE` 路由回归：验证 AST bridge 的 ADD COLUMN、DEFAULT、NOT NULL、RENAME COLUMN/TABLE，以及 `RENAME TO` 不再误判为列重命名。
- 新增 ALTER statement atomicity 回归：`ddl_transaction_skeleton_test` 验证多子命令中前一动作已落盘、后一动作失败时，整句 schema 会从 DDL 快照恢复，且事务快照不会残留。
- 新增外置 tablespace 事务快照回归：表移动到自定义 tablespace 后，在事务内移回默认目录并回滚，快照恢复 schema 与外置 heap 数据；同一场景覆盖全新引擎读取。
- 新增 DDL 提交失败回归：延迟 CHECK 使 `StorageEngine::commitTransaction()` 失败时，`DdlTransaction` 返回失败、清理事务状态，并恢复已执行的物理 `ALTER TABLE` 快照，调用方不会输出成功结果。
- DDL 隐式提交错误传播回归：`deferrable_test` 在延迟 CHECK 失败的显式事务中执行 `CREATE DATABASE`，确认隐式提交失败后 DDL 不继续执行、事务清理且目标数据库不存在。
- DDL 隐式提交入口审计：规范执行器和 legacy DDL 分发共用失败即停止的提交守卫，避免兼容路径吞掉 `commitTransaction()` 错误。
- 新增事务资源生命周期回归：普通 COMMIT/ROLLBACK 不会遗留整库快照；DDL 快照在 COMMIT/ROLLBACK 后清理；前一事务的 deferred CHECK 导致隐式提交失败时，后续 `BEGIN` 返回错误且不会开启新事务。
- 新增 DDL 快照并发回归：文件级 DDL 快照使用事务 ID 独立命名，并持有数据库级排他锁；另一 backend 在快照事务结束前阻塞，避免物理恢复覆盖并发提交。
- 新增 DDL 快照重启回归：模拟未完成的 `.txn_backup.<xid>`，新 `StorageEngine` 按无 COMMIT 证据恢复 DDL 前的 schema 并清理快照目录。
- WAL 提交回归继续覆盖 COMMIT 记录与刷盘路径；`WALManager::XLogFlush()` 现在返回 segment 同步结果，提交在 WAL 不可用/刷盘失败时不会先发布 CLOG 可见性。
- CLOG 持久化回归继续验证段重载；段写入现在完整写入临时文件、`fsync` 后原子替换并同步 `pg_xact` 目录，写失败不会提前清除 dirty 状态。
- CLOG 提交故障回归：删除事务的 `pg_xact` 目录后，提交返回 `IO_ERROR`，行级修改被撤销并追加 ABORT WAL；新 `StorageEngine` 重启恢复也不会重新出现该行。
- CLOG 跨 backend 回归验证两个独立 `CommitLog` 实例对同一段的按位合并，以及已打开读缓存发现外部段替换后刷新，不会丢失或永久读取旧事务状态。
- CLOG 截断回归验证旧段正常回收，并在文件锁导致持久化失败时保留最后一个 durable segment image。
- WAL 截断回归验证未归档段不会删除、已归档且早于保留 LSN 的段会回收、最早保留段可被恢复扫描发现，并且后续 checkpoint 不会为已删除段重建 archive marker。
- WAL 归档故障回归验证归档目录不可用时源段和 `.ready` 均保留，修复目录后可重试完成原子归档与 `.done` 发布。
- Catalog 持久化回归验证临时文件替换/目录同步失败会返回错误，并保留原有 catalog 目标文件，不会把部分写入报告为成功。
- WAL 崩溃恢复回归覆盖首个合法 LSN 0、未初始化页 LSN、已提交插入/删除重做和未提交事务回滚；`redo_crash_recovery_test` 同时校验 heap 与主键 B+Tree，并覆盖同一事务连续插入两行后 before-image 逆序 undo 不会留下中间状态；多实例 WAL writer 的尾部刷新/锁也由 catalog snapshot 场景覆盖。
- 新增 `recovery_integrity_test`：构造 CRC 正确但 payload 损坏或路径越界的索引 WAL 记录，验证恢复拒绝非法镜像、不会写出数据库目录外文件，并以异常中止启动；heap/index 应用失败均不再静默忽略。
- `recovery_integrity_test` 同时覆盖损坏 WAL 长度/`xl_prev` 链、非法 heap page image 和非连续 page ID 输入；WAL 截断回归使用完整有效记录构造 segment，并验证记录所在完整 segment 的刷盘边界。
- Checkpoint 回归现在断言 checkpoint 真实成功；页刷盘、checkpoint WAL、checkpoint 文件 fsync 和 archive status 任一失败都会返回失败，不再伪报 `CHECKPOINT completed`。
- Checkpoint 活动事务回归验证：活动事务期间不会推进数据库恢复起点；事务结束后 checkpoint 才刷已加载 heap/index 缓存并成功持久化 checkpoint WAL/LSN。
- SSI 回归：`phase5_remaining_test` 验证非空索引谓词按 heap page 登记 SIREAD，单列主键/二级 B+Tree 比较谓词登记逻辑索引范围并与写键进行重叠检测，非相交页事务可同时提交；跨页读写危险结构仍有一个事务返回 `SERIALIZATION_FAILURE`，空谓词关系级保护继续生效。复合/表达式/部分索引、其他访问方法的物理 predicate lock 和完整 SSI 规则仍未完成。
- BufferPool 回归覆盖一帧缓存的脏页淘汰/重载与 pinned 页保护，确认缓存不足时返回失败而不是强制淘汰活动页。
- GIN/BRIN/B+Tree 回归继续通过，并覆盖 root split/search/range、长键固定宽度规范化、重开索引后的查找和精确删除；B+Tree 的 header/node I/O 失败现在 fail-closed，避免底层页读取失败升级为空指针崩溃。
- B+Tree 多值索引回归补充 `(key, RID)` 精确删除：删除 6000 条跨叶重复键中的单个 RID 后，其余相邻 RID 仍可检索，重复删除会正确失败；生产 DML/事务回滚路径直接使用 `StorageEngine` 的 B+Tree 实现。

- 索引架构清理回归：删除未接入生产执行链的 `IIndexAM`、B+Tree/Hash 适配器及独立 GIN/BRIN 类；保留并增强测试以验证 `StorageEngine` canonical GIN/BRIN 创建、查询和损坏 sidecar fail-closed。
- CREATE INDEX 事务回归：B-tree、Hash、GIN、BRIN 在显式外层事务回滚后均清理物理文件、名称映射和 catalog；重复名称拒绝，`IF NOT EXISTS` 安全跳过。
- 事务索引 WAL 回归通过：B+Tree/Hash `flush()` 和事务边界统一缓存刷盘路径已接入；脏索引刷盘会记录完整文件 before/after image，提交前 WAL 先刷盘；`wal_basic_test` 检查索引 WAL 记录，`redo_crash_recovery_test` 验证未提交插入回滚、已提交插入恢复和已提交删除恢复。
- Hash/GIN/BRIN 持久化回归覆盖 `HashIndex` 二进制格式重载、StorageEngine GIN/BRIN sidecar 原子发布和损坏文件拒绝；Hash dirty 状态在关闭失败时保留。
- StorageEngine GIN/BRIN 回归通过真实 DDL 构建后查询索引内容，验证 `forEachRow()` 页面失败契约、GIN 原子发布和 BRIN 二进制范围文件路径。
- 索引/执行器错误传播回归通过：B-tree/复合/全文/GiST/SP-GiST/Hash/GIN/BRIN 构建与 `REINDEX` 不再吞掉 heap 扫描失败，Volcano 顺序扫描和索引扫描遇到页面读取失败时 fail-closed；`volcano_select_phase51_test` 通过。
- 执行器架构清理回归：删除未使用的 `IExpr`/`PlanNode`/`IExecutionPlanner` 接口后，Volcano 算子仍统一实现 `IOperator`；`IndexScanOp` 改用带 page shared lock 和 MVCC 检查的直接 RID 回表，`volcano_select_phase51_test` 的索引、bitmap 和组合算子路径全部通过。
- RLS 访问路径回归：带 `owner` 索引的启用 RLS 表，Volcano 计划强制选择策略感知 `TableScanOp`，只返回当前用户可见行；索引绕过测试通过。
- 访问方法安全回归：移除不具备 MVCC/NULL 位图证明的伪 `IndexOnlyScanOp`；Bitmap AND/OR 改用受保护 RID 回表并保持原谓词 recheck，Volcano 专项和全量回归通过。
- 统计/查询/DML 错误传播回归通过：`ANALYZE` 失败不发布半成品统计文件，过滤器、聚合、JOIN、FK/EXCLUDE 检查、ON CONFLICT 目标扫描、表重写和 TOAST/page 写入路径不再把页面 I/O 失败当成空结果或成功；Volcano 并行 page-range scan 会向算子返回失败。
- 新增 schema 格式完整性回归：截断 schema 与错误 magic 均 fail-closed，不会返回可写的部分 schema。
- Docker 镜像构建：`docker build -t dbms-cpp:verification .` ✅（OpenSSL 真实 TLS）；Compose 配置检查 ✅。
- CMake：当前验证环境未安装 `cmake`，配置/编译未执行。
- 网络启动安全边界：无 TLS 证书/私钥时默认拒绝启动；明文仅由显式 `--insecure` 开关启用。
- 网络服务生命周期回归：`tests/network_server_lifecycle_test.cpp` 验证端口占用时 `startServer()` 返回失败、显式 shutdown 停止监听并等待客户端 worker，活动连接槽位最终归零。
- 网络连接容量回归：accept 路径原子预留 `maxConnections` 槽位，认证失败和 TLS 握手失败均释放槽位。
- 网络输出并发回归：`tests/network_security_test.cpp` 并发创建 4 个线程局部输出捕获，每个线程写入 32 行并验证没有其他会话内容串入。
- 角色 DDL 回归：`CREATE/ALTER/DROP ROLE`、`CREATE/ALTER/DROP USER` 统一走 Catalog/AST 路径，混合大小写密码通过真实验证。
- PostgreSQL 协议 E2E：`python3 tests/postgres_protocol_test.py` 验证 SSLRequest/plaintext 协商、StartupMessage、真实 SCRAM-SHA-256 握手、simple query 和 Parse/Bind/Execute/Sync，并覆盖 NUMERIC 精确存储、1700 binary 参数/结果与 PostgreSQL INSERT command tag。
- 协议扩展查询回归：验证 `ParameterDescription`、文本和 binary `int4` 参数 `$1`、binary `int4` 结果、statement `Describe`、portal/statement `Close` 的真实 Parse/Bind/Execute 生命周期，以及 OID/长度/属性号/表 OID RowDescription 元数据。
- 协议日期时间/UUID binary 回归：验证 `date`、`time`、秒精度 `timestamp`/`timestamptz` 和 `uuid` 的 binary 参数、binary 结果、OID/格式元数据及单列空格值不被拆分。
- 协议 portal 分页回归：验证 `Execute maxRows` 分批返回、未耗尽时发送 `PortalSuspended`、耗尽时发送 `CommandComplete`，以及耗尽 portal 再执行不重复返回数据。
- 协议 ACL 回归：alice 将 `SELECT` 授予 `analyst`，bob 通过角色继承读取表数据；bob 未获得 `INSERT` 时真实协议返回权限错误。
- 角色继承边界回归：`NOINHERIT` 用户保留原始成员关系但不获得父角色 ACL/RLS 权限，切换为 `INHERIT` 后两条权限路径同时生效；`pg_hba.conf` 角色匹配仍使用原始成员关系。
- 对象授权回归：非所有者即使带有管理员标志也不能执行 `ALTER TABLE ... OWNER TO`；所有者仅可转移给能够 `SET ROLE` 到的目标角色；`SET ROLE` 后超级用户绕过和表 ACL/RLS 有效角色均正确收敛。
- owner ACL 回归：无显式 `.permissions` 记录时，表 owner 仍拥有表级/列级权限、`GRANT OPTION` 和 `all` 权限视图。
- 表级 GRANT OPTION 回归：验证表级 grant marker 仍提供基础列权限，独立撤销只移除 grant option，存在下游授权时 RESTRICT 拒绝、CASCADE 递归撤销并清理 grant chain。
- 角色 ADMIN OPTION 回归：验证角色关系的 ADMIN OPTION 授予、重复授权升级、只撤销 ADMIN OPTION，以及撤销后成员关系仍保留。
- 默认权限回归：验证 typed `ALTER DEFAULT PRIVILEGES` 的表级多权限 GRANT、幂等写入、REVOKE 只影响后续新表，以及不支持对象类型/grant option 时 fail-closed。
- TRUNCATE 回归：验证 typed 多表 AST、`RESTRICT` 在 FK 依赖下不产生部分修改、递归 `CASCADE`、多表截断、`ONLY` 字段及 `RESTART IDENTITY`。
- ALTER TABLE typed 回归：`tests/alter_table_only_test.cpp` 验证 RLS enable/disable/force/no-force、ATTACH/DETACH PARTITION 的 AST 规格传递，以及 trigger enable/disable 的持久化状态。
- EXCLUDE typed 回归：`tests/exclude_test.cpp` 通过 DDL bridge 验证 `ALTER TABLE ... ADD/DROP CONSTRAINT ... EXCLUDE` 的约束名保留、冲突拒绝、删除后放行和持久化清理；CREATE TABLE 的等值与范围排斥回归继续覆盖 INSERT/UPDATE。
- ALTER TABLE typed 清理回归：`tests/ddl_bridge_routing_test.cpp` 验证基础动作在删除 `main.cpp` 重复分支后仍由 typed bridge 执行；`tests/ddl_ast_bridge_test.cpp` 进一步验证 CLUSTER、REPLICA IDENTITY、VALIDATE/ALTER CONSTRAINT 的 catalog、索引归属和持久化结果。
- 协议错误恢复回归：验证扩展查询错误后的 Bind/Execute 被忽略至 Sync、Sync 后连接可继续查询，以及事务外错误返回 `ReadyForQuery('I')`。
- 协议失败事务回归：验证显式事务中的语句错误返回 `ReadyForQuery('E')`/`25P02`、普通命令被拒绝、失败状态下 `COMMIT` 不提交先前 INSERT 而执行完整回滚，以及 `ROLLBACK TO SAVEPOINT` 可恢复外层事务。
- 协议两阶段命令边界回归：验证失败事务中的 `COMMIT PREPARED`/`ROLLBACK PREPARED` 不会被改写为本地恢复命令，未知 prepared transaction 返回错误。
- 协议 backend 隔离回归：双连接验证事务 ID/快照不串线，未提交行不可见，ROLLBACK 后状态清理，连接断开回滚未完成事务，COMMIT 后新事务可见；另覆盖 `START TRANSACTION` 选项与 `SAVEPOINT`/`ROLLBACK TO SAVEPOINT` 路由。
- SQL 统计模块回归：`tests/sql_stats_test.cpp` 验证字符串/数字常量归一化、引号标识符区分、调用次数与耗时聚合、数据库过滤、`pg_stat_statements.max` 确定性淘汰、当前格式快照重载、尾随数据损坏拒绝及 reset。
- 运行时统计模块回归：`tests/runtime_stats_test.cpp` 验证并发 SQL 计数、失败/提交/回滚计数、表扫描和实际 DML 行数统计及 reset。
- 协议运行时统计回归：`postgres_protocol_test.py` 通过真实 PostgreSQL wire 查询验证 `pg_stat_database`/`pg_stat_tables` 返回数据库查询、表 DML 及 Volcano 索引扫描/取行计数，而非固定零值。
- Planner 统计反馈回归：`tests/planner_runtime_stats_test.cpp` 验证完整扫描 live-row 估计参与 Hash/Nested Loop Join 选型和 EXPLAIN，未取得精确证据时回退物理行数，重建同名表后旧估计不会泄漏。
- DML AST 回归：`parser_phase1_test.cpp`、`dml_semantics_test.cpp` 与 `dml_returning_test.cpp` 验证 `INSERT` 多行 AST、混合 `DEFAULT` 位置、`DEFAULT VALUES` 区分、简单单表 INSERT SELECT（含 WHERE/列表达式）、无 target 或显式匹配主键/唯一约束 target 的 `ON CONFLICT DO NOTHING`、单列及复合主键/唯一约束冲突的常量或只引用 `excluded` 的 evaluator 标量 `DO UPDATE`、目标行/`excluded` 受限 `WHERE`、复合 UNIQUE 中 NULL 不互相冲突、不同唯一约束冲突不会被错误忽略、以当前目标行列值为输入的受限标量表达式 UPDATE、单源表 `UPDATE ... FROM`、单源表 `DELETE ... USING`、INNER/CROSS JOIN 的 UPDATE FROM/DELETE USING、窄版 MERGE、INSERT/UPDATE/DELETE 的受限标量表达式 RETURNING 以及 DML 尾随垃圾 fail-closed；协议 E2E 验证普通单表 INSERT 的多行/表达式/DEFAULT、显式 NULL 不被默认值覆盖、字符串大小写保留、常量及行级表达式 UPDATE、简单谓词 DELETE、INSERT/UPDATE/DELETE 的列投影和受限标量表达式 `RETURNING`、INSERT SELECT/冲突处理返回结果和 `INSERT 0 N` command tag。

---

## 测试汇总

| 功能域 | 测试项数 | 通过 | 失败 | 备注 |
|--------|----------|------|------|------|
| 认证与连接 | 2 | 2 | 0 | — |
| DDL - 数据库 | 3 | 3 | 0 | — |
| DDL - 表 | 14 | 14 | 0 | 含 CTAS / RENAME / POINT / INET/CIDR 类型 |
| DDL - 索引 | 7 | 7 | 0 | B+Tree/Hash/FullText/GIN/GiST/BRIN/SP-GiST 基础路径通过；专用访问方法仍是简化实现，不宣称 PostgreSQL 完整 opclass 兼容；B+Tree 分裂/重复键/范围回归见 `gin_brin_index_test.cpp` |
| DDL - 视图 | 5 | 5 | 0 | 含 ALTER VIEW RENAME TO / SET SCHEMA |
| DDL - 触发器 | 2 | 2 | 0 | — |
| DDL - 用户/角色 | 4 | 4 | 0 | — |
| DML - INSERT | 5 | 5 | 0 | 含 AST bridge 的多行/DEFAULT/显式 NULL 回归 |
| DML - UPDATE/DELETE | 2 | 2 | 0 | — |
| DQL - SELECT | 5 | 5 | 0 | — |
| DQL - JOIN | 3 | 3 | 0 | — |
| DQL - UNION | 1 | 1 | 0 | — |
| TCL - 事务 | 3 | 3 | 0 | — |
| DCL - 权限 | 4 | 4 | 0 | 含 SHOW USERS/SHOW ROLES |
| 工具命令 | 8 | 8 | 0 | — |
| 分区管理 | 3 | 3 | 0 | Range/List/Hash + ATTACH/DETACH |
| 高级特性 | 2 | 2 | 0 | NOTIFY/LISTEN, RLS |
| **合计** | **73** | **73** | **0** | 新增跨 backend 2PC prepared 事务回归 |

---

## 1. 认证与连接

### 1.1 登录（admin）

**输入**
```
admin admin
```

**预期输出**
```
successfully login
```

**实际结果** ✅ `successfully login`

---

### 1.2 退出

**输入**
```
exit
```

**预期输出**
```
Quitting...
```

**实际结果** ✅ `Quitting...`

---

## 2. DDL - 数据库管理

### 2.1 CREATE DATABASE

**输入**
```sql
CREATE DATABASE testdb;
```

**实际结果** ✅ `Create Database succeeded (charset=utf8)`

---

### 2.2 USE DATABASE

**输入**
```sql
USE DATABASE testdb;
```

**实际结果** ✅ `set Database to testdb`

---

### 2.3 DROP DATABASE

**输入**
```sql
DROP DATABASE testdb;
```

**实际结果** ✅ `Database dropped`

---

## 3. DDL - 表管理

### 3.1 CREATE TABLE（圆括号 + 冒号格式）

**输入**
```sql
CREATE TABLE t1 (id:int:0:1, name:varchar(50):0);
```

**实际结果** ✅ `Table create succeeded`
> 注：此前 `(col:type:flags)` 格式因 tokenize 不分割冒号导致零列解析，已修复。

---

### 3.2 CREATE TABLE（花括号格式）

**输入**
```sql
CREATE TABLE t2 {id:int pk, age:int:0};
```

**实际结果** ✅ `Table create succeeded`

---

### 3.3 INSERT + SELECT 验证

**输入**
```sql
INSERT INTO t1 (id, name) VALUES (1, 'alice');
INSERT INTO t1 (id, name) VALUES (2, 'bob');
SELECT * FROM t1;
```

**实际结果** ✅
```
1 row(s) inserted
1 row(s) inserted
id name
1 alice
2 bob
```

---

### 3.4 ALTER TABLE ADD COLUMN

**输入**
```sql
ALTER TABLE t1 ADD COLUMN email varchar(100);
```

**实际结果** ✅ `Column added`

---

### 3.5 ALTER TABLE DROP COLUMN

**输入**
```sql
ALTER TABLE t1 DROP COLUMN email;
```

**实际结果** ✅ `Column dropped`

---

### 3.6 DROP TABLE

**输入**
```sql
DROP TABLE t2;
```

**实际结果** ✅ `Table dropped`

---

### 3.7 ALTER TABLE RENAME COLUMN

**输入**
```sql
ALTER TABLE t1 RENAME COLUMN name TO username;
```

**实际结果** ✅ `Column renamed`

---

### 3.8 ALTER TABLE RENAME TO

**输入**
```sql
ALTER TABLE t1 RENAME TO t1_new;
```

**实际结果** ✅ `Table renamed`

---

### 3.9 CREATE TABLE AS SELECT (CTAS)

**输入**
```sql
CREATE TABLE t3 AS SELECT * FROM t1;
CREATE TABLE t4 AS SELECT id, name FROM t1 WHERE id = 1;
```

**实际结果** ✅ `Table created with N rows`，数据正确复制

---

### 3.10 CREATE TABLE with POINT type

**输入**
```sql
CREATE TABLE geo_points (id:int:0:1, loc:point:0);
```

**实际结果** ✅ `Table create succeeded`

---

### 3.11 INSERT POINT values

**输入**
```sql
INSERT INTO geo_points (id, loc) VALUES (1, '0.0,0.0');
INSERT INTO geo_points (id, loc) VALUES (2, '10.0,10.0');
INSERT INTO geo_points (id, loc) VALUES (3, '20.0,5.0');
INSERT INTO geo_points (id, loc) VALUES (4, '-5.0,15.0');
```

**实际结果** ✅ 全部 `1 row(s) inserted`

---

### 3.12 SELECT with spatial operators

**输入**
```sql
SELECT * FROM geo_points WHERE loc << '15.0,15.0';   -- left of
SELECT * FROM geo_points WHERE loc >> '15.0,15.0';   -- right of
SELECT * FROM geo_points WHERE loc <^ '15.0,15.0';   -- below
SELECT * FROM geo_points WHERE loc >^ '15.0,15.0';   -- above
SELECT * FROM geo_points WHERE loc <@ '10.0,10.0,5.0'; -- within circle
```

**实际结果** ✅
- `<<` 返回 x < 15 的点（id 1, 2, 4）
- `>>` 返回 x > 15 的点（id 3）
- `<^` 返回 y < 15 的点（id 1, 2, 3）
- `>^` 返回 y > 15 的点（无）
- `<@` 返回圆内点（id 2，中心 (10,10) 半径 5）

---

### 3.13 CREATE TABLE with INET / CIDR type

**输入**
```sql
CREATE TABLE networks (id INT, name VARCHAR(50), ip INET, net CIDR);
```

**实际结果** ✅ `Table create succeeded`

---

### 3.14 INSERT and query INET/CIDR with operators

**输入**
```sql
INSERT INTO networks (id, name, ip, net) VALUES (1, 'host1', '192.168.1.1', '192.168.1.0/24');
INSERT INTO networks (id, name, ip, net) VALUES (2, 'host2', '192.168.2.1', '192.168.2.0/24');
INSERT INTO networks (id, name, ip, net) VALUES (3, 'host3', '10.0.0.1', '10.0.0.0/16');
-- subnet-of: MATCH rows 1,2
SELECT * FROM networks WHERE net << '192.168.0.0/16';
-- contains: MATCH row 1
SELECT * FROM networks WHERE net >> '192.168.1.1';
-- overlap: MATCH rows 1,2
SELECT * FROM networks WHERE net && '192.168.0.0/16';
-- equality
SELECT * FROM networks WHERE ip = '192.168.1.1';
```

**实际结果** ✅ 所有操作符返回正确结果：`<<` 子网判断、`>>` 包含判断、`&&` 重叠判断、`=` 精确匹配

---

## 4. DDL - 索引管理

### 4.1 CREATE INDEX (B+Tree)

**输入**
```sql
CREATE INDEX idx_name ON t1(name);
```

**实际结果** ✅ `Index created`

边界回归同时验证了 250 条跨叶唯一键、6000 条跨叶及内部节点重复键的精确查找，以及范围扫描不重复返回。

---

### 4.2 CREATE INDEX USING HASH

**输入**
```sql
CREATE INDEX idx_hash ON t1 USING HASH (id);
```

**实际结果** ✅ `Index created`

---

### 4.3 CREATE FULLTEXT INDEX

**输入**
```sql
CREATE FULLTEXT INDEX idx_ft ON t1(name);
```

**实际结果** ✅ `Fulltext index created`

该命令是项目扩展语法，不属于 PostgreSQL `CREATE INDEX ... USING ...` 标准路径。

---

### 4.4 CREATE GIN INDEX

**输入**
```sql
CREATE INDEX idx_gin ON t1 USING GIN (name);
```

**实际结果** ✅ 创建真实 GIN 文件索引并登记 typed catalog 元数据。

---

### 4.5 CREATE GiST INDEX

**输入**
```sql
CREATE INDEX idx_gist ON t1 USING GiST (id);
```

**实际结果** ✅ 通过 typed DDL 创建 GiST 风格物理索引；当前实现仍是简化 range/spatial 结构，不宣称 PostgreSQL 通用 GiST opclass 兼容。

---

### 4.6 CREATE BRIN INDEX

**输入**
```sql
CREATE INDEX idx_brin ON t1 USING BRIN (id);
```

**实际结果** ✅ `Index created`

---

### 4.7 CREATE SPGIST INDEX

**输入**
```sql
CREATE TABLE locations (id INT PRIMARY KEY, pos CHAR(20));
INSERT INTO locations VALUES (1, '0.0,0.0');
INSERT INTO locations VALUES (2, '10.0,10.0');
INSERT INTO locations VALUES (3, '20.0,20.0');
INSERT INTO locations VALUES (4, '-5.0,5.0');
CREATE INDEX idx_spg ON locations USING SPGIST (pos);
SELECT * FROM locations;
```

**实际结果** ✅ 四叉树空间索引创建成功，查询返回 4 行坐标数据

---

### 4.8 DROP INDEX

**输入**
```sql
DROP INDEX idx_name;
DROP INDEX idx_hash;
DROP INDEX idx_name, idx_hash CASCADE;
DROP INDEX IF EXISTS missing_index;
DROP INDEX idx_name ON t1; -- migration-only legacy suffix
```

**实际结果** ✅ 标准 name-only、多名称、`IF EXISTS`、`CASCADE/RESTRICT` 以及 B-tree/Hash/GIN/GiST/BRIN/SP-GiST 物理索引均通过；物理索引、`pg_class` 和依赖元数据同步清理。

---

## 5. DDL - 视图

### 5.1 CREATE VIEW

**输入**
```sql
CREATE VIEW v1 AS SELECT id, name FROM t1 WHERE id > 0;
```

**实际结果** ✅ `View created`

---

### 5.2 SELECT FROM VIEW

**输入**
```sql
SELECT * FROM v1;
```

**实际结果** ✅ 返回视图数据

---

### 5.3 DROP VIEW

**输入**
```sql
DROP VIEW v1;
```

**实际结果** ✅ `View dropped`

---

### 5.4 ALTER VIEW RENAME TO

**输入**
```sql
CREATE VIEW v1 AS SELECT id, name FROM t1 WHERE id > 0;
ALTER VIEW v1 RENAME TO v2;
SELECT * FROM v2;
```

**实际结果** ✅ `View renamed`，v2 可正常查询并返回数据

---

### 5.5 ALTER VIEW SET SCHEMA

本条记录来自旧版的跨数据库扩展语法。当前同库模式迁移见 [2026-11-26 回归](#alter-view-set-schema-20261126)。

**输入**
```sql
ALTER VIEW v2 SET SCHEMA other_db;
USE DATABASE other_db;
SELECT * FROM v2;
```

**实际结果** ✅ `View schema changed`
> 注：视图定义中的基表名未带数据库限定，若目标数据库中不存在同名基表，查询会报错。此为已知限制。

---

## 6. DDL - 触发器

### 6.1 CREATE TRIGGER

**输入**
```sql
CREATE TRIGGER trg1 AFTER INSERT ON t1 PRINT inserted;
```

**实际结果** ✅ `Trigger created`

---

### 6.2 DROP TRIGGER

**输入**
```sql
DROP TRIGGER trg1;
```

**实际结果** ✅ `Trigger dropped`

---

## 7. DML

### 7.1 INSERT INTO（显式列名）

**输入**
```sql
INSERT INTO t1 (id, name) VALUES (3, 'charlie');
```

**实际结果** ✅ `1 row(s) inserted`

---

### 7.2 INSERT INTO（省略列名）

**输入**
```sql
INSERT INTO t1 VALUES (4, 'dave', 28);
```

**实际结果** ✅ `1 row(s) inserted`

---

### 7.3 UPDATE

**输入**
```sql
UPDATE t1 SET name = 'alice2' WHERE id = 1;
```

**实际结果** ✅ `1 row(s) updated`

---

### 7.4 DELETE

**输入**
```sql
DELETE FROM t1 WHERE id = 3;
```

**实际结果** ✅ `1 row(s) deleted`

---

## 8. DQL

### 8.1 基本 SELECT

**输入**
```sql
SELECT * FROM t1;
SELECT id, name FROM t1 WHERE id = 1;
SELECT COUNT(*) FROM t1;
```

**实际结果** ✅ 均返回正确结果

---

### 8.2 JOIN

**输入**
```sql
CREATE TABLE t2 {fid:int pk, info:varchar(20)};
INSERT INTO t2 (fid, info) VALUES (1, 'info1');
SELECT * FROM t1 JOIN t2 ON t1.id = t2.fid;
```

**实际结果** ✅ 返回 JOIN 结果

---

### 8.3 UNION

**输入**
```sql
SELECT id FROM t1 UNION SELECT fid FROM t2;
```

**实际结果** ✅ 返回 UNION 结果

`tests/set_operation_volcano_test.cpp` 进一步验证了 Volcano `SetOperationOp` 的
UNION/INTERSECT/EXCEPT 及 ALL 多重集结果，并覆盖投影后的 DISTINCT 去重；协议 E2E
另验证了聚合 legacy producer 经 `MaterializedRowsOp` 进入同一集合节点。

---

### 8.4 GROUP BY + HAVING

**输入**
```sql
SELECT name, COUNT(*) FROM t1 GROUP BY name HAVING COUNT(*) > 0;
```

**实际结果** ✅ 返回分组结果

---

## 9. TCL - 事务控制

### 9.1 BEGIN / COMMIT

**输入**
```sql
BEGIN;
INSERT INTO t1 (id, name) VALUES (4, 'dave');
COMMIT;
```

**实际结果** ✅ `Transaction committed`

---

### 9.2 BEGIN / ROLLBACK

**输入**
```sql
BEGIN;
INSERT INTO t1 (id, name) VALUES (5, 'eve');
ROLLBACK;
SELECT * FROM t1 WHERE id = 5;
```

**实际结果** ✅ `Transaction rolled back`，后续 SELECT 无 id=5 行

---

### 9.3 SAVEPOINT

**输入**
```sql
BEGIN;
INSERT INTO t1 (id, name) VALUES (6, 'frank');
SAVEPOINT sp1;
INSERT INTO t1 (id, name) VALUES (7, 'grace');
ROLLBACK TO SAVEPOINT sp1;
COMMIT;
```

**实际结果** ✅ id=6 保留，id=7 回滚

协议回归还验证 `BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY`、`START TRANSACTION READ COMMITTED READ WRITE`，以及无固定字符串偏移依赖的保存点创建和 `ROLLBACK TO SAVEPOINT`。

---

## 10. DCL - 权限控制

### 10.1 CREATE USER + GRANT

**输入**
```sql
CREATE USER testuser WITH PASSWORD 'testpass' NOSUPERUSER;
GRANT SELECT ON t1 TO testuser;
```

**实际结果** ✅ `User created`, `GRANT succeeded`

---

### 10.2 REVOKE

**输入**
```sql
REVOKE SELECT ON t1 FROM testuser;
```

**实际结果** ✅ `REVOKE succeeded`

---

### 10.3 SHOW USERS

**输入**
```sql
SHOW USERS;
```

**实际结果** ✅ 列出所有用户及其权限级别（admin 1，普通用户 0 等）

---

### 10.4 SHOW ROLES

**输入**
```sql
CREATE ROLE auditor;
SHOW ROLES;
GRANT auditor TO testuser;
SHOW ROLES;
```

**实际结果** ✅ 列出所有角色名称，仅显示角色不显示已授予用户

---

## 11. 工具与诊断

### 11.1 SHOW TABLES

**输入**
```sql
SHOW TABLES;
```

**实际结果** ✅ 列出当前数据库所有表

---

### 11.2 SHOW COLUMNS

**输入**
```sql
SHOW COLUMNS FROM t1;
```

**实际结果** ✅ 显示列定义

---

### 11.3 SHOW INDEXES

**输入**
```sql
SHOW INDEXES FROM t1;
```

**实际结果** ✅ 显示索引列表

---

### 11.4 DESC

**输入**
```sql
DESC t1;
```

**实际结果** ✅ 显示表结构

---

### 11.5 EXPLAIN

**输入**
```sql
EXPLAIN SELECT * FROM t1 WHERE id = 1;
```

**实际结果** ✅ 返回执行计划

---

### 11.6 ANALYZE TABLE

**输入**
```sql
ANALYZE TABLE t1;
```

**实际结果** ✅ `ANALYZE completed`

---

### 11.7 VACUUM

**输入**
```sql
VACUUM t1;
```

**实际结果** ✅ `VACUUM completed, 0 pages freed`

---

### 11.8 CHECKPOINT

**输入**
```sql
CHECKPOINT;
```

**实际结果** ✅ `CHECKPOINT completed`（checkpoint WAL、LSN 文件和关系页刷盘均成功）

---

## 12. 分区管理

### 12.1 CREATE TABLE ... PARTITION BY RANGE

**输入**
```sql
CREATE TABLE sales (id:int:0:1, amount:int:0) PARTITION BY RANGE(id) (
    PARTITION p_low VALUES LESS THAN (100),
    PARTITION p_high VALUES LESS THAN (200)
);
```

**实际结果** ✅ `Table create succeeded`

---

### 12.2 ATTACH PARTITION

**输入**
```sql
CREATE TABLE p_mid {id:int pk, amount:int:0};
ALTER TABLE sales ATTACH PARTITION p_mid FOR VALUES FROM (100) TO (150);
```

**实际结果** ✅ `Partition attached`

---

### 12.3 DETACH PARTITION

**输入**
```sql
ALTER TABLE sales DETACH PARTITION p_mid;
```

**实际结果** ✅ `Partition detached`

---

## 13. 高级特性

### 13.1 NOTIFY / LISTEN

**输入**
```sql
LISTEN mychannel;
NOTIFY mychannel, 'hello';
```

**实际结果** ✅ `LISTEN mychannel`, `NOTIFY mychannel`

---

### 13.2 行级安全 (RLS)

**输入**
```sql
CREATE TABLE users (id:int:0:1, name:varchar(50):0, role:varchar(20):0);
INSERT INTO users (id, name, role) VALUES (1, 'alice', 'admin');
INSERT INTO users (id, name, role) VALUES (2, 'bob', 'user');
CREATE POLICY p1 ON users FOR SELECT USING (role = 'admin');
ALTER TABLE users ENABLE ROW LEVEL SECURITY;
```

**实际结果** ✅ `Policy created`, `RLS enabled`

运行时回归还验证了：`USING (owner = current_user)` 只返回当前用户行；显式 `TO public` 按 PUBLIC 生效；多个默认 permissive 策略按 OR 组合，`AS RESTRICTIVE` 按 AND 组合；`FOR ALL` 省略 `WITH CHECK` 时继承 `USING`，阻止越权写入；`NOINHERIT` 用户不匹配父角色策略；表 owner、`pg_authid.rolsuper`/`rolbypassrls` 绕过普通 RLS，`FORCE ROW LEVEL SECURITY` 重新执行策略；owner 同步持久化到正式 schema 和 `pg_class.relowner`，`ALTER TABLE ... OWNER TO` 会立即改变 RLS 行为。普通查询、删除以及 `UPDATE ... FROM` 的来源扫描均不再暴露其他用户行；启用 RLS 但没有适用策略时默认返回零行。策略解析/求值失败会安全拒绝该扫描。

---

## 14. 已知问题与限制

### 14.0 TABLESPACE 物理路由

`CREATE TABLE ... TABLESPACE`、`ALTER TABLE ... SET TABLESPACE` 已验证真实关系文件迁移：
heap、FSM/VM、索引、分区和 TOAST 文件位于 `<LOCATION>/<DATABASE>/`，目标目录不存在或
表空间 marker 缺失时拒绝操作，不会回退到默认目录。测试还使用全新 `StorageEngine`
重启读取迁移后的行，覆盖了此前“重启打开空文件”的数据损失风险。

剩余限制：表空间权限/owner、`ALTER TABLESPACE` 完整语义和 PostgreSQL OID/符号链接布局。

### 14.1 ALTER TABLE SET SCHEMA

**当前行为**：命令已由 AST bridge 转发到现有存储实现；当前实现的目标参数仍按数据库级迁移处理，不等价于 PostgreSQL 的 namespace-only 语义。

**级别**：部分实现（语义与 catalog namespace 迁移仍待补齐）

---

## 15. 结论

本次测试覆盖的历史手册场景、137 个独立 C++ 回归测试、PostgreSQL 协议 E2E 和窗口函数 E2E 均通过；分组 Volcano 单元与主 SQL 手工回归也通过。系统在以下方面表现稳定：

- ✅ 基本 CRUD（CREATE/INSERT/SELECT/UPDATE/DELETE/DROP）
- ✅ **POINT 数据类型**与空间运算符（`<<` / `>>` / `<^` / `>^` / `<@`）
- ✅ **INET/CIDR 网络类型**与网络运算符（`<<` / `>>` / `&&`）
- ✅ 索引系统基础路径（B+Tree/Hash/FullText/GIN/BRIN/SP-GiST）；GiST 仍列为缺失
- ✅ 视图与触发器（含 ALTER VIEW RENAME TO / SET SCHEMA，以及简单单表视图多行 `INSTEAD OF` INSERT/UPDATE/DELETE 协议回归）
- ✅ 事务控制（BEGIN/COMMIT/ROLLBACK/SAVEPOINT）
- ✅ 权限管理（GRANT/REVOKE）
- ✅ 分区管理（Range/List/Hash + ATTACH/DETACH）
- ✅ 查询能力（JOIN/UNION/INTERSECT/EXCEPT 含 ALL 语义、基础 GROUP BY/窗口函数/CTE/LATERAL、未关联单列 IN/NOT IN、未关联单表 EXISTS/NOT EXISTS、单列未关联 ANY/ALL、单个未关联标量目标）
- ✅ Volcano 并行 heap scan（page-range workers、确定性 Gather、串行结果等价性）
- ✅ 工具命令（SHOW/EXPLAIN/ANALYZE/VACUUM/CHECKPOINT）
- ✅ INSERT 省略列名 / ALTER RENAME / CREATE TABLE AS SELECT

**未发现阻塞性 bug**。

---

*报告生成时间：2026-08-14*
*测试执行人：自动化测试脚本 + 人工验证*
- Parser 边界回归：`parser_phase1_test` 新增非法 `LIMIT/OFFSET/FETCH`、负数、缺失计数以及省略 FETCH count 的测试；非法计数 fail-closed，省略 count 默认 1。
- Parser 数值选项回归：同一测试新增非法函数 `COST/ROWS`、角色 `CONNECTION LIMIT` 和列统计目标测试，确认解析失败不会产生默认 AST。
- Sequence DDL 边界回归：`sequence_full_test` 新增非法 `CREATE SEQUENCE START`、`ALTER SEQUENCE INCREMENT/CACHE` 测试，确认不会创建或改变序列，合法序列、缓存、重命名、依赖和重启行为保持通过。
- DDL 清理回归：`ddl_bridge_routing_test` 验证 `ALTER ROLE/ALTER USER` 继续由 typed bridge 执行；删除 main.cpp 中不可达的重复角色执行器后路径保持一致。
