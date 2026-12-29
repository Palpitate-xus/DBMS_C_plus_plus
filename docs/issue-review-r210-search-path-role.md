# R210 · 默认搜索路径和切换角色

`44aca540` 将新连接的默认 `search_path` 改为 `"$user", public`。当存在与当前角色同名且允许使用的模式时，未指定模式的表和函数会优先在其中查找。切换角色后，`SHOW search_path` 仍保留占位符，`current_schema` 会反映实际选择。

## 连接和事务

- 连接启动时先应用 `options`，再应用同名的独立启动参数。执行 `RESET` 时恢复该连接启动时的有效值。
- [会话设置](../src/common/TrackedSessionSettings.h)支持使用 `current_setting` 和 `set_config` 读写搜索路径。事务内的局部设置随事务结束恢复，也能回滚到保存点。
- 视图触发器按解析后的模式和视图名查找。创建触发器时选中的已有函数在切换搜索路径和重启后仍指向同一模式。

## 验证范围

[默认值](../tests/search_path_default_test.cpp)的 99 项检查、[切换角色](../tests/search_path_effective_role_test.cpp)的 96 项检查，以及[启动和重置](../tests/search_path_default_protocol_e2e_test.py)的 625 项协议检查都已通过。另有[事务与保存点对照](../tests/compat/cases/search_path_functions.sql)和[触发器重启测试](../tests/trigger_search_path_protocol_e2e_test.py)。

直接写 SQL 动作和调用普通标量函数的触发器属于本库扩展，测试只在本库执行。PostgreSQL 18.6 对照使用返回 `trigger` 的函数。
