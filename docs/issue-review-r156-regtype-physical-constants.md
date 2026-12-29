# R156 · 查询计划里的类型常量

当用户创建一个也叫 `text` 的类型时，早期版本会把内置类型的显示名当作输入再查一次。即使查询给出了类型编号 25，也可能得到另一个对象。这会影响比较、数组、记录和预备语句的重复执行。

下面的查询应该返回 `true`，即使用户模式排在 `pg_catalog` 前面。

~~~sql
CREATE SCHEMA ref_shadow;
CREATE TYPE ref_shadow.text AS ENUM ('z', 'a');
SET search_path TO ref_shadow, pg_catalog;
SELECT 25::oid::regtype::oid = 25::oid;
RESET search_path;
DROP SCHEMA ref_shadow CASCADE;
~~~

## 修复和验证

- `821f04e8` 在[计算计划常量](../src/expression/prepared_query_execution.cpp)时保存类型、对象编号、空值状态、排序规则、数组边界和嵌套字段。[472 项 C++ 检查](../tests/planned_constant_cells_test.cpp)和 [1,334 项协议检查](../tests/planned_constant_cells_protocol_e2e_test.py)已通过。
- `6e88cfe0` 让 [regtype 输出](../src/expression/regtype_input.h)和 [format_type](../src/catalog/FormatType.h)按相同的可见性规则补全模式名。内置 `time` 和 `timestamp` 会显示完整时区说明。未加引号的 `json` 使用内置类型，加引号后可指向用户定义的同名类型。
- [同名类型对照](../tests/compat/cases/regtype_visibility.sql)覆盖三种搜索路径顺序，包括用户定义的 `oid` 与 `regtype`。它同时检查显示名称、类型编号和相等比较。预备语句只请求结果列描述时也应返回正确的类型编号。

这些验证使用已有的数组类型。自动为用户枚举建立数组类型另有测试范围。
