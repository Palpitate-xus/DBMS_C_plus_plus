# DBMS C++

用 C++ 编写的关系数据库，支持使用 `psql` 连接并执行 SQL。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>意外重启后仍能管理已保存的函数 · 2026-12-12</summary>

创建、替换、改名或删除函数的事务提交后，意外重启仍会保留这次改动。[查看测试](docs/test-report.md#routine-catalog-recovery-20261212)

</details>

<details>
<summary>创建函数时会检查重复的参数名 · 2026-12-12</summary>

同一个名字不能在函数的参数列表里用两次。参数类型不同的同名函数仍可以共存。[查看测试](docs/test-report.md#routine-parameter-names-20261212)

</details>

<details>
<summary>客户端能正确识别子查询返回的整数 · 2026-12-12</summary>

例如，程序从补货单查到数量后，可以直接把结果当整数读取。[查看测试](docs/test-report.md#scalar-subquery-descriptor-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
