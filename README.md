# DBMS C++

DBMS C++ 是用 C++ 编写的关系型数据库，支持在终端或通过 PostgreSQL 客户端 `psql` 运行 SQL。

## 快速开始

[在 Linux 上编译](docs/MANUAL.md#编译) → [启动并登录](docs/MANUAL.md#运行) → [创建订单表并查询](docs/MANUAL.md#first-query)

[全部文档](docs/README.md)

## 最近更新

<details>
<summary>清空多张表超时，会提示哪张表被锁住</summary>

比如同时清空书目表和订单表时，另一个连接锁住了订单表。等待超时后，错误消息会指出订单表，两张表里的数据都还在。

</details>

<details>
<summary>同时添加要同步的表，两人的修改都能保留</summary>

一人把退款表加入同步名单，另一人同时加入费用表。以前两人都看到成功提示，名单里却可能少一张表。修复后测试了 100 次，每次两张表都在。

</details>

<details>
<summary>同时修改不同的行，一人撤销不影响另一人保存</summary>

两人各改 12 行，一人撤销，另一人保存。旧版偶尔会在撤销时报错。修复后测试了 400 次，撤销的 12 行都恢复了原值，保存的 12 行都保留了新值。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
