# DBMS C++

一个用 C++ 编写的关系型数据库，支持在终端执行 SQL，也支持用 `psql` 连接。

## 快速开始

[编译](docs/MANUAL.md#编译) · [启动并登录](docs/MANUAL.md#运行) · [建表并查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>同步订单时，可以指定用哪张同名表</summary>

如果两个模式中都有订单表，现在可以写 `east.orders`，只同步这一张。省略模式名时，数据库会按当前连接设置的搜索顺序选表。

</details>

<details>
<summary>修复已结束的事务仍占用编号的问题</summary>

以前，一笔等待确认的事务提交或撤销后，如果旧文件清理失败，新事务就可能用不了同一个编号。现在可以重新使用这个编号。

</details>

<details>
<summary>导入订单时，按编号更新已有订单更快了</summary>

订单编号是整数且建有唯一索引时，数据库能直接找到要更新的订单。在磁盘上的 1,024 条记录中更新 16 条，两轮测试分别从 63.7 毫秒降到 38.1 毫秒、从 58.5 毫秒降到 47.0 毫秒。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
