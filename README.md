# DBMS C++

一个用 C++ 编写的关系型数据库，支持在终端执行 SQL，也支持用 `psql` 连接。

## 快速开始

装好[编译工具](docs/PACKAGING.md#编译依赖)后，在项目目录编译。

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

按说明[启动并登录](docs/MANUAL.md#运行)，执行下面的查询会得到 `42`。

```sql
SELECT 6 * 7;
```

[建表并查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md) · [更新日志](CHANGELOG.md)

## 最近更新

<details>
<summary>修复已结束的事务仍占用编号的问题</summary>

以前，一笔等待确认的事务提交或撤销后，如果旧文件清理失败，新事务就可能用不了同一个编号。现在可以重新使用这个编号。

</details>

<details>
<summary>导入订单时，按编号更新已有订单更快了</summary>

订单编号是整数且建有唯一索引时，数据库能直接找到要更新的订单。在磁盘上的 1,024 条记录中更新 16 条，两轮测试分别从 63.7 毫秒降到 38.1 毫秒、从 58.5 毫秒降到 47.0 毫秒。

</details>

<details>
<summary>一次导入多笔新订单更快了</summary>

导入订单时可以选择“编号重复就更新”。在内存盘上用这个选项导入 192 笔全新订单，两轮测试分别从 134 毫秒降到 115 毫秒、从 236 毫秒降到 146 毫秒。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
