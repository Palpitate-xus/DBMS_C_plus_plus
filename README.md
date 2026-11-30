# DBMS C++

一个用 C++ 编写的关系型数据库，支持在终端执行 SQL，也支持用 `psql` 连接。

## 快速开始

[编译](docs/MANUAL.md#编译) · [启动并登录](docs/MANUAL.md#运行) · [建表并查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>两张表同名时，可以指定同步哪一张</summary>

如果东区和西区都有一张叫 `orders` 的表，可以写 `east.orders` 来同步东区的订单。只写 `orders` 时，数据库会按当前连接的搜索顺序选表。

</details>

<details>
<summary>事务结束后，可以再次使用同一个名字</summary>

用 `PREPARE TRANSACTION` 给一笔事务起名后，这个名字会一直保留到提交或撤销。以前，清理旧文件失败会让名字一直被占用。现在下一笔事务可以继续用它。

</details>

<details>
<summary>按订单编号批量更新更快了</summary>

订单编号是整数并且有唯一索引时，数据库能更快地找到已有订单。在磁盘上的 1,024 条订单中更新 16 条，两轮用时分别从 63.7 毫秒降到 38.1 毫秒、从 58.5 毫秒降到 47.0 毫秒。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
