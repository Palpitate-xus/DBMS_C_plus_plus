# DBMS C++

DBMS C++ 是一个关系型数据库。你可以直接在终端运行 SQL，也可以用 PostgreSQL 客户端 `psql` 连接它。

## 快速开始

在 Linux 上[编译数据库](docs/MANUAL.md#编译)，[启动并登录](docs/MANUAL.md#运行)，然后[创建一张订单表并查询](docs/MANUAL.md#first-query)。[全部文档](docs/README.md)

## 最近更新

<details>
<summary>两人同时把不同的表加入同步名单，两张表都能保存</summary>

一人加退款表，另一人加费用表。以前即使两人都收到成功提示，名单里也可能少一张表。修复后重复测试了 100 次，每次两张表都在。

</details>

<details>
<summary>两人修改同一张表里的不同行时，可以分别撤销和保存</summary>

一人改前 12 行，另一人改后 12 行。前者撤销、后者保存时，旧版在 400 次测试中报错 4 次。修复后 400 次的结果都正确，期间重启 133 次后也核对了数据。

</details>

<details>
<summary>一次选 32 张表来同步，设置用时约减半</summary>

在内存盘上一次选好东区的 32 张表，两轮测试中，保存这份名单分别用了 4.9 和 5.3 毫秒。旧版分别用了 11.5 和 11.7 毫秒。

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
