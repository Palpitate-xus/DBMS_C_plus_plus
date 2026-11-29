# DBMS C++

用 C++ 编写的关系型数据库。可以在终端里用 SQL 建表、读写数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

## 快速开始

在 Linux 上安装 CMake 3.16 或更新版本、支持 C++17 的编译器、make，以及 zlib 和 ICU 的开发包。在项目根目录运行以下命令。[Ubuntu 和 Debian 的安装命令](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

首次运行时，先准备数据目录和登录账号，再启动数据库。[配置与登录步骤](docs/MANUAL.md#运行)

连上数据库后，可以试试这三条 SQL。最后一条会查出数量至少为 3 的订单，结果只有编号 2，数量为 5。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

[文档目录](docs/README.md) · [与 PostgreSQL 的功能对比](docs/postgresql-comparison.md) · [性能测试报告](docs/performance-report-2026-10-30.md)

## 最近更新

<details>
<summary>分两行写的订单状态，现在能完整保存和读回</summary>

在 `psql` 里把 `'待'` 和 `'发货'` 写在相邻两行，写入后就能读到完整的“待发货”。以前查询可能只返回“待”，插入时还可能报错。

</details>

<details>
<summary>可以暂停记录订单表的改动</summary>

暂停后，新订单仍会保存。恢复记录时可以选择只看新增订单，暂停期间的订单不会出现在这份记录里。

</details>

<details>
<summary>把一批日志编号复制到另一张表更快了</summary>

在有 52 张表的测试库中，一次复制 512 条日志的编号。两轮测试分别从 329 毫秒缩短到 218 毫秒、从 331 毫秒缩短到 235 毫秒。

</details>

[更新详情](CHANGELOG.md) · [历史更新](docs/archive/CHANGELOG.md)
