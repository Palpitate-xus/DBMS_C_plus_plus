# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以直接在终端执行 SQL，也可以用 `psql` 连接。

## 快速开始

安装编译依赖后，在项目目录运行以下命令。[编译依赖](docs/PACKAGING.md#编译依赖)

```sh
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
```

[启动并登录](docs/MANUAL.md#运行) · [第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>撤销修改时，减少日志写盘次数</summary>

如果一次修改把记录挪到了新位置，撤销时可以把两处恢复记录一起写到磁盘。

</details>

<details>
<summary>批量添加记录时，减少重复工作</summary>

数据库为整批记录统一准备撤销。如果添加到一半出错，已经添加的记录会一起撤销。

</details>

<details>
<summary>有人在改编号时，想用旧编号要先等</summary>

比如订单正从 10 改为 11，另一笔写入想用 10 时会先等。改号保存后可以使用 10，改号撤销后 10 仍归原来的订单。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
