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
<summary>按编号批量导入时，减少重复的撤销准备</summary>

导入时可以跳过已有编号的记录，也可以更新它们。数据库为整批统一准备撤销。如果有一条记录出错，这次导入的改动会一起撤销。

</details>

<details>
<summary>批量写入时，减少处理同步规则的开销</summary>

如果配置了很多规则，把其他表的数据同步到别处，写入当前表时会少做重复的规则整理。每份规则仍会检查。

</details>

<details>
<summary>一批记录遇到重复编号时，更新更省时</summary>

例如导入一批订单时，可以选择更新已有编号的订单。某一笔需要重试时，数据库只处理这次用到的编号和记录。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
