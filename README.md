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
<summary>按订单编号更新已有订单更快了</summary>

如果整数订单编号上建有唯一索引，导入时可以直接找到已有订单，再核对编号并更新。在 1,024 条记录中更新 16 条，内存盘和磁盘上的两轮测试都更快。

</details>

<details>
<summary>一次导入许多新编号时，减少了重复工作</summary>

导入订单时，即使选择了“遇到重复编号就更新”，也能更快地添加新订单。测试中一次添加 192 个新编号，两轮都更快。遇到错误仍会撤销整批修改。

</details>

<details>
<summary>同步规则多时，写入数据少复制表名</summary>

比如只同步订单表，往商品表写入时也要查看同步规则。现在可以直接读取规则里的表名，省去反复复制。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
