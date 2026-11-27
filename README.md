# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装和上手](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>批量合并时，按编号找记录</summary>

例如按商品编号更新库存时，数据库可以先找出编号相同的记录，再检查其他条件，省去逐条比较。

</details>

<details>
<summary>合并数据时，可以直接写出来源记录</summary>

例如收到两笔库存变动，可以把商品编号和新数量直接写进一条 MERGE 命令，用它更新已有商品并添加新商品。

</details>

<details>
<summary>批量写入时，少重复读取表结构</summary>

一次导入多笔订单时，数据库可以沿用已经读取的列定义。每行仍按表的规则填入默认值并检查数据。

</details>

[查看更新日志](CHANGELOG.md)
