# DBMS C++

这是一个用 C++ 编写的关系型数据库。你可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以按日志位置查记录</summary>

查找位置 `0/F` 时，写成小写或补了前导零的记录也能找到。也可以查某个位置之前或之后的记录。

</details>

<details>
<summary>可以按日志写入的先后顺序排序</summary>

按日志位置排序时，数据库会把 `0/F` 排在 `0/10` 前面。同一位置即使写法不同，也会排在一起。

</details>

<details>
<summary>自己写的 SQL 函数也能处理日志位置</summary>

例如，可以写个函数，传入上次记下的位置，算出这段时间写了多少日志。函数也可以把当前的位置返回，供下次比较。

</details>

[完整更新日志](CHANGELOG.md)
