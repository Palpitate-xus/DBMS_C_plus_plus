# DBMS C++

用 C++ 编写的数据库，支持用 SQL 建表、查询、添加、更新和删除数据。

[安装与快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>读写数据时，检查数据是否损坏更快了</summary>

数据库读取表里的数据、写入修改记录时，检查数据是否损坏所花的时间更少。原有数据库可以直接打开。

</details>

<details>
<summary>连续写入大表更快了</summary>

例如批量添加订单时，数据库会记住哪里已经放不下新记录，下一笔订单可以直接跳过这些位置。

</details>

<details>
<summary>大表清理后，插入和更新更快了</summary>

清理订单表腾出空间后，添加或修改订单时可以优先使用这些空位，少花时间寻找写入位置。

</details>

[完整更新日志](CHANGELOG.md)
