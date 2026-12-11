# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、保存和查询数据，也可以用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以给清单里的每一项增删字段 · 2026-12-11</summary>

比如给每个包裹加一个重量。旧包裹的重量留空，其他内容不变。删掉备注后再加一个同名备注，也不会带回旧值。

</details>

<details>
<summary>只查清单里的一项，不再整理其他项 · 2026-12-11</summary>

如果清单各项的字段定义没有改过，只取第一个包裹时，数据库会检查清单格式，但不会逐项整理其他包裹的信息。

</details>

<details>
<summary>整数清单可以改成存更大的数 · 2026-12-11</summary>

改完后，原来的数字、顺序和空项都保留。如果改回去时有数字放不下，这次修改会被拒绝，原数据不变。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
