# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>批量导入商品时，可以自动记录这一批写入了多少行 · 2026-12-24</summary>

现在可以给普通表设置触发器，在每次导入结束时写一条记录。即使客户端分多次发送数据，也只记一次。导入失败时，商品和记录会一起撤销。

[使用示例](docs/MANUAL.md#copy-triggers-20261224) · [测试结果](docs/test-report.md#copy-triggers-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-triggers-20261224)

</details>

<details>
<summary>可以直接读写 Shift JIS、Big5 和韩文 CSV 文件了 · 2026-12-24</summary>

例如，收到用 Shift JIS 保存的日文商品表时，在导入语句中加上 `ENCODING 'SJIS'` 就能读取。也可以把它另存为 UTF-8。

[使用示例](docs/MANUAL.md#copy-east-asia-20261224) · [测试结果](docs/test-report.md#copy-east-asia-20261224) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-east-asia-20261224)

</details>

<details>
<summary>向客户端导出很多短行时，数据库会把多行一起发送 · 2026-12-24</summary>

本机测试中，导出 4,096 行商品代码（每行两个字母）时，服务器只需写入 4 次就能发完这些行，原来需要 4,096 次。原来的导出语句和逐行读取方式都可以继续用。

[用法](docs/MANUAL.md#copy-batch) · [测试结果](docs/test-report.md#copy-send-20261224) · [导出耗时](docs/performance-report-2026-10-30.md#copy-send-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
