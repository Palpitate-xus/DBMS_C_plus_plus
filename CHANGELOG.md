# 更新日志

<details>
<summary>可以一次查出连续几个货架的库存了 · 2026-12-25</summary>

`stock[2:3]` 会取出第二、第三个货架的库存。也可以把起点和终点存在表里，每行按自己的范围查询。

修复了排序列写错后仍会写入数据的问题。内外两张表使用同一个别名时，子查询现在会读[内层的表](docs/MANUAL.md#lateral-columns-20261225)。

[查询示例](docs/MANUAL.md#array-slices-20261225) · [测试结果](docs/test-report.md#array-slices-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#array-slices-20261225)

</details>

<details>
<summary>现在可以只改数组里的一项了 · 2026-12-25</summary>

第二个货架的库存变成了 9 件，可以直接写 `SET stock[2] = 9`。盘点多个货架时，也能一次改连续几项。

**升级提醒**　修复了部分新表写不进大数组的问题。旧表如果遇到 `58030`，请先看[旧表处理说明](docs/test-report.md#array-update-20261225)。

[库存示例](docs/MANUAL.md#array-update-20261225) · [更新耗时](docs/performance-report-2026-10-30.md#array-update-20261225)

</details>

<details>
<summary>保存订单时可以逐项检查件数了 · 2026-12-25</summary>

现在能把一笔订单里各商品的件数存进同一列。设置件数必须大于零后，写入 `{4,0}` 会报错，原来的数据保持不变。用二进制文件导入时也会检查每一项。

**升级提醒**　如果旧版触发器调用了 `inventory.change_qty()` 这类带模式名的函数，请核对它是否生效。旧版可能没有保存这次调用，受影响的触发器需要重建。

[订单示例](docs/MANUAL.md#stored-domain-elements-20261225) · [测试结果](docs/test-report.md#stored-domain-elements-20261225) · [读写耗时](docs/performance-report-2026-10-30.md#stored-domain-elements-20261225)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
