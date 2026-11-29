# 更新日志

<details>
<summary>一次导出上千条 IP 地址记录更快了</summary>

在本机按编号导出 1,120 条地址记录，两轮测试中，客户端收齐结果的时间都从约 29 毫秒缩短到约 18 毫秒。

2026-11-29 · [查询示例](docs/MANUAL.md#receive-query-rows) · [测试结果](docs/test-report.md#data-row-delivery-20261129) · [性能报告](docs/performance-report-2026-10-30.md#data-row-cost-20261129)

</details>

<details>
<summary>导出 IP 地址时，可以指定用数据库自带的转换函数</summary>

现在写 `text(address)` 就能把地址导出为 `192.0.2.7/32` 这样的文字。如果项目里也有自己写的 `text` 函数，写 `pg_catalog.text(address)` 就能明确选用数据库自带的版本。

2026-11-29 · [查询示例](docs/MANUAL.md#text-function-address) · [测试结果](docs/test-report.md#text-function-address-20261129) · [性能报告](docs/performance-report-2026-10-30.md#text-function-cost-20261129)

</details>

<details>
<summary>IP 地址转成文字后，末尾的 /32 和 /128 也会显示</summary>

例如，直接查询会看到 `192.0.2.7`，用 `address::text` 导出会得到 `192.0.2.7/32`。IPv6 主机地址会带上 `/128`。如果保存的是 `192.0.2.7/24`，导出时也会保留 `/24`。

2026-11-29 · [查询示例](docs/MANUAL.md#network-address-text) · [测试结果](docs/test-report.md#network-address-text-20261129) · [性能报告](docs/performance-report-2026-10-30.md#network-address-text-cost-20261129)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
