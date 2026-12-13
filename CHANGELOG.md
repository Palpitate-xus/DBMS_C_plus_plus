# 更新日志

<details>
<summary>可以和 PostgreSQL 交换 IP 和 MAC 地址了 · 2026-12-13</summary>

二进制 `COPY` 支持 IPv4、IPv6、网段和 MAC 地址。导入地址数组时会保留下标和空值。

[使用示例](docs/MANUAL.md#copy-binary-network) · [文件互换测试](docs/test-report.md#copy-network-20261213) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-network-20261213)

</details>

<details>
<summary>可以和 PostgreSQL 交换坐标和路径了 · 2026-12-13</summary>

二进制 `COPY` 支持点、线段、多边形等七种几何数据及其数组。导入路径时会保留点的顺序和路径是否闭合。

[使用示例](docs/MANUAL.md#copy-binary-geometry) · [文件互换测试](docs/test-report.md#copy-geometry-20261213) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-geometry-20261213)

</details>

<details>
<summary>整表导出会按当前时区显示时间了 · 2026-12-13</summary>

导出文本或 CSV 时，带时区的时间会按当前连接的时区显示，坐标也会保留括号。本机测试中，导出约 1 MB 的纯文本查询结果，耗时减少了 25.5% 到 31.0%。

[使用示例](docs/MANUAL.md#copy-output) · [导出与读回测试](docs/test-report.md#copy-output-20261213) · [导出耗时](docs/performance-report-2026-10-30.md#copy-output-20261213)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
