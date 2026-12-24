# 更新日志

<details>
<summary>多列共用同一条规则时，批量导入更快了 · 2026-12-24</summary>

用 `COPY` 导入带自定义域的表时，同一条检查规则只需解析一次。每个值仍会单独检查。

[性能测试](docs/performance-report-2026-10-30.md#domain-syntax-20261224) · [约束和回滚测试](docs/test-report.md#domain-syntax-20261224)

</details>

<details>
<summary>二进制导入也会检查自定义域的规则了 · 2026-12-15</summary>

例如，库存数量必须大于零。把这条规则定义成域后，用二进制 `COPY` 导入负数时，系统会撤销整批写入。

[使用示例](docs/MANUAL.md#copy-binary-domain) · [约束与恢复测试](docs/test-report.md#copy-domain-20261215) · [写入耗时](docs/performance-report-2026-10-30.md#copy-domain-20261215)

</details>

<details>
<summary>可以和 PostgreSQL 交换 IP 和 MAC 地址了 · 2026-12-13</summary>

二进制 `COPY` 支持 IPv4、IPv6、网段和 MAC 地址。导入地址数组时会保留下标和空值。

[使用示例](docs/MANUAL.md#copy-binary-network) · [文件互换测试](docs/test-report.md#copy-network-20261213) · [导入导出耗时](docs/performance-report-2026-10-30.md#copy-network-20261213)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
