# 此前暂缓的工作已全部恢复

2026-12-26，用户解除所有暂停，要求先根据全量测试结果修复问题，再继续原有的性能优化和 PostgreSQL 兼容工作。

[功能清单](postgresql-18-gap-audit.md#scope-resumed-20261226)中的 15 项已恢复为待验证。它们涉及统一权限检查（`P0-13`）、透明数据加密（`STO-08`）以及安全、认证和权限（`SEC-01` 至 `SEC-13`）。这些项目从首次登记起就处于暂停状态，尚无可沿用的验收结论。

单独记录的暂停也全部解除，包括参数绑定与查询执行、临时视图、枚举数组、`name` 列、数值和时间类型、子查询及恢复相关问题。它们仍归入原有功能项，不重复计数。历史记录中的暂停说明只反映当时的安排。

<details>
<summary>查看 2026-12-26 解除暂停前的记录和证据</summary>

<a id="user-deferred-scope-and-ordinary-incomplete-work"></a>

## User-deferred scope and ordinary incomplete work

The user paused the entire [temporary view module (R310)](issue-review-r310-temp-view-lifecycle.md).
This includes the lifetime of a temporary view and its name conflicts with
temporary sequences. The regression run on 2026-12-12 found this earlier
instruction in the original record. The temporary view patch was reverted,
and the original conflict tests remain enabled.

The user deferred stored `name` and `name[]` columns in
[R214](issue-review-r214-name-column-ddl.md). That deferral includes column
declarations, storage and the archived column tests. Ordinary casts and
client parameter input for the builtin scalar and array use separate paths.

The dedicated [R197 COPY response/interrupt-scope record](issue-review-r197-copy-response-interrupt-scope.md)
also preserves an existing user deferral: “不再继续本项测试或实现，也不将候选计入已接受修复。”
Its COPY response/input interrupt ownership remains unresolved; a generic
continuation does not resume that investigation. Registered regressions that
include partial COPY frames may be retained as unfiltered observations, without
claiming every failure has that same cause or repairing the deferred scope.
This reconciles the existing record rather than creating a new deferral or
deferring all COPY, ordinary sort resources, or all cancellation work. Shared
CPU-sort interrupt helpers and the dedicated R185 record are unchanged by the
ordinary physical-sort budget/spill work.

The later 2026-10-27 instruction is also recorded in the dedicated
[R303 planning](issue-review-r303-prepared-constant-planning-phase.md),
[R304 portal lifecycle](issue-review-r304-bind-portal-lifecycle.md), and
[R305 result-format demand](issue-review-r305-result-format-demand.md) records:
“暂停当前 R303 prepared planning 与关联 portal 模块，包括未提交的 R304 候选和 R305 输出需求问题。”
This index entry reconciles those existing user instructions; it creates no new
deferral and does not change the original273 items. Do not resume retained
custom/generic planning or parameter-frame ownership, failed-Bind portal
lifecycle, or format-2 output/error-demand work on a generic continuation.
Ordinary SQL LIMIT source/projection demand and valid-format SQL runtime error
rows remain separate correctness work; they do not authorize changing the
deferred planning/portal/format policies. Existing unfiltered registered
regression failures can still be retained as observations, without investigating
or repairing the deferred modules.

The user skipped the [R151 enum-array catalog and protocol work](issue-review-r151-enum-array-catalog.md).
Its 103-case protocol fixture includes Describe and Bind using an enum array's
actual catalog identity. A generic continuation leaves that work deferred.

The user also deferred the argument types and grammar of `EXTRACT` and
`date_part`. This includes choosing between the builtin and a quoted or
schema-qualified function with the same name. The recorded integer-returning
`"extract"(integer, timestamp)` case belongs to this work.
[Scope and reference tests](issue-review-r243-temporal-part-input.md)

The [interval input record](issue-review-r238-interval-text-input-context.md)
records the user's pause on the remaining R239–R241 cases. They cover cast
analysis and error timing, CASE result modifiers and NAME parameters.
The user also paused [unconstrained numeric range](issue-review-r271-numeric-runtime-domain-deferred.md)
and [scalar IN / NOT IN subqueries](issue-review-r282-typed-scalar-in.md).
These records do not defer all casts, arrays or ordinary query execution.

On 2026-10-24 the user explicitly said "skip it" while R244 retained Bind-time
planning was active. R244 remains unresolved and user-deferred; its fifteen
phase observations, nine differences and implementation plan remain in
[the R244 record](issue-review-r244-bind-planning.md). The unverified prototype
was archived, its two private builds stopped, and only its own workspace edits
removed. All 3012 pre-existing working-file hashes and the original staging
diff were restored exactly. No R244 production fix is accepted. A generic
continuation does not resume this module or defer other ordinary SQL/storage
correctness work. The original273 ledger and its15 original deferred items
remain unchanged.

On 2026-10-20 the user again said "skip it" while R180 POSITION grammar,
SQL routine identity and native argument conventions were active. R180 is
unresolved and user-deferred. Its complete24 observations and proposed repair
remain in [the R180 record](issue-review-r180-position-call-identity.md).
No R180 production edits, compiled candidate, registered tests or accepted
fix exist. A generic continuation does not resume this investigation. This
does not defer other string functions or change the original273 ledger.

On 2026-10-20 the user explicitly said "skip it" while R177 grouped ordinary
aggregate ORDER/DISTINCT/projection work was active. This investigation remains
unresolved and deferred; its observed failures and isolated unaccepted candidate
are preserved in [the R177 record](issue-review-r177-grouped-aggregate-order.md).
No R177 production fix or registered regression is accepted. A generic continuation
does not resume this module. Independent ordinary SQL correctness remains in
scope, R164 remains unresolved rather than deferred, and the original273 ledger
and its15 original deferred items are unchanged.

The user subsequently also asked to skip the CTAS / background checkpoint investigation. That specific investigation remains unresolved and deferred separately from the original 15 ledger entries; it does not defer all catalog, storage, recovery or ordinary query correctness work. Existing regression observations remain evidence, not a completion claim. Current review findings are recorded in [the review index](review-index.md).

The user also separately deferred R15 (shutdown wake-order). On 2026-10-14 the
user asked to skip the then-current R51 DROP DATABASE/cache-lock contention
investigation and move to the next issue. R51 remains unresolved and deferred;
its observed DATABASE_IN_USE failures are retained. An unfinished diagnostic
fixture is not part of the registered suite. Do not resume this investigation
merely on a generic "continue", and do not broaden it to all DROP, recovery or
cache correctness work. Existing unfiltered registered regression observations
may still be recorded; they do not authorize reopening the deferred investigation.

On 2026-10-14 the user also explicitly asked to skip the then-current R65
mutation execution graph / child-provider lifecycle investigation. It remains
unresolved. The five original diagnostic modes exited 134/134/134/134/139;
the partial implementation still failed its acceptance gate. Its five production
file changes and two new unaccepted native tests were removed from the candidate
tree after preservation under `/tmp/dbms-review-r46.ifu6SWLp/` as
`r65-user-deferred.patch` and `r65-user-deferred-tests/`. Earlier build, assertion,
and stack-trace logs remain there and in
`/tmp/dbms-review-orphan-controls.vQleNfjM/`. These local evidence paths are not
portable release artifacts. No R65 product fix is committed or accepted, and a
generic continuation does not resume this module. Ordinary view replacement and
other independent SQL correctness issues remain in scope. The original273-item
ledger and its15 deferred items are unchanged by this separate investigation.

On 2026-10-15 the user explicitly said "skip it, then continue" while R96's
builtin collation exit-lifetime investigation was active. R96 remains unresolved;
the pure component sanitizer failure is preserved in [its record](issue-review-r96-collation-exit-user-deferred.md).
The 2026-12-12 regression run retained a local fix for a shutdown crash
in `45f14c4e`. It does not establish the cause of R95 or close the separate
sanitizer investigation. Do not resume, rename or bypass this specific
investigation on a generic continuation, and do not broaden the skip to all
collations, types, or ordinary query correctness. The component evidence does
not prove the R95 warning has the same runtime stack. This additional deferral
does not change the original273 ledger or its15 original deferred entries.

On 2026-10-16 the user explicitly said "skip it" while R106's unselected explicit
CAST input-analysis investigation was active. R106 is unresolved and deferred;
its four original observations and full 612-control reference/old-program test
logs remain in [its record](issue-review-r106-coalesce-explicit-input-analysis.md).
There are no R106 product edits or accepted registered tests. The unregistered
test draft is preserved, not committed as an accepted fix. Do not reopen this
specific investigation on a generic continuation or broaden it to all address
types, expressions, input checks, or ordinary SQL correctness. This separate
deferral does not change the original273 ledger or its15 original deferred items.

The original273-item ledger explicitly defers15 items: P0-13 (unified permission
boundaries), STO-08 (TDE), and SEC-01 through SEC-13. These remain
deferred_by_user, unchecked and outside the repair workflow. Do not implement or
claim completion of the deferred security, authentication, ACL/RLS or TDE work.

Ordinary SQL/type/declaration, query execution, storage correctness, recovery and
EXPLAIN requirements are not deferred merely because a test fails or a prior
diagnostic was not pursued. Historical reports calling every CREATE-error,
NAME/enum declaration, TEMP/recovery, trigger or EXPLAIN failure "user-filtered"
overstate the recorded user scope. Those reports preserve real failures, not new
deferred item states or authorization to abandon ordinary functionality.

For an overlapping failure, keep the security/permission aspect deferred and
continue the separable ordinary correctness work. For example, registering
builtin NAME as a routine parameter/result type does not change function ACLs,
SECURITY DEFINER/INVOKER, login roles or authentication. Its declaration error is
still ordinary TYPE/FUNC work, and strict positive tests must remain positive.

Do not delete or loosen failed tests, silently expand the deferred list, or mark
an entire original family complete using narrow repair evidence. The full ledger
remains273 items; existing partial/unverified items require further work.

This clarifies execution scope, not a new completion claim. No push or Actions
activation, and no restart of the15 user-deferred security/TDE requirements.

</details>
