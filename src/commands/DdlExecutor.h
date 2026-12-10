// ============================================================================
// DDL AST Executor — Phase 4 Wave 0.3
//
// 将 Parser 产出的 DDL AST 直接驱动 StorageEngine，逐步替代 main.cpp 中基于
// 字符串前缀的 DDL 分发。当前覆盖核心 DDL：
//   - CREATE / DROP DATABASE
//   - CREATE / DROP SCHEMA
//   - CREATE / DROP TABLE
//   - CREATE / DROP INDEX
//   - CREATE / DROP SEQUENCE
//   - CREATE / DROP DOMAIN
//   - CREATE / DROP TYPE (composite)
//   - CREATE / ALTER / DROP ROLE, USER, GROUP
//   - COMMENT ON TABLE / COLUMN
//
// 未覆盖命令由 main.cpp 显式回退到尚未迁移的路径；本 executor 自身不会
// 把解析失败或未识别的语句伪装成成功。
// ============================================================================

#pragma once

#include "parser/ast.h"
#include "commands/TableManage.h"
#include "commands/DdlTransaction.h"
#include "Session.h"
#include <string>

namespace dbms {

class DdlExecutor {
public:
    DdlExecutor() = default;

    // 执行已解析的 DDL AST。返回值语义与 main.cpp::execute() 一致：
    //   false = 成功，true = 错误。
    bool execute(const StmtPtr& stmt, Session& s);

    // 便捷入口：解析并执行 SQL。
    bool executeSql(const std::string& sql, Session& s);
    bool executeReindexIndex(const std::string& spelling, Session& s);

private:
    bool executeCreateTable(const CreateTableStmt* stmt, Session& s);
    bool executeDropTable(const DropStmt* stmt, Session& s);
    bool executeCreateIndex(const CreateIndexStmt* stmt, Session& s);
    bool executeDropIndex(const DropStmt* stmt, Session& s);
    bool executeCreateSequence(const CreateObjectStmt* stmt, Session& s);
    bool executeAlterSequence(const AlterObjectStmt* stmt, Session& s);
    bool executeDropSequence(const DropStmt* stmt, Session& s);
    bool executeCreateDomain(const CreateObjectStmt* stmt, Session& s);
    bool executeDropDomain(const DropStmt* stmt, Session& s);
    bool executeCreateCollation(const CreateObjectStmt* stmt, Session& s);
    bool executeDropCollation(const DropStmt* stmt, Session& s);
    bool executeCreateType(const CreateObjectStmt* stmt, Session& s);
    bool executeDropType(const DropStmt* stmt, Session& s);
    bool executeCreateView(const CreateViewStmt* stmt, Session& s);
    bool executeAlterView(const AlterObjectStmt* stmt, Session& s);
    bool executeDropView(const DropStmt* stmt, Session& s);
    bool executeCreateTrigger(const CreateTriggerStmt* stmt, Session& s);
    bool executeDropTrigger(const DropStmt* stmt, Session& s);
    bool executeCreateFunction(const CreateFunctionStmt* stmt, Session& s);
    bool executeDropFunction(const DropStmt* stmt, Session& s);
    bool executeAlterFunction(const AlterObjectStmt* stmt,Session& session);
    bool executeCreateProcedure(const CreateFunctionStmt* stmt, Session& s);
    bool executeDropProcedure(const DropStmt* stmt, Session& s);
    bool executeDropRoutine(const DropStmt* stmt, Session& s);
    bool executeCreatePolicy(const CreatePolicyStmt* stmt, Session& s);
    bool executeCreateMaterializedView(const CreateViewStmt* stmt, Session& s);
    bool executeRefreshMaterializedView(
        const RefreshMaterializedViewStmt* stmt, Session& s);
    bool executeDropMaterializedView(const DropStmt* stmt, Session& s);
    bool executeCreateDatabase(const CreateDatabaseStmt* stmt, Session& s);
    bool executeDropDatabase(const DropStmt* stmt, Session& s);
    bool executeCreateSchema(const CreateObjectStmt* stmt, Session& s);
    bool executeAlterSchema(const AlterObjectStmt* stmt, Session& s);
    bool executeCreateRole(const CreateRoleStmt* stmt, Session& s);
    bool executeAlterRole(const AlterObjectStmt* stmt, Session& s);
    bool executeAlterDefaultPrivileges(const AlterDefaultPrivilegesStmt* stmt, Session& s);
    bool executeTruncate(const TruncateStmt* stmt, Session& s);
    bool executeDropRole(const DropStmt* stmt, Session& s);
    bool executeDropSchema(const DropStmt* stmt, Session& s);
    bool executeComment(const CommentStmt* stmt, Session& s);
    bool executeAlterTable(const AlterTableStmt* stmt, Session& s);

    // 辅助：AST -> StorageEngine 结构转换
    // Convert a typed AST column definition without semantic fallback.  The
    // caller must reject the statement when conversion fails; silently
    // changing an unknown type into varchar would corrupt the schema contract.
    static bool columnDefToColumn(const ColumnDef& cd, const std::string& dbname,
                                  Column& out, std::string& error,
                                  const std::string& compatibilityMode = "postgresql18");
    static ForeignKey tableConstraintToForeignKey(const TableConstraint& tc);

    // 事务隐式提交（PG 语义；后续 Wave 5 移除）。返回 false 表示
    // WAL/CLOG/fsync、延迟约束或 SSI 等提交失败，调用方必须停止 DDL。
    static bool checkDatabaseCommandOutsideTransaction(Session& s);
};

// DDL AST bridge 入口。由 main.cpp::execute() 在字符串分发前调用。
//   - handled 出参：true 表示 sql 属于 bridge 覆盖的 DDL 类型，并已执行或明确报错。
//   - 返回值：false=成功，true=错误（与 main.cpp::execute() 一致）。
//   - CTAS (CREATE TABLE ... AS SELECT ...) 由当前 AST executor 处理。
bool tryDdlBridge(const std::string& sql, dbms::SqlCommand parsedCmd,
                  Session& s, bool& handled,
                  const std::string& rawSql = {});

void validateArrayDomainDefaultLiteral(const std::string& database,
    const std::string& baseType, const std::string& definition);

} // namespace dbms
