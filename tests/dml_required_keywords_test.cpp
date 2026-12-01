#include "parser/parser.h"
#include <cassert>
#include <iostream>
#include <vector>

int main() {
    dbms::SQLParser parser;
    const std::vector<std::string> valid{
        "INSERT INTO t VALUES(1)", "insert /* note */ into t(id) values($1)",
        "INSERT INTO t DEFAULT VALUES", "INSERT INTO public.\"into\" SELECT 1",
        "DELETE FROM t WHERE id=1 RETURNING id",
        "DELETE FROM ONLY t AS d WHERE d.id=1 RETURNING d.id",
        "delete /* note */ from \"from\" RETURNING *",
        "DELETE FROM t USING u WHERE t.id=u.id"};
    const std::vector<std::string> invalid{
        "INSERT t VALUES(1)", "insert /* note */ t(id) values($1)",
        "INSERT t DEFAULT VALUES", "INSERT public.t SELECT 1",
        "INSERT \"into\" VALUES(1)", "DELETE t WHERE id=1 RETURNING id",
        "DELETE ONLY t AS d WHERE d.id=1 RETURNING d.id",
        "delete /* note */ t RETURNING id", "DELETE \"from\" WHERE id=1",
        "DELETE t USING u WHERE t.id=u.id",
        "UPDATE ONLY (t SET id=1", "UPDATE ONLY t * SET id=1",
        "UPDATE t * * SET id=1", "DELETE FROM ONLY (t WHERE id=1",
        "DELETE FROM ONLY (t) * WHERE id=1", "DELETE FROM t * * WHERE id=1"};
    struct TargetCase {
        std::string sql, table, alias;
        bool only;
    };
    const std::vector<TargetCase> targets{
        {"UPDATE ONLY (sales.\"east.orders\") AS o SET qty=1", "sales.\"east.orders\"", "o", true},
        {"UPDATE sales.\"east.orders\" * o SET qty=1", "sales.\"east.orders\"", "o", false},
        {"UPDATE \"only\" SET qty=1", "\"only\"", "", false},
        {"DELETE FROM ONLY (sales.\"east.orders\") AS o WHERE o.qty=1", "sales.\"east.orders\"", "o", true},
        {"DELETE FROM sales.\"east.orders\" * o WHERE o.qty=1", "sales.\"east.orders\"", "o", false},
        {"DELETE FROM \"only\" RETURNING *", "\"only\"", "", false},
    };
    for (bool binding : {false, true}) {
        for (const auto& sql : valid) {
            const auto parsed = binding ? parser.parseForBinding(sql) : parser.parse(sql);
            assert(parsed.isValid());
        }
        for (const auto& sql : invalid) {
            const auto parsed = binding ? parser.parseForBinding(sql) : parser.parse(sql);
            std::cout << "REQUIRED_KEYWORD " << binding << ' ' << sql
                      << " valid=" << parsed.isValid() << " state=" << parsed.sqlState << std::endl;
            assert(!parsed.isValid() && parsed.sqlState == "42601");
        }
        for (const auto& test : targets) {
            const auto parsed = binding ? parser.parseForBinding(test.sql) : parser.parse(test.sql);
            assert(parsed.isValid());
            if (const auto* update = dynamic_cast<const dbms::UpdateStmt*>(parsed.stmt.get())) {
                assert(update->tableName == test.table && update->alias == test.alias && update->only == test.only);
            } else {
                const auto* remove = dynamic_cast<const dbms::DeleteStmt*>(parsed.stmt.get());
                assert(remove && remove->tableName == test.table && remove->alias == test.alias && remove->only == test.only);
            }
        }
    }
    std::cout << "[DML REQUIRED KEYWORDS] all " << 2 * (valid.size() + invalid.size() + targets.size())
              << " parser controls passed\n";
}
