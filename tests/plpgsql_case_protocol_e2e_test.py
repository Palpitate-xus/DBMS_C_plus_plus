#!/usr/bin/env python3
"""PL/pgSQL CASE statements, branch effects and rollback over both protocols."""
from compat.numeric_type_review import Review
from plpgsql_for_shadow_protocol_e2e_test import check_do
from session_setting_functions_protocol_e2e_test import Wire


def setup(wire):
    wire.command("CREATE TABLE case_log(id integer PRIMARY KEY)", "CREATE TABLE")
    wire.command("CREATE SEQUENCE case_selector", "CREATE SEQUENCE")
    wire.command("CREATE SEQUENCE case_candidate", "CREATE SEQUENCE")
    wire.command("""CREATE FUNCTION choose_number(n bigint) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE a int = 10; b int = 1;
        BEGIN
            CASE n
                WHEN 1 -- comment before THEN
                    THEN RETURN 'one';
                WHEN 2, /* , THEN */ 3, 4 + 4 THEN RETURN 'list';
                WHEN a THEN RETURN 'ten';
                WHEN a + b, a + b + 1 THEN RETURN 'computed';
                WHEN NULL THEN RETURN 'unreachable';
            END CASE;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION choose_text(v text) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE "when" text = 'then, when'; picked text := 'empty';
        BEGIN
            CASE v
                WHEN '1' THEN picked := 'one';
                WHEN '001', 'null' THEN picked := 'text';
                WHEN "when" THEN picked := 'quoted';
                WHEN NULL THEN picked := 'unreachable';
                ELSE
            END CASE;
            RETURN picked;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION choose_condition(n int) RETURNS text LANGUAGE plpgsql AS $$
        BEGIN
            CASE
                WHEN n < 0 THEN RETURN 'negative';
                WHEN n IS NULL THEN RETURN 'null';
                WHEN n = 0 THEN RETURN 'zero';
                WHEN n > 0 THEN RETURN 'positive';
                WHEN 1 / n = 0 THEN RETURN 'unreachable';
                ELSE RAISE EXCEPTION 'unexpected fallthrough';
            END CASE;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION choose_loop() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            <<batch>>
            FOR i IN 1..5 LOOP
                FOR j IN 1..2 LOOP
                    CASE i
                        WHEN 2 THEN CONTINUE batch;
                        WHEN 4 THEN EXIT batch;
                        ELSE
                            CASE
                                WHEN j = 2 THEN CONTINUE;
                                ELSE trace := trace || i || j;
                            END CASE;
                    END CASE;
                    trace := trace || '+';
                END LOOP;
                trace := trace || '/';
            END LOOP batch;
            RETURN trace;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION choose_effects() RETURNS text LANGUAGE plpgsql AS $$
        BEGIN
            CASE nextval('case_selector')
                WHEN -nextval('case_candidate') THEN RETURN 'unexpected';
                WHEN currval('case_selector'), nextval('case_candidate') THEN
                    RETURN 'matched';
                WHEN nextval('case_candidate') THEN RETURN 'unreachable';
            END CASE;
        END $$""", "CREATE FUNCTION")


def check_choices(wire):
    for number, expected in ((1, "one"), (2, "list"), (3, "list"), (8, "list"),
                             (10, "ten"), (11, "computed"), (12, "computed")):
        wire.value(f"choose_number({number})", expected)
    for argument in ("5", "NULL"):
        wire.query(f"SELECT choose_number({argument})", state="20000", tag=None)
    for argument, expected in (("'1'", "one"), ("'001'", "text"), ("'null'", "text"),
                               ("'then, when'", "quoted"), ("NULL", "empty"), ("'x'", "empty")):
        wire.value(f"choose_text({argument})", expected)
    for argument, expected in (("-2", "negative"), ("NULL", "null"), ("0", "zero"), ("1", "positive")):
        wire.value(f"choose_condition({argument})", expected)
    wire.value("choose_loop()", "11+/31+/")
    check_do(wire, "CASE WHEN NULL THEN NULL; END CASE;", state="20000")
    check_do(wire, "CASE WHEN 2 THEN NULL; ELSE NULL; END CASE;", state="22P02")
    check_do(wire, "CASE WHEN true THEN ELSE RAISE EXCEPTION 'unexpected'; END CASE;")
    check_do(wire, "PERFORM 1 WHERE false; CASE WHEN false THEN NULL; ELSE END CASE; "
             "IF FOUND THEN RAISE EXCEPTION 'FOUND changed'; END IF;")


def check_effects(wire, iteration):
    # A scalar WHEN list evaluates both volatile members of its array even
    # if the first matches. A later WHEN clause must never take a number.
    wire.value("choose_effects()", "matched")
    wire.query("SELECT currval('case_selector'), currval('case_candidate')",
               rows=[(str(iteration), str(3 * iteration - 1))],
               fields=[("currval", 20), ("currval", 20)])
    check_do(wire, """CASE
        WHEN nextval('case_candidate') > 0 THEN NULL;
        WHEN nextval('case_candidate') > 0 THEN RAISE EXCEPTION 'unreachable';
    END CASE;""")
    wire.query("SELECT currval('case_candidate')", rows=[(str(3 * iteration),)], fields=[("currval", 20)])


def check_syntax(wire):
    check_do(wire, "CASE WHEN 1-1 THEN RAISE EXCEPTION 'wrong'; WHEN 2-1 THEN NULL; END CASE;")
    check_do(wire, "CASE n FROM (VALUES (1)) t(n) WHEN 1 THEN NULL; END CASE;")
    for selector, candidates in (
        ("1::smallint", "'32768', 1::integer"),
        ("1", "'1.0', 1::numeric"),
        ("1", "(SELECT 2 UNION ALL SELECT 1)"),
        ("ROW(1,2)", "ROW(1,2)"),
        ("ARRAY[1,2]", "ARRAY[1], ARRAY[1,2]"),
        ("3", "(SELECT 1) + (2)"),
    ):
        check_do(wire, f"CASE {selector} WHEN {candidates} THEN NULL; END CASE;")
    check_do(wire, "CASE 1 WHEN 1, true THEN NULL; END CASE;", state="42883")
    for body in (
        "CASE ELSE NULL; END CASE;",
        "CASE SELECT 1 WHEN 1 THEN NULL; END CASE;",
        "CASE 1 WHEN SELECT 1 THEN NULL; END CASE;",
        "CASE 1,2 WHEN (1,2) THEN NULL; END CASE;",
        "CASE WHEN true THEN NULL; WHEN false WHEN true THEN NULL; END CASE;",
        "IF false THEN CASE 1 WHEN 1 WHEN 1 THEN NULL; END CASE; END IF;",
        "CASE 1 WHEN THEN NULL; END CASE;",
        "CASE WHEN /* missing condition */ THEN NULL; END CASE;",
        "CASE 1 WHEN 1, THEN NULL; END CASE;",
        "CASE 1 WHEN ,1 THEN NULL; END CASE;",
        "CASE WHEN true THEN NULL; WHEN 1 + THEN NULL; END CASE;",
        "CASE 1 WHEN 1 THEN NULL; WHEN (1 1) THEN NULL; END CASE;",
        "CASE WHEN true THEN NULL; ELSE NULL; ELSE NULL; END CASE;",
        "CASE WHEN true THEN NULL; WHEN THEN NULL; END CASE;",
        "CASE WHEN true THEN NULL; END IF;",
        "CASE WHEN true THEN NULL; END CASE",
        "IF false THEN CASE WHEN true; THEN NULL; END CASE; END IF;",
    ):
        check_do(wire, body, state="42601")


def check_do_options(wire):
    # The inner dollar string must survive decoding the outer DO token.
    # No ELSE means that a changed selector would raise case_not_found.
    quoted = "$Tag$ BEGIN CASE $$O'Brien$$ WHEN 'O''Brien' THEN NULL; END CASE; END $Tag$"
    plain = "$$ BEGIN NULL; END $$"
    for clause in (
        quoted,
        "LANGUAGE plpgsql " + quoted,
        quoted + " LANGUAGE plpgsql",
        "LANGUAGE PLPGSQL " + plain,
        plain + ' LANGUAGE "plpgsql"',
        plain + " LANGUAGE 'plpgsql'",
        "LANGUAGE 'plpgsql' " + plain,
        "LANGUAGE 'plpgsql' 'BEGIN NULL; END'",
        "'BEGIN CASE ''$$'' WHEN ''$$'' THEN NULL; END CASE; END'",
        "/* $$ */ " + plain,
    ):
        wire.command("DO " + clause, "DO")
    wire.query("SELECT 'plpgsql' 'invalid'", state="42601", tag=None)
    for clause, state in (
        ("LANGUAGE plpgsql " + plain + " LANGUAGE plpgsql", "42601"),
        (plain + " " + plain, "42601"),
        ("LANGUAGE 'plpgsql' " + plain + " " + plain, "42601"),
        (plain + " invalid", "42601"),
        (plain + " LANGUAGE", "42601"),
        ("LANGUAGE plpgsql", "42601"),
        (plain + " LANGUAGE missing_language", "42704"),
        (plain + ' LANGUAGE "PlPgSql"', "42704"),
        (plain + " LANGUAGE sql", "0A000"),
    ):
        wire.query("DO " + clause, state=state, tag=None)


def check_writes(wire, key):
    query = "SELECT id FROM case_log ORDER BY id"
    wire.command("BEGIN", "BEGIN", b"T")
    check_do(wire, f"""CASE {key}
        WHEN 1, 2 THEN INSERT INTO case_log VALUES ({key});
        ELSE INSERT INTO case_log VALUES (50);
    END CASE;
    CASE WHEN FOUND THEN NULL; ELSE RAISE EXCEPTION 'missing insert'; END CASE;""", ready=b"T")
    wire.command("SAVEPOINT before_case", "SAVEPOINT", b"T")
    check_do(wire, """INSERT INTO case_log VALUES (60);
        CASE 0 WHEN 1 THEN INSERT INTO case_log VALUES (61); END CASE;""", state="20000", ready=b"E")
    wire.command("ROLLBACK TO SAVEPOINT before_case", "ROLLBACK", b"T")
    rows = [(str(n),) for n in range(1, key + 1)]
    wire.query(query, rows=rows, tag=f"SELECT {key}", ready=b"T")
    wire.command("COMMIT", "COMMIT")
    check_do(wire, """CASE WHEN true THEN
        INSERT INTO case_log VALUES (70);
        CASE WHEN 1 / 0 = 0 THEN NULL; END CASE;
    END CASE;""", state="22012")
    wire.query(query, rows=rows, tag=f"SELECT {key}")


def main():
    review = Review("plpgsql_case")
    try:
        setup(Wire(review.client, review.sock))
        for iteration, extended in enumerate((False, True), start=1):
            wire = Wire(review.client, review.sock, extended)
            check_choices(wire)
            check_effects(wire, iteration)
            check_syntax(wire)
            check_do_options(wire)
            check_writes(wire, iteration)
        if review.server:
            wire.command("BEGIN", "BEGIN", b"T")
            check_do(wire, "CASE WHEN true THEN INSERT INTO case_log VALUES (99); END CASE;", ready=b"T")
            wire.query("SELECT id FROM case_log ORDER BY id", rows=[("1",), ("2",), ("99",)],
                       tag="SELECT 3", ready=b"T")
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            wire = Wire(review.client, review.sock, True)
            wire.query("SELECT id FROM case_log ORDER BY id", rows=[("1",), ("2",)], tag="SELECT 2")
            check_choices(wire)
        print("PL/pgSQL CASE statement checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
