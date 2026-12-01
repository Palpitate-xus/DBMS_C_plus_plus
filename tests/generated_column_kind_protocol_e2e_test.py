"""Check when a generated value is computed and which types DDL accepts."""
from session_setting_functions_protocol_e2e_test import Wire, runner
import socket
import sys


def check(client, sock):
    wire = Wire(client, sock)
    wire.command("BEGIN", "BEGIN", b"T")

    def command(sql, tag):
        wire.command(sql, tag, b"T")

    def error(sql, state):
        command("SAVEPOINT expected_error", "SAVEPOINT")
        wire.query(sql, tag=None, state=state, ready=b"E")
        wire.command("ROLLBACK TO expected_error", "ROLLBACK", b"T")
        command("RELEASE expected_error", "RELEASE")

    def rows(sql, fields, expected, state=b"T"):
        for fmt in (None, 0, 1):
            if fmt is None:
                messages = wire.send_statements(sql)
            else:
                messages = wire.exchange(wire.parse(sql) + wire.bind(result_format=fmt) +
                                         wire.describe_portal() + wire.execute() + wire.packet(b"S"))
            assert [(f[0].decode(), f[3], f[6]) for f in client.row_description_fields(messages)] == [
                (name, oid, fmt or 0) for name, oid in fields], (sql, messages)
            encoded = [[None if v is None else
                        v.to_bytes(4, 'big', signed=True) if oid == 23 and fmt == 1 else str(v).encode()
                        for (_, oid), v in zip(fields, row)] for row in expected]
            assert client.data_row_values(messages) == encoded, (sql, messages)
            assert messages[-2:] == [(b"C", f"SELECT {len(expected)}\0".encode()), (b"Z", state)]

    command("CREATE TABLE gen_parent(id int, units int, "
            "amount int GENERATED ALWAYS AS (units+10) VIRTUAL)", "CREATE TABLE")
    command("CREATE TABLE gen_child(amount int GENERATED ALWAYS AS (units+20) VIRTUAL, "
            "units int, id int)", "CREATE TABLE")
    command("ALTER TABLE gen_child INHERIT gen_parent", "ALTER TABLE")
    command("INSERT INTO gen_parent(id,units) VALUES(1,7)", "INSERT 0 1")
    command("INSERT INTO gen_child(id,units) VALUES(2,8),(3,NULL)", "INSERT 0 2")
    output = [('id', 23), ('amount', 23)]
    rows("SELECT id,amount FROM gen_parent ORDER BY id", output, [(1,17), (2,18), (3,None)])
    rows("SELECT id,amount FROM gen_child ORDER BY id", output, [(2,28), (3,None)])
    rows("SELECT id,amount FROM ONLY gen_parent", output, [(1,17)])
    rows("SELECT id,amount FROM gen_parent WHERE amount=18", output, [(2,18)])

    command("CREATE DOMAIN gen_test_hours AS integer", "CREATE DOMAIN")
    command("CREATE TABLE gen_test_hours_log (id int, hours int, "
            "rate int GENERATED ALWAYS AS (60/hours), "
            "minutes int GENERATED ALWAYS AS (hours*60) STORED)", "CREATE TABLE")
    command("INSERT INTO gen_test_hours_log(id,hours) VALUES(1,0),(2,3)", "INSERT 0 2")
    command("ALTER TABLE gen_test_hours_log ADD COLUMN doubled int GENERATED ALWAYS AS (hours*2)",
            "ALTER TABLE")
    rows("SELECT attname::text AS col,attgenerated::text AS kind FROM pg_attribute "
         "WHERE attrelid='gen_test_hours_log'::regclass AND attname IN ('rate','minutes','doubled') "
         "ORDER BY attnum", [('col', 25), ('kind', 25)],
         [('rate', 'v'), ('minutes', 's'), ('doubled', 'v')])
    rows("SELECT minutes,doubled FROM gen_test_hours_log ORDER BY id",
         [('minutes', 23), ('doubled', 23)], [(0, 0), (180, 6)])
    command("ALTER TABLE gen_test_hours_log ADD COLUMN shifts int[] GENERATED ALWAYS AS (ARRAY[id,hours])",
            "ALTER TABLE")
    rows("SELECT shifts::text AS shifts FROM gen_test_hours_log ORDER BY id",
         [('shifts', 25)], [('{1,0}',), ('{2,3}',)])
    error("ALTER TABLE gen_test_hours_log ADD COLUMN temporary_array text[],"
          "ADD COLUMN invalid gen_test_hours GENERATED ALWAYS AS (id)", "0A000")
    rows("SELECT attname::text AS col FROM pg_attribute WHERE attrelid='gen_test_hours_log'::regclass "
         "AND attname IN ('temporary_array','invalid') AND NOT attisdropped", [('col', 25)], [])
    error("SELECT rate FROM gen_test_hours_log WHERE id=1", "22012")
    rows("SELECT rate FROM gen_test_hours_log WHERE id=2", [('rate', 23)], [(20,)])
    command("CREATE TABLE gen_test_checked(id int PRIMARY KEY, hours int, "
            "rate int GENERATED ALWAYS AS (60/hours), CHECK (rate < 40))", "CREATE TABLE")
    command("INSERT INTO gen_test_checked(id,hours) VALUES(1,2)", "INSERT 0 1")
    error("INSERT INTO gen_test_checked(id,hours) VALUES(2,3),(3,1)", "23514")
    error("INSERT INTO gen_test_checked(id,hours) VALUES(2,0)", "22012")
    rows("SELECT id,rate FROM gen_test_checked ORDER BY id", [('id', 23), ('rate', 23)], [(1, 30)])
    command("CREATE TABLE gen_test_required(hours int, "
            "rate int GENERATED ALWAYS AS (60/hours) NOT NULL)", "CREATE TABLE")
    error("INSERT INTO gen_test_required(hours) VALUES(NULL)", "23502")
    error("INSERT INTO gen_test_required(hours) VALUES(0)", "22012")
    for kind in ("", " VIRTUAL"):
        definition = f"v gen_test_hours GENERATED ALWAYS AS (id){kind}"
        error(f"CREATE TABLE gen_test_invalid(id int,{definition})", "0A000")
        error(f"ALTER TABLE gen_test_hours_log ADD COLUMN {definition}", "0A000")
    error("ALTER TABLE gen_test_hours_log ALTER COLUMN rate TYPE gen_test_hours", "0A000")
    command("CREATE TABLE gen_test_stored(id int,v gen_test_hours GENERATED ALWAYS AS (id) STORED)",
            "CREATE TABLE")
    command("INSERT INTO gen_test_stored(id) VALUES(9)", "INSERT 0 1")
    rows("SELECT v::integer AS hours FROM gen_test_stored", [('hours', 23)], [(9,)])

    command("CREATE TABLE gen_test_formula (id int, "
            "total int GENERATED ALWAYS AS (quantity + 1), quantity int, "
            "caption text GENERATED ALWAYS AS (substr(label, 1, 2)) STORED, label text)",
            "CREATE TABLE")
    command("INSERT INTO gen_test_formula(id,quantity,label) VALUES(1,3,'cargo')", "INSERT 0 1")
    rows("SELECT total,caption FROM gen_test_formula", [('total', 23), ('caption', 25)], [(4, 'ca')])
    command("CREATE TABLE gen_test_formula_date (day date, "
            "yr int GENERATED ALWAYS AS (extract(year FROM day)::int))", "CREATE TABLE")
    command("INSERT INTO gen_test_formula_date(day) VALUES('2026-11-29')", "INSERT 0 1")
    rows("SELECT yr FROM gen_test_formula_date", [('yr', 23)], [(2026,)])
    for kind in ("VIRTUAL", "STORED"):
        for expression, state in (
            ("unknown_column + 1", "42703"),
            ("total + 1", "42P17"),
            ("v + 1", "42P17"),
            ("other.quantity", "42P01"),
            ("xmin::text::int", "42P10"),
            ("CASE WHEN false THEN unknown_column ELSE quantity END", "42703"),
            ("(SELECT 1)", "0A000"),
            ("sum(quantity)", "42803"),
            ("row_number() OVER ()", "42P20"),
            ("random()::int", "42P17"),
            ("CAST(quantity AS no_such_type)", "42704"),
        ):
            error(f"ALTER TABLE gen_test_formula ADD COLUMN v int "
                  f"GENERATED ALWAYS AS ({expression}) {kind}", state)
    error("CREATE TABLE gen_test_formula_self (v int GENERATED ALWAYS AS (v + 1))", "42P17")
    error("ALTER TABLE gen_test_formula ADD COLUMN earlier int[],"
          "ADD COLUMN broken int GENERATED ALWAYS AS (later + 1), ADD COLUMN later int",
          "42703")
    rows("SELECT attname::text FROM pg_attribute WHERE attrelid='gen_test_formula'::regclass "
         "AND attname IN ('earlier','broken','later')", [('attname', 25)], [])
    error("ALTER TABLE gen_test_formula ADD COLUMN v int "
          "GENERATED ALWAYS AS (CAST(quantity AS gen_test_hours)::int)", "0A000")
    command("ALTER TABLE gen_test_formula ADD COLUMN v int "
            "GENERATED ALWAYS AS (CAST(quantity AS gen_test_hours)::int) STORED", "ALTER TABLE")
    rows("SELECT total,v FROM gen_test_formula", [('total', 23), ('v', 23)], [(4, 3)])
    command('CREATE TABLE gen_test_qualified ("Shift hours" int, '
            'minutes int GENERATED ALWAYS AS (gen_test_qualified."Shift hours" * 60))',
            "CREATE TABLE")
    command("CREATE TABLE gen_test_copied (LIKE gen_test_qualified INCLUDING GENERATED)",
            "CREATE TABLE")
    command('INSERT INTO gen_test_copied ("Shift hours") VALUES (2)', "INSERT 0 1")
    rows("SELECT minutes FROM gen_test_copied", [('minutes', 23)], [(120,)])

    command("CREATE TABLE gen_test_change(id int PRIMARY KEY, hours int, "
            "on_read int GENERATED ALWAYS AS (hours*2), "
            "saved int GENERATED ALWAYS AS (hours*3) STORED)", "CREATE TABLE")
    command("INSERT INTO gen_test_change(id,hours) VALUES(1,2),(2,3)", "INSERT 0 2")
    command("CREATE UNIQUE INDEX gen_test_change_key ON gen_test_change(saved)", "CREATE INDEX")
    command("ANALYZE gen_test_change", "ANALYZE")
    analyzed = ("SELECT attname::text AS col FROM pg_stats "
                "WHERE schemaname='public' AND tablename='gen_test_change' ORDER BY col")
    rows(analyzed, [('col', 25)], [('hours',), ('id',), ('saved',)])
    command("ALTER TABLE gen_test_change ALTER on_read SET EXPRESSION AS (hours*60)", "ALTER TABLE")
    rows(analyzed, [('col', 25)], [('hours',), ('id',), ('saved',)])
    command("ALTER TABLE gen_test_change ALTER COLUMN saved SET EXPRESSION AS (hours+40)", "ALTER TABLE")
    rows(analyzed, [('col', 25)], [('hours',), ('id',)])
    error("ALTER TABLE gen_test_change ALTER COLUMN saved SET EXPRESSION AS (1)", "23505")
    error("ALTER TABLE gen_test_change ALTER COLUMN saved SET EXPRESSION AS (60/(hours-2))", "22012")
    error("ALTER TABLE gen_test_change ADD COLUMN staged int[], "
          "ALTER COLUMN on_read SET EXPRESSION AS (does_not_exist)", "42703")
    rows("SELECT id,saved,on_read FROM gen_test_change ORDER BY id",
         [('id', 23), ('saved', 23), ('on_read', 23)], [(1, 42, 120), (2, 43, 180)])
    rows("SELECT id FROM gen_test_change WHERE saved=42", [('id', 23)], [(1,)])
    error("ALTER TABLE gen_test_change ALTER COLUMN on_read DROP EXPRESSION IF EXISTS", "0A000")
    command("ALTER TABLE gen_test_change ALTER COLUMN saved DROP EXPRESSION", "ALTER TABLE")
    command("UPDATE gen_test_change SET hours=4 WHERE id=1", "UPDATE 1")
    command("INSERT INTO gen_test_change(id,hours,saved) VALUES(3,1,44)", "INSERT 0 1")
    rows("SELECT id,saved,on_read FROM gen_test_change ORDER BY id",
         [('id', 23), ('saved', 23), ('on_read', 23)], [(1, 42, 240), (2, 43, 180), (3, 44, 60)])
    rows("SELECT attname::text AS col,attgenerated::text AS kind FROM pg_attribute "
         "WHERE attrelid='gen_test_change'::regclass AND attname IN ('on_read','saved','staged') "
         "ORDER BY attnum", [('col', 25), ('kind', 25)],
         [('on_read', 'v'), ('saved', '')])
    wire.command("ROLLBACK", "ROLLBACK")

    wire.command("CREATE TABLE gen_test_autocommit (id int PRIMARY KEY, hours int DEFAULT 2, "
                 "on_read int GENERATED ALWAYS AS (hours*2) NOT NULL, "
                 "saved int GENERATED ALWAYS AS (hours*3) STORED)", "CREATE TABLE")
    try:
        wire.command("INSERT INTO gen_test_autocommit(id) VALUES (1)", "INSERT 0 1")
        wire.command("ANALYZE gen_test_autocommit", "ANALYZE")
        wire.query("ALTER TABLE gen_test_autocommit ALTER on_read SET EXPRESSION AS "
                   "(CASE WHEN hours=2 THEN NULL ELSE hours END)", tag=None, state="23502")
        rows("SELECT on_read,saved FROM gen_test_autocommit WHERE id=1",
             [('on_read', 23), ('saved', 23)], [(4, 6)], b"I")
        wire.command("ALTER TABLE gen_test_autocommit ALTER on_read SET EXPRESSION AS (hours*60)",
                     "ALTER TABLE")
        wire.command("ALTER TABLE gen_test_autocommit ALTER saved DROP EXPRESSION", "ALTER TABLE")
        rows("SELECT on_read,saved FROM gen_test_autocommit WHERE id=1",
             [('on_read', 23), ('saved', 23)], [(120, 6)], b"I")
        rows("SELECT attname::text AS col FROM pg_stats WHERE schemaname='public' "
             "AND tablename='gen_test_autocommit' ORDER BY col",
             [('col', 25)], [('hours',), ('id',), ('saved',)], b"I")
        extended = Wire(client, sock, extended=True)
        extended.command("ALTER TABLE gen_test_autocommit ALTER hours SET DEFAULT 5", "ALTER TABLE")
        wire.command("INSERT INTO gen_test_autocommit(id,saved) VALUES(2,17)", "INSERT 0 1")
        wire.command("ALTER TABLE gen_test_autocommit ALTER hours DROP DEFAULT", "ALTER TABLE")
        wire.query("INSERT INTO gen_test_autocommit(id,saved) VALUES(3,18)", tag=None, state="23502")
        rows("SELECT id,hours,on_read,saved FROM gen_test_autocommit ORDER BY id",
             [('id', 23), ('hours', 23), ('on_read', 23), ('saved', 23)], [(1, 2, 120, 6), (2, 5, 300, 17)], b"I")
        rows("SELECT attname::text AS col FROM pg_attribute WHERE attrelid='gen_test_autocommit'::regclass "
             "AND attnum>0 AND atthasdef ORDER BY col", [('col', 25)], [('on_read',)], b"I")
    finally:
        wire.command("DROP TABLE gen_test_autocommit", "DROP TABLE")

    wire.command("BEGIN", "BEGIN", b"T")
    command("CREATE TABLE gen_fk_parent(id int PRIMARY KEY, n int, "
            "g int GENERATED ALWAYS AS (n+10) STORED UNIQUE)", "CREATE TABLE")
    command("INSERT INTO gen_fk_parent(id,n) VALUES(1,1),(2,2),(3,3)", "INSERT 0 3")
    command("CREATE TABLE gen_fk_pending(id int PRIMARY KEY, n int, "
            "g int GENERATED ALWAYS AS (n+10) STORED, "
            "FOREIGN KEY(g) REFERENCES gen_fk_parent(g) DEFERRABLE INITIALLY DEFERRED)", "CREATE TABLE")
    command("SAVEPOINT before_pending", "SAVEPOINT")
    command("INSERT INTO gen_fk_pending(id,n) VALUES(1,1)", "INSERT 0 1")
    error("ALTER TABLE gen_fk_pending ALTER g SET EXPRESSION AS (n+11)", "55006")
    command("ROLLBACK TO before_pending", "ROLLBACK")
    command("RELEASE before_pending", "RELEASE")
    command("CREATE TABLE gen_fk_child(id int PRIMARY KEY, n int, "
            "g int GENERATED ALWAYS AS (n+10) STORED REFERENCES gen_fk_parent(g))", "CREATE TABLE")
    command("INSERT INTO gen_fk_child(id,n) VALUES(1,1)", "INSERT 0 1")
    command("ALTER TABLE gen_fk_child ALTER g SET EXPRESSION AS (n+11)", "ALTER TABLE")
    error("ALTER TABLE gen_fk_child ADD COLUMN staged int[], ALTER g SET EXPRESSION AS (n+99)", "23503")
    rows("SELECT g FROM gen_fk_child", [('g', 23)], [(12,)])
    rows("SELECT attname::text AS col FROM pg_attribute "
         "WHERE attrelid='gen_fk_child'::regclass AND attname='staged'", [('col', 25)], [])

    command("CREATE TABLE gen_fk_orders(k int REFERENCES gen_fk_parent(g) ON UPDATE CASCADE)", "CREATE TABLE")
    command("INSERT INTO gen_fk_orders VALUES (11)", "INSERT 0 1")
    error("ALTER TABLE gen_fk_parent ALTER g SET EXPRESSION AS (n+11)", "23503")
    rows("SELECT k FROM gen_fk_orders", [('k', 23)], [(11,)])
    rows("SELECT g FROM gen_fk_parent ORDER BY id", [('g', 23)], [(11,), (12,), (13,)])
    command("ALTER TABLE gen_fk_parent ALTER g SET EXPRESSION AS (14-n)", "ALTER TABLE")
    rows("SELECT g FROM gen_fk_parent ORDER BY id", [('g', 23)], [(13,), (12,), (11,)])

    command("CREATE TABLE gen_fk_unchecked(id int PRIMARY KEY, "
            "g int GENERATED ALWAYS AS (id+10) STORED)", "CREATE TABLE")
    command("INSERT INTO gen_fk_unchecked(id) VALUES (99)", "INSERT 0 1")
    command("ALTER TABLE gen_fk_unchecked ADD CONSTRAINT old_orphan FOREIGN KEY(g) "
            "REFERENCES gen_fk_parent(g) NOT VALID", "ALTER TABLE")
    command("ALTER TABLE gen_fk_unchecked ALTER g SET EXPRESSION AS (id+20)", "ALTER TABLE")
    rows("SELECT g FROM gen_fk_unchecked", [('g', 23)], [(119,)])
    rows("SELECT convalidated::text AS valid FROM pg_constraint "
         "WHERE conrelid='gen_fk_unchecked'::regclass AND conname='old_orphan'", [('valid', 25)], [('false',)])
    error("INSERT INTO gen_fk_unchecked(id) VALUES (98)", "23503")

    command("CREATE TABLE gen_fk_self(id int PRIMARY KEY, n int, local int, "
            "g int GENERATED ALWAYS AS (n) STORED UNIQUE, FOREIGN KEY(local) REFERENCES gen_fk_self(g))",
            "CREATE TABLE")
    command("INSERT INTO gen_fk_self(id,n,local) VALUES (1,2,1),(2,1,2)", "INSERT 0 2")
    command("ALTER TABLE gen_fk_self ALTER g SET EXPRESSION AS (3-n)", "ALTER TABLE")
    error("ALTER TABLE gen_fk_self ALTER g SET EXPRESSION AS (n+100)", "23503")
    rows("SELECT g FROM gen_fk_self ORDER BY id", [('g', 23)], [(1,), (2,)])

    command("CREATE TABLE gen_fk_text_parent(k text PRIMARY KEY)", "CREATE TABLE")
    command("INSERT INTO gen_fk_text_parent VALUES (''),('present')", "INSERT 0 2")
    command("CREATE TABLE gen_fk_text_child(id int PRIMARY KEY, base text, "
            "g text GENERATED ALWAYS AS (base) STORED REFERENCES gen_fk_text_parent(k))", "CREATE TABLE")
    command("INSERT INTO gen_fk_text_child(id,base) VALUES(1,''),(2,NULL)", "INSERT 0 2")
    command("ALTER TABLE gen_fk_text_child ALTER g SET EXPRESSION AS "
            "(CASE WHEN base IS NULL THEN NULL ELSE '' END)", "ALTER TABLE")
    error("ALTER TABLE gen_fk_text_child ALTER g SET EXPRESSION AS ('missing')", "23503")
    rows("SELECT g FROM gen_fk_text_child ORDER BY id", [('g', 25)], [('',), (None,)])
    wire.command("ROLLBACK", "ROLLBACK")


def main():
    client = runner.load_protocol_client()
    if sys.argv[1:] == ["--reference18"]:
        host, port, user, database, password = runner._reference_connection_settings()
        with socket.create_connection((host, port), timeout=runner.wire_timeout()) as sock:
            client.startup_reference(sock, user, database, password=password)
            runner.verify_reference_version(client, sock)
            check(client, sock)
    else:
        server = runner.start_ours(client)
        try:
            check(client, server['sock'])
        finally:
            runner.stop_ours(server)
    print("[GENERATED COLUMN KIND] passed")


if __name__ == "__main__":
    main()
