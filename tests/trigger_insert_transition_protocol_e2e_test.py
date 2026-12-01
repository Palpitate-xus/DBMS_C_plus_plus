#!/usr/bin/env python3
"""Plain INSERT produces one typed, read-only NEW TABLE from actual inserts."""
from contextlib import ExitStack, closing
import socket
import sys

from compat import pg_diff_runner as runner
from inherited_table_write_protocol_e2e_test import Checks
from session_setting_functions_protocol_e2e_test import Wire


def exercise(wire, check, reference, restart):
    def q(sql, tag=None, rows=(), **kwargs):
        check.query(wire, sql, tag, rows, **kwargs)

    q("CREATE TABLE insert_orders(id int PRIMARY KEY DEFAULT 50, qty int DEFAULT 2, note text, "
      "total int GENERATED ALWAYS AS (qty*3) STORED)", "CREATE TABLE")
    q("CREATE TABLE inserted_set(id int PRIMARY KEY)", "CREATE TABLE")
    q("INSERT INTO inserted_set VALUES(99)", "INSERT 0 1")
    q("CREATE TABLE insert_history(id int,qty int,note text,total int)", "CREATE TABLE")
    q("CREATE TABLE insert_events(seq bigserial,event text,id int,n int)", "CREATE TABLE")
    q("CREATE TABLE incoming_orders(id int PRIMARY KEY,qty int,note text)", "CREATE TABLE")
    q("INSERT INTO incoming_orders VALUES (5,9,'source')", "INSERT 0 1")
    q("CREATE FUNCTION visit_input(input_id integer) RETURNS integer LANGUAGE plpgsql AS $$ "
      "BEGIN INSERT INTO insert_events(event,id,n) VALUES('source',input_id,NULL); "
      "RETURN input_id; END $$", "CREATE FUNCTION")

    typ, ret = ("trigger", "NULL") if reference else ("integer", "0")
    for name, body in (
        ("insert_begin_a", "INSERT INTO insert_events(event,id,n) VALUES('first',NULL,NULL)"),
        ("insert_begin_z", "INSERT INTO insert_events(event,id,n) VALUES('second',NULL,NULL)"),
        ("insert_at_row", "SELECT count(*) INTO c FROM inserted_set; "
         "INSERT INTO insert_events(event,id,n) VALUES('row',NEW.id,c)"),
        ("insert_at_end", "SELECT count(*) INTO c FROM inserted_set; "
         "INSERT INTO insert_events(event,id,n) VALUES('end',NULL,c); "
         "INSERT INTO insert_history SELECT id,qty,note,total FROM inserted_set"),
    ):
        q(f"CREATE FUNCTION {name}() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
          f"BEGIN {body}; RETURN {ret}; END $$", "CREATE FUNCTION")
    for ddl in (
        "CREATE TRIGGER z_begin BEFORE INSERT ON insert_orders FOR EACH STATEMENT EXECUTE FUNCTION insert_begin_z()",
        "CREATE TRIGGER a_begin BEFORE INSERT ON insert_orders FOR EACH STATEMENT EXECUTE FUNCTION insert_begin_a()",
        "CREATE TRIGGER a_end AFTER INSERT ON insert_orders REFERENCING NEW TABLE AS inserted_set "
        "FOR EACH STATEMENT EXECUTE FUNCTION insert_at_end()",
        "CREATE TRIGGER z_row AFTER INSERT ON insert_orders REFERENCING NEW TABLE AS inserted_set "
        "FOR EACH ROW WHEN (NEW.note IS NULL) EXECUTE FUNCTION insert_at_row()",
    ):
        q(ddl, "CREATE TRIGGER")

    events = "SELECT event,id,n FROM insert_events ORDER BY seq"
    hist = "SELECT id,qty,note,total FROM insert_history ORDER BY id"
    table = "SELECT id,qty,note,total FROM insert_orders ORDER BY id"
    fields = [("id",23),("qty",23),("note",25),("total",23)]
    two = [("first",None,None),("second",None,None)]
    empty = two+[("end",None,0)]
    bulk = [(1,4,None,12),(2,5,"NULL",15),(3,6,"",18),(4,7,"pπ"*4096,21)]
    many = two+[("row",1,4),("end",None,4)]
    source = (5,9,"source",27)
    mixed = (6,8,"new",24)
    default = (50,2,None,6)
    one = two+[("row",50,1),("end",None,1)]
    source_events = two+[("source",5,None),("end",None,1)]
    mixed_events = two+[("end",None,1)]
    all_rows = bulk+[source,mixed,default]
    retval = " RETURNING id,qty,note,total"
    bulk_sql = ("INSERT INTO insert_orders(id,qty,note) VALUES "
                "(1,4,NULL),(2,5,'NULL'),(3,6,''),(4,7,repeat('pπ',4096))" + retval)

    q("BEGIN", "BEGIN", ready=b"T")
    q("INSERT INTO insert_orders SELECT id,qty,note FROM incoming_orders WHERE id<0"+retval,
      "INSERT 0 0", fields=fields, fmt=1, ready=b"T")
    q(events, "SELECT 3", empty, ready=b"T")
    q(hist, "SELECT 0", ready=b"T")
    q(bulk_sql, "INSERT 0 4", bulk, fields=fields, fmt=1, unordered=True, ready=b"T")
    q(events, "SELECT 7", empty+many, ready=b"T")
    q(hist, "SELECT 4", bulk, fields=fields, fmt=1, ready=b"T")
    q("INSERT INTO insert_orders(id,qty,note) SELECT visit_input(id),qty,note FROM incoming_orders"+retval,
      "INSERT 0 1", [source], fields=fields, fmt=1, ready=b"T")
    q(events, "SELECT 11", empty+many+source_events, ready=b"T")
    q("INSERT INTO insert_orders(id,qty,note) VALUES (1,0,'loses'),(6,8,'new') "
      "ON CONFLICT (id) DO NOTHING"+retval, "INSERT 0 1", [mixed], fields=fields, fmt=1, ready=b"T")
    q("INSERT INTO insert_orders(id) VALUES (1),(2) ON CONFLICT (id) DO NOTHING"+retval,
      "INSERT 0 0", fields=fields, fmt=1, ready=b"T")
    q("INSERT INTO insert_orders DEFAULT VALUES"+retval,
      "INSERT 0 1", [default], fields=fields, fmt=1, ready=b"T")
    expected_events = empty+many+source_events+mixed_events+empty+one
    q(events, f"SELECT {len(expected_events)}", expected_events, ready=b"T")
    q(hist, "SELECT 7", all_rows, fields=fields, fmt=1, ready=b"T")
    q(table, "SELECT 7", all_rows, fields=fields, fmt=1, ready=b"T")
    q("SELECT id FROM inserted_set", "SELECT 1", [(99,)], ready=b"T")
    q("ROLLBACK", "ROLLBACK")
    for select in (events,hist,table):
        q(select, "SELECT 0")

    q(f"CREATE FUNCTION insert_fail() RETURNS {typ} LANGUAGE plpgsql AS $$ DECLARE c integer; "
      f"BEGIN SELECT count(*) INTO c FROM inserted_set; c := 1/(c-c); RETURN {ret}; END $$",
      "CREATE FUNCTION")
    q("CREATE TRIGGER zz_fail AFTER INSERT ON insert_orders REFERENCING NEW TABLE AS inserted_set "
      "FOR EACH STATEMENT EXECUTE FUNCTION insert_fail()", "CREATE TRIGGER")
    q("BEGIN", "BEGIN", ready=b"T")
    q("SAVEPOINT before_insert_failure", "SAVEPOINT", ready=b"T")
    q(bulk_sql, state="22012", ready=b"E", allow_prefix=True)
    q("ROLLBACK TO before_insert_failure", "ROLLBACK", ready=b"T")
    for select in (events,hist,table):
        q(select, "SELECT 0", ready=b"T")
    q("COMMIT", "COMMIT")
    q("DROP TRIGGER zz_fail ON insert_orders", "DROP TRIGGER")
    q(bulk_sql, "INSERT 0 4", bulk, fields=fields, fmt=1, unordered=True)
    if restart:
        wire = restart()
    q(events, "SELECT 4", many)
    q(hist, "SELECT 4", bulk, fields=fields, fmt=1)
    q(table, "SELECT 4", bulk, fields=fields, fmt=1)
    q("SELECT id FROM inserted_set", "SELECT 1", [(99,)])


if __name__ == "__main__":
    assert sys.argv[1:] in ([],["--reference18"])
    reference = "--reference18" in sys.argv
    client = runner.load_protocol_client()
    check = Checks(client)
    with ExitStack() as scope:
        restart = None
        if reference:
            host, port, user, db, password = runner._reference_connection_settings()
            sock = scope.enter_context(closing(socket.create_connection((host,port), timeout=runner.wire_timeout())))
            client.startup_reference(sock,user,db,password)
            runner.verify_reference_version(client,sock)
        else:
            service = runner.start_ours(client)
            scope.callback(runner.stop_ours, service)
            sock = service["sock"]

            def restart():
                runner.restart_ours_after_crash(service, client)
                return Wire(client, service["sock"])

        exercise(Wire(client,sock), check, reference, restart)
    print(check.cases, "INSERT transition checks passed")
