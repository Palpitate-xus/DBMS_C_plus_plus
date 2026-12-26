#!/usr/bin/env python3
"""PL/pgSQL loop scopes, qualified iterators, labelled control flow and FOUND."""
from contextlib import closing

from advisory_function_protocol_e2e_test import available, connect_peer, scalar
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def setup(wire):
    wire.command("""CREATE FUNCTION for_argument(i text) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            FOR i IN 1..2 LOOP
                trace := trace || i || ':' || pg_typeof(i) || ':' || pg_typeof(for_argument.i)
                         || ':' || coalesce(for_argument.i, '-') || ':' || coalesce($1, '-') || ',';
            END LOOP;
            RETURN trace || coalesce(i, '-');
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION for_nested(i integer) RETURNS text LANGUAGE plpgsql AS $$
        <<scope>>
        DECLARE i integer := 9; trace text := '';
        BEGIN
            FOR i IN 1..2 LOOP
                trace := trace || i || ':';
                FOR i IN 21..22 LOOP
                    trace := trace || i || ':' || scope.i || ':' || for_nested.i || ',';
                    EXIT;
                END LOOP;
                trace := trace || i || '/';
            END LOOP;
            RETURN trace || i || ':' || $1;
        END scope; $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION for_filter(i integer) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            FOR i IN 11..13 LOOP
                PERFORM pg_advisory_lock(i) WHERE i = for_filter.i;
                IF FOUND THEN trace := trace || i; END IF;
                PERFORM pg_advisory_lock(90, $1);
            END LOOP;
            RETURN trace;
        END $$""", "CREATE FUNCTION")


def setup_jumps(wire):
    wire.command("""CREATE FUNCTION for_status(found int) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            FOR found IN 7..7 LOOP
                PERFORM 1;
                trace := found || '/' || for_status.found || '/' || coalesce($1::text, '-');
            END LOOP;
            DECLARE found int := 13;
            BEGIN
                PERFORM 1 WHERE false;
                trace := trace || '/' || found;
            END;
            RETURN trace || '/' || found;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION control_names() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE continue integer := 1; exit integer := 4;
        BEGIN
            <<"end">>
            LOOP
                continue /* a variable */ := continue + 1;
                exit = exit * 3;
                EXIT "end";
            END LOOP "end";
            RETURN continue || '/' || exit;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION same_label() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            <<again>> FOR i IN 1..2 LOOP
                <<again>> FOR i IN 3..4 LOOP
                    trace := trace || again.i;
                    EXIT again;
                END LOOP again;
                trace := trace || again.i;
            END LOOP again;
            RETURN trace;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION for_jumps(i integer) RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := '';
        BEGIN
            PERFORM 1 WHERE false;
            <<top_for>>
            FOR i IN 1..4 LOOP
                IF FOUND THEN trace := trace || 'F'; END IF;
                <<child_for>>
                FOR i IN 10..11 LOOP
                    trace := trace || top_for.i || ':' || child_for.i || ',';
                    PERFORM 1 WHERE false;
                    CONTINUE top_for WHEN top_for.i = 1;
                    EXIT top_for WHEN top_for.i = 3;
                    CONTINUE WHEN i = 10;
                    trace := trace || 'X';
                END LOOP child_for;
                trace := trace || i;
            END LOOP top_for;
            IF FOUND THEN trace := trace || 'T'; END IF;
            <<empty_for>>
            FOR i IN 2..1 LOOP
                trace := trace || 'unexpected';
            END LOOP;
            IF FOUND THEN trace := trace || 'unexpected'; END IF;
            RETURN trace || '/' || i;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION while_jumps() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := ''; n integer := 0;
        BEGIN
            PERFORM 1 WHERE false;
            <<each_pass>>
            WHILE n < 4 LOOP
                n := n + 1;
                <<inner_step>>
                LOOP
                    trace := trace || n;
                    CONTINUE each_pass WHEN n = 1;
                    EXIT inner_step WHEN n = 2;
                    EXIT each_pass;
                END LOOP inner_step;
                trace := trace || '+';
            END LOOP each_pass;
            IF FOUND THEN trace := trace || 'unexpected'; END IF;
            RETURN trace;
        END $$""", "CREATE FUNCTION")
    wire.command("""CREATE FUNCTION block_jumps() RETURNS text LANGUAGE plpgsql AS $$
        DECLARE trace text := ''; i integer := 7; n integer := 0;
        BEGIN
            <<stop_here>>
            DECLARE i integer := 27;
            BEGIN
                <<retry_step>>
                LOOP
                    n := n + 1;
                    IF n = 1 THEN CONTINUE retry_step; END IF;
                    IF n = 2 THEN CONTINUE; END IF;
                    EXIT stop_here WHEN NULL;
                    trace := trace || stop_here.i || ':' || n;
                    EXIT stop_here WHEN n = 3;
                    EXIT;
                END LOOP retry_step;
                trace := trace || 'unexpected';
            END stop_here;
            RETURN trace || '/' || i;
        END $$""", "CREATE FUNCTION")


def check_jumps(wire):
    # FOR publishes FOUND on leaving the loop, even when propagating a
    # jump to an enclosing statement. LOOP and WHILE leave FOUND alone.
    wire.value("for_jumps(99)", "1:10,F2:10,2:11,X2F3:10,T/99")
    wire.value("while_jumps()", "12+3")
    wire.value("block_jumps()", "27:3/7")
    wire.value("for_status(88)", "7/true/88/13/false")
    wire.value("for_status(NULL)", "7/true/-/13/false")
    wire.value("control_names()", "2/12")
    wire.value("same_label()", "3132")


def check_locks(wire, peer, argument, match):
    wire.value(f"for_filter({argument})", match)
    # The WHERE predicate chooses the iterator key, independently of the
    # three acquisitions of the same two-integer key via the outer parameter.
    for key in (11, 12, 13):
        available(peer, key, str(key) != match)
    if match:
        scalar(wire, f"pg_advisory_unlock({match})", "t", 16)
        available(peer, match, True)
    for key in (11, 12, 13, 99):
        available(peer, f"90,{key}", str(key) != argument)
    if argument != "NULL":
        for last in (False, False, True):
            scalar(wire, f"pg_advisory_unlock(90,{argument})", "t", 16)
            available(peer, f"90,{argument}", last)


def check_block(wire, block, *, state=None, ready=b"I"):
    sql = f"DO $$ {block} $$"
    messages = wire.send_statements(sql)
    wire.check(sql, messages, tag=None if state else "DO", state=state, ready=ready)
    # No inner RowDescription, DataRow or extra CommandComplete may escape.
    expected = (b"12n" if wire.extended else b"") + (b"EZ" if state else b"CZ")
    assert b"".join(kind for kind, _ in messages) == expected, (sql, messages)


def check_do(wire, body, *, state=None, ready=b"I"):
    check_block(wire, f"BEGIN {body} END", state=state, ready=ready)


def check_outer_block(wire):
    check_block(wire, "<<top>> BEGIN EXIT top; RAISE EXCEPTION 'unreachable'; END top; -- done\n")
    for block in (
        "BEGIN NULL; END unknown;",
        "BEGIN NULL; ELSE NULL; END;",
        "BEGIN NULL; END; SELECT 1;",
        "BEGIN NULL; END; ;",
        "<<top>> BEGIN NULL; END other;",
        "x integer; BEGIN NULL; END;",
    ):
        check_block(wire, block, state="42601")


def check_destinations(wire):
    # A real destination consumes the data inside the block. Reading the
    # inserted row also checks visibility across statements in one DO.
    wire.command("BEGIN", "BEGIN", b"T")
    check_block(wire, """DECLARE v int; BEGIN
        INSERT INTO loop_audit VALUES (17) RETURNING id INTO v;
        INSERT INTO loop_audit VALUES (v + 1);
        SELECT id INTO v FROM loop_audit WHERE id = 18;
        INSERT INTO loop_audit VALUES (v + 1);
    END""", ready=b"T")
    wire.query("SELECT id FROM loop_audit ORDER BY id", rows=[("17",), ("18",), ("19",)],
               tag="SELECT 3", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    # Missing-destination checks follow evaluation. Sequence values are
    # consumed even though the enclosing statement fails.
    check_do(wire, "SELECT nextval('loop_counter');", state="42601")
    wire.query("SELECT last_value FROM loop_counter", rows=[("2" if wire.extended else "1",)])

    for body, state in (
        ("INSERT INTO loop_audit VALUES (77); INSERT INTO loop_audit VALUES (77);", "23505"),
        ("INSERT INTO loop_audit DEFAULT VALUES; INSERT INTO loop_audit DEFAULT VALUES;", "23505"),
        ("INSERT INTO loop_audit VALUES (NULL);", "23502"),
        ("INSERT INTO loop_audit VALUES (-1);", "23514"),
        ("INSERT INTO loop_child VALUES (42, 'ok');", "23503"),
        ("INSERT INTO loop_child VALUES (NULL, 'long');", "22001"),
    ):
        check_do(wire, body, state=state)
        wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")
        wire.query("SELECT id FROM loop_child", rows=[], tag="SELECT 0")


def check_commands(wire):
    wire.command("BEGIN", "BEGIN", b"T")
    check_do(wire, """
        <<"Take">>
        FOR i IN REVERSE 7..1 BY 2 LOOP
            CONTINUE "Take" WHEN i = 5;
            INSERT INTO loop_audit VALUES (i);
            EXIT "Take" WHEN i = 3;
        END LOOP "Take";
    """, ready=b"T")
    wire.query("SELECT id FROM loop_audit ORDER BY id", rows=[("3",), ("7",)], tag="SELECT 2", ready=b"T")
    # A straight-line block must not expose its inner INSERT completion tag.
    check_do(wire, "INSERT INTO loop_audit VALUES (12);", ready=b"T")
    wire.query("SELECT id FROM loop_audit ORDER BY id", rows=[("3",), ("7",), ("12",)],
               tag="SELECT 3", ready=b"T")
    wire.command("ROLLBACK", "ROLLBACK")
    wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")

    # A query with a result descriptor requires a destination even when
    # zero rows match. A later error rolls back the entire block.
    for body in (
        "SELECT 1;",
        "SELECT 1 WHERE false;",
        "INSERT INTO loop_audit VALUES (9) RETURNING id;",
        "UPDATE loop_audit SET id = 12 WHERE false RETURNING id;",
        "INSERT INTO loop_audit VALUES (47); SELECT 1;",
    ):
        check_do(wire, body, state="42601")
        wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")
    check_do(wire, "SELECT 1/0;", state="22012")
    check_do(wire, "INSERT INTO loop_audit VALUES (47); RAISE EXCEPTION 'fail';", state="P0001")
    wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")

    # An earlier iteration's write rolls back if a later condition fails.
    wire.query("""DO $$ BEGIN
        FOR i IN 1..2 LOOP
            INSERT INTO loop_audit VALUES (i);
            CONTINUE WHEN 1 / (2-i) = 0;
        END LOOP;
    END $$""", state="22012", tag=None)
    wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")

    # Even unreachable transfers are rejected while parsing the block.
    for body in (
        "EXIT;",
        "CONTINUE;",
        "LOOP EXIT absent; END LOOP;",
        "<<end>> LOOP EXIT; END LOOP end;",
        "IF false THEN EXIT absent; END IF;",
        "<<a>> BEGIN LOOP CONTINUE a; END LOOP; END a;",
        "<<a>> LOOP EXIT a; END LOOP other;",
        "FOR i IN 1..1 LOOP EXIT; END LOOP unexpected;",
        "LOOP EXIT WHEN; END LOOP;",
        "LOOP EXIT WHEN /* no expression */; END LOOP;",
        "LOOP EXIT first second; END LOOP;",
    ):
        wire.query(f"DO $$ BEGIN {body} END $$", state="42601", tag=None)


def check_savepoint(wire, peer, key):
    wire.command("BEGIN", "BEGIN", b"T")
    check_do(wire, f"INSERT INTO loop_done VALUES ({key});", ready=b"T")
    wire.command("SAVEPOINT before_block", "SAVEPOINT", b"T")
    check_do(wire, "INSERT INTO loop_done VALUES (80); "
             "INSERT INTO loop_done VALUES (81) RETURNING id;", state="42601", ready=b"E")
    wire.command("ROLLBACK TO SAVEPOINT before_block", "ROLLBACK", b"T")
    kept = [(str(i),) for i in range(1, key + 1)]
    query = "SELECT id FROM loop_done ORDER BY id"
    wire.query(query, rows=kept, tag=f"SELECT {key}", ready=b"T")
    peer.query(query, rows=kept[:-1], tag=f"SELECT {key - 1}")
    wire.command("COMMIT", "COMMIT")
    peer.query(query, rows=kept, tag=f"SELECT {key}")


def main():
    review = Review("plpgsql_for_shadow")
    try:
        setup(Wire(review.client, review.sock))
        setup_jumps(Wire(review.client, review.sock))
        admin = Wire(review.client, review.sock)
        admin.command("CREATE TABLE loop_audit(id int PRIMARY KEY DEFAULT 5 CHECK (id > 0))", "CREATE TABLE")
        admin.command("CREATE TABLE loop_child(id int REFERENCES loop_audit(id), v varchar(2))", "CREATE TABLE")
        admin.command("CREATE SEQUENCE loop_counter", "CREATE SEQUENCE")
        admin.command("CREATE TABLE loop_done(id int PRIMARY KEY)", "CREATE TABLE")
        with closing(connect_peer(review)) as sock:
            peer = Wire(review.client, sock)
            for extended in (False, True):
                wire = Wire(review.client, review.sock, extended)
                wire.value("for_argument('009')", "1:integer:text:009:009,2:integer:text:009:009,009")
                wire.value("for_argument(NULL)", "1:integer:text:-:-,2:integer:text:-:-,-")
                wire.value("for_nested(8)", "1:21:9:8,1/2:21:9:8,2/9:8")
                check_locks(wire, peer, "12", "12")
                check_locks(wire, peer, "99", "")
                check_locks(wire, peer, "NULL", "")
                check_jumps(wire)
                check_commands(wire)
                check_destinations(wire)
                check_outer_block(wire)
                check_savepoint(wire, peer, 2 if extended else 1)
        if review.server:
            wire.command("BEGIN", "BEGIN", b"T")
            check_do(wire, "INSERT INTO loop_done VALUES (90);", ready=b"T")
            wire.query("SELECT id FROM loop_done ORDER BY id", rows=[("1",), ("2",), ("90",)],
                       tag="SELECT 3", ready=b"T")
            review.runner.restart_ours_after_crash(review.server, review.client)
            review.sock = review.server["sock"]
            wire = Wire(review.client, review.sock, True)
            check_jumps(wire)
            wire.query("SELECT id FROM loop_done ORDER BY id", rows=[("1",), ("2",)], tag="SELECT 2")
            wire.query("SELECT id FROM loop_audit", rows=[], tag="SELECT 0")
        print("PL/pgSQL FOR shadow checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
