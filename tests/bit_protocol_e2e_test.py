#!/usr/bin/env python3
"""BIT/VARBIT literals, typmods, operators, and binary wire I/O."""

import importlib.util
import struct
import sys
from pathlib import Path


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "bit_pgdiff", root / "tests" / "compat" / "pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = sys.argv[1:] in (['--reference'], ['--reference18'])
    assert not sys.argv[1:] or reference
    server = None
    if reference:
        import socket
        host, port, user, database, password = runner._reference_connection_settings()
        sock = socket.create_connection((host, port), timeout=runner.wire_timeout())
        client.startup_reference(sock, user, database, password)
        runner.verify_reference_version(client, sock)
    else:
        server = runner.start_ours(client)
        sock = server['sock']

    def execute(sql):
        messages = client.simple_query(sock, sql)
        return messages, runner.decode_wire_result(messages, include_types=True)

    def expect_error(sql, expected):
        _, decoded = execute(sql)
        rows, state, message, _, _, _ = decoded
        assert rows == [] and state == expected, (sql, state, message, rows)

    try:
        _, decoded = execute(
            "CREATE TABLE bit_wire (id INT PRIMARY KEY, fixed BIT(5), varying VARBIT);")
        assert decoded[1] is None, decoded
        _, decoded = execute(
            "INSERT INTO bit_wire VALUES "
            "(1, B'10101', B''), (2, X'0f'::bit(5), B'1011111011');")
        assert decoded[1] is None, decoded

        messages, decoded = execute(
            "SELECT fixed, varying FROM bit_wire ORDER BY id;")
        rows, state, message, headers, tag, type_oids = decoded
        assert state is None, message
        assert rows == [["10101", ""], ["00001", "1011111011"]], rows
        assert headers == ["fixed", "varying"] and tag == "SELECT 2"
        assert type_oids == [1560, 1562], type_oids
        fields = client.row_description_fields(messages)
        assert fields[0][4:] == (-1, 5, 0), fields[0]
        assert fields[1][4:] == (-1, -1, 0), fields[1]

        _, decoded = execute(
            "SELECT B'1010' & B'1100' AS a, B'1010' | B'0101' AS o, "
            "B'1010' # B'1100' AS x, ~B'0011' AS n, "
            "B'1010' << 2 AS l, B'1010' >> 2 AS r, "
            "B'10' || B'01' AS c, get_bit(B'1010', 0) AS g, "
            "set_bit(B'1010', 1, 0) AS s, bit_count(B'101101') AS bc, "
            "octet_length(B'1011111011') AS ol, "
            "substring(B'10101', 2, 3) AS sub;")
        rows, state, message, _, tag, type_oids = decoded
        assert state is None, message
        assert rows == [[
            "1000", "1111", "0110", "1100", "1000", "0010",
            "1001", "1", "1010", "4", "2", "010",
        ]], rows
        assert type_oids == [
            1560, 1560, 1560, 1560, 1560, 1560, 1562, 23, 1560, 20, 23, 1560,
        ], type_oids
        assert tag == "SELECT 1", tag

        expect_error("SELECT B'102';", "22P02")
        expect_error("SELECT B'1' & B'00';", "22026")
        expect_error("CREATE TABLE bad_bit (v BIT(0));", "22023")

        raw = struct.pack("!I", 5) + bytes([0b10101000])
        # The shared legacy helper reads each Extended response before
        # sending the next message. PostgreSQL buffers those responses until
        # Flush/Sync; add Flush without changing its scenario or assertions.
        class FlushedSocket:
            def sendall(self, packet):
                sock.sendall(packet + client.typed(b"H"))

            def __getattr__(self, name):
                return getattr(sock, name)

        client.extended_query_binary_parameter(
            FlushedSocket(), "bit", "SELECT $1::bit varying", 1562, raw, raw)
        # Assignment applies the column width to each element. Explicit
        # casts may truncate, but an oversized assignment must fail intact.
        def check(sql, rows):
            _, result = execute(sql)
            assert result[1] is None and result[0] == rows, (sql, result)

        check("CREATE TABLE bit_input(id int PRIMARY KEY, fixed bit(4), varying varbit(6))", [])
        check("INSERT INTO bit_input VALUES "
              "(1,'b1110','xF'),(2,'Xc','B1011'),(3,NULL,''),(4,'1111',NULL)", [])
        check("UPDATE bit_input SET fixed='x2', varying='X1' WHERE id=1", [])
        invalid = [
            ("INSERT INTO bit_input VALUES (5,'Xg','1011')", "22P02"),
            ("INSERT INTO bit_input VALUES (5,'1111','10112')", "22P02"),
            ("INSERT INTO bit_input VALUES (5,'1111','1111111')", "22001"),
            ("INSERT INTO bit_input VALUES (5,'0000','11'),(6,'001','000')", "22026"),
            ("INSERT INTO bit_input SELECT 7,B'111',B'0000'", "22026"),
            ("UPDATE bit_input SET fixed='' WHERE id=3", "22026"),
            ("UPDATE bit_input SET fixed='10101' WHERE id=1", "22026"),
            ("UPDATE bit_input SET varying='1111111' WHERE id=1", "22001"),
            ("UPDATE bit_input SET varying='111111A' WHERE id=999", "22P02"),
        ]
        for sql, state in invalid:
            expect_error(sql, state)
        check("SELECT fixed,varying FROM bit_input ORDER BY id",
              [["0010", "0001"], ["1100", "1011"], [None, ""], ["1111", None]])
        check("DROP TABLE bit_input", [])

        check("CREATE TABLE width_test(id int PRIMARY KEY, c character(4)[], "
              "b bit(3)[], v varbit(4)[], x varchar(3)[])", [])
        check("INSERT INTO width_test VALUES "
              "(1,'{abc,NULL}','{101,010}','{10,0011}','{中文}'),"
              "(2,NULL,NULL,'{}','{}')", [])
        read = "SELECT c,b,v,x FROM width_test ORDER BY id"
        empty = [None, None, "{}", "{}"]
        check(read, [['{"abc ",NULL}', "{101,010}", "{10,0011}", "{中文}"], empty])
        check("UPDATE width_test SET c='[0:1]={中,NULL}', b='{{010},{001}}', "
              "v='{1}', x='{abc}' WHERE id=1", [])
        expect_error("INSERT INTO width_test(id,b) VALUES (3,'{11}')", "22026")
        expect_error("UPDATE width_test SET b='{1111}' WHERE id=1", "22026")
        for assignment in ("c='{abcde}'", "v='{10101}'", "x='{abcd}'"):
            expect_error("UPDATE width_test SET " + assignment + " WHERE id=1", "22001")
        saved = [['[0:1]={"中   ",NULL}', "{{010},{001}}", "{1}", "{abc}"], empty]
        check(read, saved)
        if server:
            runner.restart_ours_after_crash(server, client)
            sock = server["sock"]
            check(read, saved)
        print("[BIT PROTOCOL E2E] passed")
    finally:
        if server:
            runner.stop_ours(server)
        else:
            sock.close()


if __name__ == "__main__":
    main()
