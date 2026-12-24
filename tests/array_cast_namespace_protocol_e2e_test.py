#!/usr/bin/env python3
"""A resolved pg_catalog array keeps its element type across search_path changes."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array
from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review


def main():
    review = Review("ARRAY_CAST_NAMESPACE")
    client = review.client
    commands = BinaryCopy(review, "samples")
    sql = commands.command

    def parameter(format_code, value):
        message = client.typed
        parse = b"\0SELECT $1 AS a\0" + pack("!hI", 1, 1009)
        bind = b"\0\0" + pack("!hhhi", 1, format_code, 1, len(value)) + value + pack("!hh", 1, 1)
        review.sock.sendall(message(b"P", parse) + message(b"B", bind) + message(b"D", b"P\0")
                            + message(b"E", bytes(5)) + message(b"S", b""))
        reply = client.read_until_ready(review.sock)
        assert [k for k, _ in reply] == [b"1", b"2", b"T", b"D", b"C", b"Z"], reply
        assert client.row_description_fields(reply)[0][3:] == (1009, -1, -1, 1), reply
        assert client.data_row_values(reply) == [[wire]], reply
        assert reply[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")]

    wire = binary_array(25, [b"deny", None, b"NULL", "中,文".encode()], [(2, -1), (2, 3)])
    literal = '[-1:0][3:4]={{deny,NULL},{"NULL","中,文"}}'
    path = "SET search_path TO masks,pg_catalog"
    read = "SELECT raw::pg_catalog.text[] FROM masks.samples WHERE id=1"
    try:
        sql("CREATE TABLE cells (id integer, raw text, note text)")
        sql("INSERT INTO cells VALUES (1,'{1,2,NULL}', '{3}')")
        sql("CREATE ROLE cell_reader")
        sql("GRANT SELECT(raw) ON cells TO cell_reader")
        sql("SET ROLE cell_reader")
        for expression, name, oid in [
            ("raw::pg_catalog.text[]", b"raw", 1009),
            ("CAST(raw AS pg_catalog.text[])", b"raw", 1009),
            ("cells.raw::pg_catalog.int4[] AS numbers", b"numbers", 1007),
        ]:
            reply = client.simple_query(review.sock, f"SELECT {expression} FROM cells")
            assert client.row_description_fields(reply) == [(name, 0, 0, oid, -1, -1, 0)], reply
            assert client.data_row_values(reply) == [[b"{1,2,NULL}"]], reply
            assert reply[-2:] == [(b"C", b"SELECT 1\0"), (b"Z", b"I")], reply
        sql("SELECT note::pg_catalog.text[] FROM cells", state="42501")
        sql("SELECT raw::text[] FROM cells WHERE id=1", state="42501")
        sql("SELECT raw::text[] FROM cells ORDER BY note", state="42501")
        sql("RESET ROLE")
        sql("SELECT missing::text[] FROM cells", state="42703")
        sql("CREATE SCHEMA masks")
        sql("CREATE TABLE masks.samples (id integer PRIMARY KEY, raw pg_catalog.text)")
        sql(f"INSERT INTO masks.samples VALUES (1,'{literal}')")
        sql("CREATE DOMAIN masks.text AS pg_catalog.text CHECK (VALUE <> 'deny')")
        sql("CREATE DOMAIN masks.uuid AS pg_catalog.text CHECK (VALUE <> 'deny')")
        sql(path)
        sql("SELECT 'deny'::text", state="23514")
        sql("SELECT 'deny'::pg_catalog.text", rows=[["deny"]])
        sql(read, rows=[[literal]])
        sql("SELECT CAST(raw AS pg_catalog.text[]) FROM masks.samples", rows=[[literal]])
        sql(f"SELECT '{literal}'::pg_catalog._text", rows=[[literal]])
        sql("SELECT '{deny}'::pg_catalog.uuid[]", state="22P02")
        sql("SELECT '{deny}'::pg_catalog._uuid", state="22P02")
        sql("SELECT '{deny,NULL}'::pg_catalog.varchar[]::pg_catalog.text[]", rows=[["{deny,NULL}"]])
        sql(r"""SELECT '{"a\"b","c\\d",n\ull,"", NULL}'::pg_catalog.text[]""",
            rows=[[r'{"a\"b","c\\d","null","",NULL}']])
        sql("SELECT '{0x10,1_024,-32768,NULL}'::smallint[]", rows=[["{16,1024,-32768,NULL}"]])
        sql("SELECT '{9223372036854775808}'::bigint[]", state="22003")
        sql("SELECT '{1,bad}'::integer[]", state="22P02")
        parameter(0, literal.encode())
        parameter(1, wire)
        sql("BEGIN", ready=b"T")
        sql("UPDATE masks.samples SET raw='{changed}' WHERE id=1", ready=b"T")
        sql(read, rows=[["{changed}"]], ready=b"T")
        if review.server:
            review.runner.restart_ours_after_crash(review.server, client)
            review.sock = review.server["sock"]
        else:
            sql("ROLLBACK")
        sql(path)
        sql(read, rows=[[literal]])
        sql("SELECT 'deny'::text", state="23514")
        parameter(1, wire)
        print("Array cast namespace checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
