#!/usr/bin/env python3
"""A resolved pg_catalog array keeps its element type across search_path changes."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array, numeric
from compat.binary_copy import BinaryCopy
from compat.array_slice import check_array_slices
from compat.array_update import check_array_updates
from compat.domain_array_columns import check_domain_array_columns
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def check_domain_elements(review, sql):
    client = review.client
    path = 'SET search_path=amounts,pg_catalog'
    sql('CREATE SCHEMA amounts')
    sql('CREATE DOMAIN amounts.words AS text')
    sql('CREATE DOMAIN amounts.ratio AS float8')
    sql('CREATE DOMAIN amounts.text AS integer')
    sql('CREATE DOMAIN amounts.units AS integer CHECK (VALUE>0)')
    sql('CREATE DOMAIN amounts.required_units AS amounts.units NOT NULL')
    sql('CREATE DOMAIN amounts."Units" AS numeric(8,2) CHECK (VALUE>0)')
    sql('CREATE SEQUENCE public.check_count')
    sql("CREATE DOMAIN amounts.counted AS integer CHECK (nextval('public.check_count')>0)")
    for name in ('real', 'float4', 'double precision', 'float8', 'numeric'):
        sql(f'CREATE DOMAIN amounts."{name}" AS integer CHECK (VALUE>0)')
    sql(path)

    # Later names in search_path must not change an existing domain's base type.
    sql("SELECT 'hello'::words", rows=[['hello']])
    sql("SELECT ARRAY['hello']::words[]", rows=[['{hello}']])
    sql("SELECT '{hello}'::words[]", rows=[['{hello}']])
    sql("SELECT (-2.5)::ratio", rows=[['-2.5']])
    sql("SELECT ARRAY[-2.5]::ratio[]", rows=[['{-2.5}']])
    sql("SELECT '{-2.5}'::ratio[]", rows=[['{-2.5}']])

    def catalog(name):
        reply = client.simple_query(review.sock,
            f"SELECT oid,typarray FROM pg_type WHERE typname='{name}' AND typtype='d'")
        rows, state = review.runner.decode_wire_result(reply)[:2]
        assert state is None and len(rows) == 1, (name, reply)
        element, array = map(int, rows[0])
        assert element and array and element != array
        sql(f'SELECT typelem FROM pg_type WHERE oid={array}', rows=[[str(element)]])
        return element, array

    def check(expression, oid, text, binary=None):
        query = f'SELECT {expression} AS v'
        reply = client.simple_query(review.sock, query)
        assert client.row_description_fields(reply) == [(b'v', 0, 0, oid, -1, -1, 0)], (query, reply)
        assert client.data_row_values(reply) == [[text]], (query, reply)
        assert reply[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')]
        if binary is None and text is not None:
            return
        msg = client.typed
        review.sock.sendall(msg(b'P', b'\0' + query.encode() + bytes(3)) + msg(b'D', b'S\0') +
                            msg(b'B', bytes(6) + pack('!hh', 1, 1)) + msg(b'D', b'P\0') +
                            msg(b'E', bytes(5)) + msg(b'S', b''))
        reply = client.read_until_ready(review.sock)
        assert [k for k, _ in reply] == [b'1', b't', b'T', b'2', b'T', b'D', b'C', b'Z'], (query, reply)
        for index, fmt in ((2, 0), (4, 1)):
            assert client.row_description_fields([reply[index]]) == [(b'v', 0, 0, oid, -1, -1, fmt)]
        assert client.data_row_values(reply) == [[binary]], (query, reply)
        assert reply[-2:] == [(b'C', b'SELECT 1\0'), (b'Z', b'I')]

    element, array = catalog('units')
    decimal, decimals = catalog('Units')
    one, two = pack('!i', 1), pack('!i', 2)
    pair = binary_array(element, [one, two])
    check('ARRAY[1,2]::units[]', array, b'{1,2}', pair)
    check('CAST(ARRAY[1,NULL] AS amounts.units[])', array, b'{1,NULL}', binary_array(element, [one, None]))
    check('NULL::units[]', array, None)
    check('ARRAY[]::units[]', array, b'{}', binary_array(element, []))
    check('ARRAY[[1,2],[1,2]]::units[]', array, b'{{1,2},{1,2}}',
          binary_array(element, [one, two, one, two], [(2, 1), (2, 1)]))
    check("'[-1:0]={1,2}'::units[]", array, b'[-1:0]={1,2}', binary_array(element, [one, two], [(2, -1)]))
    check('ARRAY[1::units,2]::units[]', array, b'{1,2}', pair)
    check('ARRAY[1,2]::integer[]::units[]', array, b'{1,2}', pair)
    check('ARRAY[1,2]::amounts."Units"[]', decimals, b'{1.00,2.00}',
          binary_array(decimal, [numeric('1.00'), numeric('2.00')]))
    for name in ('real', 'float4', 'double precision', 'float8', 'numeric'):
        elem, arr = catalog(name)
        for spelling in (f'"{name}"', f'amounts."{name}"'):
            check(f'ARRAY[1,2]::{spelling}[]', arr, b'{1,2}', binary_array(elem, [one, two]))
        if name in ('float4', 'float8'):
            check(f'ARRAY[1,2]::{name}[]', arr, b'{1,2}', binary_array(elem, [one, two]))
    for name, oid in [('pg_catalog.float4', 1021), ('pg_catalog.float8', 1022),
                      ('pg_catalog.numeric', 1231), ('real', 1021), ('double precision', 1022), ('numeric', 1231)]:
        check(f'ARRAY[0,2]::{name}[]', oid, b'{0,2}')
    sql('SELECT ARRAY[1,0]::units[]', state='23514')
    sql("SELECT '{1,0}'::units[]", state='23514')
    sql('SELECT ARRAY[1,NULL]::required_units[]', state='23502')
    sql('SELECT ARRAY[0]::units[] LIMIT 0', rows=[])
    for expr, count in [('ARRAY[1,2,NULL]::counted[]', 3), ("'{1,2}'::counted[]", 5),
                        ('ARRAY[[1,2],[3,4]]::counted[]', 9), ('ARRAY[1,2]::counted[] LIMIT 0', 9)]:
        sql('SELECT ' + expr)
        sql("SELECT currval('public.check_count')", rows=[[str(count)]])
    # The generated array can move without changing its OID.
    sql('CREATE DOMAIN amounts._units AS bigint')
    assert catalog('units') == (element, array)
    check("'{1,2}'::amounts.__units", array, b'{1,2}', pair)
    sql('CHECKPOINT')
    sql('BEGIN', ready=b'T')
    sql('DROP DOMAIN amounts.required_units', ready=b'T')
    sql('DROP DOMAIN amounts.units', ready=b'T')
    if review.server:
        review.runner.restart_ours_after_crash(review.server, client)
        review.sock = review.server['sock']
    else:
        sql('ROLLBACK')
    sql(path)
    assert catalog('units') == (element, array)
    check('ARRAY[1,2]::units[]', array, b'{1,2}', pair)
    sql('SELECT ARRAY[1,NULL]::required_units[]', state='23502')
    sql('DROP DOMAIN amounts.required_units')
    sql('DROP DOMAIN amounts.units')
    sql(f'SELECT oid FROM pg_type WHERE oid IN ({element},{array})', rows=[])
    sql('RESET search_path')


def check_scalar_targets(review):
    builtin = "SET search_path=pg_catalog,masks"
    domain = "SET search_path=masks,pg_catalog"
    table = " FROM masks.cast_rows"
    fields = [("v", 25)]
    for extended in (False, True):
        w = Wire(review.client, review.sock, extended)
        w.command(builtin, "SET")
        for expr in ("raw::text", "CAST(raw AS text)"):
            query = f"SELECT {expr} AS v" + table
            w.query(query + " ORDER BY id", rows=[("ok",), ("deny",), (None,), ("汉字x",)],
                    fields=fields, tag="SELECT 4")
            w.command(domain, "SET")
            w.query(query + " WHERE id=2", state="23514", tag=None)
            w.query(query + " LIMIT 0", fields=fields, tag="SELECT 0")
            w.query(query + " WHERE id=3", rows=[(None,)], fields=fields)
            w.command("BEGIN", "BEGIN", b"T")
            w.command("SET LOCAL search_path=pg_catalog,masks", "SET", b"T")
            w.query(query + " WHERE id=2", rows=[("deny",)], fields=fields, ready=b"T")
            w.command("ROLLBACK", "ROLLBACK")
            w.query(query + " WHERE id=2", state="23514", tag=None)
            w.command(builtin, "SET")
    # Changing the path between fetches must not change the active portal.
    w.command("BEGIN", "BEGIN", b"T")
    query = "SELECT raw::text AS a, CAST(raw AS text) AS b" + table + " ORDER BY id"
    reply = w.exchange(w.parse(query, b"casts") + w.packet(b"B", b"rows\0casts\0" + bytes(6)) +
                       w.packet(b"E", b"rows\0" + pack("!I", 1)) + w.packet(b"S"))
    assert w.client.data_row_values(reply) == [[b"ok", b"ok"]], reply
    assert reply[-2:] == [(b"s", b""), (b"Z", b"T")], reply
    w.command("SET LOCAL search_path=masks,pg_catalog", "SET", b"T")
    reply = w.exchange(w.packet(b"E", b"rows\0" + bytes(4)) + w.packet(b"S"))
    w.check(query, reply, rows=[("deny", "deny"), (None, None), ("汉字x", "汉字x")],
            tag="SELECT 3", ready=b"T")
    w.command("ROLLBACK", "ROLLBACK")
    assert w.exchange(w.packet(b"C", b"Scasts\0") + w.packet(b"S")) == [(b"3", b""), (b"Z", b"I")]
    w.command(domain, "SET")
    w.query("SELECT raw::pg_catalog.text AS v, CAST(raw AS varchar(2)) AS short" + table +
            " ORDER BY id", rows=[("ok", "ok"), ("deny", "de"), (None, None), ("汉字x", "汉字")],
            fields=[("v", 25), ("short", 1043)], tag="SELECT 4")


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
        check_domain_elements(review, sql)
        check_domain_array_columns(review, sql)
        check_array_updates(review, sql)
        check_array_slices(review, sql)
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
        sql("CREATE TABLE masks.cast_rows (id integer PRIMARY KEY, raw pg_catalog.text)")
        sql("INSERT INTO masks.cast_rows VALUES (1,'ok'),(2,'deny'),(3,NULL),(4,'汉字x')")
        check_scalar_targets(review)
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
        check_scalar_targets(review)
        print("Array cast namespace checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
