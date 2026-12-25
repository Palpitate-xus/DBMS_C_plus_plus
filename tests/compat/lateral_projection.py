"""Check direct columns, independent scans and per-row LATERAL predicates."""

import datetime
import struct


def check_lateral_projection(client, sock, query):
    def select(sql, names, oids, rows):
        messages = query(sql)
        fields = client.row_description_fields(messages)
        assert [f[0].decode() for f in fields] == names, (sql, fields)
        assert [f[3] for f in fields] == oids, (sql, fields)
        data = client.data_row_values(messages)
        expected = [[v.encode() if v is not None else None for v in row] for row in rows]
        assert data == expected, (sql, data, expected)
        return fields

    query("CREATE TABLE lat_orders(id integer, label text, sold date, quantities integer[])")
    query("CREATE TABLE lat_boxes(box integer, label text)")
    query("INSERT INTO lat_boxes VALUES (1,'red'),(2,NULL),(3,'NULL')")
    dates = [None, '2024-01-01', '2026-11-12', None]
    labels = [None, 'NULL', "O'Brien", '']
    arrays = [None, '{1,2}', '{3,NULL}', '{}']
    source = " FROM lat_orders a CROSS JOIN LATERAL "
    direct = "SELECT a.id,q.sold,q.label,q.quantities"+source+"(SELECT a.*) q ORDER BY a.id"
    mixed = ("SELECT a.id,q.sold,q.label,q.inner_label"+source+
             "(SELECT sold,a.label,b.label AS inner_label FROM lat_boxes b) q ORDER BY a.id,q.inner_label")
    names = ['id', 'sold', 'label', 'quantities']
    oids = [23, 1082, 25, 1007]
    select(direct, names, oids, [])
    select(mixed, ['id', 'sold', 'label', 'inner_label'], [23, 1082, 25, 25], [])
    # A metadata probe must not advance the sequence for a nonexistent row.
    query("CREATE SEQUENCE lat_demand")
    demand = ("SELECT q.y" + source +
              "(SELECT a.id + nextval('lat_demand') AS y) q ORDER BY a.id")
    select(demand, ['y'], [20], [])
    select("SELECT nextval('lat_demand')", ['nextval'], [20], [['1']])
    select("SELECT q.y" + source + "(SELECT nextval('lat_demand') AS y) q", ['y'], [20], [])
    select("SELECT nextval('lat_demand')", ['nextval'], [20], [['3']])
    query("INSERT INTO lat_orders VALUES (1,NULL,NULL,NULL),"
          "(2,'NULL','2024-01-01',ARRAY[1,2]),"
          "(3,'O''Brien','2026-11-12',ARRAY[3,NULL]),(4,'',NULL,ARRAY[]::integer[])")
    expected = [[str(i+1), dates[i], labels[i], arrays[i]] for i in range(4)]
    select(demand, ['y'], [20], [['5'], ['7'], ['9'], ['11']])
    fields = select(direct, names, oids, expected)
    # Both results are named id. Qualified sorting still refers to the
    # original integer key, never to the second result's text alias.
    select("SELECT a.id,q.label AS id" + source +
           "(SELECT a.label) q ORDER BY a.id,q.label",
           ['id', 'id'], [23, 25], [[key, label] for key, _, label, _ in expected])
    assert [f[2] for f in fields] == [1, 3, 2, 4], fields
    assert fields[0][1] and len({f[1] for f in fields}) == 1, fields
    select(mixed, ['id', 'sold', 'label', 'inner_label'], [23, 1082, 25, 25],
           [[key, sold, label, inner] for key, sold, label, _ in expected
            for inner in ['NULL', 'red', None]])
    select("SELECT a.id,q.sold"+source+"(SELECT sold FROM lat_boxes) q ORDER BY a.id",
           ['id', 'sold'], [23, 1082], [[key, sold] for key, sold, _, _ in expected for _ in range(3)])
    select("SELECT a.id,q.label"+source+"(SELECT a.label FROM lat_boxes a) q ORDER BY a.id,q.label",
           ['id', 'label'], [23, 25], [[str(i), text] for i in range(1, 5) for text in ['NULL', 'red', None]])
    left = ("SELECT a.id,q.label FROM lat_orders a LEFT JOIN LATERAL "
            "(SELECT box,label FROM lat_boxes) q ON a.id=q.box ORDER BY a.id")
    select(left, ['id', 'label'], [23, 25], [['1','red'], ['2',None], ['3','NULL'], ['4',None]])
    select("SELECT a.id,q.label"+source+
           "(SELECT label FROM lat_boxes WHERE box=a.id) q ORDER BY a.id",
           ['id', 'label'], [23, 25], [['1','red'], ['2',None], ['3','NULL']])

    # The column is a date in both descriptions and in every binary DataRow.
    sql = "SELECT q.sold"+source+"(SELECT a.sold) q ORDER BY a.id"
    pack = struct.pack
    parse = b'\0'+sql.encode()+b'\0'+pack('!H', 0)
    bind = b'\0\0'+pack('!HHHH', 0, 0, 1, 1)
    sock.sendall(client.typed(b'P', parse)+client.typed(b'D', b'S\0')+
                 client.typed(b'B', bind)+client.typed(b'D', b'P\0')+
                 client.typed(b'E', b'\0'+pack('!I', 0))+client.typed(b'S'))
    messages = client.read_until_ready(sock)
    assert [kind for kind, _ in messages] == [b'1', b't', b'T', b'2', b'T']+[b'D']*4+[b'C', b'Z'], messages
    for pos, fmt in ((2, 0), (4, 1)):
        assert client.row_description_fields([messages[pos]]) == [fields[1][:-1]+(fmt,)], messages
    epoch = datetime.date(2000, 1, 1)
    assert client.data_row_values(messages) == [
        [None if date is None else pack('!i', (datetime.date.fromisoformat(date)-epoch).days)]
        for date in dates], messages

    # Right rows belong to one execution only. Check a second read and rollback.
    query("SAVEPOINT lat_change")
    query("UPDATE lat_boxes SET label='blue' WHERE box=1")
    select(left, ['id', 'label'], [23, 25], [['1','blue'], ['2',None], ['3','NULL'], ['4',None]])
    query("ROLLBACK TO lat_change")
    select(left, ['id', 'label'], [23, 25], [['1','red'], ['2',None], ['3','NULL'], ['4',None]])
    query("RELEASE lat_change")
