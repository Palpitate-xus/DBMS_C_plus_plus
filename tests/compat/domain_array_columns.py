"""PostgreSQL 18 checks for a column that stores an array of domains."""
from struct import pack

from array_binary_result_protocol_e2e_test import binary_array
from session_setting_functions_protocol_e2e_test import Wire


def check_domain_array_columns(review, sql):
    client = review.client

    def single(query):
        reply = client.simple_query(review.sock, query)
        rows, state = review.runner.decode_wire_result(reply)[:2]
        assert state is None and len(rows) == 1, (query, reply)
        return rows[0]

    sql('CREATE SCHEMA inventory')
    sql('CREATE DOMAIN inventory.qty AS integer DEFAULT 7 CHECK (VALUE > 0)')
    sql('CREATE DOMAIN inventory.required AS inventory.qty NOT NULL')
    sql('CREATE DOMAIN inventory."Label" AS text CHECK (VALUE <> \'bad\')')
    sql('CREATE DOMAIN inventory.price AS numeric(6,2) CHECK (VALUE > 0)')
    sql('CREATE TABLE stock(id integer PRIMARY KEY, q inventory.required[], '
        'labels inventory."Label"[], costs inventory.price[] DEFAULT \'{1,2}\')')
    relation = int(single("SELECT oid FROM pg_class WHERE relname='stock'")[0])
    element, array = map(int, single("SELECT oid,typarray FROM pg_type WHERE typname='required' AND typtype='d'"))
    assert relation and element and array and element != array

    def check_column():
        sql(f"SELECT atttypid,attndims,atttypmod,attnotnull FROM pg_attribute "
            f"WHERE attrelid={relation} AND attname='q'", rows=[[str(array), '1', '-1', 'f']])
        sql(f"SELECT typelem FROM pg_type WHERE oid={array}", rows=[[str(element)]])
        query = 'SELECT q FROM stock WHERE id=3'
        expected = b'[-1:0][2:3]={{1,2},{3,4}}'
        reply = client.simple_query(review.sock, query)
        field = (b'q', relation, 2, array, -1, -1)
        assert client.row_description_fields(reply) == [field + (0,)], reply
        assert client.data_row_values(reply) == [[expected]], reply
        w = Wire(client, review.sock, True)
        messages = w.exchange(w.parse(query) + w.packet(b'D', b'S\0') +
                              w.bind(result_format=1) + w.describe_portal() + w.execute() + w.packet(b'S'))
        assert [k for k, _ in messages] == [b'1', b't', b'T', b'2', b'T', b'D', b'C', b'Z'], messages
        for index, fmt in ((2, 0), (4, 1)):
            assert client.row_description_fields([messages[index]]) == [field + (fmt,)], messages
        raw = binary_array(element, [pack('!i', i) for i in range(1, 5)], [(2, -1), (2, 2)])
        assert client.data_row_values(messages) == [[raw]], messages

    # A default and NOT NULL on each item do not apply to the array itself.
    sql('INSERT INTO stock(id) VALUES(1) RETURNING q,costs', rows=[[None, '{1.00,2.00}']])
    sql("""INSERT INTO stock VALUES(3,'[-1:0][2:3]={{1,2},{3,4}}',
           '{"NULL",NULL,"a,b"}','{1.234,0.011}')""")
    sql('SELECT q[0][2],cardinality(q),labels[1],labels[2],labels[3],costs[2] FROM stock WHERE id=3',
        rows=[['3', '4', 'NULL', None, 'a,b', '0.01']])
    check_column()
    sql("INSERT INTO stock(id,labels) VALUES(5,'{bad}')", state='23514')
    sql("INSERT INTO stock(id,q) VALUES(6,'{0}')", state='23514')
    sql("INSERT INTO stock(id,q) VALUES(6,'{0,bad}')", state='23514')
    sql("INSERT INTO stock(id,q) VALUES(6,'{bad,0}')", state='22P02')
    sql("INSERT INTO stock(id,q) VALUES(6,ARRAY['1'::text])", state='42804')
    sql("INSERT INTO stock(id,q) VALUES(7,'{NULL}')", state='23502')
    sql("INSERT INTO stock(id,costs) VALUES(8,'{12345}')", state='22003')
    sql("INSERT INTO stock(id,costs) VALUES(9,'{0.003}')", state='23514')
    sql("INSERT INTO stock(id,q) VALUES(10,'{1}'),(11,'{0}')", state='23514')
    sql('SELECT id FROM stock ORDER BY id', rows=[['1'], ['3']])
    sql('UPDATE stock SET q=ARRAY[5,6] WHERE id=1 RETURNING q', rows=[['{5,6}']])
    sql("UPDATE stock SET q='{NULL}' WHERE id=1", state='23502')
    sql('UPDATE stock SET q=ARRAY[0] WHERE id=1', state='23514')
    sql("UPDATE stock SET q='{0,bad}' WHERE id=1", state='23514')
    sql("UPDATE stock SET q='{bad,0}' WHERE id=1", state='22P02')
    sql("UPDATE stock SET q='{0}' WHERE id=888", state='23514')
    sql("UPDATE stock SET costs='{0.003}' WHERE id=888", state='23514')
    sql("UPDATE stock SET costs='{12345}' WHERE id=888", state='22003')
    sql("UPDATE stock SET labels='{bad}' WHERE id=888", state='23514')
    sql('SELECT q FROM stock WHERE id=1', rows=[['{5,6}']])
    sql("INSERT INTO stock(id,q) VALUES(15,ARRAY[1.5,2.6]) RETURNING q", rows=[['{2,3}']])
    sql('DROP DOMAIN inventory.required', state='2BP01')
    sql('CREATE DOMAIN inventory._required AS bigint')
    sql('CHECKPOINT')
    sql('BEGIN', ready=b'T')
    sql('UPDATE stock SET q=ARRAY[8] WHERE id=3', ready=b'T')
    if review.server:
        review.runner.restart_ours_after_crash(review.server, client)
        review.sock = review.server['sock']
    else:
        sql('ROLLBACK')
    check_column()
    sql("UPDATE stock SET q='{NULL}' WHERE id=3", state='23502')
    sql('DROP TABLE stock')
    sql('DROP DOMAIN inventory.required')
    sql('DROP DOMAIN inventory.qty')

    sql('CREATE DOMAIN inventory.short AS varchar(3)')
    sql('CREATE TABLE tags(label inventory.short[])')
    sql("UPDATE tags SET label='{abcd}'", state='22001')
    sql("SELECT '{abcd}'::inventory.short[]", state='22001')
    sql("SELECT ARRAY['abcd']::inventory.short[]", rows=[['{abc}']])

    sql("SELECT '{abc }'::inventory.short[]", rows=[['{abc}']])
    sql('CREATE DOMAIN inventory.mask AS bit(2)')
    sql("SELECT '{111}'::inventory.mask[]", state='22026')
    sql("SELECT ARRAY[B'111']::inventory.mask[]", rows=[['{11}']])

    # The counter makes both a duplicate check and a skipped check observable.
    sql('CREATE SEQUENCE public.element_calls')
    sql("CREATE DOMAIN inventory.counted AS integer CHECK (nextval('public.element_calls')>0)")
    sql('CREATE TABLE received(id integer, parts inventory.counted[])')
    for query, count in [
        ("INSERT INTO received VALUES(1,'{1,2,NULL}')", 3),
        ("INSERT INTO received VALUES(2,ARRAY[1,2]::inventory.counted[])", 5),
        ("INSERT INTO received VALUES(3,ARRAY[1,2])", 7),
        ("INSERT INTO received SELECT * FROM received", 7),
        ("UPDATE received SET id=id+1", 7),
        ("UPDATE received SET parts=parts", 7),
        ("UPDATE received SET parts=ARRAY[3,4]::inventory.counted[] WHERE id=2", 11),
        ("UPDATE received SET parts='{5,6}'", 13),
        ("UPDATE received SET parts=ARRAY[3,4]", 25),
    ]:
        sql(query)
        sql("SELECT currval('public.element_calls')", rows=[[str(count)]])

    # Once a trigger replaces a checked literal, its replacement must be
    # validated too. A bad replacement rolls back earlier rows in this UPDATE.
    sql('CREATE TABLE orders(id integer PRIMARY KEY, q inventory.price[])')
    sql("INSERT INTO orders VALUES(1,'{1,2}'),(2,'{4,5}')")
    sql("""CREATE FUNCTION change_qty() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.id=1 THEN NEW.q := '{9,8}'; END IF;
            IF NEW.id=2 THEN NEW.q := '{0,8}'; END IF;
            RETURN NEW;
        END $$""")
    sql("""CREATE TRIGGER change_qty BEFORE UPDATE ON orders
           FOR EACH ROW EXECUTE FUNCTION change_qty()""")
    sql("UPDATE orders SET q='{3,4}' WHERE id=1 RETURNING q", rows=[['{9.00,8.00}']])
    sql("UPDATE orders SET q='{0,4}' WHERE id=1", state='23514')
    sql("UPDATE orders SET q='{3,4}'", state='23514')
    sql("SELECT q FROM orders ORDER BY id", rows=[['{9.00,8.00}'], ['{4.00,5.00}']])

    # Each qualified trigger function keeps its own schema, including when
    # two functions have the same name and are cached in one statement.
    sql('DROP TRIGGER change_qty ON orders')
    sql("""CREATE FUNCTION inventory.change_qty() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.id=2 THEN NEW.q := '{7,8}'; END IF;
            RETURN NEW;
        END $$""")
    sql("""CREATE TRIGGER adjust BEFORE UPDATE ON orders
           FOR EACH ROW EXECUTE PROCEDURE inventory.change_qty()""")
    sql("UPDATE orders SET q='{2,3}'")
    sql("SELECT q FROM orders ORDER BY id", rows=[['{2.00,3.00}'], ['{7.00,8.00}']])
    sql("""CREATE TRIGGER check_qty BEFORE UPDATE ON orders
           FOR EACH ROW EXECUTE FUNCTION public.change_qty()""")
    sql("UPDATE orders SET q='{2,3}'", state='23514')
    sql("SELECT q FROM orders ORDER BY id", rows=[['{2.00,3.00}'], ['{7.00,8.00}']])
    sql('DROP TRIGGER check_qty ON orders')
    sql('CHECKPOINT')
    if review.server:
        review.runner.restart_ours_after_crash(review.server, client)
        review.sock = review.server['sock']
    sql("UPDATE orders SET q='{1,1}' WHERE id=2 RETURNING q", rows=[['{7.00,8.00}']])
