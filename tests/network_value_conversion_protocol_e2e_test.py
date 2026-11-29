#!/usr/bin/env python3
"""Typed INET/CIDR conversions, common values, assignments and wire bytes."""
import importlib.util
import ipaddress
from pathlib import Path
import socket
import struct
import sys
import uuid


def main():
    root = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("network_conversion_runner",root / "tests/compat/pg_diff_runner.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    client = runner.load_protocol_client()
    reference = "--reference18" in sys.argv[1:]
    if reference:
        host,port,user,database,password = runner._reference_connection_settings()
        sock = socket.create_connection((host,port),timeout=120)
        client.startup_reference(sock,user,database,password)
        runner.verify_reference_version(client,sock)
        server = {"sock":sock}
    else:
        server = runner.start_ours(client)
        sock = server["sock"]
    checks,failures = 0,[]

    def check(label,ok,observed):
        nonlocal checks
        checks += 1
        if not ok:
            failures.append((label,observed))
            print("NETWORK_CONVERSION_FAILURE",label,repr(observed),flush=True)

    def expect(label,sql,rows=None,oids=None,state=None):
        result = runner.decode_wire_result(client.simple_query(sock,sql),include_types=True)
        ok = result[1] == state
        if state:
            ok = ok and result[0] == [] and result[4] is None
        else:
            if rows is not None: ok = ok and result[0] == rows
            if oids is not None: ok = ok and result[5] == oids
        check(label,ok,result)

    def parameter(raw,canonical,input_binary,output_binary):
        source = ipaddress.ip_interface(raw) if raw is not None else None
        if source is None:
            payload = b""
        elif input_binary:
            address = source.ip.packed
            payload = bytes([2 if source.version==4 else 3,source.network.prefixlen,0,len(address)]) + address
        else:
            payload = raw.encode()
        parse = b"\0SELECT $1::cidr\0" + struct.pack("!HI",1,869)
        bind = (b"\0\0" + struct.pack("!HHH",1,int(input_binary),1) +
                struct.pack("!i",-1 if source is None else len(payload)) + payload +
                struct.pack("!HH",1,int(output_binary)))
        sock.sendall(client.typed(b"P",parse) + client.typed(b"B",bind) +
                     client.typed(b"D",b"P\0") + client.typed(b"E",b"\0"+struct.pack("!I",0)) + client.typed(b"S"))
        messages = client.read_until_ready(sock)
        label = "INET parameter to CIDR " + repr(raw) + " formats " + str((input_binary,output_binary))
        if output_binary:
            if source is None:
                expected = struct.pack("!Hi",1,-1)
            else:
                network = source.network
                address = network.network_address.packed
                wire = bytes([2 if source.version==4 else 3,network.prefixlen,1,len(address)]) + address
                expected = struct.pack("!Hi",1,len(wire)) + wire
            errors = [client.diagnostic_fields(body) for tag,body in messages if tag==b"E"]
            rows = [body for tag,body in messages if tag==b"D"]
            fields = client.row_description_fields(messages) if any(tag==b"T" for tag,_ in messages) else []
            check(label,not errors and rows==[expected] and len(fields)==1 and
                  fields[0][3]==650 and fields[0][6]==1,(errors,rows,fields))
        else:
            result = runner.decode_wire_result(messages,include_types=True)
            check(label,result[1] is None and result[0]==[[canonical]] and result[5]==[650],result)

    try:
        # Every valid prefix, including non-byte masks and zero/full width.
        # These exact values were independently checked against actual 180006.
        for address in ("203.0.113.129","2001:db8:abcd:1234:fe80:dead:beef:1235"):
            maximum = ipaddress.ip_address(address).max_prefixlen
            for prefix in range(maximum+1):
                value = address+"/"+str(prefix)
                network = ipaddress.ip_network(value,strict=False)
                cidr = str(network)
                inet = str(network.network_address) if prefix==maximum else cidr
                expect("INET to CIDR "+value,"SELECT '"+value+"'::inet::cidr",[[cidr]],[650])
                expect("COALESCE CIDR to INET "+value,
                       "SELECT COALESCE(NULL::inet,'"+cidr+"'::cidr)",[[inet]],[869])
                expect("VALUES common INET "+value,
                       "VALUES('"+cidr+"'::cidr),(NULL::inet)",[[inet],[None]],[869])
        expect("NULL INET to CIDR","SELECT NULL::inet::cidr",[[None]],[650])
        expect("NULL CIDR to INET","SELECT NULL::cidr::inet",[[None]],[869])
        expect("CASE existing positive",
               "SELECT CASE WHEN true THEN '192.0.2.129/32'::cidr ELSE NULL::inet END",[["192.0.2.129"]],[869])
        expect("COALESCE first INET positive",
               "SELECT COALESCE('192.0.2.129/24'::inet,'192.0.2.0/24'::cidr)",[["192.0.2.129/24"]],[869])
        expect("COALESCE all NULL common INET","SELECT COALESCE(NULL::cidr,NULL::inet)",[[None]],[869])
        expect("COALESCE all NULL CIDR","SELECT COALESCE(NULL::cidr,NULL::cidr)",[[None]],[650])
        expect("COALESCE CIDR first IPv4",
               "SELECT COALESCE('192.0.2.129/32'::cidr,NULL::inet)",[["192.0.2.129"]],[869])
        expect("COALESCE CIDR first IPv6",
               "SELECT COALESCE('2001:db8::1234/128'::cidr,NULL::inet)",[["2001:db8::1234"]],[869])
        expect("COALESCE UNKNOWN INET","SELECT COALESCE(NULL::inet,'192.0.2.129')",[["192.0.2.129"]],[869])
        expect("COALESCE UNKNOWN CIDR","SELECT COALESCE(NULL::cidr,'192.0.2.0/24')",[["192.0.2.0/24"]],[650])
        for expression in ("COALESCE('192.0.2.129'::inet,'invalid')",
                           "COALESCE(NULL::inet,'invalid')"):
            expect("COALESCE bad UNKNOWN","SELECT "+expression,[],state="22P02")
        expect("COALESCE bad UNKNOWN zero rows",
               "SELECT COALESCE('192.0.2.129'::inet,'invalid') WHERE false",[],state="22P02")
        expect("COALESCE bad UNKNOWN discarded branch",
               "SELECT CASE WHEN false THEN COALESCE(NULL::inet,'invalid') ELSE NULL::inet END",[],state="22P02")
        expect("COALESCE NULL reverse order","SELECT COALESCE(NULL::inet,NULL::cidr)",[[None]],[869])
        for kind in ("inet","cidr"):
            for source in ("text","name","integer","macaddr","boolean"):
                expression = "COALESCE(NULL::"+kind+",NULL::"+source+")"
                expect("COALESCE absent implicit input "+kind+"/"+source,"SELECT "+expression,[],state="42804")
                expect("COALESCE absent input zero rows "+kind+"/"+source,
                       "SELECT "+expression+" WHERE false",[],state="42804")
                expect("COALESCE absent input discarded branch "+kind+"/"+source,
                       "SELECT CASE WHEN false THEN "+expression+" ELSE NULL::"+kind+" END",[],state="42804")
        for raw,canonical in (("192.0.2.129/24","192.0.2.0/24"),
                              ("192.0.2.129/25","192.0.2.128/25"),
                              ("255.255.255.255/0","0.0.0.0/0"),
                              ("2001:db8::1235/127","2001:db8::1234/127"),
                              ("2001:db8::1234/0","::/0"),
                              ("::ffff:192.0.2.129/120","::ffff:192.0.2.0/120")):
            for input_binary in (False,True):
                for output_binary in (False,True):
                    parameter(raw,canonical,input_binary,output_binary)
        for input_binary in (False,True):
            parameter(None,None,input_binary,True)
        cases = (("inet","cidr","192.0.2.129/24","192.0.2.0/24"),
                 ("inet","cidr","2001:db8::1234/64","2001:db8::/64"),
                 ("cidr","inet","192.0.2.129/32","192.0.2.129"),
                 ("cidr","inet","2001:db8::1234/128","2001:db8::1234"))
        for source,target,raw,canonical in cases:
            suffix = uuid.uuid4().hex[:10]
            table,inputs = "network_value_t_"+suffix,"network_value_s_"+suffix
            oid = 650 if target=="cidr" else 869
            value = "'"+raw+"'::"+source
            expect("target setup",f"CREATE TEMP TABLE {table}(id INTEGER PRIMARY KEY,v {target})",[])
            expect("source setup",f"CREATE TEMP TABLE {inputs}(id INTEGER PRIMARY KEY,v {source})",[])
            expect("source row",f"INSERT INTO {inputs} VALUES(1,{value})",[])
            expect("VALUES assignment",f"INSERT INTO {table} VALUES(1,{value}) RETURNING v",[[canonical]],[oid])
            expect("direct SELECT assignment",f"INSERT INTO {table} SELECT 2,{value} RETURNING v",[[canonical]],[oid])
            expect("column SELECT assignment",f"INSERT INTO {table} SELECT id+100,v FROM {inputs} RETURNING v",
                   [[canonical]],[oid])
            expect("update seed",f"INSERT INTO {table} VALUES(3,'10.0.0.0/8'::{target})",[])
            expect("UPDATE assignment",f"UPDATE {table} SET v={value} WHERE id=3 RETURNING v",[[canonical]],[oid])
            expect("conflict assignment",
                   f"INSERT INTO {table} VALUES(3,'10.0.0.0/8'::{target}) ON CONFLICT(id) DO UPDATE SET v={value} RETURNING v",
                   [[canonical]],[oid])
            expect("update reset",f"UPDATE {table} SET v='10.0.0.0/8'::{target} WHERE id=3",[])
            expect("UPDATE FROM assignment",
                   f"UPDATE {table} SET v=s.v FROM {inputs} s WHERE {table}.id=3 AND s.id=1 RETURNING {table}.v",
                   [[canonical]],[oid])
            expect("TEXT NULL not assignment",f"INSERT INTO {table} VALUES(2000,NULL::text)",[],state="42804")
            expect("TEXT zero-row not assignment",f"INSERT INTO {table} SELECT 2001,NULL::text WHERE false",[],state="42804")
            expect("TEXT zero-row update not assignment",f"UPDATE {table} SET v=NULL::text WHERE false",[],state="42804")
            expect("invalid later row atomic input",
                   f"INSERT INTO {table} VALUES(2001,{value}),(2002,'invalid'::{source})",[],state="22P02")
            expect("complete persisted values",f"SELECT id,v FROM {table} ORDER BY id",
                   [[str(key),canonical] for key in (1,2,3,101)],[23,oid])
        for initial,incoming,canonical in (("192.0.2.129/24","192.0.2.130/25","192.0.2.128/25"),
                                           ("2001:db8::1234/64","2001:db8::1235/127","2001:db8::1234/127")):
            table = "network_excluded_"+uuid.uuid4().hex[:10]
            expect("EXCLUDED target setup",f"CREATE TEMP TABLE {table}(id INTEGER PRIMARY KEY,h INET,v CIDR)",[])
            expect("EXCLUDED seed",f"INSERT INTO {table} VALUES(1,'{initial}','10.0.0.0/8')",[])
            expect("EXCLUDED actual typed INET assignment",
                   f"INSERT INTO {table} VALUES(1,'{incoming}','10.0.0.0/8') ON CONFLICT(id) DO UPDATE SET v=excluded.h RETURNING v,h",
                   [[canonical,initial]],[650,869])
            expect("EXCLUDED typed NULL assignment",
                   f"INSERT INTO {table} VALUES(1,NULL,'10.0.0.0/8') ON CONFLICT(id) DO UPDATE SET v=excluded.h RETURNING v,h",
                   [[None,initial]],[650,869])
            expect("EXCLUDED untaken assignment",
                   f"INSERT INTO {table} VALUES(2,'{incoming}','{canonical}') ON CONFLICT(id) DO UPDATE SET v=excluded.h RETURNING v,h",
                   [[canonical,incoming]],[650,869])
            for source in ("text","name","integer"):
                for key in (1,3):
                    expect("conflict typed input rejected before taken/untaken path "+source+"/"+str(key),
                           f"INSERT INTO {table} VALUES({key},'{initial}','10.0.0.0/8') ON CONFLICT(id) DO UPDATE SET v=NULL::{source}",
                           [],state="42804")
            for key in (1,3):
                expect("conflict bad UNKNOWN rejected before taken/untaken path "+str(key),
                       f"INSERT INTO {table} VALUES({key},'{initial}','10.0.0.0/8') ON CONFLICT(id) DO UPDATE SET v='192.0.2.129/24'",
                       [],state="22P02")
            expect("EXCLUDED complete stored rows",f"SELECT id,v,h FROM {table} ORDER BY id",
                   [["1",None,initial],["2",canonical,incoming]],[23,650,869])
        addresses = "network_output_" + uuid.uuid4().hex[:10]
        expect("address column setup", f"CREATE TEMP TABLE {addresses}(id integer PRIMARY KEY,h inet,n cidr)", [])
        expect("stored output values", f"INSERT INTO {addresses} VALUES (1,'192.0.2.7','192.0.2.0/24'),"
               "(2,'::1','::1'),(3,NULL,NULL)", [])
        expect("ordinary and explicit text output",
               f"SELECT h,h::text,n,n::text FROM {addresses} ORDER BY id",
               [["192.0.2.7","192.0.2.7/32","192.0.2.0/24","192.0.2.0/24"],
                ["::1","::1/128","::1/128","::1/128"],[None,None,None,None]], [869,25,650,25])
        expect("length applies to the address including its mask",
               f"SELECT h::varchar(11),CAST(h AS char(10)) FROM {addresses} ORDER BY id",
               [["192.0.2.7/3","192.0.2.7/"],["::1/128","::1/128   "],[None,None]], [1043,1042])
        expect("qualified target and a comparison using the full address",
               f"SELECT h::pg_catalog.text,h::text = '192.0.2.7/32' FROM {addresses} ORDER BY id",
               [["192.0.2.7/32","t"],["::1/128","f"],[None,None]], [25,16])
        exported = "exported_" + uuid.uuid4().hex[:10]
        expect("character destinations", f"CREATE TEMP TABLE {exported}(id integer,t text,v varchar(50),c char(12))", [])
        expect("assign network columns", f"INSERT INTO {exported} SELECT id,h,n,h FROM {addresses}", [])
        expect("persisted network text", f"SELECT t,v,c FROM {exported} ORDER BY id",
               [["192.0.2.7/32","192.0.2.0/24","192.0.2.7/32"],["::1/128","::1/128","::1/128     "],
                [None,None,None]], [25,1043,1042])
        expect("update a character column", f"UPDATE {exported} SET t='::1'::inet WHERE id=1 RETURNING t",
               [["::1/128"]], [25])
        expect("oversized address assignment fails", f"UPDATE {exported} SET c='2001:db8::1234'::inet WHERE id=1",
               [], state="22001")
        expect("rejected update preserves the old value", f"SELECT c FROM {exported} WHERE id=1",
               [["192.0.2.7/32"]], [1042])
        for declaration,state in (("varchar(0)","22023"),("text(3)","42601")):
            sql = f"SELECT CAST(h AS {declaration}) FROM {addresses} WHERE false"
            sock.sendall(client.typed(b"P",b"bad_network_cast\0"+sql.encode()+b"\0\0\0")+client.typed(b"S"))
            frames = client.read_until_ready(sock)
            check(("invalid network cast at Parse",declaration),[k for k,_ in frames] == [b"E",b"Z"] and
                  client.diagnostic_fields(frames[0][1]).get(b"C") == state.encode() and frames[-1] == (b"Z",b"I"),frames)
        for address in ("192.0.2.7","2001:db8::1","192.0.2.7/24",None):
            ip = None if address is None else ipaddress.ip_interface(address)
            for binary_input in (False,True):
                if ip is None:
                    payload = None
                elif binary_input:
                    raw = ip.ip.packed
                    payload = bytes([2 if ip.version == 4 else 3, ip.network.prefixlen, 0, len(raw)]) + raw
                else:
                    payload = address.encode()
                for expression in (b"$1::text", b"text($1)", b"pg_catalog.text($1)"):
                    parse = b"\0SELECT " + expression + b" AS v\0" + struct.pack("!HI", 1, 869)
                    for binary_output in (False,True):
                        bind = b"\0\0" + struct.pack("!HHHi", 1, int(binary_input), 1, -1 if payload is None else len(payload))
                        bind += (payload or b"") + struct.pack("!HH", 1, int(binary_output))
                        sock.sendall(client.typed(b"P",parse) + client.typed(b"B",bind) +
                                     client.typed(b"D",b"P\0") + client.typed(b"E",b"\0"+struct.pack("!I",0)) + client.typed(b"S"))
                        frames = client.read_until_ready(sock)
                        fields = client.row_description_fields(frames) if any(k == b"T" for k,_ in frames) else []
                        expected = None if ip is None else str(ip).encode()
                        check(("address parameter as text",expression,address,binary_input,binary_output),
                              [k for k,_ in frames] == [b"1",b"2",b"T",b"D",b"C",b"Z"] and
                              fields == [(b"v",0,0,25,-1,-1,int(binary_output))] and
                              client.data_row_values(frames) == [[expected]] and
                              frames[-2:] == [(b"C",b"SELECT 1\0"),(b"Z",b"I")], (fields,frames))
        expect("function spelling preserves the mask and NULL", f"SELECT text(h),pg_catalog.text(n) FROM {addresses} ORDER BY id",
               [["192.0.2.7/32","192.0.2.0/24"],["::1/128","::1/128"],[None,None]], [25,25])
        schema = "text_lookup_" + uuid.uuid4().hex[:10]
        expect("create function namespace", f"CREATE SCHEMA {schema}", [])
        expect("create address domain", f"CREATE DOMAIN {schema}.host AS inet", [])
        domain_rows = "domain_rows_" + uuid.uuid4().hex[:10]
        expect("table with domain and address columns",
               f"CREATE TEMP TABLE {domain_rows}(id int PRIMARY KEY, d {schema}.host, h inet)", [])
        expect("stored domain values", f"INSERT INTO {domain_rows} VALUES (1,'::1','192.0.2.7'),(2,NULL,NULL)", [])
        for arg, label in (("inet","user inet"),(f"{schema}.host","user domain"),("varchar","user varchar")):
            expect("create " + label, f"CREATE FUNCTION {schema}.text(p {arg}) RETURNS text LANGUAGE SQL "
                   f"AS $$ SELECT '{label}'::text $$", [])
        for path, host in ((f"pg_catalog,{schema},public","192.0.2.7/32"),
                           (f"{schema},pg_catalog,public","user inet")):
            expect("use function path", "SET search_path TO " + path, [])
            expect("exact overloads and type conversion priority",
                   f"SELECT text('192.0.2.7'::inet),text('::1'::{schema}.host),"
                   "pg_catalog.text('::1'::inet),text('plain'),text('v'::varchar),text(42)",
                   [[host,"user domain","::1/128","plain","user varchar","42"]], [25]*6)
            expect("domain column keeps its exact overload",
                   f"SELECT text(d),text(h) FROM {domain_rows} ORDER BY id",
                   [["user domain",host],["user domain", None if host == "192.0.2.7/32" else host]], [25,25])
        expect("a function with a text parameter can have a different return type",
               f"CREATE FUNCTION {schema}.text(p pg_catalog.text) RETURNS integer LANGUAGE SQL AS $$ SELECT 7 $$", [])
        expect("an exact text parameter wins, an untyped literal is a conversion",
               "SELECT text('x'::pg_catalog.text),text('x'),pg_catalog.text('x'::pg_catalog.text)",
               [["7","x","x"]], [23,25,25])
        expect("nested text function and explicit ordering",
               f"SELECT upper(pg_catalog.text(h)) FROM {addresses} ORDER BY pg_catalog.text(h) COLLATE \"C\" NULLS FIRST",
               [[None],["192.0.2.7/32"],["::1/128"]], [25])
        expect("scalar text used as an ordered aggregate", "SELECT text(true ORDER BY 1)", [], state="42809")
        expect("a type that shares the function name",
               f"CREATE DOMAIN {schema}.text AS pg_catalog.text CHECK (VALUE <> 'blocked')", [])
        expect("type conversion checks the selected domain",
               f"SELECT {schema}.text('blocked')", [], state="23514")
        expect("the domain and the built-in have different identities",
               f"SELECT pg_typeof({schema}.text('ok'))::oid = '{schema}.text'::regtype::oid,"
               f"pg_typeof(pg_catalog.text('ok'))::oid = '{schema}.text'::regtype::oid",
               [["t","f"]], [16,16])
        number_schema = schema + "_number"
        expect("create numeric type namespace", f"CREATE SCHEMA {number_schema}", [])
        expect("a type named text can store integers", f"CREATE DOMAIN {number_schema}.text AS integer", [])
        sql = f"SELECT {number_schema}.text(7) AS v".encode()
        for fmt in (0,1):
            bind = b"\0\0" + struct.pack("!HHHH", 0, 0, 1, fmt)
            sock.sendall(client.typed(b"P", b"\0" + sql + b"\0\0\0") + client.typed(b"B", bind) +
                         client.typed(b"D", b"P\0") + client.typed(b"E", b"\0" + struct.pack("!I",0)) + client.typed(b"S"))
            frames = client.read_until_ready(sock)
            fields = client.row_description_fields(frames) if any(k == b"T" for k,_ in frames) else []
            check(("type-name call describes its actual integer payload",fmt),
                  [k for k,_ in frames] == [b"1",b"2",b"T",b"D",b"C",b"Z"] and
                  fields == [(b"v",0,0,23,4,-1,fmt)] and
                  client.data_row_values(frames) == [[struct.pack("!i",7) if fmt else b"7"]] and
                  frames[-2:] == [(b"C",b"SELECT 1\0"),(b"Z",b"I")], frames)
        expect("restore search path", "RESET search_path", [])
        print("NETWORK_CONVERSION_COMPLETE",checks,"FAILURES",len(failures),flush=True)
        assert not failures,failures
    finally:
        if reference: sock.close()
        else: runner.stop_ours(server)


if __name__ == "__main__":
    main()
