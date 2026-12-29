#!/usr/bin/env python3
"""Protocol-level regression for PostgreSQL startup, simple and extended query flows."""

import hashlib
import base64
import datetime
import hmac
import os
import socket
import struct
import subprocess
import tempfile
import time


DBMS_MAIN = os.path.abspath(os.environ.get(
    "DBMS_MAIN", os.path.join(os.path.dirname(__file__), "..", "dbms_main")))
SOCKET_TIMEOUT = float(os.environ.get("DBMS_PROTOCOL_TEST_TIMEOUT", "10"))
STARTUP_TIMEOUT = float(os.environ.get("DBMS_PROTOCOL_STARTUP_TIMEOUT", "15"))
SHUTDOWN_TIMEOUT = float(os.environ.get("DBMS_PROTOCOL_SHUTDOWN_TIMEOUT", "30"))


def frame(body):
    return struct.pack("!I", len(body) + 4) + body


def typed(kind, body=b""):
    return kind + frame(body)


def read_exact(sock, size):
    chunks = []
    while size:
        chunk = sock.recv(size)
        if not chunk:
            raise RuntimeError("connection closed while reading PostgreSQL message")
        chunks.append(chunk)
        size -= len(chunk)
    return b"".join(chunks)


def read_message(sock):
    kind = read_exact(sock, 1)
    length = struct.unpack("!I", read_exact(sock, 4))[0]
    if length < 4:
        raise RuntimeError("invalid PostgreSQL response length")
    return kind, read_exact(sock, length - 4)


def read_until_ready(sock):
    messages = []
    while True:
        message = read_message(sock)
        messages.append(message)
        if message[0] == b"Z":
            return messages


def scram_verifier(password, salt=b"0123456789abcdef", iterations=4096):
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    return (
        "SCRAM-SHA-256$%d:%s$%s:%s"
        % (
            iterations,
            base64.b64encode(salt).decode(),
            base64.b64encode(stored_key).decode(),
            base64.b64encode(server_key).decode(),
        )
    )


def write_auth_catalog(work_dir, username, password, superuser=True):
    catalog_dir = os.path.join(work_dir, "info", "pg_catalog")
    os.makedirs(catalog_dir, exist_ok=True)
    password_record = scram_verifier(password)
    flags = "t,t,t,t,t,f,f" if superuser else "f,t,f,f,t,f,f"
    with open(os.path.join(catalog_dir, "pg_authid.cat"), "w", encoding="utf-8") as auth:
        auth.write('10,"%s",%s,-1,"%s",""\n' %
                   (username, flags, password_record))


def send_startup_packet(sock, user, database, application_name,
                        protocol_version, protocol_options,
                        startup_parameters, fragmented):
    protocol_options = protocol_options or {}
    startup_parameters = startup_parameters or {}
    params = b"user\0" + user.encode() + b"\0"
    if database is not None:
        params += b"database\0" + database.encode() + b"\0"
    params += b"application_name\0" + application_name.encode() + b"\0"
    for name, value in protocol_options.items():
        params += name.encode() + b"\0" + value.encode() + b"\0"
    for name, value in startup_parameters.items():
        params += name.encode() + b"\0" + value.encode() + b"\0"
    packet = frame(struct.pack("!I", protocol_version) + params + b"\0")
    if fragmented:
        sock.sendall(packet[:2])
        time.sleep(0.05)
        sock.sendall(packet[2:])
    else:
        sock.sendall(packet)


def complete_startup_authentication(sock, user, password, *, scram_user=None,
                                    expect_bad_password=False):
    kind, body = read_message(sock)
    assert kind == b"R"
    auth_type = struct.unpack("!I", body[:4])[0]
    if auth_type == 10:
        client_first_bare = "n=%s,r=clientnonce" % (user if scram_user is None else scram_user)
        initial = b"n,," + client_first_bare.encode()
        sasl_initial = b"SCRAM-SHA-256\0" + struct.pack("!i", len(initial)) + initial
        sock.sendall(typed(b"p", sasl_initial))
        kind, body = read_message(sock)
        assert kind == b"R" and struct.unpack("!I", body[:4])[0] == 11, (kind, body)
        assert b"\0" not in body[4:], (kind, body)
        server_first = body[4:].decode()
        server_attributes = dict(item.split("=", 1) for item in server_first.split(","))
        assert server_attributes["r"].startswith("clientnonce")
        client_final_without_proof = "c=biws,r=" + server_attributes["r"]
        auth_message = client_first_bare + "," + server_first + "," + client_final_without_proof
        salt = base64.b64decode(server_attributes["s"])
        iterations = int(server_attributes["i"])
        salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
        client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
        stored_key = hashlib.sha256(client_key).digest()
        client_signature = hmac.new(stored_key, auth_message.encode(), hashlib.sha256).digest()
        proof = bytes(left ^ right for left, right in zip(client_key, client_signature))
        sock.sendall(typed(b"p", (client_final_without_proof + ",p=" +
                                  base64.b64encode(proof).decode()).encode()))
        kind, body = read_message(sock)
        if expect_bad_password:
            assert kind == b"E" and diagnostic_fields(body).get(b"C") == b"28P01", (kind, body)
            return
        assert kind == b"R" and struct.unpack("!I", body[:4])[0] == 12, (kind, body)
        expected_server_signature = base64.b64encode(
            hmac.new(hmac.new(salted, b"Server Key", hashlib.sha256).digest(),
                     auth_message.encode(), hashlib.sha256).digest()
        ).decode()
        assert body[4:] == ("v=" + expected_server_signature).encode(), (kind, body)
    else:
        assert auth_type == 3 and not expect_bad_password
        sock.sendall(typed(b"p", password.encode() + b"\0"))


def startup(sock, user, database, password="secret", fragmented=False,
            application_name="dbms-protocol-test", protocol_version=196608,
            protocol_options=None, validate_dbms_status=True,
            startup_parameters=None, expected_application_name=None, *, scram_user=None,
            expected_search_path='"$user", public'):
    protocol_options = protocol_options or {}
    startup_parameters = startup_parameters or {}
    send_startup_packet(sock, user, database, application_name,
                        protocol_version, protocol_options,
                        startup_parameters, fragmented)
    complete_startup_authentication(sock, user, password, scram_user=scram_user)
    messages = read_until_ready(sock)
    assert messages[0] == (b"R", struct.pack("!I", 0))
    assert messages[-1] == (b"Z", b"I")
    assert any(kind == b"K" for kind, _ in messages)
    negotiations = [body for kind, body in messages if kind == b"v"]
    expected_options = sorted(
        name.encode() for name in protocol_options if name.startswith("_pq_."))
    if protocol_version != 196608 or expected_options:
        assert len(negotiations) == 1, messages
        negotiation = negotiations[0]
        negotiated_version, option_count = struct.unpack("!II", negotiation[:8])
        assert negotiated_version == 196608
        options = negotiation[8:].split(b"\0")[:-1]
        assert option_count == len(options)
        assert sorted(options) == expected_options
    else:
        assert negotiations == [], messages
    statuses = {}
    for kind, body in messages:
        if kind != b"S":
            continue
        name, value, trailing = body.split(b"\0")
        assert trailing == b""
        statuses[name] = value
    if validate_dbms_status:
        if expected_application_name is None:
            expected_application_name = startup_parameters.get(
                "application_name", application_name)
        assert statuses == {
            b"server_version": b"18.0 DBMS-C++ 0.2.0",
            b"server_encoding": b"UTF8",
            b"client_encoding": b"UTF8",
            b"application_name": expected_application_name.encode(),
            b"DateStyle": b"ISO, MDY",
            b"IntervalStyle": b"postgres",
            b"is_superuser": b"on" if user == "alice" else b"off",
            b"session_authorization": user.encode(),
            b"default_transaction_read_only": b"off",
            b"in_hot_standby": b"off",
            b"integer_datetimes": b"on",
            b"standard_conforming_strings": b"on",
            b"scram_iterations": b"4096",
            b"search_path": expected_search_path.encode(),
            b"TimeZone": b"UTC",
        }, statuses
    backend_key = next(body for kind, body in messages if kind == b"K")
    return struct.unpack("!II", backend_key)


def startup_fails(sock, user, database, sqlstate, password="secret",
                  application_name="dbms-protocol-test",
                  startup_parameters=None):
    send_startup_packet(sock, user, database, application_name, 196608, {},
                        startup_parameters or {}, False)
    complete_startup_authentication(sock, user, password)
    kind, body = read_message(sock)
    assert kind == b"R" and body == struct.pack("!I", 0), (kind, body)
    kind, body = read_message(sock)
    assert kind == b"E" and (b"C" + sqlstate.encode() + b"\0") in body, (kind, body)
    assert wait_for_disconnect(sock)


def startup_reference(sock, user, database, password="secret"):
    """Use the wire reader against PostgreSQL without DBMS-only status claims."""
    return startup(sock, user, database, password=password,
                   validate_dbms_status=False)


def parameter_status_values(messages):
    values = []
    for kind, body in messages:
        if kind != b"S":
            continue
        name, value, trailing = body.split(b"\0")
        assert trailing == b""
        values.append((name, value))
    return values


def simple_query(sock, sql):
    sock.sendall(typed(b"Q", sql.encode() + b"\0"))
    return read_until_ready(sock)


def send_cancel_request(port, backend_pid, secret_key):
    cancel_sock = socket.create_connection(("127.0.0.1", port))
    cancel_sock.settimeout(SOCKET_TIMEOUT)
    cancel_sock.sendall(frame(struct.pack(
        "!III", 80877102, backend_pid, secret_key)))
    # PostgreSQL CancelRequest is deliberately fire-and-forget: the server
    # closes the auxiliary connection without any response, regardless of
    # whether the key matched a live query.
    assert wait_for_disconnect(cancel_sock)
    cancel_sock.close()


def data_row_values(messages):
    values = []
    for kind, body in messages:
        if kind != b"D":
            continue
        field_count = struct.unpack("!H", body[:2])[0]
        offset = 2
        row = []
        for _ in range(field_count):
            length = struct.unpack("!i", body[offset:offset + 4])[0]
            offset += 4
            if length < 0:
                row.append(None)
            else:
                row.append(body[offset:offset + length])
                offset += length
        values.append(row)
    return values


def notification_values(messages):
    values = []
    for kind, body in messages:
        if kind != b"A":
            continue
        sender_pid = struct.unpack("!I", body[:4])[0]
        channel_end = body.index(b"\0", 4)
        payload_end = body.index(b"\0", channel_end + 1)
        values.append((sender_pid, body[4:channel_end],
                       body[channel_end + 1:payload_end]))
    return values


def diagnostic_fields(body):
    fields = {}
    offset = 0
    while body[offset] != 0:
        field = body[offset:offset + 1]
        offset += 1
        end = body.index(b"\0", offset)
        fields[field] = body[offset:end]
        offset = end + 1
    return fields


def wait_for_disconnect(sock, timeout=2.0):
    deadline = time.time() + timeout
    sock.settimeout(0.1)
    while time.time() < deadline:
        try:
            if sock.recv(1) == b"":
                return True
        except (ConnectionResetError, BrokenPipeError):
            return True
        except socket.timeout:
            pass
    return False


def setting_value(messages, name):
    for row in data_row_values(messages):
        if row and row[0] == name.encode():
            return row[1]
    raise AssertionError("setting %s was not returned" % name)


def row_description_fields(messages):
    for kind, body in messages:
        if kind != b"T":
            continue
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        fields = []
        for _ in range(count):
            end = body.index(b"\0", offset)
            name = body[offset:end]
            offset = end + 1
            table_oid, attribute_number, type_oid = struct.unpack(
                "!IHI", body[offset:offset + 10])
            offset += 10
            type_size, type_modifier, format_code = struct.unpack(
                "!hiH", body[offset:offset + 8])
            offset += 8
            fields.append((name, table_oid, attribute_number, type_oid,
                           type_size, type_modifier, format_code))
        return fields
    raise AssertionError("RowDescription was not returned")


def extended_query(sock, sql):
    # Parse unnamed statement with no parameter types.
    parse = b"\0" + sql.encode() + b"\0" + struct.pack("!H", 0)
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    sock.sendall(typed(b"D", b"S\0"))
    kind, body = read_message(sock)
    assert kind == b"t" and body == struct.pack("!H", 0)
    kind, described_body = read_message(sock)
    assert kind == b"T", (kind, described_body)
    described_fields = row_description_fields([(kind, described_body)])
    assert len(described_fields) == 1 and described_fields[0][0] == b"id", described_fields

    # Bind unnamed portal to unnamed statement with text formats and no args.
    bind = b"\0\0" + struct.pack("!H", 0) + struct.pack("!H", 0) + struct.pack("!H", 0)
    sock.sendall(typed(b"B", bind))
    kind, _ = read_message(sock)
    assert kind == b"2"

    execute = b"\0" + struct.pack("!I", 0)
    sock.sendall(typed(b"E", execute))
    sock.sendall(typed(b"S"))
    messages = read_until_ready(sock)
    fields = described_fields
    assert len(fields) == 1 and fields[0][0] == b"id", fields
    assert fields[0][1] != 0 and fields[0][2:] == (1, 23, 4, -1, 0), fields
    assert not any(kind == b"T" for kind, _ in messages), messages
    assert any(kind == b"D" for kind, _ in messages)
    assert any(kind == b"C" for kind, _ in messages)

    sock.sendall(typed(b"C", b"P\0") + typed(b"C", b"S\0") + typed(b"S"))
    messages = read_until_ready(sock)
    assert sum(kind == b"3" for kind, _ in messages) == 2, messages


def extended_query_int_parameter(sock, sql, value):
    parse = b"\0" + sql.encode() + b"\0" + struct.pack("!H", 1) + struct.pack("!I", 23)
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    encoded = str(value).encode()
    bind = (b"\0\0" + struct.pack("!H", 0) + struct.pack("!H", 1) +
            struct.pack("!i", len(encoded)) + encoded + struct.pack("!H", 0))
    sock.sendall(typed(b"B", bind))
    kind, _ = read_message(sock)
    assert kind == b"2"
    sock.sendall(typed(b"E", b"\0" + struct.pack("!I", 0)) + typed(b"S"))
    messages = read_until_ready(sock)
    assert data_row_values(messages) == [[str(value).encode()]], messages
    assert not any(kind == b"T" for kind, _ in messages), messages
    assert any(kind == b"C" for kind, _ in messages)


def extended_query_boolean_text_parameter(sock):
    statement = b"bool_text"
    portal = b"bool_text_portal"
    sql = b"SELECT $1::boolean"
    parse = (statement + b"\0" + sql + b"\0" + struct.pack("!H", 1) +
             struct.pack("!I", 16))
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    # "ye" is an unambiguous PostgreSQL boolean-input abbreviation.
    raw = b"ye"
    bind = (portal + b"\0" + statement + b"\0" + struct.pack("!H", 0) +
            struct.pack("!H", 1) + struct.pack("!i", len(raw)) + raw +
            struct.pack("!H", 0))
    sock.sendall(typed(b"B", bind))
    kind, body = read_message(sock)
    assert kind == b"2" and body == b"", (kind, body)
    sock.sendall(typed(b"D", b"P" + portal + b"\0"))
    kind, body = read_message(sock)
    fields = row_description_fields([(kind, body)])
    assert kind == b"T" and len(fields) == 1 and fields[0][3] == 16, fields
    sock.sendall(typed(b"E", portal + b"\0" + struct.pack("!I", 0)) +
                 typed(b"S"))
    messages = read_until_ready(sock)
    assert not any(kind == b"T" for kind, _ in messages), messages
    assert data_row_values(messages) == [[b"t"]], messages

    sock.sendall(typed(b"C", b"P" + portal + b"\0") +
                 typed(b"C", b"S" + statement + b"\0") + typed(b"S"))
    messages = read_until_ready(sock)
    assert sum(kind == b"3" for kind, _ in messages) == 2, messages

    # "o" is ambiguous between ON and OFF. PostgreSQL classifies bad text
    # input as 22P02 during Bind, not as an unsupported feature.
    statement = b"bool_ambiguous"
    parse = (statement + b"\0" + sql + b"\0" + struct.pack("!H", 1) +
             struct.pack("!I", 16))
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)
    raw = b"o"
    bind = (b"\0" + statement + b"\0" + struct.pack("!H", 0) +
            struct.pack("!H", 1) + struct.pack("!i", len(raw)) + raw +
            struct.pack("!H", 0))
    sock.sendall(typed(b"B", bind))
    kind, body = read_message(sock)
    assert kind == b"E", (kind, body)
    assert diagnostic_fields(body).get(b"C") == b"22P02", body
    sock.sendall(typed(b"S"))
    messages = read_until_ready(sock)
    assert messages[-1][0] == b"Z", messages

def extended_query_binary_int_parameter(sock, sql, value):
    parse = b"\0" + sql.encode() + b"\0" + struct.pack("!H", 1) + struct.pack("!I", 23)
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    bind = (b"\0\0" + struct.pack("!H", 1) + struct.pack("!H", 1) +
            struct.pack("!H", 1) + struct.pack("!i", 4) + struct.pack("!i", value) +
            struct.pack("!H", 1) + struct.pack("!H", 1))
    sock.sendall(typed(b"B", bind))
    kind, _ = read_message(sock)
    assert kind == b"2"
    sock.sendall(typed(b"D", b"P\0"))
    kind, body = read_message(sock)
    fields = row_description_fields([(kind, body)])
    assert kind == b"T" and len(fields) == 1 and fields[0][3] == 23 and fields[0][6] == 1, fields
    sock.sendall(typed(b"E", b"\0" + struct.pack("!I", 0)) + typed(b"S"))
    messages = read_until_ready(sock)
    assert not any(kind == b"T" for kind, _ in messages), messages
    assert data_row_values(messages) == [[struct.pack("!i", value)]], messages
    assert any(kind == b"C" for kind, _ in messages)


def extended_query_binary_parameter(sock, suffix, sql, type_oid, raw, expected):
    statement_name = ("binary_" + suffix).encode()
    portal_name = ("binary_portal_" + suffix).encode()
    parse = (statement_name + b"\0" + sql.encode() + b"\0" +
             struct.pack("!H", 1) + struct.pack("!I", type_oid))
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    bind = (portal_name + b"\0" + statement_name + b"\0" +
            struct.pack("!H", 1) + struct.pack("!H", 1) +
            struct.pack("!H", 1) + struct.pack("!i", len(raw)) + raw +
            struct.pack("!H", 1) + struct.pack("!H", 1))
    sock.sendall(typed(b"B", bind))
    kind, _ = read_message(sock)
    assert kind == b"2"
    sock.sendall(typed(b"D", b"P" + portal_name + b"\0"))
    kind, body = read_message(sock)
    fields = row_description_fields([(kind, body)])
    assert kind == b"T" and len(fields) == 1 and fields[0][3] == type_oid and fields[0][6] == 1, fields
    sock.sendall(typed(b"E", portal_name + b"\0" + struct.pack("!I", 0)) + typed(b"S"))
    messages = read_until_ready(sock)
    assert not any(kind == b"T" for kind, _ in messages), messages
    assert data_row_values(messages) == [[expected]], messages
    assert any(kind == b"C" for kind, _ in messages)

    sock.sendall(typed(b"C", b"P" + portal_name + b"\0") +
                 typed(b"C", b"S" + statement_name + b"\0") + typed(b"S"))
    messages = read_until_ready(sock)
    assert sum(kind == b"3" for kind, _ in messages) == 2, messages


def extended_query_temporal_binary_parameters(sock):
    epoch_date = datetime.date(2000, 1, 1)
    sample_date = datetime.date(2026, 8, 7)
    date_days = (sample_date - epoch_date).days
    epoch_timestamp = datetime.datetime(2000, 1, 1)
    sample_timestamp = datetime.datetime(2026, 8, 7, 12, 34, 56)
    timestamp_micros = int((sample_timestamp - epoch_timestamp).total_seconds() * 1000000)
    time_micros = (12 * 3600 + 34 * 60 + 56) * 1000000
    positive_infinity = struct.pack("!q", (1 << 63) - 1)
    negative_infinity = struct.pack("!q", -(1 << 63))
    uuid_bytes = bytes.fromhex("550e8400e29b41d4a716446655440000")

    extended_query_binary_parameter(
        sock, "date", "SELECT d FROM protocol_temporal WHERE d = $1", 1082,
        struct.pack("!i", date_days), struct.pack("!i", date_days))
    extended_query_binary_parameter(
        sock, "time", "SELECT tm FROM protocol_temporal WHERE tm = $1", 1083,
        struct.pack("!q", time_micros), struct.pack("!q", time_micros))
    extended_query_binary_parameter(
        sock, "timestamp", "SELECT ts FROM protocol_temporal WHERE ts = $1", 1114,
        struct.pack("!q", timestamp_micros), struct.pack("!q", timestamp_micros))
    extended_query_binary_parameter(
        sock, "timestamptz", "SELECT tz FROM protocol_temporal WHERE tz = $1", 1184,
        struct.pack("!q", timestamp_micros), struct.pack("!q", timestamp_micros))
    extended_query_binary_parameter(
        sock, "timestamp_pos_inf",
        "SELECT ts FROM protocol_infinity_pos WHERE ts = $1", 1114,
        positive_infinity, positive_infinity)
    extended_query_binary_parameter(
        sock, "timestamp_neg_inf",
        "SELECT ts FROM protocol_infinity_neg WHERE ts = $1", 1114,
        negative_infinity, negative_infinity)
    extended_query_binary_parameter(
        sock, "timestamptz_pos_inf",
        "SELECT tz FROM protocol_infinity_pos WHERE tz = $1", 1184,
        positive_infinity, positive_infinity)
    extended_query_binary_parameter(
        sock, "timestamptz_neg_inf",
        "SELECT tz FROM protocol_infinity_neg WHERE tz = $1", 1184,
        negative_infinity, negative_infinity)
    extended_query_binary_parameter(
        sock, "timestamp_filter",
        "SELECT ts FROM protocol_timestamp_filter WHERE ts = $1", 1114,
        struct.pack("!q", timestamp_micros), struct.pack("!q", timestamp_micros))
    extended_query_binary_parameter(
        sock, "uuid", "SELECT u FROM protocol_temporal WHERE u = $1", 2950,
        uuid_bytes, uuid_bytes)


def extended_query_numeric_binary_parameter(sock):
    numeric_raw = struct.pack("!hhhhHHH", 3, 1, 0, 2, 1, 2345, 6700)
    extended_query_binary_parameter(
        sock, "numeric", "SELECT n FROM protocol_numeric WHERE n = $1", 1700,
        numeric_raw, numeric_raw)


def extended_query_money_binary_parameter(sock):
    for statement_name, minor_units in (
            ("money_positive", 123456), ("money_negative", -1234)):
        money_raw = struct.pack("!q", minor_units)
        extended_query_binary_parameter(
            sock, statement_name,
            "SELECT amount FROM protocol_money WHERE amount = $1",
            790, money_raw, money_raw)


def extended_query_bytea_binary_parameter(sock):
    # bytea's binary wire representation is the byte sequence itself.  Cover
    # bytes that cannot be embedded directly in a SQL text literal so the Bind
    # decoder must convert them to bytea's canonical hex input form.
    raw = b"\x00'\\\x80\xff"
    extended_query_binary_parameter(
        sock, "bytea", "SELECT payload FROM protocol_bytea WHERE payload = $1",
        17, raw, raw)
    extended_query_binary_parameter(
        sock, "bytea_empty",
        "SELECT payload FROM protocol_bytea WHERE payload = $1",
        17, b"", b"")


def extended_query_portal_pagination(sock):
    parse = b"paged_stmt\0SELECT id FROM portal_t\0" + struct.pack("!H", 0)
    sock.sendall(typed(b"P", parse))
    kind, body = read_message(sock)
    assert kind == b"1" and body == b"", (kind, body)

    bind = b"paged\0paged_stmt\0" + struct.pack("!H", 0) + struct.pack("!H", 0) + struct.pack("!H", 0)
    sock.sendall(typed(b"B", bind))
    kind, _ = read_message(sock)
    assert kind == b"2"

    # A suspended portal can be resumed before Sync.  Sync commits the
    # implicit extended-query transaction and destroys transaction-scoped
    # portals, so it must not be sent between pagination Execute messages.
    sock.sendall(typed(b"E", b"paged\0" + struct.pack("!I", 1)))
    first_batch = []
    while not first_batch or first_batch[-1][0] != b"s":
        first_batch.append(read_message(sock))
    assert not any(kind == b"T" for kind, _ in first_batch), first_batch
    assert data_row_values(first_batch) == [[b"1"]], first_batch
    assert not any(kind == b"C" for kind, _ in first_batch), first_batch

    # PostgreSQL suspends on the exact boundary as well. An additional
    # Execute is needed to see the end, and it returns zero new rows.
    page = typed(b"E", b"paged\0" + struct.pack("!I", 1))
    sock.sendall(page + page + typed(b"S"))
    second_batch = read_until_ready(sock)
    assert data_row_values(second_batch) == [[b"3"]], second_batch
    assert [kind for kind, _ in second_batch] == [b"D", b"s", b"C", b"Z"], second_batch
    assert second_batch[1:3] == [(b"s", b""), (b"C", b"SELECT 0\0")], second_batch

    sock.sendall(typed(b"E", b"paged\0" + struct.pack("!I", 1)) + typed(b"S"))
    messages = read_until_ready(sock)
    assert data_row_values(messages) == []
    assert b"C34000\0" in next(body for kind, body in messages
                               if kind == b"E"), messages

    sock.sendall(typed(b"C", b"P\0") + typed(b"C", b"S\0") + typed(b"S"))
    messages = read_until_ready(sock)
    assert sum(kind == b"3" for kind, _ in messages) == 2, messages


def extended_query_view_join(sock):
    setup = simple_query(sock, "CREATE VIEW portal_join_v AS SELECT id, id*2 AS doubled FROM portal_t")
    assert (b"C", b"CREATE VIEW\0") in setup, setup
    sql = ("SELECT v.id+0 AS id, v.doubled FROM portal_join_v v "
           "JOIN portal_t p ON v.id=p.id WHERE p.id>$1 ORDER BY v.id")
    parse = b"view_join\0" + sql.encode() + b"\0" + struct.pack("!HI", 1, 23)
    bind = b"view_portal\0view_join\0" + struct.pack("!HHHIiHH", 1, 1, 1, 4, 0, 1, 1)
    execute = b"view_portal\0"
    sock.sendall(typed(b"P", parse) + typed(b"D", b"Sview_join\0") +
                 typed(b"B", bind) + typed(b"D", b"Pview_portal\0") +
                 typed(b"E", execute + struct.pack("!I", 1)) + typed(b"H"))
    first = [read_message(sock) for _ in range(7)]
    assert [kind for kind, _ in first] == [b"1", b"t", b"T", b"2", b"T", b"D", b"s"], first
    assert first[1][1] == struct.pack("!HI", 1, 23), first
    for field_index, format_code in ((2, 0), (4, 1)):
        fields = row_description_fields([first[field_index]])
        assert [(field[0], field[3:]) for field in fields] == [
            (b"id", (23, 4, -1, format_code)),
            (b"doubled", (23, 4, -1, format_code)),
        ], fields
    assert data_row_values(first) == [[struct.pack("!i", 1), struct.pack("!i", 2)]], first

    sock.sendall(typed(b"E", execute + struct.pack("!I", 0)) + typed(b"S"))
    rest = read_until_ready(sock)
    assert [kind for kind, _ in rest] == [b"D", b"C", b"Z"], rest
    assert data_row_values(rest) == [[struct.pack("!i", 3), struct.pack("!i", 6)]], rest
    assert rest[-1] == (b"Z", b"I"), rest
    sock.sendall(typed(b"C", b"Sview_join\0") + typed(b"S"))
    assert read_until_ready(sock) == [(b"3", b""), (b"Z", b"I")]
    assert (b"C", b"DROP VIEW\0") in simple_query(sock, "DROP VIEW portal_join_v")


def extended_query_describe(sock):
    parse = b"describe_stmt\0SELECT id AS ident FROM t\0" + struct.pack("!H", 0)
    bind = (b"describe_portal\0describe_stmt\0" +
            struct.pack("!H", 0) + struct.pack("!H", 0) +
            struct.pack("!H", 0))
    execute = b"describe_portal\0" + struct.pack("!I", 0)
    sock.sendall(typed(b"P", parse) + typed(b"D", b"Sdescribe_stmt\0") +
                 typed(b"B", bind) + typed(b"D", b"Pdescribe_portal\0") +
                 typed(b"E", execute) + typed(b"S"))
    messages = read_until_ready(sock)
    descriptions = [row_description_fields([item]) for item in messages
                    if item[0] == b"T"]
    assert len(descriptions) == 2, messages
    for fields in descriptions:
        assert len(fields) == 1 and fields[0][0] == b"ident", fields
        assert fields[0][1] != 0 and fields[0][2:5] == (1, 23, 4), fields
    assert any(kind == b"t" and body == struct.pack("!H", 0)
               for kind, body in messages), messages
    assert data_row_values(messages), messages
    assert messages[-1] == (b"Z", b"I"), messages

    literal_parse = (b"describe_literal\0SELECT 42 AS answer\0" +
                     struct.pack("!H", 0))
    sock.sendall(typed(b"P", literal_parse) +
                 typed(b"D", b"Sdescribe_literal\0") + typed(b"S"))
    literal = read_until_ready(sock)
    fields = row_description_fields(literal)
    assert fields == [(b"answer", 0, 0, 23, 4, -1, 0)], literal

    aliased_expression = (b"describe_expression\0SELECT 42 AS id FROM t\0" +
                          struct.pack("!H", 0))
    sock.sendall(typed(b"P", aliased_expression) +
                 typed(b"D", b"Sdescribe_expression\0") + typed(b"S"))
    expression = read_until_ready(sock)
    assert row_description_fields(expression) == [
        (b"id", 0, 0, 23, 4, -1, 0)
    ], expression

    typed_parse = (b"describe_parameter\0SELECT $1 AS answer\0" +
                   struct.pack("!H", 1) + struct.pack("!I", 23))
    sock.sendall(typed(b"P", typed_parse) +
                 typed(b"D", b"Sdescribe_parameter\0") + typed(b"S"))
    typed_result = read_until_ready(sock)
    assert row_description_fields(typed_result) == [
        (b"answer", 0, 0, 23, 4, -1, 0)
    ], typed_result

    # A portal retains the statement it was bound to after Close Statement,
    # even if the same statement name is later reused for different SQL.
    original = (b"bound_stmt\0SELECT $1 AS bound_value\0" +
                struct.pack("!H", 1) + struct.pack("!I", 23))
    bound = (b"bound_portal\0bound_stmt\0" + struct.pack("!H", 0) +
             struct.pack("!H", 1) + struct.pack("!i", 1) + b"7" +
             struct.pack("!H", 0))
    replacement = (b"bound_stmt\0SELECT 'new' AS replacement\0" +
                   struct.pack("!H", 0))
    sock.sendall(typed(b"P", original) + typed(b"B", bound) +
                 typed(b"C", b"Sbound_stmt\0") + typed(b"P", replacement) +
                 typed(b"D", b"Pbound_portal\0") +
                 typed(b"E", b"bound_portal\0" + struct.pack("!I", 0)) +
                 typed(b"S"))
    rebound = read_until_ready(sock)
    assert row_description_fields(rebound) == [
        (b"bound_value", 0, 0, 23, 4, -1, 0)
    ], rebound
    assert data_row_values(rebound) == [[b"7"]], rebound
    assert not any(kind == b"E" for kind, _ in rebound), rebound

    qualified_star = (b"qualified_star\0SELECT t.* FROM t\0" +
                      struct.pack("!H", 0))
    sock.sendall(typed(b"P", qualified_star) +
                 typed(b"D", b"Squalified_star\0") + typed(b"S"))
    star_description = read_until_ready(sock)
    star_fields = row_description_fields(star_description)
    assert len(star_fields) == 1 and star_fields[0][0] == b"id", star_fields
    assert star_fields[0][1] != 0 and star_fields[0][2:5] == (1, 23, 4), star_fields

    alias_star = (b"alias_star\0SELECT x.* FROM t AS x\0" +
                  struct.pack("!H", 0))
    sock.sendall(typed(b"P", alias_star) +
                 typed(b"D", b"Salias_star\0") + typed(b"S"))
    alias_fields = row_description_fields(read_until_ready(sock))
    assert alias_fields == star_fields, (alias_fields, star_fields)

    arithmetic_parse = (b"describe_arithmetic\0SELECT id + 1 AS next_id FROM t\0" +
                        struct.pack("!H", 0))
    sock.sendall(typed(b"P", arithmetic_parse) +
                 typed(b"D", b"Sdescribe_arithmetic\0") + typed(b"S"))
    arithmetic_fields = row_description_fields(read_until_ready(sock))
    assert arithmetic_fields == [
        (b"next_id", 0, 0, 23, 4, -1, 0)
    ], arithmetic_fields

    unnamed_literal = (b"describe_unnamed\0SELECT 42\0" +
                       struct.pack("!H", 0))
    sock.sendall(typed(b"P", unnamed_literal) +
                 typed(b"D", b"Sdescribe_unnamed\0") + typed(b"S"))
    unnamed_fields = row_description_fields(read_until_ready(sock))
    assert unnamed_fields == [
        (b"?column?", 0, 0, 23, 4, -1, 0)
    ], unnamed_fields

    # SQL CHAR is bpchar (OID 1042), not PostgreSQL's internal "char"
    # type (OID 18). Check both expression and catalog-backed column paths.
    char_query = "SELECT 'a'::char"
    char_parse = b"describe_sql_char\0" + char_query.encode() + b"\0" + struct.pack("!H", 0)
    sock.sendall(typed(b"P", char_parse) +
                 typed(b"D", b"Sdescribe_sql_char\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"bpchar", 0, 0, 1042, -1, 5, 0)
    ]
    assert row_description_fields(simple_query(sock, char_query)) == [
        (b"bpchar", 0, 0, 1042, -1, 5, 0)
    ]
    char_cast = "SELECT CAST('abc' AS CHAR(3))"
    char_cast_parse = (b"describe_char_cast\0" + char_cast.encode() + b"\0" +
                       struct.pack("!H", 0))
    sock.sendall(typed(b"P", char_cast_parse) +
                 typed(b"D", b"Sdescribe_char_cast\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"bpchar", 0, 0, 1042, -1, 7, 0)
    ]
    char_cast_messages = simple_query(sock, char_cast)
    assert row_description_fields(char_cast_messages) == [
        (b"bpchar", 0, 0, 1042, -1, 7, 0)
    ], char_cast_messages
    for index, (sql, typmod, value) in enumerate((
            ("SELECT CAST('abcd' AS VARCHAR(3))", 7, b"abc"),
            ("SELECT 'abcd'::VARCHAR(3)", 7, b"abc"),
            ("SELECT CAST('abc' AS CHARACTER VARYING(3))", 7, b"abc"),
            ("SELECT CAST('abc' AS VARCHAR)", -1, b"abc"))):
        expected = [(b"varchar", 0, 0, 1043, -1, typmod, 0)]
        messages = simple_query(sock, sql)
        assert row_description_fields(messages) == expected, (sql, messages)
        assert data_row_values(messages) == [[value]], (sql, messages)
        statement = ("describe_varchar_cast_" + str(index)).encode()
        sock.sendall(typed(b"P", statement + b"\0" + sql.encode() + b"\0" +
                           struct.pack("!H", 0)) +
                     typed(b"D", b"S" + statement + b"\0") + typed(b"S"))
        assert row_description_fields(read_until_ready(sock)) == expected, sql
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE char_oid_regression (v CHAR(3))"))
    char_column = row_description_fields(simple_query(
        sock, "SELECT v FROM char_oid_regression"))
    assert len(char_column) == 1 and char_column[0][0] == b"v", char_column
    assert char_column[0][1] != 0 and char_column[0][2:6] == (1, 1042, -1, 7), char_column
    char_column_parse = (b"describe_char_column\0SELECT v FROM char_oid_regression\0" +
                         struct.pack("!H", 0))
    sock.sendall(typed(b"P", char_column_parse) +
                 typed(b"D", b"Sdescribe_char_column\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == char_column
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE char_default_regression (v CHAR)"))
    default_char_column = row_description_fields(simple_query(
        sock, "SELECT v FROM char_default_regression"))
    assert len(default_char_column) == 1 and default_char_column[0][2:6] == (
        1, 1042, -1, 5), default_char_column
    overlong_char = simple_query(
        sock, "INSERT INTO char_oid_regression VALUES ('abcd')")
    assert b"C22001\0" in next(body for kind, body in overlong_char if kind == b"E")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO char_oid_regression VALUES ('ok')"))
    overlong_update = simple_query(
        sock, "UPDATE char_oid_regression SET v = 'abcd'")
    assert b"C22001\0" in next(body for kind, body in overlong_update if kind == b"E")
    assert len(data_row_values(simple_query(
        sock, "SELECT v FROM char_oid_regression"))) == 1
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE varchar_width_regression (v VARCHAR(3))"))
    varchar_column = row_description_fields(simple_query(
        sock, "SELECT v FROM varchar_width_regression"))
    assert len(varchar_column) == 1 and varchar_column[0][2:6] == (
        1, 1043, -1, 7), varchar_column
    varchar_column_parse = (b"describe_varchar_column\0SELECT v FROM varchar_width_regression\0" +
                            struct.pack("!H", 0))
    sock.sendall(typed(b"P", varchar_column_parse) +
                 typed(b"D", b"Sdescribe_varchar_column\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == varchar_column
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE varchar_unbounded_meta (v VARCHAR)"))
    assert row_description_fields(simple_query(
        sock, "SELECT v FROM varchar_unbounded_meta"))[0][2:6] == (
        1, 1043, -1, -1)
    long_varchar = "x" * 256
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO varchar_unbounded_meta VALUES ('" + long_varchar + "')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM varchar_unbounded_meta")) == [[long_varchar.encode()]]
    for name, width, expected_typmod in (
            ("varchar_255_meta", 255, 259),
            ("varchar_65535_meta", 65535, 65539),
            ("varchar_65536_meta", 65536, 65540),
            ("varchar_max_meta", 10485760, 10485764)):
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE " + name + " (v VARCHAR(" + str(width) + "))"))
        query = "SELECT v FROM " + name
        columns = row_description_fields(simple_query(sock, query))
        assert len(columns) == 1 and columns[0][2:6] == (
            1, 1043, -1, expected_typmod), columns
        statement = ("describe_" + name).encode() + b"\0"
        parse = statement + query.encode() + b"\0" + struct.pack("!H", 0)
        sock.sendall(typed(b"P", parse) + typed(b"D", b"S" + statement) + typed(b"S"))
        assert row_description_fields(read_until_ready(sock)) == columns
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "ALTER TABLE varchar_65535_meta ALTER COLUMN v SET DEFAULT 'x'"))
    assert row_description_fields(simple_query(
        sock, "SELECT v FROM varchar_65535_meta"))[0][5] == 65539
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "ALTER TABLE varchar_65535_meta ALTER COLUMN v TYPE VARCHAR"))
    assert row_description_fields(simple_query(
        sock, "SELECT v FROM varchar_65535_meta"))[0][5] == -1
    overlong_varchar = simple_query(
        sock, "INSERT INTO varchar_width_regression VALUES ('abcd')")
    assert b"C22001\0" in next(body for kind, body in overlong_varchar if kind == b"E")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO char_oid_regression VALUES ('ab  ')"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO varchar_width_regression VALUES ('ab  ')"))
    assert [b"ab "] in data_row_values(simple_query(
        sock, "SELECT v FROM char_oid_regression"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM varchar_width_regression")) == [[b"ab "]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "UPDATE varchar_width_regression SET v = 'xy  '"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM varchar_width_regression")) == [[b"xy "]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE unicode_varchar_regression (v VARCHAR(3))"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO unicode_varchar_regression VALUES ('ééé')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_varchar_regression")) == [["ééé".encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "UPDATE unicode_varchar_regression SET v = 'ééé '"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_varchar_regression")) == [["ééé".encode()]]
    unicode_overflow = simple_query(
        sock, "UPDATE unicode_varchar_regression SET v = 'éééé'")
    assert b"C22001\0" in next(body for kind, body in unicode_overflow if kind == b"E")
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_varchar_regression")) == [["ééé".encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "UPDATE unicode_varchar_regression SET v = '汉字é'"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_varchar_regression")) == [["汉字é".encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE toasted_unicode_varchar (v VARCHAR(3000))"))
    long_unicode = "é" * 3000
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO toasted_unicode_varchar VALUES ('" + long_unicode + "')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM toasted_unicode_varchar")) == [[long_unicode.encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE char_padding_regression (v CHAR(3) UNIQUE)"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO char_padding_regression VALUES ('ok')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM char_padding_regression")) == [[b"ok "]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE unicode_char_regression (v CHAR(3))"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO unicode_char_regression VALUES ('汉字é')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_char_regression")) == [["汉字é".encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "UPDATE unicode_char_regression SET v = '汉字'"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_char_regression")) == [["汉字 ".encode()]]
    unicode_char_overflow = simple_query(
        sock, "UPDATE unicode_char_regression SET v = '汉字éx'")
    assert b"C22001\0" in next(body for kind, body in unicode_char_overflow if kind == b"E")
    assert data_row_values(simple_query(
        sock, "SELECT v FROM unicode_char_regression")) == [["汉字 ".encode()]]
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE toasted_unicode_char (v CHAR(1005))"))
    long_char = "é" * 1005
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO toasted_unicode_char VALUES ('" + long_char + "')"))
    assert data_row_values(simple_query(
        sock, "SELECT v FROM toasted_unicode_char")) == [[long_char.encode()]]
    for predicate in ("v = 'ok'", "v = 'ok '"):
        assert data_row_values(simple_query(
            sock, "SELECT v FROM char_padding_regression WHERE " + predicate)) == [[b"ok "]]
    duplicate_padded = simple_query(
        sock, "INSERT INTO char_padding_regression VALUES ('ok ')")
    assert b"C23505\0" in next(body for kind, body in duplicate_padded if kind == b"E")
    assert data_row_values(simple_query(
        sock, "SELECT v FROM char_padding_regression")) == [[b"ok "]]
    for name, type_spec in (
            ("invalid_char_zero", "CHAR(0)"),
            ("invalid_varchar_zero", "VARCHAR(0)"),
            ("unsupported_char_length", "CHAR(1006)"),
            ("unsupported_varchar_length", "VARCHAR(10485761)")):
        rejected = simple_query(sock, "CREATE TABLE " + name + " (v " + type_spec + ")")
        assert any(kind == b"E" for kind, _ in rejected), (type_spec, rejected)
        assert b"C22023\0" in next(body for kind, body in rejected if kind == b"E")

    typed_date = (b"describe_typed_date\0SELECT DATE '2024-01-01'\0" +
                  struct.pack("!H", 0))
    sock.sendall(typed(b"P", typed_date) +
                 typed(b"D", b"Sdescribe_typed_date\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"date", 0, 0, 1082, 4, -1, 0)
    ]

    for statement_name, keyword, expected_oid, expected_size in (
            (b"describe_current_user", b"current_user", 19, 64),
            (b"describe_session_user", b"session_user", 19, 64),
            (b"describe_user", b"user", 19, 64),
            (b"describe_current_date", b"current_date", 1082, 4),
            (b"describe_current_timestamp", b"current_timestamp", 1184, 8),
            (b"describe_localtimestamp", b"localtimestamp", 1114, 8)):
        parse = (statement_name + b"\0SELECT " + keyword + b"\0" +
                 struct.pack("!H", 0))
        sock.sendall(typed(b"P", parse) +
                     typed(b"D", b"S" + statement_name + b"\0") + typed(b"S"))
        assert row_description_fields(read_until_ready(sock)) == [
            (keyword, 0, 0, expected_oid, expected_size, -1, 0)
        ]
        assert row_description_fields(simple_query(
            sock, "SELECT " + keyword.decode())) == [
            (keyword, 0, 0, expected_oid, expected_size, -1, 0)
        ]

    for statement_name, query, expected_name, expected_oid, expected_size in (
            (b"describe_interval_size", b"SELECT INTERVAL '1 day'",
             b"interval", 1186, 16),
            (b"describe_oid_size", b"SELECT 1::oid", b"oid", 26, 4),
            (b"describe_regtype_size", b"SELECT 1::regtype",
             b"regtype", 2206, 4)):
        parse = statement_name + b"\0" + query + b"\0" + struct.pack("!H", 0)
        sock.sendall(typed(b"P", parse) +
                     typed(b"D", b"S" + statement_name + b"\0") + typed(b"S"))
        assert row_description_fields(read_until_ready(sock)) == [
            (expected_name, 0, 0, expected_oid, expected_size, -1, 0)
        ]
        assert row_description_fields(simple_query(sock, query.decode())) == [
            (expected_name, 0, 0, expected_oid, expected_size, -1, 0)
        ]

    for statement_name, number, expected_oid, expected_size in (
            (b"describe_int8_literal", b"2147483648", 20, 8),
            (b"describe_numeric_literal", b"9223372036854775808", 1700, -1),
            (b"describe_negative_int4", b"-2147483648", 23, 4)):
        parse = (statement_name + b"\0SELECT " + number + b"\0" +
                 struct.pack("!H", 0))
        sock.sendall(typed(b"P", parse) +
                     typed(b"D", b"S" + statement_name + b"\0") + typed(b"S"))
        assert row_description_fields(read_until_ready(sock)) == [
            (b"?column?", 0, 0, expected_oid, expected_size, -1, 0)
        ]

    for statement_name, query, expected_name, expected_oid, expected_size in (
            (b"describe_sum", b"SELECT 1 + 2", b"?column?", 23, 4),
            (b"describe_function", b"SELECT lower('X')", b"lower", 25, -1),
            (b"describe_cast", b"SELECT CAST(42 AS integer)", b"int4", 23, 4)):
        parse = statement_name + b"\0" + query + b"\0" + struct.pack("!H", 0)
        sock.sendall(typed(b"P", parse) +
                     typed(b"D", b"S" + statement_name + b"\0") + typed(b"S"))
        fields = row_description_fields(read_until_ready(sock))
        assert fields == [
            (expected_name, 0, 0, expected_oid, expected_size, -1, 0)
        ], (query, fields)

    # Describe is analysis only: a non-returning INSERT reports NoData and
    # must not execute before an Execute message arrives.
    write_parse = (b"describe_write\0INSERT INTO t VALUES (909)\0" +
                   struct.pack("!H", 0))
    sock.sendall(typed(b"P", write_parse) +
                 typed(b"D", b"Sdescribe_write\0") + typed(b"S"))
    described_write = read_until_ready(sock)
    assert described_write == [
        (b"1", b""), (b"t", struct.pack("!H", 0)),
        (b"n", b""), (b"Z", b"I")
    ], described_write
    assert data_row_values(simple_query(
        sock, "SELECT id FROM t WHERE id = 909")) == []

    returning_parse = (
        b"describe_returning\0INSERT INTO t VALUES (910) "
        b"RETURNING id AS inserted_id\0" + struct.pack("!H", 0))
    sock.sendall(typed(b"P", returning_parse) +
                 typed(b"D", b"Sdescribe_returning\0") + typed(b"S"))
    returning_messages = read_until_ready(sock)
    returning_fields = row_description_fields(returning_messages)
    assert len(returning_fields) == 1 and returning_fields[0][0] == b"inserted_id", returning_fields
    assert returning_fields[0][1] != 0 and returning_fields[0][2:5] == (1, 23, 4), returning_fields
    assert data_row_values(simple_query(
        sock, "SELECT id FROM t WHERE id = 910")) == []

    update_returning = (
        b"describe_update_returning\0UPDATE t SET id = 911 WHERE id = 1 "
        b"RETURNING id + 1 AS next_id\0" + struct.pack("!H", 0))
    sock.sendall(typed(b"P", update_returning) +
                 typed(b"D", b"Sdescribe_update_returning\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"next_id", 0, 0, 23, 4, -1, 0)
    ]

    delete_returning = (
        b"describe_delete_returning\0DELETE FROM t WHERE id = 1 RETURNING *\0" +
        struct.pack("!H", 0))
    sock.sendall(typed(b"P", delete_returning) +
                 typed(b"D", b"Sdescribe_delete_returning\0") + typed(b"S"))
    delete_fields = row_description_fields(read_until_ready(sock))
    assert len(delete_fields) == 1 and delete_fields[0][0] == b"id", delete_fields
    assert delete_fields[0][1] != 0 and delete_fields[0][2:5] == (1, 23, 4), delete_fields
    assert data_row_values(simple_query(
        sock, "SELECT id FROM t WHERE id = 1")) == [[b"1"]]

    values_parse = (b"describe_values\0VALUES (1, 'x')\0" +
                    struct.pack("!H", 0))
    sock.sendall(typed(b"P", values_parse) +
                 typed(b"D", b"Sdescribe_values\0") + typed(b"S"))
    values_fields = row_description_fields(read_until_ready(sock))
    assert values_fields == [
        (b"column1", 0, 0, 23, 4, -1, 0),
        (b"column2", 0, 0, 25, -1, -1, 0),
    ], values_fields

    multi_values = (
        b"describe_multi_values\0VALUES (1, 'x'), (2.5, 'y')\0" +
        struct.pack("!H", 0))
    sock.sendall(typed(b"P", multi_values) +
                 typed(b"D", b"Sdescribe_multi_values\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"column1", 0, 0, 1700, -1, -1, 0),
        (b"column2", 0, 0, 25, -1, -1, 0),
    ]

    mixed_unknown_values = (
        b"describe_mixed_unknown_values\0VALUES (1), ('2'), (NULL)\0" +
        struct.pack("!H", 0))
    sock.sendall(typed(b"P", mixed_unknown_values) +
                 typed(b"D", b"Sdescribe_mixed_unknown_values\0") +
                 typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"column1", 0, 0, 23, 4, -1, 0)
    ]

    wide_values = (
        b"describe_wide_values\0VALUES (2147483648), "
        b"(9223372036854775808)\0" + struct.pack("!H", 0))
    sock.sendall(typed(b"P", wide_values) +
                 typed(b"D", b"Sdescribe_wide_values\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"column1", 0, 0, 1700, -1, -1, 0)
    ]

    typed_temporal_values = (
        b"describe_typed_temporal_values\0"
        b"VALUES (DATE '2024-01-01'), "
        b"(TIMESTAMP '2024-01-02 03:04:05')\0" +
        struct.pack("!H", 0))
    sock.sendall(typed(b"P", typed_temporal_values) +
                 typed(b"D", b"Sdescribe_typed_temporal_values\0") +
                 typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"column1", 0, 0, 1114, 8, -1, 0)
    ]

    parameter_values = (b"describe_parameter_values\0VALUES ($1)\0" +
                        struct.pack("!H", 1) + struct.pack("!I", 20))
    sock.sendall(typed(b"P", parameter_values) +
                 typed(b"D", b"Sdescribe_parameter_values\0") + typed(b"S"))
    assert row_description_fields(read_until_ready(sock)) == [
        (b"column1", 0, 0, 20, 8, -1, 0)
    ]

    # A declared int8 parameter must retain that type across every VALUES
    # row, even when its bound text happens to fit in int4.
    multi_parameter_parse = (
        b"describe_multi_parameter_values\0VALUES ($1), ($1), (2)\0" +
        struct.pack("!H", 1) + struct.pack("!I", 20))
    multi_parameter_bind = (
        b"multi_parameter_values_portal\0describe_multi_parameter_values\0" +
        struct.pack("!H", 0) + struct.pack("!H", 1) +
        struct.pack("!i", 1) + b"7" + struct.pack("!H", 0))
    sock.sendall(
        typed(b"P", multi_parameter_parse) +
        typed(b"D", b"Sdescribe_multi_parameter_values\0") +
        typed(b"B", multi_parameter_bind) +
        typed(b"D", b"Pmulti_parameter_values_portal\0") +
        typed(b"E", b"multi_parameter_values_portal\0" +
              struct.pack("!I", 0)) + typed(b"S"))
    multi_parameter_messages = read_until_ready(sock)
    multi_parameter_fields = [
        row_description_fields([message]) for message in
        multi_parameter_messages if message[0] == b"T"]
    assert multi_parameter_fields == [
        [(b"column1", 0, 0, 20, 8, -1, 0)],
        [(b"column1", 0, 0, 20, 8, -1, 0)],
    ], multi_parameter_messages
    assert data_row_values(multi_parameter_messages) == [
        [b"7"], [b"7"], [b"2"]
    ], multi_parameter_messages

    merge_returning = (
        b"describe_merge_returning\0MERGE INTO t AS dst USING t AS src "
        b"ON dst.id = src.id WHEN MATCHED THEN DO NOTHING "
        b"RETURNING dst.id AS merged_id\0" + struct.pack("!H", 0))
    sock.sendall(typed(b"P", merge_returning) +
                 typed(b"D", b"Sdescribe_merge_returning\0") + typed(b"S"))
    merge_fields = row_description_fields(read_until_ready(sock))
    assert len(merge_fields) == 1 and merge_fields[0][0] == b"merged_id", merge_fields
    assert merge_fields[0][1] != 0 and merge_fields[0][2:5] == (1, 23, 4), merge_fields
    assert data_row_values(simple_query(
        sock, "SELECT id FROM t WHERE id = 1")) == [[b"1"]]


def extended_query_error_recovery(sock):
    # A Parse error puts the extended-query protocol into the ignore-until-Sync
    # state. Bind/Execute sent before Sync must not run or emit completions.
    parse = b"\0SELECT 1\0" + struct.pack("!H", 1)
    bind = b"\0\0" + struct.pack("!H", 0) + struct.pack("!H", 0) + struct.pack("!H", 0)
    execute = b"\0" + struct.pack("!I", 0)
    sock.sendall(typed(b"P", parse) + typed(b"B", bind) + typed(b"E", execute) + typed(b"S"))
    messages = read_until_ready(sock)
    assert sum(kind == b"E" for kind, _ in messages) == 1
    assert not any(kind in (b"1", b"2", b"C", b"D") for kind, _ in messages)
    assert messages[-1] == (b"Z", b"I")

    # The connection is usable again after Sync.
    messages = simple_query(sock, "SELECT id FROM t")
    assert any(kind == b"D" for kind, _ in messages)
    assert any(kind == b"C" for kind, _ in messages)


def transaction_error_state_recovery(sock):
    # An error inside an explicit transaction must make the transaction
    # rollback-only. COMMIT is PostgreSQL-compatible shorthand for rollback in
    # this state; it must not publish the earlier INSERT.
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO t VALUES (41)"))
    failed = simple_query(sock, "INSERT INTO t VALUES (41, 42)")
    assert any(kind == b"E" for kind, _ in failed), failed
    assert failed[-1] == (b"Z", b"E"), failed
    aborted = simple_query(sock, "SELECT id FROM t WHERE id = 41")
    assert any(kind == b"E" for kind, _ in aborted), aborted
    assert aborted[-1] == (b"Z", b"E"), aborted
    committed = simple_query(sock, "COMMIT")
    assert committed[-1] == (b"Z", b"I"), committed
    assert data_row_values(simple_query(sock, "SELECT id FROM t WHERE id = 41")) == []

    # ROLLBACK TO SAVEPOINT is also a legal recovery command and clears the
    # failed state while retaining the surrounding transaction.
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(sock, "SAVEPOINT tx_error"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO t VALUES (42)"))
    failed = simple_query(sock, "INSERT INTO t VALUES (42, 43)")
    assert any(kind == b"E" for kind, _ in failed)
    recovered = simple_query(sock, "ROLLBACK TO SAVEPOINT tx_error")
    assert recovered[-1] == (b"Z", b"T"), recovered
    assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
    assert data_row_values(simple_query(sock, "SELECT id FROM t WHERE id = 42")) == []


def prepared_transaction_error_boundaries(sock):
    # Distinguish a genuinely missing local transaction from an active
    # transaction whose backend-local state cannot safely enter 2PC.
    missing_local = simple_query(sock, "PREPARE TRANSACTION 'no_local_txn'")
    missing_error = next(body for kind, body in missing_local if kind == b"E")
    assert b"C25P01\0" in missing_error, missing_local
    assert missing_local[-1] == (b"Z", b"I"), missing_local

    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO t VALUES (440)"))
    prepared_ok = simple_query(sock, "PREPARE TRANSACTION 'protocol_2pc_ok'")
    assert any(kind == b"C" and body == b"PREPARE TRANSACTION\0"
               for kind, body in prepared_ok), prepared_ok
    assert prepared_ok[-1] == (b"Z", b"I"), prepared_ok
    rollback_prepared = simple_query(
        sock, "ROLLBACK PREPARED 'protocol_2pc_ok'")
    assert any(kind == b"C" and body == b"ROLLBACK PREPARED\0"
               for kind, body in rollback_prepared), rollback_prepared
    assert data_row_values(simple_query(
        sock, "SELECT id FROM t WHERE id = 440")) == []

    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "ALTER TABLE t ADD COLUMN prepared_note TEXT"))
    ddl_prepared = simple_query(sock, "PREPARE TRANSACTION 'ddl_protocol_xid'")
    ddl_error = next(body for kind, body in ddl_prepared if kind == b"E")
    assert b"C0A000\0" in ddl_error, ddl_prepared
    assert ddl_prepared[-1] == (b"Z", b"E"), ddl_prepared
    assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
    restored_fields = row_description_fields(simple_query(sock, "SELECT * FROM t"))
    assert [field[0] for field in restored_fields] == [b"id"], restored_fields

    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE deferred_parent (id INT PRIMARY KEY)"))
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE deferred_child (id INT PRIMARY KEY, pid INT, "
              "CONSTRAINT deferred_child_fk FOREIGN KEY (pid) "
              "REFERENCES deferred_parent(id) DEFERRABLE INITIALLY DEFERRED)"))
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO deferred_child VALUES (1, 999)"))
    fk_prepare = simple_query(
        sock, "PREPARE TRANSACTION 'deferred_fk_protocol'")
    fk_error = next(body for kind, body in fk_prepare if kind == b"E")
    assert b"C23503\0" in fk_error, fk_prepare
    # Deferred validation aborts PREPARE itself and ends the transaction,
    # just as a failed COMMIT does. Recovery must not need another ROLLBACK.
    assert fk_prepare[-1] == (b"Z", b"I"), fk_prepare
    after_failed_prepare = simple_query(sock, "SELECT id FROM deferred_child")
    assert not any(kind == b"E" for kind, _ in after_failed_prepare), after_failed_prepare
    assert after_failed_prepare[-1] == (b"Z", b"I"), after_failed_prepare
    assert data_row_values(after_failed_prepare) == []

    # SET CONSTRAINTS ... IMMEDIATE is retroactive. The violation belongs to
    # this statement, and ROLLBACK TO must discard the queued event created
    # after the savepoint so the transaction can resume.
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert simple_query(sock, "SAVEPOINT deferred_boundary")[-1] == \
        (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO deferred_child VALUES (2, 998)"))
    forced_check = simple_query(sock, "SET CONSTRAINTS ALL IMMEDIATE")
    forced_error = next(body for kind, body in forced_check if kind == b"E")
    assert b"C23503\0" in forced_error, forced_check
    assert forced_check[-1] == (b"Z", b"E"), forced_check
    assert simple_query(sock, "ROLLBACK TO SAVEPOINT deferred_boundary")[-1] == \
        (b"Z", b"T")
    assert not any(kind == b"E" for kind, _ in simple_query(
        sock, "SET CONSTRAINTS ALL IMMEDIATE"))
    assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
    assert data_row_values(simple_query(
        sock, "SELECT id FROM deferred_child WHERE id = 2")) == []

    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "CREATE TABLE deferred_check (id INT PRIMARY KEY, value INT, "
              "CONSTRAINT deferred_positive CHECK (value > 0) "
              "DEFERRABLE INITIALLY DEFERRED)"))
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "INSERT INTO deferred_check VALUES (1, 0)"))
    check_commit = simple_query(sock, "COMMIT")
    check_error = next(body for kind, body in check_commit if kind == b"E")
    assert b"C23514\0" in check_error, check_commit
    assert check_commit[-1] == (b"Z", b"I"), check_commit
    after_failed_commit = simple_query(sock, "SELECT id FROM deferred_check")
    assert not any(kind == b"E" for kind, _ in after_failed_commit), after_failed_commit
    assert after_failed_commit[-1] == (b"Z", b"I"), after_failed_commit
    assert data_row_values(after_failed_commit) == []

    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    assert any(kind == b"C" for kind, _ in simple_query(
        sock, "NOTIFY prepared_notify, 'must_not_escape'"))
    notify_prepare = simple_query(
        sock, "PREPARE TRANSACTION 'prepared_notify_protocol'")
    notify_error = next(body for kind, body in notify_prepare if kind == b"E")
    assert b"C0A000\0" in notify_error, notify_prepare
    assert notify_prepare[-1] == (b"Z", b"E"), notify_prepare
    assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")

    # Two-phase completion commands are not substitutes for local transaction
    # recovery. They must remain rejected while the backend is in 25P02.
    assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
    failed = simple_query(sock, "INSERT INTO t VALUES (43, 44)")
    assert any(kind == b"E" for kind, _ in failed), failed
    prepared = simple_query(sock, "COMMIT PREPARED 'missing_protocol_xid'")
    assert any(kind == b"E" for kind, _ in prepared), prepared
    assert prepared[-1] == (b"Z", b"E"), prepared
    assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")

    # Outside a transaction, an unknown prepared transaction is an execution
    # error rather than a successful command with informational output.
    missing = simple_query(sock, "ROLLBACK PREPARED 'missing_protocol_xid'")
    assert any(kind == b"E" for kind, _ in missing), missing
    assert missing[-1] == (b"Z", b"I"), missing


def main():
    if not os.path.exists(DBMS_MAIN):
        raise SystemExit("run scripts/build.sh first")

    work_dir = tempfile.mkdtemp(prefix="dbms-pg-protocol-")
    process = None
    try:
        os.mkdir(os.path.join(work_dir, "info"))
        open(os.path.join(work_dir, "info", "tlist.lst"), "wb").close()
        write_auth_catalog(work_dir, "alice", "secret")
        with open(os.path.join(work_dir, "pg_hba.conf"), "w", encoding="utf-8") as hba:
            hba.write("host all alice 127.0.0.1/32 scram-sha-256\n"
                      "host all +analyst 127.0.0.1/32 scram-sha-256\n")
        with open(os.path.join(work_dir, "dbms.conf"), "w", encoding="utf-8") as config:
            config.write("max_connections=1\nmax_notify_queue_pages=1\n")

        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        process = subprocess.Popen(
            [DBMS_MAIN, "--data-dir", work_dir,
             "--server", str(port), "--insecure"],
            cwd=work_dir,
            # Parts of this regression exercise extended-mode project
            # commands (SET GLOBAL plan invalidation, DIV-11).
            env=dict(os.environ, DBMS_COMPATIBILITY_MODE="extended"),
            # The protocol test deliberately drives many commands.  Do not
            # leave a child stdout/stderr PIPE unread: once its buffer fills,
            # the server blocks while the client waits for ReadyForQuery.
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        sock = socket.socket()
        sock.settimeout(SOCKET_TIMEOUT)
        deadline = time.time() + STARTUP_TIMEOUT
        while True:
            try:
                sock.connect(("127.0.0.1", port))
                break
            except OSError:
                if time.time() >= deadline:
                    raise
                time.sleep(0.05)

        startup(sock, "alice", "info")

        # max_connections controls the live accept path at startup.  ALTER
        # SYSTEM/extended SET GLOBAL only persist a pending restart value.
        limited_sock = socket.socket()
        limited_sock.connect(("127.0.0.1", port))
        assert wait_for_disconnect(limited_sock), "startup max_connections was ignored"
        limited_sock.close()

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "SET GLOBAL max_connections = 2"))
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "max_connections") == b"1"
        with open(os.path.join(work_dir, "dbms.conf"), encoding="utf-8") as config:
            assert "max_connections=2\n" in config.read()
        reload_messages = simple_query(sock, "SELECT pg_reload_conf()")
        assert data_row_values(reload_messages) == [[b"t"]], reload_messages
        reload_fields = row_description_fields(reload_messages)
        assert len(reload_fields) == 1, reload_fields
        assert reload_fields[0][0] == b"pg_reload_conf", reload_fields
        assert reload_fields[0][3] == 16, reload_fields
        assert (b"C", b"SELECT 1\0") in reload_messages, reload_messages
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "max_connections") == b"1"
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "SET GLOBAL max_connections = 64"))

        # A restart installs the persisted value.
        sock.sendall(typed(b"X"))
        sock.close()
        process.terminate()
        # Graceful SIGTERM includes durable catalog/WAL/cache writeback.  A
        # populated protocol-test cluster can legitimately need more than
        # five seconds on a busy or slower filesystem; keep the bound finite
        # and independently configurable instead of racing the flush path.
        process.wait(timeout=SHUTDOWN_TIMEOUT)
        process = subprocess.Popen(
            [DBMS_MAIN, "--data-dir", work_dir,
             "--server", str(port), "--insecure"],
            cwd=work_dir,
            env=dict(os.environ, DBMS_COMPATIBILITY_MODE="extended"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        sock = socket.socket()
        sock.settimeout(SOCKET_TIMEOUT)
        deadline = time.time() + STARTUP_TIMEOUT
        while True:
            try:
                sock.connect(("127.0.0.1", port))
                break
            except OSError:
                if time.time() >= deadline:
                    raise
                time.sleep(0.05)
        backend_pid, backend_secret = startup(
            sock, "alice", "info", protocol_version=196610,
            protocol_options={"_pq_.unsupported_test": "1"})
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "max_connections") == b"64"

        # CancelRequest must validate the unpredictable BackendKeyData secret
        # and interrupt the query that is active at receipt time. A forged key
        # cannot stop the query; a correct request returns no packet on its
        # auxiliary socket and produces 57014 on the original connection.
        sock.sendall(typed(
            b"Q",
            b"SELECT 1 FROM generate_series(1, 9223372036854775807) g\0"))
        time.sleep(0.05)
        send_cancel_request(port, backend_pid, backend_secret ^ 0xFFFFFFFF)
        time.sleep(0.05)
        send_cancel_request(port, backend_pid, backend_secret)
        cancelled = read_until_ready(sock)
        assert any(kind == b"E" and b"C57014\0" in body
                   for kind, body in cancelled), cancelled
        assert cancelled[-1] == (b"Z", b"I"), cancelled
        # A valid key received while idle must not poison the next statement.
        send_cancel_request(port, backend_pid, backend_secret)
        assert data_row_values(simple_query(sock, "SELECT 1")) == [[b"1"]]

        # Row/page lock waits must use cooperative polling as well; an
        # unbounded shared_mutex wait used to make CancelRequest ineffective
        # until the blocker committed.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE cancel_wait (id INT PRIMARY KEY, v INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO cancel_wait VALUES (1, 0)"))
        lock_sock = socket.create_connection(("127.0.0.1", port))
        lock_sock.settimeout(SOCKET_TIMEOUT)
        startup(lock_sock, "alice", "info")
        assert simple_query(lock_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            lock_sock, "UPDATE cancel_wait SET v = 1 WHERE id = 1"))
        sock.sendall(typed(
            b"Q", b"UPDATE cancel_wait SET v = 2 WHERE id = 1\0"))
        time.sleep(0.05)
        send_cancel_request(port, backend_pid, backend_secret)
        lock_cancelled = read_until_ready(sock)
        assert any(kind == b"E" and b"C57014\0" in body
                   for kind, body in lock_cancelled), lock_cancelled
        assert lock_cancelled[-1] == (b"Z", b"I"), lock_cancelled
        assert simple_query(lock_sock, "ROLLBACK")[-1] == (b"Z", b"I")
        lock_sock.sendall(typed(b"X"))
        lock_sock.close()
        assert data_row_values(simple_query(
            sock, "SELECT v FROM cancel_wait WHERE id = 1")) == [[b"0"]]

        # Startup run-time parameters must become real connection-local
        # defaults.  The legacy options string uses PostgreSQL's backslash
        # escaping and is applied after individually supplied parameters.
        startup_settings_sock = socket.create_connection(("127.0.0.1", port))
        startup_settings_sock.settimeout(SOCKET_TIMEOUT)
        startup(
            startup_settings_sock, "alice", "info",
            application_name="direct-client",
            startup_parameters={
                "client_encoding": "UTF-8",
                "replication": "off",
                "lc_monetary": "en_US.utf8",
                "statement_timeout": "222",
                "options": ("-c statement_timeout=321 -clock_timeout=17 "
                            "--deadlock_timeout=19 "
                            "-c application_name=options\\ client "
                            "--search_path=public"),
            },
            expected_application_name="direct-client", expected_search_path="public")
        settings = simple_query(startup_settings_sock,
                                "SELECT name, setting, unit FROM pg_settings")
        assert setting_value(settings, "statement_timeout") == b"222"
        assert setting_value(settings, "lock_timeout") == b"17"
        assert setting_value(settings, "deadlock_timeout") == b"19"
        assert data_row_values(simple_query(
            startup_settings_sock, "SHOW client_encoding")) == [[b"UTF8"]]
        assert data_row_values(simple_query(
            startup_settings_sock, "SHOW search_path")) == [[b"public"]]
        assert data_row_values(simple_query(
            startup_settings_sock, "SHOW lc_monetary")) == [[b"en_US.utf8"]]
        assert setting_value(settings, "lc_monetary") == b"en_US.utf8"

        # The startup-options probe above owns its short deadline. Later
        # ParameterStatus framing checks do not impose that latency budget.
        clear_startup_timeout = simple_query(startup_settings_sock, "SET statement_timeout = 0")
        assert any(kind == b"C" for kind, _ in clear_startup_timeout), clear_startup_timeout
        assert clear_startup_timeout[-1] == (b"Z", b"I"), clear_startup_timeout
        assert setting_value(simple_query(startup_settings_sock, "SELECT name, setting, unit FROM pg_settings"),
                             "statement_timeout") == b"0"

        changed_name = simple_query(
            startup_settings_sock,
            "SET application_name = 'simple-client'")
        assert parameter_status_values(changed_name) == [
            (b"application_name", b"simple-client")]
        command_index = next(i for i, message in enumerate(changed_name)
                             if message[0] == b"C")
        status_index = next(i for i, message in enumerate(changed_name)
                            if message[0] == b"S")
        assert command_index < status_index < len(changed_name) - 1, changed_name
        unchanged_name = simple_query(
            startup_settings_sock,
            "SET application_name = 'simple-client'")
        assert parameter_status_values(unchanged_name) == [], unchanged_name
        final_name = simple_query(
            startup_settings_sock,
            "SET application_name = 'intermediate'; "
            "SET application_name = 'final-client'")
        assert parameter_status_values(final_name) == [
            (b"application_name", b"final-client")], final_name

        timezone_change = simple_query(
            startup_settings_sock, "SET TIME ZONE '+08:00'")
        assert parameter_status_values(timezone_change) == [
            (b"TimeZone", b"+08:00")], timezone_change
        timezone_reset = simple_query(startup_settings_sock,
                                      "RESET TIME ZONE")
        assert parameter_status_values(timezone_reset) == [
            (b"TimeZone", b"UTC")], timezone_reset

        # Extended Query reports changed GUCs once at Sync, after the command
        # result and before ReadyForQuery.
        parse = (b"\0SET application_name = 'extended-client'\0" +
                 struct.pack("!H", 0))
        bind = (b"\0\0" + struct.pack("!H", 0) +
                struct.pack("!H", 0) + struct.pack("!H", 0))
        execute = b"\0" + struct.pack("!I", 0)
        startup_settings_sock.sendall(
            typed(b"P", parse) + typed(b"B", bind) +
            typed(b"E", execute) + typed(b"S"))
        extended_status = read_until_ready(startup_settings_sock)
        assert parameter_status_values(extended_status) == [
            (b"application_name", b"extended-client")], extended_status
        assert extended_status[-1] == (b"Z", b"I"), extended_status

        reset_name = simple_query(startup_settings_sock,
                                  "RESET application_name")
        assert parameter_status_values(reset_name) == [
            (b"application_name", b"direct-client")], reset_name
        startup_settings_sock.sendall(typed(b"X"))
        startup_settings_sock.close()

        # Unsupported/invalid startup settings must fail closed after
        # authentication instead of being silently ignored.  Replication
        # mode remains owned by PROTO-10, and non-UTF8 transcoding by
        # PROTO-11.
        for startup_parameters, sqlstate in [
                ({"client_encoding": "LATIN1"}, "0A000"),
                ({"replication": "database"}, "0A000"),
                ({"replication": "maybe"}, "22023"),
                ({"lc_monetary": "dbms_missing_locale"}, "22023"),
                ({"options": "-c made_up_parameter=1"}, "42704"),
                ({"options": "-c"}, "42601")]:
            rejected_sock = socket.create_connection(("127.0.0.1", port))
            rejected_sock.settimeout(SOCKET_TIMEOUT)
            startup_fails(rejected_sock, "alice", "info", sqlstate,
                          startup_parameters=startup_parameters)
            rejected_sock.close()

        # PostgreSQL defaults an omitted database name to the user name,
        # not to a product-specific database.  There is no database alice in
        # this fixture, so the correctly resolved target fails with 3D000.
        default_database_sock = socket.create_connection(("127.0.0.1", port))
        default_database_sock.settimeout(SOCKET_TIMEOUT)
        startup_fails(default_database_sock, "alice", None, "3D000")
        default_database_sock.close()

        malformed_startup_sock = socket.socket()
        malformed_startup_sock.settimeout(SOCKET_TIMEOUT)
        malformed_startup_sock.connect(("127.0.0.1", port))
        malformed_startup_sock.sendall(frame(
            struct.pack("!I", 196608) + b"user\0alice\0"))
        kind, body = read_message(malformed_startup_sock)
        assert kind == b"E" and b"C08P01\0" in body, (kind, body)
        assert wait_for_disconnect(malformed_startup_sock)
        malformed_startup_sock.close()
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "SET GLOBAL max_notify_queue_pages = 2"))
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "max_notify_queue_pages") == b"1"
        reload_messages = simple_query(sock, "SELECT pg_reload_conf()")
        assert data_row_values(reload_messages) == [[b"t"]], reload_messages
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "max_notify_queue_pages") == b"1"

        # Executor NOTICE/WARNING lines are asynchronous NoticeResponse
        # frames with the standard diagnostic fields.  They must not become
        # result rows or replace the command tag.
        notice_messages = simple_query(
            sock, "DROP TABLE IF EXISTS protocol_notice_missing")
        notice_index = next(i for i, message in enumerate(notice_messages)
                            if message[0] == b"N")
        command_index = next(i for i, message in enumerate(notice_messages)
                             if message[0] == b"C")
        fields = diagnostic_fields(notice_messages[notice_index][1])
        assert fields == {
            b"S": b"NOTICE", b"V": b"NOTICE", b"C": b"00000",
            b"M": b'table "protocol_notice_missing" does not exist, skipping'
        }, fields
        assert notice_index < command_index, notice_messages
        assert not any(kind in (b"T", b"D") for kind, _ in notice_messages), \
            notice_messages

        # A Simple Query message may carry multiple statements.  Split only
        # on top-level semicolons, return one result per statement and one
        # ReadyForQuery for the whole message.
        multi_messages = simple_query(
            sock, "SELECT ';' AS semicolon /* ; nested /* ; */ */; "
                  "SELECT 2 AS second_value -- ; in comment\n; "
                  "SELECT 3 AS third_value")
        assert data_row_values(multi_messages) == [
            [b";"], [b"2"], [b"3"]
        ], multi_messages
        assert sum(kind == b"T" for kind, _ in multi_messages) == 3, multi_messages
        assert sum(kind == b"C" for kind, _ in multi_messages) == 3, multi_messages
        assert sum(kind == b"Z" for kind, _ in multi_messages) == 1, multi_messages

        # Whitespace, comments and redundant separators contain no SQL
        # statement. PostgreSQL answers with one EmptyQueryResponse and one
        # ReadyForQuery, without a command tag or row metadata.
        empty_messages = simple_query(
            sock, " ; -- empty statement\n /* nested /* empty */ comment */ ; ")
        assert empty_messages == [(b"I", b""), (b"Z", b"I")], empty_messages

        # In the absence of explicit transaction control, the statements in
        # one Q message are one implicit transaction.  Stop at the first
        # error and roll back earlier writes; never execute later statements.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_batch_atomic (id INT PRIMARY KEY)"))
        batch_error = simple_query(
            sock, "INSERT INTO protocol_batch_atomic VALUES (80); "
                  "INSERT INTO protocol_missing_table VALUES (1); "
                  "INSERT INTO protocol_batch_atomic VALUES (81)")
        assert sum(kind == b"C" for kind, _ in batch_error) == 1, batch_error
        assert sum(kind == b"E" for kind, _ in batch_error) == 1, batch_error
        assert batch_error[-1] == (b"Z", b"I"), batch_error
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_batch_atomic")) == []

        explicit_batch = simple_query(
            sock, "BEGIN; INSERT INTO protocol_batch_atomic VALUES (82); "
                  "SELECT id FROM protocol_batch_atomic WHERE id = 82")
        assert explicit_batch[-1] == (b"Z", b"T"), explicit_batch
        assert data_row_values(explicit_batch) == [[b"82"]], explicit_batch
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_batch_atomic WHERE id = 82")) == []

        # Control messages have fixed bodies.  A NUL-terminated Query cannot
        # hide trailing SQL, and malformed Flush/Sync frames must produce a
        # protocol-violation error without desynchronizing the connection.
        sock.sendall(typed(b"Q", b"SELECT 11\0SELECT 12\0"))
        malformed_query = read_until_ready(sock)
        assert not any(kind == b"D" for kind, _ in malformed_query), malformed_query
        assert b"C08P01\0" in next(
            body for kind, body in malformed_query if kind == b"E")
        assert malformed_query[-1] == (b"Z", b"I"), malformed_query

        sock.sendall(typed(b"H", b"garbage") + typed(b"S"))
        malformed_flush = read_until_ready(sock)
        assert b"C08P01\0" in next(
            body for kind, body in malformed_flush if kind == b"E")
        sock.sendall(typed(b"S", b"garbage"))
        malformed_sync = read_until_ready(sock)
        assert b"C08P01\0" in next(
            body for kind, body in malformed_sync if kind == b"E")
        assert data_row_values(simple_query(sock, "SELECT 13")) == [[b"13"]]

        # PostgreSQL Close is idempotent: missing named or unnamed objects
        # still produce CloseComplete and must not enter skip-until-Sync.
        sock.sendall(typed(b"C", b"Sdoes_not_exist\0") +
                     typed(b"C", b"Pdoes_not_exist\0") + typed(b"S"))
        missing_close = read_until_ready(sock)
        assert missing_close == [
            (b"3", b""), (b"3", b""), (b"Z", b"I")
        ], missing_close

        empty_parse = b"empty_stmt\0\0" + struct.pack("!H", 0)
        empty_bind = (b"empty_portal\0empty_stmt\0" +
                      struct.pack("!H", 0) + struct.pack("!H", 0) +
                      struct.pack("!H", 0))
        empty_execute = b"empty_portal\0" + struct.pack("!I", 0)
        sock.sendall(typed(b"P", empty_parse) + typed(b"B", empty_bind) +
                     typed(b"E", empty_execute) + typed(b"S"))
        empty_extended = read_until_ready(sock)
        assert empty_extended == [
            (b"1", b""), (b"2", b""), (b"I", b""), (b"Z", b"I")
        ], empty_extended

        # Extended Parse accepts exactly one SQL statement.  Grammar-aware
        # splitting must reject two commands before creating the named
        # statement, then discard pipelined messages through Sync.
        multi_parse = (b"multi_stmt\0SELECT ';' AS literal; SELECT 2\0" +
                       struct.pack("!H", 0))
        sock.sendall(typed(b"P", multi_parse))
        kind, body = read_message(sock)
        assert kind == b"E" and b"C42601\0" in body, (kind, body)
        skipped_bind = (b"multi_portal\0multi_stmt\0" +
                        struct.pack("!H", 0) + struct.pack("!H", 0) +
                        struct.pack("!H", 0))
        sock.sendall(typed(b"B", skipped_bind) + typed(b"S"))
        assert read_until_ready(sock) == [(b"Z", b"I")]
        sock.sendall(typed(b"B", skipped_bind))
        kind, body = read_message(sock)
        assert kind == b"E" and b"C26000\0" in body, (kind, body)
        sock.sendall(typed(b"S"))
        assert read_until_ready(sock) == [(b"Z", b"I")]

        # Execute messages before one Sync share an implicit transaction.
        # A later execution error rolls back writes from earlier portals.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE extended_sync_atomic (id INT PRIMARY KEY)"))
        first_parse = (b"sync_insert_ok\0"
                       b"INSERT INTO extended_sync_atomic VALUES (1)\0" +
                       struct.pack("!H", 0))
        first_bind = (b"sync_portal_ok\0sync_insert_ok\0" +
                      struct.pack("!H", 0) + struct.pack("!H", 0) +
                      struct.pack("!H", 0))
        second_parse = (b"sync_insert_bad\0"
                        b"INSERT INTO extended_sync_missing VALUES (2)\0" +
                        struct.pack("!H", 0))
        second_bind = (b"sync_portal_bad\0sync_insert_bad\0" +
                       struct.pack("!H", 0) + struct.pack("!H", 0) +
                       struct.pack("!H", 0))
        execute_ok = b"sync_portal_ok\0" + struct.pack("!I", 0)
        execute_bad = b"sync_portal_bad\0" + struct.pack("!I", 0)
        sock.sendall(
            typed(b"P", first_parse) + typed(b"B", first_bind) +
            typed(b"E", execute_ok) + typed(b"P", second_parse) +
            typed(b"B", second_bind) + typed(b"E", execute_bad) +
            typed(b"S"))
        failed_group = read_until_ready(sock)
        assert any(kind == b"C" and body.startswith(b"INSERT")
                   for kind, body in failed_group), failed_group
        assert any(kind == b"E" for kind, _ in failed_group), failed_group
        assert failed_group[-1] == (b"Z", b"I"), failed_group
        assert data_row_values(simple_query(
            sock, "SELECT id FROM extended_sync_atomic")) == []

        # Named statements and portals cannot be silently replaced.  A
        # duplicate Parse/Bind aborts the current child transaction, keeps
        # previously created objects intact, and reports dedicated codes.
        # Recover at a user savepoint before reusing either object. Sync
        # alone must not clear the failed transaction state.
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        named_parse = (b"duplicate_stmt\0SELECT 21\0" +
                       struct.pack("!H", 0))
        sock.sendall(typed(b"P", named_parse))
        assert read_message(sock) == (b"1", b"")
        assert simple_query(sock, "SAVEPOINT duplicate_parse_recover")[-1] == (b"Z", b"T")
        duplicate_parse = (b"duplicate_stmt\0SELECT 22\0" +
                           struct.pack("!H", 0))
        sock.sendall(typed(b"P", duplicate_parse))
        kind, body = read_message(sock)
        assert kind == b"E" and b"C42P05\0" in body, (kind, body)
        sock.sendall(typed(b"S"))
        assert read_until_ready(sock)[-1] == (b"Z", b"E")
        assert simple_query(sock, "ROLLBACK TO duplicate_parse_recover")[-1] == (b"Z", b"T")

        named_bind = (b"duplicate_portal\0duplicate_stmt\0" +
                      struct.pack("!H", 0) + struct.pack("!H", 0) +
                      struct.pack("!H", 0))
        sock.sendall(typed(b"B", named_bind))
        assert read_message(sock) == (b"2", b"")
        assert simple_query(sock, "SAVEPOINT duplicate_bind_recover")[-1] == (b"Z", b"T")
        sock.sendall(typed(b"B", named_bind))
        kind, body = read_message(sock)
        assert kind == b"E" and b"C42P03\0" in body, (kind, body)
        sock.sendall(typed(b"S"))
        assert read_until_ready(sock)[-1] == (b"Z", b"E")
        assert simple_query(sock, "ROLLBACK TO duplicate_bind_recover")[-1] == (b"Z", b"T")
        sock.sendall(typed(
            b"E", b"duplicate_portal\0" + struct.pack("!I", 0)) +
            typed(b"S"))
        duplicate_object_result = read_until_ready(sock)
        assert data_row_values(duplicate_object_result) == [[b"21"]], \
            duplicate_object_result
        assert duplicate_object_result[-1] == (b"Z", b"T")
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")

        # LISTEN/NOTIFY is backend-local, transactional, and transported as
        # protocol NotificationResponse rather than text prepended to a query.
        notify_sock = socket.socket()
        notify_sock.settimeout(SOCKET_TIMEOUT)
        notify_sock.connect(("127.0.0.1", port))
        notify_pid, _ = startup(notify_sock, "alice", "info")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "LISTEN wire_channel"))

        assert simple_query(notify_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "NOTIFY wire_channel, 'rolled back'"))
        assert simple_query(notify_sock, "ROLLBACK")[-1] == (b"Z", b"I")
        assert notification_values(simple_query(sock, "SELECT 1")) == []

        assert simple_query(notify_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "NOTIFY wire_channel, 'before savepoint'"))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "SAVEPOINT notify_sp"))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "NOTIFY wire_channel, 'after savepoint'"))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "ROLLBACK TO SAVEPOINT notify_sp"))
        assert simple_query(notify_sock, "COMMIT")[-1] == (b"Z", b"I")
        idle_notification = read_message(sock)
        assert notification_values([idle_notification]) == [
            (notify_pid, b"wire_channel", b"before savepoint")]

        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UNLISTEN wire_channel"))
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
        committed_notify = simple_query(
            notify_sock, "NOTIFY wire_channel, 'unlisten rolled back'")
        assert any(kind == b"C" for kind, _ in committed_notify)
        assert notification_values(simple_query(sock, "SELECT 1")) == [
            (notify_pid, b"wire_channel", b"unlisten rolled back")]

        # A listener inside a transaction retains notifications until it
        # reaches a transaction boundary.  In particular, the server's idle
        # socket poll and statements inside that transaction must not emit A.
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "NOTIFY wire_channel, 'receiver transaction boundary'"))
        in_listener_transaction = simple_query(sock, "SELECT 1")
        assert notification_values(in_listener_transaction) == []
        listener_commit = simple_query(sock, "COMMIT")
        assert notification_values(listener_commit) == [
            (notify_pid, b"wire_channel", b"receiver transaction boundary")]
        assert listener_commit[-1] == (b"Z", b"I")

        empty_queue_usage = simple_query(
            notify_sock, "SELECT pg_notification_queue_usage()")
        assert float(data_row_values(empty_queue_usage)[0][0]) == 0.0
        assert row_description_fields(empty_queue_usage)[0][3:5] == (701, 8)

        # With a one-page startup queue, one near-maximum payload occupies
        # most of the queue while the listener is in a transaction.  A second
        # transaction must fail before commit with PostgreSQL's 54000, then
        # the first logical entry is released after the receiver consumes it.
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "CREATE TABLE notify_queue_atomic (id INT)"))
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        queue_payload = "q" * 7900
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "NOTIFY wire_channel, '" + queue_payload + "'"))
        occupied_queue_usage = float(data_row_values(simple_query(
            notify_sock,
            "SELECT pg_notification_queue_usage()"))[0][0])
        assert 0.9 < occupied_queue_usage < 1.0
        assert simple_query(notify_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "INSERT INTO notify_queue_atomic VALUES (1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "NOTIFY wire_channel, '" + ("r" * 7900) + "'"))
        full_queue = simple_query(notify_sock, "COMMIT")
        assert any(kind == b"E" and b"C54000\x00" in body
                   for kind, body in full_queue), full_queue
        assert simple_query(notify_sock, "ROLLBACK")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(
            notify_sock, "SELECT id FROM notify_queue_atomic")) == []
        queue_drain = simple_query(sock, "COMMIT")
        assert notification_values(queue_drain) == [
            (notify_pid, b"wire_channel", queue_payload.encode())]
        assert float(data_row_values(simple_query(
            notify_sock,
            "SELECT pg_notification_queue_usage()"))[0][0]) == 0.0

        # Two concurrent sessions authenticated as the same role must each
        # retain their own queue; consuming one must not consume the other.
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "LISTEN shared_role_channel"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "LISTEN shared_role_channel"))
        self_notify = simple_query(
            notify_sock, "NOTIFY shared_role_channel, 'both backends'")
        assert notification_values(self_notify) == [
            (notify_pid, b"shared_role_channel", b"both backends")]
        assert notification_values(simple_query(sock, "SELECT 1")) == [
            (notify_pid, b"shared_role_channel", b"both backends")]

        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UNLISTEN wire_channel"))
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock, "NOTIFY wire_channel, 'after unlisten commit'"))
        assert notification_values(simple_query(sock, "SELECT 1")) == []

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE DATABASE notify_other"))
        other_db_sock = socket.socket()
        other_db_sock.settimeout(SOCKET_TIMEOUT)
        other_db_sock.connect(("127.0.0.1", port))
        startup(other_db_sock, "alice", "notify_other")
        assert any(kind == b"C" for kind, _ in simple_query(
            other_db_sock,
            "NOTIFY shared_role_channel, 'other database'"))
        assert notification_values(simple_query(sock, "SELECT 1")) == []
        other_db_sock.sendall(typed(b"X"))
        other_db_sock.close()

        # Channel identifiers are parsed (including quoted case, punctuation,
        # and doubled quotes) and payload string literals are decoded. Invalid
        # trailing tokens and the 8000-byte payload boundary fail closed.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, 'LISTEN "MiXed,Channel"'))
        quoted_notify = simple_query(
            notify_sock, 'NOTIFY "MiXed,Channel", \'It\'\'s Mixed\'')
        assert any(kind == b"C" for kind, _ in quoted_notify)
        assert notification_values([read_message(sock)]) == [
            (notify_pid, b"MiXed,Channel", b"It's Mixed")]

        long_statement_channel = "n" * 64
        truncated_statement_channel = b"n" * 63
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "LISTEN " + long_statement_channel))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "NOTIFY " + long_statement_channel + ", 'identifier clipped'"))
        assert notification_values([read_message(sock)]) == [
            (notify_pid, truncated_statement_channel, b"identifier clipped")]

        for invalid_notification_sql in (
                "LISTEN two words",
                "NOTIFY wire_channel, payload",
                "NOTIFY wire_channel, 'payload' trailing"):
            invalid_notification = simple_query(
                notify_sock, invalid_notification_sql)
            assert any(kind == b"E" and b"C42601\x00" in body
                       for kind, body in invalid_notification), \
                invalid_notification

        oversized_notify = simple_query(
            notify_sock,
            "NOTIFY wire_channel, '" + ("x" * 8000) + "'")
        assert any(kind == b"E" and b"C22023\x00" in body
                   for kind, body in oversized_notify), oversized_notify
        assert notification_values(simple_query(sock, "SELECT 1")) == []

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "LISTEN function_channel"))
        function_notify = simple_query(
            notify_sock,
            "SELECT pg_notify('function_' || 'channel', "
            "'pay' || 'load')")
        assert data_row_values(function_notify) == [[b""]]
        function_fields = row_description_fields(function_notify)
        assert function_fields[0][0] == b"pg_notify"
        assert function_fields[0][3:5] == (2278, 4)
        assert notification_values([read_message(sock)]) == [
            (notify_pid, b"function_channel", b"payload")]

        null_payload_notify = simple_query(
            notify_sock, "SELECT pg_notify('function_channel', NULL)")
        assert data_row_values(null_payload_notify) == [[b""]]
        assert notification_values([read_message(sock)]) == [
            (notify_pid, b"function_channel", b"")]

        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "CREATE TABLE notify_payloads (payload TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            notify_sock,
            "INSERT INTO notify_payloads VALUES ('row one'), ('row two')"))
        row_function_notify = simple_query(
            notify_sock,
            "SELECT pg_notify('function_channel', payload) "
            "FROM notify_payloads ORDER BY payload")
        assert data_row_values(row_function_notify) == [[b""], [b""]]
        assert row_description_fields(row_function_notify)[0][3:5] == (2278, 4)
        assert [notification_values([read_message(sock)]),
                notification_values([read_message(sock)])] == [
            [(notify_pid, b"function_channel", b"row one")],
            [(notify_pid, b"function_channel", b"row two")]]

        # A top-level SELECT is still a transaction for notification side
        # effects: a later expression error and an explicit rollback must
        # discard a pg_notify call already evaluated in that statement/txn.
        failed_function_notify = simple_query(
            notify_sock,
            "SELECT pg_notify('function_channel', 'must not escape'), 1/0")
        assert any(kind == b"E" and b"C22012\x00" in body
                   for kind, body in failed_function_notify), \
            failed_function_notify
        assert notification_values(simple_query(sock, "SELECT 1")) == []

        assert simple_query(notify_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert data_row_values(simple_query(
            notify_sock,
            "SELECT pg_notify('function_channel', 'rolled back function')")) \
            == [[b""]]
        assert simple_query(notify_sock, "ROLLBACK")[-1] == (b"Z", b"I")
        assert notification_values(simple_query(sock, "SELECT 1")) == []

        for invalid_function_notify_sql, expected_state in (
                ("SELECT pg_notify(NULL, 'payload')", b"C22023\x00"),
                ("SELECT pg_notify('', 'payload')", b"C22023\x00"),
                ("SELECT pg_notify('" + ("c" * 64) + "', 'payload')",
                 b"C22023\x00"),
                ("SELECT pg_notify('function_channel')", b"C42883\x00")):
            invalid_function_notify = simple_query(
                notify_sock, invalid_function_notify_sql)
            assert any(kind == b"E" and expected_state in body
                       for kind, body in invalid_function_notify), \
                invalid_function_notify

        # pg_listening_channels() is a backend-local SRF and exposes only the
        # committed subscription set, in deterministic channel order.
        inspect_sock = socket.socket()
        inspect_sock.settimeout(SOCKET_TIMEOUT)
        inspect_sock.connect(("127.0.0.1", port))
        startup(inspect_sock, "alice", "info")
        empty_channels = simple_query(
            inspect_sock, "SELECT pg_listening_channels()")
        assert data_row_values(empty_channels) == []
        assert row_description_fields(empty_channels)[0][0] == \
            b"pg_listening_channels"
        assert row_description_fields(empty_channels)[0][3:5] == (25, -1)
        assert any(kind == b"C" for kind, _ in simple_query(
            inspect_sock, "LISTEN inspect_beta"))
        assert any(kind == b"C" for kind, _ in simple_query(
            inspect_sock, "LISTEN inspect_alpha"))
        committed_channels = simple_query(
            inspect_sock,
            "SELECT pg_listening_channels(), 7 AS marker")
        assert data_row_values(committed_channels) == [
            [b"inspect_alpha", b"7"], [b"inspect_beta", b"7"]]

        assert simple_query(inspect_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            inspect_sock, "UNLISTEN inspect_alpha"))
        assert any(kind == b"C" for kind, _ in simple_query(
            inspect_sock, "LISTEN inspect_gamma"))
        assert data_row_values(simple_query(
            inspect_sock, "SELECT pg_listening_channels()")) == [
                [b"inspect_alpha"], [b"inspect_beta"]]
        assert simple_query(inspect_sock, "COMMIT")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(
            inspect_sock, "SELECT pg_listening_channels()")) == [
                [b"inspect_beta"], [b"inspect_gamma"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            inspect_sock, "UNLISTEN *"))
        assert data_row_values(simple_query(
            inspect_sock, "SELECT pg_listening_channels()")) == []
        inspect_sock.sendall(typed(b"X"))
        inspect_sock.close()

        notify_sock.sendall(typed(b"X"))
        notify_sock.close()

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE ROLE analyst"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE USER bob WITH PASSWORD 'bObPass9!'"))
        changed_authorization = simple_query(
            sock, "SET SESSION AUTHORIZATION bob")
        assert parameter_status_values(changed_authorization) == [
            (b"is_superuser", b"off"),
            (b"session_authorization", b"bob"),
        ], changed_authorization
        reset_authorization = simple_query(
            sock, "RESET SESSION AUTHORIZATION")
        assert parameter_status_values(reset_authorization) == [
            (b"is_superuser", b"on"),
            (b"session_authorization", b"alice"),
        ], reset_authorization
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "GRANT analyst TO bob"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "GRANT analyst TO bob WITH ADMIN OPTION"))
        set_role = simple_query(sock, "SET ROLE analyst")
        assert not any(kind == b"E" for kind, _ in set_role), set_role
        assert parameter_status_values(set_role) == [
            (b"is_superuser", b"off")], set_role
        reset_role = simple_query(sock, "RESET ROLE")
        assert not any(kind == b"E" for kind, _ in reset_role), reset_role
        assert parameter_status_values(reset_role) == [
            (b"is_superuser", b"on")], reset_role
        set_constraints = simple_query(sock, "SET CONSTRAINTS ALL IMMEDIATE")
        assert not any(kind == b"E" for kind, _ in set_constraints), \
            set_constraints
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE USER carol WITH PASSWORD 'cArolPass9!'"))
        assert any(kind == b"C" for kind, _ in simple_query(sock, "CREATE TABLE t (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(sock, "INSERT INTO t VALUES (1)"))

        # Relation lookup follows search_path, with pg_temp ahead of explicit
        # schemas, and unqualified CREATE TABLE targets the first existing
        # non-system schema in the path.
        for schema in ("path_a", "path_b", "alice"):
            assert any(kind == b"C" for kind, _ in simple_query(
                sock, "CREATE SCHEMA " + schema))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE public.path_pick (v INT)"))
        insert_public_path = simple_query(
            sock, "INSERT INTO public.path_pick VALUES (10)")
        assert any(kind == b"C" for kind, _ in insert_public_path), \
            insert_public_path
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE path_a.path_pick (v INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO path_a.path_pick VALUES (20)"))

        set_path = simple_query(sock, "SET search_path TO path_a, public")
        assert not any(kind == b"E" for kind, _ in set_path), set_path
        assert data_row_values(simple_query(sock, "SHOW search_path")) == \
            [[b"path_a, public"]]
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"20"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE path_created (v INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO path_created VALUES (30)"))
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_a.path_created")) == [[b"30"]]

        assert not any(kind == b"E" for kind, _ in simple_query(
            sock, "SET search_path TO missing_schema, public"))
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"10"]]

        assert not any(kind == b"E" for kind, _ in simple_query(
            sock, 'SET search_path TO "$user", public'))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE user_path_table (v INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO user_path_table VALUES (40)"))
        assert data_row_values(simple_query(
            sock, "SELECT v FROM alice.user_path_table")) == [[b"40"]]

        assert not any(kind == b"E" for kind, _ in simple_query(
            sock, "SET search_path TO path_a, public"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE path_pick (v INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO path_pick VALUES (50)"))
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"50"]]
        assert data_row_values(simple_query(
            sock, "SELECT v FROM pg_temp.path_pick")) == [[b"50"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DROP TABLE path_pick"))
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"20"]]

        malformed_path = simple_query(
            sock, "SET search_path TO path_a,,public")
        assert any(kind == b"E" and b"C42601\x00" in body
                   for kind, body in malformed_path), malformed_path
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"20"]]
        assert not any(kind == b"E" for kind, _ in simple_query(
            sock, "RESET search_path"))
        assert data_row_values(simple_query(sock, "SHOW search_path")) == \
            [[b'"$user", public']]
        assert data_row_values(simple_query(
            sock, "SELECT v FROM path_pick")) == [[b"10"]]

        # The owned pg_type projection is typed. Complete pg_type/pg_enum
        # schemas still fail explicitly rather than returning fabricated rows.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TYPE protocol_priority AS ENUM ('low', 'high')"))
        for catalog_sql in (
                "SELECT * FROM pg_catalog.pg_type",
                "SELECT * FROM pg_catalog.pg_enum",
                "SELECT enumlabel FROM pg_enum"):
            catalog_result = simple_query(sock, catalog_sql)
            assert any(kind == b"E" and b"C0A000\0" in body
                       for kind, body in catalog_result), \
                (catalog_sql, catalog_result)
            assert catalog_result[-1] == (b"Z", b"I"), catalog_result[-1]

        catalog_result = simple_query(sock, "SELECT typname FROM pg_type")
        assert not any(kind == b"E" for kind, _ in catalog_result), catalog_result
        assert row_description_fields(catalog_result) == [
            (b"typname", 1247, 2, 19, 64, -1, 0)], catalog_result
        catalog_names = data_row_values(catalog_result)
        for name in (b"bool", b"int4", b"text", b"protocol_priority"):
            assert [name] in catalog_names, (name, catalog_names)
        assert catalog_result[-1] == (b"Z", b"I"), catalog_result[-1]

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "ALTER TYPE protocol_priority ADD VALUE 'medium' BEFORE 'high'"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "ALTER TYPE protocol_priority RENAME VALUE 'medium' TO 'normal'"))

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "ALTER DEFAULT PRIVILEGES IN SCHEMA public "
            "GRANT SELECT ON TABLES TO analyst"))
        # RESET restored "$user", public. Alice owns a matching schema,
        # while the default SELECT grant above is limited to public.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE public.default_acl_protocol (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO public.default_acl_protocol VALUES (7)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE default_acl_protocol (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO default_acl_protocol VALUES (8)"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM alice.default_acl_protocol")) == [[b"8"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_truncate (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_truncate VALUES (1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "TRUNCATE TABLE protocol_truncate"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_truncate")) == []
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE dml_ast (id INT DEFAULT 7, name TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dml_ast VALUES (DEFAULT, 'first'), (2, NULL), (NULL, 'null-id')"))
        # PG sends a -1 length (client NULL) for a stored NULL id; the
        # planner now propagates the stored null bit to the wire.
        assert data_row_values(simple_query(
            sock, "SELECT id FROM dml_ast")) == [[b"7"], [b"2"], [None]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dml_ast DEFAULT VALUES"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM dml_ast WHERE id = 7")) == [[b"7"], [b"7"]]
        returning_default = simple_query(
            sock, "INSERT INTO dml_ast DEFAULT VALUES RETURNING id, name")
        assert data_row_values(returning_default) == [[b"7", None]], returning_default
        assert any(kind == b"C" and body == b"INSERT 0 1\0"
                   for kind, body in returning_default), returning_default
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dml_ast VALUES (3, 'MiXeD')"))
        assert data_row_values(simple_query(
            sock, "SELECT name FROM dml_ast WHERE id = 3")) == [[b"MiXeD"]]
        returning_insert = simple_query(
            sock, "INSERT INTO dml_ast VALUES (4, 'returned'), (5, 'returned2') "
            "RETURNING id, name")
        assert data_row_values(returning_insert) == [
            [b"4", b"returned"], [b"5", b"returned2"]], returning_insert
        assert any(kind == b"C" and body == b"INSERT 0 2\0"
                   for kind, body in returning_insert), returning_insert
        returning_expr = simple_query(
            sock, "INSERT INTO dml_ast VALUES (6, 'expr') "
            "RETURNING id + 10 AS next_id, name || '-x' AS tagged")
        assert data_row_values(returning_expr) == [[b"16", b"expr-x"]], returning_expr
        returning_expr_fields = row_description_fields(returning_expr)
        assert [field[0] for field in returning_expr_fields] == [
            b"next_id", b"tagged"], returning_expr
        assert [field[3] for field in returning_expr_fields] == [23, 25], returning_expr
        assert any(kind == b"C" and body == b"INSERT 0 1\0"
                   for kind, body in returning_expr), returning_expr
        returning_empty = simple_query(
            sock, "INSERT INTO dml_ast VALUES (12, '') "
            "RETURNING name, name || '-x' AS tagged")
        assert data_row_values(returning_empty) == [[b"", b"-x"]], returning_empty
        returning_empty_update = simple_query(
            sock, "UPDATE dml_ast SET name = '' WHERE id = 12 "
            "RETURNING name, name || '-u' AS tagged")
        assert data_row_values(returning_empty_update) == [
            [b"", b"-u"]], returning_empty_update
        returning_empty_delete = simple_query(
            sock, "DELETE FROM dml_ast WHERE id = 12 RETURNING name")
        assert data_row_values(returning_empty_delete) == [
            [b""]], returning_empty_delete
        returning_null_text = simple_query(
            sock, "INSERT INTO dml_ast VALUES (13, 'NULL') "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_null_text) == [
            [b"NULL", b"f"]], returning_null_text
        returning_sql_null = simple_query(
            sock, "INSERT INTO dml_ast VALUES (14, NULL) "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_sql_null) == [
            [None, b"t"]], returning_sql_null
        returning_null_text_update = simple_query(
            sock, "UPDATE dml_ast SET name = upper('null') WHERE id = 14 "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_null_text_update) == [
            [b"NULL", b"f"]], returning_null_text_update
        returning_sql_null_update = simple_query(
            sock, "UPDATE dml_ast SET name = NULL WHERE id = 13 "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_sql_null_update) == [
            [None, b"t"]], returning_sql_null_update
        selected_null_text = simple_query(
            sock, "SELECT id FROM dml_ast WHERE name = 'NULL'")
        assert data_row_values(selected_null_text) == [
            [b"14"]], selected_null_text
        returning_null_text_delete = simple_query(
            sock, "DELETE FROM dml_ast WHERE id = 14 "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_null_text_delete) == [
            [b"NULL", b"f"]], returning_null_text_delete
        returning_sql_null_delete = simple_query(
            sock, "DELETE FROM dml_ast WHERE id = 13 "
            "RETURNING name, name IS NULL")
        assert data_row_values(returning_sql_null_delete) == [
            [None, b"t"]], returning_sql_null_delete
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE dml_copy (id INT, name TEXT)"))
        returning_select = simple_query(
            sock, "INSERT INTO dml_copy (id, name) "
            "SELECT id, name FROM dml_ast WHERE id = 3 RETURNING id, name")
        assert data_row_values(returning_select) == [[b"3", b"MiXeD"]], returning_select
        assert any(kind == b"C" and body == b"INSERT 0 1\0"
                   for kind, body in returning_select), returning_select
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE dml_conflict (id INT PRIMARY KEY, name TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'old')"))
        atomic_failure = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (9, 'rolled-back'), (1, 'duplicate')")
        assert any(kind == b"E" for kind, _ in atomic_failure), atomic_failure
        assert data_row_values(simple_query(
            sock, "SELECT id FROM dml_conflict WHERE id = 9")) == [], atomic_failure
        cte_atomic_failure = simple_query(
            sock, "WITH attempted AS (INSERT INTO dml_conflict VALUES "
            "(10, 'cte-rolled-back'), (1, 'duplicate') RETURNING id) "
            "SELECT id FROM attempted")
        assert any(kind == b"E" for kind, _ in cte_atomic_failure), cte_atomic_failure
        assert data_row_values(simple_query(
            sock, "SELECT id FROM dml_conflict WHERE id = 10")) == [], cte_atomic_failure
        cte_success = simple_query(
            sock, "WITH inserted AS (INSERT INTO dml_conflict VALUES "
            "(11, 'cte-committed') RETURNING id) SELECT id FROM inserted")
        assert data_row_values(cte_success) == [[b"11"]], cte_success
        conflict_messages = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'ignored'), (2, 'new') "
            "ON CONFLICT DO NOTHING RETURNING id, name")
        assert data_row_values(conflict_messages) == [[b"2", b"new"]], conflict_messages
        assert any(kind == b"C" and body == b"INSERT 0 1\0"
                   for kind, body in conflict_messages), conflict_messages
        upsert_messages = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'ignored'), (3, 'third') "
            "ON CONFLICT (id) DO UPDATE SET name = 'upserted' "
            "RETURNING id, name")
        assert data_row_values(upsert_messages) == [
            [b"1", b"upserted"], [b"3", b"third"]], upsert_messages
        assert any(kind == b"C" and body == b"INSERT 0 2\0"
                   for kind, body in upsert_messages), upsert_messages
        excluded_upsert = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'excluded-update'), (4, 'four') "
            "ON CONFLICT (id) DO UPDATE SET name = excluded.name "
            "RETURNING id, name")
        assert data_row_values(excluded_upsert) == [
            [b"1", b"excluded-update"], [b"4", b"four"]], excluded_upsert
        assert any(kind == b"C" and body == b"INSERT 0 2\0"
                   for kind, body in excluded_upsert), excluded_upsert
        excluded_expr_upsert = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'expression'), (5, 'five') "
            "ON CONFLICT (id) DO UPDATE SET name = excluded.name || '-x' "
            "RETURNING id, name")
        assert data_row_values(excluded_expr_upsert) == [
            [b"1", b"expression-x"], [b"5", b"five"]], excluded_expr_upsert
        assert any(kind == b"C" and body == b"INSERT 0 2\0"
                   for kind, body in excluded_expr_upsert), excluded_expr_upsert
        ambiguous_conflict_where = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'where-update'), (6, 'six') "
            "ON CONFLICT (id) DO UPDATE SET name = excluded.name "
            "WHERE name = 'expression-x' RETURNING id, name")
        assert any(kind == b"E" and b"C42702\x00" in body
                   for kind, body in ambiguous_conflict_where), ambiguous_conflict_where
        assert not data_row_values(ambiguous_conflict_where), ambiguous_conflict_where
        assert not any(kind == b"C" for kind, _ in ambiguous_conflict_where), ambiguous_conflict_where
        assert data_row_values(simple_query(
            sock, "SELECT id, name FROM dml_conflict WHERE id IN (1, 6) ORDER BY id")) == [
                [b"1", b"expression-x"]]
        conflict_where = simple_query(
            sock, "INSERT INTO dml_conflict VALUES (1, 'where-update'), (6, 'six') "
            "ON CONFLICT (id) DO UPDATE SET name = excluded.name "
            "WHERE dml_conflict.name = 'expression-x' RETURNING id, name")
        assert data_row_values(conflict_where) == [
            [b"1", b"where-update"], [b"6", b"six"]], conflict_where
        assert any(kind == b"C" and body == b"INSERT 0 2\0"
                   for kind, body in conflict_where), conflict_where
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UPDATE dml_ast SET name = 'changed' WHERE id = 2"))
        assert data_row_values(simple_query(
            sock, "SELECT name FROM dml_ast WHERE id = 2")) == [[b"changed"]]
        returning_update = simple_query(
            sock, "UPDATE dml_ast SET id = 8 WHERE id = 2 RETURNING id, name")
        assert data_row_values(returning_update) == [[b"8", b"changed"]], returning_update
        assert [field[0] for field in row_description_fields(returning_update)] == [b"id", b"name"]
        assert any(kind == b"C" and body == b"UPDATE 1\0"
                   for kind, body in returning_update), returning_update
        returning_update_expr = simple_query(
            sock, "UPDATE dml_ast SET name = 'changed2' WHERE id = 8 "
            "RETURNING id + 10 AS next_id, name || '-x' AS tagged")
        assert data_row_values(returning_update_expr) == [[b"18", b"changed2-x"]], returning_update_expr
        assert any(kind == b"C" and body == b"UPDATE 1\0"
                   for kind, body in returning_update_expr), returning_update_expr
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DELETE FROM dml_ast WHERE id = 3"))
        returning_delete = simple_query(
            sock, "DELETE FROM dml_ast WHERE id = 8 RETURNING *")
        assert data_row_values(returning_delete) == [[b"8", b"changed2"]], returning_delete
        assert any(kind == b"C" and body == b"DELETE 1\0"
                   for kind, body in returning_delete), returning_delete
        assert data_row_values(simple_query(
            sock, "SELECT id FROM dml_ast WHERE id = 3")) == []
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE INDEX t_id_idx ON t(id)"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM t WHERE id = 1")) == [[b"1"]]
        database_stats = data_row_values(simple_query(
            sock, "SELECT * FROM pg_catalog.pg_stat_database"))
        info_stats = next((row for row in database_stats if row and row[0] == b"info"), None)
        assert info_stats is not None and len(info_stats) == 7, database_stats
        assert int(info_stats[4]) >= 0, info_stats
        table_stats = data_row_values(simple_query(
            sock, "SELECT * FROM pg_catalog.pg_stat_tables"))
        table_row = next((row for row in table_stats if row and row[0] == b"t"), None)
        assert table_row is not None and len(table_row) == 9, table_stats
        assert int(table_row[3]) >= 1 and int(table_row[4]) >= 1, table_row
        assert int(table_row[5]) >= 1 and int(table_row[8]) >= 1, table_row
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE aggregate_t (id INT, amount INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO aggregate_t VALUES (1, 10), (2, 20), (3, 30)"))
        aggregate_rows = data_row_values(simple_query(
            sock, "SELECT count(*), sum(amount) FROM aggregate_t WHERE amount > 10"))
        assert aggregate_rows == [[b"2", b"50"]], aggregate_rows
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE sub_outer (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE sub_inner (id INT, enabled INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE sub_text (id INT, value TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO sub_outer VALUES (1), (2), (3), (4)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO sub_inner VALUES (2, 1), (3, 1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO sub_inner (enabled) VALUES (1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO sub_text VALUES (2, ''), (3, 'NULL'), (4, NULL)"))
        semi_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id IN (SELECT id FROM sub_inner WHERE enabled = 1)"))
        assert semi_rows == [[b"2"], [b"3"]], semi_rows
        anti_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id NOT IN (SELECT id FROM sub_inner WHERE enabled = 1)"))
        assert anti_rows == [], anti_rows
        exists_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE EXISTS (SELECT 1 FROM sub_inner WHERE enabled = 1)"))
        assert exists_rows == [[b"1"], [b"2"], [b"3"], [b"4"]], exists_rows
        not_exists_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE NOT EXISTS (SELECT 1 FROM sub_inner WHERE enabled = 9)"))
        assert not_exists_rows == [[b"1"], [b"2"], [b"3"], [b"4"]], not_exists_rows
        not_exists_hit_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE NOT EXISTS (SELECT 1 FROM sub_inner WHERE enabled = 1)"))
        assert not_exists_hit_rows == [], not_exists_hit_rows
        correlated_not_exists_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE NOT EXISTS (SELECT 1 FROM sub_inner "
            "WHERE sub_inner.id = sub_outer.id)"))
        assert correlated_not_exists_rows == [[b"1"], [b"4"]], correlated_not_exists_rows
        any_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id > ANY (SELECT id FROM sub_inner WHERE enabled = 1)"))
        assert any_rows == [[b"3"], [b"4"]], any_rows
        all_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id > ALL (SELECT id FROM sub_inner WHERE enabled = 1)"))
        assert all_rows == [], all_rows  # NULL inner value makes ALL UNKNOWN.
        quantified_explain = data_row_values(simple_query(
            sock, "EXPLAIN SELECT id FROM sub_outer "
            "WHERE id > ANY (SELECT id FROM sub_inner WHERE enabled = 1)"))
        assert any(b"QuantifiedSubqueryFilter" in row[0] for row in quantified_explain), quantified_explain
        nonnull_all_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id > ALL (SELECT id FROM sub_inner "
            "WHERE enabled = 1 AND id IS NOT NULL)"))
        assert nonnull_all_rows == [[b"4"]], nonnull_all_rows
        empty_any_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id > ANY (SELECT id FROM sub_inner WHERE enabled = 9)"))
        assert empty_any_rows == [], empty_any_rows
        empty_all_rows = data_row_values(simple_query(
            sock, "SELECT id FROM sub_outer "
            "WHERE id > ALL (SELECT id FROM sub_inner WHERE enabled = 9)"))
        assert empty_all_rows == [[b"1"], [b"2"], [b"3"], [b"4"]], empty_all_rows
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE sub_nullable (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO sub_nullable VALUES (1), (NULL)"))
        empty_not_in_nullable = data_row_values(simple_query(
            sock, "SELECT id FROM sub_nullable "
            "WHERE id NOT IN (SELECT id FROM sub_inner WHERE enabled = 9)"))
        assert empty_not_in_nullable == [[b"1"], [None]], empty_not_in_nullable
        empty_all_nullable = data_row_values(simple_query(
            sock, "SELECT id FROM sub_nullable "
            "WHERE id > ALL (SELECT id FROM sub_inner WHERE enabled = 9)"))
        assert empty_all_nullable == [[b"1"], [None]], empty_all_nullable
        scalar_rows = data_row_values(simple_query(
            sock, "SELECT id, (SELECT id FROM sub_inner WHERE id = 2) "
            "FROM sub_outer"))
        assert scalar_rows == [[b"1", b"2"], [b"2", b"2"],
                               [b"3", b"2"], [b"4", b"2"]], scalar_rows
        scalar_null_rows = data_row_values(simple_query(
            sock, "SELECT id, (SELECT id FROM sub_inner WHERE id = 9) "
            "FROM sub_outer"))
        assert scalar_null_rows == [[b"1", None], [b"2", None],
                                    [b"3", None], [b"4", None]], scalar_null_rows
        scalar_empty_text_rows = data_row_values(simple_query(
            sock, "SELECT id, (SELECT value FROM sub_text WHERE id = 2) "
            "FROM sub_outer"))
        assert scalar_empty_text_rows == [[b"1", b""], [b"2", b""],
                                          [b"3", b""], [b"4", b""]], scalar_empty_text_rows
        scalar_null_text_rows = data_row_values(simple_query(
            sock, "SELECT id, (SELECT value FROM sub_text WHERE id = 3) "
            "FROM sub_outer"))
        assert scalar_null_text_rows == [[b"1", b"NULL"], [b"2", b"NULL"],
                                         [b"3", b"NULL"], [b"4", b"NULL"]], scalar_null_text_rows
        scalar_sql_null_rows = data_row_values(simple_query(
            sock, "SELECT id, (SELECT value FROM sub_text WHERE id = 4) "
            "FROM sub_outer"))
        assert scalar_sql_null_rows == [[b"1", None], [b"2", None],
                                        [b"3", None], [b"4", None]], scalar_sql_null_rows
        scalar_first_rows = data_row_values(simple_query(
            sock, "SELECT (SELECT value FROM sub_text WHERE id = 3), id "
            "FROM sub_outer"))
        assert scalar_first_rows == [[b"NULL", b"1"], [b"NULL", b"2"],
                                     [b"NULL", b"3"], [b"NULL", b"4"]], scalar_first_rows
        scalar_multi_messages = simple_query(
            sock, "SELECT id, (SELECT id FROM sub_inner WHERE enabled = 1) "
            "FROM sub_outer")
        assert any(kind == b"E" for kind, _ in scalar_multi_messages), scalar_multi_messages
        assert any(kind == b"E" and b"C21000\x00" in body
                   for kind, body in scalar_multi_messages), scalar_multi_messages
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "GRANT SELECT ON t TO analyst WITH GRANT OPTION"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE portal_t (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO portal_t VALUES (1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO portal_t VALUES (3)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_temporal "
            "(d DATE, tm TIME, ts TIMESTAMP, tz TIMESTAMPTZ, u UUID)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_temporal VALUES "
            "('2026-08-07', '12:34:56', '2026-08-07 12:34:56', "
            "'2026-08-07 12:34:56+00:00', "
            "'550e8400-e29b-41d4-a716-446655440000')"))
        uuid_column_messages = simple_query(
            sock, "SELECT u FROM protocol_temporal")
        uuid_column_description = row_description_fields(uuid_column_messages)
        assert uuid_column_description[0][3] == 2950
        assert uuid_column_description[0][4] == 16
        assert data_row_values(simple_query(
            sock, "SELECT u FROM protocol_temporal WHERE "
                  "u = '550E-8400-E29B-41D4-A716-4466-5544-0000'")) == [
                      [b"550e8400-e29b-41d4-a716-446655440000"]]

        uuid_v4_messages = simple_query(sock, "SELECT uuidv4()")
        uuid_v4_rows = data_row_values(uuid_v4_messages)
        assert row_description_fields(uuid_v4_messages)[0][3] == 2950
        assert len(uuid_v4_rows) == 1 and len(uuid_v4_rows[0][0]) == 36
        assert uuid_v4_rows[0][0][14:15] == b"4"
        assert uuid_v4_rows[0][0][19:20] in (b"8", b"9", b"a", b"b")
        random_uuid_rows = data_row_values(simple_query(
            sock, "SELECT gen_random_uuid()"))
        assert random_uuid_rows[0][0][14:15] == b"4"
        assert random_uuid_rows[0][0][19:20] in (b"8", b"9", b"a", b"b")
        uuid_v7_messages = simple_query(sock, "SELECT uuidv7()")
        uuid_v7_rows = data_row_values(uuid_v7_messages)
        assert row_description_fields(uuid_v7_messages)[0][3] == 2950
        assert uuid_v7_rows[0][0][14:15] == b"7"
        shifted_uuid_v7 = data_row_values(simple_query(
            sock, "SELECT uuidv7(INTERVAL '1 day')"))
        assert shifted_uuid_v7[0][0][14:15] == b"7"
        uuid_version_messages = simple_query(
            sock, "SELECT uuid_extract_version("
                  "'019535d9-3df7-79fb-b466-fa907fa17f9e'::uuid)")
        assert data_row_values(uuid_version_messages) == [[b"7"]]
        assert row_description_fields(uuid_version_messages)[0][3] == 21
        uuid_timestamp_messages = simple_query(
            sock, "SELECT uuid_extract_timestamp("
                  "'019535d9-3df7-79fb-b466-fa907fa17f9e'::uuid)")
        assert data_row_values(uuid_timestamp_messages) == [
            [b"2025-02-24 02:46:24.503623+00"]]
        assert row_description_fields(uuid_timestamp_messages)[0][3] == 1184
        invalid_uuid_cast = simple_query(sock, "SELECT 'bad'::uuid")
        assert any(kind == b"E" and b"C22P02\x00" in body
                   for kind, body in invalid_uuid_cast), invalid_uuid_cast
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_infinity_pos "
            "(ts TIMESTAMP, tz TIMESTAMPTZ)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_infinity_pos "
            "VALUES ('infinity', 'infinity')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_infinity_neg "
            "(ts TIMESTAMP, tz TIMESTAMPTZ)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_infinity_neg "
            "VALUES ('-infinity', '-infinity')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_timestamp_filter "
            "(id INT, ts TIMESTAMP, label TEXT)"))
        for identifier, timestamp, label in (
                (1, "2025-01-01 00:00:00", "early value"),
                (2, "2026-08-07 12:34:56", "target (value)"),
                (3, "2027-12-31 23:59:59", "late value"),
                (4, "2028-06-30 12:00:00", "escaped ''quote'' value"),
                (5, "2029-07-01 12:00:00", "O''Brien")):
            assert any(kind == b"C" for kind, _ in simple_query(
                sock, "INSERT INTO protocol_timestamp_filter VALUES "
                "(%d, '%s', '%s')" % (identifier, timestamp, label)))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_timestamp_filter "
            "WHERE label = 'early value'")) == [[b"1"]]
        label_messages = simple_query(
            sock, "SELECT id FROM protocol_timestamp_filter "
            "WHERE label = 'target (value)'")
        assert data_row_values(label_messages) == [[b"2"]], label_messages
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_timestamp_filter "
            "WHERE label = 'escaped ''quote'' value'")) == [[b"4"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_timestamp_filter "
            "WHERE label LIKE 'escaped ''quote''%'")) == [[b"4"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM protocol_timestamp_filter "
            "WHERE label IN ('O''Brien')")) == [[b"5"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_numeric (n NUMERIC)"))
        numeric_description = row_description_fields(
            simple_query(sock, "SELECT n FROM protocol_numeric"))
        assert numeric_description[0][3] == 1700, numeric_description
        assert numeric_description[0][4] == -1, numeric_description
        numeric_insert_messages = simple_query(
            sock, "INSERT INTO protocol_numeric VALUES ('12345.67')")
        assert any(kind == b"C" for kind, _ in numeric_insert_messages), numeric_insert_messages
        assert any(kind == b"C" and body == b"INSERT 0 1\0"
                   for kind, body in numeric_insert_messages), numeric_insert_messages
        numeric_messages = simple_query(sock, "SELECT n FROM protocol_numeric")
        numeric_rows = data_row_values(numeric_messages)
        assert numeric_rows == [[b"12345.67"]], numeric_messages
        numeric_rows = data_row_values(simple_query(
            sock, "SELECT n FROM protocol_numeric WHERE n = 12345.67"))
        assert numeric_rows == [[b"12345.67"]], numeric_rows

        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_money (amount MONEY UNIQUE)"))
        money_description = row_description_fields(
            simple_query(sock, "SELECT amount FROM protocol_money"))
        assert money_description[0][3] == 790, money_description
        assert money_description[0][4] == 8, money_description
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_money VALUES ('1234.56')"))
        money_messages = simple_query(sock, "SELECT amount FROM protocol_money")
        assert data_row_values(money_messages) == [[b"$1,234.56"]], money_messages
        money_sum_messages = simple_query(
            sock, "SELECT amount + amount FROM protocol_money")
        money_sum = data_row_values(money_sum_messages)
        assert money_sum == [[b"$2,469.12"]], money_sum
        assert row_description_fields(money_sum_messages)[0][3] == 790
        money_product_messages = simple_query(
            sock, "SELECT amount * 2 FROM protocol_money")
        money_product = data_row_values(money_product_messages)
        assert money_product == [[b"$2,469.12"]], money_product
        assert row_description_fields(money_product_messages)[0][3] == 790
        money_quotient_messages = simple_query(
            sock, "SELECT amount / 2 FROM protocol_money")
        money_quotient = data_row_values(money_quotient_messages)
        assert money_quotient == [[b"$617.28"]], money_quotient
        assert row_description_fields(money_quotient_messages)[0][3] == 790
        money_ratio_messages = simple_query(
            sock, "SELECT amount / amount FROM protocol_money")
        assert data_row_values(money_ratio_messages) == [[b"1"]]
        assert row_description_fields(money_ratio_messages)[0][3] == 701
        money_numeric_messages = simple_query(
            sock, "SELECT amount::numeric FROM protocol_money")
        money_numeric = data_row_values(money_numeric_messages)
        assert money_numeric == [[b"1234.56"]], money_numeric
        assert row_description_fields(money_numeric_messages)[0][3] == 1700
        money_cast_messages = simple_query(sock, "SELECT '12.345'::money")
        money_cast = data_row_values(money_cast_messages)
        assert money_cast == [[b"$12.35"]], money_cast
        assert row_description_fields(money_cast_messages)[0][3] == 790
        duplicate_money = simple_query(
            sock, "INSERT INTO protocol_money VALUES ('$1,234.560')")
        assert any(kind == b"E" for kind, _ in duplicate_money), duplicate_money
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "SET lc_monetary TO 'en_US.utf8'"))
        assert data_row_values(simple_query(sock, "SHOW lc_monetary")) == [
            [b"en_US.utf8"]]
        assert data_row_values(simple_query(
            sock, "SELECT amount FROM protocol_money")) == [[b"$1,234.56"]]
        invalid_money_locale = simple_query(
            sock, "SET lc_monetary TO 'dbms_missing_locale'")
        assert any(kind == b"E" for kind, _ in invalid_money_locale), (
            invalid_money_locale)
        assert data_row_values(simple_query(sock, "SHOW lc_monetary")) == [
            [b"en_US.utf8"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "RESET lc_monetary"))
        assert data_row_values(simple_query(sock, "SHOW lc_monetary")) == [[b"C"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_money VALUES ('-12.34')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE protocol_bytea (payload BYTEA)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO protocol_bytea VALUES "
                  "('\\x00275c80ff'), ('\\x')"))
        bytea_description = row_description_fields(simple_query(
            sock, "SELECT payload FROM protocol_bytea"))
        assert bytea_description[0][3:5] == (17, -1), bytea_description

        # Set operations use one shared execution path.  Exercise duplicate
        # elimination, multiset ALL semantics, and INTERSECT precedence.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE set_left (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE set_right (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO set_left VALUES (1), (1), (2), (3)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO set_right VALUES (1), (2), (2), (4)"))
        union_messages = simple_query(
            sock, "SELECT id FROM set_left UNION SELECT id FROM set_right")
        assert data_row_values(union_messages) == [
                [b"1"], [b"2"], [b"3"], [b"4"]], union_messages
        assert data_row_values(simple_query(
            sock, "SELECT id FROM set_left UNION ALL SELECT id FROM set_right")) == [
                [b"1"], [b"1"], [b"2"], [b"3"], [b"1"], [b"2"], [b"2"], [b"4"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM set_left INTERSECT SELECT id FROM set_right")) == [
                [b"1"], [b"2"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM set_left INTERSECT ALL SELECT id FROM set_right")) == [
                [b"1"], [b"2"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM set_left EXCEPT SELECT id FROM set_right")) == [[b"3"]]
        assert data_row_values(simple_query(
            sock, "SELECT id FROM set_left EXCEPT ALL SELECT id FROM set_right")) == [
                [b"1"], [b"3"]]
        # A complex operand may still use the legacy SELECT producer, but the
        # set semantics must be executed by the same structured SetOperationOp.
        complex_set_messages = simple_query(
            sock, "SELECT id FROM set_left UNION SELECT count(*) FROM set_right")
        complex_set_rows = data_row_values(complex_set_messages)
        assert complex_set_rows == [[b"1"], [b"2"], [b"3"], [b"4"]], (
            complex_set_rows, complex_set_messages)

        # OR branches with separate equality indexes use one BitmapOr heap
        # fetch path and must preserve all matching rows.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE bitmap_t (id INT, tenant INT, state INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE INDEX ON bitmap_t(tenant)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE INDEX ON bitmap_t(state)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO bitmap_t VALUES "
            "(1, 7, 1), (2, 7, 2), (3, 8, 1)"))
        bitmap_or_rows = data_row_values(simple_query(
            sock, "SELECT id FROM bitmap_t WHERE tenant = 7 OR state = 1"))
        assert bitmap_or_rows == [[b"1"], [b"2"], [b"3"]], bitmap_or_rows

        # Join-view INSTEAD OF triggers: the view has no single BASE_TABLE,
        # so row collection must go through the view's own SELECT.  A join
        # view must be selectable, and UPDATE/DELETE through it must fire
        # the trigger per visible row (regression: both silently affected
        # zero rows when only BASE_TABLE views were collected).
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE jt_a (aid INT PRIMARY KEY, tag TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE jt_b (bid INT PRIMARY KEY, aid INT, val TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO jt_a VALUES (1, 'x')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO jt_b VALUES (10, 1, 'v1')"))
        # Stored view SQL keeps qualified refs executable (jb.bid, not
        # "jb . bid" which the join executor cannot resolve).
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE VIEW jt_view AS "
            "SELECT jt_b.bid, jt_a.tag, jt_b.val FROM jt_b "
            "JOIN jt_a ON jt_b.aid = jt_a.aid"))
        join_rows = data_row_values(simple_query(
            sock, "SELECT bid, tag, val FROM jt_view"))
        assert join_rows == [[b"10", b"x", b"v1"]], join_rows
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER jt_view_update INSTEAD OF UPDATE ON jt_view "
            "FOR EACH ROW UPDATE jt_b SET val = NEW.val WHERE bid = OLD.bid"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UPDATE jt_view SET val = 'v2' WHERE bid = 10"))
        updated = data_row_values(simple_query(
            sock, "SELECT val FROM jt_b WHERE bid = 10"))
        assert updated == [[b"v2"]], updated
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER jt_view_delete INSTEAD OF DELETE ON jt_view "
            "FOR EACH ROW DELETE FROM jt_b WHERE bid = OLD.bid"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DELETE FROM jt_view WHERE bid = 10"))
        remaining = data_row_values(simple_query(
            sock, "SELECT bid FROM jt_b WHERE bid = 10"))
        assert remaining == [], remaining

        # INSTEAD OF view triggers must be creatable on views and must route
        # each DML operation to the trigger action instead of the base-view
        # rewrite path.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE view_trigger_base (id INT PRIMARY KEY, name TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE VIEW writable_view AS "
            "SELECT id, name FROM view_trigger_base"))
        insert_trigger_ddl = simple_query(
            sock, "CREATE TRIGGER writable_view_insert INSTEAD OF INSERT ON writable_view "
            "FOR EACH ROW INSERT INTO view_trigger_base VALUES (NEW.id, NEW.name)")
        assert any(kind == b"C" for kind, _ in insert_trigger_ddl), insert_trigger_ddl
        update_trigger_ddl = simple_query(
            sock, "CREATE TRIGGER writable_view_update INSTEAD OF UPDATE ON writable_view "
            "FOR EACH ROW UPDATE view_trigger_base SET name = NEW.name WHERE id = OLD.id")
        assert any(kind == b"C" for kind, _ in update_trigger_ddl), update_trigger_ddl
        delete_trigger_ddl = simple_query(
            sock, "CREATE TRIGGER writable_view_delete INSTEAD OF DELETE ON writable_view "
            "FOR EACH ROW DELETE FROM view_trigger_base WHERE id = OLD.id")
        assert any(kind == b"C" for kind, _ in delete_trigger_ddl), delete_trigger_ddl
        insert_messages = simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES "
            "(10, 'alice'), (11, 'carol')")
        assert any(kind == b"C" for kind, _ in insert_messages), insert_messages
        view_rows = simple_query(sock, "SELECT name FROM view_trigger_base WHERE id = 10")
        assert data_row_values(view_rows) == [[b"alice"]], view_rows
        assert data_row_values(simple_query(
            sock, "SELECT name FROM view_trigger_base WHERE id = 11")) == [[b"carol"]]
        # RETURNING through an INSTEAD OF insert trigger emits the projected
        # NEW values as real RowData messages (regression: command tag only,
        # zero rows).
        returning_rows = data_row_values(simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES (50, 'ret') "
            "RETURNING id, name"))
        assert returning_rows == [[b"50", b"ret"]], returning_rows

        # UPDATE with NOT IN predicates and table aliases (PG shapes):
        # "UPDATE t SET ... WHERE c NOT IN (...)" previously failed with a
        # syntax error ("unexpected token: not"); "UPDATE t x SET ..." was
        # rejected ("UPDATE requires SET").
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE upd_t (id INT PRIMARY KEY, v TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO upd_t VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')"))
        simple_query(sock, "UPDATE upd_t SET v = 'q' WHERE id NOT IN (1,2,3)")
        uq1 = data_row_values(simple_query(sock, "SELECT v FROM upd_t WHERE id = 4"))
        assert uq1 == [[b"q"]], uq1
        simple_query(sock, "UPDATE upd_t x SET v = 'r' WHERE x.id = 1")
        uq2 = data_row_values(simple_query(sock, "SELECT v FROM upd_t WHERE id = 1"))
        assert uq2 == [[b"r"]], uq2
        simple_query(sock, "UPDATE upd_t AS u SET v = 's' WHERE u.id = 2")
        uq3 = data_row_values(simple_query(sock, "SELECT v FROM upd_t WHERE id = 2"))
        assert uq3 == [[b"s"]], uq3
        simple_query(sock, "DELETE FROM upd_t WHERE id NOT IN (1,2,3)")
        uq4 = data_row_values(simple_query(sock, "SELECT COUNT(*) FROM upd_t"))
        assert uq4 == [[b"3"]], uq4

        # Single-predicate NOT LIKE / BETWEEN / NOT BETWEEN (no AND): the
        # condition previously never reached the engine (0 rows / all rows).
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE pred_t (id INT PRIMARY KEY, name TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO pred_t VALUES (1,'ann'),(2,'bob'),(3,'cat')"))
        nl1 = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name NOT LIKE 'a%' ORDER BY id"))
        assert nl1 == [[b"2"], [b"3"]], nl1
        bt1 = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE id BETWEEN 1 AND 2 ORDER BY id"))
        assert bt1 == [[b"1"], [b"2"]], bt1
        nb1 = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE id NOT BETWEEN 1 AND 2"))
        assert nb1 == [[b"3"]], nb1
        tb1 = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name BETWEEN 'b' AND 'c'"))
        assert tb1 == [[b"2"]], tb1
        tnb1 = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name NOT BETWEEN 'b' AND 'c' ORDER BY id"))
        assert tnb1 == [[b"1"], [b"3"]], tnb1
        # AND combinations must stay correct (regression).
        anl = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name NOT LIKE 'a%' AND id > 2"))
        assert anl == [[b"3"]], anl
        abt = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE id BETWEEN 1 AND 2 AND name LIKE 'b%'"))
        assert abt == [[b"2"]], abt
        # UPDATE / DELETE with the same predicates.
        simple_query(sock, "UPDATE pred_t SET name = 'x' WHERE name NOT LIKE 'a%'")
        upn = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name = 'x' ORDER BY id"))
        assert upn == [[b"2"], [b"3"]], upn
        simple_query(sock, "UPDATE pred_t SET name = 'y' WHERE id BETWEEN 2 AND 3")
        upb = data_row_values(simple_query(
            sock, "SELECT id FROM pred_t WHERE name = 'y' ORDER BY id"))
        assert upb == [[b"2"], [b"3"]], upb
        simple_query(sock, "DELETE FROM pred_t WHERE id NOT BETWEEN 2 AND 3")
        dnb = data_row_values(simple_query(sock, "SELECT id FROM pred_t"))
        assert dnb == [[b"2"], [b"3"]], dnb

        # PostgreSQL permits SELECT-list aliases in GROUP BY but not HAVING.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE grp_t (id INT PRIMARY KEY, dept TEXT, salary INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO grp_t VALUES (1,'eng',100),(2,'eng',200),(3,'ops',300)"))
        g1 = data_row_values(simple_query(
            sock, "SELECT dept AS d, COUNT(*) FROM grp_t GROUP BY d ORDER BY d"))
        assert g1 == [[b"eng", b"2"], [b"ops", b"1"]], g1
        g2 = data_row_values(simple_query(
            sock, "SELECT dept AS d FROM grp_t GROUP BY d ORDER BY d"))
        assert g2 == [[b"eng"], [b"ops"]], g2
        h1 = simple_query(
            sock, "SELECT dept, COUNT(*) AS cnt FROM grp_t "
            "GROUP BY dept HAVING cnt > 1")
        assert b"C42703\0" in next(body for kind, body in h1 if kind == b"E"), h1
        # Regressions: plain column GROUP BY, non-alias HAVING, ORDER BY agg.
        g3 = data_row_values(simple_query(
            sock, "SELECT dept, COUNT(*) FROM grp_t GROUP BY dept ORDER BY dept"))
        assert g3 == [[b"eng", b"2"], [b"ops", b"1"]], g3
        h2 = data_row_values(simple_query(
            sock, "SELECT dept, COUNT(*) FROM grp_t GROUP BY dept "
            "HAVING COUNT(*) > 1"))
        assert h2 == [[b"eng", b"2"]], h2
        h3 = data_row_values(simple_query(
            sock, "SELECT dept, COUNT(*) AS cnt FROM grp_t "
            "GROUP BY dept ORDER BY cnt DESC, dept"))
        assert h3 == [[b"eng", b"2"], [b"ops", b"1"]], h3

        # Aggregates over arithmetic expressions (sum/min/max/count/avg of
        # "col * 2" style args): previously returned 0 / empty because the
        # argument was not a bare column and every row was skipped.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE expr_t (id INT PRIMARY KEY, cust INT, amt INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO expr_t VALUES (1,10,100),(2,10,50),(3,20,75),(4,20,25)"))
        ag1 = data_row_values(simple_query(
            sock, "SELECT SUM(amt * 2) AS s FROM expr_t"))
        assert ag1 == [[b"500"]], ag1
        ag2 = data_row_values(simple_query(
            sock, "SELECT MIN(amt * 2) AS s FROM expr_t"))
        assert ag2 == [[b"50"]], ag2
        ag3 = data_row_values(simple_query(
            sock, "SELECT MAX(amt + 1) AS s FROM expr_t"))
        assert ag3 == [[b"101"]], ag3
        ag4 = data_row_values(simple_query(
            sock, "SELECT COUNT(amt * 2) AS s FROM expr_t"))
        assert ag4 == [[b"4"]], ag4
        ag5 = data_row_values(simple_query(
            sock, "SELECT AVG(amt * 2) AS s FROM expr_t"))
        assert ag5 == [[b"125.0000000000000000"]], ag5
        ag6 = data_row_values(simple_query(
            sock, "SELECT SUM(cust + amt) AS s FROM expr_t"))
        assert ag6 == [[b"310"]], ag6
        ag7 = data_row_values(simple_query(
            sock, "SELECT cust, SUM(amt * 2) AS s FROM expr_t "
            "GROUP BY cust ORDER BY cust"))
        assert ag7 == [[b"10", b"300"], [b"20", b"200"]], ag7
        ag8 = data_row_values(simple_query(
            sock, "SELECT cust, MIN(amt * 2) AS lo, MAX(amt * 2) AS hi FROM expr_t "
            "GROUP BY cust ORDER BY cust"))
        assert ag8 == [[b"10", b"100", b"200"], [b"20", b"50", b"150"]], ag8
        ag9 = data_row_values(simple_query(
            sock, "SELECT cust, COUNT(amt * 2) AS c FROM expr_t "
            "GROUP BY cust ORDER BY cust"))
        assert ag9 == [[b"10", b"2"], [b"20", b"2"]], ag9
        # Regressions: bare-column aggregates unchanged.
        agr1 = data_row_values(simple_query(sock, "SELECT SUM(amt) FROM expr_t"))
        assert agr1 == [[b"250"]], agr1
        agr2 = data_row_values(simple_query(
            sock, "SELECT cust, SUM(amt) FROM expr_t GROUP BY cust ORDER BY cust"))
        assert agr2 == [[b"10", b"150"], [b"20", b"100"]], agr2
        agr3 = data_row_values(simple_query(
            sock, "SELECT SUM(amt), MIN(amt), MAX(amt), COUNT(*) FROM expr_t"))
        assert agr3 == [[b"250", b"25", b"100", b"4"]], agr3

        # Decimal literals, round(x, n), nested scalar calls, POSITION(.. IN ..)
        # and decimal BETWEEN: the tokenizer used to split "3.567" into
        # "3 . 567", round ignored its precision argument, nested calls fell
        # back to literal text, position(IN) returned NULL, and decimal
        # BETWEEN bounds parsed as INF (matching no rows).
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE dec_t (id INT PRIMARY KEY, v NUMERIC, name TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dec_t VALUES (1, 1.5, 'ann'), (2, 2.25, 'bob')"))
        d1 = data_row_values(simple_query(sock, "SELECT ROUND(3.567, 1) AS r"))
        assert d1 == [[b"3.6"]], d1
        d2 = data_row_values(simple_query(sock, "SELECT ABS(-5) AS a"))
        assert d2 == [[b"5"]], d2
        d3 = data_row_values(simple_query(sock, "SELECT 1.5 + 2.25 AS s"))
        assert d3 == [[b"3.75"]], d3
        d4 = data_row_values(simple_query(
            sock, "SELECT ROUND(v, 1) AS r FROM dec_t WHERE id = 2"))
        assert d4 == [[b"2.3"]], d4
        d5 = data_row_values(simple_query(
            sock, "SELECT POSITION('b' IN 'abc') AS p"))
        assert d5 == [[b"2"]], d5
        d6 = data_row_values(simple_query(
            sock, "SELECT POSITION('z' IN 'abc') AS p"))
        assert d6 == [[b"0"]], d6
        d7 = data_row_values(simple_query(
            sock, "SELECT UPPER(SUBSTRING(name, 1, 1)) AS u FROM dec_t WHERE id = 1"))
        assert d7 == [[b"A"]], d7
        d8 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE v BETWEEN 1.25 AND 2.0"))
        assert d8 == [[b"1"]], d8
        d9 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE v BETWEEN 1.6 AND 2.1"))
        assert d9 == [], d9
        d10 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE id BETWEEN 0.5 AND 1.5"))
        assert d10 == [[b"1"]], d10
        d11 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE id NOT BETWEEN 1 AND 1"))
        assert d11 == [[b"2"]], d11
        # Regression: plain IN predicate and integer-bound BETWEEN unchanged.
        d12 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE id IN (1, 2)"))
        assert d12 == [[b"1"], [b"2"]], d12
        d13 = data_row_values(simple_query(
            sock, "SELECT id FROM dec_t WHERE v BETWEEN 1 AND 2"))
        assert d13 == [[b"1"]], d13

        # Derived tables (FROM (SELECT ...)), single CTEs, and comma cross
        # joins.  Previously: the no-AS alias form "(select ...) t" crashed
        # with a substring exception; alias-qualified columns (t.id) mis-
        # replaced positions after alias stripping; aggregate/group-by/nested
        # subqueries inside FROM (...) returned empty or failed; CTE name
        # replacement rewrote letters inside keywords (a CTE named "c"
        # corrupted "select"); "from a, b" (comma cross join) was rejected.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE dt_t (id INT PRIMARY KEY, k INT, txt TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO dt_t VALUES (1,1,'aa'),(2,2,'bb'),"
                  "(3,2,'cc'),(4,3,'dd')"))
        e1 = data_row_values(simple_query(
            sock, "SELECT t.id FROM (SELECT id FROM dt_t WHERE k = 2) t"))
        assert e1 == [[b"2"], [b"3"]], e1
        e2 = data_row_values(simple_query(
            sock, "SELECT t.id FROM (SELECT id FROM dt_t WHERE k = 2) AS t"))
        assert e2 == [[b"2"], [b"3"]], e2
        e3 = data_row_values(simple_query(
            sock, "SELECT t.mx FROM (SELECT MAX(k) AS mx FROM dt_t) t"))
        assert e3 == [[b"3"]], e3
        e4 = data_row_values(simple_query(
            sock, "SELECT t.k, t.c FROM (SELECT k, COUNT(*) AS c FROM dt_t "
                  "GROUP BY k) t ORDER BY t.k LIMIT 2"))
        assert e4 == [[b"1", b"1"], [b"2", b"2"]], e4
        e5 = data_row_values(simple_query(
            sock, "SELECT u.id FROM (SELECT id FROM (SELECT id FROM dt_t "
                  "WHERE k = 2) it) u ORDER BY u.id"))
        assert e5 == [[b"2"], [b"3"]], e5
        e6 = data_row_values(simple_query(
            sock, "SELECT t.id FROM (SELECT id, k FROM dt_t) t WHERE t.k = 3"))
        assert e6 == [[b"4"]], e6
        e7 = data_row_values(simple_query(
            sock, "WITH c AS (SELECT id FROM dt_t WHERE k = 2) "
                  "SELECT id FROM c ORDER BY id"))
        assert e7 == [[b"2"], [b"3"]], e7
        e8 = data_row_values(simple_query(
            sock, "WITH c AS (SELECT MAX(k) AS mx FROM dt_t) SELECT mx FROM c"))
        assert e8 == [[b"3"]], e8
        e9 = data_row_values(simple_query(
            sock, "WITH c AS (SELECT id, k FROM dt_t) "
                  "SELECT c.id FROM c WHERE c.k = 3"))
        assert e9 == [[b"4"]], e9
        e10 = data_row_values(simple_query(
            sock, "SELECT a.id FROM dt_t a JOIN (SELECT id FROM dt_t "
                  "WHERE k = 3) b ON a.id = b.id"))
        assert e10 == [[b"4"]], e10
        # Comma cross join (PG: "from a, b" == "from a cross join b").
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE cj1 (a INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE cj2 (b INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO cj1 VALUES (1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO cj2 VALUES (5)"))
        e11 = data_row_values(simple_query(sock, "SELECT a, b FROM cj1, cj2"))
        assert e11 == [[b"1", b"5"]], e11
        e12 = data_row_values(simple_query(
            sock, "SELECT p.a, q.b FROM cj1 p, cj2 q"))
        assert e12 == [[b"1", b"5"]], e12
        # IN-list commas must NOT be rewritten by the comma-join pass.
        e13 = data_row_values(simple_query(
            sock, "SELECT id FROM dt_t WHERE id IN (1, 2) ORDER BY id"))
        assert e13 == [[b"1"], [b"2"]], e13

        # SELECT-list aliases (AS) and arithmetic projections: previously
        # "select id as no" failed with "Invalid column name id as no".
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE pa_emp (id INT PRIMARY KEY, dept TEXT, salary INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO pa_emp VALUES (1,'eng',100),(2,'eng',200),(3,'ops',300)"))
        pa1 = data_row_values(simple_query(
            sock, "SELECT id AS no FROM pa_emp ORDER BY no DESC LIMIT 2"))
        assert pa1 == [[b"3"], [b"2"]], pa1
        pa2 = data_row_values(simple_query(
            sock, "SELECT dept AS d, COUNT(*) AS c FROM pa_emp GROUP BY dept ORDER BY d"))
        assert pa2 == [[b"eng", b"2"], [b"ops", b"1"]], pa2
        pa3 = data_row_values(simple_query(
            sock, "SELECT salary * 2 AS ds FROM pa_emp WHERE id = 1"))
        assert pa3 == [[b"200"]], pa3
        pa4 = data_row_values(simple_query(
            sock, "SELECT salary + id AS s FROM pa_emp WHERE id = 2"))
        assert pa4 == [[b"202"]], pa4
        pa5 = data_row_values(simple_query(
            sock, "SELECT salary - 100 AS s FROM pa_emp WHERE id = 3"))
        assert pa5 == [[b"200"]], pa5

        # Single-table aliases and table-name qualifiers: "FROM t [as] a"
        # must resolve the table (not "t a"), and "<alias>."/"<table>."
        # qualifiers in projection/WHERE must strip to bare columns
        # (previously "emp.id = 2" silently returned zero rows).
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE al_emp (id INT PRIMARY KEY, dept TEXT, salary INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO al_emp VALUES (1,'eng',100),(2,'eng',200),(3,'ops',300)"))
        al1 = data_row_values(simple_query(
            sock, "SELECT id FROM al_emp e WHERE e.salary > 150 ORDER BY e.id"))
        assert al1 == [[b"2"], [b"3"]], al1
        al2 = data_row_values(simple_query(
            sock, "SELECT id FROM al_emp AS e WHERE e.id = 2"))
        assert al2 == [[b"2"]], al2
        al3 = data_row_values(simple_query(
            sock, "SELECT e.id FROM al_emp e WHERE e.dept = 'eng' ORDER BY e.id"))
        assert al3 == [[b"1"], [b"2"]], al3
        al4 = data_row_values(simple_query(
            sock, "SELECT al_emp.id FROM al_emp WHERE al_emp.id = 3"))
        assert al4 == [[b"3"]], al4
        al5 = data_row_values(simple_query(
            sock, "SELECT al_emp.id, al_emp.salary FROM al_emp WHERE al_emp.id = 1"))
        assert al5 == [[b"1", b"100"]], al5
        al6 = data_row_values(simple_query(
            sock, "SELECT id FROM al_emp e WHERE e.id IN (1,3)"))
        assert al6 == [[b"1"], [b"3"]], al6

        # IN / NOT IN literal lists: planner-visible conditions with
        # statistics-driven row estimates, NOT IN rewriting to AND-of-!=
        # (previously matched nothing), and correct execution.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE in_t (id INT PRIMARY KEY, v TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO in_t VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')"))
        simple_query(sock, "ANALYZE in_t")
        in_rows = data_row_values(simple_query(
            sock, "SELECT id FROM in_t WHERE id IN (1,3,5)"))
        assert in_rows == [[b"1"], [b"3"], [b"5"]], in_rows
        notin_rows = data_row_values(simple_query(
            sock, "SELECT id FROM in_t WHERE id NOT IN (1,2,3,4)"))
        assert notin_rows == [[b"5"]], notin_rows
        text_notin = data_row_values(simple_query(
            sock, "SELECT id FROM in_t WHERE v NOT IN ('a','b','c')"))
        assert text_notin == [[b"4"], [b"5"]], text_notin
        combo = data_row_values(simple_query(
            sock, "SELECT id FROM in_t WHERE id IN (2,4) AND v LIKE 'b'"))
        assert combo == [[b"2"]], combo
        # EXPLAIN now shows a Filter node with a reduced row estimate.
        in_exp = simple_query(
            sock, "EXPLAIN SELECT * FROM in_t WHERE id IN (1,3,5)")
        exp_text = b"".join(b for _, b in [m for m in in_exp if m[0] == b"D"])
        assert b"Filter" in exp_text, in_exp

        # JOIN with a right table whose name contains "on" (e.g.
        # "location"): the ON-clause scan must match the keyword with word
        # boundaries, not inside the table name.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE jo_loc (x INT, y INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO jo_loc VALUES (1, 2)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE jo_plain (x INT, z INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO jo_plain VALUES (1, 5)"))
        jo_rows = data_row_values(simple_query(
            sock, "SELECT jo_plain.x, y FROM jo_plain JOIN jo_loc "
            "ON jo_plain.x = jo_loc.x"))
        assert jo_rows == [[b"1", b"2"]], jo_rows
        # Same for a left join with an aliased "on"-bearing right table.
        jo_left = data_row_values(simple_query(
            sock, "SELECT jo_plain.x, y FROM jo_plain LEFT JOIN jo_loc AS l "
            "ON jo_plain.x = l.x"))
        assert jo_left == [[b"1", b"2"]], jo_left

        # JOIN keywords must have SQL-identifier boundaries.  Underscores
        # are identifier characters, so names ending in _left/_right before
        # JOIN (or merely containing _join) must not change the join type.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE kw_left (left_id INT PRIMARY KEY, k INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE kw_right (right_id INT PRIMARY KEY, k INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO kw_left VALUES (1, 7)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO kw_right VALUES (2, 7)"))
        kw_left_join = data_row_values(simple_query(
            sock, "SELECT left_id, right_id FROM kw_left JOIN kw_right "
            "ON kw_left.k = kw_right.k"))
        assert kw_left_join == [[b"1", b"2"]], kw_left_join
        kw_right_join = data_row_values(simple_query(
            sock, "SELECT right_id, left_id FROM kw_right JOIN kw_left "
            "ON kw_right.k = kw_left.k"))
        assert kw_right_join == [[b"2", b"1"]], kw_right_join
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE kw_joined (id INT PRIMARY KEY)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO kw_joined VALUES (9)"))
        kw_plain = data_row_values(simple_query(
            sock, "SELECT id FROM kw_joined"))
        assert kw_plain == [[b"9"]], kw_plain
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE kw_on (on_id INT PRIMARY KEY, k INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO kw_on VALUES (3, 1)"))
        kw_on_join = data_row_values(simple_query(
            sock, "SELECT z, on_id FROM jo_plain JOIN kw_on "
            "ON jo_plain.x = kw_on.k"))
        assert kw_on_join == [[b"5", b"3"]], kw_on_join

        # Equality joins must keep SQL NULL distinct from both another NULL
        # and a real empty string.  Previously the heap payload discarded the
        # null bitmap, so NULL = NULL and NULL = '' could both match.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE nk_a (aid INT PRIMARY KEY, k TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE nk_b (bid INT PRIMARY KEY, k TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO nk_a VALUES (1, NULL), (2, ''), (3, 'x')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO nk_b VALUES (10, NULL), (20, ''), (30, 'x')"))
        jn_left_data = data_row_values(simple_query(
            sock, "SELECT aid, k FROM nk_a"))
        assert jn_left_data == [
            [b"1", None], [b"2", b""], [b"3", b"x"]
        ], jn_left_data
        jn_right_data = data_row_values(simple_query(
            sock, "SELECT bid, k FROM nk_b"))
        assert jn_right_data == [
            [b"10", None], [b"20", b""], [b"30", b"x"]
        ], jn_right_data
        jn_inner_response = simple_query(
            sock, "SELECT aid, bid FROM nk_a JOIN nk_b "
            "ON nk_a.k = nk_b.k")
        assert not any(kind == b"E" for kind, _ in jn_inner_response), \
            jn_inner_response
        jn_inner = data_row_values(jn_inner_response)
        assert jn_inner == [[b"2", b"20"], [b"3", b"30"]], jn_inner
        jn_left_rows = data_row_values(simple_query(
            sock, "SELECT aid, bid FROM nk_a LEFT JOIN nk_b "
            "ON nk_a.k = nk_b.k"))
        assert jn_left_rows == [
            [b"1", None], [b"2", b"20"], [b"3", b"30"]
        ], jn_left_rows
        jn_right_rows = data_row_values(simple_query(
            sock, "SELECT aid, bid FROM nk_a RIGHT JOIN nk_b "
            "ON nk_a.k = nk_b.k"))
        assert jn_right_rows == [
            [None, b"10"], [b"2", b"20"], [b"3", b"30"]
        ], jn_right_rows

        # FULL OUTER JOIN is a bag operation: identical unmatched rows are
        # separate source rows and must not be collapsed during LEFT/RIGHT
        # result reconciliation.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE fb_a (aid INT, k INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE fb_b (bid INT, k INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO fb_a VALUES (1, 1)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO fb_b VALUES (20, 2), (20, 2)"))
        fb_rows = data_row_values(simple_query(
            sock, "SELECT aid, bid FROM fb_a FULL OUTER JOIN fb_b "
            "ON fb_a.k = fb_b.k"))
        assert fb_rows == [
            [b"1", None], [None, b"20"], [None, b"20"]
        ], fb_rows

        # Transition tables: REFERENCING OLD TABLE AS <alias> on a
        # statement-level trigger exposes the pre-statement row set to the
        # action SQL as a queryable table.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE tt_src (id INT PRIMARY KEY, v TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO tt_src VALUES (1, 'a'), (2, 'b'), (3, 'c')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE tt_archive (id INT, v TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER tt_del_arch AFTER DELETE ON tt_src "
            "REFERENCING OLD TABLE AS deleted_rows FOR EACH STATEMENT "
            "INSERT INTO tt_archive SELECT id, v FROM deleted_rows"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DELETE FROM tt_src WHERE id <= 2"))
        tt_arch = data_row_values(simple_query(
            sock, "SELECT id, v FROM tt_archive"))
        assert tt_arch == [[b"1", b"a"], [b"2", b"b"]], tt_arch
        tt_left = data_row_values(simple_query(
            sock, "SELECT id FROM tt_src"))
        assert tt_left == [[b"3"]], tt_left
        # The transition alias is dropped after the statement.
        tt_gone = simple_query(sock, "SELECT * FROM deleted_rows")
        assert any(kind == b"E" for kind, _ in tt_gone), tt_gone

        # "use <db>" must not kill the backend: the parser classifies any
        # leading "use" as UseDatabase and the handler used to slice a
        # 13-char prefix unconditionally (out_of_range abort on the short
        # form).  Both forms now succeed/fail cleanly and the connection
        # stays alive afterwards.
        use_short = simple_query(sock, "use info")
        assert any(kind == b"Z" for kind, _ in use_short), use_short
        use_long = simple_query(sock, "use database info")
        assert any(kind == b"Z" for kind, _ in use_long), use_long
        alive = data_row_values(simple_query(sock, "SELECT 1 + 1"))
        assert alive == [[b"2"]], alive

        # FROM-less SELECT evaluates a single-row constant projection
        # (regression: any non-unnest projection raised "SQL syntax error").
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE FUNCTION dbl21(x INT) RETURNS INT LANGUAGE plpgsql AS "
            "$$ BEGIN RETURN x * 2; END $$"))
        udf_nop_rows = data_row_values(simple_query(sock, "SELECT dbl21(4)"))
        assert udf_nop_rows == [[b"8"]], udf_nop_rows
        const_rows = data_row_values(simple_query(sock, "SELECT 1 + 1"))
        assert const_rows == [[b"2"]], const_rows
        constant_predicates = {
            "SELECT 1 WHERE 1 = 1": [[b"1"]],
            "SELECT 1 WHERE 1 != 2": [[b"1"]],
            "SELECT 1 WHERE 1 <> 2": [[b"1"]],
            "SELECT 1 WHERE 1 <= 1": [[b"1"]],
            "SELECT 1 WHERE 2 >= 1": [[b"1"]],
            "SELECT 1 WHERE 1 < 2": [[b"1"]],
            "SELECT 1 WHERE 2 > 1": [[b"1"]],
            "SELECT 1 WHERE 2 <= 1": [],
            "SELECT 1 WHERE 1 >= 2": [],
            "SELECT 1 WHERE 'a' < 'b'": [[b"1"]],
            "SELECT 1 WHERE 'b' <= 'a'": [],
        }
        for query, expected in constant_predicates.items():
            actual = data_row_values(simple_query(sock, query))
            assert actual == expected, (query, actual)
        neg_rows = data_row_values(simple_query(sock, "SELECT -5"))
        assert neg_rows == [[b"-5"]], neg_rows
        mixed_rows = data_row_values(simple_query(
            sock, "SELECT 1 + 2 * 3, 'a' || 'b' AS cat"))
        assert mixed_rows == [[b"7", b"ab"]], mixed_rows
        cu_rows = data_row_values(simple_query(sock, "SELECT current_user"))
        assert cu_rows and cu_rows[0] and cu_rows[0][0], cu_rows
        # FROM-less UDF call with and without an alias.
        udf_rows = data_row_values(simple_query(sock, "SELECT dbl21(21)"))
        assert udf_rows == [[b"42"]], udf_rows
        udf_alias_rows = data_row_values(simple_query(sock, "SELECT dbl21(21) AS t"))
        assert udf_alias_rows == [[b"42"]], udf_alias_rows

        # EXECUTE FUNCTION triggers dispatch to the UDF runtime: a PL/pgSQL
        # trigger function must actually run (regression: the stored action
        # "name()" was executed as SQL and silently failed), string literals
        # in its INSERT body must land unquoted, and literal arguments must
        # reach the function.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE pl_trig_log (msg TEXT, n INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE FUNCTION pl_logit() RETURNS INT LANGUAGE plpgsql AS "
            "$$ BEGIN INSERT INTO pl_trig_log VALUES ('fired', 1); "
            "RETURN 1; END $$"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER view_trigger_base_pl INSTEAD OF INSERT ON "
            "writable_view FOR EACH ROW EXECUTE FUNCTION pl_logit()"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES (60, 'p1')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES (61, 'p2')"))
        pl_rows = data_row_values(simple_query(
            sock, "SELECT msg, n FROM pl_trig_log"))
        assert pl_rows == [[b"fired", b"1"], [b"fired", b"1"]], pl_rows

        # Literal arguments flow through EXECUTE FUNCTION call syntax.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE FUNCTION pl_tagv(x INT) RETURNS INT LANGUAGE plpgsql AS "
            "$$ BEGIN INSERT INTO pl_trig_log VALUES ('tagged', x); "
            "RETURN x; END $$"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER view_trigger_base_tag INSTEAD OF INSERT ON "
            "writable_view FOR EACH ROW EXECUTE FUNCTION pl_tagv(7)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES (62, 'p3')"))
        tag_rows = data_row_values(simple_query(
            sock, "SELECT msg, n FROM pl_trig_log WHERE msg = 'tagged'"))
        assert tag_rows == [[b"tagged", b"7"]], tag_rows

        # EXECUTE FUNCTION trigger bodies see NEW/OLD/TG_* variables:
        # INSERT exposes NEW (OLD null), UPDATE both images, DELETE OLD.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE tg_var_ev (op TEXT, tid INT, old_v TEXT, "
            "new_v TEXT, tname TEXT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE FUNCTION tg_var_audit() RETURNS INT LANGUAGE plpgsql AS "
            "$$ BEGIN INSERT INTO tg_var_ev VALUES "
            "(tg_op, new.id, old.name, new.name, tg_relname); RETURN 0; END $$"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE FUNCTION tg_var_audit_del() RETURNS INT LANGUAGE plpgsql AS "
            "$$ BEGIN INSERT INTO tg_var_ev VALUES "
            "(tg_op, old.id, old.name, new.name, tg_relname); RETURN 0; END $$"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER tg_var_ins AFTER INSERT ON view_trigger_base "
            "FOR EACH ROW EXECUTE FUNCTION tg_var_audit()"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER tg_var_upd AFTER UPDATE ON view_trigger_base "
            "FOR EACH ROW EXECUTE FUNCTION tg_var_audit()"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER tg_var_del AFTER DELETE ON view_trigger_base "
            "FOR EACH ROW EXECUTE FUNCTION tg_var_audit_del()"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO view_trigger_base VALUES (70, 'i1')"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UPDATE view_trigger_base SET name = 'i2' WHERE id = 70"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DELETE FROM view_trigger_base WHERE id = 70"))
        tg_rows = data_row_values(simple_query(
            sock, "SELECT op, tid, old_v, new_v FROM tg_var_ev"))
        # Absent OLD/NEW values must use a wire NULL, even next to the
        # ordinary four-byte string "null".
        assert tg_rows == [
            [b"INSERT", b"70", None, b"i1"],
            [b"UPDATE", b"70", b"i1", b"i2"],
            [b"DELETE", b"70", b"i2", None],
        ], tg_rows
        assert data_row_values(simple_query(
            sock, "SELECT old_v, 'null'::text FROM tg_var_ev WHERE op='INSERT'")) == [[None, b"null"]]

        # Legacy SQL-action triggers keep routing through the SQL executor.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE pl_sql_log (n INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TRIGGER view_trigger_base_sql INSTEAD OF INSERT ON "
            "writable_view FOR EACH ROW INSERT INTO pl_sql_log VALUES (42)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO writable_view (id, name) VALUES (63, 'p4')"))
        sql_rows = data_row_values(simple_query(
            sock, "SELECT n FROM pl_sql_log"))
        assert sql_rows == [[b"42"]], sql_rows
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "UPDATE writable_view SET name = 'bob' WHERE id > 0"))
        assert data_row_values(simple_query(
            sock, "SELECT name FROM view_trigger_base WHERE id = 10")) == [[b"bob"]]
        assert data_row_values(simple_query(
            sock, "SELECT name FROM view_trigger_base WHERE id = 11")) == [[b"bob"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "DELETE FROM writable_view WHERE id > 0"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM view_trigger_base WHERE id = 10")) == []
        assert data_row_values(simple_query(
            sock, "SELECT id FROM view_trigger_base WHERE id = 11")) == []

        messages = simple_query(sock, "SELECT id FROM t")
        assert messages[0][0] == b"T"
        assert any(kind == b"D" for kind, _ in messages)
        assert any(kind == b"C" for kind, _ in messages)
        extended_query(sock, "SELECT id FROM t")
        extended_query_int_parameter(sock, "SELECT id FROM t WHERE id = $1", 1)
        extended_query_boolean_text_parameter(sock)
        extended_query_binary_int_parameter(sock, "SELECT id FROM t WHERE id = $1", 1)
        extended_query_temporal_binary_parameters(sock)
        extended_query_numeric_binary_parameter(sock)
        extended_query_money_binary_parameter(sock)
        extended_query_bytea_binary_parameter(sock)
        extended_query_portal_pagination(sock)
        extended_query_view_join(sock)
        extended_query_describe(sock)
        extended_query_error_recovery(sock)
        transaction_error_state_recovery(sock)
        prepared_transaction_error_boundaries(sock)
        error_messages = simple_query(sock, "SELECT * FROM protocol_missing_table")
        assert any(kind == b"E" for kind, _ in error_messages)
        assert error_messages[-1] == (b"Z", b"I")
        assert any(kind == b"C" for kind, _ in simple_query(sock, "SELECT id FROM t"))

        # Temporary tables are typed DDL, isolated by backend identity, and
        # survive ordinary statements in their owning session.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE session_temp (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO session_temp VALUES (1)"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM session_temp")) == [[b"1"]]
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TABLE temp_shadow (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO temp_shadow VALUES (99)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMPORARY TABLE temp_shadow (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO temp_shadow VALUES (7)"))
        assert data_row_values(simple_query(
            sock, "SELECT id FROM temp_shadow")) == [[b"7"]]
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE delete_rows (id INT) ON COMMIT DELETE ROWS"))
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "INSERT INTO delete_rows VALUES (8)"))
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(
            sock, "SELECT id FROM delete_rows")) == []
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE drop_rows (id INT) ON COMMIT DROP"))
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        dropped_temp = simple_query(sock, "SELECT id FROM drop_rows")
        assert any(kind == b"E" for kind, _ in dropped_temp), dropped_temp
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE ctas_drop ON COMMIT DROP AS SELECT id FROM t"))
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        ctas_dropped = simple_query(sock, "SELECT id FROM ctas_drop")
        assert any(kind == b"E" for kind, _ in ctas_dropped), ctas_dropped
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "CREATE TEMP TABLE rollback_temp (id INT)"))
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
        rolled_back_temp = simple_query(sock, "SELECT id FROM rollback_temp")
        assert any(kind == b"E" for kind, _ in rolled_back_temp), rolled_back_temp

        # A backend's transaction state must not leak through the shared
        # StorageEngine into another protocol connection.
        peer_sock = socket.socket()
        peer_sock.settimeout(SOCKET_TIMEOUT)
        peer_sock.connect(("127.0.0.1", port))
        startup(peer_sock, "alice", "info")
        assert any(kind == b"C" for kind, _ in simple_query(
            peer_sock, "CREATE TEMP TABLE peer_temp (id INT)"))
        assert any(kind == b"C" for kind, _ in simple_query(
            peer_sock, "INSERT INTO peer_temp VALUES (2)"))
        assert data_row_values(simple_query(
            peer_sock, "SELECT id FROM peer_temp")) == [[b"2"]]
        peer_temp_in_owner = simple_query(sock, "SELECT id FROM peer_temp")
        assert any(kind == b"E" for kind, _ in peer_temp_in_owner), peer_temp_in_owner
        assert data_row_values(simple_query(sock, "SELECT id FROM session_temp")) == [[b"1"]]
        assert data_row_values(simple_query(peer_sock, "SELECT id FROM temp_shadow")) == [[b"99"]]
        assert simple_query(peer_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(sock, "INSERT INTO t VALUES (2)"))
        peer_rows = data_row_values(simple_query(peer_sock, "SELECT id FROM t"))
        assert peer_rows == [[b"1"]], peer_rows
        own_rows = data_row_values(simple_query(sock, "SELECT id FROM t"))
        assert own_rows == [[b"1"], [b"2"]], own_rows
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(peer_sock, "SELECT id FROM t")) == [[b"1"]]
        assert simple_query(peer_sock, "COMMIT")[-1] == (b"Z", b"I")
        assert simple_query(sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(sock, "INSERT INTO t VALUES (3)"))
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        assert simple_query(peer_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert data_row_values(simple_query(peer_sock, "SELECT id FROM t")) == [[b"1"], [b"3"]]
        assert simple_query(peer_sock, "ROLLBACK")[-1] == (b"Z", b"I")

        # Transaction options and savepoint routing must be parsed structurally
        # rather than by fixed string offsets.
        assert simple_query(
            sock, "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY")[-1] == (b"Z", b"T")
        assert data_row_values(simple_query(sock, "SELECT id FROM t")) == [[b"1"], [b"3"]]
        assert simple_query(sock, "ROLLBACK")[-1] == (b"Z", b"I")
        invalid_start = simple_query(sock, "START TRANSACTION READ COMMITTED READ WRITE")
        assert invalid_start[-1] == (b"Z", b"I"), invalid_start
        invalid_start_errors = [diagnostic_fields(body) for kind, body in invalid_start if kind == b"E"]
        assert len(invalid_start_errors) == 1 and invalid_start_errors[0][b"C"] == b"42601", invalid_start
        assert simple_query(sock, "START TRANSACTION ISOLATION LEVEL READ COMMITTED READ WRITE")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(sock, "INSERT INTO t VALUES (20)"))
        assert any(kind == b"C" for kind, _ in simple_query(sock, "SAVEPOINT sp_tx"))
        assert any(kind == b"C" for kind, _ in simple_query(sock, "INSERT INTO t VALUES (21)"))
        assert simple_query(sock, "ROLLBACK TO SAVEPOINT sp_tx")[-1] == (b"Z", b"T")
        assert simple_query(sock, "COMMIT")[-1] == (b"Z", b"I")
        assert data_row_values(simple_query(sock, "SELECT id FROM t WHERE id >= 20")) == [[b"20"]]

        # Session settings must stay local to the connection.  pg_settings
        # exposes the effective value for the current backend.
        assert any(kind == b"C" for kind, _ in simple_query(
            sock, "SET statement_timeout = 123"))
        assert setting_value(simple_query(sock, "SELECT name, setting, unit FROM pg_settings"),
                             "statement_timeout") == b"123"

        peer_sock.sendall(typed(b"X"))
        peer_sock.close()

        # Disconnecting a backend must abort its open transaction and discard
        # its context before the worker thread can be reused.
        leaked_sock = socket.socket()
        leaked_sock.settimeout(SOCKET_TIMEOUT)
        leaked_sock.connect(("127.0.0.1", port))
        startup(leaked_sock, "alice", "info")
        assert simple_query(leaked_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert any(kind == b"C" for kind, _ in simple_query(leaked_sock, "INSERT INTO t VALUES (4)"))
        leaked_sock.sendall(typed(b"X"))
        leaked_sock.close()
        time.sleep(0.1)

        observer_sock = socket.socket()
        observer_sock.settimeout(SOCKET_TIMEOUT)
        observer_sock.connect(("127.0.0.1", port))
        startup(observer_sock, "alice", "info")
        peer_temp_after_disconnect = simple_query(observer_sock, "SELECT id FROM peer_temp")
        assert any(kind == b"E" for kind, _ in peer_temp_after_disconnect), peer_temp_after_disconnect
        assert simple_query(observer_sock, "BEGIN")[-1] == (b"Z", b"T")
        assert data_row_values(simple_query(observer_sock, "SELECT id FROM t")) == [[b"1"], [b"3"], [b"20"]]
        assert simple_query(observer_sock, "ROLLBACK")[-1] == (b"Z", b"I")
        role_sock = socket.socket()
        role_sock.settimeout(SOCKET_TIMEOUT)
        role_sock.connect(("127.0.0.1", port))
        startup(role_sock, "bob", "info", password="bObPass9!")
        # A newly opened backend gets the configured default, not another
        # backend's session override.
        assert setting_value(simple_query(role_sock, "SELECT name, setting, unit FROM pg_settings"),
                             "statement_timeout") == b"0"
        assert any(kind == b"C" for kind, _ in simple_query(
            role_sock, "SET statement_timeout = 456"))
        assert setting_value(simple_query(role_sock, "SELECT name, setting, unit FROM pg_settings"),
                             "statement_timeout") == b"456"
        assert setting_value(simple_query(observer_sock, "SELECT name, setting, unit FROM pg_settings"),
                             "statement_timeout") == b"0"
        # Keep the 123/456/peer-0 isolation checks above, then contain their
        # deadlines before unrelated planner/data/permission checks begin.
        for timeout_probe_sock in (sock, role_sock):
            clear_timeout = simple_query(timeout_probe_sock, "SET statement_timeout = 0")
            assert any(kind == b"C" for kind, _ in clear_timeout), clear_timeout
            assert clear_timeout[-1] == (b"Z", b"I"), clear_timeout
            assert setting_value(simple_query(timeout_probe_sock, "SELECT name, setting, unit FROM pg_settings"),
                                 "statement_timeout") == b"0"
        assert any(kind == b"E" for kind, _ in simple_query(
            role_sock, "SET GLOBAL audit_level = 2"))
        assert any(kind == b"E" for kind, _ in simple_query(
            role_sock, "SET enable_seq_scan = off"))

        # Persisting a planner change does not affect a cached plan until a
        # reload installs the value and invalidates runtime plans.
        first_plan = simple_query(observer_sock, "EXPLAIN SELECT * FROM t")
        assert not any(b"[plan cache hit]" in row[0]
                       for row in data_row_values(first_plan))
        second_plan = simple_query(observer_sock, "EXPLAIN SELECT * FROM t")
        assert any(b"[plan cache hit]" in row[0]
                   for row in data_row_values(second_plan))
        assert any(kind == b"C" for kind, _ in simple_query(
            observer_sock, "SET GLOBAL enable_seq_scan = off"))
        third_plan = simple_query(observer_sock, "EXPLAIN SELECT * FROM t")
        assert any(b"[plan cache hit]" in row[0]
                   for row in data_row_values(third_plan))
        reload_messages = simple_query(observer_sock, "SELECT pg_reload_conf()")
        assert data_row_values(reload_messages) == [[b"t"]], reload_messages
        fourth_plan = simple_query(observer_sock, "EXPLAIN SELECT * FROM t")
        assert not any(b"[plan cache hit]" in row[0]
                       for row in data_row_values(fourth_plan))

        observer_sock.sendall(typed(b"X"))
        observer_sock.close()
        sock.sendall(typed(b"X"))
        sock.close()

        role_reply = simple_query(role_sock, "SELECT id FROM t")
        assert data_row_values(role_reply) == [[b"1"], [b"3"], [b"20"]], role_reply
        default_role_rows = data_row_values(simple_query(
            role_sock, "SELECT id FROM default_acl_protocol"))
        assert default_role_rows == [[b"7"]], default_role_rows
        private_reply = simple_query(role_sock, "SELECT id FROM alice.default_acl_protocol")
        assert any(kind == b"E" and b"C42501\0" in body
                   for kind, body in private_reply), private_reply
        assert any(kind == b"C" for kind, _ in simple_query(
            role_sock, "GRANT analyst TO carol WITH ADMIN OPTION"))
        assert any(kind == b"C" for kind, _ in simple_query(
            role_sock, "REVOKE ADMIN OPTION FOR analyst FROM carol"))
        assert any(kind == b"C" for kind, _ in simple_query(
            role_sock, "GRANT SELECT ON t TO carol WITH GRANT OPTION"))
        assert any(kind == b"C" for kind, _ in simple_query(
            role_sock, "REVOKE GRANT OPTION FOR SELECT ON t FROM carol"))
        denied_rows = simple_query(role_sock, "INSERT INTO t VALUES (99)")
        assert any(kind == b"E" for kind, _ in denied_rows)
        role_sock.sendall(typed(b"X"))
        role_sock.close()

        # In explicit plaintext mode the server must answer the PostgreSQL
        # SSLRequest with 'N' and continue with the normal startup packet.
        plain_sock = socket.socket()
        plain_sock.settimeout(SOCKET_TIMEOUT)
        plain_sock.connect(("127.0.0.1", port))
        plain_sock.sendall(frame(struct.pack("!I", 80877103)))
        assert read_exact(plain_sock, 1) == b"N"
        startup(plain_sock, "alice", "info", fragmented=True)
        plain_sock.sendall(typed(b"X"))
        plain_sock.close()
        print("[PG PROTOCOL] SSLRequest/plaintext negotiation OK")
        print("[PG PROTOCOL] extended-query error recovery and ReadyForQuery status OK")
        print("[PG PROTOCOL] startup/auth/simple/extended query OK")
    finally:
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        for root, dirs, files in os.walk(work_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(work_dir)


if __name__ == "__main__":
    main()
