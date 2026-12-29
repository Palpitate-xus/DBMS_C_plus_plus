#!/usr/bin/env python3
"""Three-valued filters, projected truth tests and typed protocol results."""

from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def exercise(review):
    simple = Wire(review.client, review.sock)
    extended = Wire(review.client, review.sock, extended=True)
    simple.command("CREATE TABLE truth_values(id int PRIMARY KEY, flag boolean, n int, label text)",
                   "CREATE TABLE")

    def invalid_types():
        for wire in (simple, extended):
            for expr in ("n", "n + 1", "n::integer", "label", "n IS UNKNOWN", "NOT n",
                         "FALSE AND n", "flag OR label", "1", "NULL::text"):
                wire.query(f"SELECT id FROM truth_values WHERE {expr}", tag=None, state="42804")
            for expr in ("n IS TRUE", "NULL OR n", "FALSE AND n", "flag OR label"):
                wire.query(f"SELECT ({expr}) AS test FROM truth_values", tag=None, state="42804")
            wire.query("SELECT id FROM truth_values WHERE 'bad'", tag=None, state="22P02")
            wire.query("SELECT id FROM truth_values WHERE missing", tag=None, state="42703")

    invalid_types()
    simple.command("INSERT INTO truth_values VALUES (1,NULL,NULL,NULL),(2,false,0,'f'),"
                   "(3,true,1,'t'),(4,false,NULL,'yes'),(5,true,NULL,'no')", "INSERT 0 5")
    invalid_types()

    def check_rows():
        for wire in (simple, extended):
            for predicate, ids in (
                    ("flag", [3, 5]), ("NOT flag", [2, 4]),
                    ("flag IS TRUE", [3, 5]), ("flag IS NOT TRUE", [1, 2, 4]),
                    ("flag IS FALSE", [2, 4]), ("flag IS NOT FALSE", [1, 3, 5]),
                    ("flag IS UNKNOWN", [1]), ("flag IS NOT UNKNOWN", [2, 3, 4, 5]),
                    ("NOT (n = 1)", [2]), ("NOT (n <> 1)", [3]),
                    ("flag = (n = 0)", []), ("(n = 1) = flag", [2, 3]),
                    ("NOT (n IS NULL) AND flag", [3]), ("flag OR n = 0", [2, 3, 5]),
                    ("NULL OR NOT flag", [2, 4]), ("'off'", []), ("'y'", [1, 2, 3, 4, 5])):
                wire.query(f"SELECT id FROM truth_values WHERE {predicate} ORDER BY id",
                           rows=[(str(i),) for i in ids], tag=f"SELECT {len(ids)}", fields=[("id", 23)])
            wire.query("SELECT t.id, (t.n IS NULL) AS empty_n, (NOT t.flag) AS negated, "
                       "t.flag IS NOT FALSE AS accepted FROM truth_values AS t ORDER BY t.id",
                       fields=[("id", 23), ("empty_n", 16), ("negated", 16), ("accepted", 16)],
                       rows=[("1", "t", None, "t"), ("2", "f", "t", "f"), ("3", "f", "f", "t"),
                             ("4", "t", "t", "f"), ("5", "t", "f", "t")], tag="SELECT 5")

    check_rows()
    simple.command("CREATE INDEX truth_flag_idx ON truth_values(flag)", "CREATE INDEX")
    check_rows()

    # Reuse the same parsed statement with TRUE, FALSE and NULL parameters.
    # Check raw boolean bytes as well as NULLs and the description's format.
    sql = "SELECT (NOT flag) AS negated FROM truth_values WHERE flag OR $1 ORDER BY id"
    name = b"boolean_filter"
    messages = extended.exchange(extended.parse(sql, name, (16,)) + extended.packet(b"S"))
    assert messages == [(b"1", b""), (b"Z", b"I")], messages
    for argument, values in ((b"\1", [None, b"\1", b"\0", b"\1", b"\0"]),
                             (b"\0", [b"\0", b"\0"]), (None, [b"\0", b"\0"])):
        messages = extended.exchange(
            extended.bind(name, (argument,), result_format=1, input_formats=(1,)) +
            extended.describe_portal() + extended.execute() + extended.packet(b"S"))
        assert [k for k, _ in messages] == [b"2", b"T"] + [b"D"] * len(values) + [b"C", b"Z"], messages
        assert review.client.row_description_fields(messages) == [(b"negated", 0, 0, 16, 1, -1, 1)], messages
        assert review.client.data_row_values(messages) == [[v] for v in values], messages
        assert messages[-2:] == [(b"C", f"SELECT {len(values)}".encode() + b"\0"), (b"Z", b"I")], messages


if __name__ == "__main__":
    connection = Review("BOOLEAN_PREDICATE")
    try:
        exercise(connection)
        print("Boolean filters and typed results passed")
    finally:
        connection.close()
