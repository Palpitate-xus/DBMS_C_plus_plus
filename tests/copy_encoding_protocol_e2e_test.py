#!/usr/bin/env python3
"""PostgreSQL COPY ENCODING: byte maps, protocol, files and recovery."""
from pathlib import Path
import struct
import tempfile

from compat.binary_copy import BinaryCopy
from compat.numeric_type_review import Review
from copy_binary_protocol_e2e_test import HEADER, TRAILER, row
from copy_protocol_e2e_test import state


def pages():
    for i, iso in enumerate((1, 2, 3, 4, 9, 10, 13, 14, 15, 16), 1):
        yield f"LATIN{i}", f"ISO-8859-{iso}"
    for iso in range(5, 9):
        yield f"ISO_8859_{iso}", f"ISO-8859-{iso}"
    for number in (866, 874, *range(1250, 1259)):
        yield f"WIN{number}", f"cp{number}"
    yield "KOI8R", "koi8-r"
    yield "KOI8U", "koi8-u"


def chinese_encodings(wire, transfer):
    command = wire.command
    command("CREATE TABLE enc_cn(v text)")
    for name, codec, expected in (("EUC_CN", "euc_cn", 7445), ("GBK", "gbk", 21791),
                                  ("GB18030", "gb18030", 23940)):
        # Build the valid two-byte repertoire independently of iconv. CSV
        # comma and double quote cannot occur inside these characters.
        pairs = bytearray()
        for code in range(0x8000, 0x10000):
            pair = code.to_bytes(2, "big")
            try:
                pair.decode(codec)
            except UnicodeDecodeError:
                continue
            pairs += pair
        assert len(pairs) == 2 * expected
        if name == "GB18030":
            # All BMP four-byte positions and both ends of the supplementary range.
            for pos in (*range(39420), 189000, 1237575):
                pairs.extend((0x81 + pos // 12600, 48 + pos // 1260 % 10,
                              0x81 + pos // 10 % 126, 48 + pos % 10))
        sql = f"(FORMAT csv, ENCODING '{name}')"
        data = bytes(pairs) + b"\n"
        transfer(f"COPY enc_cn FROM STDIN {sql}", data, load=True, chunk=8191)
        command("SELECT v FROM enc_cn", rows=[[pairs.decode(codec)]])
        transfer(f"COPY enc_cn TO STDOUT {sql}", data, extended=True)
        command("TRUNCATE enc_cn")

    for page in ("GBK", "WIN936", "GB18030"):
        for fmt in ("text", "csv"):
            opts = f"(FORMAT {fmt}, DELIMITER '|', ENCODING '{page}')"
            # 0x815c and 0x817c end with backslash and the field delimiter.
            data = b"\x81\\\x81|\n"
            transfer(f"COPY enc_cn FROM STDIN {opts}", data, load=True, chunk=1, extended=True)
            command("SELECT v FROM enc_cn", rows=[["乗亅"]])
            transfer(f"COPY enc_cn TO STDOUT {opts}", data)
            command("TRUNCATE enc_cn")
    transfer("COPY (SELECT '乗亅') TO STDOUT (FORMAT csv, QUOTE '|', ESCAPE E'\\\\', ENCODING 'GBK')",
             b"\x81\\\x81|\n")
    for page, raw, error in (
        ("GBK", b"\x81", "22021"), ("GBK", b"\x8d ", "22021"),
        ("GBK", b"\x81\x00", "22021"), ("GBK", b"\xa2\xe3", "22P05"),
        ("GBK", b"\x81\n", "22P05"), ("GBK", b"\xff\xff", "22P05"),
        ("EUC_CN", b"\x81\x40", "22021"), ("EUC_CN", b"\xfe\xfe", "22P05"),
        ("GB18030", b"\x81\x30\x81", "22021"), ("GB18030", b"\x81\x7f", "22021"),
        ("GB18030", b"\x84\x31\xa5\x30", "22P05"), ("GB18030", b"\xfe\x39\xfe\x39", "22P05"),
    ):
        transfer(f"COPY enc_cn FROM STDIN (FORMAT csv, ENCODING '{page}', ON_ERROR ignore)",
                 b"valid\n" + raw, load=True, error=error, chunk=1)
    command("SELECT count(*) FROM enc_cn", rows=[["0"]])
    transfer("COPY (SELECT '😀'::text) TO STDOUT (ENCODING 'GBK')", b"", error="22P05")
    transfer("COPY enc_cn FROM STDIN (ENCODING 'GBK')", b"\\.\n\xff\xff", load=True, count=0)
    for ending in (b"\r", b"\r\n"):
        transfer("COPY enc_cn FROM STDIN (ENCODING 'GB18030')",
                 b"\\." + ending + b"\xff\xff", load=True, count=0, chunk=1)
    # A real backslash must still escape a newline after a GBK trail byte.
    transfer("COPY enc_cn FROM STDIN (ENCODING 'GBK')", b"\x81\\\\\n\x81|\n",
             load=True, chunk=1)
    command("SELECT v FROM enc_cn", rows=[["乗\n亅"]])
    transfer("COPY enc_cn TO STDOUT (ENCODING 'GBK')", b"\x81\\\\n\x81|\n")
    command("DROP TABLE enc_cn")
    command('CREATE TABLE enc_cn(id int, "货名" text DEFAULT \'默认\')')
    opts = "FORMAT csv, DELIMITER '|', ENCODING 'GB18030', NULL '空'"
    header = "id|货名\n"
    text = '1|"中文𠀀😀\n""亅"""\n2|空\n3|"空"\n'
    transfer(f"COPY enc_cn FROM STDIN ({opts}, HEADER MATCH)",
             (header + text).encode("gb18030"), width=2, count=3, load=True, chunk=1)
    transfer(f"COPY enc_cn FROM STDIN ({opts}, DEFAULT '缺省')",
             "4|缺省\n".encode("gb18030"), width=2, load=True, chunk=1)
    target = "(SELECT * FROM enc_cn ORDER BY id)"
    saved = (header + text + "4|默认\n").encode("gb18030")
    transfer(f"COPY {target} TO STDOUT ({opts}, HEADER)", saved, width=2, count=4)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "gb.csv"
        command(f"COPY {target} TO '{path}' ({opts}, HEADER)", tag="COPY 4")
        assert path.read_bytes() == saved
        # The file reader's first 64 KiB buffer ends inside a four-byte character.
        prefix = "a" * (65536 - len(saved) - 3)
        path.write_bytes(saved + ("5|" + prefix + "𠀀\n").encode("gb18030"))
        command("TRUNCATE enc_cn")
        command(f"COPY enc_cn FROM '{path}' ({opts}, HEADER MATCH)", tag="COPY 5")
        command('SELECT "货名" FROM enc_cn WHERE id=5', rows=[[prefix + "𠀀"]])
        command("DELETE FROM enc_cn WHERE id=5")
    command("BEGIN", ready=b"T")
    command("SAVEPOINT orig", ready=b"T")
    transfer(f"COPY enc_cn FROM STDIN ({opts})", b"5|valid\n6|\x81\x30",
             load=True, width=2, extended=True, ready=b"E", error="22021", chunk=1)
    command("ROLLBACK TO orig", ready=b"T")
    command("SELECT count(*) FROM enc_cn", rows=[["4"]], ready=b"T")
    command("COMMIT")
    review = wire.review
    if review.server:
        command("BEGIN", ready=b"T")
        transfer(f"COPY enc_cn FROM STDIN ({opts})", "5|𠀀\n".encode("gb18030"),
                 load=True, width=2, ready=b"T", chunk=1)
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
    transfer(f"COPY {target} TO STDOUT ({opts}, HEADER)", saved, width=2, count=4, extended=True)
    command("DROP TABLE enc_cn")


def east_asian_pages(name):
    """Build expected bytes with Python's codecs and PostgreSQL-specific assignments."""
    mapping = {}
    if name == "SJIS":
        for n in range(0xa1, 0xe0):
            raw = bytes([n])
            mapping[raw] = raw.decode("cp932")
    for code in range(0x8100, 0xff00):
        lead, trail = divmod(code, 256)
        raw = code.to_bytes(2, "big")
        try:
            if name == "SJIS":
                if not (0x81 <= lead <= 0x9f or 0xe0 <= lead <= 0xef or 0xfa <= lead <= 0xfc):
                    continue
                char = raw.decode("cp932")
            elif name == "BIG5":
                if code in (0xa15a, 0xa1c3, 0xa1c5, 0xa1fe, 0xa240, 0xa2cc, 0xa2ce):
                    char = "\ufffd"
                else:
                    char = raw.decode("cp950" if 0xf9d6 <= code <= 0xf9dc else "big5")
            else:
                if name == "EUC_KR" and min(lead, trail) < 0xa1:
                    continue
                if code == 0xa2e8:
                    char = "\u327e"
                elif name == "UHC" and lead in (0xc9, 0xfe) and 0xa1 <= trail <= 0xfe:
                    char = chr((0xe000 if lead == 0xc9 else 0xe05e) + trail - 0xa1)
                else:
                    char = raw.decode("cp949")
        except UnicodeDecodeError:
            continue
        assert len(char) == 1
        mapping[raw] = char
    preferred = {}
    for raw, char in mapping.items():
        if name == "SJIS" and raw[0] >= 0xfa and raw not in (b"\xfa\x54", b"\xfa\x5b"):
            preferred[char] = raw
        else:
            preferred.setdefault(char, raw)
    return mapping, preferred


def east_asian_encodings(wire, transfer):
    command = wire.command
    command("CREATE TABLE enc_asia(v text)")
    for name, alias, size in (("SJIS", "Windows-932", 7787), ("BIG5", "WIN950", 13717),
                              ("EUC_KR", "EUC-KR", 8227), ("UHC", "Windows949", 17237)):
        mapping, preferred = east_asian_pages(name)
        assert len(mapping) == size, (name, len(mapping))
        text = "".join(mapping.values())
        raw = b"".join(mapping) + b"\n"
        expected = b"".join(preferred[ch] for ch in text) + b"\n"
        transfer(f"COPY enc_asia FROM STDIN (FORMAT csv, ENCODING '{alias}')",
                 raw, load=True, extended=True, chunk=4093)
        command("SELECT v FROM enc_asia", rows=[[text]])
        transfer(f"COPY enc_asia TO STDOUT (FORMAT csv, ENCODING '{name}')", expected)
        command("TRUNCATE enc_asia")
        transfer(f"COPY (SELECT '😀'::text) TO STDOUT (ENCODING '{name}')", b"", error="22P05")

    for name, data, text in (("MS_Kanji", b"\x81\\\x81|\xb1", "―－ｱ"),
                             ("Windows950", b"\xa1\\\xa1|", "﹏﹄"),
                             ("WIN949", b"\x81A\xa2\xe8", "갂㉾"),
                             ("EUC_KR", b"\xa2\xe8\xa4\xd4", "㉾ㅤ")):
        for fmt in ("text", "csv"):
            opts = f"(FORMAT {fmt}, DELIMITER '|', ENCODING '{name}')"
            transfer(f"COPY enc_asia FROM STDIN {opts}", data + b"\n", load=True, chunk=1)
            command("SELECT v FROM enc_asia", rows=[[text]])
            transfer(f"COPY enc_asia TO STDOUT {opts}", data + b"\n", extended=True)
            command("TRUNCATE enc_asia")

    # SJIS maps two non-ASCII code points to ASCII on export. Compare
    # the null marker first, but recognize escapes after conversion.
    transfer("COPY (SELECT '¥‾¢£¬‖−〜') TO STDOUT (ENCODING 'Shift_JIS')",
             b"\\\\~\x81\x91\x81\x92\x81\xca\x81\x61\x81\x7c\x81\x60\n")
    transfer("COPY (SELECT '¥.') TO STDOUT (FORMAT csv, ENCODING 'SJIS')", b'"\\."\n')
    transfer("COPY (SELECT 'a‾b') TO STDOUT (FORMAT csv, DELIMITER '~', ENCODING 'SJIS')", b'"a~b"\n')
    transfer("COPY (SELECT '¥') TO STDOUT (FORMAT csv, NULL '¥', ENCODING 'SJIS')", b'"\\\"\n')
    for page, raw, state in (("SJIS", b"\x81", "22021"), ("SJIS", b"\x81\x7f", "22021"),
                             ("SJIS", b"\xf0\x40", "22P05"), ("BIG5", b"\x8d ", "22021"),
                             ("BIG5", b"\x81\x40", "22P05"), ("UHC", b"\x81\x00", "22021"),
                             ("UHC", b"\x81\x40", "22P05"), ("EUC_KR", b"\x81A", "22021"),
                             ("EUC_KR", b"\xc9\xa1", "22P05")):
        transfer(f"COPY enc_asia FROM STDIN (ENCODING '{page}', ON_ERROR ignore)",
                 b"valid\n" + raw, load=True, error=state, chunk=1)
    command("SELECT count(*) FROM enc_asia", rows=[["0"]])
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "goods.csv"
        prefix = "a" * 65533
        saved = (prefix + "表ｱ").encode("cp932") + b"\n"
        path.write_bytes(b"v\n" + saved)
        command(f"COPY enc_asia FROM '{path}' (FORMAT csv, HEADER MATCH, ENCODING 'SJIS')", tag="COPY 1")
        command("SELECT v FROM enc_asia", rows=[[prefix + "表ｱ"]])
        path.unlink()
        command(f"COPY enc_asia TO '{path}' (FORMAT csv, ENCODING 'SJIS')", tag="COPY 1")
        assert path.read_bytes() == saved
    command("BEGIN", ready=b"T")
    command("SAVEPOINT goods", ready=b"T")
    transfer("COPY enc_asia FROM STDIN (ENCODING 'BIG5')", b"ok\n\xa1",
             load=True, error="22021", ready=b"E", extended=True, chunk=1)
    command("ROLLBACK TO goods", ready=b"T")
    command("COMMIT")
    review = wire.review
    if review.server:
        command("BEGIN", ready=b"T")
        transfer("COPY enc_asia FROM STDIN (ENCODING 'UHC')", b"\x81A\n",
                 load=True, ready=b"T", chunk=1)
        review.runner.restart_ours_after_crash(review.server, review.client)
        review.sock = review.server["sock"]
    transfer("COPY enc_asia TO STDOUT (ENCODING 'SJIS')", saved, extended=True)
    command("DROP TABLE enc_asia")


def main():
    review = Review("COPY_ENCODING")
    wire = BinaryCopy(review, "enc_rows")
    command, c = wire.command, review.client

    def transfer(sql, data, *, load=False, extended=False, error=None, ready=b"I",
                 width=1, count=1, binary=False, chunk=31):
        sock = review.sock
        if extended:
            sock.sendall(c.typed(b"P", b"\0" + sql.encode() + bytes(3)) +
                         c.typed(b"B", bytes(8)) + c.typed(b"E", bytes(5)) +
                         (b"" if load else c.typed(b"S", b"")))
            assert c.read_message(sock) == (b"1", b""), sql
            assert c.read_message(sock) == (b"2", b""), sql
        else:
            sock.sendall(c.typed(b"Q", sql.encode() + b"\0"))
        reply = c.read_message(sock)
        fmt = int(binary)
        assert reply == (b"G" if load else b"H",
                         struct.pack("!bh", fmt, width) + struct.pack("!h", fmt) * width), (sql, reply)
        if load:
            sock.sendall(b"".join(c.typed(b"d", data[i:i + chunk]) for i in range(0, len(data), chunk))
                         + c.typed(b"c", b"") + (c.typed(b"S", b"") if extended else b""))
        messages = c.read_until_ready(sock)
        if error:
            assert [k for k, _ in messages] == [b"E", b"Z"], (sql, messages[:3])
            assert state(messages) == error and messages[-1] == (b"Z", ready), (sql, messages)
        else:
            assert messages[-2:] == [(b"C", f"COPY {count}\0".encode()), (b"Z", ready)], (sql, messages[-2:])
            if load:
                assert len(messages) == 2, sql
            else:
                assert messages[-3] == (b"c", b"") and all(k == b"d" for k, _ in messages[:-3]), sql
                result = b"".join(body for _, body in messages[:-3])
                assert result == data, (sql, result[:160], data[:160])
        wire.checks += 1

    try:
        command("CREATE TABLE enc_rows(v text)")
        valid = invalid = 0
        for page, codec in pages():
            # Construct expected Unicode independently of the engine's converter.
            raw = bytearray()
            for byte in range(128, 256):
                try:
                    bytes([byte]).decode(codec)
                    raw.append(byte)
                    valid += 1
                except UnicodeDecodeError:
                    transfer(f"COPY enc_rows FROM STDIN (ENCODING '{page}')",
                             b"first\n" + bytes([byte]) + b"\n", load=True, error="22P05")
                    invalid += 1
            data = bytes(raw) + b"\n"
            transfer(f"COPY enc_rows FROM STDIN (ENCODING '{page}')", data, load=True, chunk=1)
            command("SELECT v FROM enc_rows", rows=[[bytes(raw).decode(codec)]])
            transfer(f"COPY enc_rows TO STDOUT (ENCODING '{page}')", data)
            transfer(f"COPY (SELECT v FROM enc_rows) TO STDOUT (FORMAT csv, ENCODING '{page}')",
                     data, extended=True)
            command("TRUNCATE enc_rows")
        assert (valid, invalid) == (3255, 201)
        command("COPY enc_rows TO STDOUT (ENCODING 'windows')", state="22023")
        command("COPY enc_rows TO STDOUT (ENCODING 'does_not_exist')", state="22023")
        command("COPY enc_rows TO STDOUT (ENCODING 'LATIN1',ENCODING 'UTF8')", state="42601")
        transfer("COPY enc_rows TO STDOUT (ENCODING 'LATIN1',NULL '中')", b"", error="22P05")
        transfer("COPY (SELECT '中'::text) TO STDOUT (ENCODING 'LATIN1')", b"", error="22P05")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1')", b"abc\x00\n", load=True, error="22021")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1')", b"\\xe9\n", load=True, error="22021")
        transfer("COPY enc_rows FROM STDIN (ENCODING 'ISO-8859-1')",
                 b"\xe9\\xc3\\xa9\\t\xe0\r\n", load=True, chunk=1)
        command("SELECT v FROM enc_rows", rows=[["éé\tà"]])
        transfer("COPY enc_rows TO STDOUT (ENCODING 'latin-1')", b"\xe9\xe9\\t\xe0\n")
        command("TRUNCATE enc_rows")
        raw = HEADER + row("東京".encode()) + TRAILER
        transfer("COPY enc_rows FROM STDIN (ENCODING 'LATIN1',FORMAT binary)",
                 raw, load=True, binary=True)
        transfer("COPY enc_rows TO STDOUT (FORMAT binary,ENCODING 'LATIN1')", raw, binary=True)
        command("DROP TABLE enc_rows")
        command('CREATE TABLE enc_rows(id int, "café" text DEFAULT \'défaut\')')
        options = "FORMAT csv, ENCODING 'Windows-1252', NULL 'ø'"
        header = b"id,caf\xe9\n"
        csv = header + b'1,"\x80,\xe9\n""\x97"""\n2,\xf8\n3,"\xf8"\n'
        transfer(f"COPY enc_rows FROM STDIN ({options},HEADER MATCH)", csv, load=True,
                 extended=True, width=2, count=3, chunk=1)
        ordered = '(SELECT * FROM enc_rows ORDER BY id)'
        transfer(f"COPY {ordered} TO STDOUT ({options},HEADER)", csv, width=2, count=3)
        transfer(f"COPY enc_rows FROM STDIN ({options},DEFAULT 'ñ')", b"4,\xf1\n", load=True, width=2)
        command('SELECT "café" FROM enc_rows WHERE id=4', rows=[["défaut"]])
        command("BEGIN", ready=b"T")
        command("SAVEPOINT original", ready=b"T")
        transfer(f"COPY enc_rows FROM STDIN ({options},ON_ERROR ignore)",
                 b"5,valid\n6,\x81\n", load=True, error="22P05", width=2, ready=b"E")
        command("ROLLBACK TO original", ready=b"T")
        command("SELECT COUNT(*) FROM enc_rows", rows=[["4"]], ready=b"T")
        command("COMMIT")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "enc.csv"
            expected = csv + b"4,d\xe9faut\n"
            command(f"COPY {ordered} TO '{path}' ({options},HEADER)", tag="COPY 4")
            assert path.read_bytes() == expected
            command("TRUNCATE enc_rows")
            path.write_bytes(expected + b'5,"' + b'a' * 65536 + b'\x80"\n')
            command(f"COPY enc_rows FROM '{path}' ({options},HEADER MATCH)", tag="COPY 5")
            command('SELECT "café" FROM enc_rows WHERE id=5', rows=[["a" * 65536 + "€"]])
            transfer("COPY (SELECT * FROM enc_rows WHERE id=5) TO STDOUT (FORMAT csv, ENCODING 'WIN1252')",
                     b"5," + b"a" * 65536 + b"\x80\n", width=2)
            transfer("COPY (SELECT * FROM enc_rows WHERE id=5) TO STDOUT (FORMAT binary)",
                     HEADER + row(struct.pack("!i", 5), b"a" * 65536 + "€".encode()) + TRAILER,
                     width=2, binary=True, extended=True)
            command("DELETE FROM enc_rows WHERE id=5")
        if review.server:
            command("BEGIN", ready=b"T")
            transfer(f"COPY enc_rows FROM STDIN ({options})", b"6,\x80\n", load=True, width=2, ready=b"T")
            review.runner.restart_ours_after_crash(review.server, c)
            review.sock = review.server["sock"]
        transfer(f"COPY {ordered} TO STDOUT ({options},HEADER)", expected,
                 width=2, count=4, extended=True)
        command("DROP TABLE enc_rows")
        assert wire.checks == (373 if review.server else 371), wire.checks
        chinese_encodings(wire, transfer)
        assert wire.checks == (451 if review.server else 447), wire.checks
        east_asian_encodings(wire, transfer)
        assert wire.checks == (530 if review.server else 524), wire.checks
        print("COPY_ENCODING", wire.checks, "valid bytes", valid, "unassigned", invalid)
    finally:
        review.close()


if __name__ == "__main__":
    main()
