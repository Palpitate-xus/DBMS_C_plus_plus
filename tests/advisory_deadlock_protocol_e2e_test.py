#!/usr/bin/env python3
"""A cycle of advisory lock holders must fail once, without stranding other waiters."""
from contextlib import ExitStack, closing
import select

from advisory_function_protocol_e2e_test import available, connect_peer, scalar
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def request(wire, key):
    sql = f"SELECT pg_advisory_xact_lock({key})"
    wire.sock.sendall(wire.packet(b"Q", sql.encode() + b"\0"))


def wait_for_cycle(review, group, keys, *, upgrade=False):
    for wire, key in zip(group, keys):
        wire.command("BEGIN", "BEGIN", b"T")
        lock = "pg_advisory_xact_lock_shared" if upgrade else "pg_advisory_xact_lock"
        scalar(wire, f"{lock}({key})", ready=b"T")
        # An owner can reenter, and each holder may appear more than once.
        scalar(wire, f"{lock}({key})", ready=b"T")

    pending = {wire.sock: wire for wire in group}
    for wire, key in zip(group, keys[1:] + keys[:1]):
        request(wire, key)
    victims = 0
    while pending:
        ready, _, _ = select.select(list(pending), [], [], 8)
        assert ready, "lock cycle did not resolve"
        for sock in ready:
            wire = pending.pop(sock)
            messages = review.client.read_until_ready(sock)
            if any(kind == b"E" for kind, _ in messages):
                wire.check("cycle victim", messages, state="40P01", tag=None, ready=b"E")
                victims += 1
                # The failed transaction must release locks *before* ROLLBACK.
                victim = wire
            else:
                wire.check("cycle survivor", messages, rows=[("",)], ready=b"T",
                           fields=[("pg_advisory_xact_lock", 2278)])
                wire.command("COMMIT", "COMMIT")
    assert victims == 1, victims
    victim.command("ROLLBACK", "ROLLBACK")
    for key in keys:
        available(group[0], key, True)


def acyclic_chain(review, group):
    # All requests wait longer than deadlock_timeout. The first transaction
    # is blocked by the second and third, neither of which waits for it.
    first, second, third = group
    for wire in group:
        wire.command("BEGIN", "BEGIN", b"T")
    for wire in second, third:
        scalar(wire, "pg_advisory_xact_lock_shared(91)", ready=b"T")
    scalar(third, "pg_advisory_xact_lock(92)", ready=b"T")
    request(first, 91)
    request(second, 92)
    assert not select.select([first.sock, second.sock], [], [], 0.25)[0]
    third.command("COMMIT", "COMMIT")
    for wire in second, first:
        wire.check("non-cyclic waiter", review.client.read_until_ready(wire.sock),
                   rows=[("",)], ready=b"T", fields=[("pg_advisory_xact_lock", 2278)])
        wire.command("COMMIT", "COMMIT")


def main():
    review = Review("advisory_deadlock")
    try:
        with ExitStack() as stack:
            group = [Wire(review.client, stack.enter_context(closing(connect_peer(review))))
                     for _ in range(3)]
            for wire in group:
                wire.command("SET deadlock_timeout = '60ms'", "SET")
                wire.command("SET lock_timeout = '4s'", "SET")
            wait_for_cycle(review, group[:2], ["81", "82"])
            wait_for_cycle(review, group, ["-3,1", "83", "-3,2"])
            # Two shared owners promoting the same key can be diagnosed
            # immediately, even when lock_timeout expires before the timer.
            for wire in group[:2]:
                wire.command("SET deadlock_timeout = '3s'", "SET")
                wire.command("SET lock_timeout = '1500ms'", "SET")
            wait_for_cycle(review, group[:2], ["84", "84"], upgrade=True)
            for wire in group[:2]:
                wire.command("SET deadlock_timeout = '60ms'", "SET")
                wire.command("SET lock_timeout = '4s'", "SET")
            acyclic_chain(review, group)
        print("advisory deadlock checks passed")
    finally:
        review.close()


if __name__ == "__main__":
    main()
