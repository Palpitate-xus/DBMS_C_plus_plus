#!/usr/bin/env python3
"""Validate user savepoint errors and recovery over the PostgreSQL wire."""
from compat.numeric_type_review import Review
from session_setting_functions_protocol_e2e_test import Wire


def main():
    review = Review('portal_savepoint_errors')
    w = Wire(review.client, review.sock)
    checks = 0

    def expect(packet, kinds, state, ready, message=None):
        nonlocal checks
        frames = w.exchange(packet if packet[0:1] == b'Q' else packet + w.packet(b'S'))
        assert b''.join(k for k, _ in frames) == kinds, frames
        assert frames[-1] == (b'Z', ready), frames
        errors = [review.client.diagnostic_fields(data) for k, data in frames if k == b'E']
        assert [error[b'C'] for error in errors] == [state], frames
        if message is not None:
            assert errors[0][b'M'] == message, frames
        if b'D' in kinds:
            assert review.client.data_row_values(frames) == [[b'1']], frames
            assert [data for k, data in frames if k == b'C'] == [b'SELECT 1\0'], frames
        checks += 1

    def simple(sql):
        return w.packet(b'Q', sql.encode() + b'\0')

    def extended(sql):
        return w.parse(sql) + w.bind() + w.execute()

    try:
        for sql, command in (('SAVEPOINT p', b'SAVEPOINT'),
                             ('RELEASE p', b'RELEASE SAVEPOINT'),
                             ('ROLLBACK TO p', b'ROLLBACK TO SAVEPOINT')):
            message = command + b' can only be used in transaction blocks'
            expect(simple(sql), b'EZ', b'25P01', b'I', message)
            expect(extended(sql), b'12EZ', b'25P01', b'I', message)
            # Planning and executing a SELECT both acquire a physical
            # transaction, but neither opens an explicit SQL block.
            expect(w.parse('SELECT 1') + extended(sql), b'112EZ', b'25P01', b'I', message)
            expect(extended('SELECT 1') + extended(sql), b'12DC12EZ', b'25P01', b'I', message)

        # Unquoted names fold to lower case. Quoted names keep their case.
        w.command('BEGIN', 'BEGIN', b'T')
        w.command('SAVEPOINT First', 'SAVEPOINT', b'T')
        w.command('ROLLBACK TO first', 'ROLLBACK', b'T')
        w.command('RELEASE "first"', 'RELEASE', b'T')
        w.command('SAVEPOINT "First"', 'SAVEPOINT', b'T')
        expect(extended('ROLLBACK TO First'), b'12EZ', b'3B001', b'E',
               b'savepoint "first" does not exist')
        w.command('ROLLBACK TO "First"', 'ROLLBACK', b'T')
        w.command('ROLLBACK', 'ROLLBACK', b'I')

        for run, kinds in ((simple, b'EZ'), (extended, b'12EZ')):
            for sql in ('RELEASE SAVEPOINT "no such"', 'ROLLBACK TO SAVEPOINT "no such"'):
                w.command('BEGIN', 'BEGIN', b'T')
                w.command('SAVEPOINT ok', 'SAVEPOINT', b'T')
                expect(run(sql), kinds, b'3B001', b'E', b'savepoint "no such" does not exist')
                expect(simple('SAVEPOINT q'), b'EZ', b'25P02', b'E')
                expect(simple('RELEASE ok'), b'EZ', b'25P02', b'E')
                expect(run('ROLLBACK TO gone'), kinds, b'3B001', b'E')
                w.command('ROLLBACK TO ok', 'ROLLBACK', b'T')
                w.command('RELEASE ok', 'RELEASE', b'T')
                expect(run('ROLLBACK TO ok'), kinds, b'3B001', b'E')
                # Automatic physical abort must not hide the failed SQL block.
                expect(run('ROLLBACK TO gone'), kinds, b'3B001', b'E')
                w.command('ROLLBACK', 'ROLLBACK', b'I')
    finally:
        review.close()
    print(f'Portal savepoint error checks passed ({checks} failed exchanges).')


if __name__ == '__main__':
    main()
