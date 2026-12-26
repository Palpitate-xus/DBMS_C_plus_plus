#!/usr/bin/env python3
"""Check Parse, Bind and Execute separately against PostgreSQL 18.6."""
import json
import subprocess
import sys
from pathlib import Path


def main():
    compat = Path(__file__).resolve().parent / 'compat'
    expected = json.loads((compat / 'bind_planning_phase_pg18_expected.json').read_text())
    assert expected['referenceVersion'] == '18.6'
    assert len(expected['observations']) == expected['observedControls'] == 15
    output = subprocess.run(
        [sys.executable, '-B', str(compat / 'bind_planning_phase_observer.py'), *sys.argv[1:]],
        check=True, text=True, stdout=subprocess.PIPE,
    ).stdout.splitlines()
    observations = [json.loads(line.split(' ', 1)[1]) for line in output
                    if line.startswith('BIND_PHASE_OBSERVATION ')]
    assert len(observations) == len(expected['observations']), len(observations)
    for observed, reference in zip(observations, expected['observations']):
        # This includes nextval() checks before and after Bind, the optional
        # Execute and the failed transaction state on a planning error.
        assert observed == reference, (reference['label'], observed, reference)
    print('All 15 prepared statement phase checks passed.')


if __name__ == '__main__':
    main()
