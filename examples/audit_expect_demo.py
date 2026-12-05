#!/usr/bin/env python
"""Runnable demonstration of pexpect's expect-audit features.

It drives the repository subprocess fixture ``tests/audit_fixture.py``
(no external commands beyond the Python interpreter) and shows:

1. a ``private=True`` wait whose secret output never reaches the log;
2. an audit transaction that probes a dead branch and is rolled back,
   after which the output is matched again and the private judgment
   still holds;
3. a committed transaction whose held public logs are delivered.

Run from the repository root with pexpect's dependency available::

    python examples/audit_expect_demo.py

The script exits non-zero if any invariant fails.
"""

from __future__ import print_function

import io
import os
import sys

# Allow running straight from a checkout without installing pexpect.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import pexpect  # noqa: E402

FIXTURE = os.path.join(REPO_ROOT, 'tests', 'audit_fixture.py')
SECRET = 'S3CR3T-PASSWORD-7f3a'
BRANCH_SECRET = 'SECRET-BRANCH'
GOOD_MARK = 'GOOD-MARK'


def section(title):
    print('\n=== %s ===' % title)


def demo_private_wait():
    section('1. Private wait keeps the secret out of the audit log')
    audit_log = io.BytesIO()
    child = pexpect.spawn(
        sys.executable, [FIXTURE, 'script'],
        audit_expect=True, logfile=audit_log, timeout=5)
    try:
        child.expect_exact('SCRIPT-START')
        child.expect_exact('PUBLIC-LINE-ONE')
        # This wait's consumed output (the secret line and its prefix) is
        # never written to audit_log.
        idx = child.expect_exact(SECRET, private=True)
        print('private expect returned index', idx,
              '| matched:', child.after)
        child.expect_exact('PUBLIC-LINE-TWO')
        child.expect_exact('SCRIPT-END')
        child.expect(pexpect.EOF)
    finally:
        child.close()

    recorded = audit_log.getvalue()
    print('audit log:\n' + recorded.decode('ascii', 'replace'))
    assert SECRET.encode() not in recorded, 'secret leaked into the log'
    assert b'PUBLIC-LINE-TWO' in recorded
    print('OK: the secret is absent; public output was logged once in order')


def demo_rollback_probe():
    section('2. Transaction probe of a dead branch, then rollback and retry')
    audit_log = io.BytesIO()
    child = pexpect.spawn(
        sys.executable, [FIXTURE, 'branch'],
        audit_expect=True, logfile=audit_log, timeout=5)
    try:
        # Baseline interaction before the probe.
        child.expect_exact('READY')

        tx = child.begin_expect_audit()
        print('transaction started:', tx)
        child.expect_exact(BRANCH_SECRET, private=True)
        print('probe matched the secret branch marker:', child.after)
        try:
            child.expect_exact('NON-EXISTENT-BRANCH-MARK', timeout=2)
        except (pexpect.TIMEOUT, pexpect.EOF) as exc:
            print('probe branch is dead (%s); rolling back' %
                  type(exc).__name__)
        tx.rollback()
        print('rollback returned None; child.after restored to:', child.after)

        # The probe output is matchable again in order; the secret stays
        # suppressed because it was judged private during the probe.
        child.expect_exact(BRANCH_SECRET)
        child.expect_exact(GOOD_MARK)
        child.expect(pexpect.EOF)
    finally:
        child.close()

    recorded = audit_log.getvalue()
    print('audit log after retry:\n' + recorded.decode('ascii', 'replace'))
    assert BRANCH_SECRET.encode() not in recorded
    assert GOOD_MARK.encode() in recorded
    print('OK: probe logs discarded, position restored, private memory kept')


def demo_commit_probe():
    section('3. Committed transaction delivers held logs and keeps progress')
    audit_log = io.BytesIO()
    child = pexpect.spawn(
        sys.executable, [FIXTURE, 'branch'],
        audit_expect=True, logfile=audit_log, timeout=5)
    try:
        tx = child.begin_expect_audit()
        child.expect_exact('READY')
        child.expect_exact('BRANCH-START')
        print('inside tx, log bytes before commit:', audit_log.getvalue())
        tx.commit()
        print('after commit, log bytes:', audit_log.getvalue())
        # Progress is kept: the next marker is still waiting.
        child.expect_exact(BRANCH_SECRET, private=True)
        child.expect_exact(GOOD_MARK)
        child.expect(pexpect.EOF)
    finally:
        child.close()

    recorded = audit_log.getvalue()
    assert b'READY' in recorded and b'BRANCH-START' in recorded
    assert BRANCH_SECRET.encode() not in recorded
    assert GOOD_MARK.encode() in recorded
    print('OK: held public logs delivered in order; committed progress kept')


def main():
    if not os.path.exists(FIXTURE):
        print('fixture not found at %s; run this demo from a pexpect checkout'
              % FIXTURE, file=sys.stderr)
        return 2
    demo_private_wait()
    demo_rollback_probe()
    demo_commit_probe()
    print('\nAll audit-expect demos completed successfully.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
