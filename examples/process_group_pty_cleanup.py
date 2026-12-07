#!/usr/bin/env python
"""Runnable demonstration of ``own_process_group`` for ``pexpect.spawn``.

It reproduces the local-check problem -- the command exits while a
same-group worker descendant still holds the pseudo-terminal -- and shows
the supported cleanup flow:

1. read a worker's late output after the direct child has been waited on;
2. use ``terminate_group()`` to SIGKILL every surviving group member and
   then drain the pty to EOF;
3. let ``spawn.close()`` perform the same group cleanup plus terminal
   close (the context-manager path);
4. show the startup ``ValueError`` validation.

Only the Python standard library, ``pexpect`` and ``ptyprocess`` are
needed. Run from a checkout with pexpect's dependency available::

    PYTHONPATH=.deps/lib python examples/process_group_pty_cleanup.py

The script exits non-zero if any invariant fails.
"""

from __future__ import print_function

import os
import sys
import time

# Allow running straight from a checkout without installing pexpect.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import pexpect  # noqa: E402


def section(title):
    print('\n=== %s ===' % title)


def live_group_pids(pgid):
    """Best-effort list of non-zombie pids currently in *pgid* (Linux)."""
    pids = []
    for name in os.listdir('/proc'):
        if not name.isdigit():
            continue
        stat_path = '/proc/%s/stat' % name
        try:
            with open(stat_path, 'rb') as fh:
                data = fh.read()
            fields = data[data.rfind(b')') + 2:].split()
            state, pgrp = fields[0], int(fields[2])
        except OSError:
            continue
        if pgrp == pgid and state != b'Z':
            pids.append(int(name))
    return pids


def wait_group_empty(pgid, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not live_group_pids(pgid):
            return True
        time.sleep(0.05)
    return False


def main():
    if not sys.platform.startswith('linux'):
        print('This demonstration requires Linux.')
        return 0

    # ------------------------------------------------------------------
    # 1. The direct command exits, but a same-group worker keeps the pty
    #    and writes its result later. The worker ignores SIGHUP so it
    #    survives the controlling-terminal teardown when the session
    #    leader (the bash running the command) exits.
    # ------------------------------------------------------------------
    section('1. Late descendant output after wait()')
    script = (
        "trap '' HUP; "
        "echo CHECK_STARTED; "
        "(sleep 0.6; echo WORKER_RESULT) & "
        "echo COMMAND_DONE; "
        "exit 0"
    )
    child = pexpect.spawn('/bin/bash', ['-c', script],
                          own_process_group=True, timeout=15)
    try:
        child.expect(b'CHECK_STARTED')
        child.expect(b'COMMAND_DONE')
        rc = child.wait()
        assert rc == 0, rc
        assert not child.isalive(), 'the direct child must be reaped'
        assert live_group_pids(child.pid), 'the worker should still be alive'
        print('direct child waited (rc=%s); group members: %s'
              % (rc, live_group_pids(child.pid)))

        # With own_process_group=True the dead direct child no longer
        # forces an early EOF: the open pty still delivers worker output.
        child.expect(b'WORKER_RESULT', timeout=15)
        print('read late worker output:', child.after)

        # The worker exits right after printing, so the channel reaches
        # EOF and expect(EOF) returns its index with all pending bytes in
        # before.
        index = child.expect(pexpect.EOF, timeout=15)
        assert index == 0
        print('reached EOF; trailing unmatched bytes in before: %r'
              % child.before)
    finally:
        child.close()  # enabled close() kills the group (idempotent) + pty
    assert wait_group_empty(child.pid)
    print('group %d fully cleaned up by close()' % child.pid)

    # ------------------------------------------------------------------
    # 2. A worker keeps the terminal open indefinitely. While the channel
    #    is open and silent the ordinary timeout rules apply; then
    #    terminate_group() SIGKILLs the whole group and EOF can be read.
    # ------------------------------------------------------------------
    section('2. terminate_group() cleanup and draining to EOF')
    holder_script = "trap '' HUP; echo HOLDER_READY; (sleep 30) & exit 0"
    child = pexpect.spawn('/bin/bash', ['-c', holder_script],
                          own_process_group=True, timeout=5)
    try:
        child.expect(b'HOLDER_READY')
        child.wait()
        assert live_group_pids(child.pid)

        started = time.time()
        try:
            child.expect(b'NOT_THERE', timeout=1)
            raise AssertionError('expected a TIMEOUT while the pty is open')
        except pexpect.TIMEOUT:
            elapsed = time.time() - started
            assert 0.9 <= elapsed < 3, elapsed
            print('no data for 1s -> TIMEOUT after %.2fs (original rules)'
                  % elapsed)

        result = child.terminate_group()
        assert result is None, result
        print('terminate_group() returned None; group signalled with SIGKILL')

        index = child.expect([pexpect.EOF], timeout=15)
        assert index == 0
        print('channel closed after group kill; EOF drained, before=%r'
              % child.before)
    finally:
        child.close()
    assert wait_group_empty(child.pid)
    print('group %d has no live members' % child.pid)

    # ------------------------------------------------------------------
    # 3. Context manager + close(force=False) contract.
    # ------------------------------------------------------------------
    section('3. Context manager and close(force=False) validation')
    with pexpect.spawn('/bin/bash', ['-c', 'echo CM_OK; sleep 30'],
                       own_process_group=True, timeout=5) as child:
        child.expect(b'CM_OK')
        assert child.terminate_group() is None
        try:
            child.close(force=False)
            raise AssertionError('close(force=False) must raise ValueError')
        except ValueError as exc:
            print('close(force=False) -> ValueError:', str(exc)[:70], '...')
    # __exit__ called close() with the default force=True.
    assert wait_group_empty(child.pid)
    print('context-manager exit cleaned the group and closed the terminal')

    # ------------------------------------------------------------------
    # 4. Startup validation happens before any child is started.
    # ------------------------------------------------------------------
    section('4. Constructor validation')
    for label, kwargs in (
        ('non-bool switch', {'own_process_group': 1}),
        ('preexec_fn conflict',
         {'own_process_group': True, 'preexec_fn': lambda: None}),
    ):
        try:
            pexpect.spawn('/bin/true', **kwargs)
            raise AssertionError('%s must raise ValueError' % label)
        except ValueError as exc:
            print('%s -> ValueError: %s' % (label, str(exc)[:80]))

    print('\nAll terminal (pty) process-group checks passed.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
