#!/usr/bin/env python
"""Runnable demonstration of ``own_process_group`` for ``PopenSpawn``.

The pipe backend has no controlling terminal: a command that exits while
background workers keep the stdout pipe open is the classic "EOF never
arrives" case. This script shows the supported flow:

1. read a worker's late output after ``wait()`` on the direct command;
2. observe that ``expect(pexpect.EOF)`` times out while a worker holds
   the pipe open, then call ``terminate_group()`` and drain the remaining
   output to EOF (``before`` keeps every unmatched byte);
3. show the constructor validation shared with ``pexpect.spawn``.

Run from a checkout with pexpect's dependency available::

    PYTHONPATH=.deps/lib python examples/process_group_pipe_cleanup.py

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
from pexpect.popen_spawn import PopenSpawn  # noqa: E402


def section(title):
    print('\n=== %s ===' % title)


def live_group_pids(pgid):
    pids = []
    for name in os.listdir('/proc'):
        if not name.isdigit():
            continue
        try:
            with open('/proc/%s/stat' % name, 'rb') as fh:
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
    # 1. The direct command exits; a background worker inherits the pipe
    #    write end and emits its result later. No SIGHUP is involved on a
    #    pipe, so the worker survives naturally.
    # ------------------------------------------------------------------
    section('1. Late worker output after PopenSpawn.wait()')
    script = (
        "echo PIPE_STARTED; "
        "(sleep 0.6; echo PIPE_WORKER_RESULT) & "
        "exit 0"
    )
    child = PopenSpawn(['/bin/bash', '-c', script],
                       own_process_group=True, timeout=15)
    try:
        child.expect(b'PIPE_STARTED')
        status = child.wait()
        assert status == 0, status
        assert child.exitstatus == 0 and child.signalstatus is None
        assert live_group_pids(child.pid), 'worker should still be running'
        print('direct command waited; raw wait status=%r; group members=%s'
              % (status, live_group_pids(child.pid)))

        child.expect(b'PIPE_WORKER_RESULT', timeout=15)
        print('read late worker line:', child.after)

        index = child.expect(pexpect.EOF, timeout=15)
        assert index == 0
        print('pipe reached EOF after the worker exited')
    finally:
        child.terminate_group()
    assert wait_group_empty(child.pid)

    # ------------------------------------------------------------------
    # 2. A worker keeps the pipe open indefinitely. expect(EOF) would
    #    block to the timeout; terminate_group() kills the group, the
    #    reader thread sees pipe EOF, and remaining output is drained.
    # ------------------------------------------------------------------
    section('2. terminate_group() unblocks the pipe and drains output')
    script = (
        "echo LINE_ONE; echo LINE_TWO; "
        "(sleep 30) & "
        "exit 0"
    )
    child = PopenSpawn(['/bin/bash', '-c', script],
                       own_process_group=True, timeout=5)
    try:
        child.expect(b'LINE_ONE')
        child.wait()
        time.sleep(0.2)  # let the reader thread queue the second line
        assert live_group_pids(child.pid)

        started = time.time()
        try:
            child.expect(pexpect.EOF, timeout=1)
            raise AssertionError('EOF must not arrive while the worker holds '
                                 'the pipe')
        except pexpect.TIMEOUT:
            elapsed = time.time() - started
            assert 0.9 <= elapsed < 3, elapsed
            print('expect(EOF) timed out after %.2fs while pipe was open'
                  % elapsed)

        assert child.terminate_group() is None
        print('terminate_group() -> None; SIGKILL sent to group %d'
              % child.pid)

        index = child.expect(pexpect.EOF, timeout=15)
        assert index == 0
        assert b'LINE_TWO' in child.before, child.before
        print('drained to EOF; unmatched before contains LINE_TWO: %r'
              % child.before)

        # wait() above returned the direct bash command's own status: it
        # exited 0 after backgrounding the holder. The SIGKILLed process
        # was a group descendant -- wait() and terminate_group() track
        # different scopes, as designed.
        assert child.wait() == 0
        assert child.exitstatus == 0 and child.signalstatus is None
        print('direct command wait status=0 (wait() tracks only the direct '
              'child; the descendant holder was reaped by the group kill)')
    finally:
        child.terminate_group()
    assert wait_group_empty(child.pid)
    print('group %d has no live members and the pipe reader reached EOF'
          % child.pid)

    # ------------------------------------------------------------------
    # 3. Validation is shared with pexpect.spawn and runs pre-startup.
    # ------------------------------------------------------------------
    section('3. Constructor validation')
    validation_cases = (
        ('non-bool switch', '/bin/true', {'own_process_group': 1}),
        ('preexec_fn conflict', ['/bin/true'],
         {'own_process_group': True, 'preexec_fn': lambda: None}),
    )
    for label, cmd, kwargs in validation_cases:
        try:
            PopenSpawn(cmd, **kwargs)
            raise AssertionError('%s must raise ValueError' % label)
        except ValueError as exc:
            print('%s -> ValueError: %s' % (label, str(exc)[:80]))

    print('\nAll pipe (PopenSpawn) process-group checks passed.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
