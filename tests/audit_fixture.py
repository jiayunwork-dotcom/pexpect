#!/usr/bin/env python
'''Subprocess fixture for the pexpect expect-audit / private-wait tests.

This script is driven by a mode argument so the test suite can script exact
child output (markers, secrets, delays and EOF) without relying on shell
utilities. It uses only the Python standard library and is safe to run both
in bytes mode (the default for ``pexpect.spawn``) and in unicode mode
(``encoding='utf-8'``): all output is ASCII.

Modes:

``script`` (default)
    Prints an ordered sequence of public lines and one private-looking
    secret line, with small delays between lines, then exits (EOF).

``branch``
    Prints ``READY`` first (so a test can take a baseline expect before
    opening an audit transaction), then the lines used by the probe
    commit/rollback scenarios, then exits.

``timeout``
    Prints ``PENDING-BEFORE-TIMEOUT`` immediately, then sleeps for
    ``AUDIT_FIXTURE_HOLD`` seconds (default 5) before printing
    ``PENDING-AFTER-TIMEOUT`` and exiting. Used to exercise timeout
    non-consumption and private-timeout suppression.

``eof``
    Prints ``SECRET-AT-EOF`` and exits at once, so the reader sees data
    followed by EOF.

``interactive``
    Prints ``AUDIT-PROMPT>`` (no newline), reads one line from stdin,
    prints ``AUDIT-ECHO:<line>`` followed by ``AUDIT-DONE`` and exits.

``chunked``
    Prints ``CHUNK-00`` .. ``CHUNK-07`` with a short delay between each so
    reads tend to arrive as separate chunks (ordering tests).
'''

from __future__ import print_function

import os
import sys
import time

# Distinctive strings used by the tests; never change them casually, the
# tests assert that these exact tokens do or do not reach the logs.
SECRET_TOKEN = 'S3CR3T-PASSWORD-7f3a'
BRANCH_SECRET = 'SECRET-BRANCH'
PUBLIC_MARK = 'GOOD-MARK'

STEP_DELAY = float(os.environ.get('AUDIT_FIXTURE_STEP', '0.05'))
HOLD_DELAY = float(os.environ.get('AUDIT_FIXTURE_HOLD', '5'))


def emit(line=''):
    print(line)
    sys.stdout.flush()


def pause():
    if STEP_DELAY:
        time.sleep(STEP_DELAY)


def mode_script():
    emit('SCRIPT-START')
    pause()
    emit('PUBLIC-LINE-ONE')
    pause()
    emit('SECRET-LINE: ' + SECRET_TOKEN)
    pause()
    emit('PUBLIC-LINE-TWO')
    pause()
    emit('SCRIPT-END')


def mode_branch():
    # Baseline line consumed before begin_expect_audit().
    emit('READY')
    pause()
    emit('BRANCH-START')
    pause()
    emit(BRANCH_SECRET)
    pause()
    emit(PUBLIC_MARK)
    pause()
    emit('BRANCH-TAIL')


def mode_timeout():
    emit('PENDING-BEFORE-TIMEOUT')
    sys.stdout.flush()
    time.sleep(HOLD_DELAY)
    emit('PENDING-AFTER-TIMEOUT')


def mode_eof():
    emit('SECRET-AT-EOF: ' + SECRET_TOKEN)


def mode_interactive():
    sys.stdout.write('AUDIT-PROMPT> ')
    sys.stdout.flush()
    line = sys.stdin.readline()
    if line.endswith('\n'):
        line = line[:-1]
    emit('AUDIT-ECHO:' + line)
    emit('AUDIT-DONE')


def mode_chunked():
    for n in range(8):
        emit('CHUNK-%02d' % n)
        time.sleep(STEP_DELAY)


MODES = {
    'script': mode_script,
    'branch': mode_branch,
    'timeout': mode_timeout,
    'eof': mode_eof,
    'interactive': mode_interactive,
    'chunked': mode_chunked,
}


def main(argv):
    mode = argv[1] if len(argv) > 1 else 'script'
    handler = MODES.get(mode)
    if handler is None:
        sys.stderr.write('unknown audit fixture mode: %r\n' % mode)
        return 2
    handler()
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
