#!/usr/bin/env python
"""Runnable demonstration of pexpect's send-audit feature.

The send audit answers "which bytes really reached the transport?".  The
normal send log records the whole command, while the audit sink receives
only the prefix a transport write actually accepted, delivered in send order
by ``flush_send_audit()``.

This script drives three scenarios with no external commands beyond the
Python interpreter and the standard-library fixture
``tests/audit_fixture.py``:

1. a real PTY ``pexpect.spawn`` talking to the ``interactive`` fixture:
   ``sendline`` returns the accepted byte count and the sink receives
   exactly the encoded line (body plus newline as one send);
2. a real ``SocketSpawn`` over a ``socket.socketpair`` with a sink that
   acknowledges only a prefix per flush, showing continuation from the
   remainder and the ``max_pending`` credit rejection
   (``BlockingIOError``);
3. an in-memory socket double that short-writes inside a multi-byte
   character, showing that only the accepted prefix is audited and the
   tail is not retried.

Run from the repository root with pexpect's dependencies available::

    python examples/send_audit_demo.py

The script exits non-zero if any invariant fails.
"""

from __future__ import print_function

import io
import os
import socket
import sys
import threading
import time

# Allow running straight from a checkout without installing pexpect.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import pexpect  # noqa: E402
from pexpect.socket_pexpect import SocketSpawn  # noqa: E402

FIXTURE = os.path.join(REPO_ROOT, 'tests', 'audit_fixture.py')
LINESEP = os.linesep.encode('ascii')


def section(title):
    print('\n=== %s ===' % title)


def wait_for(condition, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class ListSink(object):
    """Collects batches; acknowledgement behaviour is configurable."""

    def __init__(self, ack='all', prefix=0):
        self.batches = []
        self.ack_mode = ack          # 'all', 'none' or 'prefix'
        self.prefix = prefix         # returned count in 'prefix' mode

    def __call__(self, data):
        self.batches.append(bytes(data))
        if self.ack_mode == 'all':
            return len(data)
        if self.ack_mode == 'none':
            return 0
        return min(self.prefix, len(data))


def demo_pty_real_child():
    section('1. PTY spawn with the interactive fixture')
    # The ordinary send log keeps recording the whole command; the audit
    # sink below records only the bytes the PTY write accepted.
    send_log = io.BytesIO()
    child = pexpect.spawn(sys.executable, [FIXTURE, 'interactive'],
                         timeout=5, logfile=send_log)
    child.delaybeforesend = None
    sink = ListSink()
    child.enable_send_audit(sink, max_pending=4096)
    try:
        child.expect_exact('AUDIT-PROMPT>', timeout=5)
        line = 'alice'
        expected = line.encode('ascii') + LINESEP
        returned = child.sendline(line)
        print('sendline(%r) returned %d transport bytes; expected %d'
              % (line, returned, len(expected)))
        assert returned == len(expected)
        child.expect_exact('AUDIT-ECHO:' + line, timeout=5)
        child.expect_exact('AUDIT-DONE', timeout=5)
        child.expect(pexpect.EOF, timeout=5)
        acknowledged = child.flush_send_audit()
        print('flush acknowledged %d byte(s); sink batches: %r'
              % (acknowledged, sink.batches))
        assert acknowledged == len(expected)
        assert sink.batches == [expected]
        assert expected in send_log.getvalue()
    finally:
        child.close()
    print('OK: the audit recorded exactly the bytes written to the PTY')


def demo_socket_prefix_and_quota():
    section('2. SocketSpawn: prefix acknowledgements and pending credit')
    parent, peer = socket.socketpair()
    received = bytearray()

    def peer_echo():
        try:
            while True:
                chunk = peer.recv(4096)
                if not chunk:
                    break
                received.extend(chunk)
                peer.sendall(chunk)
        except OSError:
            pass

    reader = threading.Thread(target=peer_echo, daemon=True)
    reader.start()

    sink = ListSink(ack='prefix', prefix=4)
    spawn = SocketSpawn(parent)
    spawn.enable_send_audit(sink, max_pending=10)
    try:
        # Ten bytes in one send, exactly filling the credit; the sink
        # acknowledges only a four-byte prefix on the first flush.
        n = spawn.send(b'0123456789')
        assert n == 10
        first = spawn.flush_send_audit()
        print('first flush acked %d of batch %r' % (first, sink.batches[0]))
        assert first == 4
        assert sink.batches[0] == b'0123456789'

        # Six bytes remain unacknowledged.  A further 5-byte send would
        # need 6 + 5 = 11 credit bytes, so it is rejected before writing.
        try:
            spawn.send(b'ABCDE')
        except BlockingIOError as exc:
            print('quota rejection as designed: %s' % exc)
        else:
            raise AssertionError('expected BlockingIOError')

        # The rejected payload never reached the peer.
        assert wait_for(lambda: bytes(received) == b'0123456789')
        assert bytes(received) == b'0123456789'

        # Let the sink acknowledge everything from now on; the remainder of
        # the first batch is delivered next, credit is released, and the
        # previously rejected send can go through.
        sink.ack_mode = 'all'
        second = spawn.flush_send_audit()
        print('second flush acked %d; batch: %r' % (second, sink.batches[1]))
        assert second == 6
        assert sink.batches[1] == b'456789'
        assert spawn.send(b'ABCDE') == 5
        assert spawn.flush_send_audit() == 5
        assert sink.batches[-1] == b'ABCDE'
        assert wait_for(lambda: bytes(received) == b'0123456789ABCDE')
        assert bytes(received) == b'0123456789ABCDE'
    finally:
        spawn.close()
        peer.close()
        reader.join(2)
    print('OK: prefix continuation, BlockingIOError and credit release')


class ShortWriteSocket(object):
    """Socket double that accepts only ``short`` bytes of each send."""

    def __init__(self, short):
        self.short = short
        self.chunks = []
        self.accepted = bytearray()

    def fileno(self):
        return -1

    def send(self, data):
        payload = bytes(data)
        self.chunks.append(payload)
        n = min(self.short, len(payload))
        self.accepted.extend(payload[:n])
        return n

    def close(self):
        pass

    def shutdown(self, how):
        pass

    def settimeout(self, value):
        pass

    def gettimeout(self):
        return None


def demo_short_write_multibyte():
    section('3. Short write splitting a multibyte character')
    fake = ShortWriteSocket(short=1)
    sink = ListSink()
    spawn = SocketSpawn(fake, encoding='utf-8')
    spawn.enable_send_audit(sink, max_pending=1024)
    # 'e-acute' is two UTF-8 bytes; the transport accepts only the lead.
    returned = spawn.send(u'\xe9')
    acknowledged = spawn.flush_send_audit()
    print('send returned %d; transport payload was %r; accepted %r; '
          'audit batch %r'
          % (returned, fake.chunks[0], bytes(fake.accepted),
             sink.batches[0]))
    assert returned == 1
    assert fake.chunks == [b'\xc3\xa9']   # the full encoded payload...
    assert bytes(fake.accepted) == b'\xc3'  # ...only the lead was written
    assert len(fake.chunks) == 1            # the tail was not retried
    assert acknowledged == 1
    assert sink.batches == [b'\xc3']
    print('OK: the audit records the actual prefix, even mid-character')


def main():
    if not os.path.exists(FIXTURE):
        print('fixture not found at %s; run this demo from a pexpect '
              'checkout' % FIXTURE, file=sys.stderr)
        return 2
    demo_pty_real_child()
    demo_socket_prefix_and_quota()
    demo_short_write_multibyte()
    print('\nAll send-audit demos completed successfully.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
