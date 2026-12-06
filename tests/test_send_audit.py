#!/usr/bin/env python
'''Tests for the opt-in send audit (``enable_send_audit`` /
``flush_send_audit``) on ``pexpect.spawn``, ``PopenSpawn`` and
``SocketSpawn``.

The send audit answers "which bytes really reached the transport?": the
regular send logs keep recording the whole command string, while the audit
sink only receives the prefix a transport write actually accepted.

Covers:

* strict validation of ``sink`` (callable -> TypeError) and
  ``max_pending`` (positive int, bool rejected -> ValueError), the
  one-enable-per-instance RuntimeError and flush-before-enable;
* delivery of actual write prefixes in send order, one sink batch per
  flush, exact-once confirmation and prefix-only acknowledgements with
  continuation from the remainder (including a prefix splitting a send);
* sink exceptions propagating unchanged and acknowledging nothing;
* the single-flush guard (concurrent/re-entrant flush -> RuntimeError) and
  sends still proceeding while the sink is blocked (new bytes wait for the
  next flush);
* the ``max_pending`` credit bound against unacknowledged bytes plus an
  in-flight payload, ``BlockingIOError`` before any transport call, credit
  release after confirmation, and thread concurrency (no over-commit, no
  byte interleaving);
* short writes (including a prefix ending inside a multibyte character),
  no automatic retry of the remainder, ``sendline`` body+newline as one
  send in bytes/text modes, and unchanged propagation of transport errors
  with earlier written records preserved;
* real transports: the repository ``audit_fixture.py`` interactive mode
  driven through ``pexpect.spawn`` (pty) and ``PopenSpawn`` (pipe), and a
  real ``socket.socketpair`` with an echoing peer;
* existing send logs and the control-character-only send path
  (``sendcontrol``) keeping their original behavior while the audit is on.
'''

import contextlib
import io
import os
import socket
import sys
import threading
import unittest

import pexpect
from pexpect.socket_pexpect import SocketSpawn
from pexpect.popen_spawn import PopenSpawn

from . import PexpectTestCase

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                       'audit_fixture.py')
GETCH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'getch.py')
# All three transports use os.linesep encoded as ASCII in bytes mode; on
# the Linux CI/container this is b'\\n'.
LINESEP = os.linesep.encode('ascii')


# ----------------------------------------------------------------------
# Test doubles
# ----------------------------------------------------------------------

class RecordingSink(object):
    """Sink that records every batch and acknowledges the whole batch."""

    def __init__(self, acknowledge_all=True):
        self.batches = []
        self.calls = 0
        self._acknowledge_all = acknowledge_all

    def __call__(self, data):
        self.calls += 1
        self.batches.append(bytes(data))
        if self._acknowledge_all:
            return len(data)
        return 0


class PrefixSink(object):
    """Sink whose first calls acknowledge a scripted prefix length.

    Once the script is exhausted every call acknowledges the whole batch.
    """

    def __init__(self, acks=()):
        self.acks = list(acks)
        self.batches = []
        self.calls = 0

    def __call__(self, data):
        self.calls += 1
        self.batches.append(bytes(data))
        if self.acks:
            return max(0, min(self.acks.pop(0), len(data)))
        return len(data)


class RaisingSink(object):
    """Sink that raises a fixed exception for the first ``fail_times``
    callbacks and then acknowledges everything."""

    def __init__(self, exc=None, fail_times=1):
        self.exc = exc if exc is not None else RuntimeError('sink failed')
        self.fail_times = fail_times
        self.calls = 0
        self.batches = []

    def __call__(self, data):
        self.calls += 1
        self.batches.append(bytes(data))
        if self.calls <= self.fail_times:
            raise self.exc
        return len(data)


class BlockingSink(object):
    """Sink that blocks inside its callback until ``release`` is set."""

    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.batches = []
        self.calls = 0

    def __call__(self, data):
        self.calls += 1
        self.batches.append(bytes(data))
        self.entered.set()
        # Generous bound so a deadlocked test fails instead of hanging the
        # whole suite; tests always set release in their cleanup.
        self.release.wait(15)
        return len(data)


class FakeSocket(object):
    """In-memory socket transport with configurable write behavior.

    ``chunks`` records every full payload handed to ``send`` (the audit
    layer calls the transport once per send); ``accepted`` records the
    prefixes the fake reports as written.
    """

    def __init__(self, short=None, raise_exc=None):
        self.chunks = []
        self.accepted = bytearray()
        self.calls = 0
        self.short = short
        self.raise_exc = raise_exc
        self.closed = False
        self.shutdown_calls = []
        self.close_calls = 0

    def fileno(self):
        # SocketSpawn stores this; the fake never performs real IO.
        return -1

    def send(self, data):
        self.calls += 1
        payload = bytes(data)
        self.chunks.append(payload)
        if self.raise_exc is not None:
            raise self.raise_exc
        n = len(payload) if self.short is None else min(self.short,
                                                        len(payload))
        self.accepted.extend(payload[:n])
        return n

    def close(self):
        self.closed = True
        self.close_calls += 1

    def shutdown(self, how):
        self.shutdown_calls.append(how)

    def settimeout(self, value):
        pass

    def gettimeout(self):
        return None


class PartialWriteThenErrorSocket(FakeSocket):
    """Transport that succeeds for the first ``good_calls`` sends and then,
    on each failing call, consumes ``prefix`` bytes and raises.

    The consumed prefix is stored on the fake (as a real kernel/transport
    would have consumed the bytes); the raising call itself reports no
    count, matching the Python transport APIs.
    """

    def __init__(self, prefix, good_calls=1, exc=None):
        super(PartialWriteThenErrorSocket, self).__init__(
            raise_exc=exc or OSError(99, 'transport exploded'))
        self.prefix = prefix
        self.good_calls = good_calls

    def send(self, data):
        self.calls += 1
        payload = bytes(data)
        self.chunks.append(payload)
        if self.calls <= self.good_calls:
            self.accepted.extend(payload)
            return len(payload)
        n = min(self.prefix, len(payload))
        self.accepted.extend(payload[:n])
        raise self.raise_exc


class SequencedErrorSocket(FakeSocket):
    """Succeeds for the first ``good_calls`` send calls, then raises."""

    def __init__(self, good_calls=1, exc=None):
        super(SequencedErrorSocket, self).__init__(
            raise_exc=exc or OSError(111, 'transport down'))
        self.good_calls = good_calls

    def send(self, data):
        self.calls += 1
        payload = bytes(data)
        self.chunks.append(payload)
        if self.calls > self.good_calls:
            raise self.raise_exc
        self.accepted.extend(payload)
        return len(payload)


def drain_socket_peer(peer, sink_buffer):
    """Echo/drain thread for a real socketpair peer."""
    try:
        while True:
            chunk = peer.recv(4096)
            if not chunk:
                break
            sink_buffer.extend(chunk)
            peer.sendall(chunk)
    except OSError:
        pass


class SendAuditValidationTests(PexpectTestCase.PexpectTestCase):

    @contextlib.contextmanager
    def _target(self, kind):
        if kind == 'spawn':
            p = pexpect.spawn(self.PYTHONBIN, [FIXTURE, 'eof'], timeout=5)
            try:
                yield p
            finally:
                p.close()
        elif kind == 'popen':
            p = PopenSpawn([self.PYTHONBIN, FIXTURE, 'eof'], timeout=5)
            try:
                yield p
            finally:
                try:
                    p.proc.wait(timeout=5)
                except Exception:
                    try:
                        p.proc.kill()
                        p.proc.wait(timeout=5)
                    except Exception:
                        pass
                for stream in (p.proc.stdin, p.proc.stdout):
                    try:
                        if stream is not None:
                            stream.close()
                    except OSError:
                        pass
        else:
            one, two = socket.socketpair()
            p = SocketSpawn(one)
            try:
                yield p
            finally:
                p.close()
                try:
                    two.close()
                except OSError:
                    pass

    KINDS = ('spawn', 'popen', 'socket')

    def test_sink_must_be_callable_on_every_class(self):
        for kind in self.KINDS:
            with self.subTest(kind=kind):
                with self._target(kind) as p:
                    for bad_sink in (None, 0, 1, 'callable', b'x', object()):
                        with self.subTest(bad_sink=bad_sink):
                            with self.assertRaises(TypeError):
                                p.enable_send_audit(bad_sink, 10)
                    # A rejected enable must not leave auditing installed.
                    self.assertIsNone(p._send_audit)
                    self.assertIsNone(p.enable_send_audit(RecordingSink(), 10))

    def test_max_pending_must_be_positive_non_bool_int(self):
        bad_values = (0, -1, -100, 1.0, 2.5, True, False, '10', None,
                      object())
        for kind in self.KINDS:
            with self.subTest(kind=kind):
                with self._target(kind) as p:
                    sink = RecordingSink()
                    for bad in bad_values:
                        with self.subTest(bad=bad):
                            with self.assertRaises(ValueError):
                                p.enable_send_audit(sink, bad)
                    self.assertIsNone(p._send_audit)
                    # Genuine positive integers (including 1) are accepted
                    # and enable() returns None.
                    for good in (1, 2, 10 ** 6):
                        with self._target(kind) as p2:
                            self.assertIsNone(
                                p2.enable_send_audit(RecordingSink(), good))
                            self.assertIsNotNone(p2._send_audit)
                            self.assertEqual(
                                p2._send_audit.max_pending, good)

    def test_repeated_enable_raises_runtime_error(self):
        for kind in self.KINDS:
            with self.subTest(kind=kind):
                with self._target(kind) as p:
                    sink = RecordingSink()
                    self.assertIsNone(p.enable_send_audit(sink, 16))
                    with self.assertRaises(RuntimeError):
                        p.enable_send_audit(RecordingSink(), 16)
                    # Even invalid arguments on the duplicate call report
                    # the duplicate state (the audit is already installed).
                    with self.assertRaises(RuntimeError):
                        p.enable_send_audit(None, 0)

    def test_flush_without_enable_raises_runtime_error(self):
        for kind in self.KINDS:
            with self.subTest(kind=kind):
                with self._target(kind) as p:
                    with self.assertRaises(RuntimeError):
                        p.flush_send_audit()


class SendAuditFlushSemanticsTests(PexpectTestCase.PexpectTestCase):

    def _socket(self, sink, max_pending=1024, fake=None, encoding=None):
        fake = fake if fake is not None else FakeSocket()
        s = SocketSpawn(fake, encoding=encoding)
        s.enable_send_audit(sink, max_pending)
        return s, fake

    def test_no_bytes_returns_zero_and_never_calls_sink(self):
        sink = RecordingSink()
        s, fake = self._socket(sink)
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(sink.calls, 0)
        self.assertEqual(fake.calls, 0)

    def test_all_written_bytes_delivered_once_in_send_order(self):
        sink = RecordingSink()
        s, fake = self._socket(sink)
        self.assertEqual(s.send(b'abc'), 3)
        self.assertEqual(s.send(b'def'), 3)
        self.assertEqual(s.sendline(b'ghi'), len(b'ghi' + LINESEP))
        expected = b'abcdefghi' + LINESEP
        self.assertEqual(s.flush_send_audit(), len(expected))
        # One flush hands the whole finished batch to the sink at once.
        self.assertEqual(sink.calls, 1)
        self.assertEqual(sink.batches, [expected])
        # A second flush has nothing and never redelivers confirmed bytes.
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(sink.calls, 1)

    def test_bytes_mode_accepts_unicode_and_encodes_utf8(self):
        sink = RecordingSink()
        s, fake = self._socket(sink)  # encoding=None -> bytes mode
        self.assertEqual(s.send(u'é'), 2)  # e-acute -> b'\xc3\xa9'
        self.assertEqual(fake.chunks, [b'\xc3\xa9'])
        self.assertEqual(s.flush_send_audit(), 2)
        self.assertEqual(sink.batches, [b'\xc3\xa9'])

    def test_text_mode_uses_the_configured_encoding(self):
        sink = RecordingSink()
        s, fake = self._socket(sink, encoding='utf-8')
        payload = u'é\n'
        self.assertEqual(s.sendline(u'é'), len(payload.encode('utf-8')))
        self.assertEqual(fake.chunks, [payload.encode('utf-8')])
        self.assertEqual(s.flush_send_audit(), 3)
        self.assertEqual(sink.batches, [b'\xc3\xa9\n'])

    def test_prefix_ack_then_continue_from_remainder(self):
        sink = PrefixSink([4])
        s, _ = self._socket(sink)
        s.send(b'0123456789')
        # First flush delivers the whole 10-byte batch; sink keeps 4.
        self.assertEqual(s.flush_send_audit(), 4)
        self.assertEqual(sink.batches[0], b'0123456789')
        # The next flush offers the unacknowledged remainder (sink now acks
        # all of it).
        self.assertEqual(s.flush_send_audit(), 6)
        self.assertEqual(sink.batches[1], b'456789')
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(len(sink.batches), 2)

    def test_prefix_ack_can_split_a_send_and_joins_later_bytes(self):
        sink = PrefixSink([7])
        s, _ = self._socket(sink)
        s.send(b'abcde')          # send 1: 5 bytes
        s.send(b'fghij')          # send 2: 5 bytes
        self.assertEqual(s.flush_send_audit(), 7)  # all of send1 + 2 of send2
        self.assertEqual(sink.batches[0], b'abcdefghij')
        # Remainder of send 2, then bytes sent after the flush.
        s.send(b'KL')
        self.assertEqual(s.flush_send_audit(), 5)
        self.assertEqual(sink.batches[1], b'hijKL')

    def test_zero_ack_keeps_everything_and_retry_delivers_all(self):
        sink = PrefixSink([0, 0])
        s, _ = self._socket(sink)
        s.send(b'keep-me')
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(sink.batches, [b'keep-me', b'keep-me'])
        # Switch the sink to full acknowledgement by draining the script:
        # a fresh RecordingSink is not possible (sink fixed at enable), so
        # use a script that then acks all.
        sink.acks = []
        self.assertEqual(s.flush_send_audit(), 7)
        self.assertEqual(sink.batches[2], b'keep-me')
        self.assertEqual(s.flush_send_audit(), 0)

    def test_sink_exception_propagates_unchanged_and_acks_nothing(self):
        error = ValueError('sink is down')
        sink = RaisingSink(exc=error, fail_times=1)
        s, _ = self._socket(sink)
        s.send(b'before-failure')
        with self.assertRaises(ValueError) as cm:
            s.flush_send_audit()
        self.assertIs(cm.exception, error)
        # The failed callback acknowledged nothing: the batch is queued
        # again and the next (successful) flush delivers it exactly once.
        self.assertEqual(s.flush_send_audit(), len(b'before-failure'))
        self.assertEqual(sink.batches, [b'before-failure',
                                        b'before-failure'])
        self.assertEqual(s.flush_send_audit(), 0)

    def test_concurrent_flush_is_rejected(self):
        sink = BlockingSink()
        s, _ = self._socket(sink, max_pending=1024)
        s.send(b'blocked-batch')
        holder = {}

        def run_flush():
            try:
                holder['result'] = s.flush_send_audit()
            except BaseException as exc:  # captured for the asserting thread
                holder['error'] = exc

        thread = threading.Thread(target=run_flush, daemon=True)
        try:
            thread.start()
            self.assertTrue(sink.entered.wait(5))
            # A second flush from this thread is rejected immediately.
            with self.assertRaises(RuntimeError):
                s.flush_send_audit()
            # A concurrent flush from another thread is rejected too.
            other = []
            t2 = threading.Thread(
                target=lambda: other.append(self._safe_flush(s)))
            t2.start()
            t2.join(5)
            self.assertEqual(len(other), 1)
            self.assertIsInstance(other[0], RuntimeError)
        finally:
            sink.release.set()
            thread.join(5)
        self.assertNotIn('error', holder)
        self.assertEqual(holder.get('result'), len(b'blocked-batch'))
        self.assertEqual(sink.batches, [b'blocked-batch'])
        # Bytes sent while the sink was stuck were not part of the blocked
        # callback and are delivered by the next flush round.
        s.send(b'late-bytes')
        self.assertEqual(s.flush_send_audit(), len(b'late-bytes'))
        self.assertEqual(sink.batches[-1], b'late-bytes')

    @staticmethod
    def _safe_flush(s):
        try:
            return s.flush_send_audit()
        except RuntimeError as exc:
            return exc


class SendAuditQuotaConcurrencyTests(PexpectTestCase.PexpectTestCase):

    def test_oversized_payload_raises_blocking_io_error_without_write(self):
        sink = RecordingSink()
        fake = FakeSocket()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=4)
        with self.assertRaises(BlockingIOError):
            s.send(b'12345')
        self.assertIsInstance(BlockingIOError(), OSError)
        # The transport and audit queue are untouched by the rejected send.
        self.assertEqual(fake.calls, 0)
        self.assertEqual(len(fake.accepted), 0)
        self.assertEqual(s.flush_send_audit(), 0)
        # A fitting send afterwards still works normally.
        self.assertEqual(s.send(b'1234'), 4)
        self.assertEqual(s.flush_send_audit(), 4)

    def test_quota_counts_unacknowledged_bytes_and_releases_on_flush(self):
        sink = PrefixSink([])  # acks everything once the script is empty
        fake = FakeSocket()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=8)
        self.assertEqual(s.send(b'1234'), 4)
        self.assertEqual(s.send(b'5678'), 4)
        with self.assertRaises(BlockingIOError):
            s.send(b'9')  # 8 unacked + 1 > 8
        self.assertEqual(bytes(fake.accepted), b'12345678')
        # Confirming the queued bytes releases the credit.
        self.assertEqual(s.flush_send_audit(), 8)
        self.assertEqual(s.send(b'Z'), 1)
        self.assertEqual(s.flush_send_audit(), 1)

    def test_concurrent_sends_cannot_exceed_quota(self):
        # The sink never acknowledges, so the queue grows only through
        # admitted sends.  With credit 10 and 3-byte payloads exactly
        # floor(10/3) = 3 sends can be admitted; every other thread gets
        # BlockingIOError before its transport call.
        sink = RecordingSink(acknowledge_all=False)
        fake = FakeSocket()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=10)
        payload = b'ABC'
        admitted = []
        rejected = []
        barrier = threading.Barrier(16)
        lock = threading.Lock()

        def worker():
            barrier.wait()
            try:
                n = s.send(payload)
            except BlockingIOError:
                with lock:
                    rejected.append(1)
            else:
                with lock:
                    admitted.append(n)

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(sorted(admitted), [3, 3, 3])
        self.assertEqual(len(rejected), 13)
        self.assertEqual(bytes(fake.accepted), b'ABC' * 3)
        self.assertEqual(s._send_audit.unacknowledged_count(), 9)

    def test_concurrent_send_bytes_never_interleave(self):
        fake = FakeSocket()
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=100000)
        count = 24
        payloads = []
        for i in range(count):
            tag = ('T%02d-' % i).encode('ascii')
            payloads.append(tag + b'Z' * (12 - len(tag)))
        barrier = threading.Barrier(count)

        def worker(payload):
            barrier.wait()
            s.send(payload)

        threads = [threading.Thread(target=worker, args=(p,))
                   for p in payloads]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertFalse(any(t.is_alive() for t in threads))

        # Each send is exactly one transport call carrying one whole
        # payload; no two payloads share or interleave inside a chunk.
        self.assertEqual(fake.calls, count)
        self.assertEqual(sorted(fake.chunks), sorted(payloads))
        for chunk in fake.chunks:
            self.assertIn(chunk, payloads)

        # Flush everything and check the sink stream contains every payload
        # intact (send order across threads is deliberately not assumed).
        total = 0
        while True:
            n = s.flush_send_audit()
            total += n
            if n == 0:
                break
        self.assertEqual(total, sum(map(len, payloads)))
        stream = b''.join(sink.batches)
        for payload in payloads:
            self.assertIn(payload, stream)


class SendAuditPrefixAndTransportTests(PexpectTestCase.PexpectTestCase):

    def test_short_write_records_only_accepted_prefix(self):
        fake = FakeSocket(short=4)
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=1024)
        payload = b'abcdefgh'
        n = s.send(payload)
        # The transport accepted only the leading 4 bytes...
        self.assertEqual(n, 4)
        self.assertEqual(fake.calls, 1)
        # ...the single write call still received the full encoded payload,
        # and the remainder was not retried or written.
        self.assertEqual(fake.chunks, [payload])
        self.assertEqual(bytes(fake.accepted), b'abcd')
        self.assertEqual(s.flush_send_audit(), 4)
        self.assertEqual(sink.batches, [b'abcd'])
        # No second write happened for the unwritten tail.
        self.assertEqual(fake.calls, 1)

    def test_short_prefix_can_end_inside_a_multibyte_character(self):
        fake = FakeSocket(short=1)
        sink = RecordingSink()
        s = SocketSpawn(fake, encoding='utf-8')
        s.enable_send_audit(sink, max_pending=1024)
        # e-acute encodes to the two bytes b'\xc3\xa9'; a one-byte short
        # write leaves the audit with exactly the lead byte.
        self.assertEqual(s.send(u'é'), 1)
        self.assertEqual(bytes(fake.accepted), b'\xc3')
        self.assertEqual(s.flush_send_audit(), 1)
        self.assertEqual(sink.batches, [b'\xc3'])
        # The shared incremental encoder still encodes the next complete
        # string correctly (encoding state was not corrupted).
        self.assertEqual(s.send(u'z'), 1)
        self.assertEqual(fake.chunks[-1], b'z')
        self.assertEqual(s.flush_send_audit(), 1)
        self.assertEqual(sink.batches[-1], b'z')

    def test_sendline_is_one_send_with_body_and_newline(self):
        fake = FakeSocket()
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=1024)
        n = s.sendline('abc')
        expected = b'abc' + LINESEP
        self.assertEqual(n, len(expected))
        self.assertEqual(fake.calls, 1)
        self.assertEqual(fake.chunks, [expected])
        self.assertEqual(s.flush_send_audit(), len(expected))
        self.assertEqual(sink.batches, [expected])

    def test_empty_send_returns_zero_and_audits_nothing(self):
        fake = FakeSocket()
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=10)
        self.assertEqual(s.send(b''), 0)
        self.assertEqual(fake.calls, 1)
        self.assertEqual(fake.chunks, [b''])
        self.assertEqual(s.flush_send_audit(), 0)
        self.assertEqual(sink.calls, 0)

    def test_transport_exception_propagates_unchanged(self):
        error = OSError(77, 'transport boom')
        fake = FakeSocket(raise_exc=error)
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=1024)
        with self.assertRaises(OSError) as cm:
            s.send(b'whatever')
        self.assertIs(cm.exception, error)
        self.assertEqual(fake.calls, 1)
        # The failed call recorded no observable prefix (the raising write
        # reported no count); flushing still works for the queue.
        self.assertEqual(s.flush_send_audit(), 0)

    def test_records_from_completed_writes_survive_transport_error(self):
        fake = SequencedErrorSocket(good_calls=1)
        sink = RecordingSink()
        s = SocketSpawn(fake)
        s.enable_send_audit(sink, max_pending=1024)
        self.assertEqual(s.send(b'GOOD'), 4)
        with self.assertRaises(OSError):
            s.send(b'BAD')
        # The bytes of the earlier completed write are still queued and are
        # delivered exactly once after the error.
        self.assertEqual(s.flush_send_audit(), 4)
        self.assertEqual(sink.batches, [b'GOOD'])
        self.assertEqual(s.flush_send_audit(), 0)

    def test_failing_write_is_not_retried_and_audit_stays_usable(self):
        # A transport that consumes a prefix internally and then raises
        # surfaces the exact exception; the audit layer performs exactly one
        # write call per send and never retries the remainder.  Bytes from
        # earlier completed sends remain queued and the audit keeps working
        # with a healthy transport afterwards.
        bad = PartialWriteThenErrorSocket(prefix=2)
        sink = RecordingSink()
        s = SocketSpawn(bad)
        s.enable_send_audit(sink, max_pending=1024)
        s.send(b'FIRST')
        with self.assertRaises(OSError) as cm:
            s.send(b'SECOND')
        self.assertEqual(cm.exception.errno, 99)
        self.assertEqual(bad.calls, 2)  # one call per send, no retry
        # The first completed send is still delivered in order.
        self.assertEqual(s.flush_send_audit(), 5)
        self.assertEqual(sink.batches, [b'FIRST'])

        # The same spawn keeps auditing after a transport error once the
        # transport is replaced by a healthy double (the audit manager is
        # independent of any one transport call).
        good = FakeSocket()
        s.socket = good
        self.assertEqual(s.send(b'THIRD'), 5)
        self.assertEqual(s.flush_send_audit(), 5)
        self.assertEqual(sink.batches[-1], b'THIRD')


class SendAuditRealTransportTests(PexpectTestCase.PexpectTestCase):

    def test_pty_spawn_real_child_audit_and_unchanged_send_log(self):
        send_log = io.BytesIO()
        full_log = io.BytesIO()
        p = pexpect.spawn(self.PYTHONBIN, [FIXTURE, 'interactive'],
                          timeout=5, logfile=full_log)
        p.delaybeforesend = None
        p.logfile_send = send_log
        sink = RecordingSink()
        p.enable_send_audit(sink, max_pending=4096)
        try:
            self.assertEqual(p.expect_exact('AUDIT-PROMPT>', timeout=5), 0)
            line = 'alice'
            expected = line.encode('ascii') + LINESEP
            n = p.sendline(line)
            self.assertEqual(n, len(expected))
            # The child really received and echoed the audited bytes.
            self.assertEqual(
                p.expect_exact('AUDIT-ECHO:' + line, timeout=5), 0)
            self.assertEqual(p.expect_exact('AUDIT-DONE', timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
            self.assertEqual(p.flush_send_audit(), len(expected))
            self.assertEqual(sink.batches, [expected])
        finally:
            p.close()
        # Existing logging keeps recording the complete sent line exactly
        # as before the audit feature existed.
        self.assertIn(expected, send_log.getvalue())
        self.assertIn(b'AUDIT-ECHO:alice', full_log.getvalue())

    def test_popen_spawn_real_child_audit_single_sendline(self):
        p = PopenSpawn([self.PYTHONBIN, FIXTURE, 'interactive'], timeout=5)
        sink = RecordingSink()
        p.enable_send_audit(sink, max_pending=4096)
        try:
            self.assertEqual(p.expect_exact('AUDIT-PROMPT>', timeout=5), 0)
            line = 'bob'
            expected = line.encode('ascii') + LINESEP
            n = p.sendline(line)
            # PopenSpawn.sendline with audit enabled combines body and
            # separator into one transport write.
            self.assertEqual(n, len(expected))
            self.assertEqual(
                p.expect_exact('AUDIT-ECHO:' + line, timeout=5), 0)
            self.assertEqual(p.expect_exact('AUDIT-DONE', timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
            self.assertEqual(p.flush_send_audit(), len(expected))
            self.assertEqual(sink.batches, [expected])
        finally:
            try:
                p.proc.wait(timeout=5)
            except Exception:
                p.proc.kill()
            for stream in (p.proc.stdin, p.proc.stdout):
                try:
                    if stream is not None:
                        stream.close()
                except OSError:
                    pass

    def test_socket_spawn_real_socketpair_audit_binary_and_echo(self):
        parent, peer = socket.socketpair()
        peer_buffer = bytearray()
        reader = threading.Thread(
            target=drain_socket_peer, args=(peer, peer_buffer), daemon=True)
        reader.start()
        s = SocketSpawn(parent)
        sink = RecordingSink()
        s.enable_send_audit(sink, max_pending=4096)
        payload = b'socket-audit-\x00\x01\x02\xff'
        try:
            self.assertEqual(s.send(payload), len(payload))
            self.assertEqual(s.flush_send_audit(), len(payload))
            self.assertEqual(sink.batches, [payload])
            # The peer echoes the exact bytes; expect drives the real
            # socket read path.
            self.assertEqual(s.expect_exact(payload, timeout=5), 0)
            self.assertEqual(bytes(peer_buffer), payload)
        finally:
            s.close()
            peer.close()
            reader.join(2)

    def test_control_character_send_bypasses_audit_but_still_logs(self):
        log = io.BytesIO()
        p = pexpect.spawn(self.PYTHONBIN + ' ' + GETCH, echo=False,
                          timeout=5, logfile=log)
        p.delaybeforesend = None
        sink = RecordingSink()
        p.enable_send_audit(sink, max_pending=1024)
        try:
            self.assertEqual(p.expect('READY', timeout=5), 0)
            # sendcontrol('g') delivers Ctrl-G (byte 7) through the
            # dedicated ptyprocess control path, not send().
            n = p.sendcontrol('g')
            self.assertEqual(n, 1)
            self.assertEqual(p.expect('7<STOP>', timeout=5), 0)
            # Nothing from the control-char path reached the send audit.
            self.assertEqual(p.flush_send_audit(), 0)
            self.assertEqual(sink.calls, 0)
            # The dedicated control send still wrote its byte to the logs.
            self.assertIn(b'\x07', log.getvalue())
            # An ordinary send after the control uses the audited path.
            p.send(b'\x00')  # getch.py exits on NUL
            self.assertEqual(p.expect('0<STOP>', timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()

    def test_audit_disabled_path_is_unchanged(self):
        # No enable_send_audit call: the manager slot stays None and the
        # legacy send paths are used unchanged.
        fake = FakeSocket()
        s = SocketSpawn(fake)
        self.assertIsNone(s._send_audit)

        # Real socketpair: the legacy SocketSpawn path uses sendall() and
        # reports the full encoded payload length.
        parent, peer = socket.socketpair()
        try:
            rs = SocketSpawn(parent)
            self.assertIsNone(rs._send_audit)
            expected = b'legacy' + LINESEP
            self.assertEqual(rs.sendline('legacy'), len(expected))
            data = b''
            while len(data) < len(expected):
                chunk = peer.recv(64)
                if not chunk:
                    break
                data += chunk
            self.assertEqual(data, expected)
        finally:
            rs.close()
            peer.close()


if __name__ == '__main__':
    unittest.main()
