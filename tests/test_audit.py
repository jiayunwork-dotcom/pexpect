#!/usr/bin/env python
'''Tests for the opt-in expect audit switch, private waits and audit
transactions (``begin_expect_audit`` / ``commit`` / ``rollback``).

All child processes are driven through the repository's own subprocess
fixture ``tests/audit_fixture.py`` (invoked with the test interpreter), so
the tests do not depend on shell utilities beyond what the pty layer needs.

Covers:

* strict boolean validation of ``audit_expect`` and ``private`` and the
  requirement that ``private=True`` needs ``audit_expect=True``;
* private waits (match / EOF / timeout index / raised timeout / async
  cancellation) never reaching ``logfile`` or ``logfile_read``;
* deferred, ordered, exactly-once logging of public consumption, including
  the read-ahead tail;
* transaction commit (logs delivered, progress kept) and rollback (logs
  discarded, four result attributes and consumption position restored,
  fixture output re-matchable in order including after EOF, private
  judgments survive the rollback);
* ``RuntimeError`` rules for begin/commit/rollback and direct
  ``read_nonblocking`` during a transaction;
* ``child.close()`` withdrawing an open transaction;
* bytes and text (``encoding='utf-8'``) modes and synchronous/asynchronous
  waits interleaved.
'''

import asyncio
import io
import os
import sys
import unittest

import pexpect

from . import PexpectTestCase

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                       'audit_fixture.py')
SECRET = 'S3CR3T-PASSWORD-7f3a'
BRANCH_SECRET = 'SECRET-BRANCH'
GOOD_MARK = 'GOOD-MARK'


def fixture_spawn(mode, audit_expect=True, encoding=None, logfile=None,
                  logfile_read=None, logfile_send=None, timeout=5,
                  hold=None, **kwargs):
    env = None
    if hold is not None:
        env = dict(os.environ)
        env['AUDIT_FIXTURE_HOLD'] = str(hold)
    p = pexpect.spawn(
        sys.executable, [FIXTURE, mode],
        audit_expect=audit_expect, encoding=encoding, logfile=logfile,
        timeout=timeout, env=env, **kwargs)
    if logfile_read is not None:
        p.logfile_read = logfile_read
    if logfile_send is not None:
        p.logfile_send = logfile_send
    return p


class AuditValidationTests(PexpectTestCase.PexpectTestCase):

    def test_audit_expect_must_be_bool_before_startup(self):
        # Every non-bool value is rejected with ValueError. The check lives
        # in SpawnBase.__init__, which runs before spawn() forks/execs the
        # child (and before command lookup), so even a bogus command reports
        # the type error rather than a command-not-found error.
        for bad in (0, 1, 1.0, 'True', 'yes', None, object()):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    pexpect.spawn(self.PYTHONBIN, [FIXTURE, 'script'],
                                 audit_expect=bad)
        with self.assertRaises(ValueError):
            pexpect.spawn('a-command-that-does-not-exist-xyz',
                         audit_expect=1)

        # The actual booleans are accepted and the child really starts.
        for value in (False, True):
            p = pexpect.spawn(self.PYTHONBIN, [FIXTURE, 'eof'],
                             audit_expect=value, timeout=5)
            try:
                self.assertIs(p.audit_expect, value)
                p.expect(pexpect.EOF, timeout=5)
            finally:
                p.close()

    def test_private_requires_audit_switch(self):
        p = fixture_spawn('script', audit_expect=False)
        try:
            compiled = p.compile_pattern_list('PUBLIC-LINE-ONE')
            for call in (
                lambda: p.expect('PUBLIC-LINE-ONE', private=True),
                lambda: p.expect_exact('PUBLIC-LINE-ONE', private=True),
                lambda: p.expect_list(compiled, private=True),
            ):
                with self.assertRaises(ValueError):
                    call()
        finally:
            p.close()

    def test_private_must_be_bool(self):
        p = fixture_spawn('script', audit_expect=True)
        try:
            compiled = p.compile_pattern_list('PUBLIC-LINE-ONE')
            for bad in (0, 1, 'true', None, object()):
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        p.expect('PUBLIC-LINE-ONE', private=bad)
                    with self.assertRaises(ValueError):
                        p.expect_exact('PUBLIC-LINE-ONE', private=bad)
                    with self.assertRaises(ValueError):
                        p.expect_list(compiled, private=bad)
            # A rejected wait must not have consumed any child output.
            self.assertEqual(p._buffer.getvalue(), b'')
            self.assertIsNone(p.before)
        finally:
            p.close()

    def test_private_false_is_default_and_works_off_switch(self):
        # Explicit private=False on a non-audit spawn is the historical
        # behavior path.
        p = fixture_spawn('eof', audit_expect=False)
        try:
            self.assertEqual(p.expect_exact('SECRET-AT-EOF', private=False), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()


class PrivateWaitLoggingTests(PexpectTestCase.PexpectTestCase):

    def test_private_match_logs_nothing_to_either_log(self):
        logfile = io.BytesIO()
        logfile_read = io.BytesIO()
        p = fixture_spawn('script', logfile=logfile, logfile_read=logfile_read)
        try:
            # Consume the earlier public lines with ordinary public waits so
            # their logging is exercised independently of the private wait.
            self.assertEqual(p.expect_exact('SCRIPT-START', timeout=5), 0)
            self.assertEqual(p.expect_exact('PUBLIC-LINE-ONE', timeout=5), 0)
            # The private wait consumes from the start of the currently
            # pending output through the secret hit (the secret line prefix
            # included) and never logs it.
            self.assertEqual(
                p.expect_exact(SECRET, timeout=5, private=True), 0)
            self.assertIn(SECRET.encode(), p.after)
            # The read-ahead tail is left for the following public waits.
            self.assertEqual(p.expect_exact('PUBLIC-LINE-TWO', timeout=5), 0)
            self.assertEqual(p.expect_exact('SCRIPT-END', timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()

        combined = logfile.getvalue()
        read_log = logfile_read.getvalue()
        self.assertNotIn(SECRET.encode(), combined)
        self.assertNotIn(b'SECRET-LINE', combined)
        self.assertNotIn(SECRET.encode(), read_log)
        self.assertNotIn(b'SECRET-LINE', read_log)
        # Public output was still recorded, in order, to both logs.
        for token in (b'SCRIPT-START', b'PUBLIC-LINE-ONE',
                      b'PUBLIC-LINE-TWO', b'SCRIPT-END'):
            self.assertIn(token, combined)
            self.assertIn(token, read_log)
        self.assertEqual(combined, read_log)

    def test_private_regex_and_expect_list(self):
        log = io.BytesIO()
        p = fixture_spawn('script', logfile=log)
        try:
            idx = p.expect([r'SECRET-LINE:\s*' + SECRET], timeout=5,
                           private=True)
            self.assertEqual(idx, 0)
            compiled = p.compile_pattern_list([b'PUBLIC-LINE-TWO', pexpect.EOF])
            idx = p.expect_list(compiled, timeout=5, private=False)
            self.assertEqual(idx, 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()
        data = log.getvalue()
        self.assertNotIn(SECRET.encode(), data)
        self.assertIn(b'PUBLIC-LINE-TWO', data)

    def test_public_wait_logs_each_consumed_part_once_in_order(self):
        logfile = io.BytesIO()
        logfile_read = io.BytesIO()
        p = fixture_spawn('script', logfile=logfile, logfile_read=logfile_read)
        try:
            p.expect_exact('SCRIPT-START', timeout=5)
            p.expect_exact('PUBLIC-LINE-ONE', timeout=5)
            p.expect_exact(SECRET, timeout=5, private=True)
            p.expect_exact('PUBLIC-LINE-TWO', timeout=5)
            p.expect_exact('SCRIPT-END', timeout=5)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()

        data = logfile.getvalue()
        self.assertEqual(data, logfile_read.getvalue())
        # Each public marker is recorded exactly once.
        for token in (b'SCRIPT-START', b'PUBLIC-LINE-ONE',
                      b'PUBLIC-LINE-TWO', b'SCRIPT-END'):
            self.assertEqual(data.count(token), 1, (token, data))
        self.assertEqual(data.count(SECRET.encode()), 0)
        # Original order is preserved.
        positions = [data.index(t) for t in (
            b'SCRIPT-START', b'PUBLIC-LINE-ONE',
            b'PUBLIC-LINE-TWO', b'SCRIPT-END')]
        self.assertEqual(positions, sorted(positions))

    def test_public_timeout_does_not_consume_and_later_logs(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            with self.assertRaises(pexpect.TIMEOUT):
                p.expect_exact('PATTERN-THAT-NEVER-ARRIVES', timeout=0.4)
            # Timeout leaves the already-read line in the buffers and logs
            # nothing.
            self.assertEqual(log.getvalue(), b'')
            self.assertEqual(p.before, b'PENDING-BEFORE-TIMEOUT\r\n')
            # A later public wait consumes and logs it.
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertIn(b'PENDING-BEFORE-TIMEOUT', log.getvalue())

    def test_public_timeout_with_index_also_keeps_output(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            idx = p.expect_exact(
                ['PATTERN-THAT-NEVER-ARRIVES', pexpect.TIMEOUT],
                timeout=0.4)
            self.assertEqual(idx, 1)
            self.assertEqual(p.match_index, 1)
            self.assertEqual(p.after, pexpect.TIMEOUT)
            self.assertEqual(log.getvalue(), b'')
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertIn(b'PENDING-BEFORE-TIMEOUT', log.getvalue())

    def test_private_timeout_raising_suppresses_read_output_forever(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            with self.assertRaises(pexpect.TIMEOUT):
                p.expect_exact('PATTERN-THAT-NEVER-ARRIVES',
                               timeout=0.4, private=True)
            # The buffered line is still matchable, but a later public wait
            # must not log it: the private timeout judged all read-pending
            # output private. Close without waiting for the fixture's
            # later (still public) PENDING-AFTER line.
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertEqual(log.getvalue(), b'', log.getvalue())

    def test_private_timeout_returning_index_suppresses_read_output(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            idx = p.expect_exact(
                ['PATTERN-THAT-NEVER-ARRIVES', pexpect.TIMEOUT],
                timeout=0.4, private=True)
            self.assertEqual(idx, 1)
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertEqual(log.getvalue(), b'', log.getvalue())

    def test_eof_consumes_all_and_public_eof_is_logged(self):
        log = io.BytesIO()
        p = fixture_spawn('eof', logfile=log)
        try:
            # EOF as a returned index consumes the whole remaining output.
            idx = p.expect([b'NOT-THERE', pexpect.EOF], timeout=5)
            self.assertEqual(idx, 1)
            self.assertEqual(p.after, pexpect.EOF)
        finally:
            p.close()
        self.assertIn(SECRET.encode(), log.getvalue())

    def test_eof_exception_also_consumes_all(self):
        log = io.BytesIO()
        p = fixture_spawn('eof', logfile=log)
        try:
            with self.assertRaises(pexpect.EOF):
                p.expect_exact('SOMETHING-ABSENT', timeout=5)
        finally:
            p.close()
        # eof() consumed the secret line before raising; public consumption
        # logs it exactly once.
        self.assertEqual(log.getvalue().count(SECRET.encode()), 1)


class AuditTransactionTests(PexpectTestCase.PexpectTestCase):

    def test_begin_requires_enabled_switch(self):
        p = fixture_spawn('branch', audit_expect=False)
        try:
            with self.assertRaises(RuntimeError):
                p.begin_expect_audit()
        finally:
            p.close()

    def test_begin_twice_raises(self):
        p = fixture_spawn('branch')
        tx = p.begin_expect_audit()
        try:
            with self.assertRaises(RuntimeError):
                p.begin_expect_audit()
            tx.rollback()
        finally:
            p.close()

    def test_commit_delivers_held_logs_and_keeps_progress(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            tx = p.begin_expect_audit()
            self.assertEqual(p.expect_exact('READY', timeout=5), 0)
            self.assertEqual(p.expect_exact('BRANCH-START', timeout=5), 0)
            # Nothing reaches the log while the probe is open.
            self.assertEqual(log.getvalue(), b'')

            self.assertIsNone(tx.commit())
            held = log.getvalue()
            self.assertIn(b'READY', held)
            self.assertIn(b'BRANCH-START', held)

            # Match progress was kept: the next wait continues after the
            # committed consumption.
            self.assertEqual(p.expect_exact(BRANCH_SECRET, timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)

            # The transaction is finished.
            with self.assertRaises(RuntimeError):
                tx.commit()
            with self.assertRaises(RuntimeError):
                tx.rollback()
        finally:
            p.close()

    def test_rollback_public_probe_discards_logs_and_allows_rematch(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            tx = p.begin_expect_audit()
            self.assertEqual(p.expect_exact('READY', timeout=5), 0)
            self.assertEqual(p.expect_exact('BRANCH-START', timeout=5), 0)
            self.assertIsNone(tx.rollback())
            # The held public batch was discarded.
            self.assertEqual(log.getvalue(), b'')
            # The probe output is matchable again in original order and the
            # retried branch logs its consumption once.
            self.assertEqual(p.expect_exact('READY', timeout=5), 0)
            self.assertEqual(p.expect_exact('BRANCH-START', timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
            data = log.getvalue()
            self.assertEqual(data.count(b'READY'), 1)
            self.assertEqual(data.count(b'BRANCH-START'), 1)

            with self.assertRaises(RuntimeError):
                tx.rollback()
            with self.assertRaises(RuntimeError):
                tx.commit()
        finally:
            p.close()

    def test_rollback_restores_fields_position_and_keeps_private_judgment(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            # Baseline wait before the probe fixes the starting attributes.
            self.assertEqual(p.expect_exact('READY', timeout=5), 0)
            start_after = p.after
            start_match_index = p.match_index
            start_before = p.before

            tx = p.begin_expect_audit()
            # A private wait judges the secret branch output.
            self.assertEqual(
                p.expect_exact(BRANCH_SECRET, timeout=5, private=True), 0)
            # The branch is dead: the fixture finishes and the missing
            # pattern ends in EOF (which the probe consumes).
            with self.assertRaises(pexpect.EOF):
                p.expect_exact('NO-SUCH-BRANCH-MARK', timeout=2)
            self.assertEqual(log.getvalue(), b'READY')

            self.assertIsNone(tx.rollback())

            # The four result attributes and match position are restored.
            self.assertEqual(p.after, start_after)
            self.assertEqual(p.match_index, start_match_index)
            self.assertEqual(p.before, start_before)

            # Probe output (including output after EOF was reached) is
            # matched again in original order.
            self.assertEqual(
                p.expect_exact(BRANCH_SECRET, timeout=5), 0)
            self.assertEqual(p.expect_exact(GOOD_MARK, timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()

        data = log.getvalue()
        # The private judgment from the rolled-back probe survives: the
        # secret span is never logged, even though it was re-matched
        # publicly after rollback.
        self.assertNotIn(BRANCH_SECRET.encode(), data)
        self.assertNotIn(b'BRANCH-START', data)
        # The retried public tail is logged exactly once.
        self.assertIn(GOOD_MARK.encode(), data)
        self.assertIn(b'BRANCH-TAIL', data)
        self.assertEqual(data.count(GOOD_MARK.encode()), 1)

    def test_close_with_open_transaction_rolls_it_back(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        tx = p.begin_expect_audit()
        self.assertEqual(p.expect_exact('READY', timeout=5), 0)
        p.close()

        # The probe batch was discarded and the transaction ended.
        self.assertEqual(log.getvalue(), b'')
        with self.assertRaises(RuntimeError):
            tx.rollback()
        with self.assertRaises(RuntimeError):
            tx.commit()

    def test_direct_read_nonblocking_forbidden_during_transaction(self):
        p = fixture_spawn('timeout', hold=3)
        try:
            tx = p.begin_expect_audit()
            with self.assertRaises(RuntimeError):
                p.read_nonblocking(timeout=0.2)
            # Expect-driven reads inside the transaction still work.
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
            tx.rollback()
            # Once the transaction is gone the guard no longer applies;
            # the call must not raise RuntimeError (it may return data or
            # raise TIMEOUT/EOF depending on timing).
            try:
                p.read_nonblocking(timeout=1)
            except (pexpect.TIMEOUT, pexpect.EOF):
                pass
        finally:
            p.close()

    def test_transaction_context_manager_rolls_back_uncommitted(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            with p.begin_expect_audit() as tx:
                self.assertEqual(p.expect_exact('READY', timeout=5), 0)
                self.assertFalse(tx._ended)
            self.assertTrue(tx._ended)
            self.assertEqual(log.getvalue(), b'')
            with self.assertRaises(RuntimeError):
                tx.commit()
        finally:
            p.close()

    def test_send_logging_is_not_deferred_by_transaction(self):
        logfile = io.BytesIO()
        sendlog = io.BytesIO()
        p = fixture_spawn('interactive', logfile=logfile, logfile_send=sendlog)
        try:
            p.expect_exact('AUDIT-PROMPT>', timeout=5)
            tx = p.begin_expect_audit()
            p.sendline('alice')
            # Sends and their logs behave exactly as outside a probe and
            # are written immediately rather than held until commit.
            self.assertIn(b'alice', sendlog.getvalue())
            self.assertIn(b'alice', logfile.getvalue())

            self.assertEqual(p.expect_exact('AUDIT-ECHO:alice', timeout=5), 0)
            self.assertEqual(p.expect_exact('AUDIT-DONE', timeout=5), 0)
            tx.commit()
        finally:
            p.close()
        self.assertIn(b'AUDIT-ECHO:alice', logfile.getvalue())

    def test_text_mode_transaction_rollback(self):
        log = io.StringIO()
        p = fixture_spawn('branch', encoding='utf-8', logfile=log)
        try:
            self.assertEqual(p.expect_exact('READY', timeout=5), 0)
            tx = p.begin_expect_audit()
            self.assertEqual(
                p.expect_exact(BRANCH_SECRET, timeout=5, private=True), 0)
            with self.assertRaises(pexpect.EOF):
                p.expect_exact('NO-SUCH-MARK', timeout=2)
            tx.rollback()
            self.assertEqual(p.after, 'READY')
            self.assertEqual(
                p.expect_exact(BRANCH_SECRET, timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()
        data = log.getvalue()
        self.assertNotIn(BRANCH_SECRET, data)
        self.assertIn(GOOD_MARK, data)


class AuditAsyncTests(PexpectTestCase.AsyncPexpectTestCase):

    async def test_async_text_mode_mixed_with_sync_and_private(self):
        log = io.StringIO()
        p = fixture_spawn('script', encoding='utf-8', logfile=log)
        try:
            # Async wait first, then a synchronous wait, then async private
            # and public waits: the buffers/transport must stay coherent.
            self.assertEqual(
                await p.expect_exact('SCRIPT-START', async_=True), 0)
            self.assertEqual(p.expect_exact('PUBLIC-LINE-ONE', timeout=5), 0)
            self.assertEqual(
                await p.expect_exact(SECRET, async_=True, private=True), 0)
            self.assertEqual(
                await p.expect_exact('PUBLIC-LINE-TWO', async_=True), 0)
            await p.expect(pexpect.EOF, async_=True)
        finally:
            p.close()
        data = log.getvalue()
        self.assertNotIn(SECRET, data)
        self.assertNotIn('SECRET-LINE', data)
        for token in ('SCRIPT-START', 'PUBLIC-LINE-ONE', 'PUBLIC-LINE-TWO',
                      'SCRIPT-END'):
            self.assertIn(token, data)

    async def test_async_bytes_private_timeout_suppresses(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            idx = await p.expect_exact(
                ['PATTERN-THAT-NEVER-ARRIVES', pexpect.TIMEOUT],
                timeout=0.4, async_=True, private=True)
            self.assertEqual(idx, 1)
            # A synchronous wait afterwards reuses the buffered output.
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertEqual(log.getvalue(), b'', log.getvalue())

    async def test_async_private_cancellation_suppresses_read_output(self):
        log = io.BytesIO()
        p = fixture_spawn('timeout', logfile=log, hold=3)
        try:
            coro = p.expect_exact('PATTERN-THAT-NEVER-ARRIVES',
                                  timeout=30, async_=True, private=True)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(coro, timeout=0.4)
            # Let the cancelled transport callback settle.
            await asyncio.sleep(0.1)
            self.assertEqual(
                p.expect_exact('PENDING-BEFORE-TIMEOUT', timeout=2), 0)
        finally:
            p.close()
        self.assertEqual(log.getvalue(), b'', log.getvalue())

    async def test_async_transaction_rollback_then_async_rematch(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            tx = p.begin_expect_audit()
            self.assertEqual(
                await p.expect_exact('READY', async_=True), 0)
            tx.rollback()
            self.assertEqual(log.getvalue(), b'')
            # The rebuilt stream matches from the buffer without needing a
            # fresh read; the retried public wait delivers the log.
            self.assertEqual(
                await p.expect_exact('READY', async_=True), 0)
            self.assertIn(b'READY', log.getvalue())
        finally:
            p.close()

    async def test_async_commit_with_private_inside(self):
        log = io.BytesIO()
        p = fixture_spawn('branch', logfile=log)
        try:
            tx = p.begin_expect_audit()
            await p.expect_exact('READY', async_=True)
            await p.expect_exact(BRANCH_SECRET, async_=True, private=True)
            tx.commit()
            data = log.getvalue()
            self.assertIn(b'READY', data)
            self.assertNotIn(BRANCH_SECRET.encode(), data)
            # Progress kept after commit: the next marker is still there.
            self.assertEqual(
                p.expect_exact(GOOD_MARK, timeout=5), 0)
            p.expect(pexpect.EOF, timeout=5)
        finally:
            p.close()


if __name__ == '__main__':
    unittest.main()
