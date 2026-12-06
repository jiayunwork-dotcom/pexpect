from io import StringIO, BytesIO
import codecs
import os
import sys
import re
import errno
from .exceptions import ExceptionPexpect, EOF, TIMEOUT
from .expect import Expecter, searcher_string, searcher_re
from .audit import ExpectAuditTransaction
from .send_audit import SendAudit

PY3 = (sys.version_info[0] >= 3)
text_type = str if PY3 else unicode

class _NullCoder(object):
    """Pass bytes through unchanged."""
    @staticmethod
    def encode(b, final=False):
        return b

    @staticmethod
    def decode(b, final=False):
        return b

class SpawnBase(object):
    """A base class providing the backwards-compatible spawn API for Pexpect.

    This should not be instantiated directly: use :class:`pexpect.spawn` or
    :class:`pexpect.fdpexpect.fdspawn`.
    """
    encoding = None
    pid = None
    flag_eof = False

    def __init__(self, timeout=30, maxread=2000, searchwindowsize=None,
                 logfile=None, encoding=None, codec_errors='strict',
                 audit_expect=False):
        # audit_expect is a strict boolean switch. Validate before any
        # subclass starts the child process (see spawn.__init__).
        if not isinstance(audit_expect, bool):
            raise ValueError(
                "audit_expect must be a bool (True or False), got %s: %r"
                % (type(audit_expect).__name__, audit_expect))
        self.audit_expect = audit_expect

        self.stdin = sys.stdin
        self.stdout = sys.stdout
        self.stderr = sys.stderr

        self.searcher = None
        self.ignorecase = False
        self.before = None
        self.after = None
        self.match = None
        self.match_index = None
        self.terminated = True
        self.exitstatus = None
        self.signalstatus = None
        # status returned by os.waitpid
        self.status = None
        # the child file descriptor is initially closed
        self.child_fd = -1
        self.timeout = timeout
        self.delimiter = EOF
        self.logfile = logfile
        # input from child (read_nonblocking)
        self.logfile_read = None
        # output to send (send, sendline)
        self.logfile_send = None
        # max bytes to read at one time into buffer
        self.maxread = maxread
        # Data before searchwindowsize point is preserved, but not searched.
        self.searchwindowsize = searchwindowsize
        # Delay used before sending data to child. Time in seconds.
        # Set this to None to skip the time.sleep() call completely.
        self.delaybeforesend = 0.05
        # Used by close() to give kernel time to update process status.
        # Time in seconds.
        self.delayafterclose = 0.1
        # Used by terminate() to give kernel time to update process status.
        # Time in seconds.
        self.delayafterterminate = 0.1
        # Delay in seconds to sleep after each call to read_nonblocking().
        # Set this to None to skip the time.sleep() call completely: that
        # would restore the behavior from pexpect-2.0 (for performance
        # reasons or because you don't want to release Python's global
        # interpreter lock).
        self.delayafterread = 0.0001
        self.softspace = False
        self.name = '<' + repr(self) + '>'
        self.closed = True

        # Unicode interface
        self.encoding = encoding
        self.codec_errors = codec_errors
        if encoding is None:
            # bytes mode (accepts some unicode for backwards compatibility)
            self._encoder = self._decoder = _NullCoder()
            self.string_type = bytes
            self.buffer_type = BytesIO
            self.crlf = b'\r\n'
            if PY3:
                self.allowed_string_types = (bytes, str)
                self.linesep = os.linesep.encode('ascii')
                def write_to_stdout(b):
                    try:
                        return sys.stdout.buffer.write(b)
                    except AttributeError:
                        # If stdout has been replaced, it may not have .buffer
                        return sys.stdout.write(b.decode('ascii', 'replace'))
                self.write_to_stdout = write_to_stdout
            else:
                self.allowed_string_types = (basestring,)  # analysis:ignore
                self.linesep = os.linesep
                self.write_to_stdout = sys.stdout.write
        else:
            # unicode mode
            self._encoder = codecs.getincrementalencoder(encoding)(codec_errors)
            self._decoder = codecs.getincrementaldecoder(encoding)(codec_errors)
            self.string_type = text_type
            self.buffer_type = StringIO
            self.crlf = u'\r\n'
            self.allowed_string_types = (text_type, )
            if PY3:
                self.linesep = os.linesep
            else:
                self.linesep = os.linesep.decode('ascii')
            # This can handle unicode in both Python 2 and 3
            self.write_to_stdout = sys.stdout.write
        # storage for async transport
        self.async_pw_transport = None
        # This is the read buffer. See maxread.
        self._buffer = self.buffer_type()
        # The buffer may be trimmed for efficiency reasons.  This is the
        # untrimmed buffer, used to create the before attribute.
        self._before = self.buffer_type()

        # ---- expect audit / private-wait machinery --------------------
        # Privacy mask aligned one flag per character with self._before:
        # a 1 marks output that must never be written to a read log.
        # It is empty and the hooks below are inert when audit_expect is
        # False, preserving the historical read-time logging behavior.
        self._audit_mask = bytearray()
        # The active ExpectAuditTransaction, or None.
        self._audit_tx = None
        # True while an Expecter loop is reading on behalf of an expect
        # call (so its own read_nonblocking() may bypass the direct-read
        # guard that applies while a transaction is open).
        self._audit_expect_read_active = False

        # ---- send audit machinery -------------------------------------
        # The SendAudit manager installed by enable_send_audit(), or None
        # when byte-level send auditing is off.  When None the send paths
        # take their historical, unchanged code paths (including full
        # command logging and transport-specific writes such as
        # socket.sendall).
        self._send_audit = None

    def _log(self, s, direction):
        if self.logfile is not None:
            self.logfile.write(s)
            self.logfile.flush()
        second_log = self.logfile_send if (direction=='send') else self.logfile_read
        if second_log is not None:
            second_log.write(s)
            second_log.flush()

    # ------------------------------------------------------------------
    # Expect audit transactions and private waits
    #
    # When audit_expect is False (the default) all of the hooks below are
    # inert and reads are logged immediately, exactly as in upstream
    # pexpect.  When it is True, read logging is deferred until output is
    # consumed by an expect wait:
    #
    #   * a public wait logs the consumable (non-private) runs of the
    #     consumed span, in original order, once to logfile and
    #     logfile_read;
    #   * a private wait never logs its consumed span;
    #   * a timeout / async cancellation consumes nothing, but a private
    #     one marks all already-read pending output as permanently private;
    #   * an open transaction diverts log records into the transaction and
    #     records the chunks read so rollback can rebuild the stream.
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_private(private, audit_expect):
        if not isinstance(private, bool):
            raise ValueError(
                "private must be a bool (True or False), got %s: %r"
                % (type(private).__name__, private))
        if private and not audit_expect:
            raise ValueError(
                "private=True is only supported when the spawn was created "
                "with audit_expect=True")

    def _audit_check_direct_read(self):
        """Guard direct ``read_nonblocking()`` calls during a probe.

        Expect loops set ``_audit_expect_read_active`` around their own
        read, so only caller-initiated reads are rejected.
        """
        if self._audit_tx is not None and not self._audit_expect_read_active:
            raise RuntimeError(
                "read_nonblocking() was called directly while an expect "
                "audit transaction is active. Drive the probe with "
                "expect(), expect_exact() or expect_list(), then call "
                "commit() or rollback() on the transaction")

    def _audit_log_read(self, s):
        """Log decoded child output at the read boundary.

        In audit mode logging is deferred to consumption (see
        :meth:`_audit_consume`); otherwise this is the historical
        immediate ``_log(s, 'read')`` call.
        """
        if self.audit_expect:
            return
        self._log(s, 'read')

    def _audit_data_written(self, data):
        """Account for decoded output appended to the canonical ``_before``.

        Keeps the privacy mask aligned with ``_before`` and records the
        chunk in the active transaction's rollback stream.
        """
        if not self.audit_expect:
            return
        self._audit_mask.extend(b'\x00' * len(data))
        tx = self._audit_tx
        if tx is not None:
            tx._note_read(data)

    def _audit_public_runs(self, text, length):
        """Return the non-private slices of ``text[:length]`` in order."""
        mask = self._audit_mask
        runs = []
        i = 0
        while i < length:
            if mask[i]:
                i += 1
                continue
            j = i + 1
            while j < length and not mask[j]:
                j += 1
            runs.append(text[i:j])
            i = j
        return runs

    def _audit_emit_read(self, record):
        """Deliver one public read-log record now or queue it for commit."""
        tx = self._audit_tx
        if tx is not None:
            tx._add_log(record)
        else:
            self._log(record, 'read')

    def _audit_consume(self, text, private):
        """Account for a contiguous prefix of pending output being consumed.

        ``text`` is the consumed output: ``before + after`` on a match and
        ``before`` on EOF (which consumes every remaining byte).  The first
        ``len(text)`` entries of ``_audit_mask`` hold privacy judgments that
        already applied to that prefix (from an earlier private timeout or
        from a rolled-back probe).
        """
        if not self.audit_expect:
            return
        length = len(text)
        mask = self._audit_mask
        if length > len(mask):
            # Defensive alignment for any read path that wrote _before
            # without going through _audit_data_written.
            mask.extend(b'\x00' * (length - len(mask)))

        tx = self._audit_tx
        if private:
            # This wait itself judges the whole consumed span private.
            if tx is not None:
                tx._note_consume(length, True)
            mask[:length] = b'\x01' * length
        else:
            if tx is not None:
                tx._note_consume(length, False)
            # Log only the recordable runs, preserving original order.
            for run in self._audit_public_runs(text, length):
                if run:
                    self._audit_emit_read(run)

        # Expecter has replaced _before with the unconsumed tail; drop the
        # mask prefix so the mask stays aligned with the new buffer.
        del mask[:length]

    def _audit_timeout(self, private):
        """Account for a wait that ended without consuming output.

        Covers both a raised TIMEOUT and a TIMEOUT pattern returned as an
        index.  A private timeout/cancellation suppresses all output that
        has already been read but remains unconsumed.
        """
        if not self.audit_expect:
            return
        pending = len(self._before.getvalue())
        mask = self._audit_mask
        if pending > len(mask):
            mask.extend(b'\x00' * (pending - len(mask)))
        if private and pending:
            mask[:pending] = b'\x01' * pending
            tx = self._audit_tx
            if tx is not None:
                tx._note_private_pending(pending)

    def _audit_cancelled(self, private):
        """Async wait was cancelled before any consumption."""
        self._audit_timeout(private)

    def begin_expect_audit(self):
        """Begin a tentative probe (audit transaction) of the child stream.

        Returns an :class:`~pexpect.audit.ExpectAuditTransaction`; use
        ``tx.commit()`` to keep the branch and deliver the held logs or
        ``tx.rollback()`` to discard it and restore the starting state.

        Raises :class:`RuntimeError` when audit support was not enabled
        with ``audit_expect=True`` at construction or when a transaction is
        already active.
        """
        if not self.audit_expect:
            raise RuntimeError(
                "begin_expect_audit() requires a spawn created with "
                "audit_expect=True")
        if self._audit_tx is not None:
            raise RuntimeError(
                "an expect audit transaction is already active; call "
                "commit() or rollback() on the existing transaction first")
        tx = ExpectAuditTransaction(self)
        self._audit_tx = tx
        return tx

    def _audit_commit(self, tx):
        if self._audit_tx is not tx:
            raise RuntimeError(
                "the transaction is not the active expect audit transaction")
        # Deliver the held public read logs in original order, once each,
        # to both logfile and logfile_read (via the normal _log path).
        for record in tx._pending_logs:
            self._log(record, 'read')
        tx._pending_logs = []
        self._audit_tx = None
        # Buffer position and the four result attributes are intentionally
        # left exactly as the probe's last wait left them: progress kept.

    def _audit_rollback(self, tx):
        if self._audit_tx is not tx:
            raise RuntimeError(
                "the transaction is not the active expect audit transaction")
        snapshot = tx._snapshot

        # Rebuild the pending stream as the start snapshot plus every
        # chunk read during the probe, so probe output is matchable again
        # in original order (even after EOF).
        start_text = snapshot['before_text']
        if isinstance(start_text, bytes):
            stream = start_text + b''.join(tx._read_chunks)
        else:
            stream = start_text + ''.join(tx._read_chunks)

        self._before = self.buffer_type()
        self._before.write(stream)
        self._buffer = self.buffer_type()
        self._buffer.write(stream)

        # Restore the privacy mask computed for the rebuilt stream; private
        # judgments made during the probe survive the rollback.
        mask = bytearray(tx._private_mask)
        if len(mask) < len(stream):
            mask.extend(b'\x00' * (len(stream) - len(mask)))
        elif len(mask) > len(stream):
            del mask[len(stream):]
        self._audit_mask = mask

        # Restore the four result attributes to their start values.
        self.before = snapshot['before']
        self.after = snapshot['after']
        self.match = snapshot['match']
        self.match_index = snapshot['match_index']

        tx._pending_logs = []
        self._audit_tx = None

    def _audit_close(self):
        """Withdraw an unfinished transaction when the child is closed."""
        tx = self._audit_tx
        if tx is None:
            return
        try:
            tx.rollback()
        except RuntimeError:
            # The transaction may have been ended concurrently; just make
            # sure the spawn no longer references it.
            self._audit_tx = None

    # ------------------------------------------------------------------
    # Send audit (actual-transport-byte accounting)
    #
    # Unlike logfile_send, which records the whole string handed to
    # send()/sendline() before the transport write, the send audit only
    # accounts for the prefix the transport actually accepts.  The
    # SendAudit manager queues those prefixes and delivers them in send
    # order to a user sink when flush_send_audit() is called.  The feature
    # is strictly opt-in: with _send_audit is None every send path is the
    # historical one.
    # ------------------------------------------------------------------

    def enable_send_audit(self, sink, max_pending):
        """Enable byte-level auditing of ``send``/``sendline`` traffic.

        ``sink`` must be callable.  It is invoked by
        :meth:`flush_send_audit` with one ``bytes`` argument holding the
        unacknowledged bytes finished sending since the previous flush, in
        send order, and must return the number of leading bytes it
        accepted (a prefix).  The accepted prefix is not delivered again;
        the remainder is offered again on the next flush.

        ``max_pending`` is a positive integer (a :class:`bool` is rejected
        even though ``bool`` is an ``int`` subclass) bounding the total
        number of bytes that are already written but not yet acknowledged
        plus the full encoded size of a send currently in flight.  A send
        that does not fit raises :class:`BlockingIOError` before touching
        the transport.

        Returns ``None``.  Raises :class:`TypeError` if ``sink`` is not
        callable, :class:`ValueError` if ``max_pending`` is not a positive
        integer (booleans included), and :class:`RuntimeError` if send
        auditing is already enabled on this instance.
        """
        if self._send_audit is not None:
            raise RuntimeError(
                "send audit has already been enabled on this %s; "
                "enable_send_audit() may be called at most once per "
                "instance" % type(self).__name__)
        if not callable(sink):
            raise TypeError(
                "send audit sink must be callable (a function or other "
                "callable object accepting bytes and returning the number "
                "of prefix bytes accepted), got %s: %r"
                % (type(sink).__name__, sink))
        if (isinstance(max_pending, bool)
                or not isinstance(max_pending, int)
                or max_pending <= 0):
            raise ValueError(
                "max_pending must be a positive integer (booleans are not "
                "accepted), got %s: %r"
                % (type(max_pending).__name__, max_pending))
        self._send_audit = SendAudit(sink, max_pending)
        return None

    def flush_send_audit(self):
        """Deliver queued actually-written send bytes to the audit sink.

        Takes the bytes whose sends had finished and were still
        unacknowledged at the start of the call, hands them to the sink as
        one ``bytes`` batch in send order, and returns the number of bytes
        the sink acknowledged (its returned prefix count).  Returns ``0``
        when there is nothing to deliver.  A sink that acknowledges only a
        prefix leaves the remainder queued for the next call; a sink
        exception propagates unchanged and acknowledges nothing.

        Raises :class:`RuntimeError` if send auditing was never enabled or
        if another flush round is already in progress.  Sends are not
        blocked while the sink runs; bytes sent during a flush wait for
        the next round.
        """
        audit = self._send_audit
        if audit is None:
            raise RuntimeError(
                "flush_send_audit() requires enable_send_audit(sink, "
                "max_pending) to have been called on this %s first"
                % type(self).__name__)
        return audit.flush()

    def _send_audit_write(self, encoded, transport_write):
        """Route one encoded send through the audit manager.

        ``transport_write`` is the subclass-specific single write call
        (``os.write``, ``stdin.write`` or ``socket.send``).  The manager
        applies the pending credit bound, invokes the write exactly once
        under the send serialization lock, records only the accepted
        prefix and returns the accepted byte count.
        """
        return self._send_audit.send_bytes(encoded, transport_write)

    # For backwards compatibility, in bytes mode (when encoding is None)
    # unicode is accepted for send and expect. Unicode mode is strictly unicode
    # only.
    def _coerce_expect_string(self, s):
        if self.encoding is None and not isinstance(s, bytes):
            return s.encode('ascii')
        return s

    # In bytes mode, regex patterns should also be of bytes type
    def _coerce_expect_re(self, r):
        p = r.pattern
        if self.encoding is None and not isinstance(p, bytes):
            return re.compile(p.encode('utf-8'))
        # And vice-versa
        elif self.encoding is not None and isinstance(p, bytes):
            return re.compile(p.decode('utf-8'))
        return r

    def _coerce_send_string(self, s):
        if self.encoding is None and not isinstance(s, bytes):
            return s.encode('utf-8')
        return s

    def _get_buffer(self):
        return self._buffer.getvalue()

    def _set_buffer(self, value):
        self._buffer = self.buffer_type()
        self._buffer.write(value)

    # This property is provided for backwards compatibility (self.buffer used
    # to be a string/bytes object)
    buffer = property(_get_buffer, _set_buffer)

    def read_nonblocking(self, size=1, timeout=None):
        """This reads data from the file descriptor.

        This is a simple implementation suitable for a regular file. Subclasses using ptys or pipes should override it.

        The timeout parameter is ignored.
        """

        try:
            s = os.read(self.child_fd, size)
        except OSError as err:
            if err.args[0] == errno.EIO:
                # Linux-style EOF
                self.flag_eof = True
                raise EOF('End Of File (EOF). Exception style platform.')
            raise
        if s == b'':
            # BSD-style EOF
            self.flag_eof = True
            raise EOF('End Of File (EOF). Empty string style platform.')

        s = self._decoder.decode(s, final=False)
        self._audit_log_read(s)
        return s

    def _pattern_type_err(self, pattern):
        raise TypeError('got {badtype} ({badobj!r}) as pattern, must be one'
                        ' of: {goodtypes}, pexpect.EOF, pexpect.TIMEOUT'\
                        .format(badtype=type(pattern),
                                badobj=pattern,
                                goodtypes=', '.join([str(ast)\
                                    for ast in self.allowed_string_types])
                                )
                        )

    def compile_pattern_list(self, patterns):
        '''This compiles a pattern-string or a list of pattern-strings.
        Patterns must be a StringType, EOF, TIMEOUT, SRE_Pattern, or a list of
        those. Patterns may also be None which results in an empty list (you
        might do this if waiting for an EOF or TIMEOUT condition without
        expecting any pattern).

        This is used by expect() when calling expect_list(). Thus expect() is
        nothing more than::

             cpl = self.compile_pattern_list(pl)
             return self.expect_list(cpl, timeout)

        If you are using expect() within a loop it may be more
        efficient to compile the patterns first and then call expect_list().
        This avoid calls in a loop to compile_pattern_list()::

             cpl = self.compile_pattern_list(my_pattern)
             while some_condition:
                ...
                i = self.expect_list(cpl, timeout)
                ...
        '''

        if patterns is None:
            return []
        if not isinstance(patterns, list):
            patterns = [patterns]

        # Allow dot to match \n
        compile_flags = re.DOTALL
        if self.ignorecase:
            compile_flags = compile_flags | re.IGNORECASE
        compiled_pattern_list = []
        for idx, p in enumerate(patterns):
            if isinstance(p, self.allowed_string_types):
                p = self._coerce_expect_string(p)
                compiled_pattern_list.append(re.compile(p, compile_flags))
            elif p is EOF:
                compiled_pattern_list.append(EOF)
            elif p is TIMEOUT:
                compiled_pattern_list.append(TIMEOUT)
            elif isinstance(p, type(re.compile(''))):
                p = self._coerce_expect_re(p)
                compiled_pattern_list.append(p)
            else:
                self._pattern_type_err(p)
        return compiled_pattern_list

    def expect(self, pattern, timeout=-1, searchwindowsize=-1, async_=False,
               private=False, **kw):
        '''This seeks through the stream until a pattern is matched. The
        pattern is overloaded and may take several types. The pattern can be a
        StringType, EOF, a compiled re, or a list of any of those types.
        Strings will be compiled to re types. This returns the index into the
        pattern list. If the pattern was not a list this returns index 0 on a
        successful match. This may raise exceptions for EOF or TIMEOUT. To
        avoid the EOF or TIMEOUT exceptions add EOF or TIMEOUT to the pattern
        list. That will cause expect to match an EOF or TIMEOUT condition
        instead of raising an exception.

        If you pass a list of patterns and more than one matches, the first
        match in the stream is chosen. If more than one pattern matches at that
        point, the leftmost in the pattern list is chosen. For example::

            # the input is 'foobar'
            index = p.expect(['bar', 'foo', 'foobar'])
            # returns 1('foo') even though 'foobar' is a "better" match

        Please note, however, that buffering can affect this behavior, since
        input arrives in unpredictable chunks. For example::

            # the input is 'foobar'
            index = p.expect(['foobar', 'foo'])
            # returns 0('foobar') if all input is available at once,
            # but returns 1('foo') if parts of the final 'bar' arrive late

        When a match is found for the given pattern, the class instance
        attribute *match* becomes an re.MatchObject result.  Should an EOF
        or TIMEOUT pattern match, then the match attribute will be an instance
        of that exception class.  The pairing before and after class
        instance attributes are views of the data preceding and following
        the matching pattern.  On general exception, class attribute
        *before* is all data received up to the exception, while *match* and
        *after* attributes are value None.

        When the keyword argument timeout is -1 (default), then TIMEOUT will
        raise after the default value specified by the class timeout
        attribute. When None, TIMEOUT will not be raised and may block
        indefinitely until match.

        When the keyword argument searchwindowsize is -1 (default), then the
        value specified by the class maxread attribute is used.

        A list entry may be EOF or TIMEOUT instead of a string. This will
        catch these exceptions and return the index of the list entry instead
        of raising the exception. The attribute 'after' will be set to the
        exception type. The attribute 'match' will be None. This allows you to
        write code like this::

                index = p.expect(['good', 'bad', pexpect.EOF, pexpect.TIMEOUT])
                if index == 0:
                    do_something()
                elif index == 1:
                    do_something_else()
                elif index == 2:
                    do_some_other_thing()
                elif index == 3:
                    do_something_completely_different()

        instead of code like this::

                try:
                    index = p.expect(['good', 'bad'])
                    if index == 0:
                        do_something()
                    elif index == 1:
                        do_something_else()
                except EOF:
                    do_some_other_thing()
                except TIMEOUT:
                    do_something_completely_different()

        These two forms are equivalent. It all depends on what you want. You
        can also just expect the EOF if you are waiting for all output of a
        child to finish. For example::

                p = pexpect.spawn('/bin/ls')
                p.expect(pexpect.EOF)
                print p.before

        If you are trying to optimize for speed then see expect_list().

        On Python 3.4, or Python 3.3 with asyncio installed, passing
        ``async_=True``  will make this return an :mod:`asyncio` coroutine,
        which you can yield from to get the same result that this method would
        normally give directly. So, inside a coroutine, you can replace this code::

            index = p.expect(patterns)

        With this non-blocking form::

            index = yield from p.expect(patterns, async_=True)

        If the spawn was created with ``audit_expect=True``, pass
        ``private=True`` to keep the output consumed by this wait out of
        ``logfile`` and ``logfile_read`` (and, on timeout, the output
        already read but not consumed). See the ``audit_expect``
        documentation page for the full audit and transaction semantics.
        '''
        if 'async' in kw:
            async_ = kw.pop('async')
        if kw:
            raise TypeError("Unknown keyword arguments: {}".format(kw))

        self._validate_private(private, self.audit_expect)
        compiled_pattern_list = self.compile_pattern_list(pattern)
        return self.expect_list(compiled_pattern_list,
                timeout, searchwindowsize, async_, private)

    def expect_list(self, pattern_list, timeout=-1, searchwindowsize=-1,
                    async_=False, private=False, **kw):
        '''This takes a list of compiled regular expressions and returns the
        index into the pattern_list that matched the child output. The list may
        also contain EOF or TIMEOUT(which are not compiled regular
        expressions). This method is similar to the expect() method except that
        expect_list() does not recompile the pattern list on every call. This
        may help if you are trying to optimize for speed, otherwise just use
        the expect() method.  This is called by expect().


        Like :meth:`expect`, passing ``async_=True`` will make this return an
        asyncio coroutine.

        If ``private=True`` is passed (only available when the spawn was
        created with ``audit_expect=True``), the output consumed by this
        wait is never written to ``logfile`` or ``logfile_read``; on
        timeout or async cancellation, output already read but not consumed
        is suppressed as well.
        '''
        self._validate_private(private, self.audit_expect)
        if timeout == -1:
            timeout = self.timeout
        if 'async' in kw:
            async_ = kw.pop('async')
        if kw:
            raise TypeError("Unknown keyword arguments: {}".format(kw))

        exp = Expecter(self, searcher_re(pattern_list), searchwindowsize,
                       private=private)
        if async_:
            from ._async import expect_async
            return expect_async(exp, timeout)
        else:
            return exp.expect_loop(timeout)

    def expect_exact(self, pattern_list, timeout=-1, searchwindowsize=-1,
                     async_=False, private=False, **kw):

        '''This is similar to expect(), but uses plain string matching instead
        of compiled regular expressions in 'pattern_list'. The 'pattern_list'
        may be a string; a list or other sequence of strings; or TIMEOUT and
        EOF.

        This call might be faster than expect() for two reasons: string
        searching is faster than RE matching and it is possible to limit the
        search to just the end of the input buffer.

        This method is also useful when you don't want to have to worry about
        escaping regular expression characters that you want to match.

        Like :meth:`expect`, passing ``async_=True`` will make this return an
        asyncio coroutine.

        The ``private`` keyword works as in :meth:`expect` and requires the
        spawn to have been created with ``audit_expect=True``.
        '''
        self._validate_private(private, self.audit_expect)
        if timeout == -1:
            timeout = self.timeout
        if 'async' in kw:
            async_ = kw.pop('async')
        if kw:
            raise TypeError("Unknown keyword arguments: {}".format(kw))

        if (isinstance(pattern_list, self.allowed_string_types) or
                pattern_list in (TIMEOUT, EOF)):
            pattern_list = [pattern_list]

        def prepare_pattern(pattern):
            if pattern in (TIMEOUT, EOF):
                return pattern
            if isinstance(pattern, self.allowed_string_types):
                return self._coerce_expect_string(pattern)
            self._pattern_type_err(pattern)

        try:
            pattern_list = iter(pattern_list)
        except TypeError:
            self._pattern_type_err(pattern_list)
        pattern_list = [prepare_pattern(p) for p in pattern_list]

        exp = Expecter(self, searcher_string(pattern_list), searchwindowsize,
                       private=private)
        if async_:
            from ._async import expect_async
            return expect_async(exp, timeout)
        else:
            return exp.expect_loop(timeout)

    def expect_loop(self, searcher, timeout=-1, searchwindowsize=-1):
        '''This is the common loop used inside expect. The 'searcher' should be
        an instance of searcher_re or searcher_string, which describes how and
        what to search for in the input.

        See expect() for other arguments, return value and exceptions. '''

        exp = Expecter(self, searcher, searchwindowsize)
        return exp.expect_loop(timeout)

    def read(self, size=-1):
        '''This reads at most "size" bytes from the file (less if the read hits
        EOF before obtaining size bytes). If the size argument is negative or
        omitted, read all data until EOF is reached. The bytes are returned as
        a string object. An empty string is returned when EOF is encountered
        immediately. '''

        if size == 0:
            return self.string_type()
        if size < 0:
            # delimiter default is EOF
            self.expect(self.delimiter)
            return self.before

        # I could have done this more directly by not using expect(), but
        # I deliberately decided to couple read() to expect() so that
        # I would catch any bugs early and ensure consistent behavior.
        # It's a little less efficient, but there is less for me to
        # worry about if I have to later modify read() or expect().
        # Note, it's OK if size==-1 in the regex. That just means it
        # will never match anything in which case we stop only on EOF.
        cre = re.compile(self._coerce_expect_string('.{%d}' % size), re.DOTALL)
        # delimiter default is EOF
        index = self.expect([cre, self.delimiter])
        if index == 0:
            ### FIXME self.before should be ''. Should I assert this?
            return self.after
        return self.before

    def readline(self, size=-1):
        '''This reads and returns one entire line. The newline at the end of
        line is returned as part of the string, unless the file ends without a
        newline. An empty string is returned if EOF is encountered immediately.
        This looks for a newline as a CR/LF pair (\\r\\n) even on UNIX because
        this is what the pseudotty device returns. So contrary to what you may
        expect you will receive newlines as \\r\\n.

        If the size argument is 0 then an empty string is returned. In all
        other cases the size argument is ignored, which is not standard
        behavior for a file-like object. '''

        if size == 0:
            return self.string_type()
        # delimiter default is EOF
        index = self.expect([self.crlf, self.delimiter])
        if index == 0:
            return self.before + self.crlf
        else:
            return self.before

    def __iter__(self):
        '''This is to support iterators over a file-like object.
        '''
        return iter(self.readline, self.string_type())

    def readlines(self, sizehint=-1):
        '''This reads until EOF using readline() and returns a list containing
        the lines thus read. The optional 'sizehint' argument is ignored.
        Remember, because this reads until EOF that means the child
        process should have closed its stdout. If you run this method on
        a child that is still running with its stdout open then this
        method will block until it timesout.'''

        lines = []
        while True:
            line = self.readline()
            if not line:
                break
            lines.append(line)
        return lines

    def fileno(self):
        '''Expose file descriptor for a file-like interface
        '''
        return self.child_fd

    def flush(self):
        '''This does nothing. It is here to support the interface for a
        File-like object. '''
        pass

    def isatty(self):
        """Overridden in subclass using tty"""
        return False

    # For 'with spawn(...) as child:'
    def __enter__(self):
        return self

    def __exit__(self, etype, evalue, tb):
        # We rely on subclasses to implement close(). If they don't, it's not
        # clear what a context manager should do.
        self.close()
