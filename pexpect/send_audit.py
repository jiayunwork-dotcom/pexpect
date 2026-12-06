"""Byte-level send audit for the Pexpect spawn transports.

The opt-in send audit answers one question that ordinary send logging cannot:
*which bytes actually reached the terminal, pipe or socket?*  The regular
``logfile`` / ``logfile_send`` logs still record the whole string that was
handed to :meth:`~pexpect.spawnbase.SpawnBase.send`, exactly as before, but
the audit layer only accounts for the prefix the transport write call
actually accepted -- which may be shorter than the encoded payload (a short
write, possibly splitting a multi-byte character).

A :class:`SendAudit` instance is created by
:meth:`pexpect.spawnbase.SpawnBase.enable_send_audit` and owned by one spawn
instance.  Its lifecycle is::

    audit = spawn.enable_send_audit(sink, max_pending)  # returns None
    spawn.send(data)          # returns the byte count the transport took
    spawn.sendline(line)      # body + newline are one audited send
    spawn.flush_send_audit()  # hand unacknowledged bytes to sink in order

The sink is a callable ``sink(bytes) -> int``.  Every flush hands it the
contiguous batch of bytes that had finished sending and were still
unacknowledged at the start of the flush, in send order, as a single
``bytes`` argument.  Its return value is the number of leading bytes it
accepted; the rest stays queued and is delivered again by the next flush
(concatenated with bytes sent later).  A sink exception means the callback
acknowledged nothing; the exception propagates unchanged and the queue is
left intact.

``max_pending`` is a hard credit bound on the total of (a) bytes already
written by the transport but not yet acknowledged by the sink and
(b) the full encoded payload of the send currently in progress (the worst
case for bytes an in-flight write may still accept).  A send whose encoded
payload would cross the bound raises :class:`BlockingIOError` before the
transport is touched.  A lock serializes the whole admit/write/record
sequence of sends on one spawn, so concurrent sends can neither exceed the
credit nor interleave their bytes.

The flush itself never holds the send lock while calling the sink, so a
slow or stuck sink does not block new sends as long as credit remains; the
new bytes simply wait for the next flush round.  Only one flush may run at
a time.
"""

import errno
import threading


class SendAudit(object):
    """Queue of actually-written send bytes with bounded pending credit.

    Instances are created by ``SpawnBase.enable_send_audit``; construct one
    directly only for unit testing the accounting in isolation.
    """

    def __init__(self, sink, max_pending):
        # The user-provided acknowledgment callback: bytes -> number of
        # leading bytes accepted.
        self._sink = sink
        self._max_pending = max_pending

        # Serializes send admission, the transport write and the audit
        # append.  Held for the duration of one send so two threads' write
        # calls (and therefore their byte ranges) cannot interleave.
        self._send_lock = threading.Lock()

        # Non-reentrant guard for flush rounds; acquired non-blockingly so
        # a second concurrent/re-entrant flush can be reported as
        # RuntimeError instead of blocking.
        self._flush_lock = threading.Lock()

        # Bytes written by the transport but not yet acknowledged by the
        # sink, concatenated in send order.  The prefix removed after a
        # successful sink callback is exactly the acknowledged prefix of
        # the flushed snapshot; bytes appended by sends during the callback
        # follow it and are never removed by that flush.
        self._pending = bytearray()

    @property
    def max_pending(self):
        """The configured pending-byte credit limit."""
        return self._max_pending

    def unacknowledged_count(self):
        """Number of recorded bytes still waiting for sink confirmation."""
        with self._send_lock:
            return len(self._pending)

    @staticmethod
    def _check_count(count, payload_len):
        """Normalize a transport/sink reported prefix count.

        Transport write APIs and well-behaved sinks report an integer in
        ``[0, payload_len]``.  Defensively clamp out-of-range values so a
        misbehaving callback can never delete or slice the queue backwards.
        """
        try:
            n = int(count)
        except (TypeError, ValueError):
            n = 0
        if n < 0:
            return 0
        if n > payload_len:
            return payload_len
        return n

    def send_bytes(self, data, write):
        """Admit one encoded payload and perform its single transport write.

        ``data`` is the fully encoded bytes of exactly one send
        (``sendline`` already includes its line separator).  ``write`` is
        the concrete transport callable, ``write(bytes) -> int`` (for
        example :func:`os.write`, ``FileIO.write`` or
        :meth:`socket.socket.send`).  It performs exactly one write call:
        a short prefix is returned and recorded, and the caller does not
        retry the remainder.

        Returns the number of bytes the transport accepted.  If ``write``
        raises, the exception is propagated unchanged; audit entries for
        every earlier completed write remain queued.

        Raises :class:`BlockingIOError` when ``len(self._pending) +
        len(data)`` exceeds ``max_pending``; in that case ``write`` is not
        called and no audit state changes.
        """
        payload = bytes(data)
        with self._send_lock:
            pending_len = len(self._pending)
            if pending_len + len(payload) > self._max_pending:
                raise BlockingIOError(
                    errno.EAGAIN,
                    "send audit pending limit is %d byte(s); %d byte(s) "
                    "are already written but unacknowledged and the "
                    "encoded send is %d byte(s) (remaining credit %d)"
                    % (self._max_pending, pending_len, len(payload),
                       max(0, self._max_pending - pending_len)))

            # The lock makes this the only in-flight send; reserving the
            # whole payload is the conservative bound on what the write
            # may accept.
            written = write(payload)
            n = self._check_count(written, len(payload))
            if n:
                # Only the actually accepted prefix is audited -- it may
                # end in the middle of a multibyte character.
                self._pending.extend(payload[:n])
            return n

    def flush(self):
        """Deliver all currently unacknowledged bytes to the sink once.

        The batch is the contiguous queue snapshot taken under the send
        lock before invoking the sink: it contains exactly the bytes from
        sends whose writes had finished and were still unacknowledged when
        the flush started (plus any earlier unacknowledged remainder).
        The sink is called with the whole batch in one call and its
        returned prefix count is removed from the queue.

        Returns the number of bytes acknowledged by this flush (0 when
        there was nothing to deliver).  Raises :class:`RuntimeError` if
        another flush round is already running, and propagates any
        exception raised by the sink unchanged (in which case nothing is
        acknowledged).
        """
        if not self._flush_lock.acquire(blocking=False):
            raise RuntimeError(
                "flush_send_audit() is already in progress on this spawn; "
                "wait for the running flush to return before calling it "
                "again")
        try:
            with self._send_lock:
                if not self._pending:
                    return 0
                # Snapshot the finished, unacknowledged stream.  A send
                # that was still inside its write when we contended for
                # the lock has completed by the time the lock is acquired
                # and its prefix is included; no send can append while
                # the snapshot is copied.
                batch = bytes(self._pending)

            # Invoke the sink without the send lock: sends may continue
            # while the sink is blocked.  Bytes appended after the snapshot
            # are not part of this callback and wait for the next flush.
            accepted = self._sink(batch)
            n = self._check_count(accepted, len(batch))

            if n:
                with self._send_lock:
                    # The snapshot was a prefix of the queue at flush
                    # start; later sends only appended after it.  Removing
                    # the first n bytes acknowledges exactly the sink's
                    # accepted prefix, including a prefix that splits a
                    # previous send's byte range.
                    del self._pending[:n]
            return n
        finally:
            self._flush_lock.release()
