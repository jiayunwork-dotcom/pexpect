"""Expect-audit transactions and private waits.

This module implements the opt-in auditing layer used by
:class:`pexpect.spawn` (and the other :class:`~pexpect.spawnbase.SpawnBase`
subclasses) when the spawn is created with ``audit_expect=True``.

Two related features live here:

* **Private waits** -- ``expect(..., private=True)`` (and the matching
  keyword on :meth:`~pexpect.spawnbase.SpawnBase.expect_exact` and
  :meth:`~pexpect.spawnbase.SpawnBase.expect_list`) consume child output
  that is never copied to ``logfile`` or ``logfile_read``.  A private wait
  that times out (or is cancelled) also suppresses the output it had already
  read but not consumed.
* **Expect-audit transactions** --
  :meth:`~pexpect.spawnbase.SpawnBase.begin_expect_audit` returns an
  :class:`ExpectAuditTransaction`.  While the transaction is open the
  expects inside it behave exactly as usual (same indices and
  ``before``/``after``/``match``/``match_index`` attributes), but their
  read logs are held back.  :meth:`ExpectAuditTransaction.commit` keeps the
  matching progress and delivers the held public log records;
  :meth:`ExpectAuditTransaction.rollback` discards the held logs, restores
  the four result attributes and the consumption position to the start of
  the probe, and leaves every byte read during the probe matchable again in
  its original order.  Output that a private wait judged during the probe
  stays suppressed even after a rollback.

The implementation keeps a small privacy mask (one flag per character of
the canonical pending ``_before`` buffer) next to the buffer bookkeeping in
:class:`~pexpect.expect.Expecter`, so log records can be split around bytes
that were previously judged private.
"""


class ExpectAuditTransaction(object):
    """A tentative probe (branch trial) against a spawned child.

    Instances are created by
    :meth:`pexpect.spawnbase.SpawnBase.begin_expect_audit`; do not
    construct one directly.

    Call :meth:`commit` to keep the progress made by the expects run inside
    the probe and flush their held public read logs, or :meth:`rollback` to
    abandon the branch and restore the spawn to the state at the start of
    the probe.  Both methods return ``None`` and raise
    :class:`RuntimeError` if called more than once (or after the owning
    child was closed, which rolls the transaction back automatically).
    """

    def __init__(self, spawn):
        self._spawn = spawn
        self._ended = False

        # Snapshot of the user-visible result attributes and of the
        # canonical pending buffer at the moment the probe started.
        self._snapshot = {
            'before': spawn.before,
            'after': spawn.after,
            'match': spawn.match,
            'match_index': spawn.match_index,
            'before_text': spawn._before.getvalue(),
        }

        # Decoded chunks appended to the canonical ``_before`` buffer while
        # the transaction is open, in arrival order.  The rollback stream is
        # ``snapshot['before_text'] + join(_read_chunks)``.
        self._read_chunks = []

        # Privacy mask over the whole rollback stream R.  ``1`` marks a
        # character that has been judged private and must never be logged.
        # It starts as the spawn's current mask (private timeouts before the
        # probe may already have marked pending output).
        self._private_mask = bytearray(spawn._audit_mask)

        # Public read-log records (already split around private ranges)
        # produced inside the transaction; delivered by commit().
        self._pending_logs = []

        # Number of characters of R consumed by the probe's waits so far.
        self._cursor = 0

    # ------------------------------------------------------------------
    # Bookkeeping hooks used by SpawnBase / Expecter
    # ------------------------------------------------------------------

    def _note_read(self, data):
        """Record a decoded chunk appended to the pending stream."""
        self._read_chunks.append(data)
        self._private_mask.extend(b'\x00' * len(data))

    def _note_consume(self, length, private):
        """Record a consumption of ``length`` leading characters of R.

        Consumption advances the probe cursor.  When the wait was private
        the whole consumed range is marked private in the rollback mask.
        """
        start = self._cursor
        end = start + length
        if private and end <= len(self._private_mask):
            self._private_mask[start:end] = b'\x01' * length
        self._cursor = end

    def _note_private_pending(self, length):
        """Mark ``length`` currently-pending (read but unconsumed) chars private.

        This is used by private timeouts and async cancellations: those
        waits do not consume, so the cursor is not advanced.
        """
        start = self._cursor
        end = min(start + length, len(self._private_mask))
        if end > start:
            self._private_mask[start:end] = b'\x01' * (end - start)

    def _add_log(self, record):
        self._pending_logs.append(record)

    # ------------------------------------------------------------------
    # Public lifecycle
    # ------------------------------------------------------------------

    def commit(self):
        """Finish the probe successfully.

        Keeps the matching position and the ``before``/``after``/``match``/
        ``match_index`` values produced inside the probe and writes the
        held public read-log records (in original order, once each) to the
        spawn's ``logfile`` and ``logfile_read``.  Private output is never
        delivered.

        Returns ``None``.  Raises :class:`RuntimeError` if the transaction
        has already ended.
        """
        if self._ended:
            raise RuntimeError(
                "Expect audit transaction has already ended; commit() and "
                "rollback() may each be called at most once")
        self._spawn._audit_commit(self)
        self._ended = True
        return None

    def rollback(self):
        """Abandon the probe branch.

        Discards the held read-log records, restores the four result
        attributes and the matching (consumption) position to the state at
        the start of the probe, and rebuilds the pending output from the
        start snapshot plus every chunk read during the probe so that the
        output can be matched again in its original order -- including
        output after which EOF was reached.  Bytes judged private inside
        the probe remain permanently excluded from the logs.

        Returns ``None``.  Raises :class:`RuntimeError` if the transaction
        has already ended.
        """
        if self._ended:
            raise RuntimeError(
                "Expect audit transaction has already ended; commit() and "
                "rollback() may each be called at most once")
        self._spawn._audit_rollback(self)
        self._ended = True
        return None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        # Convenience for ``with child.begin_expect_audit() as tx:``: an
        # uncommitted probe is rolled back when the block exits.  Any
        # exception from the block propagates after the rollback.
        if not self._ended:
            self.rollback()
        return False

    def __repr__(self):
        state = 'ended' if self._ended else 'active'
        return '<%s %s on %r>' % (type(self).__name__, state, self._spawn)
