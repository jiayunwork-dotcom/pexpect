Send audits (actual bytes sent)
===============================

Pexpect's ordinary send logs (``logfile`` and ``logfile_send``) record the
whole string passed to :meth:`~pexpect.spawnbase.SpawnBase.send` or
:meth:`~pexpect.spawnbase.SpawnBase.sendline` **before** the transport
write happens. That is convenient for a transcript, but it cannot answer a
more precise question: *which bytes did the terminal, pipe or socket
actually accept?* A ``os.write``/``send``/``FileIO.write`` call may accept
only a prefix -- a short write -- and the unwritten tail is simply not
sent (Pexpect never retries it inside one ``send`` call). The logged
command can therefore contain bytes that never left the process.

The opt-in **send audit** layer records exactly the accepted prefixes and
delivers them, in send order, to a sink you supply. It is available on
:class:`pexpect.spawn` (the PTY transport),
:class:`~pexpect.popen_spawn.PopenSpawn` (a subprocess pipe) and
:class:`~pexpect.socket_pexpect.SocketSpawn` (any socket).

Enabling the audit
------------------

Call :meth:`~pexpect.spawnbase.SpawnBase.enable_send_audit` once on a
spawn instance::

    import pexpect

    received = []

    def sink(data):
        received.append(data)
        return len(data)          # this sink accepts the whole batch

    child = pexpect.spawn('cat')
    child.enable_send_audit(sink, max_pending=65536)

    child.sendline('hello')
    n = child.flush_send_audit()  # hands b'hello\\n' to sink; returns 6
    assert received == [b'hello\\n']

The arguments are validated strictly:

* ``sink`` must be callable; anything else raises :class:`TypeError`.
* ``max_pending`` must be a positive :class:`int`. A :class:`bool` is
  rejected even though ``bool`` is an ``int`` subclass (so ``True`` is not
  accepted as ``1``); ``0``, negative numbers, floats and strings raise
  :class:`ValueError`.
* Enabling the audit a second time on the same instance raises
  :class:`RuntimeError`. There is no disable call: the audit stays active
  for the life of the spawn.
* ``enable_send_audit`` returns ``None``.

When the audit is not enabled, ``send``/``sendline`` and all logging behave
exactly as in earlier Pexpect releases, including the legacy
``SocketSpawn`` path that uses ``socket.sendall`` and reports the full
encoded length.

What ``send`` and ``sendline`` return
-------------------------------------

With the audit enabled, both methods return the number of bytes the
transport write actually accepted -- the same value the underlying write
call returned (``os.write`` for a PTY or ``fdspawn``, ``stdin.write`` for
``PopenSpawn``, ``socket.send`` for ``SocketSpawn``). A short write is
returned immediately; the remaining bytes are **not** sent automatically and
the call does not loop. ``sendline`` encodes the body and its line
separator as **one** payload and performs one write, so the body and
newline are a single audit send (this also applies to ``PopenSpawn``, whose
unaudited ``sendline`` historically issued two separate ``send`` calls).

Input coercion and encoding are unchanged: bytes mode accepts ``bytes``
and (for backwards compatibility) encodes ``str`` as UTF-8; text mode
(``encoding=...``) encodes ``str`` with the configured incremental
encoder and error handler. Audit bytes are the raw encoded bytes, so a
short prefix may end in the middle of a multi-byte character -- the lead
byte of a UTF-8 sequence is recorded on its own, exactly as written.

Only the accepted prefix of each write is queued for the sink. If the
transport raises, the original exception propagates unchanged (no
wrapping); audit entries for bytes from earlier completed writes remain
queued and can still be flushed. The failing write itself reports no
count through the standard transport APIs, so nothing is invented for it.

Confirming bytes with ``flush_send_audit``
------------------------------------------

Bytes are not pushed to the sink during ``send``; they accumulate in an
internal queue and are delivered by
:meth:`~pexpect.spawnbase.SpawnBase.flush_send_audit`::

    n = child.flush_send_audit()

The flush takes the bytes whose sends had finished and were still
unacknowledged at the start of the call, concatenates them in send order
and invokes the sink **once** with the resulting ``bytes`` batch. It
returns the number of bytes the sink acknowledged (its return value), or
``0`` when there was nothing to deliver (in which case the sink is not
called).

A sink is free to accept only a prefix of the batch. Its return value is
the number of leading bytes it took; those bytes are removed from the
queue and are never delivered again. The unacknowledged remainder is
offered by the next flush, concatenated with any bytes sent in the
meantime -- acknowledgement is applied to the ordered byte stream, so a
prefix confirmation may split a previous send's range anywhere, including
inside a character boundary that the transport short write already split.

If the sink raises, the callback is treated as having accepted zero bytes:
the exception propagates to the caller of ``flush_send_audit`` unchanged
and the whole batch stays queued for a later flush. A sink that returns
``0`` likewise leaves every byte queued.

Only one flush may run at a time. A second concurrent flush -- or a
re-entrant call from inside the sink -- raises :class:`RuntimeError`.
Calling ``flush_send_audit`` before ``enable_send_audit`` also raises
:class:`RuntimeError`.

The sink callback is invoked **without** the send lock. Consequently a
slow or blocked sink does not stall ``send`` calls: as long as the pending
credit (below) has room, new bytes are written and queued while the sink is
stuck, and those new bytes are left for the next flush round. The batch
currently inside the sink is never modified or redelivered by that flush.

Pending credit and concurrency
------------------------------

``max_pending`` bounds the total number of bytes accounted for by the audit
at any moment as:

* bytes already written to the transport but not yet acknowledged by the
  sink (the queue length), plus
* the full encoded size of the send currently in progress -- the worst
  case for bytes an in-flight write may still accept.

Before a write, the audit checks
``len(unacknowledged) + len(encoded_payload) > max_pending``. If the
payload does not fit in the remaining credit, ``send`` raises
:class:`BlockingIOError`` **before** the transport is called and before
any audit state changes; the encoder has already produced the payload
exactly as it would for a normal send. After a successful short write the
queue grows by the accepted prefix only, so the bound stays exact.
Confirming bytes through a flush removes them from the queue and releases
the credit.

A single lock serializes the complete admit/write/record sequence of every
send on one spawn instance. This gives two guarantees for multi-threaded
use:

* concurrent sends can never commit more than ``max_pending`` bytes;
* the byte ranges of two sends can never interleave at the transport --
  each send issues its single write call while holding the lock, and the
  audit queue preserves send-completion order.

Flush removal uses the same lock briefly, so a flush never observes a
half-appended send.

Interaction with the rest of Pexpect
------------------------------------

* ``logfile``, ``logfile_read`` and ``logfile_send`` keep their original
  behavior: sent strings are logged (as the coerced/encoded-input string
  path dictates) immediately, including the full command even when the
  audit later records only a short prefix.
* The read audit / expect-transaction machinery (``audit_expect=True``,
  ``begin_expect_audit`` and friends) is independent and unchanged; the two
  audit layers may be enabled together.
* The control-character helpers :meth:`~pexpect.spawn.sendcontrol`,
  :meth:`~pexpect.spawn.sendeof` and :meth:`~pexpect.spawn.sendintr` use
  the dedicated ptyprocess control path and its own logging; they do not
  go through ``send`` and therefore produce no send-audit bytes.
* ``write``/``writelines`` call ``send`` and are audited like any other
  send.

A complete example
------------------

The repository ships a runnable demonstration that drives the standard
subprocess fixture and a socketpair through the audit, including a
prefix-acknowledging sink and a quota rejection::

    python examples/send_audit_demo.py

A typical integration with an external auditor might look like::

    import json
    import pexpect

    audit_file = open('send-audit.ndjson', 'ab')
    state = {'offset': 0}

    def audit_sink(data):
        # Persist the batch; acknowledge only what was durably written.
        audit_file.write(data)
        audit_file.flush()
        os.fsync(audit_file.fileno())
        return len(data)

    child = pexpect.spawn('/bin/bash')
    child.enable_send_audit(audit_sink, max_pending=1 << 20)
    child.sendline('git push origin main')
    # ... interact with the child ...
    child.flush_send_audit()   # durably hand the actual sent bytes to sink

Tests
-----

The feature is covered by ``tests/test_send_audit.py``, which uses the
repository subprocess fixture ``tests/audit_fixture.py`` (``interactive``
mode), a real ``socket.socketpair`` with an echoing peer, and small
in-memory transport doubles for deterministic short-write, error and
concurrency scenarios. Run it with::

    python -m unittest tests.test_send_audit -v
    # or, with pytest:
    pytest tests/test_send_audit.py

API reference
-------------

.. autoclass:: pexpect.spawnbase.SpawnBase
   :members: enable_send_audit, flush_send_audit

.. autoclass:: pexpect.send_audit.SendAudit
   :members:
