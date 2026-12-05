Expect audits and private waits
===============================

When Pexpect drives an interactive program it normally copies every chunk
read from the child to ``logfile`` and ``logfile_read`` **as it is read**.
That is exactly what you want for a faithful transcript, but two related
needs sometimes conflict with it:

* output may contain secrets (a password prompt reply, a token, a key) that
  must never reach an audit log;
* while exploring a conversation you may try a branch of ``expect`` calls
  that turns out to be a dead end; you want to withdraw that probe, restore
  the matching position and try another branch without the abandoned output
  being written to the audit log.

The opt-in **expect audit** layer provides both. Enable it with the
``audit_expect`` switch when creating the spawn::

    import pexpect

    child = pexpect.spawn('/bin/bash', audit_expect=True)

The switch accepts only a real :class:`bool` (``True``/``False``); any other
type (for example ``audit_expect=1``) raises :class:`ValueError` **before**
the child process is started. When the switch is absent or false, Pexpect
behaves exactly as before -- reads are logged immediately and the new
keywords described below are rejected.

.. note::

   The audit layer changes *when* read data is logged: with
   ``audit_expect=True`` the read boundary no longer writes to the logs.
   Logging happens when an expect wait **consumes** output. Matching and
   buffering themselves are unchanged.

Private waits
-------------

``expect``, ``expect_exact`` and ``expect_list`` all accept a
``private=False`` keyword argument. Pass ``private=True`` to mark the
output consumed by that wait as off the record::

    child = pexpect.spawn('ssh user@example.com', audit_expect=True,
                          logfile=open('session.log', 'wb'))
    child.expect('password:')
    child.sendline(my_password)
    # The password and the prompt output consumed by this wait are never
    # written to session.log or logfile_read.
    child.expect(r'\$\s*$', private=True)

The same keyword works with compiled pattern lists::

    compiled = child.compile_pattern_list([b'secret:', pexpect.EOF])
    index = child.expect_list(compiled, timeout=10, private=True)

Rules for a private wait:

* On a successful match, consumption runs from the beginning of the pending
  output through the end of the hit, including the matched text (that is
  ``child.before + child.after``). None of that span is ever logged.
* On EOF -- whether EOF is returned as a pattern-list index or raised as
  :class:`~pexpect.EOF` -- all remaining output is consumed and suppressed.
* On timeout (both when :class:`~pexpect.TIMEOUT` is raised and when
  ``TIMEOUT`` is a pattern in the list and its index is returned) nothing is
  consumed. If the wait was private, the output already read but still
  unconsumed is also marked private and is never logged, even if a later
  public wait matches it. The same applies to an asynchronous wait that is
  cancelled (for example by an outer ``asyncio.wait_for`` timeout).
* ``private`` itself must be a :class:`bool`; a non-boolean value raises
  :class:`ValueError` before any output is consumed. Passing
  ``private=True`` to a spawn created without ``audit_expect=True`` also
  raises :class:`ValueError` before consumption.

For a **public** wait (the default, or ``private=False``), the consumable
parts are written exactly once, in their original order, to both
``logfile`` and ``logfile_read`` through the usual ``_log`` path. Bytes that
were already judged private (for example by an earlier private timeout or by
a rolled-back probe) are skipped while logging, so a consumed span can be
logged as several contiguous runs without ever leaking private characters.

Data that was read ahead of the current match but lies after the hit stays
in the buffer and is left for the next wait; it is logged only when a later
public wait consumes it. Sending and the logging of sent data are
unchanged: ``send``/``sendline``/``sendcontrol`` still log immediately.

Audit transactions (branch probes)
----------------------------------

A *transaction* is a tentative probe of the child's output stream. Start
one with :meth:`~pexpect.spawnbase.SpawnBase.begin_expect_audit`::

    tx = child.begin_expect_audit()

It returns an :class:`~pexpect.audit.ExpectAuditTransaction`. Calling
``begin_expect_audit()`` raises :class:`RuntimeError` if the spawn was not
created with ``audit_expect=True`` or if a transaction is already active.

While the transaction is open you call the normal expect methods exactly as
usual -- synchronously or with ``async_=True``, in bytes or text mode, and
you may mix sync and async waits. The match index and the
``before``/``after``/``match``/``match_index`` attributes are produced
normally; the only difference is that read logs from public waits inside the
probe are held back instead of being written to the log files.

Finish the probe in one of two ways:

``tx.commit()``
    Keep the matching progress (buffers and the four result attributes stay
    as the probe's last wait left them) and deliver the held **public** log
    records to ``logfile`` and ``logfile_read``, in original order and each
    once. Output consumed by ``private=True`` waits is not delivered.
    Returns ``None``.

``tx.rollback()``
    Abandon the branch. The held log batch is discarded, the four result
    attributes and the matching/consumption position are restored to what
    they were when ``begin_expect_audit()`` was called, and the pending
    stream is rebuilt from the start snapshot plus every chunk read during
    the probe. The probe's output can therefore be matched again in its
    original order -- including output after which EOF was already
    received. Returns ``None``.

Two guarantees are worth calling out:

* A rollback does **not** undo privacy judgments. Output that a
  ``private=True`` wait judged during the probe stays forbidden from the
  logs afterwards; when the restored stream is matched again by a public
  wait, the private ranges are skipped.
* Both ``commit()`` and ``rollback()`` may be called at most once per
  transaction; a second call raises :class:`RuntimeError`. Closing the
  child with :meth:`~pexpect.spawn.close` withdraws any unfinished
  transaction (its logs are discarded and the transaction ends, so a later
  ``commit()``/``rollback()`` raises ``RuntimeError``).

While a transaction is open, calling :meth:`~pexpect.spawn.read_nonblocking`
directly on the child raises :class:`RuntimeError`; drive the probe through
the expect family so the snapshot and log accounting stay consistent.
Expect loops themselves are unaffected.

A typical probe-and-retry loop looks like this::

    child = pexpect.spawn('some-interactive-program', audit_expect=True,
                           logfile=open('audit.log', 'wb'))
    child.expect('menu>')

    # Probe one branch tentatively.
    tx = child.begin_expect_audit()
    try:
        child.sendline('choose secret branch')
        idx = child.expect(['READY-FOR-SECRET', 'ERROR', pexpect.TIMEOUT],
                           timeout=5, private=False)
        if idx != 0:
            raise RuntimeError('branch is dead')
        # Any secret the branch produced is kept out of the log.
        child.expect('TOKEN:', private=True)
        child.sendline(secret_value)
        child.expect('DONE')
    except Exception:
        tx.rollback()          # discard the probe logs and rewind position
    else:
        tx.commit()             # keep the branch and flush public logs

    # The stream is back at the menu position (plus everything the probe
    # read); try the other branch with ordinary expects.
    child.sendline('choose other branch')
    child.expect('MENU-AGAIN')

The transaction also works as a context manager; exiting the block without
an explicit ``commit()`` rolls the probe back::

    with child.begin_expect_audit() as tx:
        child.expect('MARKER')
        # ...if no commit() happened, __exit__ calls rollback()

Asynchronous and text mode
--------------------------

All of the above works with ``async_=True`` coroutines and with
``encoding='utf-8'`` (text mode). Synchronous and asynchronous waits may be
interleaved on the same spawn, just as in ordinary Pexpect usage::

    tx = child.begin_expect_audit()
    await child.expect_exact('prompt>', async_=True)
    child.sendline('answer')
    child.expect_exact('result')          # synchronous wait
    await child.expect(pexpect.EOF, async_=True)
    tx.commit()

For the async cancellation case, wrapping an async private wait in
``asyncio.wait_for`` and letting the outer timeout cancel the coroutine
marks the already-read pending output private in the same way as a timeout.

Tests and fixture
-----------------

The feature is covered by ``tests/test_audit.py``, which drives the
repository subprocess fixture ``tests/audit_fixture.py`` (modes:
``script``, ``branch``, ``timeout``, ``eof``, ``interactive`` and
``chunked``). Run it with::

    python -m unittest tests.test_audit -v
    # or, with pytest:
    pytest tests/test_audit.py

A small runnable demonstration lives in
``examples/audit_expect_demo.py``.

API reference
-------------

.. autoclass:: pexpect.audit.ExpectAuditTransaction
   :members: commit, rollback

.. automethod:: pexpect.spawnbase.SpawnBase.begin_expect_audit
