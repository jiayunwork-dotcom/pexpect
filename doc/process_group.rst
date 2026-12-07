Process groups and descendant cleanup
=====================================

When Pexpect drives a local check -- a test runner, a build script, a
shell that launches workers -- the command you spawn can exit while
**descendant processes it started are still running**. Those descendants
may inherit the pseudo-terminal slave (for :class:`pexpect.spawn`) or the
pipe write end (for :class:`~pexpect.popen_spawn.PopenSpawn`) and keep it
open. Pexpect's read loop then never sees end-of-file: an
``expect(pexpect.EOF)`` waits until its timeout, and output the
descendants write later can be missed or the session can hang at
teardown.

The optional ``own_process_group`` switch puts the spawned command in an
exclusive Linux process group and gives you
:meth:`~pexpect.spawn.terminate_group` to SIGKILL every process still in
that group -- including descendants that outlived the direct child.

Enabling the switch
-------------------

Pass ``own_process_group=True`` to either constructor::

    import pexpect
    from pexpect.popen_spawn import PopenSpawn

    terminal = pexpect.spawn('/bin/bash', ['-c', 'run-my-checks.sh'],
                             own_process_group=True, timeout=30)

    pipe = PopenSpawn(['/path/to/check', '--json'],
                      own_process_group=True, timeout=30)

The switch is a plain :class:`bool` (the real ``True``/``False``, not
``1``/``0``). The following are all rejected with :class:`ValueError`
**before the child process is started**:

* any non-boolean value, for example ``own_process_group=1`` or
  ``own_process_group='yes'``;
* enabling it on a platform that is not Linux;
* enabling it together with a non-``None`` ``preexec_fn``, because
  Pexpect installs its own child-side group-setup callback in that slot.

With the default ``own_process_group=False`` every existing behaviour is
unchanged.

On Linux the direct child is made the leader of a new process group whose
id equals the child's pid:

* for :class:`pexpect.spawn` the native ``pty.fork()`` path already calls
  ``setsid()``, so the child owns a fresh session and group; Pexpect also
  runs a safe ``setpgid(0, 0)`` callback that tolerates the resulting
  ``EPERM`` for a session leader;
* for :class:`~pexpect.popen_spawn.PopenSpawn` the child callback calls
  ``os.setpgid(0, 0)`` before ``exec``.

Descendants that do not explicitly leave the group (for example with
``setsid(2)`` or ``setpgid(2)``) inherit the group id.
``terminate_group()`` only signals that recorded group, so processes that
moved into another group are not affected -- matching the promise to only
reap processes still in the group.

``terminate_group()``
---------------------

Both objects provide::

    child.terminate_group()

When the switch is enabled this sends ``SIGKILL`` to the whole process
group with :func:`os.killpg` and returns ``None`` on success. When the
switch was not enabled it raises :class:`ValueError`.

Properties of the call:

* **Descendants after the direct child.** It works even after the direct
  child has exited and :meth:`~pexpect.spawn.wait` has returned; surviving
  group members are killed.
* **Output stays readable.** The call only signals the group; the pty
  master or pipe reader is not closed by it. Output already buffered in
  Pexpect remains matchable, and once the last group member holding the
  terminal/pipe closes it the channel reaches EOF, so a following
  ``expect(pexpect.EOF)`` drains everything up to EOF into ``before``.
* **Idempotent and concurrency-safe.** Repeated calls and concurrent
  calls from multiple threads are equivalent to one successful cleanup:
  a lock serializes the calls and the group is signalled at most once
  per object. Later calls return ``None`` without sending another signal.
  Because the numeric group id is the original leader's pid and can be
  recycled by the kernel after the group is gone, the one-shot guard (and
  a live ``/proc`` group scan before signalling) ensures a late call can
  never signal an unrelated group or a process that reused the old group
  number.
* **Does not change waiting semantics.** :meth:`~pexpect.spawn.wait`
  still waits only for the direct child and keeps each class's usual
  return convention -- ``spawn.wait()`` returns the exit status code
  (``None`` when killed by a signal) while
  :meth:`~pexpect.popen_spawn.PopenSpawn.wait` returns the raw
  :func:`subprocess.Popen.wait` status (for example ``-9``). The
  ``exitstatus``/``signalstatus`` attributes are populated exactly as
  before, and ``wait()`` may run concurrently with
  ``terminate_group()``.
* :meth:`~pexpect.spawn.isalive` still reports only whether the **direct**
  child is alive; group descendants are not part of that report.

``spawn.close()`` integration
-----------------------------

With ``own_process_group=True``, ``spawn.close()`` (its default
``force=True``) first calls ``terminate_group()`` to end the whole group
and then closes the pseudo-terminal, so the usual context-manager and
explicit-close cleanup reaps the descendants too::

    with pexpect.spawn('run-checks', own_process_group=True) as child:
        child.expect('READY')
        child.expect(pexpect.EOF)
    # leaving the with block closes the terminal and SIGKILLs the group

Calling ``spawn.close(force=False)`` with the switch enabled raises
:class:`ValueError`: graceful per-child termination cannot clean a group
that contains descendants. Use ``terminate_group()`` if you want an
explicit group kill before closing.

Reading output after the direct child exits
--------------------------------------------

With the switch enabled, :meth:`~pexpect.spawn.read_nonblocking` no
longer treats the direct child's death as an immediate EOF while the
channel is still open. After ``wait()``/``isalive()`` report the direct
child as finished, ``expect`` keeps reading the pty/pipe:

* data written later by surviving group descendants is matched normally;
* if there is temporarily no data, the configured timeout rules apply
  exactly as before (a timeout raises ``TIMEOUT`` or returns the
  ``TIMEOUT`` index depending on the pattern list);
* when every holder of the channel has exited, the transport reports EOF
  and ``expect(pexpect.EOF)`` (or an ``EOF`` entry in a pattern list)
  delivers all not-yet-matched output in ``before``.

For the pipe backend the background reader thread already models this: it
keeps draining the pipe until every write end closes.

Terminal (pty) cleanup recipe
------------------------------

See ``examples/process_group_pty_cleanup.py`` for a runnable script. The
essential pattern::

    import pexpect

    child = pexpect.spawn(
        '/bin/bash',
        ['-c', "trap '' HUP; ./run-worker.sh; echo DONE"],
        own_process_group=True,
        timeout=30,
    )
    child.expect('READY')
    # ... interact ...
    child.expect('DONE')          # direct command finished
    child.wait()                  # reaps only the direct child
    # A worker descendant may still hold the pty; read its late output:
    child.expect('WORKER_RESULT', timeout=30)
    # Guaranteed cleanup of every remaining group member + close terminal:
    child.close()                 # == terminate_group() + pty close

If you need to keep the channel open for further reads after the group
kill (for example to drain a final report), call
``child.terminate_group()`` first and then drain::

    child.terminate_group()
    child.expect(pexpect.EOF)
    report = child.before
    child.close()

.. note::

   On a pty the direct child is the session leader. When it exits, the
   kernel sends ``SIGHUP``/``SIGCONT`` to the pty's foreground process
   group during controlling-terminal detachment. Background jobs that
   share the group and use the default dispositions are therefore often
   terminated by that ``SIGHUP`` before you call
   ``terminate_group()``. Workers that must outlive the leader in the
   group should ignore ``SIGHUP`` (for example ``trap '' HUP`` or
   ``signal.signal(signal.SIGHUP, signal.SIG_IGN)``); the final
   ``terminate_group()`` uses ``SIGKILL`` and reaps them regardless of
   their signal dispositions.

Pipe cleanup recipe
-------------------

See ``examples/process_group_pipe_cleanup.py`` for a runnable script. The
pipe backend has no controlling terminal, so background descendants
inheriting the stdout pipe survive the direct child's exit naturally and
keep the pipe write end open -- this is the case where
``expect(pexpect.EOF)`` would otherwise hang to the timeout::

    from pexpect.popen_spawn import PopenSpawn
    import pexpect

    child = PopenSpawn(['/bin/bash', '-c', './run-checks.sh'],
                       own_process_group=True, timeout=30)
    child.expect('READY')
    # ...
    child.wait()                  # direct command exited; workers remain
    child.expect('FINAL_LINE', timeout=30)
    # End every descendant still holding the pipe, then drain to EOF:
    child.terminate_group()
    child.expect(pexpect.EOF)
    print(child.before.decode())

For maximum robustness in long-running check harnesses, always pair the
opt-in group with an explicit cleanup in a ``finally`` block (or use
``spawn`` as a context manager, whose ``close()`` performs the group
cleanup when the switch is enabled).
