"""Exclusive process-group support for :class:`pexpect.spawn` and
:class:`pexpect.popen_spawn.PopenSpawn`.

When ``own_process_group=True`` is passed to either constructor on Linux,
the child is started in a process group whose id equals the child's pid
and every descendant that does not explicitly leave the group inherits
it.  :meth:`ProcessGroupMixin.terminate_group` sends ``SIGKILL`` to that
whole group, so descendants still holding the pty slave or the pipe write
end cannot keep the channel open after the direct child has exited.

The termination is deliberately one-shot per object: repeated or
concurrent calls are serialized by a lock and only the first call ever
signals the group.  After that the recorded group id is never used again,
which prevents a late call from reaching an unrelated group that has
recycled the numeric group id (the id is the original group leader's
pid).
"""

import errno
import glob
import os
import signal
import sys
import threading


def is_linux():
    """Return True when the current platform is Linux (including ``linux2``)."""
    return sys.platform.startswith('linux')


def validate_own_process_group(own_process_group, preexec_fn=None):
    """Validate the ``own_process_group`` switch before the child starts.

    Raises :class:`ValueError` for a non-bool switch, for enabling the
    feature off Linux, or for combining it with a caller-supplied
    ``preexec_fn`` (the group setup owns that child callback).
    """
    if not isinstance(own_process_group, bool):
        raise ValueError(
            'own_process_group must be a bool (True or False), got %s: %r'
            % (type(own_process_group).__name__, own_process_group))

    if own_process_group:
        if not is_linux():
            raise ValueError(
                'own_process_group=True is only supported on Linux, '
                'but sys.platform is %r' % (sys.platform,))
        if preexec_fn is not None:
            raise ValueError(
                'own_process_group=True cannot be combined with a '
                'non-None preexec_fn: pexpect installs its own '
                'process-group setup callback in the child')


def child_set_own_process_group():
    """Child-side preexec callback: move the caller into its own group.

    For the pipe backend (``PopenSpawn``) the child is not a session
    leader, so ``setpgid(0, 0)`` creates the exclusive group with
    pgid == pid.  For the pty backend the native ``pty.fork()`` path has
    already called ``setsid()``: the child is a session leader and group
    leader with pgid == pid, and ``setpgid(0, 0)`` fails with ``EPERM``.
    That failure is expected and the exclusive group already exists, so
    it is swallowed; every other error is propagated.
    """
    try:
        os.setpgid(0, 0)
    except OSError as exc:
        if (exc.errno != errno.EPERM or os.getpgid(0) != os.getpid()):
            raise


def _process_group_member_pids(pgid):
    """Return the pids of live processes whose process group is *pgid*.

    Uses Linux ``/proc``.  Returns an empty list when the group no longer
    has any member (or ``/proc`` is unavailable).
    """
    members = []
    for stat_path in glob.glob('/proc/[0-9]*/stat'):
        try:
            with open(stat_path, 'rb') as stat_file:
                stat_data = stat_file.read()
        except OSError:
            # The process exited while we were scanning.
            continue
        try:
            # The comm field is parenthesized and may itself contain
            # spaces or parentheses; everything after the final ')' is
            # the space-separated field list: state, ppid, pgrp, ...
            fields = stat_data[stat_data.rfind(b')') + 2:].split()
            pgrp = int(fields[2])
        except (IndexError, ValueError):
            continue
        if pgrp == pgid:
            try:
                # stat_path is "/proc/<pid>/stat" (see the glob above).
                members.append(int(stat_path.split('/')[2]))
            except (IndexError, ValueError):
                continue
    return members


class ProcessGroupMixin(object):
    """Shared ``own_process_group`` state and ``terminate_group()``."""

    def _process_group_init(self, own_process_group):
        # The strict bool / platform / preexec validation has already run.
        self.own_process_group = own_process_group
        # Serializes the one-shot group termination across threads.
        self._process_group_lock = threading.Lock()
        # Set once the group has been signalled (or found already gone).
        self._process_group_terminated = False
        # The group id to signal; equals the direct child's pid.
        self._process_group_id = None

    def _process_group_attach(self, pid):
        """Record the group id after the direct child has been spawned."""
        if self.own_process_group:
            # Both backends place the direct child in a group whose id is
            # its own pid: pty.fork()->setsid() for spawn, and the
            # child_set_own_process_group() preexec for PopenSpawn.
            self._process_group_id = pid

    def terminate_group(self):
        """Kill the whole exclusive process group with ``SIGKILL``.

        Only available when the object was created with
        ``own_process_group=True``; otherwise raises :class:`ValueError`.

        On success this returns ``None``.  Every process still belonging
        to the group -- including descendants of the direct child that
        survived it -- is killed.  Output already buffered in Pexpect
        remains readable afterwards and the channel reaches EOF once the
        last group member holding the terminal/pipe closes it.

        Repeated calls and concurrent calls are equivalent to a single
        successful cleanup: the group is signalled at most once, under a
        lock, and later calls return ``None`` without sending any signal.
        This also means a late call can never signal another group that
        has reused the old group id.
        """
        if not getattr(self, 'own_process_group', False):
            raise ValueError(
                'terminate_group() is only supported when the spawn was '
                'created with own_process_group=True')

        with self._process_group_lock:
            if self._process_group_terminated:
                return None

            pgid = self._process_group_id
            if pgid is None:
                # The object was never fully started; nothing to signal.
                self._process_group_terminated = True
                return None

            # If no process currently belongs to the group, the group is
            # already gone.  The pgid number is the original leader's pid
            # and may already have been recycled for an unrelated group;
            # do not issue a killpg in that case.
            if not _process_group_member_pids(pgid):
                self._process_group_terminated = True
                return None

            try:
                os.killpg(pgid, signal.SIGKILL)
            except OSError as exc:
                if exc.errno == errno.ESRCH:
                    # The group disappeared between the /proc scan and the
                    # signal (all members exited); cleanup is effectively
                    # complete.
                    self._process_group_terminated = True
                    return None
                raise

            self._process_group_terminated = True

        return None
