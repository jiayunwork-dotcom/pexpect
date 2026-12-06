socket_pexpect - use pexpect with a socket
==========================================

.. automodule:: pexpect.socket_pexpect

SocketSpawn class
-----------------

.. autoclass:: SocketSpawn
   :show-inheritance:

   .. automethod:: __init__
   .. automethod:: isalive
   .. automethod:: close
   .. automethod:: send
   .. automethod:: sendline
   .. automethod:: enable_send_audit
   .. automethod:: flush_send_audit

   .. method:: expect
               expect_exact
               expect_list

      As :class:`pexpect.spawn`.
