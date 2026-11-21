import multiprocessing
import os
import signal
import unittest

from unittest.mock import Mock, mock_open, patch

import psutil

from patroni.postgresql import postmaster
from patroni.postgresql.postmaster import fence_launches, PostmasterProcess


class MockConnection:
    def __init__(self):
        self.peer = None
        self.messages = []
        self.before_recv = None

    def send(self, obj):
        self.peer.messages.append(obj)

    def recv(self):
        if self.before_recv:
            before_recv, self.before_recv = self.before_recv, None
            before_recv()
        if not self.messages:
            raise EOFError
        return self.messages.pop(0)

    def close(self):
        pass


def mock_pipe():
    parent, child = MockConnection(), MockConnection()
    parent.peer, child.peer = child, parent
    return parent, child


class MockProcess:
    pid = 2 ** 22 + 1  # not a valid pid, but os.kill() and os.killpg() must be mocked anyway

    def __init__(self, target, args):
        self.target = target
        self.args = args
        self.done = False

    def start(self):
        # pg_ctl_start() waits for the permission of the parent, therefore it replies only after that
        self.args[0].peer.before_recv = self.run

    def run(self):
        if not self.done:
            self.done = True
            self.target(*self.args)

    def join(self):
        self.run()


class TestPostmasterProcess(unittest.TestCase):

    def tearDown(self):
        postmaster._launches_fenced = False
        postmaster._launching.clear()
        postmaster._last_launched = None

    @patch('psutil.Process.__init__', Mock())
    def test_init(self):
        proc = PostmasterProcess(-123)
        self.assertTrue(proc.is_single_user)

    @patch('os.name', 'nt')
    @patch('psutil.Process.create_time')
    @patch('psutil.Process.__init__')
    @patch.object(PostmasterProcess, '_read_postmaster_pidfile')
    def test_from_pidfile(self, mock_read, mock_init, mock_create_time):
        mock_init.side_effect = psutil.NoSuchProcess(123)
        mock_read.return_value = {}
        self.assertIsNone(PostmasterProcess.from_pidfile('', ''))
        mock_read.return_value = {"pid": "foo"}
        self.assertIsNone(PostmasterProcess.from_pidfile('', ''))
        mock_read.return_value = {"pid": "123"}
        self.assertIsNone(PostmasterProcess.from_pidfile('', ''))

        mock_init.side_effect = None
        with patch.object(psutil.Process, 'pid', 123), \
                patch.object(psutil.Process, 'ppid', return_value=124), \
                patch.object(psutil.Process, 'exe') as mock_exe, \
                patch.object(psutil.Process, 'cwd') as mock_cwd, \
                patch('os.getpid', return_value=125) as mock_ospid, \
                patch('os.getppid', return_value=126):
            mock_exe.return_value = 'postgres.exe'

            self.assertIsNone(PostmasterProcess.from_pidfile('', 'foo'))

            mock_create_time.return_value = 100000
            mock_read.return_value = {"pid": "123", "start_time": "200000"}
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))

            mock_read.return_value = {"pid": "123", "start_time": "foobar"}
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))

            mock_cwd.return_value = 'foo'
            self.assertIsNotNone(PostmasterProcess.from_pidfile('postgres', 'foo'))
            self.assertIsNone(PostmasterProcess.from_pidfile('postgres', 'bar'))
            with patch('os.path.realpath', Mock(side_effect=Exception)):
                self.assertIsNotNone(PostmasterProcess.from_pidfile('postgres', 'foo'))

            mock_exe.side_effect = mock_cwd.side_effect = Exception
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))

            mock_read.return_value = {"pid": "123", "start_time": "100000"}
            self.assertIsNotNone(PostmasterProcess.from_pidfile('', ''))

            mock_ospid.return_value = 123
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))

    @patch('psutil.Process.__init__')
    def test_from_pid(self, mock_init):
        mock_init.side_effect = psutil.NoSuchProcess(123)
        self.assertEqual(PostmasterProcess.from_pid(123), None)
        mock_init.side_effect = None
        self.assertNotEqual(PostmasterProcess.from_pid(123), None)

    @patch('psutil.Process.__init__', Mock())
    @patch('psutil.wait_procs')
    @patch('psutil.Process.suspend')
    @patch('psutil.Process.children')
    @patch('psutil.Process.kill')
    def test_signal_kill(self, mock_kill, mock_children, mock_suspend, mock_wait_procs):
        proc = PostmasterProcess(123)

        # all processes successfully stopped
        mock_children.return_value = [Mock()]
        mock_children.return_value[0].kill.side_effect = psutil.NoSuchProcess(123)
        self.assertTrue(proc.signal_kill())
        self.assertTrue(proc.signal_kill(2))
        mock_wait_procs.assert_called_with(mock_children.return_value + [proc], 2)

        # postmaster has gone before suspend
        mock_suspend.side_effect = psutil.NoSuchProcess(123)
        self.assertTrue(proc.signal_kill())

        # postmaster has gone before we got a list of children
        mock_suspend.side_effect = psutil.AccessDenied()
        mock_children.side_effect = psutil.NoSuchProcess(123)
        self.assertTrue(proc.signal_kill())

        # postmaster has gone after we got a list of children
        mock_children.side_effect = psutil.AccessDenied()
        mock_kill.side_effect = psutil.NoSuchProcess(123)
        self.assertTrue(proc.signal_kill())

        # failed to kill postmaster
        mock_kill.side_effect = psutil.AccessDenied()
        self.assertFalse(proc.signal_kill())

    @patch('psutil.Process.__init__', Mock())
    @patch('psutil.Process.send_signal')
    @patch('psutil.Process.pid', Mock(return_value=123))
    @patch('os.name', 'posix')
    @patch('signal.SIGQUIT', 3, create=True)
    def test_signal_stop(self, mock_send_signal):
        proc = PostmasterProcess(-123)
        self.assertEqual(proc.signal_stop('immediate'), False)

        mock_send_signal.side_effect = [None, psutil.NoSuchProcess(123), psutil.AccessDenied()]
        proc = PostmasterProcess(123)
        self.assertEqual(proc.signal_stop('immediate'), None)
        self.assertEqual(proc.signal_stop('immediate'), True)
        self.assertEqual(proc.signal_stop('immediate'), False)

    @patch('psutil.Process.__init__', Mock())
    @patch('patroni.postgresql.postmaster.os')
    @patch('subprocess.call', Mock(side_effect=[0, OSError, 1]))
    @patch('psutil.Process.pid', Mock(return_value=123))
    @patch('psutil.Process.is_running', Mock(return_value=False))
    def test_signal_stop_nt(self, mock_os):
        mock_os.configure_mock(name="nt")
        proc = PostmasterProcess(-123)
        self.assertEqual(proc.signal_stop('immediate'), False)

        proc = PostmasterProcess(123)
        self.assertEqual(proc.signal_stop('immediate'), None)
        self.assertEqual(proc.signal_stop('immediate'), False)
        self.assertEqual(proc.signal_stop('immediate'), True)

    @patch('psutil.Process.__init__', Mock())
    @patch('psutil.wait_procs')
    def test_wait_for_user_backends_to_close(self, mock_wait):
        c1 = Mock()
        c1.cmdline = Mock(return_value=["postgres: startup process   "])
        c2 = Mock()
        c2.cmdline = Mock(return_value=["postgres: postgres postgres [local] idle"])
        c3 = Mock()
        c3.cmdline = Mock(side_effect=psutil.NoSuchProcess(123))
        c4 = Mock()
        c4.cmdline = Mock(return_value=['postgres: slotsync worker '])
        mock_wait.return_value = ([], [c2])
        with patch('psutil.Process.children', Mock(return_value=[c1, c2, c3, c4])):
            proc = PostmasterProcess(123)
            self.assertIsNone(proc.wait_for_user_backends_to_close(1))
            mock_wait.assert_called_with([c2], 1)

        mock_wait.return_value = ([c2], [])
        with patch('psutil.Process.children', Mock(return_value=[c1, c2, c3, c4])):
            proc = PostmasterProcess(123)
            self.assertTrue(proc.wait_for_user_backends_to_close(1))

        for children in ([], [c1, c3, c4]):
            for stop_timeout in (None, 1):
                with self.subTest(children=children, stop_timeout=stop_timeout):
                    mock_wait.reset_mock()
                    with patch('psutil.Process.children', Mock(return_value=children)):
                        self.assertTrue(proc.wait_for_user_backends_to_close(stop_timeout))
                    mock_wait.assert_not_called()

        with patch('psutil.Process.children', Mock(side_effect=psutil.NoSuchProcess(123))):
            proc = PostmasterProcess(123)
            self.assertIsNone(proc.wait_for_user_backends_to_close(None))

    @patch('subprocess.Popen')
    @patch('os.setsid', Mock(), create=True)
    @patch('multiprocessing.Process', MockProcess)
    @patch('multiprocessing.Pipe', mock_pipe)
    @patch('multiprocessing.get_context', Mock(return_value=multiprocessing), create=True)
    @patch('os.environ', {'PG_MALLOC_ARENA_MAX': ''})
    @patch.object(PostmasterProcess, 'from_pid')
    @patch.object(PostmasterProcess, '_from_pidfile')
    def test_start(self, mock_frompidfile, mock_frompid, mock_popen):
        mock_frompidfile.return_value._is_postmaster_process.return_value = False
        mock_frompid.return_value = "proc 123"
        mock_popen.return_value.pid = 123
        self.assertEqual(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []), "proc 123")
        mock_frompid.assert_called_with(123)

        mock_frompidfile.side_effect = psutil.NoSuchProcess(123)
        self.assertEqual(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []), "proc 123")

        mock_popen.side_effect = Exception
        self.assertIsNone(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []))

        # the child process died without sending anything
        with patch.object(MockProcess, 'run', Mock()):
            self.assertIsNone(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []))

    @patch('os.kill')
    @patch('os.killpg', create=True)
    @patch('subprocess.Popen')
    @patch('os.setsid', Mock(), create=True)
    @patch('multiprocessing.Process', MockProcess)
    @patch('multiprocessing.Pipe', mock_pipe)
    @patch('multiprocessing.get_context', Mock(return_value=multiprocessing), create=True)
    @patch.object(PostmasterProcess, '_from_pidfile', Mock(return_value=None))
    @patch.object(PostmasterProcess, 'from_pid')
    def test_fence_launches(self, mock_frompid, mock_popen, mock_killpg, mock_kill):
        last = mock_frompid.return_value
        self.assertEqual(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []), last)

        # Patroni exits while pg_ctl_start() starts postgres
        fenced = []

        def popen(*args, **kwargs):
            fenced.append(fence_launches())
            return Mock(pid=123)

        mock_popen.side_effect = popen
        self.assertIsNone(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []))
        self.assertEqual(fenced, [last])
        mock_kill.assert_called_once_with(MockProcess.pid, getattr(signal, 'SIGKILL', signal.SIGTERM))
        if os.name != 'nt':
            mock_killpg.assert_called_once_with(MockProcess.pid, signal.SIGKILL)

        # postgres isn't started anymore
        mock_popen.reset_mock()
        self.assertIsNone(PostmasterProcess.start('true', '/tmp', '/tmp/test.conf', []))
        mock_popen.assert_not_called()
        mock_kill.assert_called_once()

        last.is_running.return_value = False
        self.assertIsNone(fence_launches())

    @patch('psutil.Process.__init__', Mock(side_effect=psutil.NoSuchProcess(123)))
    def test_read_postmaster_pidfile(self):
        with patch('builtins.open', Mock(side_effect=IOError)):
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))
        with patch('builtins.open', mock_open(read_data='123\n')):
            self.assertIsNone(PostmasterProcess.from_pidfile('', ''))
