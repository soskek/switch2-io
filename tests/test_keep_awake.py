"""Sleep inhibition must end on normal exit and errors, without persistent settings."""

import os
import subprocess
import unittest
from unittest.mock import Mock, patch

from mac.keep_awake import keep_awake


class KeepAwakeTests(unittest.TestCase):
    def test_process_scope_and_cleanup_on_body_failure(self):
        process=Mock(pid=123)
        process.poll.return_value=None
        with patch('mac.keep_awake.platform.system',return_value='Darwin'), \
             patch('mac.keep_awake.subprocess.Popen',return_value=process) as start:
            with self.assertRaisesRegex(ValueError,'body'):
                with keep_awake() as active:
                    self.assertTrue(active)
                    raise ValueError('body')
        self.assertEqual(start.call_args.args[0],['/usr/bin/caffeinate','-i','-w',str(os.getpid())])
        process.terminate.assert_called_once()
        process.wait.assert_called_once_with(timeout=2)

    def test_disabled_and_non_mac_do_not_spawn_or_change_settings(self):
        with patch('mac.keep_awake.subprocess.Popen') as start:
            with keep_awake(enabled=False) as active:self.assertFalse(active)
            with patch('mac.keep_awake.platform.system',return_value='Linux'):
                with keep_awake() as active:self.assertFalse(active)
            start.assert_not_called()

    def test_unresponsive_helper_is_killed_with_bounded_wait(self):
        process=Mock(pid=123)
        process.poll.return_value=None
        process.wait.side_effect=[subprocess.TimeoutExpired('caffeinate',2),0]
        with patch('mac.keep_awake.platform.system',return_value='Darwin'), \
             patch('mac.keep_awake.subprocess.Popen',return_value=process):
            with keep_awake():pass
        process.kill.assert_called_once()
