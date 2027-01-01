import unittest
from unittest.mock import MagicMock
from statefun_tasks import FlinkTasks
from tests.utils import TaskRunner

tasks = FlinkTasks()


class SendResultTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.runner = TaskRunner(tasks)

    async def _send_result(self, send):
        task_request = self.runner.create_task_request('test.task')

        messages = []
        context = MagicMock()
        context.send_message = lambda address, identifer, value, delay=None, cancellation_token='': messages.append(value)
        context.task_state.by_uid = {}

        await send(context, task_request)

        self.assertEqual(len(messages), 1)
        return tasks._serialiser.deserialise_result(messages[0])

    async def test_send_result_with_none(self):
        # None remains an explicit null result
        result, state = await self._send_result(lambda c, r: tasks.send_result(c, r, None))
        self.assertIsNone(result)

    async def test_send_result_with_value(self):
        result, state = await self._send_result(lambda c, r: tasks.send_result(c, r, 'hello'))
        self.assertEqual(result, 'hello')

    async def test_send_result_with_no_result(self):
        # omitting the result should send a non-fruitful (empty tuple) result
        result, state = await self._send_result(lambda c, r: tasks.send_result(c, r))
        self.assertEqual(result, ())


if __name__ == '__main__':
    unittest.main()