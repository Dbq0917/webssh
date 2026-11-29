import unittest

from tornado.ioloop import IOLoop

from webssh.worker import Worker


class FakeLoop(object):

    def __init__(self):
        self.mode = None
        self.updates = []

    def update_handler(self, fd, mode):
        self.mode = mode
        self.updates.append(mode)

    def call_later(self, delay, callback, *args):
        pass

    def remove_handler(self, fd):
        pass


class FakeSSH(object):

    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class SingleByteChannel(object):

    def __init__(self):
        self.received = bytearray()
        self.send_calls = 0
        self.closed = False

    def fileno(self):
        return 1

    def send(self, data):
        if not isinstance(data, bytes):
            data = data.encode('utf-8')
        self.send_calls += 1
        chunk = data[:1]
        self.received.extend(chunk)
        return len(chunk)

    def close(self):
        self.closed = True


class TestWorker(unittest.TestCase):

    def make_worker(self):
        loop = FakeLoop()
        chan = SingleByteChannel()
        worker = Worker(loop, FakeSSH(), chan, ('127.0.0.1', 22))
        return loop, chan, worker

    def test_multibyte_data_with_partial_write(self):
        _, chan, worker = self.make_worker()
        data = u'中文配置\r\nhost=测试\r\n'
        worker.data_to_dst.append(data)

        while worker.data_to_dst:
            worker.on_write()

        self.assertEqual(chan.received, bytearray(data.encode('utf-8')))
        self.assertEqual(chan.send_calls, len(data.encode('utf-8')))

    def test_partial_write_keeps_data_order(self):
        _, chan, worker = self.make_worker()
        chunks = [u'第一行\n', u'second line\n', u'第三行\r\n']
        for chunk in chunks:
            worker.data_to_dst.append(chunk)

        while worker.data_to_dst:
            worker.on_write()

        expected = ''.join(chunks).encode('utf-8')
        self.assertEqual(chan.received, bytearray(expected))

    def test_large_write_does_not_drain_in_one_call(self):
        loop, chan, worker = self.make_worker()
        data = u'中' * (32 * 1024)
        worker.data_to_dst.append(data)

        worker.on_write()

        self.assertEqual(chan.send_calls, 1)
        self.assertEqual(len(chan.received), 1)
        self.assertEqual(worker.data_to_dst,
                         [data.encode('utf-8')[1:]])
        self.assertEqual(loop.mode, IOLoop.WRITE)


if __name__ == '__main__':
    unittest.main()
