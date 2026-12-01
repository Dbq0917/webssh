import logging
import weakref
try:
    import secrets
except ImportError:
    secrets = None
import tornado.websocket

from uuid import uuid4
from paramiko.common import (
    MSG_CHANNEL_WINDOW_ADJUST, MSG_CHANNEL_EOF, MSG_CHANNEL_CLOSE
)
from tornado.ioloop import IOLoop
from tornado.iostream import _ERRNO_CONNRESET
from tornado.util import errno_from_exception
from webssh.utils import to_bytes


BUF_SIZE = 32 * 1024
clients = {}  # {ip: {id: worker}}


def clear_worker(worker, clients):
    src_addr = getattr(worker, 'src_addr', None)
    if not src_addr:
        return
    ip = src_addr[0]
    workers = clients.get(ip)
    if not workers:
        return
    workers.pop(worker.id, None)

    if not workers:
        clients.pop(ip, None)
        if not clients:
            clients.clear()


def recycle_worker(worker):
    if worker.handler:
        return
    logging.warning('Recycling worker {}'.format(worker.id))
    worker.close(reason='worker recycled')


class Worker(object):
    def __init__(self, loop, ssh, chan, dst_addr):
        self.loop = loop
        self.ssh = ssh
        self.chan = chan
        self.dst_addr = dst_addr
        self.fd = chan.fileno()
        self.id = self.gen_id()
        self.data_to_dst = []
        self.data_to_dst_size = 0
        self.data_to_dst_offset = 0
        self._queued_chunks = 0
        self.handler = None
        self.mode = IOLoop.READ
        self.closed = False
        self._write_scheduled = False
        self._write_notifiers = []
        self.install_write_notifier()

    def __call__(self, fd, events):
        if events & IOLoop.READ:
            self.on_read()
        if events & IOLoop.WRITE:
            self.on_write()
        if events & IOLoop.ERROR:
            self.close(reason='error event occurred')

    @classmethod
    def gen_id(cls):
        return secrets.token_urlsafe(nbytes=32) if secrets else uuid4().hex

    def set_handler(self, handler):
        if not self.handler:
            self.handler = handler

    def update_handler(self, mode):
        if self.closed:
            return
        if self.mode != mode:
            self.loop.update_handler(self.fd, mode)
            self.mode = mode

    def install_write_notifier(self):
        """Wake up writes when the SSH send window changes.

        Paramiko updates its channel window from the SSH transport thread.
        The channel fd only reports incoming data, so a writable event is
        never generated when the window opens. Hook the transport handlers
        instead of polling with a timer.
        """
        transport = getattr(self.chan, 'transport', None)
        table = getattr(transport, '_channel_handler_table', None)
        if not isinstance(table, dict):
            return

        messages = [
            message for message in (
                MSG_CHANNEL_WINDOW_ADJUST, MSG_CHANNEL_EOF, MSG_CHANNEL_CLOSE
            ) if message in table
        ]
        if not messages:
            return

        if '_channel_handler_table' not in vars(transport):
            transport._channel_handler_table = dict(table)
        table = transport._channel_handler_table
        worker_ref = weakref.ref(self)

        for message in messages:
            original = table[message]

            def notifier(channel, msg, original=original):
                original(channel, msg)
                worker = worker_ref()
                if worker is not None and channel is worker.chan:
                    if not worker.closed:
                        add_callback = getattr(
                            worker.loop, 'add_callback', None
                        )
                        if add_callback is not None:
                            add_callback(worker.on_write)

            table[message] = notifier
            self._write_notifiers.append(
                (table, message, original, notifier)
            )

    def remove_write_notifier(self):
        for table, message, original, notifier in self._write_notifiers:
            if table.get(message) is notifier:
                table[message] = original
        self._write_notifiers = []

    def write(self, data):
        """Queue data for the remote end and start sending if possible."""
        if self.closed:
            return

        data = to_bytes(data)
        if not data:
            return

        for index in range(0, len(data), BUF_SIZE):
            chunk = data[index:index + BUF_SIZE]
            self.data_to_dst.append(chunk)
            self.data_to_dst_size += len(chunk)
            self._queued_chunks += 1

        # If a write is already pending, wait for the writable event instead
        # of trying again for every incoming message.
        if self.mode != IOLoop.WRITE:
            self.on_write()

    def schedule_write(self):
        if self._write_scheduled:
            return
        add_callback = getattr(self.loop, 'add_callback', None)
        if add_callback is not None:
            self._write_scheduled = True
            try:
                add_callback(self.on_write)
            finally:
                self._write_scheduled = False

    def sync_queue_size(self):
        """Keep accounting correct if data was appended directly."""
        if self._queued_chunks == len(self.data_to_dst):
            return

        total = 0
        for index, chunk in enumerate(self.data_to_dst):
            if not isinstance(chunk, (bytes, bytearray)):
                chunk = to_bytes(chunk)
                self.data_to_dst[index] = chunk
            total += len(chunk)

        self.data_to_dst_size = total - self.data_to_dst_offset
        if self.data_to_dst_size < 0:
            self.data_to_dst_size = 0
        self._queued_chunks = len(self.data_to_dst)

    def on_read(self):
        logging.debug('worker {} on read'.format(self.id))
        try:
            data = self.chan.recv(BUF_SIZE)
        except (OSError, IOError) as e:
            logging.error(e)
            if self.chan.closed or errno_from_exception(e) in _ERRNO_CONNRESET:
                self.close(reason='chan error on reading')
        else:
            logging.debug('{!r} from {}:{}'.format(data, *self.dst_addr))
            if not data:
                self.close(reason='chan closed')
                return

            logging.debug('{!r} to {}:{}'.format(data, *self.handler.src_addr))
            try:
                self.handler.write_message(data, binary=True)
            except tornado.websocket.WebSocketClosedError:
                self.close(reason='websocket closed')

    def on_write(self):
        logging.debug('worker {} on write'.format(self.id))
        if self.closed:
            return

        self.sync_queue_size()
        if not self.data_to_dst:
            self.update_handler(IOLoop.READ)
            return

        if getattr(self.chan, 'closed', False):
            self.close(reason='chan closed on writing')
            return

        chunk = self.data_to_dst[0]
        if not isinstance(chunk, (bytes, bytearray)):
            chunk = to_bytes(chunk)
            self.data_to_dst[0] = chunk
        data = chunk[self.data_to_dst_offset:]
        logging.debug('{!r} to {}:{}'.format(data, *self.dst_addr))

        try:
            sent = self.chan.send(data)
        except (OSError, IOError) as e:
            logging.error(e)
            if getattr(self.chan, 'closed', False) or \
                    errno_from_exception(e) in _ERRNO_CONNRESET:
                self.close(reason='chan error on writing')
            else:
                self.update_handler(IOLoop.WRITE)
        else:
            if sent is None:
                sent = 0
            if sent > len(data):
                sent = len(data)

            if not sent and (
                getattr(self.chan, 'closed', False) or
                getattr(self.chan, 'eof_sent', False)
            ):
                self.close(reason='chan closed on writing')
                return

            if sent:
                self.data_to_dst_offset += sent
                self.data_to_dst_size -= sent
                if self.data_to_dst_size < 0:
                    self.data_to_dst_size = 0

                if self.data_to_dst_offset >= len(chunk):
                    self.data_to_dst.pop(0)
                    self._queued_chunks -= 1
                    self.data_to_dst_offset = 0

            if self.data_to_dst:
                self.update_handler(IOLoop.WRITE)
                if sent:
                    self.schedule_write()
            else:
                self.update_handler(IOLoop.READ)

    def close(self, reason=None):
        if self.closed:
            return
        self.closed = True

        logging.info(
            'Closing worker {} with reason: {}'.format(self.id, reason)
        )
        if self.handler:
            self.loop.remove_handler(self.fd)
            self.handler.close(reason=reason)
        self.remove_write_notifier()
        self.data_to_dst[:] = []
        self.data_to_dst_size = 0
        self.data_to_dst_offset = 0
        self._queued_chunks = 0
        self.chan.close()
        self.ssh.close()
        logging.info('Connection to {}:{} lost'.format(*self.dst_addr))

        clear_worker(self, clients)
        logging.debug(clients)
