"""The counting proxy of bench/s3.sh: every request is forwarded to the S3 store unchanged (its Host header too, so
the signature holds) and counted by its kind, outside the library. `GET /__counts` (not forwarded) answers the counts since the last such request and starts them again.

    python3 bench/s3proxy.py <port file> <store host:port>

The proxy listens on a port of 127.0.0.1 it chooses and writes the port to <port file> once it listens. A kind is the
method, then ` range` for a Range header, ` list` for a ListObjectsV2, ` start`, ` part` and ` complete` for the steps
of a multipart upload (and ` abort`), and ` create-only` for an If-None-Match PUT.
"""

import http.client
import http.server
import sys
import threading

LOCK = threading.Lock()
COUNTS = {}
SKIPPED = {'connection', 'content-length', 'keep-alive', 'transfer-encoding'}


def kind(method, path, headers):
    keys = {part.partition('=')[0] for part in path.partition('?')[2].split('&')}
    text = method
    if 'range' in headers:
        text += ' range'
    if 'list-type' in keys:
        text += ' list'
    if 'uploads' in keys:
        text += ' start'
    if 'partNumber' in keys:
        text += ' part'
    if method == 'POST' and 'uploadId' in keys:
        text += ' complete'
    if method == 'DELETE' and 'uploadId' in keys:
        text += ' abort'
    if 'if-none-match' in headers:
        text += ' create-only'
    return text


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    upstream = None

    def log_message(self, *args):
        pass

    def body(self):
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                if size == 0:
                    while self.rfile.readline() not in (b'\r\n', b'\n', b''):
                        pass
                    return b''.join(chunks)
                chunks.append(self.rfile.read(size))
                self.rfile.readline()
        length = self.headers.get('Content-Length')
        return self.rfile.read(int(length)) if length else None

    def counts(self):
        with LOCK:
            text = ', '.join('%s=%d' % item for item in sorted(COUNTS.items()))
            COUNTS.clear()
        data = text.encode()
        self.send_response_only(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send(self, body):
        if self.upstream is None:
            self.upstream = http.client.HTTPConnection(sys.argv[2], timeout=300)
        self.upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
        for name, value in self.headers.items():
            if name.lower() not in SKIPPED:
                self.upstream.putheader(name, value)
        if body is not None:
            self.upstream.putheader('Content-Length', str(len(body)))
        self.upstream.endheaders(body)
        return self.upstream.getresponse()

    def forward(self):
        if self.path.startswith('/__counts'):
            self.counts()
            return
        body = self.body()
        lower = {name.lower() for name in self.headers.keys()}
        with LOCK:
            name = kind(self.command, self.path, lower)
            COUNTS[name] = COUNTS.get(name, 0) + 1
        try:
            response = self.send(body)
        except (ConnectionError, http.client.HTTPException):
            self.upstream.close()
            self.upstream = None
            response = self.send(body)
        data = response.read()
        self.send_response_only(response.status, response.reason)
        for name, value in response.getheaders():
            if name.lower() not in SKIPPED:
                self.send_header(name, value)
        length = response.getheader('Content-Length') if self.command == 'HEAD' else None
        self.send_header('Content-Length', length if length is not None else str(len(data)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(data)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward


class Server(http.server.ThreadingHTTPServer):
    # Room for every connection of a race at once.
    request_queue_size = 128
    daemon_threads = True


def main():
    if len(sys.argv) != 3:
        sys.exit('usage: s3proxy.py <port file> <store host:port>')
    server = Server(('127.0.0.1', 0), Handler)
    with open(sys.argv[1], 'w') as out:
        out.write(str(server.server_address[1]))
    server.serve_forever()


if __name__ == '__main__':
    main()
