#!/usr/bin/env python3
"""Serve a deterministic plain-text corpus for Gutenberg-compatible worker tests."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class CorpusHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            book_id = int(self.path.strip("/").split("/")[-1])
        except ValueError:
            self.send_error(404)
            return
        if book_id <= 0:
            self.send_error(404)
            return
        alphabetic_id = self._base26(book_id)
        text = (
            f"Title: Deterministic Book {alphabetic_id}\n"
            "Author: Stage Three Benchmark\n"
            "Language: English\n"
            "Release Date: 2025\n\n"
            f"commonterm alpha bravo charlie delta echo foxtrot golf hotel "
            f"idtermx{alphabetic_id}\n"
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    def log_message(self, _format, *_args):
        return

    @staticmethod
    def _base26(number):
        chars = []
        while number:
            number, remainder = divmod(number - 1, 26)
            chars.append(chr(ord("a") + remainder))
        return "".join(reversed(chars))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8088)
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.bind, args.port), CorpusHandler)
    print(f"Serving deterministic corpus on http://{args.bind}:{args.port}/<book-id>", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
