#!/usr/bin/env python3
"""The image is made from a release's own files, each as its SHA256SUMS lists it (tools/image.py --release): tried on
releases served here."""
import functools, hashlib, http.server, io, os, tarfile, tempfile, threading, unittest

import image


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


class Release(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.addCleanup(self.d.cleanup)
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=self.d.name))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        image.RELEASES = f"http://127.0.0.1:{server.server_port}"

    def make(self, version, python, listed=True):
        """A release of `version`, whose wheels say `python`; the image made of it, as {architecture: its files}."""
        at = os.path.join(self.d.name, f"v{version}")
        os.makedirs(at, exist_ok=True)
        files = {}
        for ours, arch in image.ARCHES.values():
            packed = io.BytesIO()
            with tarfile.open(fileobj=packed, mode="w:gz") as t:
                t.addfile(tarfile.TarInfo("pondra"))
            files[f"pondra-{ours}.tar.gz"] = packed.getvalue()
            files[f"pondra-{python}-py3-none-manylinux_2_17_{arch}.manylinux2014_{arch}.whl"] = b"a wheel"
        if listed:
            files["SHA256SUMS"] = "".join(f"{hashlib.sha256(b).hexdigest()}  {n}\n" for n, b in files.items()).encode()
        for name, body in files.items():
            with open(os.path.join(at, name), "wb") as f:
                f.write(body)
        return at

    def image(self, version):
        with tempfile.TemporaryDirectory() as out:
            self.assertEqual(image.from_release(version, out), ["amd64", "arm64"])
            return {arch: len(os.listdir(os.path.join(out, arch))) for arch in image.ARCHES}

    def test_a_release_and_a_candidate(self):
        for version, python in (("0.90.0", "0.90.0"), ("0.90.0-rc.1", "0.90.0rc1")):
            self.make(version, python)
            self.assertEqual(self.image(version), {"amd64": 2, "arm64": 2})

    def test_a_file_that_is_not_the_listed_one(self):
        with open(os.path.join(self.make("0.90.0", "0.90.0"), "pondra-linux-arm64.tar.gz"), "ab") as f:
            f.write(b"more")
        with self.assertRaisesRegex(SystemExit, "pondra-linux-arm64.tar.gz isn't the file"):
            self.image("0.90.0")

    def test_no_list(self):
        self.make("0.33.0", "0.33.0", listed=False)
        self.assertEqual(self.image("0.33.0"), {"amd64": 2, "arm64": 2})
        self.make("0.34.0", "0.34.0", listed=False)
        with self.assertRaises(image.urllib.error.HTTPError):
            self.image("0.34.0")


if __name__ == "__main__":
    unittest.main()
