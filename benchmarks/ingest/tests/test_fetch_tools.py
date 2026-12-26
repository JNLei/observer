import contextlib
import hashlib
import importlib.util
import io
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest import mock
import zipfile

PATH = Path(__file__).resolve().parents[1] / "otlp/fetch_tools.py"
spec = importlib.util.spec_from_file_location("fetch_tools", PATH)
fetch_tools = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fetch_tools)


class ClickHousePin(unittest.TestCase):
    """Offline: the download and the version query are faked."""

    def install(self, download=b"download", unpacked=b"server", version="26.12.7.8",
                pinned=None):
        """Run the installer; return what was run and what was left installed."""
        ran = []

        def urlopen(url, timeout):
            self.assertEqual(url, fetch_tools.CLICKHOUSE_URL)
            return io.BytesIO(download)

        def run(command, **_):
            binary = Path(command[0])
            ran.append(binary.read_bytes())
            binary.write_bytes(unpacked)
            return mock.Mock(stdout=f"ClickHouse local version {version} (official build).\n")

        digests = {
            "CLICKHOUSE_SHA256": pinned or hashlib.sha256(b"download").hexdigest(),
            "CLICKHOUSE_EXEC_SHA256": hashlib.sha256(b"server").hexdigest(),
        }
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.multiple(fetch_tools, BIN=Path(d), **digests), \
                mock.patch.object(fetch_tools.urllib.request, "urlopen", urlopen), \
                mock.patch.object(fetch_tools.subprocess, "run", run), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                fetch_tools.install_clickhouse()
                error = None
            except ValueError as raised:
                error = str(raised)
            left = sorted(p.name for p in Path(d).iterdir())
        return ran, left, error

    def test_url_and_digest_are_constants(self):
        self.assertEqual(
            fetch_tools.CLICKHOUSE_URL,
            "https://github.com/ClickHouse/ClickHouse/releases/download/"
            "v26.12.7.8-stable/clickhouse-macos-aarch64")
        self.assertEqual(
            fetch_tools.CLICKHOUSE_SHA256,
            "3a42e96cff225acebf725da0978114ce838924477e5655705eb70ee239f5b8f9")
        self.assertEqual(fetch_tools.CLICKHOUSE_VERSION, "26.12.7.8")

    def test_a_verified_download_is_run_and_installed(self):
        ran, left, error = self.install()
        self.assertEqual((ran, left, error),
                         ([b"download"], ["clickhouse", "clickhouse.sha256"], None))

    def test_a_wrong_download_is_never_run(self):
        ran, left, error = self.install(download=b"tampered")
        self.assertEqual((ran, left), ([], []))
        self.assertIn("digest mismatch", error)

    def test_a_wrong_version_or_executable_is_not_installed(self):
        for wrong, message in (({"version": "26.12.7.9"}, "wrong version"),
                               ({"unpacked": b"other"}, "executable digest")):
            with self.subTest(wrong):
                _, left, error = self.install(**wrong)
                self.assertEqual(left, [])
                self.assertIn(message, error)


class VictoriaTracesPin(unittest.TestCase):
    """Offline: the archive is built here and the version query is faked."""

    VERSION = "victoria-traces-20261105-063349-tags-v0.13.0-0-gf0295d1f7"

    def install(self, download=None, version=VERSION, server=b"server"):
        ran = []
        built = io.BytesIO()
        with tarfile.open(fileobj=built, mode="w:gz") as bundle:
            member = tarfile.TarInfo("victoria-traces-prod")
            member.size = len(server)
            bundle.addfile(member, io.BytesIO(server))
        archive = built.getvalue()

        def urlopen(url, timeout):
            self.assertEqual(url, fetch_tools.VICTORIATRACES_URL)
            return io.BytesIO(archive if download is None else download)

        def run(command, **_):
            ran.append(Path(command[0]).read_bytes())
            return mock.Mock(stdout="", stderr=version + "\n")

        digests = {
            "VICTORIATRACES_SHA256": hashlib.sha256(archive).hexdigest(),
            "VICTORIATRACES_EXEC_SHA256": hashlib.sha256(b"server").hexdigest(),
        }
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.multiple(fetch_tools, BIN=Path(d), **digests), \
                mock.patch.object(fetch_tools.urllib.request, "urlopen", urlopen), \
                mock.patch.object(fetch_tools.subprocess, "run", run), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                fetch_tools.install_victoriatraces()
                error = None
            except ValueError as raised:
                error = str(raised)
            left = sorted(p.name for p in Path(d).iterdir())
        return ran, left, error

    def test_url_and_digest_are_constants(self):
        self.assertEqual(
            fetch_tools.VICTORIATRACES_URL,
            "https://github.com/VictoriaMetrics/VictoriaTraces/releases/download/"
            "v0.13.0/victoria-traces-darwin-arm64-v0.13.0.tar.gz")
        self.assertEqual(
            fetch_tools.VICTORIATRACES_SHA256,
            "b0553e27fa77d979ab14032a3463dab5464776883cfb0bdc61fd071db93b8650")
        self.assertEqual(fetch_tools.VICTORIATRACES_VERSION, "0.13.0")

    def test_a_verified_download_is_run_and_installed(self):
        self.assertEqual(self.install(),
                         ([b"server"], ["victoria-traces", "victoria-traces.sha256"], None))

    def test_a_wrong_download_is_never_run(self):
        ran, left, error = self.install(download=b"tampered")
        self.assertEqual((ran, left), ([], []))
        self.assertIn("digest mismatch", error)

    def test_a_wrong_version_or_executable_is_not_installed(self):
        for wrong, message in (({"version": "victoria-traces-x-tags-v0.13.1-0"}, "wrong version"),
                               ({"server": b"other"}, "executable digest")):
            with self.subTest(wrong):
                _, left, error = self.install(**wrong)
                self.assertEqual(left, [])
                self.assertIn(message, error)


class OpenObservePin(unittest.TestCase):
    """Offline: the artifact download is faked. Nothing here is executed."""

    def install(self, tampered=None):
        """Run the installer with one layer altered; return what was left."""
        def packed(name, data):
            buffer = io.BytesIO()
            if name.endswith(".zip"):
                with zipfile.ZipFile(buffer, "w") as bundle:
                    bundle.writestr(fetch_tools.OPENOBSERVE_TAR, data)
            else:
                with tarfile.open(fileobj=buffer, mode="w:gz") as bundle:
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    bundle.addfile(info, io.BytesIO(data))
            return buffer.getvalue()

        tarball = packed("openobserve", b"server")
        artifact = packed("artifact.zip", tarball)
        digests = {
            "OPENOBSERVE_SHA256": artifact,
            "OPENOBSERVE_TAR_SHA256": tarball,
            "OPENOBSERVE_EXEC_SHA256": b"server",
        }
        digests = {name: hashlib.sha256(data).hexdigest() for name, data in digests.items()}
        if tampered:
            digests[tampered] = "0" * 64

        def fetch(api_path, output):
            self.assertEqual(api_path, fetch_tools.OPENOBSERVE_ARTIFACT)
            output.write(artifact)

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.multiple(fetch_tools, BIN=Path(d), fetch_artifact=fetch, **digests), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                fetch_tools.install_openobserve()
                error = None
            except ValueError as raised:
                error = str(raised)
            left = sorted(p.name for p in Path(d).iterdir())
        return left, error

    def test_a_verified_artifact_is_installed(self):
        self.assertEqual(self.install(), (["openobserve", "openobserve.sha256"], None))

    def test_a_mismatch_at_any_layer_installs_nothing(self):
        for name in ("OPENOBSERVE_SHA256", "OPENOBSERVE_TAR_SHA256",
                     "OPENOBSERVE_EXEC_SHA256"):
            with self.subTest(name):
                left, error = self.install(tampered=name)
                self.assertEqual(left, [])
                self.assertIn("digest mismatch", error)


if __name__ == "__main__":
    unittest.main()
