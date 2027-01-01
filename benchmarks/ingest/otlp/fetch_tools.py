#!/usr/bin/env python3
"""Install only the pinned native benchmark tools into the ignored bin directory."""

import hashlib
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request
import zipfile

BIN = Path(__file__).resolve().parents[1] / "bin"
# SHA-256 values from the projects' release asset manifests, in Loki/Collector order.
ARCHIVES = {
    ("darwin", "arm64"): ("e991ddbd16ad7d85c00372ad28529ea30c2a09b71d5d23ef02a018c0a6865059",
                          "f9a0ed310e9beeb0fabca9d9c24bd0d3467f6339e3207710dbd66a6adf1298f6"),
    ("darwin", "amd64"): ("cfd44c7d93cd7eefa85c6eadc6f9e6cc56418958fdcfb95cbb38ec035a942c30",
                          "7d14e5c14bcb930d55f2bd5d3fbb3734be5fd2889698488e65e488efda5473c9"),
    ("linux", "arm64"): ("13c3f926c8bb020b225b2802fa8e2d4e969186d6d2a8fd15e26f323a71beff83",
                         "376420729c862230807bc89811d07d10031eaeca3f6481fe371a2bdcefd2c8fa"),
    ("linux", "amd64"): ("200e74f7e631969bd0f2a066a2e1d33cdea9b3c0801aaaa7d78947c4ac29bddb",
                         "bd6e73d94bf3359ad6fac25529a8ee308adb9b0b8a0e8af034ed3891fbe5aa33"),
}
# Derived executable SHA-256 of the pinned Collector, recorded at install time
# after the archive digest is verified. Only platforms exercised so far are
# pinned; others derive the value and record it in <binary>.sha256.
COLLECTOR_EXEC = {
    ("darwin", "arm64"): "b19bcb7c192c77126ba530fed7bf361183d125b8a9decdec265cbb68b856cc2b",
}
# The same for Loki, pinned for macOS arm64 only.
LOKI_EXEC_SHA256 = "93a42457a30a682cecc9e6d1bd94b6abe81eb1d176b795791c6a2d811136f597"
# ClickHouse ships a bare executable, pinned for macOS arm64 only. The digest is
# the one in GitHub's release metadata for the asset.
CLICKHOUSE_VERSION = "26.12.7.8"
CLICKHOUSE_URL = ("https://github.com/ClickHouse/ClickHouse/releases/download/"
                  "v26.12.7.8-stable/clickhouse-macos-aarch64")
CLICKHOUSE_SHA256 = "3a42e96cff225acebf725da0978114ce838924477e5655705eb70ee239f5b8f9"
# The download is self-extracting: its first run replaces the file with the
# server itself. Derived at install time from the verified download above.
CLICKHOUSE_EXEC_SHA256 = "dc713c366a0a25bd8681b4fba41ec4ab4bb5dadf1532e42523f972e326d10100"
# VictoriaTraces, pinned for macOS arm64 only: the release archive and digest
# the v0.3 trial used.
VICTORIATRACES_VERSION = "0.13.0"
VICTORIATRACES_URL = ("https://github.com/VictoriaMetrics/VictoriaTraces/releases/download/"
                      "v0.13.0/victoria-traces-darwin-arm64-v0.13.0.tar.gz")
VICTORIATRACES_SHA256 = "b0553e27fa77d979ab14032a3463dab5464776883cfb0bdc61fd071db93b8650"
# Derived at install time from the verified archive's one member.
VICTORIATRACES_EXEC_SHA256 = "ac8c3ee49c2ff8d51358353f843a92c06d112922b1f731717f5c3139d7cf7e05"
# OpenObserve OSS, pinned for macOS arm64 only. The v1.3.0 release attaches no
# binary, so this is the darwin-arm64 artifact of the project's own Release
# workflow for the tag push at commit ca080989783d8b70f85b97529e874ba632ecc5e2
# (features: mimalloc; no enterprise). The artifact digest is GitHub's, the
# tarball digest is the workflow's own .sha256sum artifact, and the executable
# digest was derived after both matched. Artifact downloads need `gh` to be
# signed in, and this one expires on 2027-03-23.
OPENOBSERVE_VERSION = "1.3.0"
OPENOBSERVE_ARTIFACT = "repos/openobserve/openobserve/actions/artifacts/17635608001/zip"
OPENOBSERVE_SHA256 = "506d9eea61bed782ab7d4155ae6536d5a554c825cda1db0c0fbe7e9be0f8a075"
OPENOBSERVE_TAR = "openobserve-v1.3.0-darwin-arm64.tar.gz"
OPENOBSERVE_TAR_SHA256 = "0368e5efa11d44f42187697009150ea467126a994e3a2640d9758f208295bbed"
OPENOBSERVE_EXEC_SHA256 = "0f47073b4623108da65bb78516227dbce8e63868dfcd660e945feab97cbd9bae"


def verify(name, path, expected):
    """Raise unless the file's SHA-256 is expected."""
    sha = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            sha.update(chunk)
    actual = sha.hexdigest()
    if actual != expected:
        raise ValueError(f"{name} digest mismatch (got {actual})")


def fetch_artifact(api_path, output):
    subprocess.run(["gh", "api", api_path], stdout=output, check=True, timeout=600)


def install_openobserve():
    with tempfile.TemporaryDirectory(dir=BIN) as d:
        artifact, tarball = Path(d) / "artifact.zip", Path(d) / "release.tar.gz"
        binary = Path(d) / "openobserve"
        with artifact.open("wb") as output:
            fetch_artifact(OPENOBSERVE_ARTIFACT, output)
        verify("openobserve artifact", artifact, OPENOBSERVE_SHA256)
        with zipfile.ZipFile(artifact) as bundle, bundle.open(OPENOBSERVE_TAR) as source:
            with tarball.open("wb") as output:
                shutil.copyfileobj(source, output)
        verify("openobserve tarball", tarball, OPENOBSERVE_TAR_SHA256)
        with tarfile.open(tarball) as bundle, bundle.extractfile("openobserve") as source:
            with binary.open("wb") as output:
                shutil.copyfileobj(source, output)
        verify("openobserve executable", binary, OPENOBSERVE_EXEC_SHA256)
        # Only a verified file is made executable.
        binary.chmod(0o755)
        (BIN / "openobserve.sha256").write_text(OPENOBSERVE_EXEC_SHA256 + "\n")
        binary.replace(BIN / "openobserve")
        print(f"Installed openobserve {OPENOBSERVE_VERSION} from verified artifact {OPENOBSERVE_SHA256}")


def download(name, url, path, expected):
    """Save url to path; raise unless its SHA-256 is expected."""
    sha = hashlib.sha256()
    with urllib.request.urlopen(url, timeout=60) as response, path.open("wb") as output:
        for chunk in iter(lambda: response.read(1 << 20), b""):
            sha.update(chunk)
            output.write(chunk)
    if sha.hexdigest() != expected:
        raise ValueError(f"{name} release digest mismatch (downloaded {sha.hexdigest()})")


def install_clickhouse():
    with tempfile.TemporaryDirectory(dir=BIN) as d:
        binary = Path(d) / "clickhouse"
        download("clickhouse", CLICKHOUSE_URL, binary, CLICKHOUSE_SHA256)
        # Only a verified file is made executable and run.
        binary.chmod(0o755)
        version = subprocess.run([str(binary), "local", "--version"], cwd=d, check=True,
                                 capture_output=True, text=True, timeout=300).stdout
        if f" version {CLICKHOUSE_VERSION} " not in version:
            raise ValueError(f"clickhouse reports the wrong version: {version.strip()}")
        installed = hashlib.sha256(binary.read_bytes()).hexdigest()
        if installed != CLICKHOUSE_EXEC_SHA256:
            raise ValueError(f"clickhouse executable digest mismatch (derived {installed})")
        (BIN / "clickhouse.sha256").write_text(installed + "\n")
        binary.replace(BIN / "clickhouse")
        print(f"Installed clickhouse {CLICKHOUSE_VERSION} from verified download {CLICKHOUSE_SHA256}")


def install_victoriatraces():
    with tempfile.TemporaryDirectory(dir=BIN) as d:
        archive = Path(d) / "archive"
        download("victoria-traces", VICTORIATRACES_URL, archive, VICTORIATRACES_SHA256)
        binary = Path(d) / "victoria-traces"
        with tarfile.open(archive) as bundle:
            # Listed so that a licence file, if the release ships one, is on record.
            print("victoria-traces archive holds: " + ", ".join(bundle.getnames()))
            with bundle.extractfile("victoria-traces-prod") as source, binary.open("wb") as output:
                shutil.copyfileobj(source, output)
        # Only a verified file is made executable and run.
        binary.chmod(0o755)
        reply = subprocess.run([str(binary), "-version"], cwd=d, check=True,
                               capture_output=True, text=True, timeout=60)
        version = (reply.stdout + reply.stderr).strip()
        if f"-tags-v{VICTORIATRACES_VERSION}-" not in version:
            raise ValueError(f"victoria-traces reports the wrong version: {version}")
        installed = hashlib.sha256(binary.read_bytes()).hexdigest()
        if installed != VICTORIATRACES_EXEC_SHA256:
            raise ValueError(f"victoria-traces executable digest mismatch (derived {installed})")
        (BIN / "victoria-traces.sha256").write_text(installed + "\n")
        binary.replace(BIN / "victoria-traces")
        print(f"Installed {version} from verified archive {VICTORIATRACES_SHA256}")


def install(name, url, member, expected, exec_expected=None):
    with tempfile.TemporaryDirectory(dir=BIN) as d:
        archive = Path(d) / "archive"
        download(name, url, archive, expected)
        binary = Path(d) / name
        with (zipfile.ZipFile(archive) if name == "loki" else tarfile.open(archive)) as bundle:
            source = bundle.open(member) if name == "loki" else bundle.extractfile(member)
            with source, binary.open("wb") as output:
                shutil.copyfileobj(source, output)
        binary.chmod(0o755)
        if exec_expected is not None:
            exec_sha = hashlib.sha256(binary.read_bytes()).hexdigest()
            if exec_sha != exec_expected:
                raise ValueError(f"{name} executable digest mismatch (derived {exec_sha})")
            (BIN / f"{name}.sha256").write_text(exec_sha + "\n")
        binary.replace(BIN / name)
        print(f"Installed {name} from verified archive {expected}")


if __name__ == "__main__":
    system = platform.system().lower()
    machine = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), platform.machine())
    if (system, machine) not in ARCHIVES:
        raise SystemExit("Supported trial hosts are macOS and Linux on amd64 and arm64")
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=("clickhouse", "collector", "loki", "openobserve",
                                           "victoria-traces"),
                        default=None, help="install only one pinned tool; clickhouse, openobserve "
                                           "and victoria-traces are installed only when named")
    args = parser.parse_args()
    if args.only == "clickhouse" and (system, machine) != ("darwin", "arm64"):
        raise SystemExit("ClickHouse is pinned for macOS arm64 only")
    if args.only == "victoria-traces" and (system, machine) != ("darwin", "arm64"):
        raise SystemExit("VictoriaTraces is pinned for macOS arm64 only")
    if args.only == "openobserve" and (system, machine) != ("darwin", "arm64"):
        raise SystemExit("OpenObserve is pinned for macOS arm64 only")
    loki, collector = ARCHIVES[system, machine]
    BIN.mkdir(parents=True, exist_ok=True)
    if args.only == "clickhouse":
        install_clickhouse()
    if args.only == "victoria-traces":
        install_victoriatraces()
    if args.only == "openobserve":
        install_openobserve()
    base = "https://github.com"
    if args.only in (None, "loki"):
        member = f"loki-{system}-{machine}"
        install("loki", f"{base}/grafana/loki/releases/download/v3.7.10/{member}.zip", member, loki,
                LOKI_EXEC_SHA256 if (system, machine) == ("darwin", "arm64") else None)
    if args.only in (None, "collector"):
        asset = f"otelcol-contrib_0.165.0_{system}_{machine}.tar.gz"
        install("otelcol-contrib", f"{base}/open-telemetry/opentelemetry-collector-releases/releases/download/v0.165.0/{asset}",
                "otelcol-contrib", collector, COLLECTOR_EXEC.get((system, machine)))
