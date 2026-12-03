"""scripts/install_winutils.py downloads only files that match the pinned hashes."""

import importlib.util
import io
import re
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parent.parent / "scripts" / "install_winutils.py"


def _module():
    spec = importlib.util.spec_from_file_location("install_winutils", _PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _opener(payloads):
    seen = []

    def opener(url, timeout):
        seen.append(url)
        return _Response(payloads[url.rsplit("/", 1)[1]])

    opener.seen = seen
    return opener


def _good(module, monkeypatch):
    payloads = {name: name.encode() for name in module.FILES}
    monkeypatch.setattr(
        module, "FILES", {name: module.sha256_of(data) for name, data in payloads.items()}
    )
    return payloads


def test_pins_are_a_commit_and_two_sha256_values():
    module = _module()
    assert re.fullmatch(r"[0-9a-f]{40}", module.COMMIT)
    assert module.COMMIT in module.BASE and f"hadoop-{module.HADOOP}/bin/" in module.BASE
    assert set(module.FILES) == {"winutils.exe", "hadoop.dll"}
    for digest in module.FILES.values():
        assert re.fullmatch(r"[0-9a-f]{64}", digest)


def test_verified_files_are_written(tmp_path, monkeypatch):
    module = _module()
    payloads = _good(module, monkeypatch)
    opener = _opener(payloads)
    bin_dir = module.install(tmp_path / "hadoop", opener)
    assert bin_dir == tmp_path / "hadoop" / "bin"
    assert (bin_dir / "winutils.exe").read_bytes() == b"winutils.exe"
    assert all(url.startswith(module.BASE) for url in opener.seen)
    assert module.check(tmp_path / "hadoop") == []


def test_a_file_that_does_not_match_is_never_written(tmp_path, monkeypatch):
    module = _module()
    payloads = _good(module, monkeypatch)
    payloads["hadoop.dll"] = b"tampered"
    with pytest.raises(module.InstallError, match="hadoop.dll failed verification"):
        module.install(tmp_path / "hadoop", _opener(payloads))
    assert not (tmp_path / "hadoop").exists()


def test_a_failed_download_is_an_install_error(tmp_path):
    module = _module()

    def broken(url, timeout):
        raise OSError("network down")

    with pytest.raises(module.InstallError, match="could not download"):
        module.install(tmp_path / "hadoop", broken)


def test_an_oversized_download_is_refused(tmp_path):
    module = _module()
    big = {name: b"x" * (module.MAX_BYTES + 1) for name in module.FILES}
    with pytest.raises(module.InstallError, match="larger than"):
        module.install(tmp_path / "hadoop", _opener(big))


def test_check_reports_missing_and_wrong_files(tmp_path):
    module = _module()
    assert len(module.check(tmp_path)) == 2
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "winutils.exe").write_bytes(b"other")
    problems = module.check(tmp_path)
    assert any("does not match" in p for p in problems)
    assert any("hadoop.dll is missing" in p for p in problems)


def test_github_env_receives_hadoop_home_and_path(tmp_path, monkeypatch):
    module = _module()
    payloads = _good(module, monkeypatch)
    monkeypatch.setattr(module.urllib.request, "urlopen", _opener(payloads))
    env, path = tmp_path / "env", tmp_path / "path"
    monkeypatch.setenv("GITHUB_ENV", str(env))
    monkeypatch.setenv("GITHUB_PATH", str(path))
    assert module.main(["--dest", str(tmp_path / "h"), "--github-env"]) == 0
    assert env.read_text(encoding="utf-8").startswith("HADOOP_HOME=")
    assert path.read_text(encoding="utf-8").strip().endswith("bin")
