"""/health nennt den deployten Git-Commit; ohne git/.git faellt es still auf "unknown" zurueck."""
import subprocess

import pytest


def test_health_has_commit_fields(llmproxy_module):
    assert hasattr(llmproxy_module, "_COMMIT")
    assert llmproxy_module._COMMIT == "unknown" or len(llmproxy_module._COMMIT) == 7


def test_commit_info_from_real_checkout(llmproxy_module, tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "f").write_text("x")
    subprocess.run(["git", "-C", str(tmp_path), "add", "f"], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@t",
                    "commit", "-q", "-m", "m"], check=True)
    short, date = llmproxy_module._git_commit_info(str(tmp_path))
    assert len(short) == 7 and date and "T" in date


def test_commit_info_fallback_without_git_dir(llmproxy_module, tmp_path):
    assert llmproxy_module._git_commit_info(str(tmp_path)) == ("unknown", None)


def test_commit_info_fallback_without_git_binary(llmproxy_module, monkeypatch, tmp_path):
    def boom(*a, **k):
        raise FileNotFoundError("git")
    monkeypatch.setattr(subprocess, "run", boom)
    assert llmproxy_module._git_commit_info(str(tmp_path)) == ("unknown", None)
