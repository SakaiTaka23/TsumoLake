"""bronze/tenhou_extracted アセットのテスト。"""

import io
import tarfile
from pathlib import Path

import pytest
from dagster import build_asset_context
from dagster_pipeline import defs
from dagster_pipeline.assets import _bronze_root
from dagster_pipeline.bronze import mjsoul_throne_extracted, tenhou_extracted


def _make_tar(tar_path: Path, files: dict[str, bytes]) -> None:
    tar_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, "w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))


def test_tenhou_extracted_flattens_top_level_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("TSUMOLAKE_LAKE_ROOT", str(tmp_path))
    tar_path = tmp_path / "bronze" / "landing" / "tenhou" / "tenhou-houou-2026.tar"
    _make_tar(
        tar_path,
        {
            "tenhou-houou-2026/2026010100gm-00a9-0000-aaaa.mjai.json.zst": b"data1",
            "tenhou-houou-2026/2026010200gm-00a9-0000-bbbb.mjai.json.zst": b"data2",
        },
    )

    result = tenhou_extracted(build_asset_context(partition_key="2026"))

    dst = tmp_path / "bronze" / "extracted" / "tenhou" / "2026"
    assert (dst / "2026010100gm-00a9-0000-aaaa.mjai.json.zst").read_bytes() == b"data1"
    assert (dst / "2026010200gm-00a9-0000-bbbb.mjai.json.zst").read_bytes() == b"data2"
    assert not (dst / "tenhou-houou-2026").exists()
    assert not (tmp_path / "bronze" / "extracted" / "tenhou" / ".2026.tmp").exists()
    assert not (tmp_path / "bronze" / "extracted" / "tenhou" / ".2026.staged").exists()
    assert result.metadata["file_count"] == 2


def test_tenhou_extracted_replaces_existing_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("TSUMOLAKE_LAKE_ROOT", str(tmp_path))
    dst = tmp_path / "bronze" / "extracted" / "tenhou" / "2026"
    dst.mkdir(parents=True)
    stale = dst / "stale.mjai.json.zst"
    stale.write_bytes(b"old")

    tar_path = tmp_path / "bronze" / "landing" / "tenhou" / "tenhou-houou-2026.tar"
    _make_tar(tar_path, {"tenhou-houou-2026/fresh.mjai.json.zst": b"new"})

    result = tenhou_extracted(build_asset_context(partition_key="2026"))

    assert not stale.exists()
    assert (dst / "fresh.mjai.json.zst").read_bytes() == b"new"
    assert result.metadata["file_count"] == 1


def test_tenhou_extracted_missing_tar_raises(tmp_path, monkeypatch):
    monkeypatch.setenv("TSUMOLAKE_LAKE_ROOT", str(tmp_path))
    with pytest.raises(FileNotFoundError, match="tenhou-houou-2026.tar"):
        tenhou_extracted(build_asset_context(partition_key="2026"))


def test_bronze_root_defaults_to_extracted(monkeypatch):
    monkeypatch.delenv("TSUMOLAKE_BRONZE_ROOT", raising=False)
    root = _bronze_root("2026")
    assert root.parts[-4:] == ("bronze", "extracted", "tenhou", "2026")


def test_defs_includes_bronze_extracted_asset():
    asset_keys = [spec.key.path for spec in defs.resolve_all_asset_specs()]
    assert ["bronze", "tenhou_extracted"] in asset_keys
    assert ["bronze", "mjsoul_throne_extracted"] in asset_keys
    assert ["silver", "mjsoul_throne", "games"] in asset_keys


def test_mjsoul_throne_extracted_flattens_top_level_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("TSUMOLAKE_LAKE_ROOT", str(tmp_path))
    tar_path = tmp_path / "bronze" / "landing" / "mjsoul" / "majsoul-throne-2026.tar"
    _make_tar(
        tar_path,
        {
            "majsoul-throne-2026/260101_009fac7b_c497_4c17_9664_0d0b5e52b032.mjai.json.zst": b"m1",
            "majsoul-throne-2026/260102_017041dc_179e_4165_af79_132a7c4aff37.mjai.json.zst": b"m2",
        },
    )

    result = mjsoul_throne_extracted(build_asset_context(partition_key="2026"))

    dst = tmp_path / "bronze" / "extracted" / "mjsoul_throne" / "2026"
    assert (dst / "260101_009fac7b_c497_4c17_9664_0d0b5e52b032.mjai.json.zst").read_bytes() == b"m1"
    assert (dst / "260102_017041dc_179e_4165_af79_132a7c4aff37.mjai.json.zst").read_bytes() == b"m2"
    assert not (dst / "majsoul-throne-2026").exists()
    assert result.metadata["file_count"] == 2
