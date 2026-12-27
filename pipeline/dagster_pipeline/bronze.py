import os
import shutil
import tarfile
from pathlib import Path

from dagster import AssetExecutionContext, MaterializeResult, asset

from .partitions import mjsoul_throne_year_partitions, tenhou_year_partitions


def _lake_root() -> Path:
    return Path(
        os.environ.get(
            "TSUMOLAKE_LAKE_ROOT",
            str(Path(__file__).parent.parent.parent / "lake"),
        )
    )


def _landing_dir(source: str = "tenhou") -> Path:
    return _lake_root() / "bronze" / "landing" / source


def _extracted_dir(source: str = "tenhou") -> Path:
    return _lake_root() / "bronze" / "extracted" / source


def _extract_tar(
    context: AssetExecutionContext,
    *,
    src: Path,
    extracted_root: Path,
    year: str,
    label: str,
) -> MaterializeResult:
    if not src.is_file():
        raise FileNotFoundError(f"tar ファイルが見つかりません: {src}")

    extracted_root.mkdir(parents=True, exist_ok=True)
    dst = extracted_root / year
    tmp = extracted_root / f".{year}.tmp"

    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(src) as tar:
            tar.extractall(tmp, filter="data")

        # tar 内の単一トップレベルディレクトリ（例: tenhou-houou-2026/）は剥がしてフラット配置する
        entries = list(tmp.iterdir())
        if len(entries) == 1 and entries[0].is_dir():
            inner = entries[0]
            staged = extracted_root / f".{year}.staged"
            shutil.rmtree(staged, ignore_errors=True)
            inner.rename(staged)
            shutil.rmtree(tmp, ignore_errors=True)
            tmp = staged

        shutil.rmtree(dst, ignore_errors=True)
        tmp.rename(dst)
    except Exception:
        shutil.rmtree(tmp, ignore_errors=True)
        raise

    count = sum(1 for p in dst.rglob("*") if p.is_file())
    context.log.info(f"{label} {year}: {count} ファイル展開 ({src} -> {dst})")
    return MaterializeResult(
        metadata={"file_count": count, "source": str(src), "destination": str(dst)}
    )


@asset(
    partitions_def=tenhou_year_partitions,
    key_prefix="bronze",
    group_name="bronze",
)
def tenhou_extracted(context: AssetExecutionContext) -> MaterializeResult:
    """landing の年別 tar (tenhou-houou-{year}.tar) を extracted/tenhou/{year}/ に展開する。"""
    year = context.partition_key
    src = _landing_dir("tenhou") / f"tenhou-houou-{year}.tar"
    return _extract_tar(
        context,
        src=src,
        extracted_root=_extracted_dir("tenhou"),
        year=year,
        label="tenhou_extracted",
    )


@asset(
    partitions_def=mjsoul_throne_year_partitions,
    key_prefix="bronze",
    group_name="bronze",
)
def mjsoul_throne_extracted(context: AssetExecutionContext) -> MaterializeResult:
    """landing の年別 tar (majsoul-throne-{year}.tar) を extracted/mjsoul_throne/{year}/ に展開する。"""
    year = context.partition_key
    src = _landing_dir("mjsoul") / f"majsoul-throne-{year}.tar"
    return _extract_tar(
        context,
        src=src,
        extracted_root=_extracted_dir("mjsoul_throne"),
        year=year,
        label="mjsoul_throne_extracted",
    )


bronze_assets = [tenhou_extracted, mjsoul_throne_extracted]
