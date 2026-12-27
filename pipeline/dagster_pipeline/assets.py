import calendar
import json
import os
import traceback
from pathlib import Path

import polars as pl
import zstandard

# dagster を pandera より先にインポートしないと AssetExecutionContext の型チェックが壊れる
from dagster import AssetExecutionContext, asset

from .partitions import daily_partitions, monthly_partitions
from .silver_schema import (
    ActionSchema,
    GamesSchema,
    HoraSchema,
    KawaSchema,
    KyokuSchema,
    ShantenSchema,
)
from .to_records import (
    game_to_action_records,
    game_to_hora_records,
    game_to_kawa_records,
    game_to_kyoku_records,
    game_to_shanten_records,
)

RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}

# 赤五正規化を適用するタイル列の明示リスト（非タイル String 列への誤適用を防ぐ）
_TILE_COLS: frozenset[str] = frozenset(
    {
        "dora_markers",
        "ura_dora_markers",
        "ura_dora",
        "hora_tile",
        "pai",
        "consumed",
        "actor_tehai",
        # 以下3列は game_to_dahai_records 用（将来のアセット化に備えて）
        # tile は kawa 用
        "tehai_before",
        "tehai_after",
        "tsumo_tile",
        "tile",
    }
)


def _normalize_df_tiles(df: pl.DataFrame) -> pl.DataFrame:
    exprs = []
    for col in df.columns:
        if col not in _TILE_COLS:
            continue
        dtype = df[col].dtype
        if dtype == pl.String:
            expr = pl.col(col)
            for src, dst in RED_FIVE_MAP.items():
                expr = expr.str.replace_all(src, dst, literal=True)
            exprs.append(expr.alias(col))
        elif dtype == pl.List(pl.String):
            expr = pl.col(col).list.eval(
                pl.element().replace(list(RED_FIVE_MAP.keys()), list(RED_FIVE_MAP.values()))
            )
            exprs.append(expr.alias(col))
    if exprs:
        df = df.with_columns(exprs)
    return df


def _rows_to_df(rows: list[dict]) -> pl.DataFrame:
    """全行を見て型推論する。

    polars の既定は先頭 100 行のみで推論するため、nullable 列（outcome_hora_han など）が
    先頭 100 行すべて null だと Null 型に確定し、後続の非 null 値で ComputeError になる。
    """
    return pl.DataFrame(rows, infer_schema_length=None)


def _room_id_from_id(game_id: str, source: str = "tenhou") -> str | None:
    if source == "mjsoul_throne":
        return "throne"
    parts = game_id.split("-")
    return parts[1] if len(parts) >= 2 else None


def _bronze_root(year: str, source: str = "tenhou") -> Path:
    return Path(
        os.environ.get(
            "TSUMOLAKE_BRONZE_ROOT",
            str(
                Path(__file__).parent.parent.parent
                / "lake"
                / "bronze"
                / "extracted"
                / source
                / year
            ),  # noqa: E501
        )
    )


def _quarantine_root() -> Path:
    return Path(
        os.environ.get(
            "TSUMOLAKE_QUARANTINE_ROOT",
            str(Path(__file__).parent.parent.parent / "lake" / "quarantine"),
        )
    )


_ZSTD_SUFFIX = ".mjai.json.zst"
_MJSON_SUFFIX = ".mjson"


def _game_id_from_path(path: Path) -> str:
    name = path.name
    if name.endswith(_ZSTD_SUFFIX):
        return name.removesuffix(_ZSTD_SUFFIX)
    if name.endswith(_MJSON_SUFFIX):
        return name.removesuffix(_MJSON_SUFFIX)
    return path.stem


def _iter_bronze_files(bronze_root: Path, date_str: str) -> list[Path]:
    """date_str (YYYYMMDD) に一致する .mjson / .mjai.json.zst を返す。

    天鳳の YYYYMMDD* 形式と雀魂の YYMMDD_* 形式の両方に一致させる。
    """
    short_date = date_str[2:]
    paths = [
        *bronze_root.glob(f"{date_str}*{_MJSON_SUFFIX}"),
        *bronze_root.glob(f"{date_str}*{_ZSTD_SUFFIX}"),
        *bronze_root.glob(f"{short_date}_*{_MJSON_SUFFIX}"),
        *bronze_root.glob(f"{short_date}_*{_ZSTD_SUFFIX}"),
    ]
    return sorted(set(paths))


_ZSTD_DECOMPRESSOR = zstandard.ZstdDecompressor()


def _read_bronze_text(path: Path) -> str:
    """Bronze ファイル（非圧縮 .mjson または zstd 圧縮 .mjai.json.zst）を UTF-8 テキストで読む。"""
    if path.suffix == ".zst":
        with path.open("rb") as f:
            with _ZSTD_DECOMPRESSOR.stream_reader(f) as reader:
                return reader.read().decode("utf-8")
    return path.read_text(encoding="utf-8")


def _load_bronze_files(
    date_str: str, context: AssetExecutionContext, source: str = "tenhou"
):
    """date_str (YYYYMMDD) に対応する Bronze ファイルを処理して返す。

    .mjson（非圧縮）と .mjai.json.zst（zstd 圧縮）の両方に対応する。
    失敗ファイルは quarantine に退避し、context.log に記録する。
    """
    from mjai import parse_mjson_lines

    from dagster_pipeline.processor import process_game

    bronze_root = _bronze_root(date_str[:4], source=source)
    quarantine_dir = _quarantine_root() / source / date_str[:4]
    results = []
    total = 0
    failed = 0

    for path in _iter_bronze_files(bronze_root, date_str):
        game_id = _game_id_from_path(path)
        year = int(date_str[:4])
        month = int(date_str[4:6])
        total += 1

        try:
            raw_lines = _read_bronze_text(path).splitlines()
        except Exception:
            failed += 1
            context.log.error(f"read failed: {game_id} ({path})\n{traceback.format_exc()}")
            continue
        good_lines = []
        bad_lines = []
        for raw in raw_lines:
            raw = raw.strip()
            if not raw:
                continue
            try:
                json.loads(raw)
                good_lines.append(raw)
            except json.JSONDecodeError:
                bad_lines.append(raw)

        if bad_lines:
            qpath = quarantine_dir / f"{game_id}.bad-json.jsonl"
            qpath.parent.mkdir(parents=True, exist_ok=True)
            qpath.write_text("\n".join(bad_lines), encoding="utf-8")
            context.log.warning(
                f"quarantine: {game_id} — JSON 不正行 {len(bad_lines)} 件 → {qpath}"
            )

        if not good_lines:
            failed += 1
            context.log.warning(f"skip: {game_id} — 有効行なし")
            continue

        try:
            events = parse_mjson_lines("\n".join(good_lines))
            result = process_game(events)
        except Exception:
            failed += 1
            qpath = quarantine_dir / f"{game_id}.parse-error.jsonl"
            qpath.parent.mkdir(parents=True, exist_ok=True)
            qpath.write_text("\n".join(raw_lines), encoding="utf-8")
            context.log.error(
                f"quarantine: {game_id} — parse/process 失敗\n{traceback.format_exc()}"
            )
            continue

        results.append((game_id, date_str, year, month, result, events))

    context.log.info(
        f"bronze {date_str}: {total} ファイル中 {len(results)} 件成功, {failed} 件失敗"
    )
    return results


def _warn_missing_bronze(context: AssetExecutionContext, source: str = "tenhou") -> None:
    """Bronze ディレクトリが無ければ警告する。アセット 1 回の実行につき 1 回だけ呼ぶ。"""
    bronze_root = _bronze_root(context.partition_key[:4], source=source)
    if not bronze_root.is_dir():
        context.log.warning(
            f"bronze ディレクトリが存在しません: {bronze_root} "
            f"(配置は {source}/<year>/。平置きなら TSUMOLAKE_BRONZE_ROOT で指定する)"
        )


def _warn_empty(context: AssetExecutionContext, name: str, source: str = "tenhou") -> None:
    """パーティション全体で処理対象が 0 件のとき警告する（出力・成否は変えない）。

    和了なしの月など 0 件が正常にありうるアセット（hora / actions / kawa / shanten）では
    呼ばない。対局が 0 件なら games / kyoku が空になるので、この 2 つで検知できる。
    """
    context.log.warning(
        f"{name}: パーティション {context.partition_key} の処理対象が 0 件です。"
        f"Bronze の配置（{_bronze_root(context.partition_key[:4], source=source)}）を確認してください"
    )


def _build_games(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    year_str, month_str = context.partition_key[:7].split("-")
    _, last_day = calendar.monthrange(int(year_str), int(month_str))
    rows = []
    for day in range(1, last_day + 1):
        date_str = f"{year_str}{month_str}{day:02d}"
        for game_id, game_date, year, month, result, _ in _load_bronze_files(
            date_str, context, source=source
        ):
            rows.append(
                {
                    "game_id": game_id,
                    "source": source,
                    "game_date": game_date,
                    "year": year,
                    "month": month,
                    "player_names": list(result.names),
                    "final_scores": list(result.final_scores),
                    "final_ranks": list(result.final_rank),
                    "num_kyoku": len(result.kyoku_results),
                    "room_id": _room_id_from_id(game_id, source=source),
                    "aka_flag": result.aka_flag,
                }
            )
    if not rows:
        _warn_empty(context, "games", source=source)
        return pl.DataFrame()
    df = GamesSchema.validate(_normalize_df_tiles(_rows_to_df(rows)), lazy=True)
    context.log.info(f"games ({source}): {df.height} 行")
    return df


def _build_kyoku(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    year_str, month_str = context.partition_key[:7].split("-")
    _, last_day = calendar.monthrange(int(year_str), int(month_str))
    rows = []
    for day in range(1, last_day + 1):
        date_str = f"{year_str}{month_str}{day:02d}"
        for game_id, game_date, year, month, result, _ in _load_bronze_files(
            date_str, context, source=source
        ):
            recs = game_to_kyoku_records(result)
            for rec in recs:
                rec["game_id"] = game_id
                rec["source"] = source
                rec["game_date"] = game_date
                rec["year"] = year
                rec["month"] = month
            rows.extend(recs)
    if not rows:
        _warn_empty(context, "kyoku", source=source)
        return pl.DataFrame()
    df = KyokuSchema.validate(_normalize_df_tiles(_rows_to_df(rows)), lazy=True)
    context.log.info(f"kyoku ({source}): {df.height} 行")
    return df


def _build_hora(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    year_str, month_str = context.partition_key[:7].split("-")
    _, last_day = calendar.monthrange(int(year_str), int(month_str))
    rows = []
    for day in range(1, last_day + 1):
        date_str = f"{year_str}{month_str}{day:02d}"
        for game_id, game_date, year, month, result, events in _load_bronze_files(
            date_str, context, source=source
        ):
            recs = game_to_hora_records(result, events)
            for rec in recs:
                rec["game_id"] = game_id
                rec["source"] = source
                rec["game_date"] = game_date
                rec["year"] = year
                rec["month"] = month
            rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df = HoraSchema.validate(_normalize_df_tiles(_rows_to_df(rows)), lazy=True)
    context.log.info(f"hora ({source}): {df.height} 行")
    return df


def _build_actions(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    date_str = context.partition_key.replace("-", "")
    rows = []
    for game_id, game_date, year, month, result, events in _load_bronze_files(
        date_str, context, source=source
    ):
        recs = game_to_action_records(events, game_id=game_id)
        for rec in recs:
            rec["source"] = source
            rec["game_date"] = game_date
            rec["year"] = year
            rec["month"] = month
        rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df_raw = _normalize_df_tiles(_rows_to_df(rows))
    before = df_raw.height
    df_deduped = df_raw.unique(subset=["game_id", "kyoku_seq", "event_seq"])
    if df_deduped.height < before:
        removed = before - df_deduped.height
        context.log.warning(f"actions: {removed} 重複行を除去 ({before} → {df_deduped.height})")
    df = ActionSchema.validate(df_deduped, lazy=True)
    context.log.info(f"actions ({source}): {df.height} 行")
    return df


def _build_kawa(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    year_str, month_str = context.partition_key[:7].split("-")
    _, last_day = calendar.monthrange(int(year_str), int(month_str))
    rows = []
    for day in range(1, last_day + 1):
        date_str = f"{year_str}{month_str}{day:02d}"
        for game_id, game_date, year, month, result, events in _load_bronze_files(
            date_str, context, source=source
        ):
            recs = game_to_kawa_records(events, game_id=game_id)
            for rec in recs:
                rec["source"] = source
                rec["game_date"] = game_date
                rec["year"] = year
                rec["month"] = month
            rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df_raw = _normalize_df_tiles(_rows_to_df(rows))
    key = ["game_id", "kyoku_seq", "player_id", "discard_seq"]
    before = df_raw.height
    df_deduped = df_raw.unique(subset=key, maintain_order=True)
    if df_deduped.height < before:
        removed = before - df_deduped.height
        context.log.warning(f"kawa: {removed} 重複行を除去 ({before} → {df_deduped.height})")
    df = KawaSchema.validate(df_deduped, lazy=True)
    context.log.info(f"kawa ({source}): {df.height} 行")
    return df


def _build_shanten(context: AssetExecutionContext, source: str = "tenhou") -> pl.DataFrame:
    _warn_missing_bronze(context, source=source)
    year_str, month_str = context.partition_key[:7].split("-")
    _, last_day = calendar.monthrange(int(year_str), int(month_str))
    rows = []
    for day in range(1, last_day + 1):
        date_str = f"{year_str}{month_str}{day:02d}"
        for game_id, game_date, year, month, result, events in _load_bronze_files(
            date_str, context, source=source
        ):
            try:
                recs = game_to_shanten_records(events, game_id=game_id)
            except ValueError:
                # 手牌枚数の不整合など。対局単位でスキップして他の対局は書き出す
                context.log.error(f"shanten: {game_id} — 計算失敗\n{traceback.format_exc()}")
                continue
            for rec in recs:
                rec["source"] = source
                rec["game_date"] = game_date
                rec["year"] = year
                rec["month"] = month
            rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df_raw = _normalize_df_tiles(_rows_to_df(rows))
    key = ["game_id", "kyoku_seq", "player_id", "discard_seq"]
    before = df_raw.height
    df_deduped = df_raw.unique(subset=key, maintain_order=True)
    if df_deduped.height < before:
        removed = before - df_deduped.height
        context.log.warning(f"shanten: {removed} 重複行を除去 ({before} → {df_deduped.height})")
    df = ShantenSchema.validate(df_deduped, lazy=True)
    context.log.info(f"shanten ({source}): {df.height} 行")
    return df


@asset(
    partitions_def=monthly_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def games(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_games(context, source="tenhou")


@asset(
    partitions_def=monthly_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def kyoku(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_kyoku(context, source="tenhou")


@asset(
    partitions_def=monthly_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def hora(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_hora(context, source="tenhou")


@asset(
    partitions_def=daily_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def actions(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_actions(context, source="tenhou")


@asset(
    partitions_def=monthly_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def kawa(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_kawa(context, source="tenhou")


@asset(
    partitions_def=monthly_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def shanten(context: AssetExecutionContext) -> pl.DataFrame:
    """打牌ごとのシャンテン数・有効牌。キーは kawa と同じ。"""
    return _build_shanten(context, source="tenhou")


_MJSOUL_THRONE = "mjsoul_throne"


@asset(
    name="games",
    partitions_def=monthly_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_games(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_games(context, source=_MJSOUL_THRONE)


@asset(
    name="kyoku",
    partitions_def=monthly_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_kyoku(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_kyoku(context, source=_MJSOUL_THRONE)


@asset(
    name="hora",
    partitions_def=monthly_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_hora(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_hora(context, source=_MJSOUL_THRONE)


@asset(
    name="actions",
    partitions_def=daily_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_actions(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_actions(context, source=_MJSOUL_THRONE)


@asset(
    name="kawa",
    partitions_def=monthly_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_kawa(context: AssetExecutionContext) -> pl.DataFrame:
    return _build_kawa(context, source=_MJSOUL_THRONE)


@asset(
    name="shanten",
    partitions_def=monthly_partitions,
    key_prefix=["silver", _MJSOUL_THRONE],
    io_manager_key="parquet_io_manager",
    group_name="silver_mjsoul_throne",
    metadata={"source": _MJSOUL_THRONE},
)
def mjsoul_throne_shanten(context: AssetExecutionContext) -> pl.DataFrame:
    """打牌ごとのシャンテン数・有効牌（雀魂王座の間）。"""
    return _build_shanten(context, source=_MJSOUL_THRONE)


silver_assets = [
    games,
    kyoku,
    hora,
    actions,
    kawa,
    shanten,
    mjsoul_throne_games,
    mjsoul_throne_kyoku,
    mjsoul_throne_hora,
    mjsoul_throne_actions,
    mjsoul_throne_kawa,
    mjsoul_throne_shanten,
]
