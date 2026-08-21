import json
import os
from pathlib import Path
from typing import Optional

import polars as pl

# dagster を pandera より先にインポートしないと AssetExecutionContext の型チェックが壊れる
from dagster import AssetExecutionContext, asset

from .partitions import daily_partitions
from .silver_schema import ActionSchema, GamesSchema, HoraSchema, KyokuSchema
from .to_records import game_to_action_records, game_to_hora_records, game_to_kyoku_records

RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}


def _normalize_df_tiles(df: pl.DataFrame) -> pl.DataFrame:
    for col in df.columns:
        dtype = df[col].dtype
        if dtype == pl.String:
            expr = pl.col(col)
            for src, dst in RED_FIVE_MAP.items():
                expr = expr.str.replace_all(src, dst, literal=True)
            df = df.with_columns(expr.alias(col))
        elif dtype == pl.List(pl.String):
            expr = pl.col(col).list.eval(
                pl.element().replace(list(RED_FIVE_MAP.keys()), list(RED_FIVE_MAP.values()))
            )
            df = df.with_columns(expr.alias(col))
    return df


def _room_id_from_id(game_id: str) -> Optional[str]:
    parts = game_id.split("-")
    return parts[1] if len(parts) >= 2 else None


def _bronze_root() -> Path:
    return Path(
        os.environ.get(
            "TSUMOLAKE_BRONZE_ROOT",
            str(Path(__file__).parent.parent.parent / "lake" / "bronze" / "landing" / "tenhou" / "2026"),
        )
    )


def _load_bronze_files(date_str: str):
    """date_str (YYYYMMDD) に対応する Bronze .mjson ファイルを処理して返す。"""
    from mjai import parse_mjson_lines, process_game

    bronze_root = _bronze_root()
    results = []
    for path in sorted(bronze_root.glob(f"{date_str}*.mjson")):
        game_id = path.stem
        year = int(date_str[:4])
        month = int(date_str[4:6])

        raw_lines = path.read_text(encoding="utf-8").splitlines()
        good_lines = []
        for raw in raw_lines:
            raw = raw.strip()
            if not raw:
                continue
            try:
                json.loads(raw)
                good_lines.append(raw)
            except json.JSONDecodeError:
                pass

        if not good_lines:
            continue
        try:
            events = parse_mjson_lines("\n".join(good_lines))
            result = process_game(events)
        except Exception:
            continue

        results.append((game_id, date_str, year, month, result, events))
    return results


@asset(
    partitions_def=daily_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def games(context: AssetExecutionContext) -> pl.DataFrame:
    date_str = context.partition_key.replace("-", "")
    rows = []
    for game_id, game_date, year, _month, result, _ in _load_bronze_files(date_str):
        rows.append(
            {
                "game_id": game_id,
                "source": "tenhou",
                "game_date": game_date,
                "year": year,
                "player_names": list(result.names),
                "final_scores": list(result.final_scores),
                "final_ranks": list(result.final_rank),
                "num_kyoku": len(result.kyoku_results),
                "room_id": _room_id_from_id(game_id),
                "aka_flag": result.aka_flag,
            }
        )
    if not rows:
        return pl.DataFrame()
    df = GamesSchema.validate(_normalize_df_tiles(pl.DataFrame(rows)), lazy=True)
    context.log.info(f"games: {df.height} 行")
    return df


@asset(
    partitions_def=daily_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def kyoku(context: AssetExecutionContext) -> pl.DataFrame:
    date_str = context.partition_key.replace("-", "")
    rows = []
    for game_id, game_date, year, _month, result, _ in _load_bronze_files(date_str):
        recs = game_to_kyoku_records(result)
        for rec in recs:
            rec["game_id"] = game_id
            rec["source"] = "tenhou"
            rec["game_date"] = game_date
            rec["year"] = year
        rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df = KyokuSchema.validate(_normalize_df_tiles(pl.DataFrame(rows)), lazy=True)
    context.log.info(f"kyoku: {df.height} 行")
    return df


@asset(
    partitions_def=daily_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def hora(context: AssetExecutionContext) -> pl.DataFrame:
    date_str = context.partition_key.replace("-", "")
    rows = []
    for game_id, game_date, year, _month, result, events in _load_bronze_files(date_str):
        recs = game_to_hora_records(result, events)
        for rec in recs:
            rec["game_id"] = game_id
            rec["source"] = "tenhou"
            rec["game_date"] = game_date
            rec["year"] = year
        rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df = HoraSchema.validate(_normalize_df_tiles(pl.DataFrame(rows)), lazy=True)
    context.log.info(f"hora: {df.height} 行")
    return df


@asset(
    partitions_def=daily_partitions,
    key_prefix="silver",
    io_manager_key="parquet_io_manager",
    group_name="silver",
)
def actions(context: AssetExecutionContext) -> pl.DataFrame:
    date_str = context.partition_key.replace("-", "")
    rows = []
    for game_id, game_date, year, month, result, events in _load_bronze_files(date_str):
        recs = game_to_action_records(result, events, game_id=game_id)
        for rec in recs:
            rec["source"] = "tenhou"
            rec["game_date"] = game_date
            rec["year"] = year
            rec["month"] = month
        rows.extend(recs)
    if not rows:
        return pl.DataFrame()
    df = ActionSchema.validate(_normalize_df_tiles(pl.DataFrame(rows)), lazy=True)
    context.log.info(f"actions: {df.height} 行")
    return df


silver_assets = [games, kyoku, hora, actions]
