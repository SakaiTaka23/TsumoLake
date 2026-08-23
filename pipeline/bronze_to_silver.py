#!/usr/bin/env python3
"""Bronze → Silver パイプライン。

mjson (JSON Lines) ファイルを読み込み、games/kyoku テーブルを
Parquet 形式で lake/silver/ に書き出す。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl
from mjai import parse_mjson_lines, process_game
from to_records import game_to_action_records, game_to_hora_records, game_to_kyoku_records
from tqdm import tqdm

RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}

# Parquet 追記時の行同一性キー。
# games は 1 ゲーム 1 行なので game_id のみ。
# kyoku は 1 ゲーム複数局あり、bakaze を含めないと E1/S1/W1 が衝突する。
GAMES_KEY = ["game_id"]
KYOKU_KEY = ["game_id", "bakaze", "kyoku", "honba"]
HORA_KEY = ["game_id", "bakaze", "kyoku", "honba", "actor"]
ACTION_KEY = ["game_id", "kyoku_seq", "event_seq"]


def _normalize_df_tiles(df: pl.DataFrame) -> pl.DataFrame:
    """文字列カラムおよびリスト<文字列>カラム中の赤五表記を 0m/0p/0s に統一する。"""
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


def _game_date_from_id(game_id: str) -> str:
    """game_id 先頭 8 桁が YYYYMMDD（天鳳形式）。"""
    date = game_id[:8]
    if not date.isdigit():
        raise ValueError(
            f"天鳳形式の game_id ではありません（先頭8桁が YYYYMMDD でない）: {game_id}"
        )
    return date


def _year_from_id(game_id: str) -> int:
    """天鳳形式の game_id から年を取り出す。"""
    return int(_game_date_from_id(game_id)[:4])


def _room_id_from_id(game_id: str) -> str | None:
    """game_id の形式: YYYYMMDDHHgm-ROOM-0000-HASH（天鳳形式）"""
    parts = game_id.split("-")
    if len(parts) >= 2:
        return parts[1]
    return None


def _load_processed_ids(meta_path: Path) -> set[str]:
    if meta_path.exists():
        lines = meta_path.read_text(encoding="utf-8").splitlines()
        return {ln.strip() for ln in lines if ln.strip()}
    return set()


def _save_processed_ids(meta_path: Path, ids: set[str]) -> None:
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    meta_path.write_text("\n".join(sorted(ids)), encoding="utf-8")


def _write_quarantine(qdir: Path, game_id: str, year: int, lines: list[str]) -> None:
    out = qdir / str(year) / f"{game_id}.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")


def _process_file(
    path: Path,
    source: str,
    quarantine_dir: Path,
) -> tuple[dict | None, list[dict] | None, list[dict] | None, list[dict] | None, list[str]]:
    """1ファイルを処理して (game_record, kyoku_records, hora_records, action_records, bad_lines) を返す。"""
    game_id = path.stem
    year = _year_from_id(game_id)
    game_date = _game_date_from_id(game_id)

    raw_lines = path.read_text(encoding="utf-8").splitlines()
    bad_lines: list[str] = []
    good_lines: list[str] = []

    for raw in raw_lines:
        raw = raw.strip()
        if not raw:
            continue
        try:
            json.loads(raw)  # 構文チェックのみ
            good_lines.append(raw)
        except json.JSONDecodeError:
            bad_lines.append(raw)

    if bad_lines:
        _write_quarantine(quarantine_dir, game_id, year, bad_lines)

    if not good_lines:
        return None, None, None, None, bad_lines

    try:
        events = parse_mjson_lines("\n".join(good_lines))
        result = process_game(events)
    except Exception:
        # パース・処理自体に失敗した場合はファイル全体を quarantine
        _write_quarantine(quarantine_dir, game_id, year, raw_lines)
        return None, None, None, None, raw_lines

    # games レコード
    game_rec = {
        "game_id": game_id,
        "source": source,
        "game_date": game_date,
        "year": year,
        "player_names": list(result.names),
        "final_scores": list(result.final_scores),
        "final_ranks": list(result.final_rank),
        "num_kyoku": len(result.kyoku_results),
        "room_id": _room_id_from_id(game_id),
        "aka_flag": result.aka_flag,
    }

    # kyoku レコード (game_id/source/game_date/year を付与)
    kyoku_recs = game_to_kyoku_records(result)
    for rec in kyoku_recs:
        rec["game_id"] = game_id
        rec["source"] = source
        rec["game_date"] = game_date
        rec["year"] = year

    # hora レコード (game_id/source/game_date/year を付与)
    hora_recs = game_to_hora_records(result, events)
    for rec in hora_recs:
        rec["game_id"] = game_id
        rec["source"] = source
        rec["game_date"] = game_date
        rec["year"] = year

    # action レコード (game_id/source/game_date/year を付与)
    action_recs = game_to_action_records(result, events, game_id=game_id)
    for rec in action_recs:
        rec["source"] = source
        rec["game_date"] = game_date
        rec["year"] = year

    return game_rec, kyoku_recs, hora_recs, action_recs, bad_lines


def _write_parquet(
    df: pl.DataFrame,
    path: Path,
    schema_cls=None,
    unique_subset: list[str] | None = None,
) -> None:
    """既存 Parquet があればマージ（追記）してから書き出す。

    polars の write_parquet は追記しないため、既存ファイルを読み込んで
    concat する。unique_subset は行の同一性を決めるキー列（重複時は
    新しい行を採用）。
    """
    if schema_cls is not None:
        try:
            schema_cls.validate(df, lazy=True)
        except Exception as e:
            print(f"  警告: {schema_cls.__name__} スキーマ検証失敗: {e}")
    path.parent.mkdir(parents=True, exist_ok=True)

    if path.exists():
        existing = pl.read_parquet(path)
        before = existing.height
        df = pl.concat([existing, df], how="diagonal_relaxed")
        if unique_subset:
            missing = [c for c in unique_subset if c not in df.columns]
            if missing:
                raise ValueError(f"{path}: 重複排除キー列が存在しません: {missing}")
            df = df.unique(subset=unique_subset, keep="last")
        df = df.sort(unique_subset) if unique_subset else df
        print(f"  既存 {before} 行にマージ → {df.height} 行")

    df.write_parquet(
        path,
        compression="zstd",
        statistics=True,
        row_group_size=100_000,
    )


def run(
    input_dir: Path,
    lake_root: Path,
    source: str,
    year_filter: int | None,
    limit: int | None,
) -> None:
    quarantine_dir = lake_root / "quarantine" / source
    meta_path = lake_root / "meta" / "processed_ids.txt"

    processed_ids = _load_processed_ids(meta_path)

    # 対象ファイルを列挙
    all_files = sorted(input_dir.glob("*.mjson"))
    if year_filter is not None:
        all_files = [f for f in all_files if f.stem[:4] == str(year_filter)]

    # 未処理のみ
    pending = [f for f in all_files if f.stem not in processed_ids]
    if limit is not None:
        pending = pending[:limit]

    print(
        f"対象ファイル数: {len(pending)} / 全 {len(all_files)} (処理済みスキップ: {len(all_files) - len(pending)})"
    )

    if not pending:
        print("処理するファイルがありません。")
        return

    game_records: list[dict] = []
    kyoku_records: list[dict] = []
    hora_records: list[dict] = []
    action_records: list[dict] = []
    newly_processed: set[str] = set()
    quarantine_count = 0
    skipped: list[tuple[str, str]] = []

    for path in tqdm(pending, desc="Processing", unit="file"):
        try:
            game_rec, kyoku_recs, hora_recs, action_recs, bad_lines = _process_file(path, source, quarantine_dir)
        except ValueError as e:
            # game_id が天鳳形式でない等。1ファイルの失敗で全体を止めない
            skipped.append((path.name, str(e)))
            continue

        if bad_lines:
            quarantine_count += len(bad_lines)

        if game_rec is not None:
            game_records.append(game_rec)
            kyoku_records.extend(kyoku_recs or [])
            hora_records.extend(hora_recs or [])
            action_records.extend(action_recs or [])
            newly_processed.add(path.stem)

    print(f"\n成功: {len(game_records)} ゲーム, quarantine 行数: {quarantine_count}")

    if skipped:
        print(f"スキップ: {len(skipped)} ファイル（game_id が不正）")
        for name, reason in skipped[:10]:
            print(f"  {name}: {reason}")
        if len(skipped) > 10:
            print(f"  ... 他 {len(skipped) - 10} 件")

    if not game_records:
        print("出力なし。")
        return

    # DataFrame 化してスキーマ検証 & Parquet 書き出し
    # year ごとにパーティション分割
    years = sorted({r["year"] for r in game_records})
    for yr in years:
        g_rows = [r for r in game_records if r["year"] == yr]
        k_rows = [r for r in kyoku_records if r["year"] == yr]
        h_rows = [r for r in hora_records if r["year"] == yr]
        a_rows = [r for r in action_records if r["year"] == yr]

        games_df = _normalize_df_tiles(pl.DataFrame(g_rows))
        kyoku_df = _normalize_df_tiles(pl.DataFrame(k_rows)) if k_rows else pl.DataFrame()
        hora_df = _normalize_df_tiles(pl.DataFrame(h_rows)) if h_rows else pl.DataFrame()
        action_df = _normalize_df_tiles(pl.DataFrame(a_rows)) if a_rows else pl.DataFrame()

        from silver_schema import ActionSchema, GamesSchema, HoraSchema, KyokuSchema

        part = f"source={source}/year={yr}"
        games_path = lake_root / "silver" / "games" / part / "data.parquet"
        _write_parquet(games_df, games_path, schema_cls=GamesSchema, unique_subset=GAMES_KEY)
        print(f"  games  → {games_path} ({len(games_df)} rows 追加)")

        if not kyoku_df.is_empty():
            kyoku_path = lake_root / "silver" / "kyoku" / part / "data.parquet"
            _write_parquet(kyoku_df, kyoku_path, schema_cls=KyokuSchema, unique_subset=KYOKU_KEY)
            print(f"  kyoku  → {kyoku_path} ({len(kyoku_df)} rows 追加)")

        if not hora_df.is_empty():
            hora_path = lake_root / "silver" / "hora" / part / "data.parquet"
            _write_parquet(hora_df, hora_path, schema_cls=HoraSchema, unique_subset=HORA_KEY)
            print(f"  hora   → {hora_path} ({len(hora_df)} rows 追加)")

        if not action_df.is_empty():
            action_path = lake_root / "silver" / "actions" / part / "data.parquet"
            _write_parquet(action_df, action_path, schema_cls=ActionSchema, unique_subset=ACTION_KEY)
            print(f"  actions → {action_path} ({len(action_df)} rows 追加)")

    # 処理済み ID を保存
    processed_ids |= newly_processed
    _save_processed_ids(meta_path, processed_ids)
    print(f"\n処理済み ID を {meta_path} に保存 (合計 {len(processed_ids)} 件)")


def _silver_game_ids(lake_root: Path) -> set[str]:
    """silver/games の全パーティションに存在する game_id 集合。"""
    ids: set[str] = set()
    games_root = lake_root / "silver" / "games"
    for parquet in games_root.rglob("*.parquet"):
        df = pl.read_parquet(parquet, columns=["game_id"])
        ids |= set(df["game_id"].to_list())
    return ids


def repair(lake_root: Path) -> None:
    """processed_ids.txt から「実際には Silver に無い」ID を除去する。

    除去対象:
      1. quarantine に退避された game_id
      2. silver/games の Parquet に存在しない game_id（上書き事故などで消失）
    """
    meta_path = lake_root / "meta" / "processed_ids.txt"
    processed_ids = _load_processed_ids(meta_path)
    processed_ids.discard("")

    quarantine_root = lake_root / "quarantine"
    quarantine_ids: set[str] = set()
    if quarantine_root.exists():
        for jsonl in quarantine_root.rglob("*.jsonl"):
            quarantine_ids.add(jsonl.stem)

    silver_ids = _silver_game_ids(lake_root)

    from_quarantine = processed_ids & quarantine_ids
    orphaned = processed_ids - silver_ids - from_quarantine
    to_remove = from_quarantine | orphaned

    print(f"processed_ids: {len(processed_ids)} 件 / silver/games: {len(silver_ids)} 件")
    print(f"  quarantine 由来の除去対象: {len(from_quarantine)} 件")
    print(f"  Parquet 未存在の除去対象: {len(orphaned)} 件")

    if not to_remove:
        print("修復対象なし。")
        return

    repaired = processed_ids - to_remove
    _save_processed_ids(meta_path, repaired)
    print(
        f"processed_ids から {len(to_remove)} 件を除去 ({len(processed_ids)} → {len(repaired)} 件)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze mjson → Silver Parquet")
    parser.add_argument("--input", type=Path, default=None, help="Bronze ディレクトリ")
    parser.add_argument("--output", required=True, type=Path, help="lake ルートディレクトリ")
    # source は Hive パーティション（source=tenhou/year=YYYY/）と Parquet の
    # source カラムを構成する。現状 TsumoLake が扱うのは天鳳のみ（理由は
    # doc/data-lake.md「雀魂（Mahjong Soul）に対応しない理由」参照）。
    parser.add_argument("--source", default="tenhou", choices=["tenhou"])
    parser.add_argument("--year", type=int, default=None, help="処理年 (省略時は全年)")
    parser.add_argument("--limit", type=int, default=None, help="デバッグ用ファイル数上限")
    parser.add_argument(
        "--repair", action="store_true", help="quarantine の game_id を processed_ids から除去"
    )
    args = parser.parse_args()

    lake_root = Path(args.output)
    if not lake_root.is_absolute():
        lake_root = Path.cwd() / lake_root

    if args.repair:
        repair(lake_root)
        return

    if args.input is None:
        parser.error("--repair なしの場合は --input が必要です")

    input_dir = Path(args.input)
    if not input_dir.is_absolute():
        input_dir = Path.cwd() / input_dir

    run(input_dir, lake_root, args.source, args.year, args.limit)


if __name__ == "__main__":
    main()
