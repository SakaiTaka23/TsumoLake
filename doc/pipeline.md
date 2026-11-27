# データ変換パイプライン

MJAIデータレイクへの変換パイプラインの全体構造と、現状の実装状況・不足している部分をまとめる。

実際に手を動かす手順（環境セットアップ・コマンド例・トラブルシューティング）は [`operations.md`](./operations.md) を参照。

## 現在のパイプライン（実装済み）

### 天鳳 (Tenhou) パイプライン

```
tenhou.net/sc/raw/       HTMLインデックスページ（日別）
        ↓  fetch
  SQLite: logs テーブル（対局ID一覧）
        ↓  download
  SQLite: logs.xml_data（XML BLOB）
        ↓  convert (convlog クレート)
  .mjson ファイル（未圧縮）
        ↓  package
  YYYY.zip（gzip圧縮された .mjson ファイル群）
```

**コマンド:**
```bash
tenhou-scraper fetch --start YYYYMMDD --end YYYYMMDD
tenhou-scraper download [--concurrent 4] [--limit 1000]
tenhou-scraper convert --output mjai/ --players 4 --hanchan
tenhou-scraper package --input mjai/ --output houou-YYYY.zip
```

天鳳が唯一の対象データソース。雀魂（Mahjong Soul）には対応しない（理由は [`data-lake.md`](./data-lake.md) の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

## 変換パイプラインに不足している部分

### 1. データレイクへの格納（Raw層）

現在: `tenhou-scraper package` は年別 `.zip` を作るだけで、**パーティション化されたファイルツリーを作らない**。

必要な実装:
- `lake/raw/{source}/{year}/{month}/{day}/{game_id}.mjson.gz` 形式でファイルを配置するスクリプト
- 既存の `.zip` アーカイブを展開してパーティション化する変換スクリプト（Python推奨）

```python
# 概念コード: zip → パーティション化
import zipfile, gzip, json, pathlib

def partition_archive(zip_path: str, output_dir: str, source: str):
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            data = zf.read(name)
            # ファイル名からゲームIDと日付を抽出
            game_id = pathlib.Path(name).stem
            date = game_id[:8]  # YYYYMMDD prefix
            year, month, day = date[:4], date[4:6], date[6:8]
            out = pathlib.Path(output_dir) / source / year / month / day / f"{game_id}.mjson.gz"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(data)
```

### 2. MJSONからParquetへの変換（Analytics層）

現在: `.mjson.gz` のまま。Polarsで直接読めるが、毎回全行スキャンが必要で非効率。

必要な実装:
- **Silver `games`** — 1対局を1行に集約
- **Silver `kyoku`** — 1局を1行に集約（役・点数変動など）
- **Silver `events`** — 各MJSONイベントを1行に展開（大容量注意）
- **Parquet出力** — `lake/silver/{table}/source={src}/year={YYYY}/data.parquet` 形式

詳細なスキーマは [`data-lake.md`](./data-lake.md) の Silver レイヤーセクションを参照。

実装ライブラリ候補: **Python + Polars** または **DuckDB** でMJSONを読んでParquet書き出し。

### 3. 重複排除

同一対局が複数回取得されることがある（再スクレイプ・アーカイブの重複など）。

対策:
- ゲームIDをキーとして `INSERT OR IGNORE` / `CREATE TABLE ... ON CONFLICT DO NOTHING`
- Parquet変換時に `game_id` の重複チェック

Silver Parquet 側の重複排除キーと、増分書き込み（read-concat-write）の制約は [`data-lake.md`](./data-lake.md) の「Silver Parquet 書き込みの制約と注意点」セクションを参照。**同じパーティションに対する並行実行はデータ消失を招く。**

### 4. スキーマバリデーション

Parquet変換前に `mjai-validator`（Rust）またはmjai-tsの`ParseInputSafe`でMJSONを検証し、不正ファイルを除外する。

```bash
# mjai-validatorで .tar.zst アーカイブを検証
mjai-validator /path/to/dataset/mjai
mjai-validator --clean /path/to/dataset  # 不正ファイル削除
```

### 5. メタデータDBの整備

現在: SQLiteに変換進捗のみ管理。分析用メタデータが不足。

追加すべきカラム（`logs` テーブルへの拡張）:
```sql
ALTER TABLE logs ADD COLUMN game_date TEXT;   -- YYYY-MM-DD
ALTER TABLE logs ADD COLUMN player_names TEXT; -- JSON配列
ALTER TABLE logs ADD COLUMN final_scores TEXT; -- JSON配列
ALTER TABLE logs ADD COLUMN num_kyoku INTEGER;
ALTER TABLE logs ADD COLUMN parquet_path TEXT; -- Analytics層のパス
```

## 変換コアロジック（convlog クレート）の注意点

`tenhou-to-mjai/crates/convlog/` が変換ロジックを実装している。

- 入力: tenhou.net/6 JSON形式（`crates/mjlog2json-core/` でXMLをJSONに変換）
- 出力: MJAI JSON Lines
- タイル表記の差異:
  - MJAI形式（tenhou-to-mjaiの出力。mjai-pyの入力）: `5mr`, `5pr`, `5sr`（赤五）
  - mjai-tsの表記: `0m`, `0p`, `0s`（赤五）
  - Silver では `0m` 系に正規化する（`pipeline/dagster_pipeline/assets.py` の `RED_FIVE_MAP`）。詳細は [`data-lake.md`](./data-lake.md) の「タイル正規化」を参照

## パイプライン優先度ロードマップ

| 優先度 | レイヤー | タスク | 状態 |
|---|---|---|---|
| — | Silver | Bronze→Silver 変換（バリデーション + Parquet変換、Dagster `@asset` ベース） | **完了**（`pipeline/dagster_pipeline/`。当初の `bronze_to_silver.py` は廃止） |
| — | Silver | `actions` テーブル追加 | **完了**（2026-08-25） |
| — | Silver | `KyokuSchema` に `riichi_junme` 追加 | **完了**（2026-08-25） |
| — | Silver | `HoraSchema` に `hora_hand`/`wait_tiles`/`wait_type` 追加 | **完了**（2026-08-26） |
| — | Silver | `games`/`kyoku`/`hora` の monthly パーティション化 | **完了**（2026-08-28） |
| P1 | Silver | `dahai` テーブル追加（`actions` より軽量・手牌付き打牌分析向け） | 未着手（`game_to_dahai_records()` は実装済み、Silver 昇格が未着手） |
| P1 | Silver | `HoraSchema` に `is_riichi_hora`/`is_ipatsu`/`dora_count`/`ura_dora_count`/`aka_count` 追加 | 未着手 |
| P1 | Silver | `KyokuSchema` の `hora_tile`/`hora_is_ron` をダブロン対応の list 形式に変更 | 未着手（`hora` テーブル分離で実質解消済みの可能性あり。要確認） |
| P2 | Silver | `game_date: str` → `pl.Date` 型への移行（全テーブル） | 未着手 |
| P2 | Silver | `outcome_hora_yaku: nullable=True` → `nullable=False` 修正 | 未着手 |
| 高 | Bronze | Bronze パーティション化スクリプト（zip → lake/bronze/） | 未着手 |
| 低 | cache | シャンテン数キャッシュ生成（riichienv または mjai-ts 連携） | 未着手 |
| 低 | Bronze | 重複排除の自動化 | 未着手 |

### スキーマ改善の背景

2026-08-17 にアーキテクト・データエンジニア視点での3エージェントレビューを実施（Codex / Claude / OpenCode）。主要な指摘を以下に集約する。

**既存3テーブルの課題（codex-rev + claude-reviewer 共通指摘）:**
- `KyokuSchema` に `riichi_junme`（リーチ宣言順目）がないため、`analysis/BRIEFING.md` が要求する「順目×待ち分析」が Silver だけでは完結しない。`actions` テーブル追加か `riichi_junme` 追加で解消できる（P0）
- `HoraSchema.target` が `nullable=True` だが、ツモ和了の定義（`actor==target` か `null` か）が不明確
- `HoraSchema.outcome_hora_yaku` は変換ロジックが常に `[]`（空リスト）を出力するのに `nullable=True` で定義されており不整合。`nullable=False` に統一すべき
- `KyokuSchema.hora_tile` / `hora_is_ron` はダブロン時に1件目しか記録されない。list 化か hora テーブル委譲が必要

**追加テーブルの優先度（3エージェント合意）:**
- `actions`（P0）: 既に `to_records.py` に実装済み。スキーマ定義と `bronze_to_silver.py` への書き出し追加のみで Silver 昇格できる
- `dahai`（P1）: `actions` があれば dahai 行は重複するが、手牌付き打牌分析に特化した軽量テーブルとして分離する価値がある
- `kawa`（opencode は不要・codex と claude は有用と判断が分かれた）: `dahai` を追加する場合は `kawa` の情報は `dahai` に包含されるため不要

**opencode 独自指摘（codex/claude にない観点）:**
- `HoraSchema` に手牌（`hora_hand`）・待ち形（`wait_tiles`/`wait_type`）を直接持たせる案。`/tmp/wait_core.py` が実装済みのため実装コストが低い（P0相当）
- `HoraSchema` に `is_riichi_hora`/`is_ipatsu`/`dora_count`/`ura_dora_count`/`aka_count` を追加することで、hora 単体で和了の詳細分析ができる
- `GamesSchema` に段位・R・卓種別（`player_dans`/`player_ratings`/`lobby`）を追加（要 GameResult 拡張）

詳細なスキーマ案（統合版）は `doc/silver_schema_review.md` を参照（2026-08-17 作成）。

`games`/`kyoku`/`hora` の monthly パーティション化・`actions` の daily パーティション化は完了済み（2026-08-28）。Dagster の IO Manager がパーティションごとに個別ファイルを書き出すため、`data-lake.md` の「Silver Parquet 書き込みの制約と注意点」にある read-concat-write 方式の制約（旧 `bronze_to_silver.py` 時代の挙動）は現行パイプラインには当てはまらない。

Gold レイヤーは現時点では実装しない。理由は `data-lake.md` の「Goldレイヤーを作らない理由」セクションを参照。

翻数・符・役名は MJSON に含まれないが、イベント列から再計算できる（[`yaku-recalculation.md`](./yaku-recalculation.md)）。シャンテン数も同じ依存（`riichienv`）で計算できるため、mjai-ts（Node.js プロセス起動）を経由するかは実装時に見直す。

### Silver スキーマ拡張の実装スコープ

2026-08-17 のアーキテクチャレビュー（Codex / Claude / OpenCode）を受けた拡張作業の変更範囲を記録する。
詳細なスキーマ案は `doc/silver_schema_review.md`、作業チケットは `doc/TODO.md` を参照。

#### P0-A: `actions` テーブル追加 — 完了（2026-08-25）

`game_to_action_records()` は `pipeline/dagster_pipeline/to_records.py` に実装済み。`ActionSchema` は `pipeline/dagster_pipeline/silver_schema.py`、書き出しは `pipeline/dagster_pipeline/assets.py` の `actions` アセットが担う。

#### P0-B: `KyokuSchema` に `riichi_junme` 追加 — 完了（2026-08-25）

`mjai-py/src/mjai/state/kyoku_state.py`（`RiichiPlayerInfo.junme`）・`processor/models.py`（`KyokuResult.riichi_junme`）・`processor/process_game.py` の3段階を通し、`pipeline/dagster_pipeline/to_records.py` / `silver_schema.py`（`KyokuSchema.riichi_junme: pl.List(pl.Int64)`）まで反映済み。

#### P0-C: `HoraSchema` に `hora_hand`/`wait_tiles`/`wait_type` 追加 — 完了（2026-08-26）

`pipeline/dagster_pipeline/wait_core.py` に待ち形計算を実装し、`to_records.py` の `game_to_hora_records()` から呼び出す。`HoraSchema`（`pipeline/dagster_pipeline/silver_schema.py`）に3フィールド追加済み。

### スクリプト配置方針

変換スクリプトはリポジトリルートの `pipeline/` ディレクトリに配置する。`mjai-py` ライブラリ内には含めない。

理由: パス設計・パーティション構成・バリデーション戦略はプロジェクト固有の設定であり、汎用ライブラリ（mjai-py）に埋め込むべきでない。ライブラリはパース・変換ロジックのみを担い、I/O は pipeline/ スクリプト側が責任を持つ。

```
TsumoLake/
├── mjai-py/                              # パーサー・変換ロジック（ライブラリ）
├── pipeline/                             # Bronze→Silver 変換（Dagster, パッケージ名 dagster_pipeline）
│   └── dagster_pipeline/
│       ├── assets.py                     # games/kyoku/hora/actions の @asset 定義
│       ├── to_records.py                 # mjai-py の状態 → list[dict] 変換
│       ├── silver_schema.py              # Pandera DataFrameModel 定義
│       ├── io_managers.py                # Parquet 書き出し（パーティションごとに個別ファイル）
│       ├── partitions.py                 # daily/monthly パーティション定義
│       └── wait_core.py                  # 待ち形計算
├── lake/
│   ├── bronze/                           # 生データ（削除・変更しない）
│   ├── silver/                           # 変換済み Parquet
│   ├── quarantine/                       # バリデーション失敗行
│   └── cache/                            # 計算コストが高い派生値（必要になったら）
└── doc/
```
