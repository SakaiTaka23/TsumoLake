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
  - 天鳳形式: `5m`, `0m`（赤五）
  - MJAI形式（tenhou-to-mjaiの出力）: `5m`, `0m`（同じ）
  - mjai-tsの表記: `5mr`（赤五）— テキスト出力時は変換が必要

## パイプライン優先度ロードマップ

| 優先度 | レイヤー | タスク | 工数目安 |
|---|---|---|---|
| — | Silver | `pipeline/bronze_to_silver.py` 実装（バリデーション + Parquet変換） | **完了**（2026-08-04） |
| 高 | Bronze | Bronze パーティション化スクリプト（zip → lake/bronze/） | 0.5日 |
| 中 | Silver | 日付単位のParquet分割（`data-YYYYMMDD.parquet`）への移行 | 0.5日 |
| 中 | Silver | `dahai` / `action` テーブル変換（必要な年・ソースのみ） | 1日 |
| 中 | Silver | 翻数・符・役名の再計算 → `hora` テーブル追加（riichienv 連携） | 1〜2日 |
| 低 | cache | シャンテン数キャッシュ生成（riichienv または mjai-ts 連携） | 1〜2日 |
| 低 | Bronze | 重複排除の自動化 | 0.5日 |

日付単位のParquet分割は、天鳳全期間（約250万対局）へ拡張する前に必要。理由は `data-lake.md` の「Silver Parquet 書き込みの制約と注意点」を参照。

Gold レイヤーは現時点では実装しない。理由は `data-lake.md` の「Goldレイヤーを作らない理由」セクションを参照。

翻数・符・役名は MJSON に含まれないが、イベント列から再計算できる（[`yaku-recalculation.md`](./yaku-recalculation.md)）。シャンテン数も同じ依存（`riichienv`）で計算できるため、mjai-ts（Node.js プロセス起動）を経由するかは実装時に見直す。

### スクリプト配置方針

変換スクリプトはリポジトリルートの `pipeline/` ディレクトリに配置する。`mjai-py` ライブラリ内には含めない。

理由: パス設計・パーティション構成・バリデーション戦略はプロジェクト固有の設定であり、汎用ライブラリ（mjai-py）に埋め込むべきでない。ライブラリはパース・変換ロジックのみを担い、I/O は pipeline/ スクリプト側が責任を持つ。

```
TsumoLake/
├── mjai-py/                    # パーサー・変換ロジック（ライブラリ）
├── pipeline/                   # Bronze→Silver 変換スクリプト群
│   ├── bronze_to_silver.py     # メインの変換スクリプト
│   └── silver_schema.py        # Pandera DataFrameModel 定義
├── lake/
│   ├── bronze/                 # 生データ（削除・変更しない）
│   ├── silver/                 # 変換済み Parquet
│   ├── quarantine/             # バリデーション失敗行
│   └── cache/                  # 計算コストが高い派生値（必要になったら）
└── doc/
```
