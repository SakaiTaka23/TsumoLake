# TsumoLake — CLAUDE.md

## プロジェクト概要

TsumoLakeは、麻雀対局データを**データレイク**として蓄積・分析するためのモノレポです。

天鳳（Tenhou）の対局ログをMJAI形式に変換し、構造化されたファイルストアとして整理し、JupyterLab + Polarsによるデータ分析を可能にすることを目的としています。

雀魂（Mahjong Soul）はログ取得の目処が立っていないため対応していません（理由は `doc/data-lake.md` の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

## リポジトリ構成

```
TsumoLake/
├── tenhou-to-mjai/    # Rust製スクレイパー・変換パイプライン（サブリポジトリ）
├── mjai-ts/           # TypeScript製MJAIパーサー・ゲームロジックライブラリ（サブリポジトリ）
├── doc/               # 設計ドキュメント・分析ガイド
│   ├── pipeline.md        # データ変換パイプラインの詳細
│   ├── data-lake.md       # データレイク設計・ストレージ構造
│   └── analysis-guide.md  # JupyterLab + Polarsによる分析手順
└── CLAUDE.md          # このファイル
```

## サブリポジトリの役割

### `tenhou-to-mjai/` (Rust)

- 天鳳の対局ログをスクレイピングし、MJAI形式（`.mjson.gz`）に変換するCLIツール群
- `majsoul` サブコマンドも存在するが、TsumoLakeでは使わない
- `tenhou-scraper` コマンドで fetch → download → convert → package のパイプラインを実行
- SQLiteで変換進捗を管理（`tenhou.db`）
- `convlog` クレートがコア変換ロジックを担当

### `mjai-ts/` (TypeScript)

- MJAIフォーマットのパーサー、ゲーム状態管理、役・点数計算ライブラリ
- データレイクから読み込んだMJSONを解析・エンリッチするための分析補助ツールとして使用できる
- npmパッケージとして公開中（`mjai-ts`）

## データフロー

```
天鳳XML
        ↓
  tenhou-scraper (変換)
        ↓
  .mjson.gz ファイル群 ← データレイクのRawレイヤー
        ↓
  パーティション整理 (年/月/日/ソース)
        ↓
  Parquet変換（イベント別フラット化）← 分析レイヤー
        ↓
  JupyterLab + Polars で分析
```

## 開発時の注意事項

### tenhou-to-mjai

- Rustプロジェクト。`cargo build --release` でビルド
- SQLiteのWALモードを有効化してから書き込む（`enable_wal_mode()`）
- `paipu_url`カラムはスキーママイグレーションで後付け追加された（既存DBには`ALTER TABLE`で追加）

### mjai-ts

- pnpmワークスペース。`pnpm install` → `pnpm build`
- Zodバリデーション付きパーサー。不正MJSONはエラーをスローする（`ParseInput`）かResultを返す（`ParseInputSafe`）
- タイル表記: `1m`〜`9m`（萬子）、`1p`〜`9p`（筒子）、`1s`〜`9s`（索子）、`E/S/W/N/P/F/C`（字牌）、`0m/0p/0s`（赤五）

## MJAIフォーマット規約

- 1ファイル = 1対局、1行 = 1イベント（JSON Lines）
- ファイル拡張子: `.mjson`（gzip圧縮済みだが拡張子はそのまま）
- イベント型: `start_game`, `start_kyoku`, `tsumo`, `dahai`, `pon`, `chi`, `daiminkan`, `ankan`, `kakan`, `reach`, `reach_accepted`, `hora`, `ryukyoku`, `end_kyoku`, `end_game`
- タイル表記は `tenhou-to-mjai` 側と `mjai-ts` 側で微妙に異なる（赤五: `5mr` vs `0m`）— データソースに応じて変換が必要

## よくある作業パターン

### 新規年データの取り込み（天鳳）
```bash
cd tenhou-to-mjai
tenhou-scraper fetch --start 20260101 --end 20261231
tenhou-scraper download
tenhou-scraper convert --output mjai/ --players 4 --hanchan
tenhou-scraper package --input mjai/ --output houou-2026.zip
```

### Bronze → Silver 変換
```bash
cd mjai-py
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake --source tenhou --year 2026
```

詳細な運用手順は `doc/operations.md` を参照。

### 分析環境の準備
```bash
# Parquet変換後
cd analysis/
jupyter lab
```
