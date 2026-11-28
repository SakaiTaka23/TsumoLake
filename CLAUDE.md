# TsumoLake — CLAUDE.md

## プロジェクト概要

TsumoLakeは、麻雀対局データを**データレイク**として蓄積・分析するためのモノレポです。

天鳳（Tenhou）の対局ログをMJAI形式に変換し、構造化されたファイルストアとして整理し、JupyterLab + Polarsによるデータ分析を可能にすることを目的としています。

雀魂（Mahjong Soul）はログ取得の目処が立っていないため対応していません（理由は `doc/data-lake.md` の「雀魂（Mahjong Soul）に対応しない理由」を参照）。

## リポジトリ構成

`tenhou-to-mjai`（Rust製スクレイパー、外部プロジェクト: https://github.com/NikkeTryHard/tenhou-to-mjai）と `mjai-ts`（TypeScript製MJAIパーサー）は、このリポジトリには含まれていない。年別アーカイブを取得するための外部ツール・外部npmパッケージとして参照するのみ（詳細は README.md の「既存のデータセット」を参照）。

TsumoLake 自体は単一のgitリポジトリで、ルートの `pyproject.toml` が `mjai-py` / `pipeline` / `analysis` を uv workspace のメンバーとして束ねている。

```
TsumoLake/
├── mjai-py/           # MJAIパーサー・ゲーム状態管理・役計算（riichienv連携）ライブラリ
├── pipeline/           # Dagsterベースの Bronze → Silver 変換（パッケージ名 dagster_pipeline）
├── analysis/           # JupyterLab notebook（+ matplotlib）
├── doc/               # 設計ドキュメント・分析ガイド
│   ├── pipeline.md        # データ変換パイプラインの詳細
│   ├── data-lake.md       # データレイク設計・ストレージ構造
│   └── operations.md      # 運用・分析手順（コマンド集）
└── CLAUDE.md          # このファイル
```

## 各ディレクトリの役割

### `mjai-py/`（Python ライブラリ）

- MJAIフォーマット（`.mjson`）のパーサー、イベント駆動のゲーム状態管理、`process_game()` による対局処理
- `mjai.yaku`: `riichienv` 連携による和了の役・翻・符の再計算
- `mjai.shanten`: `riichienv` 連携によるシャンテン数・有効牌（理論枚数・見え枚数）の計算
- 詳細は `mjai-py/README.md` を参照

### `pipeline/`（Dagster, Python パッケージ名 `dagster_pipeline`）

- Bronze（天鳳MJSON）→ Silver（Parquet）の変換を Dagster アセットとして実装
- アセット: `games` / `kyoku` / `hora` / `kawa` / `shanten`（monthly パーティション） / `actions`（daily パーティション）。アセットキーは `silver/<name>`
- 起動: `cd pipeline && uv run dagster dev -m dagster_pipeline`

### `analysis/`

- JupyterLab notebook（Polars / matplotlib）で Silver Parquet を分析する

## データフロー

```
天鳳XML（外部の tenhou-to-mjai で取得・変換）
        ↓
  .mjson ファイル群 ← データレイクのBronzeレイヤー
        ↓
  pipeline/dagster_pipeline（Pydanticバリデーション → タイル表記正規化 → Pandera検証）
        ↓
  Parquet（games / kyoku / hora / actions / kawa / shanten）← Silverレイヤー
        ↓
  JupyterLab + Polars で分析
```

## 開発時の注意事項

### mjai-py

- `uv sync` → `uv run pytest`（詳細は `mjai-py/README.md`）
- `riichienv` は現状 `mjai-py/pyproject.toml` の必須依存

### pipeline

- `cd pipeline && uv run pytest`
- `TSUMOLAKE_BRONZE_ROOT` / `TSUMOLAKE_QUARANTINE_ROOT` / `TSUMOLAKE_LAKE_ROOT` 環境変数でパスを切り替え可能（デフォルトはいずれもリポジトリルートの `lake/` 配下）

## MJAIフォーマット規約

- 1ファイル = 1対局、1行 = 1イベント（JSON Lines）
- ファイル拡張子: `.mjson`（gzip圧縮済みの場合もあるが拡張子はそのまま）
- イベント型: `start_game`, `start_kyoku`, `tsumo`, `dahai`, `pon`, `chi`, `daiminkan`, `ankan`, `kakan`, `reach`, `reach_accepted`, `hora`, `ryukyoku`, `end_kyoku`, `end_game`
- タイル表記: tenhou-to-mjai出力（= mjai-pyの入力）は `5mr`/`5pr`/`5sr`（赤五）。外部の `mjai-ts` は `0m`/`0p`/`0s`。Silverはタイル表記を `0m` 系に正規化して `mjai-ts` 側に揃える（`pipeline/dagster_pipeline/assets.py` の `RED_FIVE_MAP`）

## よくある作業パターン

### 新規年データの取り込み（天鳳）

外部の `tenhou-scraper`（tenhou-to-mjai リポジトリのCLI、このリポジトリには含まれない）で fetch → download → convert → package を実行し、`.mjson` を `lake/bronze/landing/tenhou/<year>/` に配置する。

### Bronze → Silver 変換（Dagster）
```bash
cd pipeline
uv run dagster dev -m dagster_pipeline   # ローカルUIで各パーティションをマテリアライズ
# もしくはCLIで直接マテリアライズ（games/kyoku/hora/kawa/shanten は monthly で月初日キー、actions は daily パーティション）:
uv run dagster asset materialize -m dagster_pipeline --select silver/games,silver/kyoku,silver/hora,silver/kawa,silver/shanten --partition 2026-01-01
uv run dagster asset materialize -m dagster_pipeline --select silver/actions --partition 2026-01-01
```

詳細な運用手順は `doc/operations.md` を参照。

### 分析環境の準備
```bash
# リポジトリルートから
uv run --group analysis jupyter lab
```
