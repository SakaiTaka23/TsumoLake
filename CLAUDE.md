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
├── mjai-py/           # MJAIパーサー・ゲーム状態管理・再生（GameReplay）ライブラリ（pydantic のみに依存）
├── pipeline/           # Dagsterベースの Bronze → Silver 変換（パッケージ名 dagster_pipeline）。役計算・シャンテン計算（riichienv 依存）もここ
├── analysis/           # JupyterLab notebook（+ matplotlib）
├── doc/               # 設計ドキュメント・分析ガイド
│   ├── pipeline.md        # データ変換パイプラインの詳細
│   ├── data-lake.md       # データレイク設計・ストレージ構造
│   └── operations.md      # 運用・分析手順（コマンド集）
└── CLAUDE.md          # このファイル
```

## 各ディレクトリの役割

### `mjai-py/`（Python ライブラリ）

- MJAIフォーマット（`.mjson`）のパーサー（`parser/`: `parse_mjson_lines`）、イベント型（`types/`）、ルール上の状態のみを持つイベント駆動のゲーム状態管理（`state/`: `GameState` と Score/Kyoku/Dora/Kawa/Tehai の各 State）
- `mjai.replay`: 再生プリミティブ `GameReplay` > `KyokuReplay` > `ReplayStep` と `HoraEvent`。観測側は State を読み取り専用で参照する
- 依存は `pydantic` のみ。`riichienv` には依存しない。役計算・シャンテン計算・`process_game()`（games/kyoku の集計）は pipeline 側に移動した
- 詳細は `mjai-py/README.md` を参照

### `pipeline/`（Dagster, Python パッケージ名 `dagster_pipeline`）

- Bronze（天鳳MJSON）→ Silver（Parquet）の変換を Dagster アセットとして実装
- モジュール構成（`pipeline/dagster_pipeline/`）:
  - `processor.py`: `process_game()` / `GameResult` / `KyokuResult` / `HoraInfo`（games/kyoku の集計。旧 `mjai.process_game`）
  - `observers.py`: `KyokuStats`（`junme`＝親の打牌回数。Silver では `actions.oya_junme`。actor 自身の巡目は `actions.actor_junme` / `kan_count` / `naki_calls` / `riichi_index` などの分析用派生値）
  - `yaku/`: `evaluate_hora` など和了の役・翻・符の再計算（`riichienv` 連携。旧 `mjai.yaku`）
  - `shanten.py`: シャンテン数・有効牌の計算（`riichienv` 連携。旧 `mjai.shanten`）
  - `wait_core.py`: 待ち形計算
  - `to_records.py`: hora/dahai/kawa/shanten/actions のレコード生成（すべて `mjai.replay` の上に実装）
  - `assets.py` / `silver_schema.py` / `io_managers.py` / `partitions.py`: Dagster アセット・スキーマ・書き出し・パーティション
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
        （局単位の結合キーは `games` 以外の全テーブル共通の `(game_id, kyoku_seq)`（`games` は `game_id`）。和了は `hora_seq` を加えた `(game_id, kyoku_seq, hora_seq)`）
        ↓
  JupyterLab + Polars で分析
```

## 開発時の注意事項

### mjai-py

- テストはリポジトリルートで `uv sync --all-packages` → `uv run pytest`（mjai-py と pipeline の両方が走る）。`mjai-py` 単体なら `cd mjai-py && uv run pytest`（詳細は `mjai-py/README.md`）。ルートの素の `uv sync` は pipeline の依存（dagster など）を入れないため、pipeline のテストは収集時にエラーになる
- `mjai-py` は `pydantic` のみに依存する（`riichienv` は pipeline の依存。`pipeline/pyproject.toml` で `riichienv>=0.4.12`）
- yaku / shanten / processor / observers / to_records のテストは `pipeline/tests/` にある

### pipeline

- 事前にルートで `uv sync --all-packages` を実行したうえで `cd pipeline && uv run pytest`（クリーン環境で事前 sync なしなら `uv run --all-packages pytest`。pipeline 自身は pytest を依存に持たず、ルートの dev グループから入る）。`test_realdata.py` は `mjai-py/tests/fixtures/` の .mjson を使う）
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
