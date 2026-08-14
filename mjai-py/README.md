# mjai-py

麻雀対局ログ（MJAI形式）を読み込み、DuckDB / Polars で分析できる構造化データに変換する Python ライブラリです。

TsumoLake データレイクの分析レイヤーとして使用することを想定しています。

## 機能

- `.mjson` / `.mjson.gz` ファイルのパース（Pydantic によるバリデーション付き）
- イベント駆動のゲーム状態管理（手牌・河・ドラ・スコア・局情報）
- `process_game()` による対局全体の一括処理 → 局ごとの収支・和了情報・最終順位
- Polars / DuckDB に渡せるフラット辞書リストへの変換

## インストール

```bash
# uv を使用
uv add mjai-py
```

## クイックスタート

```python
from pathlib import Path
from mjai import parse_mjson_gz, process_game
from mjai.export.to_records import game_to_kyoku_records, game_to_hora_records
import polars as pl

# 1. ログを読み込む
events = parse_mjson_gz(Path("game.mjson.gz"))

# 2. 対局を処理する
result = process_game(events)

# 3. 結果を確認する
print(result.names)          # ('PlayerA', 'PlayerB', 'PlayerC', 'PlayerD')
print(result.final_scores)   # (32000, 28000, 21000, 19000)
print(result.final_rank)     # (1, 2, 3, 4)

# 局ごとの収支を DataFrame にする
kyoku_records = game_to_kyoku_records(result)
df = pl.DataFrame(kyoku_records)
print(df)

# 和了ごとの詳細を DataFrame にする
hora_records = game_to_hora_records(result)
df_hora = pl.DataFrame(hora_records)
print(df_hora)
```

## 出力スキーマ

### `game_to_kyoku_records()` — 1局1行

| フィールド      | 型          | 説明                                       |
| --------------- | ----------- | ------------------------------------------ |
| `bakaze`        | `str`       | 場風（`"E"` / `"S"` / `"W"`）              |
| `kyoku`         | `int`       | 局番号（1〜4）                             |
| `honba`         | `int`       | 本場数                                     |
| `kyotaku`       | `int`       | 供託（リーチ棒）本数                       |
| `oya`           | `int`       | 親のプレイヤーID（0〜3）                   |
| `scores_before` | `list[int]` | 局開始時の点数                             |
| `scores_after`  | `list[int]` | 局終了時の点数（和了/流局 delta 適用済み） |
| `is_hora`       | `bool`      | 和了局かどうか                             |
| `is_ryukyoku`   | `bool`      | 流局かどうか                               |
| `dora_markers`  | `list[str]` | ドラ表示牌のリスト                         |

### `game_to_hora_records()` — 1和了1行

| フィールド  | 型          | 説明                                              |
| ----------- | ----------- | ------------------------------------------------- |
| `bakaze`    | `str`       | 場風                                              |
| `kyoku`     | `int`       | 局番号                                            |
| `honba`     | `int`       | 本場数                                            |
| `actor`     | `int`       | 和了したプレイヤーID                              |
| `target`    | `int`       | 放銃したプレイヤーID（ツモ和了は `actor` と同じ） |
| `is_ron`    | `bool`      | ロン和了かどうか                                  |
| `hora_tile` | `str`       | 和了牌                                            |
| `deltas`    | `list[int]` | 各プレイヤーの点数変動                            |
| `ura_dora`  | `list[str]` | 裏ドラ表示牌のリスト                              |

## MJAIフォーマットについて

1ファイル = 1対局、1行 = 1イベントの JSON Lines 形式です。

```jsonl
{"type":"start_game","names":["A","B","C","D"],"kyoku_first":0,"aka_flag":true}
{"type":"start_kyoku","bakaze":"E","kyoku":1,"honba":0,"kyotaku":0,"oya":0,...}
{"type":"tsumo","actor":0,"pai":"5m"}
{"type":"dahai","actor":0,"pai":"1z","tsumogiri":false}
...
{"type":"hora","actor":1,"target":0,"deltas":[-8000,8000,0,0],"ura_markers":[]}
{"type":"end_kyoku"}
{"type":"end_game"}
```

タイル表記: `1m`〜`9m`（萬子）、`1p`〜`9p`（筒子）、`1s`〜`9s`（索子）、
`E/S/W/N/P/F/C`（字牌）、`5mr/5pr/5sr`（赤五）

## モジュール構成

```
src/mjai/
├── export/       # フラット辞書リスト変換
├── parser/       # .mjson / .mjson.gz パーサー
├── processor/    # process_game() エントリポイント
├── state/        # イベント駆動ゲーム状態管理
│   ├── score_state.py
│   ├── kyoku_state.py
│   ├── tehai_state.py
│   ├── dora_state.py
│   ├── kawa_state.py
│   └── game_state.py
└── types/        # Pydantic によるイベント型定義
```

## 開発

```bash
# 依存インストール
uv sync

# テスト
just test

# lint + フォーマットチェック + テスト（CI相当）
just ci

# フォーマット自動修正
just fmt
```

## 設計上の注意点

詳細は [doc/known-issues.md](doc/known-issues.md) を参照してください。

- `ScoreState` はリーチ棒（`reach_accepted` -1000）のみを局中に即時反映します。和了・流局の点数変動は `hora.deltas` / `ryukyoku.deltas` として `KyokuResult.scores_after` に反映されます。
- `start_kyoku` イベントなしに `end_kyoku` が来た場合は `ValueError` を送出します。
- ダブロン時の `hora.deltas` は各和了の独立した移動量です（累積値ではありません）。
