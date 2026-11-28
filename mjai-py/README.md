# mjai-py

麻雀対局ログ（MJAI形式）を読み込み、イベント駆動で局の状態を管理し、対局結果（局ごとの収支・和了情報・最終順位）に変換する Python ライブラリです。

## 機能

- `.mjson` のパース（Pydantic によるバリデーション付き）。`.mjson.gz` は呼び出し側で展開してテキストを渡す
- イベント駆動のゲーム状態管理（手牌・河・ドラ・スコア・局情報）
- `process_game()` による対局全体の一括処理 → 局ごとの収支・和了情報・最終順位
- `mjai.yaku`（`riichienv` 連携）による和了の役・翻・符の再計算
- `mjai.shanten`（`riichienv` 連携）によるシャンテン数・有効牌の計算

## インストール

```bash
uv add mjai-py
```

`riichienv`（役計算・シャンテン数計算）は `pyproject.toml` 上は通常の依存として必須インストールされる。

## API

### `parse_mjson_lines(text: str) -> list[Event]`

MJSON（JSON Lines）のテキストをパースし、Pydantic でバリデーション済みのイベントオブジェクトのリストを返す。`.mjson.gz` の場合は呼び出し側で `gzip` で展開したテキストを渡す。不正な行があれば Pydantic の `ValidationError` を投げる。

### `process_game(events: list[Event]) -> GameResult`

対局全体のイベント列を処理し、局ごとの収支・和了情報・最終順位を1つの `GameResult` にまとめて返す。`start_game` が無い場合、または `start_kyoku` より前に `end_kyoku` が来た場合は `ValueError` を投げる。

### `mjai.yaku.build_hora_contexts(events: list[Event]) -> list[list[HoraContext]]`

イベント列を再生し、局ごとの和了評価コンテキスト（`HoraContext`）のリストを返す。和了のない局は空リストになる。

### `mjai.yaku.evaluate_hora(ctx: HoraContext) -> YakuResult`

`riichienv` で役・翻・符を評価する。例外は投げず、失敗は `YakuResult.error` に入る。MJAI の `hora` イベント自体には役名・翻数・符数が含まれないため（天鳳・雀魂の上流フォーマットの制約）、この再計算が必要になる。

### `mjai.yaku.verify_against_deltas(ctx: HoraContext, result: YakuResult, actor_delta_gross: int) -> bool`

`evaluate_hora()` の結果が対局ログの実際の点数変動（`deltas`）と厳密一致するかを判定する。

API詳細・導出ルールは [`doc/mjai-py/yaku-interface-contract.md`](../doc/mjai-py/yaku-interface-contract.md)、実測精度・非対応ケースは [`doc/yaku-recalculation.md`](../doc/yaku-recalculation.md) を参照。

### `mjai.shanten`

手牌は MJAI 表記（`5mr` / `0m` の赤五も可）か、34 種ごとの枚数配列（`to_counts()` で変換）で渡す。副露がある手（10 / 7 / 4 / 1 枚とその +1 枚）もそのまま渡せる。不正な枚数は `ValueError`（`riichienv` の panic は起こさない）。

| 関数 | 説明 |
|---|---|
| `shanten(tiles) -> int` | シャンテン数（-1=和了、0=聴牌）。3n+2 枚なら最善の1枚を切ったときの値 |
| `ukeire(tiles) -> Ukeire` | 3n+1 枚の有効牌（`tiles` / `kinds` / `count`=理論枚数） |
| `ukeire_counts(counts, seen=None, seen_visible=None) -> Ukeire` | 使用済み枚数を指定して有効牌を数える。`seen_visible` を渡すと `count_visible`（見え枚数）も計算 |
| `evaluate_discards(counts, seen_visible=None, forbidden=(), keep_shanten_only=False)` | 3n+2 枚の手で、切れる牌ごとの打牌後シャンテン数・有効牌 |
| `kuikae_forbidden(pai, consumed, call_type) -> set[int]` | チー・ポン直後に切れない牌の種類（天鳳ルール） |

## 主要な戻り値のフィールド

### `GameResult`（`process_game()` の戻り値）

| フィールド | 型 | 説明 |
|---|---|---|
| `names` | `tuple[str, str, str, str]` | プレイヤー名 |
| `kyoku_first` | `int` | 起家のプレイヤーID |
| `aka_flag` | `bool` | 赤牌ありルールか |
| `kyoku_results` | `list[KyokuResult]` | 局ごとの結果 |
| `final_scores` | `tuple[int, int, int, int]` | 最終スコア |
| `final_rank` | `tuple[int, int, int, int]` | 最終順位（同点は player_id が小さい方が上位） |

### `KyokuResult`（1局）

| フィールド | 型 | 説明 |
|---|---|---|
| `kyoku` / `honba` / `kyotaku` / `bakaze` / `oya` | — | 局の基本情報 |
| `scores_before` / `scores_after` | `tuple[int, int, int, int]` | 局開始時 / 終了時の点数（和了・流局の delta 適用済み） |
| `hora_list` | `list[HoraInfo]` | この局の和了（ダブルロンは2件） |
| `is_ryukyoku` | `bool` | 流局かどうか |
| `dora_markers` | `list[str]` | ドラ表示牌のリスト |
| `junme_final` | `int` | 最終の親打牌回数（一般的な「巡目」ではない。後述） |
| `riichi_player_ids` / `riichi_junme` | `list[int]` | リーチしたプレイヤーIDと、その宣言時の `junme`（並行配列） |
| `num_kans` | `int` | 槓の回数 |
| `total_discards` | `int` | 総打牌数 |
| `ura_dora_markers` | `list[str]` | 裏ドラ表示牌リスト |

### `HoraInfo`（1和了）

| フィールド | 型 | 説明 |
|---|---|---|
| `actor` | `int` | 和了したプレイヤーID |
| `target` | `int` | 放銃したプレイヤーID（ツモ和了は `actor` と同じ） |
| `is_ron` | `bool` | ロン和了かどうか |
| `hora_tile` | `str` | 和了牌 |
| `deltas` | `tuple[int, int, int, int]` | 各プレイヤーの点数変動（ダブルロン時も各和了独立値） |
| `ura_dora` | `list[str]` | 裏ドラ表示牌のリスト |

## MJAIフォーマットについて

1ファイル = 1対局、1行 = 1イベントの JSON Lines 形式です。主なイベント: `start_game` / `start_kyoku` / `tsumo` / `dahai` / `chi` / `pon` / `daiminkan` / `ankan` / `kakan` / `reach` / `reach_accepted` / `hora` / `ryukyoku` / `end_kyoku` / `end_game`。

タイル表記: `1m`〜`9m`（萬子）、`1p`〜`9p`（筒子）、`1s`〜`9s`（索子）、`E/S/W/N/P/F/C`（字牌）、`5mr/5pr/5sr`（赤五）。`0m`系の表記ではない。

## モジュール構成

```
src/mjai/
├── parser/       # .mjson パーサー（parse_mjson_lines）
├── processor/    # process_game() エントリポイント・結果の dataclass
├── state/        # イベント駆動ゲーム状態管理
│   ├── score_state.py / kyoku_state.py / tehai_state.py
│   ├── dora_state.py / kawa_state.py / game_state.py
├── types/        # Pydantic によるイベント型定義
├── yaku/         # riichienv 連携の役・翻・符再計算
│   ├── tiles136.py / conditions.py / evaluate.py
└── shanten.py    # riichienv 連携のシャンテン数・有効牌計算
```

## 開発

```bash
uv sync       # 依存インストール
just test     # テスト
just ci       # lint + フォーマットチェック + テスト（CI相当）
just fmt      # フォーマット自動修正
```

## 設計上の注意点

- `ScoreState` はリーチ棒（`reach_accepted` -1000）のみを局中に即時反映する。和了・流局の点数変動は `hora.deltas` / `ryukyoku.deltas` として `KyokuResult.scores_after` に反映される
- `start_kyoku` イベントなしに `end_kyoku` が来た場合は `ValueError` を送出する
- ダブロン時の `hora.deltas` は各和了の独立した移動量（累積値ではない）
- `junme` は「親の打牌回数」であり、一般的な麻雀の「巡目」とは異なる。鳴きが入った局では実態の進行より少なくなる
