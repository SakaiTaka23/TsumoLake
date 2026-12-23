# mjai-py

麻雀対局ログ（MJAI形式）を読み込み、イベント駆動で局の状態を管理・再生する Python ライブラリです。

## 機能

- `.mjson` のパース（Pydantic によるバリデーション付き）。`.mjson.gz` は呼び出し側で展開してテキストを渡す
- イベント駆動のゲーム状態管理（手牌・河・ドラ・スコア・局情報）
- `mjai.replay`（`GameReplay`）による対局の再生
- 局ごとの収支・和了情報などの集計は pipeline 側（`dagster_pipeline.processor`）
- 役計算・シャンテン計算は `dagster_pipeline.yaku` / `dagster_pipeline.shanten`（`riichienv` 依存）に移動した

## インストール

```bash
uv add mjai-py
```

mjai-py は `riichienv` に依存しない（依存は `pydantic` のみ）。

## API

### `parse_mjson_lines(text: str) -> list[Event]`

MJSON（JSON Lines）のテキストをパースし、Pydantic でバリデーション済みのイベントオブジェクトのリストを返す。`.mjson.gz` の場合は呼び出し側で `gzip` で展開したテキストを渡す。不正な行があれば Pydantic の `ValidationError` を投げる。

### `mjai.GameReplay(events, *, strict=False)`

イベント列を1局ごとに再生するプリミティブ（`build_hora_contexts` もこの上に実装されている）。`start_kyoku` ごとに新しい `GameState` を作り、各イベントを `GameState.handle` へ流す。観測側は「イベントと**処理前**の状態」を受け取って**読むだけ**にする。`handle` はループ本体が終わってから次のイテレーションの開始時にライブラリが適用するので、呼び出し順序を意識する必要はない（State を書き換えてはいけない）。

```python
from mjai import GameReplay

game = GameReplay(events)
for kyoku in game:  # KyokuReplay（1局）。kyoku_seq は 0 始まりの連番
    for step in kyoku:  # ReplayStep: event / event_seq（局内連番）/ state（処理前）/ hora
        if (
            step.hora is not None
        ):  # 和了イベントのときだけ HoraEvent（和了牌・手牌・副露・各種フラグ）
            print(step.hora.actor, step.hora.hora_tile, step.hora.is_rinshan)
    # ループを抜けた後は kyoku.state が局の最終状態（処理後の状態は次のイテレーション開始時にも読める）
    print(kyoku.horas, kyoku.ryukyoku_deltas, kyoku.ended)
```

- `start_game` は局に属さないイベントとして `game.start_game` に保持し、`end_kyoku` / `end_game` はステップにならない。最初の `start_kyoku` より前のイベントは無視する（`strict=True` なら先に `end_kyoku` が来たとき `ValueError`）
- `step.state` は再生中のライブな参照（全ステップで共有）で、ステップ処理中のみ「処理前の状態」を指す。保存すると後から最終状態を指すので、値が必要ならコピーして取り出すこと。観測側は state を変更しない
- `GameReplay` / `KyokuReplay` は1回限りのイテレータ（2回目の `iter()` は `RuntimeError`）。ループ内で `kyoku.state` / `kyoku.horas` / `kyoku.ended` を読んでも現在のイベントは適用されず、`step.state` と同一の処理前の状態のまま。内側ループを `break` / 例外で普通に抜ければ保留イベントは適用される。ただしイテレータを変数に保持したまま `break` した場合は、`kyoku.state` を読む前に `kyoku.play()` を呼ぶこと（呼ばないと最後のイベントは未適用）
- ステップを読まずに最終状態だけ欲しい場合は `kyoku.play()`。局を読み終えずに次へ進んでも、自動で最後まで再生される
- `kyoku.ended` が `False` の局は `end_kyoku` で閉じていない（途中で打ち切られた）局
- `HoraEvent` は和了牌の決定と、海底・河底・槍槓・嶺上・立直・一発などのフラグを1か所で算出したもので、`HoraContext` の元になる

## MJAIフォーマットについて

1ファイル = 1対局、1行 = 1イベントの JSON Lines 形式です。主なイベント: `start_game` / `start_kyoku` / `tsumo` / `dahai` / `chi` / `pon` / `daiminkan` / `ankan` / `kakan` / `reach` / `reach_accepted` / `hora` / `ryukyoku` / `end_kyoku` / `end_game`。

タイル表記: `1m`〜`9m`（萬子）、`1p`〜`9p`（筒子）、`1s`〜`9s`（索子）、`E/S/W/N/P/F/C`（字牌）、`5mr/5pr/5sr`（赤五）。`0m`系の表記ではない。

## モジュール構成

```
src/mjai/
├── parser/       # .mjson パーサー（parse_mjson_lines）
├── state/        # イベント駆動ゲーム状態管理
│   ├── score_state.py / kyoku_state.py / tehai_state.py
│   ├── dora_state.py / kawa_state.py / game_state.py
├── types/        # Pydantic によるイベント型定義
└── replay.py     # 対局の再生（GameReplay / KyokuReplay / HoraEvent）
```

## 開発

```bash
uv sync       # 依存インストール（mjai-py 単体のテストはこれで足りる。pipeline のテストも走らせるならルートで `uv sync --all-packages`）
just test     # テスト
just ci       # lint + フォーマットチェック + テスト（CI相当）
just fmt      # フォーマット自動修正
```

## 設計上の注意点

- 型の重複を解消し、`mjai.Wind` / `mjai.Dragon` は `type` 文（`TypeAliasType`）で定義している。`typing.get_args` で値を取るときは `.__value__` 経由にする（例: `get_args(Wind.__value__)`）
- `ScoreState` はリーチ棒（`reach_accepted` -1000）のみを局中に即時反映する。和了・流局の点数変動は `hora.deltas` / `ryukyoku.deltas` として届く（局ごとの加算は pipeline の集計側で行う）
- `start_kyoku` イベントなしに `end_kyoku` が来た場合は `ValueError` を送出する
- ダブロン時の `hora.deltas` は各和了の独立した移動量（累積値ではない）
- `mjai.state` はルール判定に必要な状態（手牌・河・ドラ・点数・立直・一発・海底河底など）だけを持つ。巡目（`junme`）・カン数・鳴かれた捨牌・立直宣言牌の位置といった分析用の派生値は State に持たず、`mjai.replay` の `ReplayStep` を観測する側（pipeline の `dagster_pipeline.observers.KyokuStats`）で集計する。なお `junme` は「親の打牌回数」であり、一般的な麻雀の「巡目」とは異なる（鳴きが入った局では実態の進行より少なくなる）
