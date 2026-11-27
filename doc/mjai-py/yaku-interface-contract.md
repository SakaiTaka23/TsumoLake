# `mjai.yaku` API リファレンス

`mjai-py` が管理するイベント駆動の状態（`GameState` / `KyokuState` / `TehaiState`）から和了の役・翻・符を再計算するモジュール。役計算そのものは自作せず [RiichiEnv](https://github.com/smly/RiichiEnv)（`riichienv`, Apache-2.0）に委譲する。設計の背景・実測精度・非対応ケースは [`doc/yaku-recalculation.md`](../yaku-recalculation.md) を参照。

モジュール構成: `tiles136.py`（136牌ID変換）、`conditions.py`（`HoraContext` 構築）、`evaluate.py`（riichienv 呼び出し + 事後補正）。

**`riichienv` は現在 `mjai-py/pyproject.toml` の通常の `dependencies` に入っており、必須依存になっている。** `doc/yaku-recalculation.md` の設計は optional dependency（`[project.optional-dependencies] yaku`）を意図していたが、現状のパッケージ定義とは一致していない。`tests/yaku/test_yaku.py` は `pytest.importorskip("riichienv")` で未インストール時をスキップする前提で書かれているため、意図通りの optional 化をするなら `pyproject.toml` 側の修正が必要。

---

## `tiles136.py`

- **`mjai_to_tid(tile: str) -> int`** — MJAI表記を136牌IDの代表値に変換する（`riichienv.convert.mjai_to_tid` のラッパ）。
- **`TilePool`** — 1牌種4枚の物理牌プール。136IDが牌種境界を越えて溢れないことを保証する。
  - `take(tile: str) -> int`: 未使用の具体的な136IDを1つ払い出す。赤五は赤のIDを、非赤五は非赤のIDを優先。枯渇時は代表値を返し、例外は投げない。
  - `give_back(tid: int) -> None`: 牌をプールへ戻す（重複追加はしない）。
  - `take_many(tiles: Sequence[str]) -> list[int]`: 複数牌を順に `take()` する。
- **`RED_TIDS: frozenset[int]`** — `{16, 52, 88}`（5mr, 5pr, 5sr）。

`mjai-py` の表記は `5mr` / `5pr` / `5sr`（赤五）。`0m` 系ではない。`TILE_ORDER`（`mjai/state/tehai_state.py`）が正。

---

## `conditions.py`

### `HoraContext`（frozen dataclass）

1和了ぶんの評価に必要な情報一式。riichienv に依存しない純データ。

| フィールド | 型 | 導出 |
|---|---|---|
| `actor` / `target` | `int` | `hora` イベントの値 |
| `is_tsumo` | `bool` | `actor == target` |
| `hora_tile` | `str` | ツモ: `TehaiState._hands[actor].tsumo`。ロン: 直前の `dahai.pai`（槍槓は `kakan.pai`） |
| `tehai` | `list[str]` | 和了牌を含まない手牌（MJAI表記） |
| `fuuros` | `list[Any]` | 副露ブロックのリスト |
| `dora_markers` / `ura_markers` | `list[str]` | `ura_markers` は `is_riichi` が False の和了者には空リスト（ダブルロンで非リーチ側に裏ドラが乗る不具合を防ぐ） |
| `is_riichi` / `is_ippatsu` / `is_double_riichi` | `bool` | `KyokuState.riichi_players[]` から取得 |
| `is_haitei` | `bool` | ツモ和了 かつ 生牌山が尽きている（嶺上牌のツモは山を消費しないため除外して数える） |
| `is_houtei` | `bool` | ロン和了 かつ 生牌山が尽きている |
| `is_rinshan` | `bool` | ツモ和了 かつ 直前が `ankan`/`kakan`/`daiminkan`（`KyokuState.is_chankan_rinshan`） |
| `is_chankan` | `bool` | ロン和了 かつ `hora` の直前イベントが `kakan` |
| `player_wind` / `round_wind` | `str` | `KyokuState.wind(actor)` / `bakaze` |
| `honba` / `kyotaku` | `int` | `kyotaku` は `start_kyoku.kyotaku` ＋ その局中の `reach_accepted` 件数 |
| `is_oya` | `bool` | `actor == KyokuState.oya` |

`KyokuState._last_pai` は `dahai` / `tsumo` / `kakan` のすべてで更新される（槍槓の和了牌特定に必要）。

### `build_hora_contexts(events: Sequence[Event]) -> list[list[HoraContext]]`

1ゲームのイベント列を受け、局ごとの `HoraContext` リストを返す。外側のリストは `start_kyoku` の出現順（局順）、内側は `hora` のイベント順。和了がない局は空リストを要素として含める（局インデックスがずれないように）。

---

## `evaluate.py`

### `YakuResult`（frozen dataclass）

| フィールド | 型 | デフォルト | 説明 |
|---|---|---|---|
| `han` / `fu` | `int \| None` | — | 翻数・符数 |
| `yaku` | `list[str]` | `[]` | 役名（riichienv `Yaku.name`、日本語） |
| `hora_points` | `int \| None` | `None` | 素点。供託・積み棒を含まない |
| `verified` | `bool` | `False` | `evaluate_hora()` 自身は常に `False` を返す（検証は `verify_against_deltas()` 側の責務） |
| `is_yakuman` | `bool` | `False` | 役満か |
| `error` | `str \| None` | `None` | 評価失敗の理由。成功時は `None` |

### `evaluate_hora(ctx: HoraContext) -> YakuResult`

`HoraContext` を riichienv で評価する。例外は投げず、失敗は `YakuResult.error` に入れる。`allow_double_yakuman` のような切り替えは持たず、`han > 13` を常に13に丸める（天鳳はダブル役満を認めない前提）。

事後補正:
1. **役満の丸め**: riichienv の `HandEvaluator` は `GameRule` を渡す口がなく、国士無双十三面で `han=26`（ダブル役満）を返すことがある。天鳳は32,000（シングル）のため常に13翻に丸める。
2. **9のドラ表示牌の巡回補正**: riichienv は `9X → 1X`（同スート内巡回）を扱えず `9s→E` のように次スートへ進めてしまうため、`_split_nine_indicators()` / `_count_nine_cycling_dora()` で手動補正する。
3. **裏ドラのゲート**: `ura_indicators` は `ctx.ura_markers` をそのまま渡す（ゲート自体は `conditions.py` 側の責務なので二重にゲートしない）。

### `verify_against_deltas(ctx: HoraContext, result: YakuResult, actor_delta_gross: int) -> bool`

`calculate_score(result.han, result.fu, ctx.is_oya, ctx.is_tsumo, ctx.honba).total` が `actor_delta_gross - 1000 * ctx.kyotaku` と厳密一致するかを判定する。

### 例外の扱い

PyO3 の Rust panic は通常の `Exception` を継承しない経路で飛んでくるため `except Exception` では抜けていく。**`except BaseException` で捕まえる**（`KeyboardInterrupt` / `SystemExit` は再送出）。

---

## `__init__.py` の公開API

`HoraContext`, `TilePool`, `YakuResult`, `build_hora_contexts`, `evaluate_hora`, `mjai_to_tid`, `verify_against_deltas` を re-export する。

---

## 変更時の注意

- `TILE_ORDER` の並びは変更しない
- 既存テストは全て通し続けること（`uv run pytest` / `uv run ruff check src tests`）
- 役計算に変更を入れたら `tests/yaku/test_yaku.py` の実ログ回帰テスト（一致率 ≥99.7%）を再実行する
