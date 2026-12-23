# `dagster_pipeline.yaku` API リファレンス（旧 `mjai.yaku`）

> **実装は `dagster_pipeline.yaku` に移動した（import パスは `dagster_pipeline.yaku`）。** 実体は `pipeline/dagster_pipeline/yaku/`。`mjai-py` は `pydantic` のみに依存し、`mjai.yaku` はもう存在しない。リンク維持のためこのファイルは `doc/mjai-py/` に置いたままにしている。
>
> ```python
> from dagster_pipeline.yaku import evaluate_hora, build_hora_contexts, to_hora_context, verify_against_deltas
> ```

`mjai-py` の再生プリミティブ（`mjai.replay` の `GameReplay` / `HoraEvent`）が算出した和了情報から和了の役・翻・符を再計算するモジュール。役計算そのものは自作せず [RiichiEnv](https://github.com/smly/RiichiEnv)（`riichienv`, Apache-2.0）に委譲する。設計の背景・実測精度・非対応ケースは [`doc/yaku-recalculation.md`](../yaku-recalculation.md) を参照。

モジュール構成: `tiles136.py`（136牌ID変換）、`conditions.py`（`HoraContext` 構築）、`evaluate.py`（riichienv 呼び出し + 事後補正）。

**`riichienv` は `pipeline/pyproject.toml` の通常の `dependencies`（`riichienv>=0.4.12`）に入っており、pipeline の必須依存。** `mjai-py` は `riichienv` に依存しない。`doc/yaku-recalculation.md` の当初設計は optional dependency を意図していたが、実施されていない。テストは `pipeline/tests/test_yaku.py`（`test_evaluate_kan.py` / `test_tiles136.py` / `test_replay_hora_context.py` も関連）。`test_yaku.py` は `pytest.importorskip("riichienv")` を残しているが、必須依存なので通常スキップされない。

---

## `tiles136.py`

- **`mjai_to_tid(tile: str) -> int`** — MJAI表記を136牌IDの代表値に変換する（`riichienv.convert.mjai_to_tid` のラッパ）。
- **`TilePool`** — 1牌種4枚の物理牌プール。136IDが牌種境界を越えて溢れないことを保証する。
  - `take(tile: str) -> int`: 未使用の具体的な136IDを1つ払い出す。赤五は赤のIDを、非赤五は非赤のIDを優先。同一牌種の5枚目（4枚を超えて払い出そうとした場合）は `ValueError`。
  - `take_many(tiles: Sequence[str]) -> list[int]`: 複数牌を順に `take()` する。
- **`RED_TIDS: frozenset[int]`** — `{16, 52, 88}`（5mr, 5pr, 5sr）。

`mjai-py` の表記は `5mr` / `5pr` / `5sr`（赤五）。`0m` 系ではない。`TILE_ORDER`（`mjai-py/src/mjai/state/tehai_state.py`）が正。

---

## `conditions.py`

### `HoraContext`（frozen dataclass）

1和了ぶんの評価に必要な情報一式。riichienv に依存しない純データ。

| フィールド | 型 | 導出 |
|---|---|---|
| `actor` / `target` | `int` | `hora` イベントの値 |
| `is_tsumo` | `bool` | `actor == target` |
| `hora_tile` | `str` | ツモ: 和了者のツモ牌。ロン: 直近の `dahai.pai`（`HoraEvent` が保持する `ron_source`。槍槓は `kakan.pai`） |
| `tehai` | `list[str]` | 和了牌を含まない手牌（MJAI表記） |
| `fuuros` | `list[Fuuro]` | 副露ブロックのリスト。`Fuuro` は `Chi \| Pon \| Daiminkan \| Ankan \| Kakan \| KakanFuuro` のモデル（`mjai.types`）。dict は受け付けない。素の `Kakan` は元のポンが見つからなかった加槓 |
| `dora_markers` / `ura_markers` | `list[str]` | `ura_markers` は `is_riichi` が False の和了者には空リスト（ダブルロンで非リーチ側に裏ドラが乗る不具合を防ぐ） |
| `is_riichi` / `is_ippatsu` / `is_double_riichi` | `bool` | `KyokuState.riichi_players[]` から取得 |
| `is_haitei` | `bool` | ツモ和了 かつ 山が尽きている（`KawaState.remaining == 0`）。嶺上ツモ和了は除く。嶺上ツモも山を1枚消費する（カンのたびに王牌補充で山が1枚減る）ので、`remaining` は全 Tsumo を数える |
| `is_houtei` | `bool` | ロン和了 かつ 山が尽きている。槍槓ロンは除く。嶺上ツモ後の打牌へのロンも、山が空なら河底。槍槓のダブロンは両者に槍槓 |
| `is_rinshan` | `bool` | ツモ和了 かつ 直前が `ankan`/`kakan`/`daiminkan`（`KyokuState.after_kan`） |
| `is_chankan` | `bool` | ロン和了 かつ その和了が加槓に対するロン（`HoraEvent` が直近の `dahai` / `kakan` を `ron_source` として `hora` を挟んでも保持し、それが `kakan` なら True。`hora` の直前イベントを見るわけではないので、槍槓のダブロンでは2人目の和了にも付く。`mjai.replay._build_hora_event`） |
| `player_wind` / `round_wind` | `str` | `KyokuState.wind(actor)` / `bakaze` |
| `honba` / `kyotaku` | `int` | `kyotaku` は `start_kyoku.kyotaku` ＋ その局中の `reach_accepted` 件数 |
| `is_oya` | `bool` | `actor == KyokuState.oya` |

`HoraContext` は `mjai.replay.HoraEvent`（和了牌の決定と各種フラグを1か所で算出）から `to_hora_context(hora: HoraEvent) -> HoraContext` で作る。リストはコピー、副露の要素は再生中の状態と共有する浅いコピーなので、評価側は副露オブジェクトを変更してはならない。

### `build_hora_contexts(events: Sequence[Event]) -> list[list[HoraContext]]`

1ゲームのイベント列を `GameReplay` で再生し、局ごとの `HoraContext` リストを返す。外側のリストは `start_kyoku` の出現順（局順）、内側は `hora` のイベント順。和了がない局は空リストを要素として含める（局インデックスがずれないように）。

---

## `evaluate.py`

### `YakuResult`（frozen dataclass）

| フィールド | 型 | デフォルト | 説明 |
|---|---|---|---|
| `han` / `fu` | `int \| None` | — | 翻数・符数。`han` は役満（`is_yakuman`）のみ13に丸める。役満でない数え役満は13を超えうる（実際の翻数のまま）。評価失敗（`error` あり）時は両方 `None` |
| `yaku` | `list[str]` | `[]` | 役名（riichienv `Yaku.name`、日本語） |
| `hora_points` | `int \| None` | `None` | 和了者が受け取る合計の素点。積み棒・供託を含まない。`calculate_score(min(han, 13), fu, is_oya, is_tsumo, 0).total`（`_score_han`。親ツモ・子ツモは支払い総額。点数計算には13翻で頭打ちにした翻数を使う） |
| `verified` | `bool` | `False` | `evaluate_hora()` 自身は常に `False` を返す（検証は `verify_against_deltas()` 側の責務） |
| `is_yakuman` | `bool` | `False` | 役満か |
| `error` | `str \| None` | `None` | 評価失敗の理由。成功時は `None` |

### `evaluate_hora(ctx: HoraContext) -> YakuResult`

`HoraContext` を riichienv で評価する。例外は投げず、失敗は `YakuResult.error`（`no_win_shape`、牌が5枚目になる `ValueError` の文字列など）に入れ、`han` / `fu` / `hora_points` は `None`、`yaku` は `[]` になる。`allow_double_yakuman` のような切り替えは持たず、**役満（`is_yakuman`）で `han > 13` のときだけ**13に丸める（天鳳はダブル役満を認めない前提）。役満でない数え役満の `han` は丸めない（点数計算時のみ `_score_han` で `min(han, 13)`）。

この `error` 経路を呼び出し側（`to_records.py`）がどう扱うか: 例外ではないので警告ログは出ず、silver では `outcome_hora_han` / `fu` / `points` が `null`、`outcome_hora_yaku` が `[]`（`null` ではない）、`outcome_hora_verified` が `False` になる。`to_records.py` の `except Exception` による警告ログ（`evaluate_hora failed at ...`）は、`evaluate_hora` / `verify_against_deltas` が内部の捕捉をすり抜けた場合の防御的な経路で、通常は到達しない。

事後補正:
1. **役満の丸め**: riichienv の `HandEvaluator` は `GameRule` を渡す口がなく、国士無双十三面で `han=26`（ダブル役満）を返すことがある。天鳳は32,000（シングル）のため、`is_yakuman` かつ `han > 13` のときに13翻に丸める（数え役満は対象外で、点数計算だけ `min(han, 13)`）。
2. **9のドラ表示牌**: 以前は riichienv が `9X → 1X`（同スート内巡回）を扱えなかったため手動補正（`_split_nine_indicators()` / `_count_nine_cycling_dora()`）をしていたが、riichienv 0.4.12 以降は不要なので**削除した**。表示牌をそのまま riichienv に渡す。このため 9 のドラ表示牌で 1 が絡む和了では、`outcome_hora_yaku` に「ドラ」（裏ドラ表示牌が 9 なら「裏ドラ」）が載る。役満の手は riichienv が役満の役名だけを返すので、ドラ系の役名は載らない。han / fu / points は補正の有無で変わらない。riichienv が退行して次スートへ循環した場合はカナリアテスト `test_riichienv_nine_indicator_wraps_within_suit_canary` が失敗する。
3. **裏ドラのゲート**: `ura_indicators` は `ctx.ura_markers` をそのまま渡す（ゲート自体は `HoraEvent` 側の責務なので二重にゲートしない）。
4. **riichienv 0.4.8〜0.4.12 のバグ回避**: カンがちょうど2つある手で和了牌が二重化し `no_win_shape` になるため、`(len(手牌+和了牌) + 副露全牌数) % 3 == 1` のとき和了牌を手牌から除いて評価する。`evaluate.py` のコメントと、カナリアテスト `test_riichienv_two_kan_double_win_tile_canary`（`pipeline/tests/test_evaluate_kan.py`。riichienv が修正されると失敗する）を参照。

### `verify_against_deltas(ctx: HoraContext, result: YakuResult, actor_delta_gross: int) -> bool`

`calculate_score(min(result.han, 13), result.fu, ctx.is_oya, ctx.is_tsumo, ctx.honba).total` が `actor_delta_gross - 1000 * ctx.kyotaku` と厳密一致するかを判定する。

### 例外の扱い

PyO3 の Rust panic は通常の `Exception` を継承しない経路で飛んでくるため `except Exception` では抜けていく。**`except BaseException` で捕まえる**（`KeyboardInterrupt` / `SystemExit` / `GeneratorExit` / `asyncio.CancelledError` は再送出）。

---

## `__init__.py` の公開API

`HoraContext`, `TilePool`, `YakuResult`, `build_hora_contexts`, `evaluate_hora`, `mjai_to_tid`, `to_hora_context`, `verify_against_deltas` を re-export する。

---

## 変更時の注意

- `TILE_ORDER`（`mjai-py`）の並びは変更しない
- 既存テストは全て通し続けること（ルートで `uv sync --all-packages` 済みのうえで `cd pipeline && uv run pytest`。`mjai.replay` / `state` 側を変えたら `cd mjai-py && uv run pytest` も）
- 役計算に変更を入れたら `pipeline/tests/test_yaku.py` の実ログ回帰テスト（単独和了で error 0 件・不一致 0 件）を再実行し、`silver/hora` **と `silver/actions`**（どちらも `evaluate_hora` を呼ぶ）の再マテリアライズを検討する（[`operations.md`](../operations.md)）
