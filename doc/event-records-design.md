# イベント粒度レコードのスキーマ

**このスキーマを生成しているのは `mjai-py` 自身ではなく `pipeline/dagster_pipeline/to_records.py`。** `mjai-py` が提供する `GameState`（`KyokuState` / `TehaiState` / `KawaState` / `DoraState` / `ScoreState`）と `process_game()` の出力を入力として、局・打牌・捨て牌・アクション単位のフラットレコードに変換している。「どういう状況でどういう選択をしたか」を分析するための4スキーマを定義する。

---

## 設計方針（フィールドの意味を読むために必要な前提）

- **スナップショットのタイミング**: 各イベントを `GameState.handle()` に渡す**前**に取得する。`dahai` の `tehai_before` にはツモ牌を含む打牌前の手牌が入る。
- **アウトカムフィールドは2パスで埋める**: 局内イベントをバッファに蓄積し、`end_kyoku` の時点で `outcome_*` フィールドを全バッファ行に遡って書き込む（和了したか・収支は局が終わるまで分からないため）。
- **手牌は `TILE_ORDER` でソートされた文字列リスト**で保存する（例: `["1m","2m","3m","4p","5pr","6p","7s","E","E"]`）。副露後の打牌では14枚より少なくなる場合がある。
- **`junme`（巡目）は「親の打牌回数」**であり、一般的な「全員が1回ずつツモ・打牌する巡」とは異なる（`KyokuState.junme` の定義に準拠）。鳴き後の打牌ではインクリメントしないため、鳴きが多い局では実態の進行より少なくなる。局内の精密な時系列には `event_seq` を使うこと。
- **捨て牌の実データは `kawa_records` に分離**している。`action_records` には枚数（`all_kawa_lengths`）のみ持たせ、中身は `kawa_records` と JOIN して使う（全イベント行に捨て牌配列を重複埋め込みすると100万対局規模で数十GBに膨らむため）。
- **ダブルロン**時、`hora` イベントは2件連続する。`action_records` / `game_to_hora_records()` では2行として記録し、各行の `actor`/`deltas` はそれぞれの和了に対する独立値。`outcome_hora_verified` はダブルロン局では検証不能なため常に `False` になる。
- **役情報（`outcome_hora_han`/`_fu`/`_yaku`/`_points`/`_verified`）** は `mjai.yaku`（riichienv 連携）経由で埋まる。詳細は [`mjai-py/yaku-interface-contract.md`](./mjai-py/yaku-interface-contract.md) と [`yaku-recalculation.md`](./yaku-recalculation.md)。`riichienv` が使えない環境ではこれらの列は null になる。

---

## Schema 1: `action_records` — 1アクション1行

全ての行動イベント（`tsumo`/`dahai`/`chi`/`pon`/`daiminkan`/`ankan`/`kakan`/`reach`/`reach_accepted`/`hora`/`ryukyoku`）を1行に記録する、最も汎用的なスキーマ。

#### ラウンドコンテキスト

| フィールド  | 型    | 説明                                                          |
| ----------- | ----- | ------------------------------------------------------------- |
| `game_id`   | `str` | ゲーム識別子（呼び出し元が渡す）                              |
| `kyoku_seq` | `int` | ゲーム内の局インデックス（0始まり）                           |
| `bakaze`    | `str` | 場風: `"E"` / `"S"` / `"W"`                                   |
| `kyoku`     | `int` | 局番号（1–4）                                                 |
| `honba`     | `int` | 本場数                                                        |
| `kyotaku`   | `int` | 供託本数                                                       |
| `oya`       | `int` | 親のプレイヤーID（0–3）                                       |
| `junme`     | `int` | 親打牌回数（上記「設計方針」参照）                            |
| `event_seq` | `int` | 局内イベント連番（0始まり）。時系列の精密な順序はこちらを使う |

#### アクション内容

| フィールド      | 型                | 説明                                                                |
| --------------- | ----------------- | ------------------------------------------------------------------- |
| `action_type`   | `str`             | イベント種別                                                        |
| `actor`         | `int\|null`       | 行動したプレイヤーID。`ryukyoku` は null                            |
| `target`        | `int\|null`       | 対象プレイヤー。鳴き・ロンのみ                                      |
| `pai`           | `str\|null`       | アクションの主牌。`reach`/`reach_accepted`/`ryukyoku` は null       |
| `tsumogiri`     | `bool\|null`      | ツモ切りか（`dahai` のみ）                                          |
| `consumed`      | `list[str]\|null` | 鳴きで使った手牌                                                    |
| `is_double_ron` | `bool`            | ダブルロンの hora 行か                                              |

#### ゲーム状態スナップショット（アクション直前）

| フィールド           | 型           | 説明                                                                                                 |
| -------------------- | ------------ | ---------------------------------------------------------------------------------------------------- |
| `scores`             | `list[int]`  | 4人のスコア（リーチ棒控除後・和了delta前）                                                           |
| `remaining`          | `int`        | 壁牌残り枚数                                                                                          |
| `is_haitei_hotei`    | `bool`       | 海底/河底フラグ（remaining == 0）                                                                    |
| `dora_markers`       | `list[str]`  | 公開中のドラ表示牌リスト                                                                             |
| `dora_count_in_hand` | `int`        | actor の手牌内の実ドラ枚数（赤五牌を含む）                                                           |
| `actor_tehai`        | `list[str]`  | actor の手牌（ツモ牌含む、ソート済み）                                                               |
| `actor_fuuro_count`  | `int`        | actor の副露数（0–4）                                                                                |
| `actor_fuuro_types`  | `list[str]`  | actor の副露種別リスト（副露ブロックごと）                                                           |
| `all_kawa_lengths`   | `list[int]`  | 4人の捨て牌枚数。中身は `kawa_records` を参照                                                        |
| `actor_riichi_index` | `int\|null`  | actor のリーチ宣言打牌インデックス（`kawa_records.discard_seq` に対応）                              |
| `riichi_bitmask`     | `int`        | リーチ中プレイヤーのビットマスク                                                                      |
| `ipatsu_bitmask`     | `int`        | 一発有効プレイヤーのビットマスク                                                                      |
| `actor_in_riichi`    | `bool`       | actor がリーチ中か                                                                                    |
| `actor_wind`         | `str\|null`  | actor の座風                                                                                           |
| `is_chankan_rinshan` | `bool`       | 直前に槓があったフラグ                                                                                |
| `is_tenchiho_actor`  | `bool\|null` | actor の天和/地和可能性フラグ                                                                         |

#### アウトカム（`end_kyoku` 後にパッチ）

| フィールド             | 型          | 説明                                                                        |
| ---------------------- | ----------- | ----------------------------------------------------------------------------|
| `outcome_is_hora`      | `bool`      | この局が和了で終わったか                                                    |
| `outcome_hora_winners` | `list[int]` | 和了プレイヤーIDリスト（流局時は空、ダブルロン時は2要素）                   |
| `outcome_deltas`       | `list[int]` | 4人全員の局収支                                                             |
| `outcome_delta_actor`  | `int\|null` | actor の局収支（actor が null の場合は null）                               |

---

## Schema 2: `dahai_records` — 1打牌1行

`action_records` の `action_type == "dahai"` 相当に打牌特化フィールドを加えたもの。

| 追加フィールド            | 型          | 説明                                                          |
| ------------------------- | ----------- | --------------------------------------------------------------|
| `tsumo_tile`              | `str\|null` | 直前にツモった牌。副露後打牌は null                           |
| `tehai_before`            | `list[str]` | 打牌直前の手牌（ツモ牌含む）                                  |
| `tehai_after`             | `list[str]` | 打牌後の手牌                                                  |
| `score_actor`             | `int`       | actor 自身のスコア                                            |
| `score_max_opponent`      | `int`       | 対戦相手3人の最大スコア                                       |
| `dora_count_in_discard`   | `int`       | 捨てた牌が実ドラか（0 or 1）                                  |
| `is_riichi_discard`       | `bool`      | リーチ宣言打牌か                                              |
| `kawa_lengths`            | `list[int]` | 4人の捨て牌枚数                                               |
| `outcome_tile_was_called` | `bool`      | この捨て牌が後で鳴かれたか                                    |
| `outcome_tile_called_by`  | `int\|null` | 誰が鳴いたか                                                  |

---

## Schema 3: `kawa_records` — 1捨て牌1行

主キー: `(game_id, kyoku_seq, player_id, discard_seq)`。`discard_seq` は「そのプレイヤーがその局で何枚目に捨てたか」（鳴かれても増加する）。

| フィールド          | 型          | PK  | 説明                                                           |
| ------------------- | ----------- | --- | ---------------------------------------------------------------|
| `game_id`           | `str`       | ✓   | ゲーム識別子                                                   |
| `kyoku_seq`         | `int`       | ✓   | 局インデックス                                                 |
| `player_id`         | `int`       | ✓   | 捨てたプレイヤーID                                             |
| `discard_seq`       | `int`       | ✓   | そのプレイヤーの捨て牌連番                                     |
| `tile`              | `str`       |     | 捨てた牌                                                       |
| `event_seq`         | `int`       |     | 局内イベント連番。`action_records.event_seq` と JOIN できる    |
| `tsumogiri`         | `bool`      |     | ツモ切りか                                                     |
| `is_riichi_discard` | `bool`      |     | リーチ宣言打牌か。これ以降の捨て牌が現物                       |
| `was_called`        | `bool`      |     | 後で鳴かれたか                                                 |
| `called_by`         | `int\|null` |     | 誰に鳴かれたか                                                 |
| `call_type`         | `str\|null` |     | `"chi"` / `"pon"` / `"daiminkan"` / `"ron"` / null             |

### JOIN パターン例

```python
import polars as pl

action = pl.read_parquet("action_records.parquet")
kawa = pl.read_parquet("kawa_records.parquet")

# リーチ者が通した牌（現物）を取得
riichi_genbutsu = (
    kawa.filter(pl.col("is_riichi_discard"))
    .select(["game_id", "kyoku_seq", "player_id", pl.col("discard_seq").alias("riichi_discard_seq")])
    .join(kawa, on=["game_id", "kyoku_seq", "player_id"])
    .filter(pl.col("discard_seq") >= pl.col("riichi_discard_seq"))
    .select(["game_id", "kyoku_seq", "player_id", "tile"])
)

# 牌種別の放銃率
kawa.filter(pl.col("call_type") == "ron") \
    .group_by("tile") \
    .agg(pl.len().alias("ron_count")) \
    .sort("ron_count", descending=True)
```

---

## Schema 4: `kyoku_summary_records` — 1局1行（既存 `game_to_kyoku_records()` の拡張）

| 追加フィールド       | 型           | 説明                                                        |
| -------------------- | ------------ | ----------------------------------------------------------- |
| `junme_final`        | `int`        | 最終の親打牌回数                                            |
| `num_riichi_players` | `int`        | リーチ宣言数                                                |
| `riichi_player_ids`  | `list[int]`  | リーチしたプレイヤーIDリスト                                |
| `num_kans`           | `int`        | 槓の回数（暗槓・大明槓・加槓の合計）                        |
| `total_discards`     | `int`        | 総打牌数                                                    |
| `deltas`             | `list[int]`  | 4人全員の局収支                                             |
| `hora_tile`          | `str\|null`  | 和了牌（ダブルロンは最初の和了牌）                          |
| `hora_is_ron`        | `bool\|null` | ロン和了か                                                  |
| `hora_winners`       | `list[int]`  | 和了プレイヤーIDリスト                                      |
| `ura_dora_markers`   | `list[str]`  | 裏ドラ表示牌リスト                                          |

---

## 利用例（分析クエリのイメージ）

```python
import polars as pl

df = pl.read_parquet("action_records.parquet")

# リーチ宣言時の残り枚数分布
df.filter(pl.col("action_type") == "reach").select("remaining").describe()

# 巡目（親打牌回数）ごとの打牌時のドラ保有枚数推移（精密な時系列には event_seq を使う）
df.filter(pl.col("action_type") == "dahai") \
  .group_by("junme") \
  .agg(pl.col("dora_count_in_hand").mean())

# ダブルロン局の抽出
df.filter(pl.col("is_double_ron")) \
  .select(["game_id", "kyoku_seq", "actor", "target", "outcome_hora_winners"])
```
