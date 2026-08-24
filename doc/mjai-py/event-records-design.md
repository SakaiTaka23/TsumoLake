# イベント粒度レコード設計

## 背景と目的

現在の `game_to_kyoku_records()` / `game_to_hora_records()` は「局の結果」と「和了の結果」だけを出力している。これはデータレイクとして不十分であり、**「どういう状況でどういう選択をしたか」という行動分析ができない**。

例えば以下のような問いに答えられない：

- 「リーチ宣言時に残り枚数は何枚だったか？」
- 「テンパイ時に捨てた牌は何か？」
- 「対戦相手がリーチ中・現物がない状況での打牌傾向は？」
- 「鳴きを入れた時の手牌構成は？」
- 「この捨て牌は後で鳴かれたか？」

これらに答えるには、**打牌・鳴き・リーチなど各アクションの瞬間のゲーム状態スナップショット**が必要である。本ドキュメントはそのスキーマを定義する。

---

## 設計方針

### スナップショットのタイミング

スナップショットは各イベントを状態機械（`GameState.handle()`）に渡す**前**に取得する。これにより、**プレイヤーが選択を行った瞬間に見えていた状態**を記録できる。

例：`dahai` イベントの場合、`tehai_before` にはツモ牌を含む打牌前の手牌が入る。

### アウトカムフィールドの処理（2パス方式）

局が終わるまで分からない情報（和了したか・収支は）は `end_kyoku` 時に遡ってパッチする。

```
局内イベントをバッファに蓄積
  ↓ end_kyoku
outcome_* フィールドを全バッファ行に書き込む
  ↓
レコードリストに追加
```

### 手牌の保存形式

手牌は `TILE_ORDER` でソートされた文字列リストで保存する（例: `["1m","2m","3m","4p","5pr","6p","7s","E","E"]`）。

- 人間が読みやすい
- Parquet の `List(String)` 型と相性が良い
- ML 特徴量として使う場合は分析レイヤーでカウントベクタに変換する

副露後の打牌では手牌が14枚より少なくなる（例: チー後は12枚から1枚打つ）。`tehai_before` は常に「打牌直前の実際の手牌」を入れる。

### `junme`（巡目）の定義

**本スキーマにおける `junme` は「親の打牌回数」であり、一般的な麻雀の「巡目」とは異なる。**

- 一般的な「巡目」: 全員が1回ずつツモ・打牌した単位（東家→南家→西家→北家で1巡）
- 本スキーマの `junme`: `KyokuState` の実装に従い、**親（oya）が打牌するたびに +1** する
- 鳴き後の打牌ではインクリメントしない（鳴きが入った巡は親が打牌せず終わる場合がある）
- 結果として、鳴きが多い局では `junme` が実態の進行より少なくなる

**分析時の注意**: 局内の絶対的な順序は `event_seq`（局内イベント連番）で参照すること。`junme` は「局の大まかな進行フェーズ（序盤/中盤/終盤）」の指標として使い、精密な時系列分析には `event_seq` を使う。

### 捨て牌の記録方針

捨て牌の実データは**別テーブル `kawa_records`（1捨て牌1行）に分離**する。`action_records` には各プレイヤーの捨て牌枚数（`all_kawa_lengths: list[int]`）のみ保持する。

この設計の理由：

- `all_kawas: list[list[str]]` を全イベント行に埋め込むと、局終盤で1行あたり最大60要素（4人×15枚）が全イベント行（約90行）に重複する。1局あたり5,400要素が捨て牌だけで生成され、100万対局では数十GBの増大になる
- 捨て牌の中身が必要な分析（現物牌・スジ・フリテン）は頻繁ではなく、必要時に `kawa_records` と JOIN すれば十分

`kawa_records` により以下の分析が可能になる：

- **現物牌の判定**: `is_riichi_discard=True` 以降の捨て牌が「通った牌」
- **スジ読み**: 全捨て牌から数牌のスジを計算
- **フリテン判定**: プレイヤーの捨て牌とテンパイ形の照合
- **放銃パターン**: `was_called=True` かつ `call_type="ron"` で放銃牌を特定

### ダブルロン（複数和了）の扱い

ダブルロン時、MJAI フォーマットでは `hora` イベントが**2件連続**して出現する。`action_records` では2行として記録する。

- 各行の `actor`・`deltas` はそれぞれの和了に対する独立した値
- `outcome_hora_winners: list[int]` でその局の全和了者を保持（ダブルロン時は2要素）
- `is_double_ron: bool` フラグで識別可能にする

### 役情報について（MJAI フォーマットの制約）

**MJAI フォーマットの `hora` イベントには役名・翻数・符数が含まれない。** これは上流（天鳳・雀魂）のフォーマット仕様に由来する制約である。

ただし**イベント列から再計算できる**。天鳳 houou 牌譜は `start_kyoku.tehais` に4人全員の配牌が開示されているため、手牌を復元して役計算にかけられる。役計算そのものは独自実装せず、[RiichiEnv](https://github.com/smly/RiichiEnv)（`riichienv`, Apache-2.0）に委譲する。

- **v0.1 スコープ外**: 初期実装には含まない
- **v0.2 で追加**: `outcome_hora_yaku` / `outcome_hora_han` / `outcome_hora_fu` を riichienv 経由で埋める。`GameState` が既に持っている手牌・副露・フラグを渡すだけで済む
- **`hora.deltas` からの翻数逆算は不正確なため行わない**: 例えば「3翻40符」と「4翻30符」はどちらも 7700点で同一。ダブルロン時は2件の `deltas` を合算しても各和了の翻数は復元不可能。逆算ではなく手牌からの再計算を使う

実測精度と非対応ケースは `../../doc/yaku-recalculation.md` にまとめてある。

---

## スキーマ定義

### Schema 1: `action_records` — 1アクション1行

すべての行動イベント（`tsumo` / `dahai` / `chi` / `pon` / `daiminkan` / `ankan` / `kakan` / `reach` / `reach_accepted` / `hora` / `ryukyoku`）を1行に記録する。

**このスキーマが最も汎用的であり、最初に実装する。**

#### ラウンドコンテキスト

| フィールド  | 型    | 説明                                                          |
| ----------- | ----- | ------------------------------------------------------------- |
| `game_id`   | `str` | ゲーム識別子（呼び出し元が渡す。ファイルパスやUUIDなど）      |
| `kyoku_seq` | `int` | ゲーム内の局インデックス（0始まり）                           |
| `bakaze`    | `str` | 場風: `"E"` / `"S"` / `"W"`                                   |
| `kyoku`     | `int` | 局番号（1–4）                                                 |
| `honba`     | `int` | 本場数                                                        |
| `kyotaku`   | `int` | 供託本数（テーブル上のリーチ棒）                              |
| `oya`       | `int` | 親のプレイヤーID（0–3）                                       |
| `junme`     | `int` | 親打牌回数（定義の詳細は「設計方針 > junme の定義」を参照）   |
| `event_seq` | `int` | 局内イベント連番（0始まり）。時系列の精密な順序はこちらを使う |

#### アクション内容

| フィールド      | 型                | 説明                                                                |
| --------------- | ----------------- | ------------------------------------------------------------------- |
| `action_type`   | `str`             | イベント種別（`tsumo` / `dahai` / `chi` / ... / `ryukyoku`）        |
| `actor`         | `int\|null`       | 行動したプレイヤーID。`ryukyoku` は null                            |
| `target`        | `int\|null`       | 対象プレイヤー。鳴き（`chi`/`pon`/`daiminkan`）・ロン（`hora`）のみ |
| `pai`           | `str\|null`       | アクションの主牌。`reach`/`reach_accepted`/`ryukyoku` は null       |
| `tsumogiri`     | `bool\|null`      | ツモ切りか（`dahai` のみ。それ以外は null）                         |
| `consumed`      | `list[str]\|null` | 鳴きで使った手牌。鳴き系イベントのみ（それ以外は null）             |
| `is_double_ron` | `bool`            | ダブルロンの hora 行か（`hora` 以外は常に False）                   |

#### ゲーム状態スナップショット（アクション直前）

| フィールド           | 型           | 説明                                                                                                 |
| -------------------- | ------------ | ---------------------------------------------------------------------------------------------------- |
| `scores`             | `list[int]`  | 4人のスコア（リーチ棒控除後・和了delta前）                                                           |
| `remaining`          | `int`        | 壁牌残り枚数                                                                                         |
| `is_haitei_hotei`    | `bool`       | 海底/河底フラグ（remaining == 0）                                                                    |
| `dora_markers`       | `list[str]`  | 公開中のドラ表示牌リスト                                                                             |
| `dora_count_in_hand` | `int`        | actor の手牌内の実ドラ枚数（赤五牌を含む。actor が null の場合は 0）                                 |
| `actor_tehai`        | `list[str]`  | actor の手牌（ツモ牌含む、ソート済み）。リーチ中は手牌固定（選択の余地なし）                         |
| `actor_fuuro_count`  | `int`        | actor の副露数（0–4。副露なしは 0）                                                                  |
| `actor_fuuro_types`  | `list[str]`  | actor の副露種別リスト（副露ブロックごと。例: chi が2面子なら `["chi", "chi"]`。副露なしは空リスト） |
| `all_kawa_lengths`   | `list[int]`  | 4人の捨て牌枚数（例: `[3, 5, 4, 3]`。捨て牌の中身は `kawa_records` を参照）                          |
| `actor_riichi_index`  | `int\|null`  | actor のリーチ宣言打牌インデックス（`kawa_records.discard_seq` に対応）。未リーチは null             |
| `riichi_bitmask`      | `int`        | リーチ中プレイヤーのビットマスク（bit i が 1 = player i はリーチ中）                                 |
| `ipatsu_bitmask`     | `int`        | 一発有効プレイヤーのビットマスク                                                                     |
| `actor_in_riichi`     | `bool`       | actor がリーチ中か（`riichi_bitmask` から派生、分析利便性のため非正規化）                             |
| `actor_wind`         | `str\|null`  | actor の座風: `"E"` / `"S"` / `"W"` / `"N"`                                                          |
| `is_chankan_rinshan` | `bool`       | 直前に槓があったフラグ（加槓・暗槓後に True、次の打牌で False）                                      |
| `is_tenchiho_actor`  | `bool\|null` | actor の天和/地和可能性フラグ（actor が null の場合は null）                                         |

#### アウトカム（`end_kyoku` 後にパッチ）

| フィールド             | 型          | 説明                                                                        |
| ---------------------- | ----------- | --------------------------------------------------------------------------- |
| `outcome_is_hora`      | `bool`      | この局が和了で終わったか                                                    |
| `outcome_hora_winners` | `list[int]` | 和了プレイヤーIDリスト（流局時は空リスト。ダブルロン時は2要素）             |
| `outcome_deltas`       | `list[int]` | 4人全員の局収支（`outcome_deltas[i]` = player i の収支）                    |
| `outcome_delta_actor`  | `int\|null` | actor の局収支（`outcome_deltas[actor]` の値。actor が null の場合は null） |

> **役情報（`outcome_hora_yaku` 等）について**: MJAI フォーマットに役名・翻数が含まれないため v0.1 スコープ外。「設計方針 > 役情報について」を参照。

---

### Schema 2: `dahai_records` — 1打牌1行

`action_records` の `action_type == "dahai"` の行に打牌特有の情報を加えた特化スキーマ。打牌はアクションの中で最も頻繁（全体の約 60–70%）かつ分析的に重要。

`action_records` の全フィールドに加え、以下を追加する：

| 追加フィールド            | 型          | 説明                                                          |
| ------------------------- | ----------- | ------------------------------------------------------------- |
| `tsumo_tile`              | `str\|null` | 直前にツモった牌。副露後打牌は null                           |
| `tehai_before`            | `list[str]` | 打牌直前の手牌（ツモ牌含む。副露後は14枚未満になる場合あり）  |
| `tehai_after`             | `list[str]` | 打牌後の手牌（`tehai_before` から `pai` を除いたもの）        |
| `score_actor`             | `int`       | actor 自身のスコア（クエリ便宜のため非正規化）                |
| `score_max_opponent`      | `int`       | 対戦相手3人の最大スコア（「自分が有利か」の指標）             |
| `dora_count_in_discard`   | `int`       | 捨てた牌が実ドラか（0 or 1。赤五牌はドラ扱いで 1）            |
| `is_riichi_discard`        | `bool`      | このダハイがリーチ宣言打牌か（直前に `reach` イベントがある） |
| `kawa_lengths`            | `list[int]` | 4人の捨て牌枚数（ゲーム進行度の指標）                         |
| `outcome_tile_was_called` | `bool`      | この捨て牌が後で鳴かれたか（チー・ポン・カン・ロン）          |
| `outcome_tile_called_by`  | `int\|null` | 誰が鳴いたか。鳴かれなかった場合は null                       |

> **`tehai_before` とリーチ**: リーチ後の打牌は手牌固定（選択の余地がない）。`actor_in_riichi == True` の行を解釈する際は注意。

---

### Schema 3: `kawa_records` — 1捨て牌1行

捨て牌の実データを保持する専用テーブル。`action_records` / `dahai_records` と JOIN して現物牌・スジ・フリテン・放銃分析に使用する。

#### 主キー（PK）

**`(game_id, kyoku_seq, player_id, discard_seq)` の4列複合キー**

- `discard_seq` は「そのプレイヤーがその局で何枚目に捨てたか」の連番（0始まり）
- 同じ牌を2回捨てても `discard_seq` が異なるためユニーク
- 鳴かれた場合も打牌した事実でインクリメント（`was_called` で鳴かれたかを表現）

#### フィールド定義

| フィールド         | 型          | PK  | 説明                                                           |
| ------------------ | ----------- | --- | -------------------------------------------------------------- |
| `game_id`          | `str`       | ✓   | ゲーム識別子                                                   |
| `kyoku_seq`        | `int`       | ✓   | 局インデックス（0始まり）                                      |
| `player_id`        | `int`       | ✓   | 捨てたプレイヤーID（0–3）                                      |
| `discard_seq`      | `int`       | ✓   | そのプレイヤーの捨て牌連番（0始まり）。鳴かれても増加する      |
| `tile`             | `str`       |     | 捨てた牌（例: `"3m"`, `"5sr"`）                                |
| `event_seq`        | `int`       |     | 局内イベント連番。`action_records.event_seq` と JOIN できる    |
| `tsumogiri`        | `bool`      |     | ツモ切りか                                                     |
| `is_riichi_discard` | `bool`      |     | リーチ宣言打牌か。これ以降の捨て牌が「通った牌（現物）」になる |
| `was_called`       | `bool`      |     | この捨て牌が後で鳴かれたか（チー・ポン・カン・ロン）           |
| `called_by`        | `int\|null` |     | 誰に鳴かれたか。鳴かれなかった場合は null                      |
| `call_type`        | `str\|null` |     | `"chi"` / `"pon"` / `"daiminkan"` / `"ron"` / null             |

#### レコード例（東1局序盤〜中盤）

| game_id    | kyoku_seq | player_id | discard_seq | tile | event_seq | tsumogiri | is_riichi_discard | was_called | called_by | call_type |
| ---------- | --------- | --------- | ----------- | ---- | --------- | --------- | ---------------- | ---------- | --------- | --------- |
| tenhou_abc | 0         | 0         | 0           | `9m` | 1         | true      | false            | false      | null      | null      |
| tenhou_abc | 0         | 1         | 0           | `E`  | 3         | false     | false            | false      | null      | null      |
| tenhou_abc | 0         | 2         | 0           | `1m` | 5         | false     | false            | **true**   | **0**     | **"pon"** |
| tenhou_abc | 0         | 0         | 1           | `7p` | 8         | false     | false            | false      | null      | null      |
| tenhou_abc | 0         | 3         | 0           | `9p` | 10        | true      | false            | false      | null      | null      |
| tenhou_abc | 0         | 1         | 1           | `W`  | 12        | false     | false            | false      | null      | null      |
| tenhou_abc | 0         | 2         | 1           | `4s` | 15        | false     | false            | **true**   | **1**     | **"chi"** |
| tenhou_abc | 0         | 1         | 2           | `2m` | 18        | true      | false            | false      | null      | null      |
| tenhou_abc | 0         | 3         | 1           | `6m` | 20        | false     | false            | false      | null      | null      |
| tenhou_abc | 0         | 0         | 2           | `3s` | 22        | false     | **true**         | false      | null      | null      |

- 3行目: player 2 が `1m` を捨て player 0 にポンされた。捨て牌の事実は残り `discard_seq=0`、`was_called=True` で表現
- 10行目: player 0 がリーチ宣言打牌。以降の player 0 の捨て牌が現物になる

#### JOIN パターン例

```python
import polars as pl

action = pl.read_parquet("action_records.parquet")
kawa   = pl.read_parquet("kawa_records.parquet")

# 1. ある行の時点での「リーチ者が通した牌」を取得
#    is_riichi_discard=True の discard_seq 以降がリーチ後の捨て牌（現物）
riichi_genbutsu = (
    kawa
    .filter(pl.col("is_riichi_discard"))
    .select(["game_id", "kyoku_seq", "player_id",
             pl.col("discard_seq").alias("riichi_discard_seq")])
    .join(kawa, on=["game_id", "kyoku_seq", "player_id"])
    .filter(pl.col("discard_seq") >= pl.col("riichi_discard_seq"))
    .select(["game_id", "kyoku_seq", "player_id", "tile"])
)

# 2. 牌種別の放銃率（どの牌がロンされやすいか）
kawa.filter(pl.col("call_type") == "ron") \
    .group_by("tile") \
    .agg(pl.len().alias("ron_count")) \
    .sort("ron_count", descending=True)

# 3. その時点までの捨て牌を取得して action_records と照合
kawa.filter(
    (pl.col("game_id") == "tenhou_abc") &
    (pl.col("kyoku_seq") == 0) &
    (pl.col("player_id") == 2) &
    (pl.col("event_seq") <= 50)   # event_seq 50 より前の捨て牌のみ
)
```

---

### Schema 4: `kyoku_summary_records` — 1局1行（既存の拡張）

既存の `game_to_kyoku_records()` 出力に以下を追加する。

| 追加フィールド      | 型           | 説明                                                        |
| ------------------- | ------------ | ----------------------------------------------------------- |
| `junme_final`       | `int`        | 最終の親打牌回数（`junme` の定義に準拠）                    |
| `num_riichi_players` | `int`        | リーチ宣言数                                                |
| `riichi_player_ids`  | `list[int]`  | リーチしたプレイヤーIDリスト                                |
| `num_kans`          | `int`        | 槓の回数（暗槓・大明槓・加槓の合計）                        |
| `total_discards`    | `int`        | 総打牌数                                                    |
| `deltas`            | `list[int]`  | 4人全員の局収支（`scores_after - scores_before`）           |
| `hora_tile`         | `str\|null`  | 和了牌（ダブルロンは最初の和了牌）                          |
| `hora_is_ron`       | `bool\|null` | ロン和了か                                                  |
| `hora_winners`      | `list[int]`  | 和了プレイヤーIDリスト（流局は空リスト、ダブルロンは2要素） |
| `ura_dora_markers`  | `list[str]`  | 裏ドラ表示牌リスト                                          |

---

## 利用例（分析クエリのイメージ）

```python
import polars as pl

# action_records を Polars DataFrame に読み込む
df = pl.read_parquet("action_records.parquet")

# 1. リーチ宣言時の残り枚数分布
df.filter(pl.col("action_type") == "reach") \
  .select("remaining") \
  .describe()

# 2. 巡目（親打牌回数）ごとの打牌時のドラ保有枚数推移
#    ※ 精密な巡目分析には event_seq を使うこと
df.filter(pl.col("action_type") == "dahai") \
  .group_by("junme") \
  .agg(pl.col("dora_count_in_hand").mean())

# 3. 鳴きが入った時の手牌のドラ枚数
df.filter(pl.col("action_type").is_in(["chi", "pon", "daiminkan"])) \
  .select(["actor", "dora_count_in_hand", "event_seq"])

# 4. リーチ中に打牌した行を取り出し、kawa_records と JOIN して現物牌数を確認
#    （捨て牌の中身は kawa_records を参照する）
kawa = pl.read_parquet("kawa_records.parquet")
genbutsu = (
    kawa
    .filter(pl.col("is_riichi_discard"))
    .select(["game_id", "kyoku_seq", "player_id",
             pl.col("discard_seq").alias("riichi_start")])
    .join(kawa, on=["game_id", "kyoku_seq", "player_id"])
    .filter(pl.col("discard_seq") >= pl.col("riichi_start"))
    .group_by(["game_id", "kyoku_seq", "player_id"])
    .agg(pl.col("tile").alias("genbutsu_tiles"))
)
# action_records と JOIN して「現物牌を何枚持っていたか」などを分析できる
df.join(genbutsu, on=["game_id", "kyoku_seq"], how="left")

# dahai_records を使った分析
df_dahai = pl.read_parquet("dahai_records.parquet")

# 5. 捨て牌が鳴かれた割合（牌種別）
df_dahai.group_by("pai") \
  .agg(pl.col("outcome_tile_was_called").mean().alias("call_rate")) \
  .sort("call_rate", descending=True)

# 6. リーチ宣言打牌の手牌構成（テンパイ形の分析）
df_dahai.filter(pl.col("is_riichi_discard")) \
  .select(["actor", "tehai_before", "pai", "remaining"])

# 7. ダブルロン局の抽出
df.filter(pl.col("is_double_ron")) \
  .select(["game_id", "kyoku_seq", "actor", "target", "outcome_hora_winners"])
```

---

## 実装時に必要な State 変更

### 小規模な追加のみ

| 変更先       | 内容                                                   | 理由                                                                      |
| ------------ | ------------------------------------------------------ | ------------------------------------------------------------------------- |
| `KawaState`  | `_naki_calls: list[list[tuple[int, int, str]]]` を追加 | `kawa_records.was_called` / `called_by` / `call_type` の追跡              |
| `KawaState`  | `_riichi_called` を `riichi_called` プロパティとして公開 | `kawa_records.is_riichi_discard` / `dahai_records.is_riichi_discard` の判定 |
| `KyokuState` | `kan_count: int` を追加                                | `kyoku_summary_records.num_kans` の集計                                   |

既存の `GameState`・`process_game()` の設計変更は不要。

---

## 実装優先順位

| 優先度 | 対象                         | 理由                                                            |
| ------ | ---------------------------- | --------------------------------------------------------------- |
| 1      | `action_records`             | 全アクションを網羅する汎用スキーマ。最も広い分析をカバー        |
| 2      | `kawa_records`               | `action_records` と同じループで生成可能。危険度・現物分析に必須 |
| 3      | `dahai_records`              | 最頻かつ分析価値が高い。`action_records` のループを流用できる   |
| 4      | `kyoku_summary_records` 拡張 | 既存出力への加算。影響範囲が小さい                              |

---

## TODO: 次のステップ

イベント粒度レコードの実装は完了した。次のフェーズでやること。

### 1. 実データ（.mjson.gz）での動作確認

- 天鳳または雀魂の実際のログファイルを用意する
- `parse_mjson_gz()` → `process_game()` → `game_to_action_records()` のパイプラインをエンドツーエンドで実行する
- クラッシュしないこと・フィールドが正しく埋まることを目視確認する
- 複数ゲーム（最低10対局）で実行して異常な値がないか確認する
- `kawa_records` の `was_called` が実データで正しく記録されるか確認する

### 2. Parquet への書き出しパイプライン

- `game_to_action_records()` / `game_to_kawa_records()` / `game_to_dahai_records()` の出力を Polars DataFrame 経由で Parquet に保存するスクリプトを書く
- 複数ゲームを一括処理して1つの Parquet ファイルに積み上げる方法を確立する（`pl.concat` or Parquet の append）
- ファイル名・ディレクトリ構成を決める（例: `data/action_records.parquet`, `data/kawa_records.parquet`）
- `game_id` の命名規則を決める（例: ファイル名のステム + ハッシュ、または天鳳の対局ID）

### 3. DuckDB 連携の確認

- DuckDB から Parquet を直接クエリできることを確認する
- `doc/event-records-design.md` の利用例クエリが実際に動くことを検証する
- kawa_records との JOIN クエリ（現物牌分析）が正しい結果を返すことを確認する

### 4. ゲームメタデータテーブルの設計と実装

- `games_metadata.parquet` を定義する（プレイヤー名・ゲームルール・対局日時・ソース等）
- 複数ゲーム横断の分析で `game_id` を JOIN キーとして使えるようにする

---

## 既知の制限・将来の拡張

| 項目            | 現状                                    | 将来の拡張                                                                                                                |
| --------------- | --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| 役情報          | MJAI フォーマットに含まれないため未対応 | riichienv 連携で `outcome_hora_yaku` / `outcome_hora_han` / `outcome_hora_fu` を追加（`../../doc/yaku-recalculation.md`） |
| `junme` の精度  | 「親打牌回数」であり厳密な巡目でない    | 必要であれば `junme_all`（全員打牌ベース）を別フィールドとして追加                                                        |
| ML 向け手牌表現 | 文字列リストのみ                        | 37次元カウントベクタ（`actor_tehai_counts` struct）を副産物として追加予定                                                 |
