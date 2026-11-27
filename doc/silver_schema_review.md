# TsumoLake Silver 層スキーマレビュー

> **このレビューは2026-08-17時点のもの。** 当時のパスは `pipeline/silver_schema.py` / `pipeline/bronze_to_silver.py` だったが、その後パイプラインは Dagster ベース（`pipeline/dagster_pipeline/`）に移行した。`pipeline/bronze_to_silver.py` は現存しない。提案の多くはその後実際に実装された（riichi_junme、hora_hand/wait_tiles/wait_type、`outcome_hora_yaku` の nullable 修正、ActionSchema 追加など）。各項目に実装状況（✅実装済み／❌未実装）を付記した。現状の正本は `pipeline/dagster_pipeline/silver_schema.py` と `doc/data-lake.md`。

**レビュー対象（当時）**: `pipeline/silver_schema.py`（GamesSchema / KyokuSchema / HoraSchema） → 現在は `pipeline/dagster_pipeline/silver_schema.py`
**参照（当時）**: `pipeline/to_records.py`, `pipeline/bronze_to_silver.py`, `analysis/BRIEFING.md` → 現在は `pipeline/dagster_pipeline/to_records.py`, `pipeline/dagster_pipeline/assets.py`

---

## 0. サマリー

| 観点 | 現状（当時） | 評価 | 実装状況（現在） |
|---|---|---|---|
| GamesSchema | 1ゲーム1行、メタ情報中心 | 概ね妥当。段位/R/卓情報が欠落 | ❌未実装（`player_dans`/`player_ratings`/`lobby`/`game_type`/`uma`はどれも追加されていない） |
| KyokuSchema | 1局1行、局サマリー | 二者和了時の情報欠損。リーチ順目が per-player でない（BRIEFING の要件未達） | `riichi_junme`は✅実装済み。ダブロン対応のlist化・`outcome_`prefix統一・`hora_deal_in_player`・`first_hora_junme`は❌未実装 |
| HoraSchema | 1和了1行、役計算付き | 充実。`outcome_hora_yaku` の nullability 不整合のみ | `outcome_hora_yaku`のnullable修正・`hora_hand`/`wait_tiles`/`wait_type`は✅実装済み。`fuuro_count`/`fuuro_types`/`hora_junme`/`is_riichi_hora`/`is_ipatsu`/`dora_count`/`ura_dora_count`/`aka_count`は❌未実装 |
| Dahai テーブル | `to_records.py` に実装済みだが Silver 未定義 | **要追加**。BRIEFING のリーチ分析の中核 | ❌未実装（`game_to_dahai_records()`は`to_records.py`に関数として存在するが、Dagsterの`@asset`としてSilverに昇格していない） |
| Action テーブル | 同上 | **要追加**。逐次アクション分析の中核。サイズ大 | ✅実装済み（`actions`アセット。ただし`year=.../month=...`のdailyパーティションで、本レビューが提案していたmonthlyパーティションとは異なる） |
| Kawa テーブル | 同上 | dahai と機能重複。**Silver には不要**（dahai で代替可能） | 推奨通り✅未追加（`KawaSchema`は存在しない。関数`game_to_kawa_records()`はあるがSilver化していない） |
| パーティション | `source={source}/year={year}` | 大テーブルには月パーティション推奨 | `games`/`kyoku`/`hora`は✅monthlyパーティション化済み。`actions`はdailyパーティション（4.3節参照） |

---

## 1. 既存3テーブルの妥当性

### 1.1 GamesSchema

```python
class GamesSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)  # YYYYMMDD
    year: int = pa.Field(nullable=False)
    player_names: pl.List(pl.String) = pa.Field(nullable=False)
    final_scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    final_ranks: pl.List(pl.Int64) = pa.Field(nullable=False)
    num_kyoku: int = pa.Field(ge=0, nullable=False)
    room_id: str = pa.Field(nullable=True)
    aka_flag: bool = pa.Field(nullable=False)
```

**妥当な点**:
- `game_id` が主キーとして機能（`GAMES_KEY = ["game_id"]`）
- `player_names` / `final_scores` / `final_ranks` を list で持つ設計は games が次元表として使いやすい
- `room_id` を nullable にしているのは天鳳形式以外の game_id に配慮した良設計

**改善点**（❌すべて未実装。現在の`GamesSchema`は本レビュー当時と同じ10フィールドのまま）:

| 項目 | 現状 | 提案 | 備考 | 実装状況 |
|---|---|---|---|---|
| `game_date` 型 | `str` (YYYYMMDD) | `pl.Date` | Polars の日付フィルタが使える。文字列のままでも Hive partition で year を切っているので実害は小さいが、Date 型推奨 | ❌未実装（現在も`str`） |
| 段位/R情報 | なし | `player_dans: list[str]`, `player_ratings: list[int]` | **要実装**。`GameResult` 側に段位情報があるか要確認。鳳凰卓分析で R 帯別の母数比較に必須 | ❌未実装 |
| 卓種別 | なし | `lobby: str` (例: "houou") | room_id から派生可能だが、ファクトとして持つ方がクエリが楽 | ❌未実装 |
| 対局長 | なし | `game_type: str` ("hanchan" / "tonpuu") | `--hanchan` 固定運用なら省略可だが、将来の三麻・東風で拡張性が必要 | ❌未実装 |
| uma/rank point ルール | なし | `uma: list[int]` | 順位点。`final_scores` だけだと着順の重みが不明 | ❌未実装 |

**nullability**: `room_id` の nullable は妥当。それ以外は原則非 null で正しい。

---

### 1.2 KyokuSchema

```python
class KyokuSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    scores_before: pl.List(pl.Int64) = pa.Field(nullable=False)
    scores_after: pl.List(pl.Int64) = pa.Field(nullable=False)
    is_hora: bool = pa.Field(nullable=False)
    is_ryukyoku: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    junme_final: int = pa.Field(ge=0, nullable=False)
    num_riichi_players: int = pa.Field(ge=0, le=4, nullable=False)
    riichi_player_ids: pl.List(pl.Int64) = pa.Field(nullable=False)
    num_kans: int = pa.Field(ge=0, nullable=False)
    total_discards: int = pa.Field(ge=0, nullable=False)
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    hora_tile: str = pa.Field(nullable=True)
    hora_is_ron: bool = pa.Field(nullable=True)
    hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    ura_dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
```

**妥当な点**:
- `KYOKU_KEY = ["game_id", "bakaze", "kyoku", "honba"]` で一意性を保証。`bakaze` を含めないと E1/S1/W1 衝突する点は正しく処理済み
- `scores_before` / `scores_after` / `deltas` の3点セットは局次元分析の基本
- `dora_markers` / `ura_dora_markers` を list で持つ設計は正しい

**重大な問題点**（①③④は❌未実装、②は✅実装済み）:

#### ① 二者和了（ダブロン）時の情報欠損 — ❌未実装

`hora_tile`, `hora_is_ron` は `hora_list[0]` のみ参照（`to_records.py:37-38`）。ダブロン時に2人目の和了牌・ロン/ツモが失われる。

```python
# 現状
hora_tile = kyoku.hora_list[0].hora_tile        # 1人目のみ
hora_is_ron = kyoku.hora_list[0].is_ron
hora_winners = [h.actor for h in kyoku.hora_list]  # これは全員
```

**提案**: `hora_tile` / `hora_is_ron` は `hora_winners` と同様に list 化、または kyoku テーブルから削除して hora テーブルに集約。

```python
hora_tiles: pl.List(pl.String) = pa.Field(nullable=False)      # 全和了者の和了牌
hora_is_ron_list: pl.List(pl.Bool) = pa.Field(nullable=False)  # 全和了者のロン/ツモ
hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
```

#### ② リーチ順目が per-player でない（BRIEFING の要件未達） — ✅実装済み（`riichi_junme: pl.List(pl.Int64)` が追加されている）

`BRIEFING.md:19-23` で「順目×待ち分析」に Silver が使えないと明記されている主因。

現状: `num_riichi_players`, `riichi_player_ids` のみ。**誰が何順目でリーチしたか**が取れない。

**提案**: `riichi_junme: list[int]`（player_id 順、リーチ無しは -1 または null を list 内に混在）を追加。

```python
riichi_junme: pl.List(pl.Int64) = pa.Field(nullable=False)
# 例: [3, -1, 7, -1] → 0番が3順目、2番が7順目でリーチ、1番/3番は無し
```

`to_records.py` 側は **要実装**（`KyokuResult` に `riichi_junme` があれば良いが、無ければ `game_to_kyoku_records` 内で events を走査して算出）。

#### ③ 放銃者が kyoku に無い — ❌未実装

`hora_winners` はあるが `target`（放銃者）がない。hora テーブルには `target` があるので、kyoku 単体でも「ダブロン時の放銃者」を取れると便利。

**提案**: `hora_deal_in_player: int | None`（自摸和の場合 null、ダブロン時も単一の放銃者）を追加。**要実装**。

#### ④ `outcome_*` 命名の不整合 — ❌未実装（`KyokuSchema`の`hora_tile`/`hora_is_ron`/`hora_winners`は現在もprefixなし）

HoraSchema は `outcome_hora_han` 等の `outcome_` prefix があるが、KyokuSchema には `hora_tile` 等に prefix がない。局アウトカムと局中イベント情報が混在している。

**提案**: アウトカム系は `outcome_` prefix に統一。
- `hora_tile` → `outcome_hora_tile`
- `hora_is_ron` → `outcome_hora_is_ron`
- `hora_winners` → `outcome_hora_winners`

#### ⑤ その他の追加候補 — ❌すべて未実装

| フィールド | 用途 | 実装状況 |
|---|---|---|
| `riichi_declared: list[bool]` | per-player リーチ有無（riichi_player_ids から導出可能だが bool list の方がクエリしやすい） | ❌未実装 |
| `num_kan: list[int]` | per-player 暗槓/加槓数（num_kans は局合計） | ❌未実装 |
| `first_hora_junme: int \| None` | 最初の和了があった順目 | ❌未実装 |

---

### 1.3 HoraSchema

```python
class HoraSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    actor: int = pa.Field(ge=0, le=3, nullable=False)
    target: int = pa.Field(ge=0, le=3, nullable=True)
    is_ron: bool = pa.Field(nullable=False)
    hora_tile: str = pa.Field(nullable=True)
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    ura_dora: pl.List(pl.String) = pa.Field(nullable=False)
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=True)
    outcome_hora_points: int = pa.Field(nullable=True)
    outcome_hora_verified: bool = pa.Field(nullable=False)
```

**妥当な点**:
- `HORA_KEY = ["game_id", "bakaze", "kyoku", "honba", "actor"]` で一意。ダブロン時も actor が異なるので衝突しない
- `target` を nullable にして自摸和（actor == target 扱いだが null で表現）を処理している設計は clean
- `outcome_hora_verified` で役計算の検証状態を明示しているのは運用上重要

**問題点**:

#### ① `outcome_hora_yaku` の nullability 不整合 — ✅実装済み（`nullable=False`に修正されている）

`to_records.py:85` で `outcome_hora_yaku: list[str] = []`（空リスト）で初期化されているが、スキーマでは `nullable=True`。実装上は常に list で、null になるパスがない。

**提案**: `nullable=False` に統一。空リスト = 計算失敗/未実装、と意味づける。

```python
outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)  # 空リスト可
```

#### ② 和了者の手牌・待ち情報がない — 部分的に✅実装済み（`hora_hand`/`wait_tiles`/`wait_type`は追加された。`fuuro_types`/`fuuro_count`は❌未追加）

`BRIEFING.md` の「順目×待ち分析」には、和了時の手牌（13枚+和了牌）と待ち形が必要。hora テーブルにはない。

**提案**: 以下を追加。**要実装**（`game_to_hora_records` 内で GameState から取得）。

```python
hora_hand: pl.List(pl.String) = pa.Field(nullable=False)       # 和了時の手牌（和了牌含む14枚、副露考慮で13以下もあり）
fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)    # 和了者の副露種別リスト
fuuro_count: int = pa.Field(ge=0, nullable=False)             # 和了者の副露数
# 待ち形（machis）は派生可能だが、計算コストが高いので事前計算推奨
wait_tiles: pl.List(pl.String) = pa.Field(nullable=False)     # 待ち牌（和了牌を含む）
wait_type: str = pa.Field(nullable=True)                       # "両面" / "嵌張" / "辺張" / "単騎" / "シャンポン" / "ノベタン" / "多面待ち" / "複合待ち" / "国士" / "七対子"
```

`/tmp/wait_core.py` が既にテスト済み（BRIEFING.md:46-53）なので、これを pipeline に組み込めば `wait_type` は実装可能。

#### ③ 和了順目がない — ❌未実装

順目別の和了分布分析に必要。

**提案**:
```python
hora_junme: int = pa.Field(ge=0, nullable=False)  # 要実装
```

#### ④ リーチ和了（ツモアガリ/ロン）フラグがない — ❌未実装

`actor` がリーチ者だったかどうかを hora 単体では判定できない（kyoku の `riichi_player_ids` と join 必要）。

**提案**:
```python
is_riichi_hora: bool = pa.Field(nullable=False)  # actor がリーチ中だったか。要実装
is_ipatsu: bool = pa.Field(nullable=False)      # 一発フラグ。要実装
```

#### ⑤ `dora_count` 系がない — ❌未実装

`ura_dora`（裏ドラ表示牌）はあるが、実際のドラ数・裏ドラ数・赤ドラ数がない。

**提案**:
```python
dora_count: int = pa.Field(ge=0, nullable=False)       # 表ドラ数（赤含む）。要実装
ura_dora_count: int = pa.Field(ge=0, nullable=False)    # 裏ドラ数。要実装
aka_count: int = pa.Field(ge=0, nullable=False)         # 赤五の枚数。要実装
```

---

## 2. 追加すべきテーブルの提案

### 2.1 提案サマリー

| テーブル | 粒度 | サイズ感 | Silver 追加 | 理由 |
|---|---|---|---|---|
| **DahaiSchema** | 1打牌1行 | 中（games×40打牌/局×8局 ≒ games×320） | **追加** | BRIEFING のリーチ分析の中核。tehai_before/after で待ち算出可能 |
| **ActionSchema** | 1アクション1行 | 大（games×~500イベント） | **追加** | 逐次分析の中核。reach/chi/pon/kan 全部入り |
| KawaSchema | 1捨て牌1行 | 中（dahai と同等） | **不要** | dahai と機能重複。dahai の方が情報豊富なので kawa は Silver から外す |

### 2.2 DahaiSchema（推奨: Silver 追加） — ❌未実装（`pipeline/dagster_pipeline/silver_schema.py`に`DahaiSchema`は存在せず、`assets.py`にも`dahai`アセットはない。`game_to_dahai_records()`は`to_records.py`に関数として存在するのみ）

`game_to_dahai_records` の出力を Silver に昇格。BRIEFING のリーチ後放銃確率分析の中核テーブル。

**ユースケース**:
- リーチ宣言打牌の `tehai_after`（13枚）から待ち形を算出
- `is_riichi_discard` でリーチ宣言を特定
- `outcome_tile_was_called` / `outcome_tile_called_by` で放銃/鳴かれを判定
- `score_actor` / `score_max_opponent` で点差を考慮した打牌選択分析

**サイズ見積もり**: 12,188ゲーム × 約320打牌 ≒ 390万行/月。Parquet zstd で数百MB。Hive partition で十分捌ける。

```python
class DahaiSchema(pa.DataFrameModel):
    # 識別子
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)        # 局連番（0始まり、游戏中の一意）
    # 局メタ（join せずに済むよう非正規化）
    bakaze: str = pa.Field(nullable=False)                 # 要実装
    kyoku: int = pa.Field(ge=1, nullable=False)            # 要実装
    honba: int = pa.Field(ge=0, nullable=False)            # 要実装
    oya: int = pa.Field(ge=0, le=3, nullable=False)        # 要実装
    # 打牌識別
    actor: int = pa.Field(ge=0, le=3, nullable=False)
    discard_seq: int = pa.Field(ge=0, nullable=False)      # 同局同actor内の打牌連番。要実装
    # 打牌内容
    pai: str = pa.Field(nullable=False)
    tsumogiri: bool = pa.Field(nullable=False)
    tsumo_tile: str = pa.Field(nullable=True)              # ツモ牌（鳴き直後の打牌は null）
    # 手牌スナップショット
    tehai_before: pl.List(pl.String) = pa.Field(nullable=False)  # ツモ牌込み14枚（sort済み）
    tehai_after: pl.List(pl.String) = pa.Field(nullable=False)   # 打牌後13枚（sort済み）
    fuuro_count: int = pa.Field(ge=0, nullable=False)            # 要実装
    fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)   # 要実装
    # 局状態
    junme: int = pa.Field(ge=0, nullable=False)            # 要実装。親の打牌で+1
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)  # 要実装。この打牌時点の表ドラ表示牌
    dora_count_in_hand: int = pa.Field(ge=0, nullable=False)     # 要実装
    scores: pl.List(pl.Int64) = pa.Field(nullable=False)         # 要実装。この打牌時点の4人スコア
    score_actor: int = pa.Field(nullable=False)
    score_max_opponent: int = pa.Field(nullable=False)
    kawa_lengths: pl.List(pl.Int64) = pa.Field(nullable=False)   # 4人各の捨て牌長
    # リーチ
    is_riichi_discard: bool = pa.Field(nullable=False)      # リーチ宣言打牌か
    actor_in_riichi: bool = pa.Field(nullable=False)        # actor が既にリーチ中か。要実装
    # アウトカム（end_kyoku でパッチ）
    outcome_tile_was_called: bool = pa.Field(nullable=False)   # この打牌が鳴かれたか
    outcome_tile_called_by: int = pa.Field(ge=0, le=3, nullable=True)  # 鳴いた player_id
    outcome_call_type: str = pa.Field(nullable=True)           # "chi"/"pon"/"daiminkan"。要実装
    outcome_is_hora: bool = pa.Field(nullable=False)           # この局が和了に至ったか。要実装
    outcome_deal_in_player: int = pa.Field(ge=0, le=3, nullable=True)  # 放銃者。要実装

    class Config:
        coerce = True
```

**主キー**: `["game_id", "kyoku_seq", "actor", "discard_seq"]`

**注意**: `to_records.py` の `game_to_dahai_records` には `bakaze/kyoku/honba/oya/junme/dora_markers/scores/fuuro_*` 等が未出力。これらは `game_to_action_records` のロジックを参考に **要実装**。

### 2.3 ActionSchema（推奨: Silver 追加） — ✅実装済み（`pipeline/dagster_pipeline/assets.py`の`actions`アセット。ただしdailyパーティションで、以下の提案のmonthlyパーティションとは異なる。詳細フィールドは概ねこの提案通りに実装されている）

`game_to_action_records` の出力を Silver に昇格。最も情報密度が高いがサイズも最大。

**ユースケース**:
- 鳴き（chi/pon/kan）のタイミング分析
- リーチ宣言の前後コンテキスト分析
- アクション列の逐次モデリング（強化学習的アプローチ）
- 全アウトカム付与済みなので、局単位の勝敗要因分析

**サイズ見積もり**: 12,188ゲーム × 約500イベント ≒ 600万行/月。Parquet zstd で 1-2GB。月パーティション推奨。

```python
class ActionSchema(pa.DataFrameModel):
    # 識別子
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    event_seq: int = pa.Field(ge=0, nullable=False)        # 局内イベント連番
    # 局メタ
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    junme: int = pa.Field(ge=0, nullable=False)
    # アクション
    action_type: str = pa.Field(nullable=False)
    # "tsumo"/"dahai"/"chi"/"pon"/"daiminkan"/"ankan"/"kakan"/"reach"/"reach_accepted"/"hora"/"ryukyoku"
    actor: int = pa.Field(ge=0, le=3, nullable=True)       # ryukyoku 等は null
    target: int = pa.Field(ge=0, le=3, nullable=True)
    pai: str = pa.Field(nullable=True)
    tsumogiri: bool = pa.Field(nullable=True)
    consumed: pl.List(pl.String) = pa.Field(nullable=True)  # 鳴きの取り牌
    is_double_ron: bool = pa.Field(nullable=False)
    # 状態スナップショット
    scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    remaining: int = pa.Field(ge=0, nullable=False)        # 山残り
    is_haitei_hotei: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    dora_count_in_hand: int = pa.Field(ge=0, nullable=False)
    actor_tehai: pl.List(pl.String) = pa.Field(nullable=False)
    actor_fuuro_count: int = pa.Field(ge=0, nullable=False)
    actor_fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)
    all_kawa_lengths: pl.List(pl.Int64) = pa.Field(nullable=False)
    actor_riichi_index: int = pa.Field(ge=0, nullable=True)  # actor のリーチ宣言 discard_seq
    riichi_bitmask: int = pa.Field(ge=0, le=15, nullable=False)  # 4ビットマスク
    ipatsu_bitmask: int = pa.Field(ge=0, le=15, nullable=False)
    actor_in_riichi: bool = pa.Field(nullable=False)
    actor_wind: str = pa.Field(nullable=True)
    is_chankan_rinshan: bool = pa.Field(nullable=False)
    is_tenchiho_actor: bool = pa.Field(nullable=True)
    # アウトカム
    outcome_is_hora: bool = pa.Field(nullable=False)
    outcome_hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_delta_actor: int = pa.Field(nullable=True)
    # 役計算（action_type == "hora" のみ）
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)
    outcome_hora_points: int = pa.Field(nullable=True)
    outcome_hora_verified: bool = pa.Field(nullable=False)

    class Config:
        coerce = True
```

**主キー**: `["game_id", "kyoku_seq", "event_seq"]`

**注意**: `to_records.py` の `game_to_action_records` は既にほぼ全フィールド実装済み。スキーマ定義だけで Silver 昇格可能。

### 2.4 KawaSchema（非推奨: Silver には追加しない） — ✅推奨通り未実装（`KawaSchema`は現在も存在しない。`game_to_kawa_records()`は関数としてのみ存在）

`game_to_kawa_records` の出力。捨て牌河専用テーブル。

**Silver に追加しない理由**:
- `DahaiSchema` と粒度が同一（1捨て牌1行）で情報が部分集合
- `kawa` の `tile` / `tsumogiri` / `is_riichi_discard` / `was_called` / `called_by` / `call_type` は全て `dahai` に含まれる（`call_type` は dahai で **要実装** だが追加コスト小）
- 同じデータを2テーブルで持つとストレージ・更新コストが倍増
- 捨て牌河だけを取りたいユースケースは `dahai` を `actor, kyoku_seq, discard_seq` でソートすれば再現可能

**代替案**: `dahai` テーブルからビューを定義するか、分析ノートブック側でカラム選択すれば十分。

```python
# Silver には定義しない。必要なら dahai から派生:
# df_dahai.select(["game_id", "kyoku_seq", "actor", "discard_seq",
#                   "pai", "tsumogiri", "is_riichi_discard",
#                   "outcome_tile_was_called", "outcome_tile_called_by", "outcome_call_type"])
```

---

## 3. 既存テーブルへの追加フィールド提案（まとめ）

### GamesSchema
| フィールド | 型 | nullable | 実装状況（当時） | 実装状況（現在） |
|---|---|---|---|---|
| `player_dans` | `list[str]` | False | 要実装（GameResult 拡張が必要） | ❌未実装 |
| `player_ratings` | `list[int]` | False | 要実装（同上） | ❌未実装 |
| `lobby` | `str` | False | 要実装（room_id から派生） | ❌未実装 |
| `game_type` | `str` | False | 要実装（"hanchan" 固定なら省略可） | ❌未実装 |
| `uma` | `list[int]` | False | 要実装 | ❌未実装 |

### KyokuSchema
| フィールド | 型 | nullable | 実装状況（当時） | 実装状況（現在） |
|---|---|---|---|---|
| `riichi_junme` | `list[int]` | False | **要実装**（BRIEFING 要件） | ✅実装済み |
| `hora_tiles` | `list[str]` | False | 要実装（ダブロン対応。既存 `hora_tile` は削除） | ❌未実装（`hora_tile`は単数のまま残っている） |
| `hora_is_ron_list` | `list[bool]` | False | 要実装（同上） | ❌未実装（`hora_is_ron`は単数のまま） |
| `hora_deal_in_player` | `int \| None` | True | 要実装 | ❌未実装 |
| `first_hora_junme` | `int \| None` | True | 要実装 | ❌未実装 |

### HoraSchema
| フィールド | 型 | nullable | 実装状況（当時） | 実装状況（現在） |
|---|---|---|---|---|
| `hora_hand` | `list[str]` | False | **要実装**（BRIEFING 要件） | ✅実装済み |
| `fuuro_count` | `int` | False | 要実装 | ❌未実装 |
| `fuuro_types` | `list[str]` | False | 要実装 | ❌未実装 |
| `wait_tiles` | `list[str]` | False | 要実装（`/tmp/wait_core.py` 活用） | ✅実装済み |
| `wait_type` | `str` | True | 要実装（同上） | ✅実装済み |
| `hora_junme` | `int` | False | 要実装 | ❌未実装 |
| `is_riichi_hora` | `bool` | False | 要実装 | ❌未実装 |
| `is_ipatsu` | `bool` | False | 要実装 | ❌未実装 |
| `dora_count` | `int` | False | 要実装 | ❌未実装 |
| `ura_dora_count` | `int` | False | 要実装 | ❌未実装 |
| `aka_count` | `int` | False | 要実装 | ❌未実装 |
| `outcome_hora_yaku` | `list[str]` | False（修正） | 既存（nullable を False に変更のみ） | ✅実装済み |

---

## 4. パーティション設計

### 4.1 現状

```
lake/silver/{table}/source={source}/year={year}/data.parquet
```

- Hive パーティション: `source` × `year`
- 1パーティション1ファイル（`data.parquet`）

### 4.2 問題点

| 観点 | 問題 |
|---|---|
| ファイルサイズ | games/kyoku/hora は月次12Kゲームでも数十MBで問題ない。**dahai/action は月次で 1-2GB** に達し、1ファイルだとクエリの並列度が下がる |
| パーティション粒度 | year のみ。action テーブルで年跨ぎクエリを走らせると全ファイルスキャンになる |
| 追記コスト | `_write_parquet` が既存ファイルを read→concat→write するので、大ファイルになるほど追記が遅い |

### 4.3 提案

#### テーブル別のパーティション戦略

| テーブル | パーティション（提案） | 理由 | 実装状況（現在） |
|---|---|---|---|
| games | `source={source}/year={year}`（現状維持） | 1ゲーム1行、サイズ小。変更不要 | ✅ `source={source}/year={year}/month={month}` のmonthlyパーティションで実装（提案より細かい） |
| kyoku | `source={source}/year={year}`（現状維持） | 1ゲーム約8行、サイズ小。変更不要 | ✅ 同上、monthlyパーティションで実装 |
| hora | `source={source}/year={year}`（現状維持） | 1ゲーム約1-2行、サイズ小。変更不要 | ✅ 同上、monthlyパーティションで実装 |
| **dahai** | `source={source}/year={year}/month={month}` | 月次 1-2GB を分割。1パーティション数百MB | ❌テーブル自体が未実装（2.2節参照） |
| **action** | `source={source}/year={year}/month={month}` | 月次 1-2GB を分割。同上 | ⚠️実装はmonthlyではなく**daily**パーティション（`pipeline/dagster_pipeline/partitions.py`の`daily_partitions`）。提案と異なる粒度で実装された |

#### ファイル分割

dahai/action はパーティション内で複数ファイルに分割し、並列読み込みを有効化:

```
lake/silver/dahai/source=tenhou/year=2026/month=01/
  ├─ part-00000.parquet
  ├─ part-00001.parquet
  └─ ...
```

Polars / PyArrow はディレクトリ単位で glob 読み込み可能。`_write_parquet` の `row_group_size=100_000` は現状維持で良いが、ファイル分割（`max_rows_per_file` 等）を追加。

#### 追記方式の見直し — ✅別の形で解決済み

`_write_parquet`（read→concat→unique→write）自体は`bronze_to_silver.py`と共に廃止された。現在の`ParquetIOManager`（`pipeline/dagster_pipeline/io_managers.py`）は、この提案の`_append_parquet`案とは異なる方式で同じ問題を解決している: パーティションキーごとに1ファイル（`{partition_key}.parquet`）を持ち、そのファイルを**単純に上書き**する。既存ファイルの読み込み・concatは行わないため、大ファイルほど追記が遅くなる問題もread-concat-writeのlost updateも構造的に発生しない。詳細は`doc/data-lake.md`の該当節を参照。

#### 月パーティション導入時の注意 — ✅実装済み（`games`/`kyoku`/`hora`はmonthly、`actions`はdaily。`bronze_to_silver.py`は存在しない）

当時の提案（`bronze_to_silver.py`のパス文字列を書き換える）はそのままでは当てはまらない。現在は`pipeline/dagster_pipeline/partitions.py`で`monthly_partitions`/`daily_partitions`を定義し、`month`列もスキーマに値として持たせている（`KyokuSchema.month`等）。

---

## 5. 最終スキーマ案（統合版）

> **この統合案のうち実際に実装されたのは、1〜3節で個別に注記した項目（`KyokuSchema.riichi_junme`、`HoraSchema.hora_hand`/`wait_tiles`/`wait_type`/`outcome_hora_yaku`のnullable修正、`ActionSchema`本体）のみ。** `game_date`の`pl.Date`化、`GamesSchema`の段位/R/卓情報、`KyokuSchema`の`outcome_`prefix統一とダブロンlist化、`HoraSchema`の`fuuro_*`/`dora_count`系、`DahaiSchema`は以下のコード案のまま未実装。現在の実際のスキーマは`pipeline/dagster_pipeline/silver_schema.py`を参照。

```python
from __future__ import annotations

import pandera.polars as pa
import polars as pl


class GamesSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: pl.Date = pa.Field(nullable=False)            # YYYYMMDD → Date 型
    year: int = pa.Field(nullable=False)
    player_names: pl.List(pl.String) = pa.Field(nullable=False)
    player_dans: pl.List(pl.String) = pa.Field(nullable=False)       # 要実装
    player_ratings: pl.List(pl.Int64) = pa.Field(nullable=False)    # 要実装
    final_scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    final_ranks: pl.List(pl.Int64) = pa.Field(nullable=False)
    num_kyoku: int = pa.Field(ge=0, nullable=False)
    room_id: str = pa.Field(nullable=True)
    lobby: str = pa.Field(nullable=False)                    # 要実装
    game_type: str = pa.Field(nullable=False)                # 要実装
    uma: pl.List(pl.Int64) = pa.Field(nullable=False)        # 要実装
    aka_flag: bool = pa.Field(nullable=False)

    class Config:
        coerce = True


class KyokuSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: pl.Date = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    scores_before: pl.List(pl.Int64) = pa.Field(nullable=False)
    scores_after: pl.List(pl.Int64) = pa.Field(nullable=False)
    is_hora: bool = pa.Field(nullable=False)
    is_ryukyoku: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    junme_final: int = pa.Field(ge=0, nullable=False)
    num_riichi_players: int = pa.Field(ge=0, le=4, nullable=False)
    riichi_player_ids: pl.List(pl.Int64) = pa.Field(nullable=False)
    riichi_junme: pl.List(pl.Int64) = pa.Field(nullable=False)        # 要実装
    num_kans: int = pa.Field(ge=0, nullable=False)
    total_discards: int = pa.Field(ge=0, nullable=False)
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    # outcome_* に prefix 統一
    outcome_hora_tiles: pl.List(pl.String) = pa.Field(nullable=False)       # 要実装（ダブロン対応）
    outcome_hora_is_ron_list: pl.List(pl.Bool) = pa.Field(nullable=False)  # 要実装
    outcome_hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_hora_deal_in_player: int = pa.Field(ge=0, le=3, nullable=True)  # 要実装
    outcome_first_hora_junme: int = pa.Field(ge=0, nullable=True)           # 要実装
    ura_dora_markers: pl.List(pl.String) = pa.Field(nullable=False)

    class Config:
        coerce = True


class HoraSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: pl.Date = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    hora_junme: int = pa.Field(ge=0, nullable=False)         # 要実装
    actor: int = pa.Field(ge=0, le=3, nullable=False)
    target: int = pa.Field(ge=0, le=3, nullable=True)
    is_ron: bool = pa.Field(nullable=False)
    is_riichi_hora: bool = pa.Field(nullable=False)           # 要実装
    is_ipatsu: bool = pa.Field(nullable=False)               # 要実装
    hora_tile: str = pa.Field(nullable=True)
    hora_hand: pl.List(pl.String) = pa.Field(nullable=False)         # 要実装
    fuuro_count: int = pa.Field(ge=0, nullable=False)                # 要実装
    fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)       # 要実装
    wait_tiles: pl.List(pl.String) = pa.Field(nullable=False)        # 要実装
    wait_type: str = pa.Field(nullable=True)                          # 要実装
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    ura_dora: pl.List(pl.String) = pa.Field(nullable=False)
    dora_count: int = pa.Field(ge=0, nullable=False)         # 要実装
    ura_dora_count: int = pa.Field(ge=0, nullable=False)     # 要実装
    aka_count: int = pa.Field(ge=0, nullable=False)          # 要実装
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)  # nullable=False に修正
    outcome_hora_points: int = pa.Field(nullable=True)
    outcome_hora_verified: bool = pa.Field(nullable=False)

    class Config:
        coerce = True


class DahaiSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: pl.Date = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)       # 要実装（partition 列）
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)                   # 要実装
    kyoku: int = pa.Field(ge=1, nullable=False)              # 要実装
    honba: int = pa.Field(ge=0, nullable=False)              # 要実装
    oya: int = pa.Field(ge=0, le=3, nullable=False)          # 要実装
    actor: int = pa.Field(ge=0, le=3, nullable=False)
    discard_seq: int = pa.Field(ge=0, nullable=False)        # 要実装
    junme: int = pa.Field(ge=0, nullable=False)              # 要実装
    pai: str = pa.Field(nullable=False)
    tsumogiri: bool = pa.Field(nullable=False)
    tsumo_tile: str = pa.Field(nullable=True)
    tehai_before: pl.List(pl.String) = pa.Field(nullable=False)
    tehai_after: pl.List(pl.String) = pa.Field(nullable=False)
    fuuro_count: int = pa.Field(ge=0, nullable=False)        # 要実装
    fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)  # 要実装
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)  # 要実装
    dora_count_in_hand: int = pa.Field(ge=0, nullable=False)     # 要実装
    scores: pl.List(pl.Int64) = pa.Field(nullable=False)         # 要実装
    score_actor: int = pa.Field(nullable=False)
    score_max_opponent: int = pa.Field(nullable=False)
    kawa_lengths: pl.List(pl.Int64) = pa.Field(nullable=False)
    is_riichi_discard: bool = pa.Field(nullable=False)
    actor_in_riichi: bool = pa.Field(nullable=False)              # 要実装
    outcome_tile_was_called: bool = pa.Field(nullable=False)
    outcome_tile_called_by: int = pa.Field(ge=0, le=3, nullable=True)
    outcome_call_type: str = pa.Field(nullable=True)             # 要実装
    outcome_is_hora: bool = pa.Field(nullable=False)             # 要実装
    outcome_deal_in_player: int = pa.Field(ge=0, le=3, nullable=True)  # 要実装

    class Config:
        coerce = True


class ActionSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: pl.Date = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)       # 要実装（partition 列）
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    event_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    junme: int = pa.Field(ge=0, nullable=False)
    action_type: str = pa.Field(nullable=False)
    actor: int = pa.Field(ge=0, le=3, nullable=True)
    target: int = pa.Field(ge=0, le=3, nullable=True)
    pai: str = pa.Field(nullable=True)
    tsumogiri: bool = pa.Field(nullable=True)
    consumed: pl.List(pl.String) = pa.Field(nullable=True)
    is_double_ron: bool = pa.Field(nullable=False)
    scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    remaining: int = pa.Field(ge=0, nullable=False)
    is_haitei_hotei: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    dora_count_in_hand: int = pa.Field(ge=0, nullable=False)
    actor_tehai: pl.List(pl.String) = pa.Field(nullable=False)
    actor_fuuro_count: int = pa.Field(ge=0, nullable=False)
    actor_fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)
    all_kawa_lengths: pl.List(pl.Int64) = pa.Field(nullable=False)
    actor_riichi_index: int = pa.Field(ge=0, nullable=True)
    riichi_bitmask: int = pa.Field(ge=0, le=15, nullable=False)
    ipatsu_bitmask: int = pa.Field(ge=0, le=15, nullable=False)
    actor_in_riichi: bool = pa.Field(nullable=False)
    actor_wind: str = pa.Field(nullable=True)
    is_chankan_rinshan: bool = pa.Field(nullable=False)
    is_tenchiho_actor: bool = pa.Field(nullable=True)
    outcome_is_hora: bool = pa.Field(nullable=False)
    outcome_hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_delta_actor: int = pa.Field(nullable=True)
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)
    outcome_hora_points: int = pa.Field(nullable=True)
    outcome_hora_verified: bool = pa.Field(nullable=False)

    class Config:
        coerce = True


# KawaSchema は定義しない（DahaiSchema で代替）
```

---

## 6. 実装優先度

実装状況（現在）を各項目に付記。

### Phase 1（BRIEFING のリーチ分析を Silver で完結させるために必要）
1. **DahaiSchema 追加** — `game_to_dahai_records` に `bakaze/kyoku/honba/oya/junme/dora_markers/scores/fuuro_*/actor_in_riichi/outcome_*` を **要実装** して Silver 書き出し — ❌未実装
2. **HoraSchema に `hora_hand`, `wait_tiles`, `wait_type` 追加** — `/tmp/wait_core.py` を pipeline に組み込み — ✅実装済み（`wait_core.py`は`pipeline/dagster_pipeline/wait_core.py`に配置）
3. **KyokuSchema に `riichi_junme` 追加** — `game_to_kyoku_records` 拡張 — ✅実装済み
4. **`outcome_hora_yaku` の nullable 修正** — ✅実装済み

### Phase 2（分析基盤の拡充）
5. ActionSchema 追加（`to_records.py` は実装済み、スキーマ定義と書き出しのみ） — ✅実装済み（`pipeline/dagster_pipeline/assets.py`の`actions`アセット。ただし`bronze_to_silver.py`はもう存在せず、Dagsterアセット経由）
6. HoraSchema に `dora_count/ura_dora_count/aka_count/hora_junme/is_riichi_hora/is_ipatsu` 追加 — ❌未実装
7. GamesSchema に `player_dans/player_ratings/lobby/game_type/uma` 追加 — ❌未実装

### Phase 3（スケール対応）
8. dahai/action テーブルの月パーティション導入 — ⚠️`actions`はdailyパーティションで実装（monthlyではない）。dahaiはテーブル自体が未実装
9. `_write_parquet` をファイル分割追記方式に変更 — ✅別方式で解決済み（`ParquetIOManager`がパーティション単位の単純上書きを行うため、this提案のファイル分割追記は不要になった。4.3節参照）
10. 既存 year-only パーティションからのマイグレーションスクリプト — `games`/`kyoku`/`hora`/`actions`は現在すべてmonth粒度のパーティションを持つ実装で新規に始まっているため、本件のマイグレーションは不要になったとみられる（未確認）

---

## 7.その他の指摘事項

### 7.1 書き出されていないテーブルがある問題 — 部分的に解決

`bronze_to_silver.py`は廃止され、現在は`pipeline/dagster_pipeline/assets.py`が`games`/`kyoku`/`hora`/`actions`の4アセットを定義している（`to_records.py`から`game_to_action_records`/`game_to_hora_records`/`game_to_kyoku_records`をimport）。`game_to_dahai_records`と`game_to_kawa_records`は`to_records.py`に関数としては存在するが、`assets.py`にはimportされておらず、Silverアセット化されていない（= dahai/kawaテーブルは依然未実装。2.2/2.4節参照）。

### 7.2 `RED_FIVE_MAP` の正規化 — 実装箇所が変わった

`bronze_to_silver.py`ではなく`pipeline/dagster_pipeline/assets.py`の`_normalize_df_tiles()`で`RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}`による正規化を実施している（`doc/data-lake.md`・`doc/pipeline.md`で確認済み）。対象カラムは明示的なリスト（`_TILE_COLS`）で管理されており、`tehai_before`/`tehai_after`/`actor_tehai`等のList(String)カラムにも対応済み。dahai/kawaアセットが将来実装された場合も、この`_TILE_COLS`に該当カラムを追加すれば同じ正規化処理が適用される設計になっている。

### 7.3 `game_id` 依存の派生列

`source` / `game_date` / `year` / `room_id` は game_id から派生。これらを各テーブルに非正規化して持つ設計は、join 不要でクエリできる利点がある一方、game_id 形式変更時に全テーブルの再計算が必要。現状の天鳳固定運用なら許容範囲。

### 7.4 `game_date` の文字列表記

`YYYYMMDD` 文字列は `pl.Date` に変換可能だが、既存データとの互換性を考えると移行が必要。新テーブルは `pl.Date` で始め、既存テーブルは別途マイグレーション。
