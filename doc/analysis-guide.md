# データ分析ガイド

JupyterLab + Polarsを使ったTsumoLakeデータの分析手順と注意点。

環境セットアップ・JupyterLabの起動方法・notebookの置き場所は [`operations.md`](./operations.md) を参照。

このドキュメントの Polars のクエリ例は**すべて実データ（2026年1月分・12,188対局 / 129,179局）で実行して出力を確認済み**。コメントの数値はその実測値。

## 分析方法の選択

| 方法                          | 使うレイヤー | 適用場面                             | 注意点                                                                     |
| ----------------------------- | ------------ | ------------------------------------ | -------------------------------------------------------------------------- |
| **Polars + Silver Parquet**   | Silver       | 局・対局粒度の集計・分析（主な起点） | Dagster パイプライン（`pipeline/dagster_pipeline/`）でのアセット生成が前提 |
| **Polars + Bronze MJSON直接** | Bronze       | 探索・スキーマ開発・小サンプル確認   | 毎回全スキャン、遅い                                                       |
| **Polars + cache Parquet**    | cache        | シャンテン数など再計算コストが高い値 | mjai-ts処理済みが前提。現時点では未実装                                    |
| **mjai-ts (TypeScript)**      | —            | シャンテン数・有効牌など精密計算     | Python連携が必要。結果はcacheに保存                                        |

`duckdb`/`altair` はこのリポジトリのどの workspace にも依存として入っていない（分析用の依存はルート `pyproject.toml` の `analysis` グループにある `jupyterlab`/`matplotlib` のみ）。SQLで書きたい場合は別途インストールすること。

**推奨**: Silver Parquetを Polars で分析するのが基本。探索段階は Bronze の MJSON で小サンプルを試し、必要になったら Silver を生成する。

**Gold レイヤーについて**: TsumoLakeでは Gold 層を設けない。Polars / DuckDB で Silver から都度集計できる規模のため不要。詳細は `data-lake.md` の「Goldレイヤーを作らない理由」を参照。

## セットアップ

依存の追加と JupyterLab の起動手順は [`operations.md`](./operations.md) を参照（`analysis` 依存グループはルートの `pyproject.toml` にあり、`uv sync --group analysis` → `uv run --group analysis jupyter lab` で起動する）。

## Polarsでの基本的な読み込み

### Parquetから読み込む（推奨）

Silver Parquet が分析の起点。Gold レイヤーは存在しないので、集計はすべて Silver から都度行う。

```python
import polars as pl

# 局結果テーブル（単一パーティション）
kyoku = pl.read_parquet("lake/silver/kyoku/source=tenhou/year=2026/data.parquet")
games = pl.read_parquet("lake/silver/games/source=tenhou/year=2026/data.parquet")

# 全パーティションまとめて（source / year カラムが自動付与される）
kyoku_all = pl.read_parquet(
    "lake/silver/kyoku/**/*.parquet",
    hive_partitioning=True,
)

# scan_parquet + filter で述語プッシュダウン（大テーブル向け）
# 注意: year は Int64。文字列と比較しないこと
kyoku_2026 = pl.scan_parquet("lake/silver/kyoku/**/*.parquet").filter(
    pl.col("year") == 2026
).collect()
```

notebook から相対パスで読むと cwd の違いで壊れるため、パス解決のボイラープレートは [`operations.md`](./operations.md) の「notebook 冒頭のボイラープレート」を使う。

### Silver の実スキーマ

**集計を書く前に必ず確認すること。** 以下は実測値（[`data-lake.md`](./data-lake.md) の Silver レイヤー節と同内容）。設計段階の想定と異なるカラムがあるので、古いメモを流用しないこと。

```python
print(kyoku.schema)   # 実物が最も確実
```

`games`（1対局1行 / 12,188行）:

| カラム         | 型           | 説明                             |
| -------------- | ------------ | -------------------------------- |
| `game_id`      | String       | 天鳳の対局ID                     |
| `source`       | String       | `tenhou`                         |
| `game_date`    | String       | `YYYYMMDD`（**Date型ではない**） |
| `year`         | Int64        |                                  |
| `player_names` | List[String] | 座席順（0〜3）                   |
| `final_scores` | List[Int64]  | 最終点数                         |
| `final_ranks`  | List[Int64]  | 最終順位（1〜4）                 |
| `num_kyoku`    | Int64        | 総局数                           |
| `room_id`      | String       | 天鳳のログタイプ（例: `00a9`）   |
| `aka_flag`     | Boolean      | 赤五ルール                       |

`kyoku`（1局1行 / 129,179行）:

| カラム                                      | 型                 | 説明                                                       |
| ------------------------------------------- | ------------------ | ---------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                    | `games` と同じ                                             |
| `bakaze`                                    | String             | 場風（E/S/W/N）**重複排除キーの一部**                      |
| `kyoku`                                     | Int64              | 局数（1〜4）                                               |
| `honba`                                     | Int64              |                                                            |
| `kyotaku`                                   | Int64              | 局開始時の供託本数                                         |
| `oya`                                       | Int64              | 親の座席（0〜3）                                           |
| `scores_before` / `scores_after`            | List[Int64]        | 局前後の点数                                               |
| `is_hora`                                   | Boolean            | 和了で終局したか                                           |
| `is_ryukyoku`                               | Boolean            | 流局で終局したか                                           |
| `dora_markers`                              | List[String]       | ドラ表示牌（カンドラ含む）                                 |
| `ura_dora_markers`                          | List[String]       | 裏ドラ表示牌                                               |
| `junme_final`                               | Int64              | 終局時の巡目                                               |
| `num_riichi_players`                        | Int64              | 局内リーチ人数（0〜3）                                     |
| `riichi_player_ids`                         | List[Int64]        | リーチした座席（宣言順）                                   |
| `riichi_junme`                              | List[Int64]        | 各リーチ宣言時の `junme`（`riichi_player_ids` と並行配列） |
| `num_kans`                                  | Int64              | 局内のカン数                                               |
| `total_discards`                            | Int64              | 局内の総打牌数                                             |
| `deltas`                                    | List[Int64]        | 点数変動（4人分）                                          |
| `hora_tile`                                 | String (nullable)  | 和了牌                                                     |
| `hora_is_ron`                               | Boolean (nullable) | ロンなら `True`、ツモなら `False`                          |
| `hora_winners`                              | List[Int64]        | 和了者の座席（ダブロンで2要素）                            |

**`kyoku` テーブルに存在しないカラム**: `result_type` / `han` / `fu` / `yaku` / `winner` / `loser` / `hora_points` / `riichi_count` / `kyoku_idx` / `score_deltas` / `start_scores`。対応する情報は以下で代替する。

| 欲しい情報      | 代わりに使うもの                                                                   |
| --------------- | ---------------------------------------------------------------------------------- |
| 和了/流局の判定 | `is_hora` / `is_ryukyoku`                                                          |
| 和了者          | `hora_winners`（List なので `explode` が必要）                                     |
| 放銃者          | `deltas` の最小要素の位置（`list.arg_min()`）。ロン時のみ意味を持つ                |
| 和了打点        | `deltas` から和了者の増分を取る                                                    |
| リーチ人数      | `num_riichi_players`                                                               |
| 翻数・符・役名  | `hora` テーブルの `outcome_hora_han`/`outcome_hora_fu`/`outcome_hora_yaku`（次項） |

**翻数・符・役名は `kyoku` テーブルには無いが、`hora` テーブル（和了粒度・別テーブル）には実装済みで存在する。** `(game_id, bakaze, kyoku, honba)` で `kyoku` と JOIN する。天鳳の `hora` イベント自体は以下の5キーのみで `fan` / `fu` / `yakus` を持たない（2026年1月分の hora イベント7,213件すべてで確認）が、これは Bronze の制約であって Silver の欠落ではない。

```json
{ "type": "hora", "actor": 3, "target": 3, "deltas": [-1000, -500, -500, 4000], "ura_markers": ["W"] }
```

houou 牌譜は `start_kyoku.tehais` に**4人全員の配牌13枚が開示されている**（2,000ファイルの全 `start_kyoku` で確認済み。マスクは1件もない）ため、イベント列を再生して手牌を復元し、[RiichiEnv](https://github.com/smly/RiichiEnv)（`riichienv`, Apache-2.0）で翻数・符・役名を**再計算**している（`mjai.yaku` モジュール）。`hora` テーブルの主なカラム:

| カラム                                 | 型               | 説明                                 |
| -------------------------------------- | ---------------- | ------------------------------------ |
| `outcome_hora_han` / `outcome_hora_fu` | Int32 (nullable) | 翻数・符数。評価失敗時は `null`      |
| `outcome_hora_yaku`                    | List[String]     | 役名（日本語）。評価失敗時は空リスト |
| `outcome_hora_points`                  | Int32 (nullable) | 素点（供託・積み棒を含まない）       |
| `outcome_hora_verified`                | Boolean          | `deltas` と厳密一致したか            |

一致率は実測で約99.76%（副露あり99.90%・門前99.64%）。**`outcome_hora_verified == True` の行だけを信頼して集計すること。** 詳細は [`data-lake.md`](./data-lake.md) の `hora/` テーブル節と [`yaku-recalculation.md`](./yaku-recalculation.md) を参照。

### MJSONを直接読み込む（探索用）

```python
import json, polars as pl
from pathlib import Path

def load_mjson(path: str) -> list[dict]:
    """.mjson は JSON Lines のプレーンテキスト（gzip ではない）。"""
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]

def load_game_events(path: str) -> pl.DataFrame:
    return pl.DataFrame(load_mjson(path), infer_schema_length=None)

# 単一ファイル
df = load_game_events("2026-tenho-logs/2026010100gm-00a9-0000-0aa8cefa.mjson")

# ディレクトリ一括（glob）
def load_mjson_dir(pattern: str) -> pl.DataFrame:
    frames = []
    for path in Path(".").glob(pattern):
        try:
            frames.append(load_game_events(str(path)))
        except Exception:
            pass  # 不正ファイルはスキップ
    return pl.concat(frames, how="diagonal_relaxed")
```

## 分析時の重要な注意点

### 1. タイル表記の統一

データソースによってタイル表記が異なる:

| ソース                    | 赤五の表記          | 字牌の表記                        |
| ------------------------- | ------------------- | --------------------------------- |
| tenhou-to-mjai出力 (MJAI) | `5mr`, `5pr`, `5sr` | `E`, `S`, `W`, `N`, `P`, `F`, `C` |
| mjai-ts                   | `0m`, `0p`, `0s`    | `E`, `S`, `W`, `N`, `P`, `F`, `C` |

**Silver Parquet では `0m` / `0p` / `0s` に統一済み**（`pipeline/dagster_pipeline/assets.py` の `RED_FIVE_MAP` が変換する）。Bronze の MJSON を直接読むときだけ変換が必要。

```python
# Bronze を直接読む場合のみ: tenhou-to-mjai形式 → 統一形式
pai_map = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}
df = df.with_columns(pl.col("pai").replace(pai_map).alias("pai"))
```

### 2. `.mjson` はgzip圧縮されていない

`.mjson` は**プレーンテキストの JSON Lines**。`open()` で読む。

```python
with open("game.mjson", encoding="utf-8") as f:
    events = [json.loads(line) for line in f if line.strip()]
```

`data-lake.md` には「gzip圧縮済みだが拡張子が `.mjson`」という記述があるが、現在手元にある `2026-tenho-logs/` は非圧縮（`file` コマンドで `JSON data`）。`tenhou-scraper package` で作った `.zip` を展開したものは圧縮されている可能性があるため、判別できないときは以下で両対応にする。

```python
import gzip, json

def open_mjson(path):
    with open(path, "rb") as f:
        head = f.read(2)
    return gzip.open(path, "rt", encoding="utf-8") if head == b"\x1f\x8b" else open(path, encoding="utf-8")
```

### 3. `tehais` は4人全員分が開示されている（マスクされていない）

`start_kyoku` イベントの `tehais` は、**houou 牌譜では4人全員の配牌13枚が入っている**。以前このドキュメントには「自分以外が `"?"` でマスクされている」と書かれていたが、これは誤りだった（2,000ファイルの全 `start_kyoku` を走査してマスクは1件もなかった）。

```python
# 確認方法
import json, glob
for path in sorted(glob.glob("2026-tenho-logs/*.mjson"))[:100]:
    for line in open(path):
        ev = json.loads(line)
        if ev["type"] == "start_kyoku":
            assert all(len(h) == 13 and "?" not in h for h in ev["tehais"])
```

観戦者視点のログ（`"?"` を含む形式）を扱う場合は事前にチェックすること。TsumoLake が扱う天鳳 houou 牌譜には該当しない。

**この帰結として、イベント列を再生すれば全局・全プレイヤーの手牌を復元でき、翻数・符・役名を再計算できる**（[`yaku-recalculation.md`](./yaku-recalculation.md)）。

### 4. 点数情報は `deltas` から導出する

`kyoku` テーブルに `hora_points` / `han` / `fu` はない（`hora` テーブルの `outcome_hora_points`/`_han`/`_fu` を使う。前述「Silver の実スキーマ」参照）。`kyoku` だけで実収支を見たい場合は `deltas`（点数変動・4人分）から計算する。

```python
# 和了者の増分 = 実質の和了打点（供託・積み棒を含む）
h = kyoku.filter("is_hora").explode("hora_winners")
h = h.with_columns(
    pl.col("deltas").list.get(pl.col("hora_winners")).alias("win_delta")
)
h.select(
    pl.col("win_delta").mean().round(0),    # 6373.0
    pl.col("win_delta").median(),           # 5200.0
    pl.col("win_delta").max(),              # 50600
)
```

`deltas` は供託（リーチ棒）と積み棒を含んだ**実際の収支**なので、素点だけが欲しい場合は `kyotaku * 1000` と `honba * 300` を差し引く必要がある。

### 5. ダブロンで `hora_winners` が複数要素になる

`hora_winners` は `List[Int64]`。通常1要素だが、ダブロン時は2要素になる（2026年1月分で726局）。**`explode` せずに `list.get(0)` で済ませると取りこぼす。**

```python
kyoku.filter(pl.col("hora_winners").list.len() >= 2).height   # 726
```

このため「和了局数」と「和了回数」は一致しない。局を数えるなら `is_hora` の件数、和了を数えるなら `explode` 後の行数を使う。

### 6. `ryukyoku` の種類は現データでは区別できない

`is_ryukyoku` は立つが、**流局理由のカラムはない**。Bronze の `ryukyoku` イベント自体が `type` と `deltas` の2キーしか持たず、`reason` を含まない（2026年1月分1,319件すべて）。

```json
{ "type": "ryukyoku", "deltas": [1500, -500, -500, -500] }
```

九種九牌・四槓散了・四風連打などの特殊終局を区別したい場合は、`deltas` のパターンや `junme_final` から推定するしかない。実測での分布（20,313局）:

| `deltas` の合計             | 局数   | 意味                                           |
| --------------------------- | ------ | ---------------------------------------------- |
| `-1000` / `-2000` / `-3000` | 12,842 | リーチ棒が供託に残った（合計がマイナスになる） |
| `0`                         | 7,471  | 供託の増減なし                                 |

このうち `deltas` が全員0の局は2,083件で、全員ノーテンまたは特殊終局にあたる。ただし両者は `deltas` だけでは区別できない（`junme_final` が極端に小さければ九種九牌・四風連打の可能性が高い、という程度の推定にとどまる）。

### 7. 放銃者は `deltas` から特定する

`loser` カラムはない。ロン時は `deltas` が最小の座席が放銃者。

```python
ron = kyoku.filter(pl.col("is_hora") & pl.col("hora_is_ron"))
ron = ron.with_columns(pl.col("deltas").list.arg_min().alias("loser"))
ron.group_by("loser").agg(pl.len()).sort("loser")   # 各座席 約16,000件
```

ツモ和了（`hora_is_ron == False`）では放銃者がいないので、必ず `hora_is_ron` で絞ってから使う。

### 8. `kyotaku`（供託）は局をまたぐ

`kyotaku` は局開始時点の供託本数。流局が続くと積み上がり、次の和了者が回収する。`deltas` にはこの回収分が含まれている。

### 9. データの偏り

- 天鳳データは**鳳凰卓のみ**（最高位クラス）。一般プレイヤーの行動とは乖離がある
- `player_names` は座席順の配列だが、**同一プレイヤーの対局をまたいだ追跡には名前の一致を使うしかない**（プレイヤーIDがない）。同名別人・改名の可能性がある
- 座席（0〜3）は起家からの相対位置。プレイヤーの強さと座席には相関がないはずなので、座席別集計がほぼ均等（各約27,000和了）であることは健全性チェックに使える

## 典型的な分析パターン

以下はすべて実データで実行確認済み。コメントの数値は2026年1月分（12,188対局 / 129,179局）の実測値。

```python
import polars as pl

kyoku = pl.read_parquet("lake/silver/kyoku/**/*.parquet", hive_partitioning=True)
games = pl.read_parquet("lake/silver/games/**/*.parquet", hive_partitioning=True)
```

### 終局理由の内訳

```python
kyoku.select(
    pl.col("is_hora").sum().alias("hora"),          # 108,866
    pl.col("is_ryukyoku").sum().alias("ryukyoku"),  # 20,313
)
```

`is_hora` と `is_ryukyoku` は排他で、合計が総局数（129,179）に一致する。これは整合性チェックに使える。

### 和了の内訳（ツモ / ロン）

```python
h = kyoku.filter("is_hora")
h.group_by("hora_is_ron").agg(pl.len().alias("n"))
# True  (ロン) 64,563
# False (ツモ) 44,303
```

### 座席別の和了回数

`hora_winners` は List なので `explode` する（ダブロンを取りこぼさないため）。

```python
(
    kyoku.filter("is_hora")
    .explode("hora_winners")
    .group_by("hora_winners")
    .agg(pl.len().alias("n"))
    .sort("hora_winners")
)
# 座席0: 27,584 / 1: 27,272 / 2: 27,488 / 3: 27,248
```

### 座席別の放銃回数

```python
(
    kyoku.filter(pl.col("is_hora") & pl.col("hora_is_ron"))
    .with_columns(pl.col("deltas").list.arg_min().alias("loser"))
    .group_by("loser")
    .agg(pl.len().alias("n"))
    .sort("loser")
)
# 座席0: 16,302 / 1: 16,244 / 2: 16,031 / 3: 15,986
```

### 和了打点の分布

翻数がないので `deltas` から実収支を見る。

```python
h = kyoku.filter("is_hora").explode("hora_winners")
h = h.with_columns(pl.col("deltas").list.get(pl.col("hora_winners")).alias("win_delta"))

h.select(
    pl.col("win_delta").mean().round(0).alias("mean"),      # 6373.0
    pl.col("win_delta").median().alias("median"),           # 5200.0
    pl.col("win_delta").max().alias("max"),                 # 50600
)

# ヒストグラム用のビン分け
h.with_columns((pl.col("win_delta") // 2000 * 2000).alias("bin")).group_by("bin").agg(
    pl.len().alias("n")
).sort("bin")
```

### 親の和了率

```python
(
    kyoku.filter("is_hora")
    .with_columns(pl.col("hora_winners").list.contains(pl.col("oya")).alias("oya_won"))
    .select(pl.col("oya_won").mean().round(3))
)
# 0.277 — 和了局のうち親が和了したのは 27.7%（4人中1人なので25%が基準）
```

### リーチ人数と和了率

```python
(
    kyoku
    .group_by("num_riichi_players")
    .agg(pl.col("is_hora").mean().round(3).alias("hora_rate"), pl.len().alias("n"))
    .sort("num_riichi_players")
)
# 0人: 86.3% (54,556局) / 1人: 81.7% (59,497) / 2人: 86.6% (14,304) / 3人: 93.6% (822)
```

リーチ者がいる局のほうが和了率が下がるのは、リーチによって他家が撤退して流局が増えるため。

### 局の進行速度

```python
kyoku.select(
    pl.col("junme_final").mean().round(2),      # 12.4 巡
    pl.col("total_discards").mean().round(1),   # 48.0 打
    pl.col("num_kans").mean().round(3),         # 0.083 回
)
```

### 順位別の平均最終点数

`games` の List カラムを展開する。

```python
(
    games.explode(["final_scores", "final_ranks"])
    .group_by("final_ranks")
    .agg(pl.col("final_scores").mean().round(0))
    .sort("final_ranks")
)
# 1位: 42,852 / 2位: 29,539 / 3位: 20,252 / 4位: 7,304
```

### 局数の分布（半荘の長さ）

```python
games.group_by("num_kyoku").agg(pl.len().alias("n")).sort("num_kyoku")
```

### プレイヤー名での集計

プレイヤーIDがないため名前で紐付ける（同名別人・改名のリスクあり）。

```python
(
    games.explode(["player_names", "final_ranks"])
    .group_by("player_names")
    .agg(
        pl.len().alias("games"),
        pl.col("final_ranks").mean().round(3).alias("avg_rank"),
    )
    .filter(pl.col("games") >= 50)
    .sort("avg_rank")
)
```

### 点数変動の時系列

`scores_before` / `scores_after` があるので、`events` テーブルなしで局単位の推移が追える。

```python
(
    kyoku.filter(pl.col("game_id") == "2026010100gm-00a9-0000-0aa8cefa")
    .sort("bakaze", "kyoku", "honba")
    .select("bakaze", "kyoku", "honba", "scores_after")
)
```

局内のイベント単位の推移が必要な場合は `events` テーブルの生成が必要（未実装。`pipeline.md` 参照）。

### 計算結果のキャッシュ

重い集計を繰り返す場合は `lake/cache/` に保存する（Gold レイヤーは作らない方針）。

```python
result.write_parquet("lake/cache/my_agg.parquet")
result = pl.read_parquet("lake/cache/my_agg.parquet")
```

## 翻数・符・役名の再計算

**Bronze の MJSON には翻数・符・役名が無い**が、`hora` Silver テーブルには `mjai.yaku`（[RiichiEnv](https://github.com/smly/RiichiEnv) 連携）による再計算済みの値が実装済みで入っている（前述「Silver の実スキーマ」参照）。通常の分析では自前で再計算する必要はなく、`hora` テーブルを読めばよい。

実測一致率・既知の制約・非対応ケースは [`yaku-recalculation.md`](./yaku-recalculation.md) にまとめてある。自分で再計算ロジックを触る場合は `mjai-py` の `mjai.yaku`（[`mjai-py/README.md`](../mjai-py/README.md) 参照）を使う。

## JupyterLabでの推奨ライブラリ

実際にインストールされているのは `polars` / `matplotlib`（ルート `pyproject.toml` の `analysis` 依存グループ）。

```python
import polars as pl          # データフレーム処理
import matplotlib.pyplot as plt  # グラフ描画
from pathlib import Path
import json
```

インストール手順は [`operations.md`](./operations.md) の「分析用の依存を追加」を参照。

SQLで書きたい場合は `duckdb` を別途追加する必要がある（現状どの `pyproject.toml` にも入っていない）。追加すれば Parquet を直接クエリできる（`SELECT ... FROM 'lake/silver/kyoku/**/*.parquet'`、List カラムは `UNNEST` で展開）。Polars 版の同等クエリは前述の「典型的な分析パターン」にあり、そちらは実データで実行確認済み。
