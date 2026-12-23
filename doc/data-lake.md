# データレイク設計

TsumoLakeのストレージ設計方針。**ファイルベースの二層構造（Bronze / Silver）**をベースとし、JupyterLab + Polars / DuckDB で直接分析できる構造にする。

## 設計方針

- **分析はDuckDB一本**: Bronze/Silver ともにDuckDBがParquetおよびgzip JSONを直接クエリできる
- **無理に三層にしない**: 都度集計できるものはノートブックで計算。再計算コストが高い場合のみ Parquet にキャッシュする

## 対象データソース: 天鳳のみ

TsumoLake が扱うのは**天鳳（Tenhou）の対局ログのみ**。

### 雀魂（Mahjong Soul）に対応しない理由

雀魂のログを取得する手段が現実的に確保できていない。雀魂は天鳳のようにログのインデックスが公開されておらず、対局IDの収集に Amae-Koromo API、ログ本体の取得にアカウント認証を伴う WebSocket RPC が必要で、レートリミット違反はアカウントBANのリスクを伴う。**取得の目処が立っていないため、雀魂はデータレイクの対象範囲外とする。**

`tenhou-to-mjai`（Rust）側には `majsoul` サブコマンドが存在するが、**TsumoLake のデータレイクとしては使わない**。サブリポジトリのコード自体はそのまま残してあるが、`lake/` にも `pipeline/` にも雀魂由来のデータは入らない。`pipeline/dagster_pipeline` のアセットは `source=tenhou` のパーティションのみを前提にしている。

Hive パーティションの `source=tenhou/` という階層と Parquet の `source` カラムは維持している。ソースを区別する構造を残しておけば、将来ソースが増えたときにパーティション設計を変えずに済む。

将来もし雀魂に対応するなら、最低限以下が必要になる。

- **日付の取得元を変える** — 雀魂の `game_id` は UUID（例: `a7d2bfbf-dac8-45b9-a667-861f82589725`）で、天鳳のように先頭8桁が `YYYYMMDD` になっていない。日付は `start_game` イベントの `start_time`（Unixミリ秒）から算出する必要がある。現在の `_game_date_from_id()` / `_year_from_id()` は天鳳形式を前提としており、非数値の先頭8桁を渡すと `ValueError` を投げる
- **`--year` フィルタの変更** — ファイル名の先頭4桁で年を判定しているため UUID では機能しない
- **`room_id` の解釈** — 天鳳のログタイプではなく雀魂のルーム区分（王座/玉/金）になる

## Goldレイヤーを作らない理由

メダリオンアーキテクチャでは Bronze / Silver / Gold の三層が標準的に語られるが、**TsumoLakeでは Gold を独立したレイヤーとして設けない**。

### なぜ Gold が不要か

Gold は「Silver を分析目的に集計・加工した永続テーブル」として定義される。これが必要になる条件は:

1. **再計算コストが高い** — 毎回計算すると数時間以上かかる
2. **同じ集計を繰り返し参照する** — ダッシュボードや定番レポートなど
3. **複数のデータソース・テーブルを結合した結果を永続化したい**

TsumoLakeの主なユースケース（局統計・役頻度・打牌分析など）は Polars / DuckDB で Silver から即時集計できる。個人データレイクでこの規模（数百万局）であれば、Gold がなくても分析速度は十分。

### 将来 Gold が必要になるケース

以下のような重い計算が必要になったときだけ、`lake/cache/` にParquetとして保存すれば十分:

- 毎回待ちたくない定番クエリのキャッシュ

シャンテン数・有効牌は当初 mjai-ts（Node.js）を呼ぶ重い計算として cache の候補にしていたが、`riichienv`（Rust 実装、pipeline の依存。`riichienv>=0.4.12`）で 1 打牌あたり約 0.16 ms で計算できるため、Silver の `shanten` テーブルとして Dagster パイプラインで生成している。

「Gold」という名前を使わず `lake/cache/` と呼ぶことで、「分析の起点となる正規化済みテーブル（Silver）」と「再計算コスト削減のためのキャッシュ」の違いを明確にする。

## レイヤー構成

```
┌───────────────────────────────────────────────────────────────────┐
│  Bronze  lake/bronze/                                              │
│  元データをそのまま保持。gzip圧縮MJSON。                           │
│  再取得コストが高いため絶対に削除・変更しない。                    │
│  生成ツール: tenhou-scraper (Rust)                                 │
└────────────────────────────┬──────────────────────────────────────┘
                             │ pipeline/dagster_pipeline（Dagsterアセット）
                             │   1. Pydantic v2 で1行ずつスキーマ検証
                             │   2. 失敗行を lake/quarantine/ へ退避
                             │   3. 正常分を Polars DataFrame に変換
                             │   4. タイル表記を統一（5mr→0m 等）
                             │   5. Parquet として書き出し
                             ▼
┌───────────────────────────────────────────────────────────────────┐
│  Silver  lake/silver/                                              │
│  Parquet化・タイル表記統一済み。分析の主な起点。                   │
│  games / kyoku / hora / actions / kawa / shanten の6テーブル       │
│  pipeline/dagster_pipeline の game_to_*_records() を使って生成     │
└───────────────────────────────────────────────────────────────────┘
                             │ JupyterLab + Polars / DuckDB で都度集計
                             │ （Gold レイヤーは設けない）
                             ▼
          ┌──────────────────────────────────────┐
          │  cache  lake/cache/                   │
          │  再計算コストが高い派生値のみ保存      │
          │  例: 定番クエリの集計結果              │
          │  ※ 必要になってから作る               │
          └──────────────────────────────────────┘
```

### cacheについて

Goldレイヤーは設けない（理由は上述）。計算コストが高い派生値のみ `lake/cache/` にParquetとして保存する。

現時点で `lake/cache/` に置いているのは、分析ノートブックが Bronze から作った中間テーブル（`riichi` / `haipai_first_discard` など）のみ。パイプラインが生成する cache テーブルはない。

---

## ディレクトリ構造

現在の構造（`✓` 実装済み・`△` 未実装）。パスは `pipeline/dagster_pipeline/assets.py` の `_bronze_root()`/`_quarantine_root()` と `TSUMOLAKE_LAKE_ROOT` 等の環境変数のデフォルト値から。

```
lake/
├── bronze/
│   └── landing/tenhou/YYYY/          # ✓ フラット配置（月日のサブディレクトリは無い）
│       └── {game_id}.mjson
│
├── silver/                           # Silver: 正規化Parquet（分析の主起点）
│   ├── games/                        # ✓ 対局粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet
│   ├── kyoku/                        # ✓ 局粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet
│   ├── hora/                         # ✓ 和了粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet
│   ├── actions/                      # ✓ 行動粒度（daily）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet
│   ├── kawa/                         # ✓ 河牌粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet
│   └── shanten/                      # ✓ 打牌ごとのシャンテン数・有効牌（monthly）
│       └── source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet
│
├── cache/                            # △ パイプライン管理外（ノートブックの中間テーブル置き場）
│
└── quarantine/                       # ✓ バリデーション失敗（ファイル単位）
    └── tenhou/YYYY/{game_id}.bad-json.jsonl    # JSON構文不正行のみ退避
    └── tenhou/YYYY/{game_id}.parse-error.jsonl # parse_mjson_lines/process_game（`dagster_pipeline.processor`）失敗時はファイル全体を退避
```

`meta/processed_ids.txt` は旧 `bronze_to_silver.py` 時代の増分処理ファイルで、現在のDagsterパイプラインには対応する仕組みが無い（パーティションのマテリアライズ状態はDagster自身が追跡する）。

---

## Bronze レイヤー

**目的**: 元データの完全保持。変換前の状態に戻せるようにする。

### ファイル命名規則

**天鳳**: `{game_id}.mjson.gz`

- 例: `2024010100gm-00a9-0000-005a39ba.mjson.gz`
- 先頭8桁 `YYYYMMDD` がパーティション配置の日付
- 形式: `YYYYMMDDHHgm-ROOM-0000-HASH`。`ROOM` 部分が `room_id` になる

### MJSONファイルの構造

1ファイル = 1対局、各行がJSON Linesイベント。

以下は実データ（`2026-tenho-logs/`）から抜粋したもの。`start_kyoku.tehais` は**4人全員の配牌13枚が開示されている**（マスクされない）。

```jsonl
{"type":"start_game","names":["Alice","Bob","Carol","Dave"],"kyoku_first":0,"aka_flag":true}
{"type":"start_kyoku","bakaze":"E","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"dora_marker":"7s","scores":[25000,25000,25000,25000],"tehais":[["1m","2m","3m",...],["4p","5pr","6p",...],...]}
{"type":"tsumo","actor":0,"pai":"3m"}
{"type":"dahai","actor":0,"pai":"9z","tsumogiri":false}
{"type":"hora","actor":3,"target":3,"deltas":[-1000,-500,-500,4000],"ura_markers":["W"]}
{"type":"ryukyoku","deltas":[1500,-500,-500,-500]}
{"type":"end_kyoku"}
{"type":"end_game"}
```

#### ⚠️ `hora` イベントに翻数・符・役名は含まれない

天鳳の `hora` イベントは `type` / `actor` / `target` / `deltas` / `ura_markers` の**5キーのみ**。2026年1月分の hora イベント7,213件すべてで確認済み。

同様に `ryukyoku` イベントも `type` / `deltas` の**2キーのみ**で、流局理由（九種九牌・四槓散了など）は含まれない（1,319件で確認。3,000ファイル / 4,975件の再確認でもキーは `type` / `deltas` のみ）。

ただし `han` / `fu` / `yaku` / `hora_points` については、**イベント列から再計算できる**。houou 牌譜の `start_kyoku.tehais` は4人全員の配牌が開示されているため（2,000ファイルの全 `start_kyoku` で確認、マスクは0件）、手牌を復元して役計算にかけられる。[RiichiEnv](https://github.com/smly/RiichiEnv) を使った探索フェーズ（過去の測定。旧実装・旧サンプル）での一致率は単一和了局で **99.99%**。現在の実装では実データの単独和了 108,140 件が全件一致している（詳細は [`yaku-recalculation.md`](./yaku-recalculation.md)）。

一方 `ryukyoku_reason` は**原理的に復元不可能**。流局理由は打牌列から推定するしかなく、荒牌平局・九種九牌・四風連打は判定できるが、それ以外（四家立直・三家和・四槓散了）との区別は `deltas` パターンからの推測に留まる。

### 注意: 圧縮の有無は混在しうる

現在手元にある `2026-tenho-logs/*.mjson` は**非圧縮のプレーンテキスト**（`file` コマンドで `JSON data`）。一方 `tenhou-scraper package` が生成する `.zip` 内のファイルは gzip 圧縮されている。拡張子はどちらも `.mjson` で区別できないため、マジックバイトで判定するのが安全。

```python
import gzip, json

def open_mjson(path):
    with open(path, "rb") as f:
        head = f.read(2)
    if head == b"\x1f\x8b":
        return gzip.open(path, "rt", encoding="utf-8")
    return open(path, encoding="utf-8")
```

`pipeline/dagster_pipeline/assets.py`（`_load_bronze_files()`）は現状**非圧縮のみを前提**にしている（`path.read_text()`）。圧縮ファイルを扱う場合は要修正。

---

## Silver レイヤー

**目的**: Bronzeを分析しやすいParquetに変換。タイル表記を統一する。`riichienv` による再計算値（`hora` の翻数、`shanten` のシャンテン数・有効牌）も含む。

### Silver のパーティション構造

Silver は全テーブル共通で Hive パーティション `source=tenhou/year=YYYY/month=MM/` を採用する。`year=` / `month=` をディレクトリ階層で持つことで、Polars の `hive_partitioning=True` で述語プッシュダウンが効く。テーブル間の差はファイル粒度（daily / monthly）のみ。

| テーブル  | パーティション定義            | ファイルパス                                          | 粒度    |
| --------- | ----------------------------- | ----------------------------------------------------- | ------- |
| `actions` | `DailyPartitionsDefinition`   | `source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet` | daily   |
| `games`   | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet`    | monthly |
| `kyoku`   | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet`    | monthly |
| `hora`    | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet` | monthly |
| `kawa`    | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet` | monthly |
| `shanten` | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet` | monthly |

ファイル名は Dagster のパーティションキーそのもの（`ParquetIOManager` が `{partition_key}.parquet` で書き出す）。monthly パーティションのキーは月初日の `YYYY-MM-01` 形式で、`YYYY-MM` ではない。

`actions` だけ daily なのは行動粒度の行数が大きく（約5M行/年）、月単位ファイルにすると1ファイルが重くなりすぎるため。games/kyoku/hora/kawa/shanten は月単位でも十分に軽い（kawa / shanten は打牌数ぶんの行数になるが、手牌などの重いカラムを持たない）。

```python
import polars as pl

df = pl.scan_parquet(
    "lake/silver/kyoku/**/*.parquet",
    hive_partitioning=True,
).filter(pl.col("year") == 2026, pl.col("month") == 1)
```

### タイル正規化（Bronze→Silver変換時に必須）

BronzeのMJSONでは赤五の表記がソースによって異なる:

| ソース              | 赤五                |
| ------------------- | ------------------- |
| tenhou-to-mjai 出力 | `5mr`, `5pr`, `5sr` |
| mjai-ts 内部        | `0m`, `0p`, `0s`    |

Silver以降では **`0m`, `0p`, `0s`** に統一する。

```python
RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}

def normalize_tile(pai: str | None) -> str | None:
    if pai is None:
        return None
    return RED_FIVE_MAP.get(pai, pai)
```

### `games/` テーブル — 対局粒度

以下は `lake/silver/games/source=tenhou/year=2026/data.parquet` の**実測スキーマ**（12,188行）。

| カラム         | 型           | 説明                                             |
| -------------- | ------------ | ------------------------------------------------ |
| `game_id`      | String       | 対局ID（天鳳ID）                                 |
| `source`       | String       | `tenhou`（現状これのみ）                         |
| `game_date`    | String       | `YYYYMMDD`。**Date型ではない**                   |
| `year`         | Int64        | パーティションキーと同値                         |
| `month`        | Int64        | パーティションキー（1〜12）。`kyoku` / `actions` などと同じ定義 |
| `player_names` | List[String] | 座席順（0〜3）                                   |
| `final_scores` | List[Int64]  | 最終点数                                         |
| `final_ranks`  | List[Int64]  | 最終順位（1〜4）。同点は起家からの席順（`(player_id - kyoku_first) % 4`）で決める |
| `num_kyoku`    | Int64        | 総局数                                           |
| `room_id`      | String       | 天鳳のログタイプ（例: `00a9`）。**数値ではない** |
| `aka_flag`     | Boolean      | 赤五ルール                                       |

### `kyoku/` テーブル — 局粒度

実測スキーマ（129,179行）。`pipeline/dagster_pipeline/to_records.py` の `game_to_kyoku_records()` の返り値に `game_id` / `source` / `game_date` / `year` を付与したもの。

| カラム                                      | 型                 | 説明                                                       |
| ------------------------------------------- | ------------------ | ---------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                    | `games` と同じ                                             |
| `month`                                     | Int64              | パーティションキー（1〜12）                                |
| `kyoku_seq`                                 | Int64              | 対局内の局の連番（0始まり、再生順）。`hora` / `actions` / `kawa` / `shanten` と同じ値。**結合キー**（`(game_id, kyoku_seq)` が一意） |
| `bakaze`                                    | String             | 場風（E/S/W/N）                                            |
| `kyoku`                                     | Int64              | 局数（1〜4）                                               |
| `honba`                                     | Int64              |                                                            |
| `kyotaku`                                   | Int64              | 局開始時の供託本数                                         |
| `oya`                                       | Int64              | 親の座席（0〜3）                                           |
| `scores_before`                             | List[Int64]        | 局開始時点数                                               |
| `scores_after`                              | List[Int64]        | 局終了時点数                                               |
| `is_hora`                                   | Boolean            | 和了で終局したか                                           |
| `is_ryukyoku`                               | Boolean            | 流局で終局したか                                           |
| `dora_markers`                              | List[String]       | ドラ表示牌（カンドラ含む）                                 |
| `ura_dora_markers`                          | List[String]       | 裏ドラ表示牌（ダブロンでは重複させず、和了者のうち最長の1リストを採用）|
| `junme_final`                               | Int64              | 終局時の**親の打牌回数**（親基準。`actions.oya_junme` の最終値。鳴きが入ると各自の打牌数より少なくなりうる） |
| `num_riichi_players`                        | Int64              | 局内リーチ人数（0〜3）                                     |
| `riichi_player_ids`                         | List[Int64]        | リーチした座席（宣言順）                                   |
| `riichi_junme`                              | List[Int64]        | 各リーチ成立（`reach_accepted`）時点の**親の打牌回数**（親基準。`riichi_player_ids` と並行配列）。リーチ者本人の何巡目かは `actions` の `actor_junme` を使う |
| `num_kans`                                  | Int64              | 局内のカン数                                               |
| `total_discards`                            | Int64              | 局内の総打牌数                                             |
| `deltas`                                    | List[Int64]        | 点数変動（4人分）                                          |
| `hora_tile`                                 | String (nullable)  | 和了牌。**ダブロンでは最初の和了者（`hora_seq = 0`）の値のみ**。全員分は `hora` テーブルを使う |
| `hora_is_ron`                               | Boolean (nullable) | ロンなら `True`、ツモなら `False`。**ダブロンでは最初の和了者のみ** |
| `hora_winners`                              | List[Int64]        | 和了者の座席（ダブロンで2要素）                            |

**結合キー**: `kyoku` と `hora` / `actions` / `kawa` / `shanten` は `(game_id, kyoku_seq)` で結合する。`(bakaze, kyoku, honba)` は同一対局内でも連荘・流局で重複しうるため結合キーに使わない。

**設計段階で想定していたが実装していないカラム**: `result_type` / `ryukyoku_reason` / `winner` / `loser` / `kyoku_idx` / `riichi_count`。`han` / `fu` / `yaku` / `hora_points` は後述の `hora` テーブルに移動済み。

理由は2種類ある。

| 実装していないカラム                                              | 理由                                                                                         |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `ryukyoku_reason`                                                 | **復元不可能**。`ryukyoku` イベントは `type` / `deltas` のみで、流局理由を判別する情報がない |
| `result_type` / `winner` / `loser` / `kyoku_idx` / `riichi_count` | 既存カラムから導出できるので冗長。対応関係は下表                                             |

| 欲しい情報     | 代わりに使うもの                                                                    |
| -------------- | ----------------------------------------------------------------------------------- |
| `result_type`  | `is_hora` / `is_ryukyoku`（排他。合計が総局数に一致）                               |
| `winner`       | `hora_winners`（List。ダブロンで2要素）                                             |
| `loser`        | `deltas` の最小要素の位置（`list.arg_min()`）。`hora_is_ron == True` のときのみ有効 |
| `riichi_count` | `num_riichi_players`                                                                |
| `kyoku_idx`    | `kyoku_seq`（対局内の局の連番、0始まり）                                             |

具体的なクエリ例は [`operations.md`](./operations.md) の「典型的な分析パターン」を参照（全て実データで動作確認済み）。

### `actions/` テーブル — 行動粒度

パス: `lake/silver/actions/source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet`（daily）

重複排除キー（`ActionSchema.Config.unique`）: `(game_id, kyoku_seq, event_seq)`

`game_to_action_records(events, game_id="")` で生成されるレコードに `game_id` / `source` / `game_date` / `year` / `month` を付与して書き出す。`pipeline/dagster_pipeline/to_records.py` に実装済みで、`silver_schema.py` の `ActionSchema` 経由で `actions` Dagster アセットとして書き出される。

BRIEFING.md が指摘する「Silver層でリーチ後放銃分析ができない」問題（`kyoku` テーブルにリーチ宣言順目・手牌・放銃者が存在しない）をこの1テーブルで全て解消できる。`action_type == "reach"` 行の `actor_tehai` から待ちを確定し、後続の `hora` 行と JOIN して順目×放銃確率を算出できる。

サイズ概算: 約5M行/年（12k games）。zstd圧縮後で500MB〜1GB/年程度。

主要カラム（`game_to_action_records` の出力と一致させる）:

| カラム                                           | 型                      | 説明                                                                                               |
| ------------------------------------------------ | ----------------------- | -------------------------------------------------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year`      |                         | `games` と同じ                                                                                     |
| `month`                                          | Int64                   | パーティションキー（1〜12）                                                                        |
| `kyoku_seq`                                      | Int64                   | 局の連番（0始まり）。`kyoku` / `hora` と同じ値（結合キー）                                         |
| `bakaze` / `kyoku` / `honba` / `kyotaku` / `oya` |                         | `kyoku` テーブルと同じ                                                                             |
| `oya_junme`                                      | Int64                   | イベント処理前の**親の打牌回数**（全員共通の局の進行度。旧 `junme`）。`kyoku.junme_final` / `riichi_junme` と同じ親基準 |
| `actor_junme`                                    | Int64 (nullable)        | イベントの `actor` **自身の**打牌済み回数（このイベント処理前、鳴かれた牌も数える）+ 1。`dahai` 行なら自分の何打目か、`tsumo` / 鳴き / `reach` 行なら「直後に行う自分の打牌が何打目か」。`actor` が `null` のイベント（`ryukyoku` など）は `null` |
| `event_seq`                                      | Int64                   | 局内イベント通し番号（全イベントをカウント）                                                       |
| `action_type`                                    | String                  | `tsumo`/`dahai`/`chi`/`pon`/`daiminkan`/`ankan`/`kakan`/`reach`/`reach_accepted`/`hora`/`ryukyoku` |
| `actor`                                          | Int64 (nullable)        |                                                                                                    |
| `target`                                         | Int64 (nullable)        |                                                                                                    |
| `pai`                                            | String (nullable)       | 正規化済みタイル                                                                                   |
| `tsumogiri`                                      | Boolean (nullable)      |                                                                                                    |
| `consumed`                                       | List[String] (nullable) | 鳴きで使用した牌                                                                                   |
| `is_double_ron`                                  | Boolean                 |                                                                                                    |
| `scores`                                         | List[Int64]             | イベント時点の点数（4人分）                                                                        |
| `remaining`                                      | Int64                   | 残り牌山枚数                                                                                       |
| `is_haitei_hotei`                                | Boolean                 |                                                                                                    |
| `dora_markers`                                   | List[String]            |                                                                                                    |
| `dora_count_in_hand`                             | Int64                   |                                                                                                    |
| `actor_tehai`                                    | List[String]            | 行動時の手牌（リーチ宣言時は宣言直前の14枚）                                                       |
| `actor_fuuro_count`                              | Int64                   |                                                                                                    |
| `actor_fuuro_types`                              | List[String]            |                                                                                                    |
| `all_kawa_lengths`                               | List[Int64]             | 各プレイヤーの捨て牌枚数                                                                           |
| `actor_riichi_index`                             | Int64 (nullable)        | リーチ宣言時の捨て牌インデックス                                                                   |
| `riichi_bitmask`                                 | Int64                   | リーチ中プレイヤーのビットマスク                                                                   |
| `ipatsu_bitmask`                                 | Int64                   | 一発有効プレイヤーのビットマスク                                                                   |
| `actor_in_riichi`                                | Boolean                 |                                                                                                    |
| `actor_wind`                                     | String (nullable)       | 行動者の自風                                                                                       |
| `is_chankan_rinshan`                             | Boolean                 |                                                                                                    |
| `is_tenchiho_actor`                              | Boolean (nullable)      |                                                                                                    |
| `outcome_is_hora`                                | Boolean                 | 局結果（end_kyoku でパッチ）                                                                       |
| `outcome_hora_winners`                           | List[Int64]             |                                                                                                    |
| `outcome_deltas`                                 | List[Int64]             |                                                                                                    |
| `outcome_delta_actor`                            | Int64 (nullable)        |                                                                                                    |
| `outcome_hora_han`                               | Int64 (nullable)        | `action_type = hora` の行のみ値あり。`hora` テーブルと同じ再計算値（評価失敗時は `null`）          |
| `outcome_hora_fu`                                | Int64 (nullable)        |                                                                                                    |
| `outcome_hora_yaku`                              | List[String]            | 同上。評価失敗・非 hora 行は `[]`                                                                  |
| `outcome_hora_points`                            | Int64 (nullable)        |                                                                                                    |
| `outcome_hora_verified`                          | Boolean (nullable)      | `hora` テーブルと同じ三値（`True` 一致 / `False` 不一致 / `null` 未検証）。**`action_type != hora` の行とダブロンの `hora` 行は `null`**                                 |

### `kawa/` テーブル — 河牌粒度

パス: `lake/silver/kawa/source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet`（monthly）

重複排除キー（`KawaSchema.Config.unique`）: `(game_id, kyoku_seq, player_id, discard_seq)`

`pipeline/dagster_pipeline/to_records.py` の `game_to_kawa_records(events, game_id="")` で生成されるレコードに `source` / `game_date` / `year` / `month` を付与し、`silver_schema.py` の `KawaSchema` で検証して `kawa` Dagster アセットとして書き出す。1行 = 打牌1枚。

`actions` テーブルの dahai 行と内容が一部重複するが、「牌ごとの鳴かれ率・現物・スジ」のみを分析したいクエリには `kawa` 単体が約10倍軽い（手牌などの重いカラムを持たない）。

| カラム                                      | 型                | 説明                                                 |
| ------------------------------------------- | ----------------- | ---------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                   | `games` と同じ                                       |
| `month`                                     | Int64             | パーティションキー（1〜12）                          |
| `kyoku_seq`                                 | Int64             | 局連番                                               |
| `bakaze` / `kyoku` / `honba`                |                   | `kyoku` テーブルと同じ。`kyoku` / `hora` との結合キー |
| `player_id`                                 | Int64             | プレイヤー座席（0〜3）                               |
| `discard_seq`                               | Int64             | プレイヤー内捨て牌連番（0始まり）                    |
| `tile`                                      | String            | 正規化済みタイル                                     |
| `event_seq`                                 | Int64             | 局内イベント通し番号                                 |
| `tsumogiri`                                 | Boolean           |                                                      |
| `is_riichi_discard`                         | Boolean           | リーチ宣言打牌か                                     |
| `was_called`                                | Boolean           | 後続で鳴かれたか                                     |
| `called_by`                                 | Int64 (nullable)  | 鳴いたプレイヤー（ロンは別途 `hora` テーブルで参照） |
| `call_type`                                 | String (nullable) | `chi`/`pon`/`daiminkan`                              |

**ロンは `was_called` / `called_by` / `call_type` に含めない。** 観測側の `KyokuStats.naki_calls`（`dagster_pipeline.observers`）は旧 `KawaState.get_naki_calls()` 相当の鳴き情報で、ロンも `"ron"` として含みうるが、ダブロン（1枚に和了者2人）や槍槓（ロン牌が河ではなく加槓牌）を1行の値で正しく表せないため、`game_to_kawa_records` で鳴き（chi/pon/daiminkan）だけに絞っている。

ロンされた牌は `hora` と `(game_id, kyoku_seq)` で JOIN し、「`target`（放銃者）のその局最後の打牌」として特定する。槍槓の場合だけはロン牌が河にないので、最後の打牌の `tile` と `hora_tile` が一致しない行を除外する。

```python
kawa = pl.scan_parquet("lake/silver/kawa/**/*.parquet", hive_partitioning=True)
hora = pl.scan_parquet("lake/silver/hora/**/*.parquet", hive_partitioning=True)
key = ["game_id", "kyoku_seq"]

last_discard = (
    kawa.sort("discard_seq")
    .group_by([*key, "player_id"])
    .agg(pl.all().last())
)
ron_discards = (
    hora.filter(pl.col("is_ron"))
    .join(last_discard, left_on=[*key, "target"], right_on=[*key, "player_id"])
    .filter(pl.col("tile") == pl.col("hora_tile"))  # 槍槓を除外
    .collect()
)
```

### `shanten/` テーブル — 打牌ごとのシャンテン数・有効牌

パス: `lake/silver/shanten/source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet`（monthly）

重複排除キー（`ShantenSchema.Config.unique`）: `(game_id, kyoku_seq, player_id, discard_seq)`。`kawa` と同じキー・同じ `event_seq` 採番なので、`kawa` と 1 対 1 で JOIN できる。

`pipeline/dagster_pipeline/to_records.py` の `game_to_shanten_records(events, game_id="")` で生成し、`ShantenSchema` で検証して `shanten` Dagster アセットとして書き出す。シャンテン数・有効牌の計算は `pipeline/dagster_pipeline/shanten.py`（`dagster_pipeline.shanten`。`riichienv.calculate_shanten` のラッパー。旧 `mjai.shanten`）が担う。1行 = 打牌1枚。

| カラム                                      | 型                      | 説明                                                                                         |
| ------------------------------------------- | ----------------------- | -------------------------------------------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                         | `games` と同じ                                                                               |
| `month`                                     | Int64                   | パーティションキー（1〜12）                                                                  |
| `kyoku_seq` / `bakaze` / `kyoku` / `honba`  |                         | `kawa` と同じ                                                                                |
| `player_id` / `discard_seq` / `event_seq`   | Int64                   | `kawa` と同じ                                                                                |
| `tile`                                      | String                  | 実際に切った牌（正規化済み）                                                                 |
| `is_riichi_discard`                         | Boolean                 | リーチ宣言打牌か                                                                             |
| `in_riichi`                                 | Boolean                 | リーチ後の打牌か（宣言打牌は `False`）。`True` の行は選択の余地がない                        |
| `shanten_haipai`                            | Int64                   | 配牌 13 枚のシャンテン数。その局・そのプレイヤーの全行に同じ値が入る                         |
| `shanten_before`                            | Int64                   | 打牌前（ツモ後・鳴き後の 3n+2 枚）のシャンテン数。最善の打牌をしたときの打牌後シャンテン数と同じ |
| `shanten_after`                             | Int64                   | 実際の打牌後（3n+1 枚）のシャンテン数。通常は `shanten_before <= shanten_after` で、`>` ならシャンテン戻し。**ただし打牌前が和了形（`shanten_before = -1`）の行は、どの牌を切っても `shanten_after = 0`（聴牌）になる**（`-1` に戻ることはない）。この行を「シャンテン戻し」と誤判定しないよう、比較には `max(shanten_before, 0)` を使う |
| `ukeire_tiles`                              | List[String]            | 打牌後の有効牌（引くとシャンテン数が下がる牌。赤なし表記）                                   |
| `ukeire_kinds`                              | Int64                   | 有効牌の種類数                                                                               |
| `ukeire_count`                              | Int64                   | 有効牌の**理論枚数**（4 − 打牌前の自分の手牌の枚数、の合計）                                 |
| `ukeire_count_visible`                      | Int64                   | 有効牌の**見え枚数**（4 − 見えている枚数、の合計）                                           |
| `best_ukeire_count`                         | Int64 (nullable)        | シャンテン数を保つ打牌の中で最大の理論枚数。`in_riichi` の行は `null`                        |
| `best_ukeire_count_visible`                 | Int64 (nullable)        | 同じ候補の中で最大の見え枚数（理論枚数が最大の打牌とは限らない）                             |
| `best_ukeire_discards`                      | List[String] (nullable) | 理論枚数が `best_ukeire_count` になる打牌（赤なし表記）                                      |

**定義の詳細**

- シャンテン数は通常形・七対子・国士無双の最小値（副露がある手では七対子・国士は考慮されない）。和了形は `-1`、聴牌は `0`
- 有効牌の判定には、自分の手で4枚使っている牌（5枚目）を含めない
- **理論枚数**は、切った牌を含む打牌前の 3n+2 枚を使用済みとして数える（天鳳の牌理と同じ）。副露・他家の河は考慮しない
- **見え枚数**は、自分の打牌前の手牌 + 全員の河（鳴かれた牌は1回だけ）+ 全員の副露で晒した牌（暗槓・加槓を含む）+ ドラ表示牌（カンドラ含む）を使用済みとして数える。その打牌の時点で見えていた牌が対象
- `best_*` の候補は「シャンテン数を保つ打牌」。打牌前が和了形（`shanten_before = -1`）のときは、`max(shanten, 0)`、つまり聴牌を保つ打牌群が候補になる（`evaluate_discards`。以前は和了形の打牌前手牌で `ValueError` になり、約12.6%の対局で `shanten` テーブルを生成できなかった）。チー・ポン直後は食い替え禁止牌（現物・筋。天鳳ルール）を候補から除く
- 赤五は通常の五と同じ種類として数える

**典型的な使い方**: 「受け入れ的にはこちらが最善だが別の牌を選んだ」打牌の抽出

```python
sh = pl.scan_parquet("lake/silver/shanten/**/*.parquet", hive_partitioning=True)
not_best = sh.filter(
    ~pl.col("in_riichi")
    & (pl.col("shanten_after") == pl.max_horizontal(pl.col("shanten_before"), 0))  # 和了形(-1)の打牌は聴牌(0)を保つ扱い
    & (pl.col("ukeire_count") < pl.col("best_ukeire_count"))
).collect()
```

`shanten_before` と `shanten_after` を直接比較するときは、和了形（`shanten_before = -1`）の行では必ず `shanten_after = 0` になる点に注意する。素朴に `shanten_after == shanten_before` とするとこれらの行が落ち、`shanten_after > shanten_before` とすると誤ってシャンテン戻しに数えられるので、上のように `max(shanten_before, 0)`（`pl.max_horizontal`）と比較する。

配牌シャンテン数で局を絞る場合は `discard_seq == 0` の行を使うと、局×プレイヤーで1行になる（その局で一度も打牌しなかったプレイヤーは行がない）。

計算コスト: 実測で約 0.16 ms/打牌（Bronze の読み込み・パースを除く）。月 60 万打牌程度なら 1〜2 分。

### `hora/` テーブル — 和了粒度

パス: `lake/silver/hora/source=tenhou/year=YYYY/month=MM/YYYY-MM-01.parquet`（monthly）

一意キー（`HoraSchema.Config.unique`）: `(game_id, kyoku_seq, hora_seq)`

`kyoku` テーブルは1局1行でダブルロンを表現できないため、和了情報は別テーブルとして切り出している。`kyoku` とは `(game_id, kyoku_seq)` で JOIN する（`kawa` / `actions` / `shanten` も同じ `kyoku_seq`）。`kyoku.hora_tile` / `hora_is_ron` はダブロンでは最初の和了者のみなので、和了ごとの値は必ずこのテーブルを使う。

`pipeline/dagster_pipeline/to_records.py` の `game_to_hora_records(result, events)` で生成されるレコードに `game_id` / `source` / `game_date` / `year` / `month` を付与して書き出す。

| カラム                                      | 型                | 説明                                                                |
| ------------------------------------------- | ----------------- | ------------------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                   | `games` と同じ                                                      |
| `month`                                     | Int64             | パーティションキー（1〜12）                                         |
| `kyoku_seq`                                 | Int64             | 対局内の局の連番（0始まり）。`kyoku` / `actions` と同じ値          |
| `hora_seq`                                  | Int64             | 同一局内の和了順（0始まり。ダブロンで 0, 1。`actions` の `hora` 行の出現順と一致） |
| `bakaze`                                    | String            | 場風（E/S/W/N）                                                     |
| `kyoku`                                     | Int64             | 局数（1〜4）                                                        |
| `honba`                                     | Int64             |                                                                     |
| `actor`                                     | Int64             | 和了者の座席（0〜3）                                                |
| `target`                                    | Int64             | ロン相手の座席（ツモ和了なら `actor` と同じ）                       |
| `is_ron`                                    | Boolean           | ロンなら `True`、ツモなら `False`                                   |
| `hora_tile`                                 | String (nullable) | 和了牌                                                              |
| `deltas`                                    | List[Int64]       | 点数変動（4人分、供託込み）                                         |
| `ura_dora`                                  | List[String]      | 裏ドラ牌（リーチ者のみ有効）                                        |
| `outcome_hora_han`                          | Int64 (nullable)  | 翻数。`riichienv` による再計算値。役満は 13 に丸める（ダブル役満も 13）が、役満でない数え役満は 13 を超えうる（実際の翻数のまま）。評価失敗（`YakuResult.error`）時は `null` |
| `outcome_hora_fu`                           | Int64 (nullable)  | 符数。評価失敗（`YakuResult.error`）時は `null`                     |
| `outcome_hora_yaku`                         | List[String]      | 役名リスト（日本語）。評価失敗時は `null` ではなく空リスト `[]`    |
| `outcome_hora_points`                       | Int64 (nullable)  | 素点（供託・積み棒を含まない）。評価失敗時は `null`                 |
| `outcome_hora_verified`                     | Boolean (nullable) | 三値。`True`=再計算した点数が `deltas` と厳密一致、`False`=不一致（翻数が不正確な可能性）、`null`=**未検証**（ダブロンは `deltas` が分割され検算できないため。評価失敗も含む） |
| `dora_count`                                | Int64 (nullable)  | ドラ枚数（手牌＋副露の全牌のうち、`dora_markers` の次牌と一致する枚数。カンドラ含む。表示牌が複数あれば表示牌ごとに加算）。役リストの「ドラ」は枚数を持たないのでこの列を使う |
| `aka_count`                                 | Int64 (nullable)  | 赤五（`0m`/`0p`/`0s`）の枚数。役満の和了でも実牌を数える（役リストには付かない）                |
| `ura_count`                                 | Int64 (nullable)  | 裏ドラ枚数（`ura_dora` 表示牌の次牌と一致する枚数）。リーチしていなければ 0 |

`dora_count` / `aka_count` / `ura_count` は役計算（`evaluate_hora`）の成否に依存せず、和了時の牌から直接数える（`no_win_shape` の行でも値がある）。赤五がドラでもある場合は `dora_count` と `aka_count` の両方に入る。`null` になるのは手牌情報なしで生成した場合（`game_to_hora_records(result)` を `events=None` で呼んだとき）だけで、通常の Silver では `null` にならない。

**`outcome_hora_verified` は三値**: `True`=一致、`False`=不一致、`null`=未検証。ダブロンの和了（1,452 行）は検算できないので `null`（以前は `False` で、不一致と区別できなかった）。翻数分布の集計では `filter(outcome_hora_verified == True)` して使う（`null` と `False` は除外される）。不一致だけを見たい場合は `filter(outcome_hora_verified == False)`、ダブロンを含めたい場合は `filter(outcome_hora_verified.is_null() | outcome_hora_verified)`。現在の実装では、実データの単独和了 108,140 件が全件 `outcome_hora_verified = True`（[`yaku-recalculation.md`](./yaku-recalculation.md) §3-C）。ダブロンの和了は検算できないため常に `null`。なお以前の実装・サンプルでの一致率 99.76% / 99.99% は過去の測定であり、現在の値ではない（§3-A・§3-B と、当時の残留不一致の原因は同ドキュメントの §3-B・§6）。

`outcome_hora_points` は和了者が受け取る合計の素点（積み棒・供託を含まない）で、`calculate_score(min(han, 13), fu, is_oya, is_tsumo, 0).total`（`_score_han`）で計算する。点数計算に使う翻数だけを 13 で頭打ちにする（天鳳は倍役満なし）ので、14 翻以上の数え役満でも `outcome_hora_han` には実際の翻数が残り、点数は役満の点数になる。

**評価失敗時の挙動**: `evaluate_hora` は例外を投げず、失敗を `YakuResult.error`（`no_win_shape`、牌が5枚目になる `ValueError` など）に入れて返す。この場合 `to_records.py` は例外として扱わないため警告ログは出ず、`outcome_hora_han` / `outcome_hora_fu` / `outcome_hora_points` は `null`、`outcome_hora_yaku` は空リスト `[]`（`null` ではない）、`outcome_hora_verified` は `null`（未検証。不一致の `False` とは区別する）になる。それ以外のカラム（`hora_hand` / `wait_*` など）は正常に出力される。`to_records.py` には `evaluate_hora` / `verify_against_deltas` が予期せず例外を投げた場合に警告ログ（`evaluate_hora failed at ...`）を出して継続する防御的な経路もあるが、両関数とも内部で例外を捕捉するため通常は到達しない。`riichienv` は pipeline の必須依存。

---

## Bronze→Silver 変換パイプラインの設計

### 責務の分離

変換パイプラインは以下の3層に分ける。

| 層                        | 担当                                                    | 理由                                                                     |
| ------------------------- | ------------------------------------------------------- | ------------------------------------------------------------------------ |
| **mjai-py**（ライブラリ） | パース・ゲーム状態計算・`list[dict]`への変換            | ロジックをI/Oから切り離してテスト可能にする                              |
| **pipeline/ スクリプト**  | ファイル探索・Parquet書き出し・バリデーション・パス管理 | プロジェクト固有の設定（パス・パーティション設計）はライブラリに入れない |
| **JupyterLab**            | Silver Parquetを読んで都度集計                          | Gold層を作らずに分析する                                                 |

mjai-pyにParquet書き出しを入れない理由: ライブラリがI/Oを持つと、将来Dagster等のオーケストレーターに移行する際にリネージ追跡やパーティション管理が機能しなくなる。また、ライブラリ自体のテスト・配布が難しくなる。

### バリデーション設計

Bronze→Silver 変換時のバリデーションは2段階で行う。

**Stage 1: Bronze行バリデーション（実装: `pipeline/dagster_pipeline/assets.py` の `_load_bronze_files()`）**

設計当初はPydantic discriminated unionで1行ずつ検証し、構造化エラーをquarantineに残す想定だったが、**実際の実装はもっと単純**。

1. 各行を `json.loads()` できるかだけチェックする。失敗した行は `{game_id}.bad-json.jsonl` に退避（元の行テキストのみ。Pydanticのエラー詳細は残らない）
2. JSONとして読めた行をまとめて `parse_mjson_lines()` → `process_game()` に渡し、**ファイル単位**で例外が出たら `{game_id}.parse-error.jsonl` にファイル全体を退避してそのファイルをスキップする

つまりquarantineの単位は「不正なJSON行」と「パース/ゲーム処理に失敗したファイル全体」の2種類で、Pydanticの行単位バリデーション（`ValidationError.errors()`の詳細付き）は行われていない。Bronze自体は変更しない。

**Stage 2: Silver DataFrameバリデーション（Pandera）**

Parquet書き出し前に DataFrame レベルのスキーマ検証を行う（列型・値域チェック）。

```python
import pandera.polars as pa

class SilverKyokuSchema(pa.DataFrameModel):
    bakaze: str = pa.Field(isin=["E", "S", "W", "N"])
    kyoku: int = pa.Field(ge=1, le=4)
    honba: int = pa.Field(ge=0)
    oya: int = pa.Field(ge=0, le=3)
    # ...

# with_row_index()を先に実行（drop_invalid_rows=Trueのインデックス不一致バグ回避）
validated_df = SilverKyokuSchema.validate(df.with_row_index(), lazy=True)
```

### quarantineパターン

バリデーション失敗行・失敗ファイルはBronzeからは削除せず、`lake/quarantine/` に退避する。

```
lake/quarantine/
└── tenhou/
    └── 2026/
        ├── 2026010100gm-00a9-0000-xxxx.bad-json.jsonl    # JSON構文不正だった行のみ
        └── 2026010200gm-00a9-0000-yyyy.parse-error.jsonl # parse/process失敗。ファイル全体を退避
```

現状は元の行テキストをそのまま残すだけで、構造化されたエラー詳細（Pydanticの `errors()` 等）は記録していない。原因を追うには `context.log` の警告メッセージ（Dagsterの実行ログ）を併せて見る必要がある。

---

## Parquetの書き込みオプション（推奨）

```python
import polars as pl

df.write_parquet(
    path,
    compression="zstd",
    statistics=True,        # 述語プッシュダウン最適化に必要
    row_group_size=100_000,
)
```

---

## Silver Parquet 書き込みの制約と注意点（過去の設計の経緯）

> **現在のアーキテクチャでは、この節が警告している問題は構造的に発生しない。** 以下は廃止された `pipeline/bronze_to_silver.py` 時代の制約と、それが現在の Dagster パーティション書き込み方式につながった経緯の記録。

旧 `bronze_to_silver.py` はテーブルごとに1つの Parquet ファイル（`source=*/year=*/data.parquet`）を持ち、追記のたびに「既存ファイルを読み込む → 新規行と `pl.concat` → 重複排除キーで `unique(keep="last")` → ファイル全体を書き直す」という read-concat-write 方式を取っていた。これは原子的でないため、複数プロセスが同じパーティションに同時書き込みすると後発プロセスが先発プロセスの成果を消す（lost update）。2026-08-04 にこれが実際に発生し、**130件の対局データが消失**した（`--limit` を使った分割実行が原因。消えたデータは `processed_ids.txt` には「処理済み」として残ったため、サイレントな欠損になった）。

現在の `pipeline/dagster_pipeline/io_managers.py`（`ParquetIOManager`）は、**パーティション（日次 `actions` / 月次 `games`・`kyoku`・`hora`・`kawa`・`shanten`）ごとに別ファイル**を書き、そのパーティションを単純に上書きする。既存ファイルを読み込んで結合することがないため、read-concat-write 特有の lost update は原理的に起きない。並行実行時の安全性は Dagster 側のランコンカレンシー制御に委ねられている（詳細未検証。複数パーティションを同時に materialize する場合は Dagster のドキュメントを確認すること）。

重複排除は現状 `ActionSchema.Config.unique = ["game_id", "kyoku_seq", "event_seq"]`（Pandera レベルの一意性検証）のみが明示的に実装されている。他テーブルの重複排除キーの設計意図は以下（Pandera での強制はまだ無い）。

| テーブル  | 想定される重複排除キー                   | 理由                                                   |
| --------- | ---------------------------------------- | ------------------------------------------------------ |
| `games`   | `game_id`                                | 1対局 = 1行                                            |
| `kyoku`   | `(game_id, kyoku_seq)`                   | 1対局に複数局あるため `game_id` だけでは一意にならない（Pandera で強制済み） |
| `hora`    | `(game_id, kyoku_seq, hora_seq)`         | ダブロンは hora_seq が 0,1（Pandera で強制済み）       |
| `actions` | `(game_id, kyoku_seq, event_seq)`        | 局内イベント通し番号で一意（Pandera で強制済み）       |
| `kawa`    | `(game_id, kyoku_seq, player_id, discard_seq)` | プレイヤーごとの打牌連番で一意（Pandera で強制済み） |
| `shanten` | `(game_id, kyoku_seq, player_id, discard_seq)` | `kawa` と同じ（Pandera で強制済み） |

**`(bakaze, kyoku, honba)` で局を特定する場合は `bakaze` を省いてはならない。** `(game_id, kyoku, honba)` だと東1局・南1局・西1局が同じキーになって衝突する（旧パイプラインの実データ検証で129,179行が89,321行まで潰れ、約4万行が消失することを確認済み）。

---

## レイヤー間の変換ツール

| 変換                                            | ツール                                          | 実装状況                     |
| ----------------------------------------------- | ----------------------------------------------- | ---------------------------- |
| tenhou.net → Bronze                             | `tenhou-scraper` (Rust, 外部プロジェクト)       | 実装済み                     |
| Bronze → Silver（バリデーション + Parquet変換） | `pipeline/dagster_pipeline`（Dagster アセット） | 実装済み                     |

### `pipeline/dagster_pipeline` の実装方針

- `games` / `kyoku` / `hora` / `actions` / `kawa` / `shanten` の各 `@asset`（`pipeline/dagster_pipeline/assets.py`）が `mjai-py` の `parse_mjson_lines()` と、pipeline 内の `dagster_pipeline.processor.process_game()`（旧 `mjai.process_game`）を呼び出し、その結果を同じ `pipeline/` 内の `to_records.py` の `game_to_*_records()` でレコード化する
- Pydantic によるBronze行バリデーション → quarantine退避（`TSUMOLAKE_QUARANTINE_ROOT`）
- Polarsで `pl.DataFrame(records)` → タイル表記を `0m` 系に正規化（`RED_FIVE_MAP`） → Pandera検証（`silver_schema.py`） → `write_parquet()`
- `ParquetIOManager`（`pipeline/dagster_pipeline/io_managers.py`）がHiveパーティション形式（`source=tenhou/year=YYYY/month=MM/`）でパーティションごとに1ファイル書き出し
- 増分処理はDagsterのパーティション単位マテリアライズに委ねる（`processed_ids.txt` のような独自の仕組みは無い）

---

## ストレージサイズ見積もり

| レイヤー | テーブル               | 行数目安   | サイズ目安       |
| -------- | ---------------------- | ---------- | ---------------- |
| Bronze   | MJSON（天鳳2009-2026） | 250万対局  | 約12GB（既存）   |
| Silver   | `games`                | 250万行    | 数十MB           |
| Silver   | `kyoku`                | 〜2500万行 | 数百MB           |
| Silver   | `hora`                 | 〜11万行   | 数十MB           |
| Silver   | `actions`              | 約5M行/年  | 500MB〜1GB/年    |
| Silver   | `kawa`                 | 約700万行/年（推定） | —      |
| Silver   | `shanten`              | 約700万行/年（推定、`kawa` と同数） | — |
