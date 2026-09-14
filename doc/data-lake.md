# データレイク設計

TsumoLakeのストレージ設計方針。**ファイルベースの二層構造（Bronze / Silver）**をベースとし、JupyterLab + Polars / DuckDB で直接分析できる構造にする。

## 設計方針

- **DBはメタデータ管理のみ**: SQLite（`tenhou.db`）は変換進捗・ゲームIDの重複管理に留める
- **分析はDuckDB一本**: Bronze/Silver ともにDuckDBがParquetおよびgzip JSONを直接クエリできる
- **無理に三層にしない**: 都度集計できるものはノートブックで計算。再計算コストが高い場合のみ Parquet にキャッシュする

## 対象データソース: 天鳳のみ

TsumoLake が扱うのは**天鳳（Tenhou）の対局ログのみ**。

### 雀魂（Mahjong Soul）に対応しない理由

雀魂のログを取得する手段が現実的に確保できていない。雀魂は天鳳のようにログのインデックスが公開されておらず、対局IDの収集に Amae-Koromo API、ログ本体の取得にアカウント認証を伴う WebSocket RPC が必要で、レートリミット違反はアカウントBANのリスクを伴う。**取得の目処が立っていないため、雀魂はデータレイクの対象範囲外とする。**

`tenhou-to-mjai`（Rust）側には `majsoul` サブコマンドが存在するが、**TsumoLake のデータレイクとしては使わない**。サブリポジトリのコード自体はそのまま残してあるが、`lake/` にも `pipeline/` にも雀魂由来のデータは入らない。`pipeline/bronze_to_silver.py` の `--source` は `tenhou` のみを受け付ける。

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

- mjai-ts（Node.js）を呼び出すシャンテン数・有効牌計算（全局処理で数時間）
- 毎回待ちたくない定番クエリのキャッシュ

「Gold」という名前を使わず `lake/cache/` と呼ぶことで、「分析の起点となる正規化済みテーブル（Silver）」と「再計算コスト削減のためのキャッシュ」の違いを明確にする。

## レイヤー構成

```
┌───────────────────────────────────────────────────────────────────┐
│  Bronze  lake/bronze/                                              │
│  元データをそのまま保持。gzip圧縮MJSON。                           │
│  再取得コストが高いため絶対に削除・変更しない。                    │
│  生成ツール: tenhou-scraper (Rust)                                 │
└────────────────────────────┬──────────────────────────────────────┘
                             │ pipeline/bronze_to_silver.py
                             │   1. Pydantic v2 で1行ずつスキーマ検証
                             │   2. 失敗行を lake/quarantine/ へ退避
                             │   3. 正常分を Polars DataFrame に変換
                             │   4. タイル表記を統一（5mr→0m 等）
                             │   5. Parquet として書き出し
                             ▼
┌───────────────────────────────────────────────────────────────────┐
│  Silver  lake/silver/                                              │
│  Parquet化・タイル表記統一済み。分析の主な起点。                   │
│  games / kyoku / dahai / action の4テーブル（Hiveパーティション）  │
│  mjai-py の game_to_*_records() を使って生成                       │
└───────────────────────────────────────────────────────────────────┘
                             │ JupyterLab + Polars / DuckDB で都度集計
                             │ （Gold レイヤーは設けない）
                             ▼
          ┌──────────────────────────────────────┐
          │  cache  lake/cache/                   │
          │  再計算コストが高い派生値のみ保存      │
          │  例: シャンテン数（mjai-ts呼び出し）   │
          │  ※ 必要になってから作る               │
          └──────────────────────────────────────┘
```

### cacheについて

Goldレイヤーは設けない（理由は上述）。計算コストが高い派生値のみ `lake/cache/` にParquetとして保存する。

現時点で想定されるキャッシュ対象:

- シャンテン数推移（mjai-ts呼び出しが必要なため全局処理に時間がかかる）

---

## ディレクトリ構造

目標とする構造（`△` は未実装）。

```
lake/
├── bronze/                           # △ Bronze: 元データ
│   └── tenhou/
│       └── YYYY/MM/DD/
│               └── {game_id}.mjson
│
├── silver/                           # Silver: 正規化Parquet（分析の主起点）
│   ├── games/                        # ✓ 対局粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet
│   ├── kyoku/                        # ✓ 局粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet
│   ├── hora/                         # ✓ 和了粒度（monthly）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet
│   ├── actions/                      # ✓ 行動粒度（daily）
│   │   └── source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet
│   └── events/                       # △ イベント粒度（廃止・actions に統合）
│
├── cache/                            # △ 計算コスト高い派生値のキャッシュ（任意）
│   └── shanten/year=YYYY/data.parquet
│
├── quarantine/                       # ✓ バリデーション失敗行
│   └── tenhou/YYYY/{game_id}.jsonl
│
└── meta/
    ├── processed_ids.txt             # ✓ 処理済み game_id（増分処理用）
    ├── tenhou.db                     # △ 変換進捗SQLite（パイプライン管理専用）
    └── catalog.json                  # △ スキーマ定義
```

**現状の実体**（2026-08-05 時点）は `silver/games`・`silver/kyoku`・`quarantine/`・`meta/processed_ids.txt` のみ。Bronze は `lake/` の外の `2026-tenho-logs/` に置かれたままで、`lake/bronze/` へのパーティション配置は未実装（`pipeline.md` のロードマップ参照）。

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

ただし `han` / `fu` / `yaku` / `hora_points` については、**イベント列から再計算できる**。houou 牌譜の `start_kyoku.tehais` は4人全員の配牌が開示されているため（2,000ファイルの全 `start_kyoku` で確認、マスクは0件）、手牌を復元して役計算にかけられる。[RiichiEnv](https://github.com/smly/RiichiEnv) を使った実測一致率は単一和了局で **99.99%**（詳細は [`yaku-recalculation.md`](./yaku-recalculation.md)）。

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

`pipeline/bronze_to_silver.py` は現状**非圧縮のみを前提**にしている（`path.read_text()`）。圧縮ファイルを扱う場合は要修正。

---

## Silver レイヤー

**目的**: Bronzeを分析しやすいParquetに変換。タイル表記を統一する。mjai-tsによる計算値は含まない。

### Silver のパーティション構造

Silver は全テーブル共通で Hive パーティション `source=tenhou/year=YYYY/month=MM/` を採用する。`year=` / `month=` をディレクトリ階層で持つことで、Polars の `hive_partitioning=True` で述語プッシュダウンが効く。テーブル間の差はファイル粒度（daily / monthly）のみ。

| テーブル  | パーティション定義            | ファイルパス                                          | 粒度    |
| --------- | ----------------------------- | ----------------------------------------------------- | ------- |
| `actions` | `DailyPartitionsDefinition`   | `source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet` | daily   |
| `games`   | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet`    | monthly |
| `kyoku`   | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet`    | monthly |
| `hora`    | `MonthlyPartitionsDefinition` | `source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet`    | monthly |

`actions` だけ daily なのは行動粒度の行数が大きく（約5M行/年）、月単位ファイルにすると1ファイルが重くなりすぎるため。games/kyoku/hora は月単位でも十分に軽い。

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

Silver以降では **`0m`, `0p`, `0s`** に統一する（mjai-tsと揃える）。

```python
RED_FIVE_MAP = {"5mr": "0m", "5pr": "0p", "5sr": "0s"}

def normalize_tile(pai: str | None) -> str | None:
    if pai is None:
        return None
    return RED_FIVE_MAP.get(pai, pai)
```

### `games/` テーブル — 対局粒度（実装済み）

以下は `lake/silver/games/source=tenhou/year=2026/data.parquet` の**実測スキーマ**（12,188行）。

| カラム         | 型           | 説明                                             |
| -------------- | ------------ | ------------------------------------------------ |
| `game_id`      | String       | 対局ID（天鳳ID）                                 |
| `source`       | String       | `tenhou`（現状これのみ）                         |
| `game_date`    | String       | `YYYYMMDD`。**Date型ではない**                   |
| `year`         | Int64        | パーティションキーと同値                         |
| `player_names` | List[String] | 座席順（0〜3）                                   |
| `final_scores` | List[Int64]  | 最終点数                                         |
| `final_ranks`  | List[Int64]  | 最終順位（1〜4）                                 |
| `num_kyoku`    | Int64        | 総局数                                           |
| `room_id`      | String       | 天鳳のログタイプ（例: `00a9`）。**数値ではない** |
| `aka_flag`     | Boolean      | 赤五ルール                                       |

### `kyoku/` テーブル — 局粒度（実装済み）

実測スキーマ（129,179行）。`game_to_kyoku_records()` の返り値に `game_id` / `source` / `game_date` / `year` を付与したもの。

| カラム                                      | 型                 | 説明                                    |
| ------------------------------------------- | ------------------ | --------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                    | `games` と同じ                          |
| `bakaze`                                    | String             | 場風（E/S/W/N）。**重複排除キーの一部** |
| `kyoku`                                     | Int64              | 局数（1〜4）                            |
| `honba`                                     | Int64              |                                         |
| `kyotaku`                                   | Int64              | 局開始時の供託本数                      |
| `oya`                                       | Int64              | 親の座席（0〜3）                        |
| `scores_before`                             | List[Int64]        | 局開始時点数                            |
| `scores_after`                              | List[Int64]        | 局終了時点数                            |
| `is_hora`                                   | Boolean            | 和了で終局したか                        |
| `is_ryukyoku`                               | Boolean            | 流局で終局したか                        |
| `dora_markers`                              | List[String]       | ドラ表示牌（カンドラ含む）              |
| `ura_dora_markers`                          | List[String]       | 裏ドラ表示牌                            |
| `junme_final`                               | Int64              | 終局時の巡目                            |
| `num_riichi_players`                        | Int64              | 局内リーチ人数（0〜3）                  |
| `riichi_player_ids`                         | List[Int64]        | リーチした座席（宣言順）                |
| `num_kans`                                  | Int64              | 局内のカン数                            |
| `total_discards`                            | Int64              | 局内の総打牌数                          |
| `deltas`                                    | List[Int64]        | 点数変動（4人分）                       |
| `hora_tile`                                 | String (nullable)  | 和了牌                                  |
| `hora_is_ron`                               | Boolean (nullable) | ロンなら `True`、ツモなら `False`       |
| `hora_winners`                              | List[Int64]        | 和了者の座席（ダブロンで2要素）         |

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
| `kyoku_idx`    | `(bakaze, kyoku, honba)` でソートすれば順序が決まる                                 |

具体的なクエリ例は [`analysis-guide.md`](./analysis-guide.md) の「典型的な分析パターン」を参照（全て実データで動作確認済み）。

### `actions/` テーブル — 行動粒度（未実装・P0）

パス: `lake/silver/actions/source=tenhou/year=YYYY/month=MM/YYYY-MM-DD.parquet`（daily）

重複排除キー: `(game_id, bakaze, kyoku, honba, event_seq)`

`game_to_action_records(result, events)` で生成されるレコードに `game_id` / `source` / `game_date` / `year` を付与して書き出す。**`to_records.py` に実装済み**だが `silver_schema.py` にスキーマがなく、`bronze_to_silver.py` からの書き出しも未実装。

BRIEFING.md が指摘する「Silver層でリーチ後放銃分析ができない」問題（`kyoku` テーブルにリーチ宣言順目・手牌・放銃者が存在しない）をこの1テーブルで全て解消できる。`action_type == "reach"` 行の `actor_tehai` から待ちを確定し、後続の `hora` 行と JOIN して順目×放銃確率を算出できる。

サイズ概算: 約5M行/年（12k games）。zstd圧縮後で500MB〜1GB/年程度。

主要カラム（`game_to_action_records` の出力と一致させる）:

| カラム                                           | 型                      | 説明                                                                                               |
| ------------------------------------------------ | ----------------------- | -------------------------------------------------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year`      |                         | `games` と同じ                                                                                     |
| `kyoku_seq`                                      | Int64                   | 局の連番（0始まり）。重複排除キー補完用                                                            |
| `bakaze` / `kyoku` / `honba` / `kyotaku` / `oya` |                         | `kyoku` テーブルと同じ                                                                             |
| `junme`                                          | Int64                   | 巡目                                                                                               |
| `event_seq`                                      | Int64                   | 局内イベント通し番号（全イベントをカウント）                                                       |
| `action_type`                                    | String                  | `tsumo`/`dahai`/`chi`/`pon`/`daiminkan`/`ankan`/`kakan`/`reach`/`reach_accepted`/`hora`/`ryukyoku` |
| `actor`                                          | Int64 (nullable)        |                                                                                                    |
| `target`                                         | Int64 (nullable)        |                                                                                                    |
| `pai`                                            | String (nullable)       | 正規化済みタイル                                                                                   |
| `tsumogiri`                                      | Boolean (nullable)      |                                                                                                    |
| `consumed`                                       | List[String] (nullable) | 鳴きで使用した牌                                                                                   |
| `is_double_ron`                                  | Boolean                 |                                                                                                    |
| `scores`                                         | List[Int32]             | イベント時点の点数（4人分）                                                                        |
| `remaining`                                      | Int64                   | 残り牌山枚数                                                                                       |
| `is_haitei_hotei`                                | Boolean                 |                                                                                                    |
| `dora_markers`                                   | List[String]            |                                                                                                    |
| `dora_count_in_hand`                             | Int64                   |                                                                                                    |
| `actor_tehai`                                    | List[String]            | 行動時の手牌（リーチ宣言時は宣言直前の14枚）                                                       |
| `actor_fuuro_count`                              | Int64                   |                                                                                                    |
| `actor_fuuro_types`                              | List[String]            |                                                                                                    |
| `all_kawa_lengths`                               | List[Int8]              | 各プレイヤーの捨て牌枚数                                                                           |
| `actor_riichi_index`                             | Int64 (nullable)        | リーチ宣言時の捨て牌インデックス                                                                   |
| `riichi_bitmask`                                 | Int64                   | リーチ中プレイヤーのビットマスク                                                                   |
| `ipatsu_bitmask`                                 | Int64                   | 一発有効プレイヤーのビットマスク                                                                   |
| `actor_in_riichi`                                | Boolean                 |                                                                                                    |
| `actor_wind`                                     | String (nullable)       | 行動者の自風                                                                                       |
| `is_chankan_rinshan`                             | Boolean                 |                                                                                                    |
| `is_tenchiho_actor`                              | Boolean (nullable)      |                                                                                                    |
| `outcome_is_hora`                                | Boolean                 | 局結果（end_kyoku でパッチ）                                                                       |
| `outcome_hora_winners`                           | List[Int8]              |                                                                                                    |
| `outcome_deltas`                                 | List[Int32]             |                                                                                                    |
| `outcome_delta_actor`                            | Int32 (nullable)        |                                                                                                    |
| `outcome_hora_han`                               | Int32 (nullable)        |                                                                                                    |
| `outcome_hora_fu`                                | Int32 (nullable)        |                                                                                                    |
| `outcome_hora_yaku`                              | List[String] (nullable) |                                                                                                    |
| `outcome_hora_points`                            | Int32 (nullable)        |                                                                                                    |
| `outcome_hora_verified`                          | Boolean                 |                                                                                                    |

### `kawa/` テーブル — 河牌粒度（未実装・P1）

パス: `lake/silver/kawa/source=<source>/year=<year>/data.parquet`

重複排除キー: `(game_id, kyoku_seq, player_id, discard_seq)`

`game_to_kawa_records(result, events)` で生成。`to_records.py` に実装済み。

`actions` テーブルの dahai 行と内容が一部重複するが、「牌ごとの鳴かれ率・現物・スジ」のみを分析したいクエリには `kawa` 単体が約10倍軽い（手牌などの重いカラムを持たない）。

| カラム                                      | 型                | 説明                                                 |
| ------------------------------------------- | ----------------- | ---------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                   | `games` と同じ                                       |
| `kyoku_seq`                                 | Int64             | 局連番                                               |
| `player_id`                                 | Int64             | プレイヤー座席（0〜3）                               |
| `discard_seq`                               | Int64             | プレイヤー内捨て牌連番（0始まり）                    |
| `tile`                                      | String            | 正規化済みタイル                                     |
| `event_seq`                                 | Int64             | 局内イベント通し番号                                 |
| `tsumogiri`                                 | Boolean           |                                                      |
| `is_riichi_discard`                         | Boolean           | リーチ宣言打牌か                                     |
| `was_called`                                | Boolean           | 後続で鳴かれたか                                     |
| `called_by`                                 | Int64 (nullable)  | 鳴いたプレイヤー（ロンは別途 `hora` テーブルで参照） |
| `call_type`                                 | String (nullable) | `chi`/`pon`/`daiminkan`                              |

### `events/` テーブル — イベント粒度（廃止・`actions` に置換）

> **廃止**: このテーブルは `actions/` テーブルに置換された。以下は歴史的な設計案。

大容量になるため**一括生成は非推奨**。特定年・特定分析の必要時のみ生成する。以下は設計案であり、**まだ実装していない**。

| カラム          | 型                 | 説明                           |
| --------------- | ------------------ | ------------------------------ |
| `game_id`       | String             |                                |
| `source`        | String             |                                |
| `game_date`     | String             |                                |
| `kyoku_idx`     | Int8               |                                |
| `turn_in_kyoku` | Int16              |                                |
| `event_seq`     | Int32              | 対局内イベント通し番号         |
| `event_type`    | String             | `tsumo`, `dahai`, `pon`, etc.  |
| `actor`         | Int8 (nullable)    |                                |
| `target`        | Int8 (nullable)    |                                |
| `pai`           | String (nullable)  | 正規化済みタイル               |
| `tsumogiri`     | Boolean (nullable) |                                |
| `scores_0..3`   | Int32              | イベント時点の各プレイヤー点数 |

なお `mjai-py` には `game_to_dahai_records()` / `game_to_hora_records()` が実装済みで、これらを使えば打牌粒度・和了粒度のテーブルは作れる。

### `hora/` テーブル — 和了粒度（パイプライン未実装、ライブラリ側は完了）

パス: `lake/silver/hora/source=tenhou/year=YYYY/month=MM/YYYY-MM.parquet`（monthly）

重複排除キー: `(game_id, bakaze, kyoku, honba, actor)`

`kyoku` テーブルは1局1行でダブルロンを表現できないため、和了情報は別テーブルとして切り出している。`kyoku` とは `(game_id, bakaze, kyoku, honba)` で JOIN する。

`game_to_hora_records(result, events)` で生成されるレコードに `game_id` / `source` / `game_date` / `year` を付与して書き出す。

| カラム                                      | 型                      | 説明                                                                |
| ------------------------------------------- | ----------------------- | ------------------------------------------------------------------- |
| `game_id` / `source` / `game_date` / `year` |                         | `games` と同じ                                                      |
| `bakaze`                                    | String                  | 場風（E/S/W/N）                                                     |
| `kyoku`                                     | Int64                   | 局数（1〜4）                                                        |
| `honba`                                     | Int64                   |                                                                     |
| `actor`                                     | Int64                   | 和了者の座席（0〜3）                                                |
| `target`                                    | Int64                   | ロン相手の座席（ツモ和了なら `actor` と同じ）                       |
| `is_ron`                                    | Boolean                 | ロンなら `True`、ツモなら `False`                                   |
| `hora_tile`                                 | String (nullable)       | 和了牌                                                              |
| `deltas`                                    | List[Int64]             | 点数変動（4人分、供託込み）                                         |
| `ura_dora`                                  | List[String]            | 裏ドラ牌（リーチ者のみ有効）                                        |
| `outcome_hora_han`                          | Int32 (nullable)        | 翻数。`riichienv` による再計算値。評価失敗時は `null`               |
| `outcome_hora_fu`                           | Int32 (nullable)        | 符数。評価失敗時は `null`                                           |
| `outcome_hora_yaku`                         | List[String] (nullable) | 役名リスト（日本語）。評価失敗時は空リスト                          |
| `outcome_hora_points`                       | Int32 (nullable)        | 素点（供託・積み棒を含まない）。評価失敗時は `null`                 |
| `outcome_hora_verified`                     | Boolean                 | `deltas` と厳密一致したか。`False` の行は翻数が不正確な可能性がある |

**`outcome_hora_verified` の使い方**: 翻数分布の集計では `filter(outcome_hora_verified == True)` してから使う。一致率は単一和了局で約 **99.76%**（副露あり 99.90%・門前 99.64%）。残留不一致の原因と詳細は [`yaku-recalculation.md`](./yaku-recalculation.md) §3-B・§6 を参照。

`riichienv` がインストールされていない環境では `outcome_hora_*` カラムが全 `null` になるが、それ以外のカラムは正常に出力される（縮退設計）。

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

**Stage 1: Bronze行バリデーション（Pydantic v2）**

MJSONの各行をPydantic discriminated unionで1行ずつ検証する。失敗した行はquarantineに退避し、変換処理は続行する（1行の失敗でファイル全体をスキップしない）。

```python
from pydantic import TypeAdapter, ValidationError
from mjai.types.events import Event  # discriminated union

# TypeAdapterはループ外で一度だけ生成（ループ内で毎回作るとパフォーマンスペナルティが大きい）
_adapter = TypeAdapter(Event)

valid_events = []
quarantine_rows = []

for line_no, line in enumerate(lines):
    try:
        event = _adapter.validate_json(line)
        valid_events.append(event)
    except ValidationError as e:
        quarantine_rows.append({
            "source_file": str(path),
            "line_no": line_no,
            "raw": line,
            "errors": e.errors(),
        })
```

失敗行は `lake/quarantine/{source}/{year}/{game_id}.jsonl` として保存する。Bronze自体は変更しない。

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

バリデーション失敗行はBronzeからは削除せず、`lake/quarantine/` に退避する。

```
lake/quarantine/
└── tenhou/
    └── 2026/
        └── 2026010100gm-00a9-0000-xxxx.jsonl   # 1行ずつJSON + エラー詳細
```

quarantineファイルには元の行テキストとPydanticのエラー詳細を記録する。これにより「バリデーション失敗の傾向分析」や「スキーマ変更後の再処理」が可能になる。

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

## Silver Parquet 書き込みの制約と注意点

`pipeline/bronze_to_silver.py` の `_write_parquet()` は増分処理（複数回に分けた実行）に対応しているが、その実現方法に構造的な制約がある。**この節を読まずに並行実行しないこと。**

### 追記方式の仕組み

polars の `write_parquet()` は**追記しない。常に既存ファイルを上書きする**。Parquet はフッターにメタデータを持つ形式のため、ファイル末尾へのバイト追記ができない。

そのため `_write_parquet()` は **read-concat-write** 方式で追記を模擬している。

```
既存 Parquet を読み込む
        ↓  pl.concat([existing, new], how="diagonal_relaxed")
重複排除キーで unique(keep="last")
        ↓
ファイル全体を書き直す
```

`how="diagonal_relaxed"` はカラム構成やdtypeが多少ずれても結合できるようにするためのもの（スキーマ変更後の再処理を通すため）。`keep="last"` なので**同じキーの行が既存側と新規側にある場合は新規側で上書きされる**。再処理でレコード内容を修正したい場合はこの挙動に依存できる。

### 重複排除キー

キーはテーブルごとに異なる。`bronze_to_silver.py` の冒頭で定数として定義している。

| テーブル  | 重複排除キー                               | 理由                                                   |
| --------- | ------------------------------------------ | ------------------------------------------------------ |
| `games`   | `game_id`                                  | 1対局 = 1行                                            |
| `kyoku`   | `(game_id, bakaze, kyoku, honba)`          | 1対局に複数局あるため `game_id` だけでは一意にならない |
| `hora`    | `(game_id, bakaze, kyoku, honba, actor)`   | ダブロン時も actor が異なるので衝突しない              |
| `actions` | `(game_id, kyoku_seq, event_seq)`          | 局内イベント通し番号で一意                             |
| `dahai`   | `(game_id, kyoku_seq, actor, discard_seq)` | 同局同actorの打牌連番                                  |

**`kyoku` で `bakaze` を省いてはならない。** `(game_id, kyoku, honba)` だと東1局・南1局・西1局が同じキーになって衝突する。実データ（12,188対局）で検証すると 129,179 行が 89,321 行まで潰れ、**約4万行がサイレントに消失する**。`bakaze` を含めると 129,179 行すべてが一意になる。

キー列がDataFrameに存在しない場合、`_write_parquet()` は黙って全カラム unique にフォールバックせず例外を投げる。スキーマ変更でカラム名が変わったときに気付けるようにするため。

### 並行実行が危険な理由

**read-concat-write は原子的でない。** 読み込みと書き込みの間に他プロセスの書き込みが挟まると、後から書いたプロセスが前のプロセスの成果を消す（lost update）。

```
プロセスA: read(12,000行) ──── concat(+10) ──── write(12,010行)
プロセスB:      read(12,000行) ──── concat(+10) ──── write(12,010行)
                                                     ↑ Aの10行が消える
```

さらに悪いことに、`processed_ids.txt` には両プロセス分のIDが記録されるため、**消えたデータは「処理済み」扱いになって再処理されない**。サイレントなデータ欠損になる。

#### 実際の事故（2026-08-04）

この方式が原因で **130件の対局データが消失**した。

1. `--limit` を使って複数回に分けて変換を実行
2. 後の実行が読み込んだ時点のスナップショットに自分の分を足して書き戻したため、先の実行分（ソート順100〜229番目の連続130件）が上書きで消えた
3. 消えた130件は `processed_ids.txt` に残っていたため、その後の全件実行でもスキップされ続けた
4. Parquet の行数が 12,058 行（全12,188件中）で止まっていることで発覚

復旧手順は後述の「事故が起きた場合の復旧手順」を参照。

**現状は逐次実行が前提。** 同じパーティション（`source=*/year=*/data.parquet`）に対して2つ以上のプロセスを同時に走らせないこと。ファイルロックもトランザクションもない。

### データ量が増えたときの問題

追記のたびに全件を読み込んで書き直すため、**1回の追記コストがファイルサイズに比例して線形に増加する**。追記する行数が10行でも、既存が100万行あれば100万行の読み書きが発生する。

現状の規模では問題にならない。

| テーブル | 行数    | サイズ |
| -------- | ------- | ------ |
| `games`  | 12,188  | 0.3 MB |
| `kyoku`  | 129,179 | 3.1 MB |

ただし天鳳全期間（2009-2026、約250万対局）まで広げると `kyoku` は数千万行・数百MB規模になり、1回の追記に無視できない時間とメモリを要する。**その規模に踏み込む前に次節の構造へ移行すること。**

### 将来の改善案（推奨構造）

日付単位でファイルを分割し、読み込み側は glob で束ねる。

```
lake/silver/kyoku/source=tenhou/year=2026/
├── data-20260101.parquet
├── data-20260102.parquet
└── ...
```

読み込みは Hive パーティションと併用できる。

```python
import polars as pl

lf = pl.scan_parquet("lake/silver/kyoku/source=tenhou/year=*/data-*.parquet")
```

利点:

- **追記が「新しいファイルを1つ書く」だけになり、既存ファイルを読まない** — 追記コストが既存データ量に依存しなくなる
- **日付単位で並行実行できる** — 異なる日付なら書き込み先ファイルが衝突しないので lost update が原理的に起きない
- **再処理も日付単位で済む** — 1日分の修正で年全体を書き直す必要がない

分析側のクエリは `scan_parquet` の glob で透過的に扱えるため、テーブル定義や集計コードの変更は不要。

### 事故が起きた場合の復旧手順

上書き事故の本質的な問題は、**Parquet からは消えているのに `processed_ids.txt` には残っている**という不整合。この状態では通常の再実行がスキップしてしまうため、まず整合性を回復させる。

`--repair` フラグが `processed_ids.txt` から「実際には Silver に無いID」を除去する。

```bash
cd mjai-py
uv run python ../pipeline/bronze_to_silver.py --output ../lake --repair
```

除去対象は2種類。

1. `lake/quarantine/` に退避された `game_id`（バリデーション失敗分の再試行）
2. `lake/silver/games/` の Parquet に存在しない `game_id`（上書き事故などによる消失分）

実行すると件数が表示される。

```
processed_ids: 12188 件 / silver/games: 12058 件
  quarantine 由来の除去対象: 0 件
  Parquet 未存在の除去対象: 130 件
processed_ids から 130 件を除去 (12188 → 12058 件)
```

その後、通常の変換を再実行すれば欠落分だけが処理されて復旧する。

```bash
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake --source tenhou --year 2026
```

`--repair` は冪等。不整合がなければ「修復対象なし」と表示して何もしない。定期的に実行して欠損の有無を確認する用途にも使える。

復旧後は行数がBronze側のファイル数と一致することを確認する。

```python
import polars as pl
from pathlib import Path

g = pl.read_parquet("lake/silver/games/source=tenhou/year=2026/data.parquet")
files = {p.stem for p in Path("2026-tenho-logs").glob("*.mjson")}

assert g.height == len(files), f"{g.height} != {len(files)}"
assert set(g["game_id"]) == files, "game_id 集合が不一致"
```

`kyoku` 側は `games.num_kyoku` の合計と行数が一致するはず（現状 129,179 で一致）。ここがずれていれば局単位の欠損が残っている。

---

## レイヤー間の変換ツール

| 変換                                            | ツール                                  | 実装状況                     |
| ----------------------------------------------- | --------------------------------------- | ---------------------------- |
| tenhou.net → Bronze                             | `tenhou-scraper` (Rust)                 | 実装済み                     |
| Bronze → Silver（バリデーション + Parquet変換） | `pipeline/bronze_to_silver.py`          | 実装済み                     |
| Silver → cache `shanten`                        | `pipeline/compute_shanten.py` + mjai-ts | **未実装（必要になったら）** |

### `pipeline/bronze_to_silver.py` の実装方針

- `mjai-py` の `parse_mjson_lines()` / `process_game()` / `game_to_*_records()` を呼び出す
- Pydantic によるBronze行バリデーション → quarantine退避
- Polarsで `pl.DataFrame(records)` → `write_parquet()`
- Hiveパーティション形式（`source=tenhou/year=YYYY/data.parquet`）で出力
- 増分処理対応（処理済みgame_idをスキップ）

---

## ストレージサイズ見積もり

| レイヤー | テーブル               | 行数目安   | サイズ目安       |
| -------- | ---------------------- | ---------- | ---------------- |
| Bronze   | MJSON（天鳳2009-2026） | 250万対局  | 約12GB（既存）   |
| Silver   | `games`                | 250万行    | 数十MB           |
| Silver   | `kyoku`                | 〜2500万行 | 数百MB           |
| Silver   | `events`               | 〜数十億行 | 数十GB（要注意） |
| cache    | `shanten` etc.         | 必要分のみ | —                |

---

## SQLiteの役割（再確認）

`tenhou.db` はパイプライン進捗管理専用。分析には使わない。

| テーブル      | 用途                       |
| ------------- | -------------------------- |
| `logs`        | 天鳳対局IDの収集・変換状況 |
| `fetch_state` | 日付別フェッチ済みフラグ   |

`tenhou.db` には `tenhou-scraper` が作る他ソース向けのテーブルも存在するが、TsumoLake では参照しない（下記参照）。
