# TODO

次セッションで実装する作業の一覧。

## git コミットレビュー順

PoCからの移行として、以下の順でレビュー・コミットする。

| 順 | 対象 | 内容 |
|---|---|---|
| 1 | `.gitignore` `.python-version` `pyproject.toml` `uv.lock` | Git/プロジェクト基盤。uv workspaceの設定 |
| 2 | `CLAUDE.md` `README.md` `doc/` `mjai-ts-review.md` | ドキュメント類。コードと独立しているので確認しやすい |
| 3 | `mjai-py/` | ライブラリ本体。`types/` → `parser/` → `state/` → `processor/` → `yaku/` の順で見ると自然 |
| 4 | `pipeline/dagster_pipeline/` | `assets.py`・`silver_schema.py`・`to_records.py` など。mjai-pyに依存するので後 |
| 5 | `analysis/` | notebookは出力セルが大きい（各300KB）ので、コミット前に出力クリアを検討 |

---

## 着手順（推奨）

2026-08-17 のスキーマレビューを受けて P0 タスクを追加。2026-08-28 時点で P0・①②・③-mjai・④ は完了。以降は worktree 並行を活用したバッチ構成で進める。

```
✅ ⓪-A actions テーブル追加（完了・2026-08-25）
✅ ⓪-B riichi_junme 追加（完了・2026-08-25）
✅ ⓪-C hora_hand / wait_* 追加（完了・2026-08-26）
✅ ① to_records.py の残存コード削除（完了・2026-08-26）
✅ ② mjai-py に kakan テストを追加（完了・2026-08-28）

━━━ Batch 1: 並行可能（ファイル衝突なし） ━━━
✅ ④ games/kyoku/hora monthly パーティション化（完了・2026-08-28）
✅ ③-mjai 完了（2026-08-28）
      KyokuState ダブルリーチ検出バグ修正、
      test_yaku.py 環境非依存化、フィクスチャ3件追加
        ↓ 両方マージ後

━━━ Batch 2: 小タスクを片付け ━━━
  ⑥ quarantine log（assets.py・数時間）→ すぐマージ
        ↓

━━━ Batch 3: 大物 ━━━
  ③-pipeline: to_records.py・silver_schema.py・assets.py（hora asset）
        ↓ マージ後

━━━ Batch 4: スキーマ確定後 ━━━
  ⑤ DBML 自動生成
━━━━━━━━━━━━━━━━━━━━━━━━━━
  ⑦ riichi Struct 統合（pandera-polars の Struct 対応待ち）
  ⑧ dedup 横展開（必要性が生じてから）
```

| バッチ | タスク | 対象 | 工数目安 | 状態 |
|---|---|---|---|---|
| — | `actions` テーブル追加 | `pipeline/dagster_pipeline/` | 半日以内 | ✅ 完了（2026-08-25） |
| — | `riichi_junme` 追加 | `mjai-py` + `pipeline/dagster_pipeline/` | 2〜3時間 | ✅ 完了 |
| — | `hora_hand`/`wait_tiles`/`wait_type` 追加 | `pipeline/dagster_pipeline/` | 半日〜1日 | ✅ 完了（2026-08-26） |
| — | `to_records.py` 残存コード削除 | `mjai-py/src/mjai/export/to_records.py` | 数分 | ✅ 完了（2026-08-26） |
| — | `mjai-py` kakan テスト追加 | `mjai-py/tests/` | 1時間 | ✅ 完了（2026-08-28） |
| **B1** | `games/kyoku/hora` monthly 化（④） | `assets.py` `io_managers.py` `partitions.py` | 0.5日 | ✅ 完了（2026-08-28） |
| **B1** | ③-mjai: `mjai/yaku/` 新設・テスト | `mjai-py/` | 半日〜1日 | ✅ 完了（2026-08-28） |
| **B2** | quarantine log 記録（⑥） | `assets.py` | 数時間 | 未着手 |
| **B3** | ③-pipeline: hora スキーマ・アセット追加 | `to_records.py` `silver_schema.py` `assets.py` | 半日 | 未着手（B1完了後） |
| **B4** | DBML 自動生成（⑤） | `silver_schema.py` → `schema.dbml` | 数時間 | 未着手（B3完了後） |
| 保留 | riichi Struct 統合（⑦） | `silver_schema.py` `to_records.py` | — | pandera-polars 対応待ち |
| 保留 | dedup 横展開判断（⑧） | `silver_schema.py` `assets.py` | 数時間 | 必要性が生じてから |

各タスクの変更ファイル一覧は `doc/pipeline.md`「Silver スキーマ拡張の実装スコープ」を参照。

---

## ✅ 完了: `pipeline/bronze_to_silver.py` の実装（2026-08-04）

`pipeline/bronze_to_silver.py` と `pipeline/silver_schema.py` を実装済み。2026年1月分（12,188対局）を全件変換完了。

| テーブル | 行数 | サイズ |
|---|---|---|
| `games` | 12,188 | 0.3 MB |
| `kyoku` | 129,179 | 3.1 MB |

quarantine 0件（全件がJSON・Pydantic・`process_game()`の3段階を通過）。

**実装時に発覚した制約**: `_write_parquet()` は read-concat-write 方式のため**同一パーティションへの並行実行でデータが消失する**（実際に130件消失する事故が発生）。詳細と復旧手順（`--repair`）は `doc/data-lake.md` の「Silver Parquet 書き込みの制約と注意点」を参照。

---

## ✅ 完了: P0-A `actions` テーブル追加（2026-08-25）

**実装場所**: `pipeline/dagster_pipeline/`

| 要件 | 状態 |
|---|---|
| `ActionSchema`（46フィールド）| ✅ 実装済み |
| `game_to_action_records()`（11アクションタイプ対応）| ✅ 実装済み |
| `actions` Dagster `@asset`（`source/year/month/date` パーティションで書き込み） | ✅ 実装済み |
| `source`, `game_date`, `year`, `month` を各行に付与 | ✅ 実装済み |
| 重複排除キー `["game_id", "kyoku_seq", "event_seq"]` | ✅ 実装済み（2026-08-25） |

**実装内容（重複排除キー）**:
- `ActionSchema.Config.unique = ["game_id", "kyoku_seq", "event_seq"]` — Pandera スキーマレベルでの一意性制約（トリップワイヤー）
- `assets.py` の `actions` アセット内で `df.unique(subset=[...])` による事前 dedup — 重複が混入した場合は `context.log.warning` で件数を記録してパイプラインを継続

**レビューで判明した設計上の注意点（2026-08-25）**:

> actions のみ dedup + Config.unique を追加した理由: `game_to_action_records` は MJSON イベントストリームをステートフルに走査するため、`game_to_kyoku_records` / `game_to_hora_records`（GameResult リストを単純展開）と比べて重複イベントの影響を受けやすい。また行数規模（100〜500行/ゲーム）が大きく、バグが表面化しやすい。

---

## ✅ 完了: P0-B `KyokuSchema` に `riichi_junme` 追加（2026-08-25 確認）

全6ファイルの変更が実装済み：

| ファイル | 状態 |
|---|---|
| `mjai-py/src/mjai/state/kyoku_state.py` | ✅ `RiichiPlayerInfo.junme: int = 0`、`ReachAccepted` で `junme=self.junme` 渡し済み |
| `mjai-py/src/mjai/processor/models.py` | ✅ `KyokuResult.riichi_junme: list[int]` 追加済み（L32） |
| `mjai-py/src/mjai/processor/process_game.py` | ✅ `riichi_junme=[rp.junme for rp in ks.riichi_players]` 追加済み（L90） |
| `pipeline/dagster_pipeline/to_records.py` | ✅ `"riichi_junme": list(kyoku.riichi_junme)` 追加済み（L56） |
| `pipeline/dagster_pipeline/silver_schema.py` | ✅ `KyokuSchema.riichi_junme: pl.List(pl.Int64)` 追加済み（L42） |
| `mjai-py/tests/processor/test_process_game.py` | ✅ `test_riichi_junme_recorded()` / `test_no_riichi_junme_when_no_riichi()` 追加済み（L254-268） |

---

## ✅ 完了: P0-C `HoraSchema` に `hora_hand`/`wait_tiles`/`wait_type` 追加（2026-08-26）

**mjai-py 変更: 不要。pipeline 変更のみ。工数: 半日〜1日（wait_core.py をゼロから実装）。**

**変更ファイル:**

| ファイル | 変更内容 |
|---|---|
| `pipeline/dagster_pipeline/wait_core.py`（新規） | `is_winning_hand()`・`waits()`・`classify_wait()` を実装。待ち形: 両面・嵌張・辺張・単騎・シャンポン・七対子・国士無双を判定 |
| `pipeline/dagster_pipeline/to_records.py` | `game_to_hora_records()` に events 走査ループを追加。`hora` イベント時に手牌スナップショットから `hora_hand` を取得。`wait_core.waits()`/`classify_wait()` を呼んで `wait_tiles`/`wait_type` を追加 |
| `pipeline/dagster_pipeline/silver_schema.py` | `HoraSchema` に以下3フィールドを追加: `hora_hand: pl.List(pl.String)`（nullable=False）、`wait_tiles: pl.List(pl.String)`（nullable=False）、`wait_type: str`（nullable=True） |

---

## ✅ 完了: ① `to_records.py` の残存コード削除（2026-08-26）

`mjai-py/src/mjai/export/to_records.py` の kakan `dict` 対応防御コードを削除。`KakanFuuro` Pydantic モデルへの置き換えで不要になっていた。

---

## ✅ 完了: ② `mjai-py` に kakan テストを追加（2026-08-28）

同一 actor の `pon` → `kakan` を含む最小フィクスチャ `tests/fixtures/pon_then_kakan.mjson` を追加し、`test_state.py` と `test_process_game.py` でカバー。

---

## ✅ 完了: ③-mjai `mjai/yaku/` 新設・テスト（2026-08-28）

**対象**: `mjai-py/` のみ（pipeline は触らない）

| ファイル | 状態 |
|---|---|
| `mjai-py/src/mjai/yaku/tiles136.py` | ✅ `TilePool` + `mjai_to_tid()` |
| `mjai-py/src/mjai/yaku/conditions.py` | ✅ `HoraContext` + `build_hora_contexts()` |
| `mjai-py/src/mjai/yaku/evaluate.py` | ✅ `evaluate_hora()` + `verify_against_deltas()` |
| `mjai-py/src/mjai/yaku/__init__.py` | ✅ public API エクスポート |
| `mjai-py/src/mjai/state/kyoku_state.py` | ✅ ダブルリーチ検出バグ修正（後述） |
| `mjai-py/tests/yaku/test_yaku.py` | ✅ 実ログ回帰テスト（≥99.7%）・フィクスチャ3件 |
| `mjai-py/tests/fixtures/rinshan_kahou.mjson` | ✅ 実ログから抽出 |
| `mjai-py/tests/fixtures/haitei_mochizuki.mjson` | ✅ 実ログから抽出 |
| `mjai-py/tests/fixtures/double_riichi.mjson` | ✅ 実ログから抽出 |

**実装時に発覚した `KyokuState` のバグ（2026-08-28 修正済み）**:

MJAI イベント順は `reach` → `dahai` → `reach_accepted` で、`dahai` が `_is_double_riichi[actor]` を先にクリアするため、ダブルリーチが常に `False` として記録されていた。12,188件全スキャンでもダブルリーチが1件も見つからなかったことで発覚。

**修正**: `Reach` イベント受信時に `_pending_riichi_double[actor]` へスナップショットし、`ReachAccepted` でそれを使うように変更。

---

## 🟡 ③-pipeline: hora スキーマ・アセット追加（B3）

**設計**: [`yaku-recalculation.md`](./yaku-recalculation.md)（実装プラン・非対応ケース・検証方法をすべて記載済み）

**依存**: ③-mjai（完了）・④（完了）が前提

**やること**:

1. `pipeline/dagster_pipeline/to_records.py` に `outcome_hora_han` / `_fu` / `_yaku` / `_points` / **`_verified`** を追加
2. `pipeline/dagster_pipeline/silver_schema.py` に `outcome_hora_*` フィールド追加
3. `pipeline/dagster_pipeline/assets.py` に `hora` テーブルアセット追加（`lake/silver/hora/`）

**注意**: `outcome_hora_verified` 列は必須（0.24% の残留不一致と 0.07% の評価失敗を分析側で除外するため）。

---

## 🟡 ⑤ Pandera スキーマから DBML 自動生成

**対象**: `pipeline/dagster_pipeline/silver_schema.py` → `doc/schema.dbml`（新規）

`silver_schema.py` の `DataFrameModel` サブクラスを inspect して DBML を出力するスクリプトを `pipeline/dagster_pipeline/gen_dbml.py` として追加する。スキーマと doc の二重管理をなくすことが目的。

生成した DBML は `dbdocs build doc/schema.dbml` で Swagger UI 風の Web ページとして公開できる（サーバー不要・CLI のみ）。

**やること:**
- `pipeline/dagster_pipeline/gen_dbml.py` を新規作成（Pandera の `DataFrameModel` → DBML 変換）
- `doc/schema.dbml` を生成物として出力
- 必要なら `dbdocs` の CLI セットアップ手順を `doc/operations.md` に追記

---

## 🟡 ⑥ `quarantine/_quarantine_log.parquet` の記録

**やること**: quarantine にファイルを移動した際、失敗理由・元ファイル名・タイムスタンプを `quarantine/_quarantine_log.parquet` に追記する。

```
quarantine/
└── _quarantine_log.parquet  # game_id, source_file, reason, failed_at, partition_key, run_id
```

**対象ファイル**: `pipeline/dagster_pipeline/assets.py` の `_load_bronze_files()`（現状は `context.log.error` のみ。Parquet ログへの追記が未実装）。

---

## 🟡 ⑦ `riichi_player_ids` / `riichi_junme` を Struct 型に統合

**背景**: コードレビュー（2026-08-21）で指摘。

**現状**: `KyokuSchema` の `riichi_player_ids: List[Int64]` と `riichi_junme: List[Int64]` が parallel arrays になっており、Polars で `zip` 相当の操作が書きにくい。`explode` を片方だけかけると対応関係が崩れる。

**やること**:

```python
# 理想形（pandera-polars の Struct サポートが安定したら移行）
riichi_info: pl.List(pl.Struct({"player_id": pl.Int64, "junme": pl.Int64}))
```

分析時は `explode("riichi_info").unnest("riichi_info")` で自然に展開できる。

**タイミング**: pandera-polars の Struct 型スキーマ定義サポートが安定してから。現状は両列を同時に `explode` することをドキュメントで明記して運用する。

**対象ファイル**:
- `pipeline/dagster_pipeline/silver_schema.py` — `KyokuSchema`
- `pipeline/dagster_pipeline/to_records.py` — `game_to_kyoku_records()`
- `doc/` の分析ガイド — 同時 explode の注意書き追加

---

## 🟡 ⑧ games/kyoku/hora への重複排除横展開の判断

**背景**: P0-A コードレビュー（2026-08-25）でアーキテクトから指摘。

**現状**: P0-A で `actions` のみ dedup + `Config.unique` を追加した。他の3テーブルには未設定。

**各テーブルの重複リスク分析**（レビュー時の知見）:

| テーブル | 生成ロジック | 重複リスク | 横展開が必要か |
|---|---|---|---|
| `games` | 1ファイル = 1行（`game_id = path.stem`） | ファイルシステムが一意性を保証 → ほぼゼロ | 不要 |
| `kyoku` | `result.kyoku_results` を単純展開 | `process_game` がリスト重複を返す場合のみ | 低優先 |
| `hora` | `kyoku.hora_list` を単純展開 | 同上 | 低優先 |
| `actions` | イベントストリームをステートフル走査 | 不正イベントや `start_kyoku` 繰り返しの影響を受けやすい | ✅ 対応済み |

**推奨アクション**: Bronze 層での重複ファイル混入が疑われる場合は `_load_bronze_files()` で `game_id` 重複を検出して警告する方が根本的。dedup の横展開はその後に検討。

---

## 背景メモ（次セッション用）

- 実ログは `lake/2026/*.mjson`（12,188ファイル、2026年1月分）
- `mjai-py` は `parse_mjson_lines()` → `process_game()` → `game_to_*_records()` まで実装済み・全テスト通過
- kakan バグ（`AttributeError: 'dict' object has no attribute 'type'`）は修正済み（`KakanFuuro` Pydantic モデルで解決）
- Gold レイヤーは作らない（`doc/data-lake.md` 参照）
- 設計方針は `doc/data-lake.md` と `doc/pipeline.md` に記載済み
- Silver Parquet は変換完了済み。JupyterLab + Polars での分析が可能な状態
- Silver の実スキーマは `data-lake.md`「Silver レイヤー」と `analysis-guide.md`「Silver の実スキーマ」の両方に実測ベースで記載済み（2026-08-05 更新）。設計段階で想定されていた `result_type` / `han` / `fu` / `yaku` / `winner` / `loser` / `hora_points` / `riichi_count` / `kyoku_idx` は**存在しない**（代替手段は両ドキュメントの対応表を参照）
- **翻数・符・役名は Bronze の MJSON に直接は存在しない**（天鳳の `hora` イベントは `type` / `actor` / `target` / `deltas` / `ura_markers` の5キーのみ）。ただし houou 牌譜は `start_kyoku.tehais` に4人全員の配牌が開示されているため、イベント列から**再計算できる**。`mjai.yaku` モジュール実装済み・実ログ3,000件で一致率 99.76%。手順とスコープは `doc/yaku-recalculation.md` を参照
- 一方 `ryukyoku` イベントは `type` / `deltas` の2キーのみで、**流局理由は復元不可能**（荒牌平局・九種九牌・四風連打は打牌列から判定可能だが、四家立直・三家和・四槓散了の区別はつかない）
- パイプラインは Dagster ベースに変更済み（`pipeline/dagster_pipeline/` 配下）。当初の `pipeline/bronze_to_silver.py` は廃止され、`assets.py` の `@asset` デコレータで `games` / `kyoku` / `actions` / `hora` の各テーブルを定義
- **P0-A・P0-B・P0-C および ①②・③-mjai・④ はすべて完了**（2026-08-28 時点）。残タスクは ③-pipeline・⑤〜⑧
- `pipeline/dagster_pipeline/silver_schema.py` の Pandera 検証は書き出し前に実行されるが、失敗時は警告のみでクラッシュしない
- **`KyokuState` ダブルリーチ検出バグ（2026-08-28 修正済み）**: `reach`→`dahai`→`reach_accepted` の順で `dahai` が先に `_is_double_riichi[actor]` をクリアしていたため、ダブルリーチが常に `False` になっていた。`Reach` 時点でスナップショットを保存する `_pending_riichi_double` dict を追加して修正。`yaku-recalculation.md` §2 の「既に正しく実装済み」という記述は誤りだった
