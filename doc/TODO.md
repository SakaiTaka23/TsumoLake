# TODO

次セッションで実装する作業の一覧。

## git コミットレビュー順

PoCからの移行として、以下の順でレビュー・コミットする。

| 順 | 対象 | 内容 |
|---|---|---|
| 1 | `.gitignore` `.python-version` `pyproject.toml` `uv.lock` | Git/プロジェクト基盤。uv workspaceの設定 |
| 2 | `CLAUDE.md` `README.md` `doc/` `mjai-ts-review.md` | ドキュメント類。コードと独立しているので確認しやすい |
| 3 | `mjai-py/` | ライブラリ本体。`types/` → `parser/` → `state/` → `processor/` → `yaku/` の順で見ると自然 |
| 4 | `pipeline/` | `bronze_to_silver.py` と `silver_schema.py` の2ファイル。mjai-pyに依存するので後 |
| 5 | `analysis/` | notebookは出力セルが大きい（各300KB）ので、コミット前に出力クリアを検討 |

---

## 着手順（推奨）

残タスクはいずれも 🟡（中優先度）で緊急性はない。依存関係を考えると以下の順が自然。

```
① to_records.py の残存コード削除
        ↓  同じ mjai-py 内。②のテストが①のリファクタの安全網になる
② mjai-py に kakan テストを追加
        ↓  ①②の後。同じ mjai-py 内で最も価値が大きい追加
③ 翻数・符・役名の再計算（riichienv 連携）
        ↓  ここから先は pipeline/ 側。①〜③とは独立
④ 日付単位のParquet分割への移行  （天鳳全期間へ拡張する前）
```

| 順 | タスク | 対象 | 理由 |
|---|---|---|---|
| 1 | `to_records.py` の残存コード削除 | `mjai-py` | 数分で終わる。②と同じ `mjai-py` 内なので文脈を共有できる |
| 2 | `mjai-py` に kakan テストを追加 | `mjai-py` | ①で消したガードが本当に不要だったことをテストで担保する。順序を逆にすると①の安全性が確認できない |
| 3 | 翻数・符・役名の再計算（riichienv 連携） | `mjai-py` + `pipeline/` | 分析価値が最も大きい欠損の解消。設計は完了済み（`yaku-recalculation.md`）。①②と同じ `mjai-py` の状態管理を触るので後に置く |
| 4 | 日付単位のParquet分割への移行 | `pipeline/` + `lake/` | 天鳳全期間（約250万対局）へ拡張する前でよい。現状の12,188対局規模では動機がない |

①②③前半は `mjai-py`、③後半と④は `pipeline/` が対象。①②を1セッションで片付けて、③は独立した1セッション、④は必要になったタイミングにするのが分かりやすい。

---

## ✅ 完了: `pipeline/bronze_to_silver.py` の実装（2026-08-04）

`pipeline/bronze_to_silver.py` と `pipeline/silver_schema.py` を実装済み。2026年1月分（12,188対局）を全件変換完了。

| テーブル | 行数 | サイズ |
|---|---|---|
| `games` | 12,188 | 0.3 MB |
| `kyoku` | 129,179 | 3.1 MB |

quarantine 0件（全件がJSON・Pydantic・`process_game()`の3段階を通過）。

```bash
cd mjai-py
uv run python ../pipeline/bronze_to_silver.py \
    --input ../2026-tenho-logs --output ../lake --source tenhou --year 2026
```

**実装時に発覚した制約**: `_write_parquet()` は read-concat-write 方式のため**同一パーティションへの並行実行でデータが消失する**（実際に130件消失する事故が発生）。詳細と復旧手順（`--repair`）は `doc/data-lake.md` の「Silver Parquet 書き込みの制約と注意点」を参照。

---

## 🟡 ① `to_records.py` の残存コード削除

**ファイル**: `mjai-py/src/mjai/export/to_records.py:225-232`

**現状**: kakan の `dict` 対応の防御コードが残っている。`KakanFuuro` Pydantic モデルへの置き換えで不要になった。

```python
# 削除対象
def _get_fuuro_types(fuuros: list[Any]) -> list[str]:
    types = []
    for f in fuuros:
        if isinstance(f, dict):          # ← 不要になったガード
            types.append(f.get("type", ""))
        else:
            types.append(f.type)
    return types
```

**修正**: `f.type` に統一するだけ。

---

## 🟡 ② `mjai-py` に kakan テストを追加

**ファイル**: `mjai-py/tests/test_state.py`（または新規 `tests/fixtures/`）

**現状**: 「同一プレイヤーが pon → kakan する」経路のテストがない。今回は実ログ12188件で初めてバグが発覚した。

既存の `tests/fixtures/game_full_sequence.mjson:8` に `kakan` イベントはあるが、**actor 0 が `E` を kakan しているのに `pon` したのは actor 2** という内容で、実際の pon→kakan 遷移になっていない。

**やること**: 同一 actor の `pon` → `kakan` を含む最小フィクスチャ（.mjson）を `tests/fixtures/` に追加し、`test_realdata.py` か `test_state.py` でカバー。

**①との関係**: このテストが①で削除した `isinstance(f, dict)` ガードが不要であることの担保になる。①→②の順で進めること。

---

## 🟡 ③ 翻数・符・役名の再計算（riichienv 連携）

**設計**: [`yaku-recalculation.md`](./yaku-recalculation.md)（実装プラン・非対応ケース・検証方法をすべて記載済み）

**現状**: `han` / `fu` / `yaku` / `hora_points` は Silver にない。MJSON に含まれないため未実装だったが、**houou 牌譜は4人全員の配牌が開示されているので再計算できる**ことが判明した。

**方針**: 役計算は自作せず [RiichiEnv](https://github.com/smly/RiichiEnv)（`riichienv`, Apache-2.0）に委譲する。実測一致率 99.99%（26,612件中26,610件、天鳳の `deltas` と厳密照合）、4.6 ms/ゲーム。

**やること**（詳細な作業順序は `yaku-recalculation.md` §9）:

1. `riichienv` を optional dependency に追加
2. `mjai/yaku/` を新設（136牌IDプール・条件フラグ導出・評価）
3. `KyokuState._last_pai` を `kakan` でも更新（槍槓の和了牌特定）
4. `tests/test_yaku.py` で実ログ500件の一致率 ≥99.9% を担保
5. `to_records.py` に `outcome_hora_han` / `_fu` / `_yaku` / `_points` / **`_verified`** を追加
6. `pipeline/` に和了粒度の `hora` テーブルを追加

**注意**: 4 が通るまで 5 に進まないこと。検証なしで役カラムを Silver に流すと、間違った翻数が「正しいデータ」として分析に混入する。`outcome_hora_verified` 列は必須（0.01%の不一致・0.07%の評価失敗を分析側で除外するため）。

**満たせないもの**: `ryukyoku_reason` は原理的に復元不可能。ダブル役満／数え役満のルール差は `room_id` からの推定に留まる（`yaku-recalculation.md` §6）。

---

## 🟡 ④ 日付単位のParquet分割への移行

**現状**: `year=YYYY/data.parquet` の単一ファイル構成。追記のたびに全件を読み書きするため、データ量に比例してコストが増える。並行実行もできない。

**やること**: `data-YYYYMMDD.parquet` に分割し、読み込みは `pl.scan_parquet(".../data-*.parquet")` のglobで束ねる。

**タイミング**: 天鳳全期間（約250万対局）へ拡張する前。現状の規模（12,188対局）では不要。

**参考**: `doc/data-lake.md`「将来の改善案（推奨構造）」

---

## 背景メモ（次セッション用）

- `2026-tenho-logs/*.mjson` が Bronze として存在する（12188ファイル、2026年1月分）
- `mjai-py` は `parse_mjson_lines()` → `process_game()` → `game_to_*_records()` まで実装済み・全テスト通過
- kakan バグ（`AttributeError: 'dict' object has no attribute 'type'`）は修正済み（`KakanFuuro` Pydantic モデルで解決）
- Gold レイヤーは作らない（`doc/data-lake.md` 参照）
- 設計方針は `doc/data-lake.md` と `doc/pipeline.md` に記載済み
- Silver Parquet は変換完了済み。JupyterLab + Polars での分析が可能な状態
- Silver の実スキーマは `data-lake.md`「Silver レイヤー」と `analysis-guide.md`「Silver の実スキーマ」の両方に実測ベースで記載済み（2026-08-05 更新）。設計段階で想定されていた `result_type` / `han` / `fu` / `yaku` / `winner` / `loser` / `hora_points` / `riichi_count` / `kyoku_idx` は**存在しない**（代替手段は両ドキュメントの対応表を参照）
- **翻数・符・役名は Bronze の MJSON に直接は存在しない**（天鳳の `hora` イベントは `type` / `actor` / `target` / `deltas` / `ura_markers` の5キーのみ。2026年1月分7,213件で確認）。ただし houou 牌譜は `start_kyoku.tehais` に**4人全員の配牌が開示されている**ため（2,000ファイルで確認、マスク0件）、イベント列から**再計算できる**。RiichiEnv 使用で単一和了局の一致率99.99%。手順とスコープは `doc/yaku-recalculation.md` を参照
- 一方 `ryukyoku` イベントは `type` / `deltas` の2キーのみで、**流局理由は復元不可能**（荒牌平局・九種九牌・四風連打は打牌列から判定可能だが、四家立直・三家和・四槓散了の区別はつかない）
- `pipeline/silver_schema.py` の Pandera 検証は書き出し前に実行されるが、失敗時は警告のみでクラッシュしない
