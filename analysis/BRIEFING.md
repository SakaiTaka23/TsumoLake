# ブリーフィング: リーチ後放銃確率の分析notebook

## ゴール

「**リーチ後の放銃確率を順目・待ちごとに分析する**」JupyterLab notebook を
`analysis/02_riichi_deal_in.ipynb` として作る。

## これまでに判明した事実（調査済み・再調査不要）

### データ

- Bronze: `2026-tenho-logs/*.mjson` — 12,188ファイル（2026年1月・鳳凰卓4人半荘）
- **gzipではなく素のJSON Lines**（`doc/` の記述と異なる。`p.read_text()` で読める）
- 全12,188ファイルのパース実測 ≒ 15秒程度
- 赤五の表記は **`5mr` / `5pr` / `5sr`**（Bronzeのみ。Silverは `0m` に正規化済み）

### Silver Parquet は今回**使えない**

`lake/silver/kyoku` の粒度は「1局1行」で、以下が**存在しない**ため順目×待ちの分析ができない:

- プレイヤーごとのリーチ宣言順目（`num_reach_players` / `reach_player_ids` のみ）
- 手牌（待ち形の算出に必須）
- 放銃者（`hora_winners` はあるが `target`＝放銃者がない）

`kyoku` にあるのは: `junme_final` / `num_reach_players` / `reach_player_ids` /
`is_hora` / `hora_winners` / `hora_is_ron` / `deltas` / `dora_markers` など。

→ **Bronze の MJSON を直接読む**方針。

### MJSAI イベント列の確認済み事実

- リーチ周辺の順序は必ず `reach` → `dahai`(リーチ宣言牌) → `reach_accepted`
  （2,000ファイルで検証。`reach` の直後3イベント内に `reach_accepted` が無いケースは0件）
  → **リーチ宣言打牌の直後の13枚手牌**で待ちを確定できる
- `hora` イベントは `type`/`actor`/`target`/`deltas`/`ura_markers` の5キーのみ。
  **翻・符・役名はBronzeに存在しない**（天鳳の仕様。再計算しかない）
- `ryukyoku` は `type`/`deltas` のみ。流局理由は判別不可
- `actor == target` のとき自摸和了、`actor != target` のとき `target` が**放銃者**

### 順目（junme）の定義

（旧記述）`mjai-py` の `KyokuState` は **親の打牌ごとに +1**（`kyoku_state.py`:
`event.type == "dahai" and event.actor == self.oya` で `junme += 1`）。
この定義を踏襲するか独自に取るかは設計判断。

現在の Silver では両方を持つ: 親基準は `actions.oya_junme`（`kyoku.junme_final` / `riichi_junme` も親基準）、自分基準（そのプレイヤー自身が何回目の打牌か）は `actions.actor_junme`（`dahai` 行なら自分の何打目か）。プレイヤー視点の巡目分析には `actor_junme` を使う。

### 既に実装・テスト済みのもの

`/tmp/wait_core.py` — 待ち形判定のコアロジック。ユニットテスト8件全て通過。

- `is_winning_hand()`: 通常形 + 七対子 + 国士無双、副露数考慮
- `waits()`: 13枚から待ち牌インデックス列挙
- `classify_wait()`: `両面`/`嵌張`/`辺張`/`単騎`/`シャンポン`/`ノベタン`/`多面待ち`/`複合待ち` と待ち牌種数を返す
- テスト済みケース: 両面・嵌張・辺張・単騎・シャンポン・七対子単騎・多面・副露あり両面

### 環境

- `cd mjai-py && uv run ...` または repo ルートから `uv run --project mjai-py ...`
- `polars` / `pyarrow` / `jupyterlab` / `matplotlib` はインストール済み
- notebook は `analysis/` 直下に連番プレフィックスで置く規約（`doc/operations.md`）
- notebook 先頭に `find_repo_root()` ボイラープレートを貼る規約（同上）

## 参考ドキュメント

- `doc/operations.md` — notebook規約・ボイラープレート・命名規則・Polarsクエリ例
- `doc/data-lake.md` — レイヤー設計・実スキーマ
