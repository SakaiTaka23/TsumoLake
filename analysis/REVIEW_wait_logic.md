# 設計レビュー: 待ち形判定ロジックと抽出実装

対象: `analysis/riichi_extract.py`、`/tmp/wait_core.py`（notebook に inline 済み）
検証: 2026-tenho-logs/の先頭 4,000ファイル・全12,188ファイルで strict=True 実行

---

## 1. classify_wait() のロジック評価

### 辺張判定

実装: `(m[0] % 9 == 0 and pos == 2) or (m[0] % 9 == 6 and pos == 0)`

- `m[0] % 9 == 0` かつ `pos == 2` → タイルインデックスが 0,9,18（各スートの1牌）から始まる順子の最後尾待ち = **12→3待ち** ✓
- `m[0] % 9 == 6` かつ `pos == 0` → 6,15,24（各スートの7牌）から始まる順子の先頭待ち = **89→7待ち** ✓

ユニットテスト 8件全通過。実データ 12,188ファイルで不明=0件。

### 七対子と通常形の両立

例: `1122334455667m`（七対子としても 1-7m で和了できる。通常形では 67m の両面待ちにもなる）

実装では七対子の判定を先に行い、七対子として成立した場合 `単騎` を shapes に追加する。
その後、通常形の分解でも shapes に `両面` が追加される可能性がある。
両方が shapes に入った場合、`len(w)==2` かつ `shapes == {"単騎"}` ではなくなるため
`複合待ち` にフォールバックする。

**問題なし**。七対子の単騎と通常形の両面が同時に成立するケースは分類上「複合待ち」が
正しい（どちらの形で和了しても同じ牌だが、形の性質が違う）。
なお実データでは、七対子形は必ず `sum(c if c==2 for c in counts) == 7` を満たすため
通常形との両立は限定的。

### 国士無双13面待ち

`_shape_for_tile` で kokushi は `単騎` として扱う（13面も単騎の一種として集約）。
`waits()` は正しく13面を列挙するため、`len(w) >= 3` の多面待ちに分類される。
よって `単騎` とはならない。実際の国士は:

- 13面待ち: `多面待ち`（待ち13種）
- 単騎（14枚目の要素牌）: `単騎`（待ち1種）

**問題なし**。

### 暗槓を含む手の枚数

天鳳でリーチ宣言時に副露を持てるのは**暗槓のみ**（ポン・チー・大明槓は門前を崩す）。
これを全4,000ファイルで実測確認した:

```
リーチ宣言時の面子種類: {'ankan': 434}
暗槓以外の副露を持ってリーチした件数: 0
```

暗槓の場合:
- 手牌 = 13 - 3×n_meld 枚（n_meld に暗槓を含む）
- `is_winning_hand` の枚数チェック: `sum(counts) == 14 - 3 * n_meld`
- `_can_form_melds` の面子数: `4 - n_meld`

n_meld=1（暗槓1つ）なら手牌10枚、面子3つ+雀頭=10枚 → 整合する。

**問題なし**。ただし `kakan` はリーチ後の暗槓として現れる可能性があるが、
riichi_extract.py の `kakan` ハンドラは打牌1枚を手牌から除くだけで `n_meld` を
増やさない。これも正しい（加槓は既存のポン面子を変更するだけで面子数は増えない）。

### ノベタン（待ち2種かつ shapes == {"単騎"}）の判定

例: `1234m` の形 → 1m（3m4m1m の単騎）と4m（1m2m4m の単騎）の2種待ち。
実装では `shapes == {"単騎"}` かつ `len(w)==2` で `ノベタン` に分類。正しい。

**問題なし**。

### 待ち形ラベルの優先順位（1種の場合）

```python
for s in ("両面", "嵌張", "辺張", "シャンポン", "単騎"):
    if s in shapes:
        return (s, 1)
```

複数形が混在する場合は先頭が優先される。
実データで不明=0件なのでロジック的な穴は確認されなかった。

---

## 2. リーチ宣言直後での待ち固定

**固定してよい**。理由:

- MJAI のイベント順は必ず `reach` → `dahai`(宣言打牌) → `reach_accepted`（全12,188ファイルで検証済み）
- リーチ後は天鳳ルール上ツモ切り強制。手牌変更は暗槓のみ
- リーチ後の暗槓は全リーチの **1.55%**（3,000ファイル・23,093リーチで357件）
- 麻雀ルール上、暗槓後も待ちは変えてはならない（宣言時の待ちを維持する必要がある）

→ 宣言打牌直後の13枚手牌で待ちを確定し、その後は更新しない設計が正しい。

**riichi_extract.py の対応**: `reach_pending` フラグを `dahai` で消費し、
その直後の手牌（13枚）で `classify_wait` を呼ぶ。リーチ後の `ankan` イベントでは
`n_meld` を増やさない（手牌枚数の辻褄はすでに合っている）。

---

## 3. 抽出方式・キャッシュ設計

### mjai-py の GameState / `dagster_pipeline.processor.process_game` を使わない理由

（`process_game` は `mjai-py` から `pipeline/dagster_pipeline/processor.py` に移動した。以下の評価は当時のもので、リファクタ後は `mjai.replay` の `GameReplay` が再生プリミティブになっている）


- `game_to_action_records` は全イベントを1行化する重量級の処理
- 今回必要なのはリーチ1件1行のごく限られた情報
- 軽量な自前ループの方が可読性・速度ともに優れる
- 実測: 12,188ファイル → 45秒（`strict=True`）

### キャッシュ設計

推奨通り `lake/cache/riichi/source=tenhou/year=2026/data.parquet` に保存済み。
再実行時は1秒以内で読み込まれる。

スキーマ（実装済み）:
```
game_id, kyoku_seq, bakaze, kyoku, honba, reach_player, is_oya,
declare_junme, wait_shape, n_wait_kinds, n_live_tiles, n_meld,
outcome, n_opp_discards, elapsed_at_outcome, n_reach_in_kyoku
```

Silver の粒度不足（1局1行）を埋める追加テーブルとして再利用できる。
継続的に使うなら `analysis/riichi_extract.py` を `pipeline/` へ昇格させる。

---

## 4. 赤五正規化の注意点

Bronze MJSON での赤五表記は `5mr` / `5pr` / `5sr`。

正規化漏れが起きやすい箇所:

1. **`tehai` の初期化**: `start_kyoku.tehais[i]` の展開時。
   riichi_extract.py では `[norm(x) for x in h]` で初期化済み ✓
2. **`tsumo` のツモ牌追加**: `ev["pai"]` の `norm()` 適用。
   riichi_extract.py では `tehai[ev["actor"]].append(norm(ev["pai"]))` ✓
3. **`dahai` の打牌**: `ev["pai"]` の `norm()` 適用。
   riichi_extract.py では `pai = norm(ev["pai"])` ✓
4. **副露の `consumed`**: `chi/pon/daiminkan/ankan/kakan` の consumed。
   riichi_extract.py では `c = norm(c)` でループ内に適用済み ✓
5. **`see()` に渡す牌（河・副露・ドラ表示）**: visible カウントのため。
   riichi_extract.py では `see(pai)` / `see(c)` / `see(ev["dora_marker"])` で適用済み ✓
6. **`hand_to_counts` への入力**: `norm` 済みのリストを渡している ✓

全箇所カバー済み。

---

## 5. riichi_extract.py への修正指示

全12,188ファイルで `strict=True` 実行し、未確定帰結=0、待ち不明=0を確認。
**現時点で修正が必要な問題は確認されなかった**。

潜在的な改善点（優先度低）:

- リーチ後の暗槓（1.55%）によって `n_live_tiles` が過大になる可能性がある
  （暗槓した牌4枚が `visible` に加算されるため待ち牌の残り枚数が正確に減る）。
  riichi_extract.py の `ankan` ハンドラで `see(c)` を呼んでいるので、
  暗槓した牌が `visible` に加算され `n_live_tiles` は正しく減算される。→ **問題なし**

- `kakan` ハンドラ: 加槓した牌を `see()` で visible に加算している。正しい ✓

---

## まとめ

| チェック項目 | 結論 |
|---|---|
| 辺張判定の方向 | 正しい（テスト8件+実データ不明0件） |
| 七対子・国士の扱い | 正しい |
| 暗槓の枚数整合 | 正しい（`n_meld` に含め、面子数・手牌枚数の辻褄が合う） |
| 待ち固定のタイミング | 正しい（宣言打牌直後） |
| `n_live_tiles` の計算 | 正しい（visible + counts 両方を引く） |
| 赤五正規化の網羅性 | 全箇所カバー済み |
| 抽出方式 | 軽量自前ループ + lake/cache Parquet で適切 |
| 残存バグ | **なし** |
