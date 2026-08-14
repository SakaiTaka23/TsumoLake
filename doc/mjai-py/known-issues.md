# mjai-py 既知の問題・設計上の注意点

発見: QA レビュー (2026-07-23)

---

## [BUG-1] junme カウントが mjai-ts と挙動が異なる ✅ 修正済み

**ファイル**: src/mjai/state/kyoku_state.py:56-57

**発見経緯**: Codex-QA-1 が TypeScript 版 KyokuState.ts との if/elif 構造を並べて比較したところ発見。
その後エンジニアが修正し、現在は修正済み状態。

**問題の詳細**:
TS 版では `junme++` が `reach_accepted`・naki と排他の `else if` の中にある（KyokuState.ts:49）。
naki（鳴き）が入った直後に oya が dahai しても junme はインクリメントされない。

初期実装では `junme++` が独立した `if event.type == 'dahai'` ブロック内にあったため、
naki 後の oya dahai でも junme が増えるバグがあった。

**コード例（修正前 → 修正後）**:

```python
# 修正前（バグあり）: dahai 処理が独立した if ブロックで junme が常にカウントされた
if event.type == "dahai":
    self.is_chankan_rinshan = False
    ...
    if event.actor == self.oya:
        self.junme += 1   # naki 後でも増えてしまう

# 修正後（現在の実装）: reach_accepted/naki と排他の elif に junme++ を配置
if event.type == "reach_accepted":
    ...
elif event.type in ("ankan", "daiminkan", "chi", "kakan", "pon"):
    ...
elif event.type == "dahai" and event.actor == self.oya:
    self.junme += 1   # naki が入った局では増えない
```

**確認例**: 東 1 局 p0=oya のとき、p1 が chi → p0 が打牌 → 修正前: junme=1、修正後: junme=0（TS と一致）

---

## [BUG-2] start_kyoku なしで end_kyoku が来ると無言で不正な GameResult を返す

**ファイル**: src/mjai/processor/process_game.py:25-27

**発見経緯**: Codex-QA-2 が `end_kyoku` ブロックの `continue` 分岐を読んで、エラーが出ないことを確認。

**問題の詳細**:
`current_state is None` のとき `end_kyoku` は `continue` でスキップされるが `ValueError` が出ない。
壊れたログや途中から始まるログを渡すと `kyoku_results=[]`・`final_scores=(0,0,0,0)` が返り、
呼び出し元は異常に気づけない。

**コード例（現在の実装）**:

```python
elif event.type == "end_kyoku":
    if current_state is None or current_start is None:
        continue  # ← サイレントスキップ。ValueError を raise すべき
```

**再現手順**:

```python
from mjai import parse_mjson_lines, process_game

# start_kyoku なしに end_kyoku が来るログ
text = '\n'.join([
    '{"type":"start_game","names":["A","B","C","D"],"kyokuFirst":0,"akaFlag":true}',
    '{"type":"end_kyoku"}',  # start_kyoku が先行しない
    '{"type":"end_game"}',
])
result = process_game(parse_mjson_lines(text))
# → ValueError が出ず、kyoku_results=[], final_scores=(0,0,0,0) が返る
```

**修正方針**:

```python
elif event.type == "end_kyoku":
    if current_state is None or current_start is None:
        raise ValueError("end_kyoku received before start_kyoku")
```

---

## [BUG-3] ダブロン時の scores_after 二重加算リスク（要検証）

**ファイル**: src/mjai/processor/process_game.py:43-53

**発見経緯**: Codex-QA-2 が `hora_players` ループを読んで天鳳 MJAI 仕様との整合性に疑問を持った。

**問題の詳細**:
ダブロン時は `hora` イベントが 2 件連続して来る。`hora.deltas` の意味が：

- **仕様 A**: 「この和了単独の点数移動分」→ 2 件をループで加算する現在の実装が正しい
- **仕様 B**: 「この時点までの累積点数移動」→ 最後の `hora.deltas` だけを使うべきで、現在の実装はバグ

`tenhou-to-mjai` の `double_ron.json` を mjai 形式に変換して確認が必要。

**コード例（問題箇所）**:

```python
for hp in ks.hora_players:
    hora_list.append(HoraInfo(..., deltas=hp.deltas))
    for i in range(4):
        scores_after_list[i] += hp.deltas[i]  # ← ダブロン時に 2 回加算している
```

**検証手順**:

```bash
cd /Users/fumi/Downloads/TsumoLake/tenhou-to-mjai
# double_ron.json を mjai 形式に変換して 2 件の hora.deltas を確認
cargo run --bin convlog -- crates/convlog/tests/testdata/double_ron.json
```

- 仕様 A（単独分）であれば現在の実装は正しく、このバグは WONTFIX
- 仕様 B（累積値）であれば `scores_after_list` への加算をループ外に移す

**暫定ステータス**: double_ron.json での検証待ち

---

## [STYLE-4] final_rank 同点処理が Python の安定ソートに暗黙依存 ✅ 修正済み

**ファイル**: src/mjai/processor/process_game.py:91

**発見経緯**: Codex-QA-2 が `sorted()` の `key=` 式を読んで意図が伝わらないと指摘。
その後エンジニアが修正し、現在は修正済み状態。

**問題の詳細**:
初期実装の `key=lambda x: -x[1]` は同点時の順序を Python の安定ソート（TimSort）に依存していた。
天鳳ルールでは同点の場合「起家（player_id が小さいほど上位）」とする慣例があるが、
`enumerate(final_scores)` の順序（0, 1, 2, 3）と TimSort の安定性が偶然一致しているだけで、
意図が明示されていなかった。

**コード例（修正前 → 修正後）**:

```python
# 修正前（意図が不明瞭）
sorted_scores = sorted(enumerate(final_scores), key=lambda x: -x[1])

# 修正後（現在の実装）: 同点なら player_id が小さい方が上位と明示
sorted_scores = sorted(enumerate(final_scores), key=lambda x: (-x[1], x[0]))
```

**確認例**: p0=25000, p1=25000, p2=20000, p3=30000 のとき

```
修正前: [p3, p0, p1, p2] ← TimSort の安定性に偶然依存
修正後: [p3, p0, p1, p2] ← (-30000, 3), (-25000, 0), (-25000, 1), (-20000, 2) で明示的にソート
```

結果は同じだが、意図が key の第 2 要素 `x[0]` で明示されている。
