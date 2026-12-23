# 翻数・符・役名の再計算（RiichiEnv 連携）

> **現状（リファクタ後）**: 実装は `mjai-py` から `pipeline/dagster_pipeline/yaku/`（import パスは `dagster_pipeline.yaku`）に移動した。`mjai-py` は `pydantic` のみに依存し、`riichienv>=0.4.12` は `pipeline` の依存である。テストは `pipeline/tests/test_yaku.py` / `test_evaluate_kan.py` / `test_tiles136.py` / `test_replay_hora_context.py`。本文の「`mjai.yaku`」「`mjai/yaku/`」「`mjai-py` 側」は設計・測定当時の呼び名で、現在は `dagster_pipeline.yaku`（および状態側の `mjai.replay` の `HoraEvent`）に読み替える。最新の実測は §3-C を参照。

MJSON に含まれていない `han` / `fu` / `yaku` / `hora_points` を、イベント列から**再計算**するための設計・実装プラン。

このドキュメントの §3-A・§3-B の数値は `2026-tenho-logs/`（12,188ファイル）の先頭 2,000〜3,000 ファイルに対する、当時の実装での実測値（過去の測定。現在の値は §3-C）。

---

## 0. 結論（3行）

- **役計算ライブラリを自作する必要はない。** [RiichiEnv](https://github.com/smly/RiichiEnv)（`pip install riichienv`, Apache-2.0, Rust実装）に委譲する。
- **mjai-py を RiichiEnv に置き換えるのも違う。** RiichiEnv には Silver に必要な「1イベント1行のフラットなレコード出力」がない。**mjai-py を主、RiichiEnv を役計算エンジンとして従**に置く。
- 実測一致率は、探索フェーズ（過去の測定）では単一和了局で **99.99%**（26,612件中26,610件）、速度 **4.6 ms/ゲーム**。現在の実装では実データ全件で 100% 一致（§3-C）。なお探索フェーズの数値は**5つの条件フラグを mjai-py 側で自前計算した場合**で、RiichiEnv 付属のヘルパーをそのまま使うと 98.96% に落ちる。

---

## 1. これまでのドキュメントの誤り

修正済みだが、経緯を残しておく。

| 誤っていた記述                                                                                    | 実際                                                                                                                                                                                        |
| ------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 旧 `analysis-guide.md`（削除済み、`operations.md`に統合）「`start_kyoku.tehais` は他家の手牌が `"?"` でマスクされている」               | **houou 牌譜では4人全員の配牌13枚が開示されている。** 2,000ファイルの全 `start_kyoku` を走査してマスクは1件もなかった。したがってイベント列を再生すれば全局・全プレイヤーの手牌を復元できる |
| `data-lake.md`「`han` / `fu` / `yaku` を Silver に持たせることは原理的に不可能」                  | **再計算可能。** 不可能なのは `ryukyoku_reason` のみ                                                                                                                                        |
| 旧 `doc/event-records-design.md`（削除済み）「役計算モジュールの独自実装が必要であり、実装コストが高い」 | 既製の Apache-2.0 ライブラリで足りる                                                                                                                                                        |

`hora` イベントが `type` / `actor` / `target` / `deltas` / `ura_markers` の5キーしか持たないこと自体は事実（7,213件で確認）。**「MJSON に入っていない」と「算出できない」は別**、というのが訂正の要点。

なお `deltas` からの**逆算は依然として不可能**。「3翻40符」と「4翻30符」はどちらも 7700 点で、点数から (han, fu) の組は一意に決まらない。使うのは逆算ではなく手牌からの再計算。

---

## 2. RiichiEnv の評価

`riichienv` 0.4.8。Rust コア + PyO3/maturin バインディング。**PyPI に wheel があるので Rust ツールチェーンは不要**。作者は Kohei Ozaki (smly)。

### 使える API

| API                                                                                           | 用途                                                                                                              |
| --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `HandEvaluator(tiles_136, melds).calc(win_tile, dora_indicators, ura_indicators, conditions)` | 本体。`WinResult`（`han` / `fu` / `yaku` / `ron_agari` / `tsumo_agari_oya` / `tsumo_agari_ko` / `yakuman`）を返す |
| `get_all_yaku()` / `get_yaku_by_id(id)`                                                       | 役IDから `name`（日本語）・`name_en`・`tenhou_id`・`mjsoul_id` を引く                                             |
| `calculate_score(han, fu, is_oya, is_tsumo, honba)`                                           | (翻,符) → 点数。**検算に使う**（後述）                                                                            |
| `calculate_shanten(tiles_136)`                                                                | シャンテン数。`lake/cache/shanten` を mjai-ts なしで作れる                                                        |
| `HandEvaluator.get_waits()` / `is_tenpai()`                                                   | 待ち・テンパイ判定                                                                                                |
| `riichienv.convert.mjai_to_tid()` 等                                                          | MJAI文字列 ⇔ 136牌ID 変換                                                                                         |

`HandEvaluator` は **136牌ID空間**（1牌種4枚 = 物理牌単位、`group = tid // 4`）を要求する。赤五は `16`(5m) / `52`(5p) / `88`(5s)。mjai-py の文字列表記との相互変換が必要（→ 実装プラン Step 1）。

### 2つの経路があり、速い方は使えない

| 経路                                                                                                  | 速度          | 一致率           | 判定                                                               |
| ----------------------------------------------------------------------------------------------------- | ------------- | ---------------- | ------------------------------------------------------------------ |
| `MjaiReplay.from_jsonl().take_kyokus()` → `Kyoku.take_win_result_contexts()`（Rust リプレイエンジン） | 0.4 ms/ゲーム | **35.91%**       | **使わない**。ほぼすべての和了に海底摸月／河底撈魚を誤って付与する |
| `riichienv.visualizer.viewer.MetadataInjector`（Python の可視化ヘルパー）                             | 4.6 ms/ゲーム | 99.99%（要修正） | **こちらを使う**。ただし公式には可視化用の内部クラス               |

`MetadataInjector` は `hora` イベントに `meta.score`（`han` / `fu` / `points` / `yaku`）と `meta.waits` を注入するだけのクラスで、Silver に必要なフラットレコードは出さない。**役計算の呼び出し方の参照実装として使い、必要なフラグは自前で渡す**のが現実的な落とし所。

### `Observation.encode()` は代替にならない

`Observation.encode()` は `(74, 34)` の float32 特徴テンソルを返す ML 用 API。`to_records.py` が出す「1イベント1行の人間可読な Parquet 行」とは目的が違い、RiichiEnv 側に後者に相当する API はない。**これが「mjai-py を丸ごと置き換える」を却下する理由。**

---

## 3. 実測精度の推移

**§3-A・§3-B の数値（98.96%〜99.99% / 99.76% など）はすべて過去の測定（旧実装・旧データ）で、現在の値は §3-C（単独和了 108,140 件が全件一致）。** 検証方法は §7。単一和了の局のみを対象に、天鳳の `deltas` と**厳密一致**するかで判定した。

### 3-A. 探索フェーズ（MetadataInjector ベース。過去の測定・旧実装）

| 構成                                  | 一致率                          |
| ------------------------------------- | ------------------------------- |
| `MetadataInjector` 素のまま           | 98.96%                          |
| ＋ 牌IDプールの修正                   | 98.97%（Rust panic が消える）   |
| ＋ 海底摸月 / 河底撈魚                | 99.51%                          |
| ＋ 嶺上開花                           | 99.72%                          |
| ＋ 一発（上流が既に正しく、効果なし） | 99.72%                          |
| ＋ ダブルリーチ                       | **99.92%**（2,000ゲーム）       |
| 同上・3,000ゲームで再測               | **99.9925%**（26,610 / 26,612） |

探索フェーズの 3,000 ゲーム内訳:

```
和了イベント          27,006
  うちダブルロン局        188 局 (376 件)
  単一和了              26,630 件
    スコア取得失敗 (NO_SCORE)  18 件
    評価できた              26,612 件
      一致                  26,610 件
      不一致                     2 件
流局イベント           4,975
```

**注意**: 最初の測定で 42% しか出なかったのは検証側のバグ（局中に置かれたリーチ棒を供託に足していなかった）。ライブラリの精度ではない。

### 3-B. mjai-py 実装後の実測結果（2026-08。過去の測定）

当時 `mjai.yaku` モジュール（`evaluate.py` + `conditions.py` + `tiles136.py`）を mjai-py に統合した直後の実測値。現在は `dagster_pipeline.yaku` に移動しており、数値は §3-C で置き換わっている。
天鳳2026年1月分 3,000 ゲームを対象にした `test_yaku.py` の実行結果。

| カテゴリ           | 一致数 / 評価数 | 一致率     |
| ------------------ | --------------- | ---------- |
| **全体**           | 26,483 / 26,547 | **99.76%** |
| 門前（リーチ含む） | 14,268 / 14,320 | 99.64%     |
| 副露あり           | 12,215 / 12,227 | **99.90%** |

実装後 3,000 ゲーム内訳:

```
和了イベント          ~27,000
  うちダブルロン局        188 局（除外）
  評価失敗              83 件（no_win_shape 等、除外）
  評価済み              26,547 件
    一致                26,483 件
    不一致                  64 件（0.24%）
```

**探索フェーズ比との差について**: 探索フェーズは MetadataInjector の内部実装に近い形で条件フラグを渡していた。mjai-py 実装では TehaiState を直接使う別経路のため、同一 3,000 ゲームで 64 件の残留不一致が出る。内訳と原因は §6 に詳しい。

主な差異要因（調査済み）:

| 要因                                                              | 件数（推定）   | 対処                                  |
| ----------------------------------------------------------------- | -------------- | ------------------------------------- |
| 9X indicator の suit-cycling 未対応（riichienv が `9s→E` と計算） | 数件           | 補正は riichienv 0.4.12 以降不要のため削除済み（`outcome_hora_yaku` に「ドラ」が載る） |
| 天鳳ローカルルール差異（MetadataInjector でも再現しない不一致）   | ~64 件中の大半 | 原理的に対応不能（§6-c 参照）         |

**採用判断**（当時の判断）: 副露あり 99.90%・全体 99.76% は実用上問題なく、**`riichienv` を役計算エンジンとして採用可能**。残留 0.24% は `outcome_hora_verified=False` で分析側から除外できる。

### 3-C. リファクタ後の実測結果（現在）

大規模リファクタ（`mjai.replay` の導入、`dagster_pipeline.yaku` への移動、下記の不具合修正）後に、実データ `lake/bronze/landing/tenhou/*.mjson`（12,188ファイル）の**全件**を `build_hora_contexts` + `evaluate_hora` + `verify_against_deltas` で検証した結果。

| 項目                  | 値                         |
| --------------------- | -------------------------- |
| 対象                  | 実データ 12,188 対局（ファイル）、うち単独和了（ダブロンを除く）108,140 件 |
| 一致（`verified`）    | 108,140 / 108,140 = **100%** |
| `no_win_shape`        | 0 件                       |

§3-A・§3-B（99.99% / 99.76% など）は、**過去の測定（旧実装・旧データ。先頭2,000〜3,000ファイル）**で、**現在の実装の値ではない**。現在の値は上の表（単独和了 108,140 件が全件一致）。差が出た主な理由は、リファクタに伴う次の修正による。

- 海底・河底の判定: 嶺上ツモも山を1枚消費する（カンのたびに王牌補充で山が1枚減る）ので、`KawaState.remaining` は全 Tsumo を数える。`is_haitei` は嶺上ツモ和了を除き、`is_houtei` は槍槓ロンを除く。嶺上ツモ後の打牌へのロンは山が空なら河底。槍槓のダブロンは両者に槍槓
- riichienv 0.4.8〜0.4.12 のバグ（カンがちょうど2つの手で和了牌が二重化し `no_win_shape`）を `evaluate_hora` で回避している（`pipeline/dagster_pipeline/yaku/evaluate.py` のコメントと、カナリアテスト `test_riichienv_two_kan_double_win_tile_canary`（`pipeline/tests/test_evaluate_kan.py`）を参照）
- 加槓の元ポンの検索は赤五を同一視。`remove_tehai` は手牌に無い牌を除こうとすると警告ログ（`state mismatch?`）を出して継続。`TilePool` は同一牌種の5枚目で `ValueError`
- `hora_points`（`outcome_hora_points`）は和了者が受け取る合計の素点（積み棒・供託を含まない）を `calculate_score(min(han, 13), fu, is_oya, is_tsumo, 0).total`（`_score_han`）で計算する（以前は親ツモ0など誤りがあった）。点数計算には 13 翻で頭打ちにした翻数を使う（天鳳は倍役満なし）。一方、報告する `han`（`outcome_hora_han`）は、役満（`is_yakuman`）のみ 13 に丸め、役満でない数え役満は実際の翻数のまま（13 を超えうる。例: 合成した手（リーチ・一発・ツモ・平和・断幺九・二盃口・清一色＋ドラ6）で `han=20`・`is_yakuman=False`・親の `hora_points=48000`。実データの先頭1,500ファイルには該当例がなく、13 翻以上はすべて役満の 13 だった）

> 上の 108,140 件・100% は今回の検証を実行した担当からの申し送りに基づく数値で、本ドキュメント更新時に再実行はしていない。`pipeline/tests/test_yaku.py` の `test_real_logs_match_rate` は同じ検証を先頭 300 ファイルに対して行い、`error` 0 件・不一致 0 件（しきい値 100%）を要求する（実データがなければ skip）。

---

## 4. 実装プラン

当初は `mjai-py` に `mjai.yaku` サブモジュールを追加し、`riichienv` をオプショナル依存にする計画だった。

> **実装後の実態**: 実装は最終的に `pipeline/dagster_pipeline/yaku/` に置かれ、`riichienv>=0.4.12` は `pipeline/pyproject.toml` の通常の `dependencies`（必須）。`mjai-py` は `riichienv` に依存しない。テスト（`pipeline/tests/test_yaku.py`）は `pytest.importorskip("riichienv")` を残しているが、pipeline では必須依存なので実際にスキップされることはない（API は [`doc/mjai-py/yaku-interface-contract.md`](./mjai-py/yaku-interface-contract.md)）。以下のツリーは当初の計画で、現在のパスは `pipeline/dagster_pipeline/yaku/`。

```
mjai-py/
├── pyproject.toml                    # 計画: [project.optional-dependencies] yaku = ["riichienv>=0.4.8"]（実際は未実施。現在は pipeline/pyproject.toml の依存 riichienv>=0.4.12）
└── src/mjai/yaku/                    # （計画時のパス。現在は pipeline/dagster_pipeline/yaku/）
    ├── __init__.py                   # public: evaluate_hora()
    ├── tiles136.py                   # Step 1: 表記変換 + TilePool
    ├── conditions.py                 # Step 2: 条件フラグの導出
    └── evaluate.py                   # Step 3: HandEvaluator 呼び出し + 事後補正
```

### Step 1: 表記変換と牌IDプール（`tiles136.py`）

`5mr` ⇔ 136ID の変換自体は `riichienv.convert.mjai_to_tid()` がやってくれる。**問題は「同じ牌種の4枚をどう割り当てるか」**。

上流 `MetadataInjector._get_tid()` は局ごとの単調増加カウンタで `base_tid + cnt` を返す。ある牌種が5回目に登場した瞬間（ツモ→打牌→他家がツモ、カンドラ等）**次の牌種のID空間に溢れて手牌とドラ表示牌を静かに壊す**。これが「1翻足りない」約0.9%の原因であり、`hand_evaluator.rs:113` で `index out of bounds: the len is 34 but the index is 35` の Rust panic（500ゲームに1件）も引き起こす。

実際の物理牌プールを持てば原理的に溢れない。

```python
import riichienv.convert as cvt

RED_TIDS = {16, 52, 88}   # 5mr, 5pr, 5sr


class TilePool:
    """1牌種4枚の物理牌プール。136IDが牌種境界を越えないことを保証する。"""

    def __init__(self) -> None:
        self.available: dict[int, list[int]] = {
            group: list(range(group * 4, group * 4 + 4)) for group in range(34)
        }

    def take(self, tile_str: str) -> int:
        base = cvt.mjai_to_tid(tile_str)
        group = base // 4
        want_red = base in RED_TIDS
        pool = self.available.get(group, [])
        for i, t in enumerate(pool):
            if (t in RED_TIDS) == want_red:
                return pool.pop(i)
        if pool:
            return pool.pop(0)
        return base   # 枯渇（正常なログでは起こらない）

    def give_back(self, tid: int) -> None:
        group = tid // 4
        if tid not in self.available.setdefault(group, []):
            self.available[group].append(tid)
```

**プールは `start_kyoku` ごとにリセットする。** 打牌で手牌を離れた牌を `give_back()` すべきかは実装方針次第（1局で同一牌種が5回以上「手牌に入る」ことは通常ないため、リセットだけでも 99.99% には届く）。

検証段階では `MetadataInjector` をサブクラス化してこのプールを差し込んだ。

```python
from riichienv.visualizer.viewer import MetadataInjector as _Base


class FixedInjector(_Base):
    def __init__(self, events):
        super().__init__(events)
        self._pool = TilePool()

    def _get_tid(self, tile_str: str) -> int:
        if self.tile_counts == {}:          # 基底クラスは start_kyoku でこれを空にする
            self._pool = TilePool()
            self.tile_counts = {"_": 0}
        return self._pool.take(tile_str)
```

本実装では `MetadataInjector` に依存せず、`mjai-py` の `TehaiState` が持つ手牌をそのまま136IDに変換する方が素直。`TehaiState._hands[i].tehai` と `.fuuros` は既に正しく維持されているので、**手牌復元のロジックを二重に持つ必要はない**。

### Step 2: 条件フラグの導出（`conditions.py`）

`Conditions` のうち、**RiichiEnv 側が埋めてくれない／間違えるもの**を mjai-py 側で計算する。幸い `KyokuState` / `KawaState` がほぼ持っている。

| フラグ                          | 上流の状態                                                                                                           | mjai-py 側の導出元                                                                                                                     |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `haitei`（海底摸月）            | `MetadataInjector` に `self.is_haitei` はあるが**代入されず `Conditions()` にも渡されない**（デッドコード）          | `KawaState.is_haitei_hotei` かつツモ和了。**嶺上牌のツモは山を消費しない**ので、カン直後のツモを除外して数える必要がある               |
| `houtei`（河底撈魚）            | 同上                                                                                                                 | `KawaState.is_haitei_hotei` かつロン和了                                                                                               |
| `rinshan`（嶺上開花）           | `self.is_rinshan` は代入されるが `rinshan=self.is_rinshan if is_tsumo else False` の経路で実際には発火していなかった | `KyokuState.after_kan` かつツモ和了                                                                                           |
| `ippatsu`（一発）               | **上流は正しい**（`ippatsu_eligible`）。修正不要                                                                     | `KyokuState.riichi_players[].is_ippatsu` — 既に実装済み                                                                                  |
| `double_riichi`（ダブルリーチ） | **和了時点**の `is_first_round_of_kyoku` から計算しているため、和了自体が第1巡でないと発火しない = ほぼ機能しない    | `KyokuState.riichi_players[].is_double_riichi` — **既に正しく実装済み**（`_is_double_riichi` を `reach_accepted` の時点で確定させている） |
| `chankan`（槍槓）               | `self.is_chankan` を渡してはいるが、そもそも和了牌の特定に失敗する（→ §5）                                           | その和了が加槓に対するロンか（`HoraEvent` が直近の `dahai` / `kakan` を `ron_source` として保持し、それが `kakan` なら槍槓。ダブロンの2人目でも付く）                                                                                             |
| `player_wind` / `round_wind`    | —                                                                                                                    | `KyokuState.wind(pid)` / `bakaze`                                                                                                      |
| `riichi_sticks` / `honba`       | —                                                                                                                    | `KyokuState.kyotaku` / `honba`                                                                                                         |

**つまり mjai-py 側で新規に必要なのは実質「海底/河底の嶺上補正」と「槍槓判定」だけ。** ダブルリーチと一発は既にある。

検証で使った海底/河底の数え方（山残り70枚から、嶺上ツモを除外して減算）:

```python
if t == "tsumo":
    draws += 1
    if not after_kan:            # 嶺上牌は生牌山を消費しない
        is_final_draw = draws >= 70
```

### Step 3: 評価と事後補正（`evaluate.py`）

```python
def evaluate_hora(hand_136, melds, win_tile_136, dora_136, ura_136, cond) -> WinResult:
    calc = HandEvaluator(hand_136, melds)
    return calc.calc(win_tile_136, dora_indicators=dora_136,
                     ura_indicators=ura_136, conditions=cond)
```

ここに §5 の補正（役満のルールフラグ、ダブルロンの裏ドラ）を被せる。

### Step 4: `to_records.py` への配線

`game_to_hora_records()` / `action_records` の hora 行に以下を追加する（命名は実装済みの `pipeline/dagster_pipeline/silver_schema.py` に準拠）。

| フィールド              | 型            | 内容                                     |
| ----------------------- | ------------- | ---------------------------------------- |
| `outcome_hora_han`      | `int \| null` | 翻数。役満は13に丸める。数え役満は13超もありうる。評価失敗（`YakuResult.error`）時は null |
| `outcome_hora_fu`       | `int \| null` | 符数                                     |
| `outcome_hora_yaku`     | `list[str]`   | 役名（`Yaku.name` の日本語）。失敗時は空 |
| `outcome_hora_points`   | `int \| null` | 素点（供託・積み棒を含まない）           |
| `outcome_hora_verified` | `bool \| null` | **`deltas` と厳密一致したか**（後述）。`true` 一致 / `false` 不一致 / `null` 未検証（ダブロン） |

**`outcome_hora_verified` を必ず持たせること。** 0.01% の不一致と 0.07% の評価失敗を分析側で除外できるようにするため。「役データがある」と「役データが正しい」を列で区別できないと、翻数分布の集計が静かに歪む。

### Step 5: Silver への反映

`kyoku` テーブルに `han` / `fu` / `yaku` / `hora_points` を足す方針は取らない。**ダブルロンで2値になる**ため、`kyoku`（1局1行）には収まらない。

- 和了粒度の新テーブル `lake/silver/hora/source=tenhou/year=*/month=*/` を作る（`game_to_hora_records()` の出力 + 役情報）。**実装済み**: Dagsterの `hora` アセット（`pipeline/dagster_pipeline/assets.py`、monthlyパーティション）
- `kyoku` とは `(game_id, kyoku_seq)` で JOIN する（当初は `(game_id, bakaze, kyoku, honba)` だったが、`kyoku_seq` 追加で置き換え）
- 一意キーは `(game_id, kyoku_seq, hora_seq)`

役カラムが埋まらない場合の縮退設計: 現在は `riichienv` が pipeline の必須依存で、`_yaku_available` のような機能検出フラグは無い。`pipeline/dagster_pipeline/to_records.py` が1和了ごとに `evaluate_hora` を呼び、評価に失敗した場合（`evaluate_hora` は例外を投げず `YakuResult.error` に理由を入れて返す）は、警告ログを出さず、その行の `outcome_hora_han` / `fu` / `points` が `null`、`outcome_hora_yaku` が空リスト `[]`（`null` ではない）、`outcome_hora_verified=False`（不一致扱い）になって継続する。ダブロンの行は検算対象外で `outcome_hora_verified=null`。`to_records.py` には `evaluate_hora` / `verify_against_deltas` が予期せず例外を投げた場合に警告ログを出して継続する防御的な `except` もあるが、両関数とも内部で例外を捕捉するため通常は到達しない。`bronze_to_silver.py` は存在しない（Dagsterの `@asset` に置き換わった）。

---

## 5. RiichiEnv では満たせず mjai-py 側で行うこと

Step 2 のフラグ計算のほかに、以下が必要。

### (a) 牌IDの割り当て

Step 1 の `TilePool`。上流の実装は牌種境界を越えて壊れる。**mjai-py 側の責務。**

### (b) 5つの条件フラグ

Step 2 の表のうち `haitei` / `houtei` / `rinshan` / `ippatsu` / `double_riichi`。これを渡すかどうかで 98.96% → 99.92% が決まる。**mjai-py 側の責務。**

### (c) 槍槓時の和了牌の特定

`MetadataInjector` は「ロンなら直前の `dahai` の牌」で和了牌を決める。槍槓は**加槓の牌でロンする**ので、この経路では和了牌が見つからず評価が丸ごと失敗する（3,000ゲーム中4件）。

mjai-py 側では、ロンの和了牌を「直近の `dahai` / `kakan` の牌」とし、それが `kakan` なら **`kakan.pai` を和了牌とし `chankan=True` を立てる**。現在の実装（`mjai.replay.HoraEvent` / `is_chankan`）は `hora` の直前イベントを見るのではなく、`KyokuReplay` が直近の `dahai` / `kakan` を `ron_source` として `hora` を挟んでも保持するので、槍槓のダブロンでは2人目の和了にも `chankan=True` と同じ `kakan.pai` が付く。（当初案は `KyokuState._last_pai` を `kakan` でも更新する方式だったが、実装は `ron_source` 方式に置き換わっている。）

### (d) 多重カンを含むツモ和了での和了牌の特定

同じく `MetadataInjector` の「ツモなら手牌の最後の要素」というヒューリスティックが、1局に複数のカン（`kakan` / `ankan`）が入ると崩れる（3,000ゲーム中14件）。

mjai-py には `TehaiState._hands[i].tsumo` という**ツモ牌そのもののフィールド**があるので、推測せずにこれを使えば構造的に起きない。**上流のヘルパーを使わず自前で手牌を渡す理由がここにある。**

### (e) ダブルロンの裏ドラのゲーティング

ダブルロン局を1和了ずつ評価すると 354/376 = **94.15%** に落ちる。原因は上流が **`ura_markers` を非リーチの和了者にも適用している**こと（断幺九のみの和了者に裏ドラが乗っていた）。

`ura_markers` は `hora` イベントに1つだけ入るが、**裏ドラが有効なのはリーチしていた和了者だけ**。mjai-py 側で `ura_indicators=ura if riichi_declared[actor] else []` とゲートする。

加えて、**積み棒と供託は頭ハネ（イベント順で先の和了者）にのみ入る**。素点の再計算と `deltas` の照合ではこれを考慮する。

### (f) フラットな Parquet レコードの出力

RiichiEnv 側に相当機能がない（`Observation.encode()` は ML 特徴テンソル）。`to_records.py` をそのまま使い続ける。**これが「mjai-py 置き換え」を却下する主要因。**

---

## 6. 両方を使っても満たせない特例

### (a) `ryukyoku_reason` — 原理的に復元不可能

`ryukyoku` イベントのキーは `type` と `deltas` の**2つだけ**（3,000ファイル / 4,975イベントすべてで確認）。

| 流局種別 | 打牌列からの判定                                                                                       |
| -------- | ------------------------------------------------------------------------------------------------------ |
| 荒牌平局 | **判定可能**（山が尽きている）                                                                         |
| 九種九牌 | **判定可能**（第1巡・打牌0・`deltas` 全0）                                                             |
| 四風連打 | **判定可能**（同じ風牌が4連続で打たれている）                                                          |
| 四家立直 | **不可能** — 4人リーチ後の流局と荒牌平局を `deltas` で区別できない                                     |
| 三家和   | **不可能** — 天鳳のルール設定次第で流局にも和了にもなる                                                |
| 四槓散了 | **不可能** — カン4回は `num_kans` で分かるが、散了で終わったのか偶然その局が流局したのかが判別できない |

前3者はヒューリスティックで埋められるが**推定であって復元ではない**ので、実装するなら列名を `ryukyoku_reason_inferred` にして推定であることを型で示すべき。

### (b) 役満のルールフラグ差 — 天鳳のローカルルールが取れない

不一致2件のうち1件は**国士無双十三面待ち**。RiichiEnv は `han=26`（ダブル役満）として 64,000 点を出したが、天鳳の `deltas` は 32,000（シングル役満）だった。

RiichiEnv には `GameRule.is_kokushi_musou_13machi_double` 等のフラグが**あるが、`HandEvaluator` のコンストラクタにも `calc()` にも `GameRule` を渡す口がない**（`MjaiReplay.from_jsonl(path, rule=...)` と `Kyoku.steps(rule=...)`、つまり §2 で却下した壊れた経路からしか指定できない）。

対処は事後補正のみ。

```python
# ダブル役満を認めないルール下では 13翻*2 = 26 を 13 に丸める
if res.yakuman and res.han > 13:
    han = 13 * (res.han // 13) if allow_double_yakuman else 13
```

**そして、そもそもどのルールで打たれた局なのかが MJSON から分からない。** `start_game` は `names` / `kyoku_first` / `aka_flag` しか持たず、`room_id`（`00a9` 等）からダブル役満・数え役満の扱いを推定するしかない。**ここは原理的に外部知識が必要な領域。**

### (c) 残余の不一致（26,612件中2件 = 0.008%）

上記の国士十三面1件と、七対子＋立直・裏ドラの局で 4,000 点低く出た1件。後者は原因未特定。**この規模では追う価値がない**と判断し、`outcome_hora_verified=False` で分析から除外できるようにするのが正解。

### (d) 評価失敗（27,006件中18件 = 0.067%）

§5 の (c)(d) の和了牌特定失敗。**mjai-py 側の実装で解消できる見込み**だが、実装後に再測するまでは「両方でも満たせない」側に置いておく。

### (e) `deltas` からの逆算は不可能（再掲）

(han, fu) → 点数は単射でない。3翻40符 = 4翻30符 = 7700。**逆算の実装を試みてはいけない。**

---

## 7. 検証方法（回帰テストに必ず入れる）

`han` / `fu` が正しいかを「見て確かめる」ことはできない。**天鳳の `deltas` を正解として厳密一致で判定する。**

```python
from riichienv import calculate_score

# 期待される和了者の収支を (han, fu, 親か, ツモか, 本場, 供託) から組み立てる
observed = hora["deltas"][actor] - 1000 * kyotaku
computed = calculate_score(han, fu, actor == oya, is_tsumo, honba).total
assert observed == computed
```

**落とし穴**: `kyotaku` は `start_kyoku.kyotaku`（局開始時の供託）だけでは足りない。**その局中に置かれたリーチ棒（`reach_accepted`）も加算する**こと。これを忘れると一致率が 42% まで落ちる。

```python
elif ev["type"] == "reach_accepted":
    kyotaku += 1
```

対象は**単一和了の局のみ**に絞る。ダブルロンは頭ハネの積み棒・供託配分が絡むので別テストにする。

推奨する回帰テストの形:

- `pipeline/tests/test_yaku.py` の `test_real_logs_match_rate` — 実データ（`lake/bronze/landing/tenhou`、先頭300ファイル、決定的）の単独和了で、`evaluate_hora` の error 0 件・`verify_against_deltas` 不一致 0 件（しきい値100%）を要求する（実装済み）。加えて、各局の和了コンテキスト件数がイベント列の和了件数と一致しない場合は、その局を除外せずアサート失敗にする（局数の不一致も同様）。当初は「3,000ファイルで一致率 99.7% 未満なら失敗」だったが、§3-C の通り現在は全件一致なので100%に引き上げた
  - 当初 99.9% にしなかった理由（天鳳ローカルルール差異による残留 ~0.24%）は、§3-B の測定当時の不具合が解消された現在は該当しない
- 役満・槍槓・嶺上開花・海底摸月・ダブルリーチの各1局を最小フィクスチャとして `tests/fixtures/` に固定（未実装）
- `riichienv` 未インストール時は `pytest.importorskip` でスキップ（pipeline では必須依存のため通常は発生しない）

**panic を捕まえるには `BaseException` を使う。** PyO3 の Rust panic は通常の `Exception` を継承しない経路で飛んでくるため、`except Exception` では抜けていく。

---

## 8. 副産物: シャンテン数

`riichienv.calculate_shanten(tiles_136)` が Rust 実装で使える。

`data-lake.md` / `operations.md` は `lake/cache/shanten` の生成に **mjai-ts (Node.js) の呼び出し**を前提にしているが、役計算のために `riichienv` を入れるなら**同じ依存でシャンテン数も計算できる**。Node.js プロセス起動のオーバーヘッドがなくなるため、全局処理の見積もり（数時間）は大幅に短縮できる見込み。役計算の実装が済んだら、`pipeline/compute_shanten.py` の設計を mjai-ts 前提から `riichienv` 前提に切り替えることを検討する。

> **実装後**: これは `pipeline/dagster_pipeline/shanten.py`（`dagster_pipeline.shanten`、旧 `mjai.shanten`）と Silver の `shanten` アセットとして実装済み（[`data-lake.md`](./data-lake.md) の `shanten/` テーブル）。`compute_shanten.py` は作られていない。

---

## 9. 作業順序

| 順  | 作業                                                                             | 状態                           |
| --- | -------------------------------------------------------------------------------- | ------------------------------ |
| 1   | `riichienv` を optional dependency に追加（`uv add --optional yaku riichienv`）  | ❌ 実施せず。`pipeline/pyproject.toml` の通常依存（`riichienv>=0.4.12`） |
| 2   | `mjai/yaku/tiles136.py`（現 `dagster_pipeline/yaku/tiles136.py`）（`TilePool` + 表記変換）                                 | ✅ 完了                        |
| 3   | `KyokuState._last_pai` を `kakan` でも更新（槍槓の和了牌）                       | ✅ 完了                        |
| 4   | `mjai/yaku/conditions.py`（現 `dagster_pipeline/yaku/conditions.py`）（海底/河底の嶺上補正・槍槓判定。他は既存フラグを流用） | ✅ 完了                        |
| 5   | `mjai/yaku/evaluate.py`（現 `dagster_pipeline/yaku/evaluate.py`）（`HandEvaluator` 呼び出し + 役満丸め + 裏ドラゲート）    | ✅ 完了（9X cycling 補正は riichienv 0.4.12 以降不要のため削除） |
| 6   | `test_yaku.py`（現 `pipeline/tests/test_yaku.py`。当初は実ログ3,000件で一致率 ≥99.7%、現在は先頭300件で100%） | ✅ 完了・PASS                  |
| 7   | `to_records.py` に `outcome_hora_*` を追加（`outcome_hora_verified` を忘れない） | ✅ 完了                        |
| 8   | `hora` テーブルをSilverに追加                                                    | ✅ 完了（Dagsterの `hora` アセット、`pipeline/dagster_pipeline/assets.py`） |

2〜8 は完了。1（optional dependency化）だけはパッケージ定義に反映されていない（上記「実装プラン」節参照）。
