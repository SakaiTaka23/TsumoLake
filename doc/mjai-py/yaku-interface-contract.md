# `mjai.yaku` インターフェース契約

複数人で並行実装するための**確定済みAPI契約**。この契約に反する変更を勝手に入れないこと。変更が必要だと判断した場合は実装を止めて統合担当に報告する。

設計の背景・実測データ・非対応ケースは `../../doc/yaku-recalculation.md` を読むこと（必読）。

---

## モジュール構成と担当

```
src/mjai/yaku/
├── __init__.py      # 公開API re-export のみ
├── tiles136.py      # 【担当A】136牌ID変換 + TilePool
├── conditions.py    # 【担当A】条件フラグ導出
└── evaluate.py      # 【担当B】HandEvaluator 呼び出し + 事後補正
```

`riichienv` は **optional dependency**（`[project.optional-dependencies] yaku`）。既にインストール済み。
未インストール環境でも `import mjai` が壊れないこと。`mjai/yaku/__init__.py` の中でのみ import する。

---

## `tiles136.py` — 担当A

```python
RED_TIDS: frozenset[int]                 # {16, 52, 88} = 5mr, 5pr, 5sr

def mjai_to_tid(tile: str) -> int:
    """MJAI表記 -> 136牌IDの代表値。riichienv.convert.mjai_to_tid のラッパ。"""

class TilePool:
    """1牌種4枚の物理牌プール。136IDが牌種境界を越えないことを保証する。"""
    def __init__(self) -> None: ...
    def take(self, tile: str) -> int:
        """MJAI表記を受け、未使用の具体的な136IDを1つ払い出す。
        赤五は赤のIDを、非赤五は非赤のIDを優先して返す。
        枯渇時は代表値（riichienv の base tid）を返し、例外は投げない。"""
    def give_back(self, tid: int) -> None:
        """牌を手牌から離れたときにプールへ戻す。重複追加はしない。"""
    def take_many(self, tiles: Sequence[str]) -> list[int]: ...
```

**重要**: `mjai-py` の表記は `5mr` / `5pr` / `5sr`（赤五）。`0m` 系ではない。`TILE_ORDER`（`mjai/state/tehai_state.py`）が正。

---

## `conditions.py` — 担当A

`riichienv.Conditions` を組み立てるための素材を、mjai-py の状態から導出する。

```python
@dataclass(frozen=True)
class HoraContext:
    """1和了ぶんの評価に必要な情報すべて。riichienv に依存しない純データ。"""
    actor: int
    target: int
    is_tsumo: bool
    hora_tile: str            # MJAI表記
    tehai: list[str]          # 和了牌を含まない手牌（MJAI表記）
    fuuros: list[Any]         # mjai の fuuro イベント/KakanFuuro のリスト
    dora_markers: list[str]
    ura_markers: list[str]    # リーチしていない和了者には空リストを渡す（呼び出し側でゲート）
    is_riichi: bool
    is_double_riichi: bool
    is_ippatsu: bool
    is_haitei: bool           # 海底摸月（ツモ和了時のみ True になりうる）
    is_houtei: bool           # 河底撈魚（ロン和了時のみ True になりうる）
    is_rinshan: bool          # 嶺上開花
    is_chankan: bool          # 槍槓
    player_wind: str          # "E"/"S"/"W"/"N"
    round_wind: str           # "E"/"S"/"W"/"N"
    honba: int
    kyotaku: int              # 局中に置かれたリーチ棒を含む供託本数
    is_oya: bool


def build_hora_contexts(events: Sequence[Any]) -> list[list[HoraContext]]:
    """1ゲームのイベント列を受け、局ごとの HoraContext リストを返す。
    戻り値の外側リストは start_kyoku の出現順（局順）、内側は hora のイベント順。
    和了がない局は空リストを要素として含める（局インデックスがずれないように）。
    """
```

### 導出ルール（`doc/yaku-recalculation.md` §5 が根拠。実測でここが精度を決める）

| フラグ | 導出 |
|---|---|
| `is_riichi` / `is_ippatsu` / `is_double_riichi` | **既存の `KyokuState.riichi_players[]` を使う**（`is_ipatsu` / `is_double_riichi` は既に正しく実装済み。作り直さない） |
| `is_haitei` | ツモ和了 かつ 生牌山が尽きている。**嶺上牌のツモは生牌山を消費しない**ので、カン直後のツモを除外して数える |
| `is_houtei` | ロン和了 かつ 生牌山が尽きている |
| `is_rinshan` | ツモ和了 かつ 直前が `ankan`/`kakan`/`daiminkan`（`KyokuState.is_chankan_rinshan`） |
| `is_chankan` | ロン和了 かつ `hora` の直前イベントが `kakan`。**このとき `hora_tile` は `kakan.pai`** |
| `hora_tile`（ツモ） | `TehaiState._hands[actor].tsumo` を使う。「手牌の最後の要素」で推測してはいけない |
| `hora_tile`（ロン） | 直前の `dahai.pai`。ただし槍槓は上記のとおり `kakan.pai` |
| `ura_markers` | **`is_riichi` が False の和了者には空リストを渡す**（ダブルロンで非リーチ側に裏ドラが乗る不具合の原因） |
| `kyotaku` | `start_kyoku.kyotaku` **＋ その局中の `reach_accepted` の件数**。これを忘れると検証が42%まで落ちる |

`KyokuState._last_pai` は現在 `dahai` / `tsumo` でしか更新されない。**`kakan` でも更新する**修正を入れてよい（担当Bと衝突しないよう、この修正は担当Aが行う）。

---

## `evaluate.py` — 担当B

```python
@dataclass(frozen=True)
class YakuResult:
    han: int | None
    fu: int | None
    yaku: list[str]           # 日本語の役名（riichienv Yaku.name）
    points: int | None        # 素点。供託・積み棒を含まない
    verified: bool            # 天鳳の deltas と厳密一致したか
    is_yakuman: bool
    error: str | None         # 評価失敗の理由。成功時は None


def evaluate_hora(ctx: HoraContext, *, allow_double_yakuman: bool = False) -> YakuResult:
    """HoraContext を riichienv で評価する。例外は投げず、失敗は YakuResult.error に入れる。"""


def verify_against_deltas(result: YakuResult, ctx: HoraContext, observed_delta: int) -> bool:
    """calculate_score(han, fu, is_oya, is_tsumo, honba).total と
    (observed_delta - 1000 * kyotaku) の厳密一致を判定する。"""
```

### 事後補正（`doc/yaku-recalculation.md` §5(e), §6(b) が根拠）

1. **役満のルールフラグ丸め**: `riichienv` の `HandEvaluator` には `GameRule` を渡す口がない。国士無双十三面で `han=26`（ダブル役満）が返るが天鳳は 32,000（シングル）だった実例がある。`allow_double_yakuman=False` のとき `han > 13` を 13 に丸める。
2. **裏ドラのゲート**: `ura_indicators` は `ctx.ura_markers` をそのまま渡す。ゲート自体は `conditions.py` 側の責務なので、ここでは二重にゲートしない。

### 例外の扱い（重要）

**PyO3 の Rust panic は通常の `Exception` を継承しない経路で飛んでくる。`except Exception` では抜けていく。`except BaseException` で捕まえること。** ただし `KeyboardInterrupt` / `SystemExit` は再送出する。

---

## `__init__.py` の公開API

```python
from mjai.yaku.conditions import HoraContext, build_hora_contexts
from mjai.yaku.evaluate import YakuResult, evaluate_hora, verify_against_deltas
from mjai.yaku.tiles136 import TilePool, mjai_to_tid

__all__ = [...]
```

---

## `to_records.py` への配線 — 担当B

`game_to_hora_records()` の各行に追加する。**フィールド名は変更しない**（`event-records-design.md` が予約済み）。

| フィールド | 型 | 内容 |
|---|---|---|
| `outcome_hora_han` | `int \| None` | 翻数 |
| `outcome_hora_fu` | `int \| None` | 符数 |
| `outcome_hora_yaku` | `list[str]` | 役名（日本語）。失敗時は `[]` |
| `outcome_hora_points` | `int \| None` | 素点 |
| `outcome_hora_verified` | `bool` | `deltas` と厳密一致したか |

**`outcome_hora_verified` を必ず出すこと。** 0.01%の不一致と0.07%の評価失敗を分析側で除外するために不可欠。「役データがある」と「役データが正しい」を列で区別できないと翻数分布が静かに歪む。

役計算は**オプトイン**にする。`riichienv` 未インストールでも既存の全テストが通ること。

```python
def game_to_hora_records(result, *, with_yaku: bool = False) -> list[dict]: ...
```

`with_yaku=False`（デフォルト）のときは役カラムを**出さない**（既存スキーマを壊さない）。

---

## 触ってはいけないもの

- 既存の `state/` の**振る舞い**（`_last_pai` の `kakan` 対応を除く）。既存テストは全て通し続けること
- `TILE_ORDER` の並び
- `game_to_kyoku_records()` / `game_to_action_records()` / `game_to_dahai_records()` の既存フィールド
- `pipeline/silver_schema.py`（今回のスコープ外）

## 完了条件

- `uv run pytest` が全て通る
- `uv run ruff check src tests` が通る（line-length 88, select = E,F,I）
- 実ログ500件で `deltas` 一致率 **99.9% 以上**
