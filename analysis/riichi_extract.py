"""リーチ単位テーブルの抽出（Bronze MJSON → 1リーチ1行）。

Silver（`lake/silver/kyoku`）は1局1行の粒度で、
プレイヤーごとのリーチ宣言順目・手牌・放銃者を持たないため、
順目×待ち形の分析には Bronze の MJSON を直接読む必要がある。

このモジュールは notebook から import して使う。継続的に使うようになったら
`pipeline/` のスクリプトへ昇格させる（`doc/operations.md` の方針）。

用語:
    junme       そのプレイヤー自身の打牌通番（1始まり）。
                mjai-py の KyokuState は「親の打牌ごとに+1」だが、
                子から見た巡目がずれる（実測で14%のリーチが不一致）ため
                ここでは採用しない。
    elapsed     リーチ宣言打牌からの経過巡目。0 = 宣言打牌そのもの、
                1 = 一発圏（宣言者の次の打牌）。
"""

from __future__ import annotations

import json
import pathlib
from functools import lru_cache

# ---------------------------------------------------------------- 牌の表現

TILE_ORDER = [f"{n}{s}" for s in "mps" for n in range(1, 10)] + list("ESWNPFC")
TILE_INDEX = {t: i for i, t in enumerate(TILE_ORDER)}
# Bronze MJSON の赤五表記。Silver は 0m/0p/0s に正規化済みだが Bronze は 5mr
RED_MAP = {"5mr": "5m", "5pr": "5p", "5sr": "5s"}


def norm(pai: str) -> str:
    """赤五を通常の五に正規化する。待ち形判定では赤の区別は不要。"""
    return RED_MAP.get(pai, pai)


def tile_to_index(pai: str) -> int:
    return TILE_INDEX[norm(pai)]


def hand_to_counts(tiles: list[str]) -> tuple[int, ...]:
    counts = [0] * 34
    for t in tiles:
        counts[tile_to_index(t)] += 1
    return tuple(counts)


# ------------------------------------------------------------ 和了形の判定


@lru_cache(maxsize=None)
def _can_form_melds(counts: tuple[int, ...], need_melds: int) -> bool:
    """counts を need_melds 個の面子（順子/刻子）に分解できるか。"""
    if need_melds == 0:
        return all(c == 0 for c in counts)
    i = next((k for k, c in enumerate(counts) if c > 0), None)
    if i is None:
        return False
    c = list(counts)
    if c[i] >= 3:  # 刻子
        c[i] -= 3
        if _can_form_melds(tuple(c), need_melds - 1):
            return True
        c[i] += 3
    # 順子（字牌は不可、同一スート内に収まる場合のみ）
    if i < 27 and i % 9 <= 6 and c[i + 1] > 0 and c[i + 2] > 0:
        c[i] -= 1
        c[i + 1] -= 1
        c[i + 2] -= 1
        if _can_form_melds(tuple(c), need_melds - 1):
            return True
    return False


@lru_cache(maxsize=None)
def is_winning_hand(counts: tuple[int, ...], n_meld: int) -> bool:
    """副露/槓を n_meld 個持つ手の、和了形かどうか。"""
    total = sum(counts)
    if total != 14 - 3 * n_meld:
        return False

    if n_meld == 0 and total == 14:
        # 七対子
        if sum(1 for c in counts if c == 2) == 7:
            return True
        # 国士無双
        yaochu = (0, 8, 9, 17, 18, 26, 27, 28, 29, 30, 31, 32, 33)
        if all(counts[i] >= 1 for i in yaochu) and sum(counts[i] for i in yaochu) == 14:
            return True

    for i in range(34):  # 雀頭を選んで残りを面子分解
        if counts[i] >= 2:
            c = list(counts)
            c[i] -= 2
            if _can_form_melds(tuple(c), 4 - n_meld):
                return True
    return False


@lru_cache(maxsize=None)
def waits(counts13: tuple[int, ...], n_meld: int) -> tuple[int, ...]:
    """13枚形（副露込み）の待ち牌インデックス。"""
    out = []
    for i in range(34):
        if counts13[i] >= 4:
            continue
        c = list(counts13)
        c[i] += 1
        if is_winning_hand(tuple(c), n_meld):
            out.append(i)
    return tuple(out)


# ------------------------------------------------------------ 待ち形の分類


@lru_cache(maxsize=None)
def _meld_splits(counts: tuple[int, ...], need_melds: int) -> tuple:
    if need_melds == 0:
        return ((),) if all(c == 0 for c in counts) else ()
    i = next((k for k, c in enumerate(counts) if c > 0), None)
    if i is None:
        return ()
    out = []
    c = list(counts)
    if c[i] >= 3:
        c[i] -= 3
        for rest in _meld_splits(tuple(c), need_melds - 1):
            out.append(((i, i, i),) + rest)
        c[i] += 3
    if i < 27 and i % 9 <= 6 and c[i + 1] > 0 and c[i + 2] > 0:
        c[i] -= 1
        c[i + 1] -= 1
        c[i + 2] -= 1
        for rest in _meld_splits(tuple(c), need_melds - 1):
            out.append(((i, i + 1, i + 2),) + rest)
    return tuple(out)


def _decompositions(counts: tuple[int, ...], need_melds: int):
    """(雀頭index, 面子tuple列) の全分解を列挙する。"""
    for i in range(34):
        if counts[i] >= 2:
            c = list(counts)
            c[i] -= 2
            for melds in _meld_splits(tuple(c), need_melds):
                yield i, melds


def _shape_for_tile(counts13: tuple[int, ...], win: int, n_meld: int) -> set[str]:
    """win を和了牌としたとき、その牌が埋めた形の種類を返す。"""
    c14 = list(counts13)
    c14[win] += 1
    c14t = tuple(c14)
    shapes: set[str] = set()

    if n_meld == 0 and sum(c14t) == 14:
        # 七対子（単騎待ち扱い）
        if sum(1 for x in c14t if x == 2) == 7:
            shapes.add("単騎")
        # 国士無双（13面待ちも単騎の一種として扱う）
        yaochu = (0, 8, 9, 17, 18, 26, 27, 28, 29, 30, 31, 32, 33)
        if all(c14t[i] >= 1 for i in yaochu) and sum(c14t[i] for i in yaochu) == 14:
            shapes.add("単騎")

    for head, melds in _decompositions(c14t, 4 - n_meld):
        if head == win and counts13[win] == 1:
            shapes.add("単騎")  # 和了牌が雀頭を完成させた
        for m in melds:
            if win not in m:
                continue
            if m[0] == m[1] == m[2]:
                if counts13[win] == 2:
                    shapes.add("シャンポン")
            else:
                pos = m.index(win)
                if pos == 1:
                    shapes.add("嵌張")
                elif (m[0] % 9 == 0 and pos == 2) or (m[0] % 9 == 6 and pos == 0):
                    shapes.add("辺張")  # 12→3待ち / 89→7待ち
                else:
                    shapes.add("両面")
    return shapes


def classify_wait(counts13: tuple[int, ...], n_meld: int) -> tuple[str, int]:
    """(待ち形ラベル, 待ち牌種数) を返す。

    待ち形ラベルは実効枚数の代理変数にすぎない点に注意
    （「嵌張だが4枚生きている」と「両面だが残り1枚」は別物）。
    n_live_tiles と併せて解釈すること。
    """
    w = waits(counts13, n_meld)
    if not w:
        return ("不明", 0)
    if len(w) >= 3:
        return ("多面待ち", len(w))
    shapes: set[str] = set()
    for t in w:
        shapes |= _shape_for_tile(counts13, t, n_meld)
    if len(w) == 1:
        for s in ("両面", "嵌張", "辺張", "シャンポン", "単騎"):
            if s in shapes:
                return (s, 1)
        return ("不明", 1)
    if shapes == {"両面"}:
        return ("両面", 2)
    if shapes == {"シャンポン"}:
        return ("シャンポン", 2)
    if shapes == {"単騎"}:
        return ("ノベタン", 2)
    return ("複合待ち", 2)


# ------------------------------------------------------------ 抽出本体

# リーチ者から見た局の帰結
OUTCOME_RON_AGARI = "ron_agari"  # リーチ者が出和了
OUTCOME_TSUMO_AGARI = "tsumo_agari"  # リーチ者がツモ和了
OUTCOME_DEAL_IN = "deal_in"  # リーチ者が放銃した
OUTCOME_TSUMO_HIBARI = "tsumo_hibari"  # 他家のツモ和了を被った
OUTCOME_OTHER_RON = "other_ron"  # 他家間の横移動
OUTCOME_RYUKYOKU = "ryukyoku"  # 流局


def extract_game(path: pathlib.Path, strict: bool = True) -> list[dict]:
    """1ファイル（1半荘）から、リーチ1件1行のレコード列を返す。"""
    events = [json.loads(line) for line in path.read_text().splitlines()]
    out: list[dict] = []
    game_id = path.stem

    tehai: list[list[str]] = [[], [], [], []]
    n_meld = [0, 0, 0, 0]
    own_discards = [0, 0, 0, 0]
    visible = [0] * 34  # 河・副露・ドラ表示で場に見えている枚数
    oya = 0
    kyoku_seq = -1
    bakaze, kyoku_no, honba = "E", 1, 0
    live: dict[int, dict] = {}  # リーチ中のプレイヤー -> レコード
    reach_pending: dict[int, bool] = {}
    horas: list[tuple[int, int]] = []  # (winner, target)
    is_ryukyoku = False

    def see(pai: str) -> None:
        visible[tile_to_index(pai)] += 1

    def finish() -> None:
        """end_kyoku で live のレコードを確定させる。"""
        nonlocal live, horas, is_ryukyoku
        winners = {w for w, _ in horas}
        n_reach = len(live)
        for pid, rec in live.items():
            rec["n_reach_in_kyoku"] = n_reach
            if pid in winners:
                is_tsumo = any(w == pid and tg == pid for w, tg in horas)
                rec["outcome"] = OUTCOME_TSUMO_AGARI if is_tsumo else OUTCOME_RON_AGARI
            elif any(tg == pid and w != pid for w, tg in horas):
                rec["outcome"] = OUTCOME_DEAL_IN
            elif any(w == tg for w, tg in horas):
                rec["outcome"] = OUTCOME_TSUMO_HIBARI
            elif horas:
                rec["outcome"] = OUTCOME_OTHER_RON
            elif is_ryukyoku:
                rec["outcome"] = OUTCOME_RYUKYOKU
            out.append(rec)
        live = {}
        horas = []
        is_ryukyoku = False

    for ev in events:
        t = ev["type"]

        if t == "start_kyoku":
            kyoku_seq += 1
            tehai = [[norm(x) for x in h] for h in ev["tehais"]]
            n_meld = [0, 0, 0, 0]
            own_discards = [0, 0, 0, 0]
            visible = [0] * 34
            see(ev["dora_marker"])
            oya = ev["oya"]
            bakaze, kyoku_no, honba = ev["bakaze"], ev["kyoku"], ev["honba"]
            live, reach_pending, horas = {}, {}, []
            is_ryukyoku = False

        elif t == "dora":
            see(ev["dora_marker"])

        elif t == "tsumo":
            tehai[ev["actor"]].append(norm(ev["pai"]))

        elif t == "reach":
            reach_pending[ev["actor"]] = True

        elif t == "dahai":
            a = ev["actor"]
            pai = norm(ev["pai"])
            if pai in tehai[a]:
                tehai[a].remove(pai)
            own_discards[a] += 1
            see(pai)

            # リーチ中の各レコードを更新する。
            # elapsed は「リーチ者自身の打牌通番」で進める（0 = 宣言打牌）。
            # n_opp_discards は非リーチ者が打った牌の数＝放銃の機会数で、
            # 「1打あたりの危険度」（守備側視点）の分母になる。
            for pid, rec in live.items():
                if pid == a:
                    rec["_elapsed"] += 1
                else:
                    rec["n_opp_discards"] += 1

            if reach_pending.pop(a, False):
                # リーチ宣言打牌の直後の13枚手牌で待ちが確定する。
                # リーチ後は手牌不変（暗槓は待ちを変えられない）ため固定でよい。
                counts = hand_to_counts(tehai[a])
                if strict:
                    expect = 13 - 3 * n_meld[a]
                    assert sum(counts) == expect, (
                        f"{game_id} kyoku={kyoku_seq} p={a}: "
                        f"手牌{sum(counts)}枚 (期待{expect})"
                    )
                label, n_kinds = classify_wait(counts, n_meld[a])
                if strict:
                    assert label != "不明", (
                        f"{game_id} kyoku={kyoku_seq} p={a}: 待ち判定不能 "
                        f"{' '.join(sorted(tehai[a]))} n_meld={n_meld[a]}"
                    )
                wait_tiles = waits(counts, n_meld[a])
                # 待ち牌の実効残り枚数（自分の手牌と場に見えている分を引く）
                n_live = sum(
                    max(0, 4 - visible[i] - counts[i]) for i in wait_tiles
                )
                live[a] = {
                    "game_id": game_id,
                    "kyoku_seq": kyoku_seq,
                    "bakaze": bakaze,
                    "kyoku": kyoku_no,
                    "honba": honba,
                    "reach_player": a,
                    "is_oya": a == oya,
                    "declare_junme": own_discards[a],
                    "wait_shape": label,
                    "n_wait_kinds": n_kinds,
                    "n_live_tiles": n_live,
                    "n_meld": n_meld[a],
                    "outcome": "unknown",
                    "n_opp_discards": 0,
                    "_elapsed": 0,
                }

        elif t in ("chi", "pon", "daiminkan"):
            a = ev["actor"]
            for c in ev["consumed"]:
                c = norm(c)
                if c in tehai[a]:
                    tehai[a].remove(c)
                see(c)
            n_meld[a] += 1

        elif t == "ankan":
            a = ev["actor"]
            for c in ev["consumed"]:
                c = norm(c)
                if c in tehai[a]:
                    tehai[a].remove(c)
                see(c)
            n_meld[a] += 1

        elif t == "kakan":
            # ポン済みの面子に1枚加える。面子数は増えない
            a = ev["actor"]
            pai = norm(ev["pai"])
            if pai in tehai[a]:
                tehai[a].remove(pai)
            see(pai)

        elif t == "hora":
            horas.append((ev["actor"], ev["target"]))

        elif t == "ryukyoku":
            is_ryukyoku = True

        elif t == "end_kyoku":
            # ダブロンで hora が2回来るため、ここまで確定を遅らせる
            for pid, rec in live.items():
                rec["elapsed_at_outcome"] = rec.pop("_elapsed", 0)
            finish()

    return out


def extract_many(
    paths: list[pathlib.Path], strict: bool = True, progress: bool = True
) -> list[dict]:
    """複数ファイルから抽出する。"""
    rows: list[dict] = []
    total = len(paths)
    for i, p in enumerate(paths, 1):
        rows.extend(extract_game(p, strict=strict))
        if progress and (i % 2000 == 0 or i == total):
            print(f"  {i:,}/{total:,} files -> {len(rows):,} reach records")
    return rows
