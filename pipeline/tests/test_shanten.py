"""dagster_pipeline.shanten のテスト。"""

from __future__ import annotations

import random

import pytest
from dagster_pipeline.shanten import (
    KIND_TILES,
    NUM_KINDS,
    evaluate_discards,
    kuikae_forbidden,
    shanten,
    shanten_counts,
    tile_kind,
    to_counts,
    ukeire,
    ukeire_counts,
)


def _h(s: str) -> list[str]:
    """'123m456p11z' 形式（z: 1=E..7=C）を MJAI 表記のリストに変換する。"""
    honors = "ESWNPFC"
    out: list[str] = []
    nums: list[str] = []
    for ch in s:
        if ch.isdigit():
            nums.append(ch)
        else:
            for n in nums:
                out.append(honors[int(n) - 1] if ch == "z" else f"{n}{ch}")
            nums = []
    return out


# ---------------------------------------------------------------------------
# 変換
# ---------------------------------------------------------------------------


class TestTileKind:
    def test_order(self):
        assert [tile_kind(t) for t in ("1m", "9m", "1p", "1s", "E", "C")] == [0, 8, 9, 18, 27, 33]

    @pytest.mark.parametrize("red", ["5mr", "0m"])
    def test_red_five_is_same_kind(self, red):
        assert tile_kind(red) == tile_kind("5m")

    def test_invalid(self):
        with pytest.raises(ValueError):
            tile_kind("1z")

    def test_kind_tiles_roundtrip(self):
        assert len(KIND_TILES) == NUM_KINDS
        assert all(tile_kind(t) == i for i, t in enumerate(KIND_TILES))


# ---------------------------------------------------------------------------
# シャンテン数
# ---------------------------------------------------------------------------


class TestShanten:
    @pytest.mark.parametrize(
        ("hand", "expected"),
        [
            ("123m456p789s11z12s", 0),  # 聴牌
            ("123m456p789s11z123s", -1),  # 和了形（14枚）
            ("123m456p789s11z12s7z", 0),  # 14枚: 7z を切れば聴牌
            ("1122m3344p5566s7z", 0),  # 七対子聴牌
            ("19m19p19s1234567z", 0),  # 国士13面待ち
            ("147m258p369s1357z", 6),
            ("456p789s11z12s", 0),  # 1副露後 10枚
            ("789s11z12s", 0),  # 2副露後 7枚
            ("11z12s", 0),  # 3副露後 4枚
            ("1z", 0),  # 4副露後 単騎
            ("11z", -1),  # 4副露後 和了
            ("1199m1199p11s", 2),  # 10枚の5対子は七対子扱いしない
        ],
    )
    def test_known_hands(self, hand, expected):
        assert shanten(_h(hand)) == expected

    def test_red_five_same_as_normal(self):
        assert shanten(["5mr" if t == "5m" else t for t in _h("345m456p789s11z12s")]) == 0

    @pytest.mark.parametrize(
        "counts",
        [
            [0] * NUM_KINDS,  # 0枚
            [3] + [0] * 33,  # 3枚（3n）
            [5] + [1] * 8 + [0] * 25,  # 5枚目
            [1] * 15 + [0] * 19,  # 15枚
        ],
    )
    def test_invalid_counts_raise_value_error(self, counts):
        """riichienv の panic（BaseException）ではなく ValueError になる。"""
        with pytest.raises(ValueError):
            shanten_counts(counts)


# ---------------------------------------------------------------------------
# 有効牌
# ---------------------------------------------------------------------------


def _ukeire_bruteforce(counts: list[int]) -> tuple[int, ...]:
    s = shanten_counts(counts)
    kinds = []
    for k in range(NUM_KINDS):
        if counts[k] >= 4:
            continue
        counts[k] += 1
        if shanten_counts(counts) < s:
            kinds.append(k)
        counts[k] -= 1
    return tuple(kinds)


class TestUkeire:
    def test_ryanmen_tenpai(self):
        u = ukeire(_h("123m456p789s11z23s"))
        assert u.shanten == 0
        assert u.tiles == ["1s", "4s"]
        assert u.count == 8

    def test_count_excludes_own_tiles(self):
        # 11123s + EE: 1s-4s の両面と 1s-E のシャンポン。1s は自分で 3 枚使っていて残り 1 枚
        u = ukeire(_h("111s456p789m11z23s"))
        assert u.tiles == ["1s", "4s", "E"]
        assert u.count == 1 + 4 + 2

    def test_fifth_copy_never_counted(self):
        # 1111s23s + E: 待ちは E 単騎のみ。1s（5 枚目）を引けば 111s+123s になるが数えない
        hand = _h("1111s23s456p789m1z")
        u = ukeire(hand)
        assert u.shanten == 0
        assert u.tiles == ["E"]
        counts = to_counts(hand)
        assert u.count == sum(4 - counts[tile_kind(t)] for t in u.tiles)

    def test_kokushi_ukeire_isolated_yaochu(self):
        # 国士 1 シャンテン: 手にない么九（9s）を引いても下がる（枝刈りで落ちない）
        u = ukeire(_h("19m19p1s1234567z5z"))
        assert "9s" in u.tiles

    def test_seen_visible(self):
        counts = to_counts(_h("123m456p789s11z23s"))
        seen_visible = list(counts)
        seen_visible[tile_kind("1s")] += 3  # 河などに 1s が 3 枚見えている
        u = ukeire_counts(counts, seen_visible=seen_visible)
        assert u.count == 8
        assert u.count_visible == 1 + 4

    def test_pruning_matches_bruteforce(self):
        random.seed(0)
        wall = [k for k in range(NUM_KINDS) for _ in range(4)]
        for size in (13, 10, 7, 4, 1):
            for _ in range(300):
                counts = [0] * NUM_KINDS
                for k in random.sample(wall, size):
                    counts[k] += 1
                assert ukeire_counts(counts).kinds == _ukeire_bruteforce(counts), counts


# ---------------------------------------------------------------------------
# 打牌候補
# ---------------------------------------------------------------------------


class TestEvaluateDiscards:
    def test_best_discard(self):
        hand = to_counts(_h("123m456p789s11z23s7z"))
        evals = {e.tile: e for e in evaluate_discards(hand)}
        assert set(evals) == {
            "1m",
            "2m",
            "3m",
            "4p",
            "5p",
            "6p",
            "7s",
            "8s",
            "9s",
            "E",
            "2s",
            "3s",
            "C",
        }
        assert evals["C"].shanten_after == 0
        assert evals["C"].ukeire.count == 8
        assert evals["E"].shanten_after == 1  # 雀頭を崩すと 1 シャンテンに戻る
        assert evals["1m"].shanten_after == 1

    def test_theoretical_counts_discarded_tile(self):
        # 打牌前 14 枚を使用済みとして数える: 5s を切っても 5s は 3 枚扱い
        hand = to_counts(_h("123m456p789s11z45s5s"))
        e = {d.tile: d for d in evaluate_discards(hand)}["5s"]
        assert e.ukeire.tiles == ["3s", "6s"]
        assert e.ukeire.count == 8

    def test_forbidden(self):
        hand = to_counts(_h("123m456p789s11z23s7z"))
        tiles = {e.tile for e in evaluate_discards(hand, forbidden={tile_kind("C")})}
        assert "C" not in tiles

    def test_keep_shanten_only_on_complete_hand(self):
        # 和了形（-1）で打牌する場合は、聴牌を保つ打牌が「最善」となり空にならない
        hand = to_counts(_h("123m456p789s234s11z"))
        kept = evaluate_discards(hand, keep_shanten_only=True)
        assert kept
        assert all(e.shanten_after == 0 for e in kept)
        assert {e.tile for e in kept} == {
            e.tile for e in evaluate_discards(hand) if e.shanten_after == 0
        }

    def test_requires_3n2(self):
        with pytest.raises(ValueError):
            evaluate_discards(to_counts(_h("123m456p789s11z23s")))


class TestKuikae:
    def test_pon(self):
        assert kuikae_forbidden("5m", ["5m", "5mr"], "pon") == {tile_kind("5m")}

    def test_chi_ryanmen_suji(self):
        # 4m を 56m でチー → 4m（現物）と 7m（筋）が禁止
        assert kuikae_forbidden("4m", ["5m", "6m"], "chi") == {tile_kind("4m"), tile_kind("7m")}
        # 7m を 56m でチー → 7m と 4m
        assert kuikae_forbidden("7m", ["5m", "6m"], "chi") == {tile_kind("7m"), tile_kind("4m")}

    def test_chi_kanchan_only_genbutsu(self):
        assert kuikae_forbidden("5p", ["4p", "6p"], "chi") == {tile_kind("5p")}

    def test_chi_edge_no_suji_outside_suit(self):
        # 7s を 89s でチー → 筋は 10s（存在しない）なので 7s のみ
        assert kuikae_forbidden("7s", ["8s", "9s"], "chi") == {tile_kind("7s")}
        # 3s を 12s でチー → 筋は 0s（存在しない）
        assert kuikae_forbidden("3s", ["1s", "2s"], "chi") == {tile_kind("3s")}
