from collections.abc import Sequence

import riichienv.convert as cvt  # type: ignore[import-untyped]

RED_TIDS: frozenset[int] = frozenset({16, 52, 88})


def mjai_to_tid(tile: str) -> int:
    """MJAI表記を136牌IDの代表値へ変換する。"""
    return cvt.mjai_to_tid(tile)


class TilePool:
    """1牌種4枚の物理牌プール。牌種境界を越えるIDを払い出さない。"""

    def __init__(self) -> None:
        self.available: dict[int, list[int]] = {
            group: list(range(group * 4, group * 4 + 4)) for group in range(34)
        }

    def take(self, tile: str) -> int:
        """未使用の具体的な136牌IDを1つ払い出す。"""
        base = mjai_to_tid(tile)
        group = base // 4
        want_red = base in RED_TIDS
        pool = self.available.get(group, [])

        for index, tid in enumerate(pool):
            if (tid in RED_TIDS) == want_red:
                return pool.pop(index)
        if pool:
            # 赤を要求して赤が無い、または通常牌を要求して通常牌が無い場合のフォールバック
            return pool.pop(0)
        raise ValueError(f"tile {tile} used more than 4 times (4枚を超えて使用)")

    def take_many(self, tiles: Sequence[str]) -> list[int]:
        """複数のMJAI表記を順に136牌IDへ変換する。"""
        return [self.take(tile) for tile in tiles]
