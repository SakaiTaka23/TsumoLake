from collections import Counter

# fmt: off
TILE_ORDER: dict[str, int] = {}
_idx = 0
for _n in range(1, 10):
    TILE_ORDER[f"{_n}m"] = _idx; _idx += 1
for _n in range(1, 10):
    TILE_ORDER[f"{_n}p"] = _idx; _idx += 1
for _n in range(1, 10):
    TILE_ORDER[f"{_n}s"] = _idx; _idx += 1
for _h in ["E", "S", "W", "N", "P", "F", "C"]:
    TILE_ORDER[_h] = _idx; _idx += 1
del _idx, _n, _h
# fmt: on

ALL_TILES: list[str] = list(TILE_ORDER.keys())

TERMINALS_HONORS: set[str] = {
    "1m", "9m", "1p", "9p", "1s", "9s", "E", "S", "W", "N", "P", "F", "C"
}


def _normalize(tile: str) -> str:
    if tile.endswith("r"):
        return tile[:-1]
    return tile


def _tile_num(tile: str) -> int | None:
    if len(tile) == 2 and tile[1] in "mps":
        return int(tile[0])
    return None


def _tile_suit(tile: str) -> str | None:
    if len(tile) == 2 and tile[1] in "mps":
        return tile[1]
    return None


def remove_winning_tile(hand: list[str], winning_tile: str) -> list[str]:
    """Return hand with one occurrence of winning_tile (matched by normalized value) removed."""
    norm_win = _normalize(winning_tile)
    result = list(hand)
    for i, t in enumerate(result):
        if _normalize(t) == norm_win:
            result.pop(i)
            break
    return result


def _can_form_mentsu_only(counter: Counter) -> bool:
    if not counter:
        return True
    if sum(counter.values()) % 3 != 0:
        return False

    min_tile = min(counter, key=lambda t: TILE_ORDER[t])

    if counter[min_tile] >= 3:
        c = counter.copy()
        c[min_tile] -= 3
        if c[min_tile] == 0:
            del c[min_tile]
        if _can_form_mentsu_only(c):
            return True

    suit = _tile_suit(min_tile)
    num = _tile_num(min_tile)
    if suit is not None and num is not None and num <= 7:
        t1 = f"{num + 1}{suit}"
        t2 = f"{num + 2}{suit}"
        if counter.get(t1, 0) > 0 and counter.get(t2, 0) > 0:
            c = counter.copy()
            for t in (min_tile, t1, t2):
                c[t] -= 1
                if c[t] == 0:
                    del c[t]
            if _can_form_mentsu_only(c):
                return True

    return False


def _is_kokushi_win(counter: Counter) -> bool:
    return all(t in counter for t in TERMINALS_HONORS) and any(
        counter[t] >= 2 for t in TERMINALS_HONORS
    )


def _is_chiitoitsu_win(counter: Counter) -> bool:
    return len(counter) == 7 and all(v == 2 for v in counter.values())


def _can_standard_win(counter: Counter) -> bool:
    for tile in list(counter.keys()):
        if counter[tile] >= 2:
            c = counter.copy()
            c[tile] -= 2
            if c[tile] == 0:
                del c[tile]
            if _can_form_mentsu_only(c):
                return True
    return False


def is_winning_hand(tiles: list[str], fuuro_count: int) -> bool:
    norm = [_normalize(t) for t in tiles]
    expected = 3 * (4 - fuuro_count) + 2
    if len(norm) != expected:
        return False
    counter = Counter(norm)
    if fuuro_count == 0:
        if _is_kokushi_win(counter):
            return True
        if _is_chiitoitsu_win(counter):
            return True
    return _can_standard_win(counter)


def waits(tiles: list[str], fuuro_count: int) -> list[str]:
    norm_tiles = [_normalize(t) for t in tiles]
    return [
        candidate
        for candidate in ALL_TILES
        if is_winning_hand(norm_tiles + [candidate], fuuro_count)
    ]


def _find_mentsu_wait_type(counter: Counter, winning_tile: str) -> str | None:
    if counter.get(winning_tile, 0) >= 3:
        c = counter.copy()
        c[winning_tile] -= 3
        if c[winning_tile] == 0:
            del c[winning_tile]
        if _can_form_mentsu_only(c):
            return "shanpon"

    suit = _tile_suit(winning_tile)
    num = _tile_num(winning_tile)
    if suit is None or num is None:
        return None

    # winning tile as lowest in sequence
    if num <= 7:
        t_mid, t_hi = f"{num + 1}{suit}", f"{num + 2}{suit}"
        if counter.get(t_mid, 0) >= 1 and counter.get(t_hi, 0) >= 1:
            c = counter.copy()
            for t in (winning_tile, t_mid, t_hi):
                c[t] -= 1
                if c[t] == 0:
                    del c[t]
            if _can_form_mentsu_only(c):
                return "penchan" if _tile_num(t_hi) == 9 else "ryanmen"

    # winning tile as middle in sequence
    if 2 <= num <= 8:
        t_lo, t_hi = f"{num - 1}{suit}", f"{num + 1}{suit}"
        if counter.get(t_lo, 0) >= 1 and counter.get(t_hi, 0) >= 1:
            c = counter.copy()
            for t in (t_lo, winning_tile, t_hi):
                c[t] -= 1
                if c[t] == 0:
                    del c[t]
            if _can_form_mentsu_only(c):
                return "kanchan"

    # winning tile as highest in sequence
    if num >= 3:
        t_lo, t_mid = f"{num - 2}{suit}", f"{num - 1}{suit}"
        if counter.get(t_lo, 0) >= 1 and counter.get(t_mid, 0) >= 1:
            c = counter.copy()
            for t in (t_lo, t_mid, winning_tile):
                c[t] -= 1
                if c[t] == 0:
                    del c[t]
            if _can_form_mentsu_only(c):
                return "penchan" if _tile_num(t_lo) == 1 else "ryanmen"

    return None


def _classify_standard_wait(counter: Counter, winning_tile: str) -> str | None:
    for tile in list(counter.keys()):
        if counter[tile] >= 2:
            c = counter.copy()
            c[tile] -= 2
            if c[tile] == 0:
                del c[tile]
            if _can_form_mentsu_only(c):
                if tile == winning_tile:
                    return "tanki"
                result = _find_mentsu_wait_type(c, winning_tile)
                if result is not None:
                    return result
    return None


def classify_wait(
    tiles: list[str], fuuro_count: int, winning_tile: str
) -> str | None:
    """Classify the tenpai wait form.

    Returns one of: "ryanmen", "kanchan", "penchan", "tanki", "shanpon",
    "chiitoitsu", "kokushi", or None if undetermined.

    When multiple valid decompositions exist (e.g. a hand valid as both
    tanki and ryanmen), the first decomposition found in jantou-candidate
    iteration order is returned.  This is intentionally deterministic and
    consistent for analytics use.
    """
    norm_tiles = [_normalize(t) for t in tiles]
    norm_win = _normalize(winning_tile)
    complete = sorted(norm_tiles + [norm_win], key=lambda t: TILE_ORDER[t])
    counter = Counter(complete)

    if fuuro_count == 0:
        if _is_kokushi_win(counter):
            return "kokushi"
        if _is_chiitoitsu_win(counter):
            return "chiitoitsu"

    return _classify_standard_wait(counter, norm_win)
