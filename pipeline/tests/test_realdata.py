"""Real-data integration tests using fixture .mjson files.

Covers:
- parse_mjson_lines() returns a non-empty Event list for every fixture
- process_game() returns a GameResult without crashing
- KyokuResult has the expected fields (kyoku, honba, scores_before, scores_after)
- game_to_kyoku_records() / game_to_hora_records() return list[dict]
- Records load into polars.DataFrame without error
"""

from pathlib import Path

import polars as pl
import pytest
from dagster_pipeline.processor import GameResult, KyokuResult, process_game
from dagster_pipeline.to_records import game_to_hora_records, game_to_kyoku_records
from mjai import parse_mjson_lines

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"
FIXTURE_FILES = sorted(FIXTURES.glob("*.mjson"))


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def load_fixture(path: Path) -> tuple[list, GameResult]:
    text = path.read_text(encoding="utf-8")
    events = parse_mjson_lines(text)
    result = process_game(events)
    return events, result


# ---------------------------------------------------------------------------
# parametrize over every fixture file
# ---------------------------------------------------------------------------


@pytest.fixture(params=FIXTURE_FILES, ids=lambda p: p.name)
def fixture_result(request):
    return load_fixture(request.param)


# ---------------------------------------------------------------------------
# 1. parse_mjson_lines returns a non-empty Event list
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_parse_returns_events(path: Path):
    text = path.read_text(encoding="utf-8")
    events = parse_mjson_lines(text)
    assert len(events) > 0, f"{path.name}: expected non-empty event list"


# ---------------------------------------------------------------------------
# 2. process_game returns a GameResult (no crash)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_process_game_no_crash(path: Path):
    _, result = load_fixture(path)
    assert isinstance(result, GameResult)


# ---------------------------------------------------------------------------
# 3. GameResult top-level fields
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_game_result_names(path: Path):
    _, result = load_fixture(path)
    assert len(result.names) == 4
    assert all(isinstance(n, str) for n in result.names)


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_game_result_final_scores_4_players(path: Path):
    _, result = load_fixture(path)
    assert len(result.final_scores) == 4


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_game_result_final_rank_4_players(path: Path):
    _, result = load_fixture(path)
    assert len(result.final_rank) == 4
    assert set(result.final_rank) == {1, 2, 3, 4}


# ---------------------------------------------------------------------------
# 4. KyokuResult fields (only for fixtures that produce at least one kyoku)
# ---------------------------------------------------------------------------


def _kyokus_from(path: Path) -> list[KyokuResult]:
    _, result = load_fixture(path)
    return result.kyoku_results


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_kyoku_results_have_required_fields(path: Path):
    kyokus = _kyokus_from(path)
    for kr in kyokus:
        assert isinstance(kr.kyoku, int)
        assert isinstance(kr.honba, int)
        assert len(kr.scores_before) == 4
        assert len(kr.scores_after) == 4
        assert isinstance(kr.bakaze, str)
        assert isinstance(kr.is_ryukyoku, bool)


# 全局を持つ fixture (game_full_sequence) に対して詳細確認
def test_full_sequence_kyoku_details():
    path = FIXTURES / "game_full_sequence.mjson"
    _, result = load_fixture(path)
    assert len(result.kyoku_results) >= 1
    kr = result.kyoku_results[0]
    assert kr.kyoku == 1
    assert kr.honba == 0
    assert len(kr.scores_before) == 4
    assert len(kr.scores_after) == 4
    assert kr.bakaze == "E"


def test_full_sequence_hora_info():
    path = FIXTURES / "game_full_sequence.mjson"
    _, result = load_fixture(path)
    kr = result.kyoku_results[0]
    # fixture has a hora event — hora_list must be populated
    assert len(kr.hora_list) >= 1
    hi = kr.hora_list[0]
    assert hi.actor in range(4)
    assert hi.target in range(4)
    assert isinstance(hi.is_ron, bool)
    assert isinstance(hi.hora_tile, str)
    assert isinstance(hi.deltas, tuple)
    assert len(hi.deltas) == 4


# game_short has no hora — ryukyoku path should not crash
def test_short_fixture_no_hora():
    path = FIXTURES / "game_short.mjson"
    _, result = load_fixture(path)
    # end_kyoku appears with no hora event → ryukyoku=True or hora_list empty
    for kr in result.kyoku_results:
        assert isinstance(kr.is_ryukyoku, bool)


# ---------------------------------------------------------------------------
# 5. game_to_kyoku_records returns list[dict] with expected keys
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_kyoku_records_type(path: Path):
    _, result = load_fixture(path)
    records = game_to_kyoku_records(result)
    assert isinstance(records, list)
    for rec in records:
        assert isinstance(rec, dict)


KYOKU_RECORD_KEYS = {
    "bakaze",
    "kyoku",
    "honba",
    "kyotaku",
    "oya",
    "scores_before",
    "scores_after",
    "is_hora",
    "is_ryukyoku",
    "dora_markers",
}


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_kyoku_records_keys(path: Path):
    _, result = load_fixture(path)
    records = game_to_kyoku_records(result)
    for rec in records:
        assert KYOKU_RECORD_KEYS.issubset(rec.keys()), (
            f"Missing keys: {KYOKU_RECORD_KEYS - rec.keys()}"
        )


# ---------------------------------------------------------------------------
# 6. game_to_hora_records returns list[dict] with expected keys
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_hora_records_type(path: Path):
    _, result = load_fixture(path)
    records = game_to_hora_records(result)
    assert isinstance(records, list)
    for rec in records:
        assert isinstance(rec, dict)


HORA_RECORD_KEYS = {
    "bakaze",
    "kyoku",
    "honba",
    "actor",
    "target",
    "is_ron",
    "hora_tile",
    "deltas",
    "ura_dora",
}


def test_hora_records_keys_full_sequence():
    path = FIXTURES / "game_full_sequence.mjson"
    _, result = load_fixture(path)
    records = game_to_hora_records(result)
    assert len(records) >= 1
    for rec in records:
        assert HORA_RECORD_KEYS.issubset(rec.keys()), (
            f"Missing keys: {HORA_RECORD_KEYS - rec.keys()}"
        )


# ---------------------------------------------------------------------------
# 7. Polars DataFrame からエラーなしで読み込める
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
def test_kyoku_records_to_polars(path: Path):
    _, result = load_fixture(path)
    records = game_to_kyoku_records(result)
    if not records:
        pytest.skip(f"{path.name}: no kyoku records to load")
    df = pl.DataFrame(records)
    assert df.shape[0] == len(records)
    assert "kyoku" in df.columns
    assert "bakaze" in df.columns
    assert "scores_before" in df.columns
    assert "scores_after" in df.columns


def test_hora_records_to_polars():
    path = FIXTURES / "game_full_sequence.mjson"
    _, result = load_fixture(path)
    records = game_to_hora_records(result)
    assert len(records) >= 1
    df = pl.DataFrame(records)
    assert df.shape[0] == len(records)
    assert "actor" in df.columns
    assert "deltas" in df.columns


def test_kyoku_records_polars_dtypes():
    path = FIXTURES / "game_full_sequence.mjson"
    _, result = load_fixture(path)
    records = game_to_kyoku_records(result)
    df = pl.DataFrame(records)
    assert df["kyoku"].dtype == pl.Int64
    assert df["honba"].dtype == pl.Int64
    assert df["bakaze"].dtype == pl.String
    assert df["is_hora"].dtype == pl.Boolean
    assert df["is_ryukyoku"].dtype == pl.Boolean
