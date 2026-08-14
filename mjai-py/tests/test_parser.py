"""TDD tests for mjai.parser — parse_mjson_lines() and parse_mjson_gz()."""

import gzip
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from mjai import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Dora,
    EndGame,
    EndKyoku,
    Hora,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    Ryukyoku,
    StartGame,
    StartKyoku,
    Tsumo,
    parse_mjson_gz,
    parse_mjson_lines,
)

FIXTURES = Path(__file__).parent / "fixtures"

# ---------------------------------------------------------------------------
# インラインサンプル (全 7 行)
# ---------------------------------------------------------------------------

SAMPLE_MJSON = """\
{"type":"start_game","names":["player0","player1","player2","player3"],"kyokuFirst":0,"akaFlag":true}
{"type":"start_kyoku","bakaze":"E","doraMarker":"5m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":[["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"],["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"],["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"],["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]]}
{"type":"tsumo","actor":0,"pai":"1s"}
{"type":"dahai","actor":0,"pai":"9m","tsumogiri":false}
{"type":"hora","actor":0,"target":0,"deltas":[8000,-2000,-3000,-3000],"uraMarkers":["2m"]}
{"type":"end_kyoku"}
{"type":"end_game"}
"""


# ---------------------------------------------------------------------------
# 1. parse_mjson_lines() — 基本動作
# ---------------------------------------------------------------------------


def test_parse_line_count():
    events = parse_mjson_lines(SAMPLE_MJSON)
    assert len(events) == 7


def test_parse_event_types_in_order():
    events = parse_mjson_lines(SAMPLE_MJSON)
    assert isinstance(events[0], StartGame)
    assert isinstance(events[1], StartKyoku)
    assert isinstance(events[2], Tsumo)
    assert isinstance(events[3], Dahai)
    assert isinstance(events[4], Hora)
    assert isinstance(events[5], EndKyoku)
    assert isinstance(events[6], EndGame)


def test_parse_start_game_fields():
    events = parse_mjson_lines(SAMPLE_MJSON)
    sg: StartGame = events[0]
    assert sg.names == ("player0", "player1", "player2", "player3")
    assert sg.kyoku_first == 0
    assert sg.aka_flag is True


def test_parse_hora_fields():
    events = parse_mjson_lines(SAMPLE_MJSON)
    hora: Hora = events[4]
    assert hora.actor == 0
    assert hora.target == 0
    assert hora.deltas == (8000, -2000, -3000, -3000)
    assert hora.ura_markers == ["2m"]


# ---------------------------------------------------------------------------
# 2. 空行・末尾改行のスキップ
# ---------------------------------------------------------------------------


def test_skip_leading_blank_lines():
    text = "\n\n" + SAMPLE_MJSON
    events = parse_mjson_lines(text)
    assert len(events) == 7


def test_skip_trailing_blank_lines():
    text = SAMPLE_MJSON + "\n\n"
    events = parse_mjson_lines(text)
    assert len(events) == 7


def test_skip_interleaved_blank_lines():
    lines = SAMPLE_MJSON.splitlines()
    interleaved = "\n".join([""] + lines[:3] + ["", ""] + lines[3:] + [""])
    events = parse_mjson_lines(interleaved)
    assert len(events) == 7


def test_empty_string_returns_empty_list():
    assert parse_mjson_lines("") == []


def test_only_blank_lines_returns_empty_list():
    assert parse_mjson_lines("\n\n\n") == []


# ---------------------------------------------------------------------------
# 3. fixture ファイルからの読み込み
# ---------------------------------------------------------------------------


def test_fixture_game_short():
    text = (FIXTURES / "game_short.mjson").read_text(encoding="utf-8")
    events = parse_mjson_lines(text)
    assert len(events) == 5
    assert isinstance(events[0], StartGame)
    assert isinstance(events[1], StartKyoku)
    tsumo: Tsumo = events[2]
    assert tsumo.pai == "5pr"  # 赤五 (pinzu)
    assert isinstance(events[3], EndKyoku)
    assert isinstance(events[4], EndGame)


def test_fixture_game_with_blanks():
    text = (FIXTURES / "game_with_blanks.mjson").read_text(encoding="utf-8")
    events = parse_mjson_lines(text)
    assert len(events) == 3  # blank lines skipped, no end_kyoku
    assert isinstance(events[0], StartGame)
    assert isinstance(events[1], Tsumo)
    assert isinstance(events[2], Dahai)


def test_fixture_full_sequence_all_event_types():
    text = (FIXTURES / "game_full_sequence.mjson").read_text(encoding="utf-8")
    events = parse_mjson_lines(text)
    type_set = {type(e).__name__ for e in events}
    expected = {
        "StartGame",
        "StartKyoku",
        "Tsumo",
        "Dahai",
        "Chi",
        "Pon",
        "Daiminkan",
        "Kakan",
        "Ankan",
        "Dora",
        "Reach",
        "ReachAccepted",
        "Hora",
        "Ryukyoku",
        "EndKyoku",
        "EndGame",
    }
    assert expected == type_set


# ---------------------------------------------------------------------------
# 4. 全 15 イベント型が fixture テキストから正しく復元される
# ---------------------------------------------------------------------------


_FULL_SEQUENCE_MJSON = """\
{"type":"start_game","names":["a","b","c","d"],"kyokuFirst":0,"akaFlag":true}
{"type":"start_kyoku","bakaze":"E","doraMarker":"3s","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":[["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"],["E","S","W","N","P","F","C","1m","2m","3m","4m","5m","6m"],["1s","2s","3s","4s","5s","6s","7s","8s","9s","1p","2p","3p","4p"],["1m","2m","3m","4m","5sr","6m","7m","8m","9m","1p","2p","3p","4p"]]}
{"type":"tsumo","actor":0,"pai":"1s"}
{"type":"dahai","actor":0,"pai":"9m","tsumogiri":false}
{"type":"chi","actor":1,"target":0,"pai":"3m","consumed":["1m","2m"]}
{"type":"pon","actor":2,"target":1,"pai":"E","consumed":["E","E"]}
{"type":"daiminkan","actor":3,"target":2,"pai":"1p","consumed":["1p","1p","1p"]}
{"type":"kakan","actor":0,"pai":"E","consumed":["E","E","E"]}
{"type":"ankan","actor":1,"consumed":["9m","9m","9m","9m"]}
{"type":"dora","doraMarker":"7s"}
{"type":"reach","actor":2}
{"type":"reach_accepted","actor":2}
{"type":"hora","actor":2,"target":2,"deltas":[12000,-4000,-4000,-4000],"uraMarkers":["1m","2p"]}
{"type":"ryukyoku","deltas":[1500,-500,-500,-500]}
{"type":"end_kyoku"}
{"type":"end_game"}
"""


@pytest.mark.parametrize(
    "idx,cls",
    [
        (0, StartGame),
        (1, StartKyoku),
        (2, Tsumo),
        (3, Dahai),
        (4, Chi),
        (5, Pon),
        (6, Daiminkan),
        (7, Kakan),
        (8, Ankan),
        (9, Dora),
        (10, Reach),
        (11, ReachAccepted),
        (12, Hora),
        (13, Ryukyoku),
        (14, EndKyoku),
        (15, EndGame),
    ],
)
def test_all_16_event_types_parsed(idx: int, cls: type):
    events = parse_mjson_lines(_FULL_SEQUENCE_MJSON)
    assert isinstance(events[idx], cls)


# ---------------------------------------------------------------------------
# 5. 赤牌が parse 後も保持される
# ---------------------------------------------------------------------------


def test_red_five_manzu_preserved():
    line = '{"type":"tsumo","actor":0,"pai":"5mr"}'
    events = parse_mjson_lines(line)
    assert events[0].pai == "5mr"


def test_red_five_pinzu_preserved():
    line = '{"type":"tsumo","actor":1,"pai":"5pr"}'
    events = parse_mjson_lines(line)
    assert events[0].pai == "5pr"


def test_red_five_souzu_preserved():
    line = '{"type":"tsumo","actor":2,"pai":"5sr"}'
    events = parse_mjson_lines(line)
    assert events[0].pai == "5sr"


# ---------------------------------------------------------------------------
# 6. 不正行のスキップ（JSON 構文エラーは raise される想定→要確認、
#    ここでは parse_mjson_lines が raise することを確認）
# ---------------------------------------------------------------------------


def test_invalid_json_raises():
    text = '{"type":"tsumo","actor":0,"pai":"1m"}\nnot-json\n{"type":"end_kyoku"}'
    with pytest.raises(json.JSONDecodeError):
        parse_mjson_lines(text)


def test_invalid_event_raises_validation_error():
    text = '{"type":"tsumo","actor":4,"pai":"1m"}'  # actor=4 は範囲外
    with pytest.raises(ValidationError):
        parse_mjson_lines(text)


# ---------------------------------------------------------------------------
# 7. parse_mjson_gz()
# ---------------------------------------------------------------------------


def test_parse_mjson_gz_roundtrip(tmp_path: Path):
    gz_path = tmp_path / "game.mjson.gz"
    with gzip.open(gz_path, "wt", encoding="utf-8") as f:
        f.write(SAMPLE_MJSON)
    events = parse_mjson_gz(gz_path)
    assert len(events) == 7
    assert isinstance(events[0], StartGame)
    assert isinstance(events[6], EndGame)


def test_parse_mjson_gz_red_fives(tmp_path: Path):
    lines = (
        '{"type":"tsumo","actor":0,"pai":"5mr"}\n'
        '{"type":"tsumo","actor":1,"pai":"5pr"}\n'
        '{"type":"tsumo","actor":2,"pai":"5sr"}\n'
    )
    gz_path = tmp_path / "red.mjson.gz"
    with gzip.open(gz_path, "wt", encoding="utf-8") as f:
        f.write(lines)
    events = parse_mjson_gz(gz_path)
    assert [e.pai for e in events] == ["5mr", "5pr", "5sr"]
