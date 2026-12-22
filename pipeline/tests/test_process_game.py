import pytest
from dagster_pipeline.processor import GameResult, HoraInfo, process_game
from mjai import parse_mjson_lines

_HAND13 = '["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]'
_HANDS4 = f"[{_HAND13},{_HAND13},{_HAND13},{_HAND13}]"

TSUMO_AGARI = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"5m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS4}}}
{{"type":"tsumo","actor":0,"pai":"1s"}}
{{"type":"hora","actor":0,"target":0,"deltas":[8000,-2000,-3000,-3000],"uraMarkers":["2m"]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""

RON_AGARI = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS4}}}
{{"type":"tsumo","actor":0,"pai":"1m"}}
{{"type":"dahai","actor":0,"pai":"1m","tsumogiri":true}}
{{"type":"hora","actor":1,"target":0,"deltas":[-8000,8000,0,0],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""

REACH_GAME = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS4}}}
{{"type":"reach","actor":0}}
{{"type":"dahai","actor":0,"pai":"4p","tsumogiri":false}}
{{"type":"reach_accepted","actor":0}}
{{"type":"tsumo","actor":0,"pai":"1s"}}
{{"type":"hora","actor":0,"target":0,"deltas":[9000,-3000,-3000,-3000],"uraMarkers":["1m"]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""

RYUKYOKU_GAME = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":false}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS4}}}
{{"type":"ryukyoku","deltas":[1500,-500,-500,-500]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""

MULTI_KYOKU = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"5m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS4}}}
{{"type":"tsumo","actor":0,"pai":"1s"}}
{{"type":"hora","actor":0,"target":0,"deltas":[4000,-1000,-1500,-1500],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"3m","kyoku":2,"honba":1,"kyotaku":0,"oya":1,"scores":[29000,24000,23500,23500],"tehais":{_HANDS4}}}
{{"type":"tsumo","actor":1,"pai":"2s"}}
{{"type":"hora","actor":1,"target":1,"deltas":[-1000,4300,-1500,-1800],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""


def test_process_game_returns_game_result():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    assert isinstance(result, GameResult)


def test_tsumo_agari_names():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    assert result.names == ("p0", "p1", "p2", "p3")
    assert result.aka_flag is True


def test_tsumo_agari_scores():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    assert len(result.kyoku_results) == 1
    kr = result.kyoku_results[0]
    assert kr.scores_before == (25000, 25000, 25000, 25000)
    assert kr.scores_after == (33000, 23000, 22000, 22000)


def test_tsumo_agari_hora_info():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.is_ryukyoku is False
    assert len(kr.hora_list) == 1
    h = kr.hora_list[0]
    assert isinstance(h, HoraInfo)
    assert h.actor == 0
    assert h.target == 0
    assert h.is_ron is False
    assert h.hora_tile == "1s"
    assert h.ura_dora == ["2m"]
    assert h.deltas == (8000, -2000, -3000, -3000)


def test_ron_agari_hora_info():
    events = parse_mjson_lines(RON_AGARI)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert len(kr.hora_list) == 1
    h = kr.hora_list[0]
    assert h.actor == 1
    assert h.target == 0
    assert h.is_ron is True
    assert h.hora_tile == "1m"
    assert h.ura_dora == []


def test_riichi_deducts_1000():
    events = parse_mjson_lines(REACH_GAME)
    result = process_game(events)
    kr = result.kyoku_results[0]
    # reach_accepted deducts 1000 from score, then hora applies deltas
    # scores_before = 25000 each, reach_accepted -> p0: 24000
    # hora deltas = [9000,-3000,-3000,-3000], applied to post-reach scores
    assert kr.scores_after[0] == 25000 - 1000 + 9000  # 33000
    assert kr.scores_after[1] == 25000 - 3000  # 22000


def test_ryukyoku():
    events = parse_mjson_lines(RYUKYOKU_GAME)
    result = process_game(events)
    assert len(result.kyoku_results) == 1
    kr = result.kyoku_results[0]
    assert kr.is_ryukyoku is True
    assert len(kr.hora_list) == 0
    assert kr.scores_after == (26500, 24500, 24500, 24500)


def test_dora_markers_recorded():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.dora_markers == ["5m"]


def test_kyoku_result_fields():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.kyoku == 1
    assert kr.honba == 0
    assert kr.kyotaku == 0
    assert kr.bakaze == "E"
    assert kr.oya == 0


def test_multi_kyoku_count():
    events = parse_mjson_lines(MULTI_KYOKU)
    result = process_game(events)
    assert len(result.kyoku_results) == 2


def test_multi_kyoku_scores_chain():
    events = parse_mjson_lines(MULTI_KYOKU)
    result = process_game(events)
    kr1 = result.kyoku_results[0]
    kr2 = result.kyoku_results[1]
    assert kr1.scores_after == (29000, 24000, 23500, 23500)
    assert kr2.scores_after == (28000, 28300, 22000, 21700)


def test_final_scores():
    events = parse_mjson_lines(MULTI_KYOKU)
    result = process_game(events)
    assert result.final_scores == (28000, 28300, 22000, 21700)


def test_final_rank():
    events = parse_mjson_lines(MULTI_KYOKU)
    result = process_game(events)
    # p1=28300 (1st), p0=28000 (2nd), p2=22000 (3rd), p3=21700 (4th)
    assert result.final_rank[1] == 1
    assert result.final_rank[0] == 2
    assert result.final_rank[2] == 3
    assert result.final_rank[3] == 4


# --- BUG-2: end_kyoku before start_kyoku raises ValueError ---

ORPHAN_END_KYOKU = """\
{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}
{"type":"end_kyoku"}
"""


def test_end_kyoku_before_start_kyoku_raises():
    events = parse_mjson_lines(ORPHAN_END_KYOKU)
    with pytest.raises(ValueError, match="end_kyoku received before start_kyoku"):
        process_game(events)


# --- BUG-3: double ron (ダブロン) ---

_HAND13 = '["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]'
_HANDS4 = f"[{_HAND13},{_HAND13},{_HAND13},{_HAND13}]"

DOUBLE_RON = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"5m","kyoku":4,"honba":0,"kyotaku":1,"oya":3,"scores":[41800,26300,37400,14500],"tehais":{_HANDS4}}}
{{"type":"reach","actor":0}}
{{"type":"dahai","actor":0,"pai":"1p","tsumogiri":false}}
{{"type":"reach_accepted","actor":0}}
{{"type":"tsumo","actor":3,"pai":"3m"}}
{{"type":"dahai","actor":3,"pai":"3m","tsumogiri":true}}
{{"type":"hora","actor":0,"target":3,"deltas":[13000,0,0,-12000],"uraMarkers":["2p"]}}
{{"type":"hora","actor":2,"target":3,"deltas":[0,0,2000,-2000],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""


def test_double_ron_hora_count():
    events = parse_mjson_lines(DOUBLE_RON)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert len(kr.hora_list) == 2


def test_double_ron_hora_actors():
    events = parse_mjson_lines(DOUBLE_RON)
    result = process_game(events)
    kr = result.kyoku_results[0]
    actors = [h.actor for h in kr.hora_list]
    assert 0 in actors
    assert 2 in actors


def test_double_ron_scores():
    """
    各 hora.deltas は独立した移動量（単独分）。
    reach_accepted: p0 -1000 -> scores = [40800, 26300, 37400, 14500]
    kyotaku=1: 供託1000点は hora の deltas に含まれている（p0+13000 に含む）
    hora1 deltas: [+13000, 0, 0, -12000]
    hora2 deltas: [0, 0, +2000, -2000]
    => p0: 40800+13000=53800, p1: 26300, p2: 37400+2000=39400, p3: 14500-14000=500
    """
    events = parse_mjson_lines(DOUBLE_RON)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.scores_after == (53800, 26300, 39400, 500)


def test_double_ron_is_not_ryukyoku():
    events = parse_mjson_lines(DOUBLE_RON)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.is_ryukyoku is False


def test_riichi_junme_recorded():
    # REACH_GAME: oya=0 が reach→dahai(4p)→reach_accepted の順。
    # oya の dahai でカウントされるため、reach_accepted 時点の junme=1 が記録される。
    events = parse_mjson_lines(REACH_GAME)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert len(kr.riichi_junme) == 1
    assert kr.riichi_junme[0] == 1


def test_no_riichi_junme_when_no_riichi():
    events = parse_mjson_lines(TSUMO_AGARI)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.riichi_junme == []


# --- kakan (加槓): actor1 pons E from actor0, then kakans ---

_HAND_KAKAN_1 = '["E","E","S","W","N","P","F","1m","2m","3m","4m","5m","6m"]'
_HAND_KAKAN_2 = '["1s","2s","3s","4s","5s","6s","7s","8s","9s","1p","2p","3p","4p"]'
_HANDS_KAKAN = f"[{_HAND13},{_HAND_KAKAN_1},{_HAND_KAKAN_2},{_HAND13}]"

KAKAN_GAME = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS_KAKAN}}}
{{"type":"tsumo","actor":0,"pai":"E"}}
{{"type":"dahai","actor":0,"pai":"E","tsumogiri":true}}
{{"type":"pon","actor":1,"target":0,"pai":"E","consumed":["E","E"]}}
{{"type":"dahai","actor":1,"pai":"6m","tsumogiri":false}}
{{"type":"tsumo","actor":2,"pai":"9p"}}
{{"type":"dahai","actor":2,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":3,"pai":"9p"}}
{{"type":"dahai","actor":3,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":0,"pai":"9p"}}
{{"type":"dahai","actor":0,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":1,"pai":"E"}}
{{"type":"kakan","actor":1,"pai":"E","consumed":["E","E","E"]}}
{{"type":"tsumo","actor":1,"pai":"1s"}}
{{"type":"hora","actor":1,"target":1,"deltas":[-3000,9000,-3000,-3000],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""


def test_kakan_num_kans_is_one():
    events = parse_mjson_lines(KAKAN_GAME)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.num_kans == 1


def test_kakan_hora_tile_is_rinshan_draw():
    # _last_pai should be '1s' (the rinshan tsumo), not 'E' (the kakan pai)
    events = parse_mjson_lines(KAKAN_GAME)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert kr.hora_list[0].hora_tile == "1s"


# chankan ron: kakan immediately followed by hora (no rinshan tsumo)
CHANKAN_RON = f"""\
{{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}}
{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":1,"honba":0,"kyotaku":0,"oya":0,"scores":[25000,25000,25000,25000],"tehais":{_HANDS_KAKAN}}}
{{"type":"tsumo","actor":0,"pai":"E"}}
{{"type":"dahai","actor":0,"pai":"E","tsumogiri":true}}
{{"type":"pon","actor":1,"target":0,"pai":"E","consumed":["E","E"]}}
{{"type":"dahai","actor":1,"pai":"6m","tsumogiri":false}}
{{"type":"tsumo","actor":2,"pai":"9p"}}
{{"type":"dahai","actor":2,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":3,"pai":"9p"}}
{{"type":"dahai","actor":3,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":0,"pai":"9p"}}
{{"type":"dahai","actor":0,"pai":"9p","tsumogiri":true}}
{{"type":"tsumo","actor":1,"pai":"E"}}
{{"type":"kakan","actor":1,"pai":"E","consumed":["E","E","E"]}}
{{"type":"hora","actor":2,"target":1,"deltas":[0,-8000,8000,0],"uraMarkers":[]}}
{{"type":"end_kyoku"}}
{{"type":"end_game"}}
"""


def test_chankan_ron_hora_tile_is_kakan_pai():
    # chankan ron: _last_pai must be the kakan pai "E" (no tsumo between kakan and hora)
    events = parse_mjson_lines(CHANKAN_RON)
    result = process_game(events)
    kr = result.kyoku_results[0]
    assert len(kr.hora_list) == 1
    assert kr.hora_list[0].hora_tile == "E"
    assert kr.hora_list[0].actor == 2
    assert kr.hora_list[0].is_ron is True
