"""動作確認テスト: game_to_action_records / game_to_kawa_records"""

from pathlib import Path

import pytest
from dagster_pipeline.processor import process_game
from dagster_pipeline.to_records import game_to_action_records, game_to_kawa_records
from mjai import parse_mjson_lines

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"

ACTION_REQUIRED_FIELDS = [
    "game_id",
    "kyoku_seq",
    "bakaze",
    "kyoku",
    "honba",
    "kyotaku",
    "oya",
    "junme",
    "event_seq",
    "action_type",
    "actor",
    "target",
    "pai",
    "tsumogiri",
    "consumed",
    "is_double_ron",
    "scores",
    "remaining",
    "is_haitei_hotei",
    "dora_markers",
    "dora_count_in_hand",
    "actor_tehai",
    "actor_fuuro_count",
    "actor_fuuro_types",
    "all_kawa_lengths",
    "actor_riichi_index",
    "riichi_bitmask",
    "ipatsu_bitmask",
    "actor_in_riichi",
    "actor_wind",
    "is_chankan_rinshan",
    "is_tenchiho_actor",
    "outcome_is_hora",
    "outcome_hora_winners",
    "outcome_deltas",
    "outcome_delta_actor",
]

KAWA_REQUIRED_FIELDS = [
    "game_id",
    "kyoku_seq",
    "bakaze",
    "kyoku",
    "honba",
    "player_id",
    "discard_seq",
    "tile",
    "event_seq",
    "tsumogiri",
    "is_riichi_discard",
    "was_called",
    "called_by",
    "call_type",
]


@pytest.fixture(scope="module")
def full_game():
    text = (FIXTURES / "game_full_sequence.mjson").read_text()
    events = parse_mjson_lines(text)
    result = process_game(events)
    return result, events


# ---------------------------------------------------------------------------
# action_records
# ---------------------------------------------------------------------------


class TestActionRecords:
    def test_no_crash(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        assert isinstance(records, list)

    def test_required_fields_present(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        assert records, "レコードが空"
        for row in records:
            for field in ACTION_REQUIRED_FIELDS:
                assert field in row, f"フィールド不足: {field}"

    def test_event_seq_consecutive_from_zero(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        # 局ごとにグループ化して検証
        by_kyoku: dict[int, list[int]] = {}
        for row in records:
            ks = row["kyoku_seq"]
            by_kyoku.setdefault(ks, []).append(row["event_seq"])
        for ks, seqs in by_kyoku.items():
            assert seqs == list(range(len(seqs))), (
                f"kyoku_seq={ks} の event_seq が連番でない: {seqs}"
            )

    def test_outcome_fields_consistent_within_kyoku(self, full_game):
        """同じ kyoku_seq の行は同一の outcome_is_hora を持つ。"""
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        by_kyoku: dict[int, list[bool]] = {}
        for row in records:
            ks = row["kyoku_seq"]
            by_kyoku.setdefault(ks, []).append(row["outcome_is_hora"])
        for ks, vals in by_kyoku.items():
            assert len(set(vals)) == 1, f"kyoku_seq={ks} で outcome_is_hora が混在: {vals}"

    def test_dahai_actor_tehai_contains_tsumo(self, full_game):
        """dahai 行の actor_tehai はツモ牌を含む（handle 前スナップショット）。"""
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        dahai_rows = [r for r in records if r["action_type"] == "dahai"]
        assert dahai_rows, "dahai 行が存在しない"
        for row in dahai_rows:
            # pai は手牌に入っているはず（打つ前なので）
            pai = row["pai"]
            if pai is not None:
                assert pai in row["actor_tehai"], (
                    f"dahai 行で打牌牌 {pai!r} が actor_tehai に含まれない: {row['actor_tehai']}"
                )

    def test_dahai_actor_tehai_14_tiles(self, full_game):
        """ツモ後の打牌では actor_tehai が14枚（副露なし）。"""
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        dahai_rows = [r for r in records if r["action_type"] == "dahai"]
        assert dahai_rows
        # fixture には副露なしの dahai が最低1行あるはず
        no_fuuro = [r for r in dahai_rows if r["actor_fuuro_count"] == 0]
        for row in no_fuuro:
            assert len(row["actor_tehai"]) == 14, (
                f"副露なし dahai で手牌 {len(row['actor_tehai'])} 枚 (期待=14): {row['actor_tehai']}"  # noqa: E501
            )

    def test_riichi_bitmask_and_actor_in_riichi_consistent(self, full_game):
        """actor_in_riichi == bool(riichi_bitmask >> actor & 1) が全行で成立する。"""
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        for row in records:
            actor = row["actor"]
            if actor is None:
                continue
            expected = bool(row["riichi_bitmask"] >> actor & 1)
            assert row["actor_in_riichi"] == expected, (
                f"riichi_bitmask={row['riichi_bitmask']:04b} actor={actor} "
                f"actor_in_riichi={row['actor_in_riichi']} expected={expected}"
            )

    def test_game_id_propagated(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="my_game_id")
        for row in records:
            assert row["game_id"] == "my_game_id"

    def test_scores_is_list_of_four(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        for row in records:
            assert isinstance(row["scores"], list)
            assert len(row["scores"]) == 4

    def test_outcome_deltas_is_list_of_four(self, full_game):
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        for row in records:
            assert isinstance(row["outcome_deltas"], list)
            assert len(row["outcome_deltas"]) == 4

    def test_outcome_hora_winners_nonempty_when_hora(self, full_game):
        """outcome_is_hora=True の行では outcome_hora_winners が空でない。"""
        result, events = full_game
        records = game_to_action_records(result, events, game_id="gid")
        for row in records:
            if row["outcome_is_hora"]:
                assert len(row["outcome_hora_winners"]) > 0


# ---------------------------------------------------------------------------
# kawa_records
# ---------------------------------------------------------------------------


class TestKawaRecords:
    def test_no_crash(self, full_game):
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        assert isinstance(records, list)

    def test_required_fields_present(self, full_game):
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        assert records, "kawa_records が空"
        for row in records:
            for field in KAWA_REQUIRED_FIELDS:
                assert field in row, f"フィールド不足: {field}"

    def test_primary_key_unique(self, full_game):
        """(game_id, kyoku_seq, player_id, discard_seq) が全行でユニーク。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        pks = [(r["game_id"], r["kyoku_seq"], r["player_id"], r["discard_seq"]) for r in records]
        assert len(pks) == len(set(pks)), "PK 重複あり"

    def test_discard_seq_consecutive_per_player_per_kyoku(self, full_game):
        """各 (game_id, kyoku_seq, player_id) グループ内で discard_seq が 0 始まり連番。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        groups: dict[tuple, list[int]] = {}
        for r in records:
            key = (r["game_id"], r["kyoku_seq"], r["player_id"])
            groups.setdefault(key, []).append(r["discard_seq"])
        for key, seqs in groups.items():
            sorted_seqs = sorted(seqs)
            assert sorted_seqs == list(range(len(sorted_seqs))), (
                f"グループ {key} の discard_seq が連番でない: {sorted_seqs}"
            )

    def test_was_called_true_has_called_by_and_call_type(self, full_game):
        """was_called=True の行には called_by と call_type が非 null。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        called_rows = [r for r in records if r["was_called"]]
        assert called_rows, "was_called=True の行が存在しない（fixture に鳴きがあるはず）"
        for row in called_rows:
            assert row["called_by"] is not None, "was_called=True なのに called_by が None"
            assert row["call_type"] is not None, "was_called=True なのに call_type が None"

    def test_event_seq_order_consistent_with_discard_order(self, full_game):
        """各プレイヤーの捨て牌は event_seq が discard_seq に対して単調増加。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        groups: dict[tuple, list[dict]] = {}
        for r in records:
            key = (r["game_id"], r["kyoku_seq"], r["player_id"])
            groups.setdefault(key, []).append(r)
        for key, rows in groups.items():
            sorted_rows = sorted(rows, key=lambda r: r["discard_seq"])
            event_seqs = [r["event_seq"] for r in sorted_rows]
            assert event_seqs == sorted(event_seqs), (
                f"グループ {key} の event_seq が discard_seq 順に単調増加でない: {event_seqs}"
            )

    def test_was_called_false_has_null_called_by(self, full_game):
        """was_called=False の行では called_by と call_type が null。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        for row in records:
            if not row["was_called"]:
                assert row["called_by"] is None
                assert row["call_type"] is None

    def test_game_id_propagated(self, full_game):
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="kawa_game_xyz")
        for row in records:
            assert row["game_id"] == "kawa_game_xyz"

    def test_dahai_count_matches_kawa_records_count(self, full_game):
        """kawa_records の行数 == dahai イベント数。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        dahai_count = sum(1 for e in events if e.type == "dahai")
        assert len(records) == dahai_count

    def test_ron_not_recorded_as_call(self, full_game):
        """ロンは call_type に含めない（hora テーブルで参照する）。"""
        result, events = full_game
        records = game_to_kawa_records(result, events, game_id="gid")
        assert all(r["call_type"] in (None, "chi", "pon", "daiminkan") for r in records)
