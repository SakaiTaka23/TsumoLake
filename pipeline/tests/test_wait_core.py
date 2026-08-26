from dagster_pipeline.wait_core import classify_wait, is_winning_hand, waits


class TestIsWinningHand:
    def test_standard_complete_hand(self):
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s", "1s"]
        assert is_winning_hand(hand, 0) is True

    def test_tenpai_is_not_winning(self):
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s"]
        assert is_winning_hand(hand, 0) is False

    def test_chiitoitsu_complete(self):
        hand = ["1m", "1m", "2p", "2p", "3s", "3s", "E", "E", "S", "S", "W", "W", "N", "N"]
        assert is_winning_hand(hand, 0) is True

    def test_red_five_normalized(self):
        # 5mr should be treated as 5m
        hand = ["1m", "2m", "3m", "4m", "5mr", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s", "1s"]
        assert is_winning_hand(hand, 0) is True


class TestWaits:
    def test_ryanmen_waits(self):
        # 2 mentsu + jantou + [2s,3s] ryanmen shape, fuuro=1 (10 tiles)
        tenpai = ["1m", "2m", "3m", "4m", "5m", "6m", "1p", "1p", "2s", "3s"]
        result = waits(tenpai, 1)
        assert "1s" in result
        assert "4s" in result
        assert len(result) == 2

    def test_tanki_waits(self):
        # 4 mentsu + 1 tanki tile (13 tiles, fuuro=0)
        tenpai = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s"]
        result = waits(tenpai, 0)
        assert result == ["1s"]


class TestClassifyWait:
    def test_ryanmen(self):
        # 2 complete mentsu + jantou + [2s,3s] two-sided wait, fuuro=1
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "1p", "1p", "2s", "3s"]
        assert classify_wait(hand, 1, "1s") == "ryanmen"
        assert classify_wait(hand, 1, "4s") == "ryanmen"

    def test_kanchan(self):
        # 3 mentsu + jantou + [2m,4m] kanchan shape (13 tiles, fuuro=0)
        hand = ["4p", "5p", "6p", "7p", "8p", "9p", "1s", "2s", "3s", "E", "E", "2m", "4m"]
        assert classify_wait(hand, 0, "3m") == "kanchan"

    def test_penchan_low(self):
        # 1m,2m → waiting for 3m (penchan, low end)
        hand = ["4p", "5p", "6p", "7p", "8p", "9p", "1s", "2s", "3s", "E", "E", "1m", "2m"]
        assert classify_wait(hand, 0, "3m") == "penchan"

    def test_penchan_high(self):
        # 8m,9m → waiting for 7m (penchan, high end)
        hand = ["4p", "5p", "6p", "7p", "8p", "9p", "1s", "2s", "3s", "E", "E", "8m", "9m"]
        assert classify_wait(hand, 0, "7m") == "penchan"

    def test_tanki(self):
        # 4 mentsu + 1 tile tanki wait (13 tiles, fuuro=0)
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s"]
        assert classify_wait(hand, 0, "1s") == "tanki"

    def test_shanpon(self):
        # 3 mentsu + 2 pairs (shanpon wait), winning either pair tile
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "1p", "2p", "2p"]
        assert classify_wait(hand, 0, "1p") == "shanpon"
        assert classify_wait(hand, 0, "2p") == "shanpon"

    def test_chiitoitsu(self):
        # 6 pairs + 1 tile → waiting to complete the 7th pair
        hand = ["1m", "1m", "2p", "2p", "3s", "3s", "E", "E", "S", "S", "W", "W", "N"]
        assert classify_wait(hand, 0, "N") == "chiitoitsu"

    def test_kokushi(self):
        # All 13 terminal/honor tiles → kokushi tenpai
        hand = ["1m", "9m", "1p", "9p", "1s", "9s", "E", "S", "W", "N", "P", "F", "C"]
        assert classify_wait(hand, 0, "1m") == "kokushi"

    def test_classify_wait_with_fuuro(self):
        # fuuro=2: tenpai has 7 tiles (3*(4-2)+1)
        # tanki: 1m2m3m + 4m5m6m + E (lone tile waiting for E pair)
        hand_tanki = ["1m", "2m", "3m", "4m", "5m", "6m", "E"]
        assert classify_wait(hand_tanki, 2, "E") == "tanki"
        # ryanmen: 1m2m3m + 4p4p (jantou) + 2s3s waiting for 1s or 4s
        hand_ryanmen = ["1m", "2m", "3m", "4p", "4p", "2s", "3s"]
        assert classify_wait(hand_ryanmen, 2, "1s") == "ryanmen"
        assert classify_wait(hand_ryanmen, 2, "4s") == "ryanmen"

    def test_classify_wait_none_for_non_winning(self):
        # A tenpai hand where the candidate tile does not complete the hand → None
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "1s"]
        # 9p does not complete this hand (1s tanki waits for 1s only)
        assert classify_wait(hand, 0, "9p") is None

    def test_is_winning_hand_with_fuuro(self):
        # fuuro=1: need 3*3+2=11 tiles in hand
        hand = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "1p"]
        assert is_winning_hand(hand, 1) is True
        # One tile short → not winning
        assert is_winning_hand(hand[:-1], 1) is False
