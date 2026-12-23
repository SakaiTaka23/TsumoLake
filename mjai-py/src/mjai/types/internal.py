from typing import Literal

from pydantic import BaseModel

from mjai.types.common import PlayerID
from mjai.types.events import Ankan, Chi, Daiminkan, Kakan, Pon
from mjai.types.tiles import Tile


class KakanFuuro(BaseModel):
    type: Literal["kakan"] = "kakan"
    actor: PlayerID
    pai: Tile
    consumed: tuple[Tile, Tile, Tile]
    pon_target: PlayerID
    pon_pai: Tile
    pon_consumed: tuple[Tile, Tile]


#: 副露として保持されうる型。加槓は元のポンが見つかれば ``KakanFuuro``、
#: 見つからなければ素の ``Kakan`` イベントになる。
Fuuro = Chi | Pon | Daiminkan | Ankan | Kakan | KakanFuuro
