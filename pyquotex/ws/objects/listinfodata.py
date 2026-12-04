from typing import Any

from pyquotex.ws.objects.base import Base


class ListInfoData(Base):
    """Class for Quotex Candles websocket object."""

    # Fix 83: cap on stored deals. The bot never calls check_win(),
    # so without a cap every deals message adds entries that are
    # never deleted — one entry per closed deal, forever (two
    # set() calls per deal: int key + str key). 1000 entries is
    # far above any plausible number of concurrently-awaited
    # deals; the oldest (long-past) entries are evicted first.
    _MAX_ENTRIES = 1000

    def __init__(self) -> None:
        super(ListInfoData, self).__init__()
        self.__name = "listInfoData"
        self.listinfodata_dict: dict[str | int, dict[str, Any]] = {}

    def set(self, win: str, game_state: int, id_number: str | int, profit: float | int = 0) -> None:
        self.listinfodata_dict[id_number] = {"win": win, "game_state": game_state, "profit": profit}
        while len(self.listinfodata_dict) > self._MAX_ENTRIES:
            self.listinfodata_dict.pop(next(iter(self.listinfodata_dict)))

    def delete(self, id_number: str | int) -> None:
        if id_number in self.listinfodata_dict:
            del self.listinfodata_dict[id_number]

    def get(self, id_number: str | int) -> dict[str, Any] | None:
        return self.listinfodata_dict.get(id_number)
