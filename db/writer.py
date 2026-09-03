from typing import Literal


class Writer:
    def __init__(self, workspace: Literal["local", "remote"] = "local") -> None:
        self.workspace = workspace
        self.reviews_db_path = ""
        self.info_db_path = ""

    async def append_to_reviews_db(self):
        pass

    async def update_recent_in_info_db(self):
        pass
