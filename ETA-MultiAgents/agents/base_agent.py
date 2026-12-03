class BaseAgent:

    def __init__(
        self,
        name: str,
        role: str,
        tools: list
    ):
        self.name = name
        self.role = role
        self.tools = tools

    def run(self, task):
        raise NotImplementedError(
            "Agent must implement run()"
        )
    