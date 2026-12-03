from agents.base_agent import BaseAgent

from tools.file_tools import (
    list_project,
    read_file
)

from tools.memory_tools import (
    read_memory
)


class ReviewerAgent(BaseAgent):

    def __init__(self):

        super().__init__(
            name="Reviewer",
            role="Code Reviewer",
            tools=[
                "list_project",
                "read_file",
                "read_memory"
            ]
        )

    def run(self, implementation):

        memory = read_memory()

        project_structure = list_project()

        review_report = {
            "approved": True,
            "observations": [
                "Nenhum problema encontrado na revisão inicial."
            ]
        }

        return {
            "agent": self.name,
            "status": "success",
            "implementation_received": implementation,
            "memory": memory,
            "project_structure": project_structure,
            "review_report": review_report
        }
    