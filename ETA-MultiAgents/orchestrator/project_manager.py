from agents.architect import ArchitectAgent
from agents.data_engineer import DataEngineerAgent
from agents.reviewer import ReviewerAgent


class ProjectManager:

    def __init__(self):

        self.architect = ArchitectAgent()

        self.engineer = DataEngineerAgent()

        self.reviewer = ReviewerAgent()

    def run(self, task):

        architecture = self.architect.run(task)

        implementation = self.engineer.run(
            architecture
        )

        review = self.reviewer.run(
    implementation
)


        return {
            "project_manager": "PM",
            "task": task,
            "architecture": architecture,
            "implementation": implementation,
            "review": review
        }