from agents.base_agent import BaseAgent

from tools.llm_tools import (
    ask_gemini
)

from tools.file_tools import (
    list_project,
    read_file,
    write_file
)

from tools.memory_tools import (
    read_memory
)


class DataEngineerAgent(BaseAgent):

    def __init__(self):

        super().__init__(
            name="Data Engineer",
            role="Data Engineering Specialist",
            tools=[
                "list_project",
                "read_file",
                "write_file",
                "read_memory",
                "ask_gemini"
            ]
        )

    def run(self, architecture):

        memory = read_memory()

        project_structure = list_project()

        prompt = f"""
Você é um Data Engineer Sênior.

Contexto do projeto:

{memory}

Estrutura atual:

{project_structure}

Plano arquitetural:

{architecture}

Crie um arquivo consumer.py completo.

O arquivo deve conter um Kafka Consumer
escrito em Python.

Retorne apenas código Python.
"""

        generated_code = ask_gemini(
            prompt
        )

        file_result = write_file(
            "consumer.py",
            generated_code
        )

        print("\n=== CODIGO GERADO ===\n")
        print(generated_code[:500])

        return {
            "agent": self.name,
            "status": "success",
            "architecture_received": architecture,
            "memory": memory,
            "project_structure": project_structure,
            "generated_file": "consumer.py",
            "file_result": file_result,
            "capabilities": [
                "read_file",
                "write_file"
            ]
        }