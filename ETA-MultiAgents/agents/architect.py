from agents.base_agent import BaseAgent
from tools.file_tools import (
    list_project
)

from tools.memory_tools import (
    read_memory
)

from tools.llm_tools import (
    ask_gemini
)


class ArchitectAgent(BaseAgent):

    def __init__(self):

        super().__init__(
            name="Architect",
            role="Software Architect",
            tools=[
                "list_project",
                "read_memory",
                "ask_gemini"
            ]
        )

    def run(self, task):

        project_structure = list_project()

        memory = read_memory()

        prompt = f"""
Você é um Arquiteto de Dados Sênior.

Contexto do projeto:

{memory}

Estrutura atual:

{project_structure}

Tarefa:

{task}

Crie um plano técnico contendo:

1. Objetivo
2. Componentes
3. Arquivos necessários
4. Dependências
5. Próximos passos

Responda de forma estruturada.
"""

        architecture_plan = ask_gemini(
            prompt
        )

        return {
            "agent": self.name,
            "status": "success",
            "task": task,
            "architecture_plan": architecture_plan
        }