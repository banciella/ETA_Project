from orchestrator.project_manager import (
    ProjectManager
)

pm = ProjectManager()

result = pm.run(
    "Criar camada Bronze para ingestão de dados Kafka usando Spark Streaming."
)

print(result)