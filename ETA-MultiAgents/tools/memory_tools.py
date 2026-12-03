from pathlib import Path
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def read_memory():

    memory_file = (
        PROJECT_ROOT /
        "memory" /
        "project_memory.yaml"
    )

    with open(
        memory_file,
        "r",
        encoding="utf-8"
    ) as file:

        data = yaml.safe_load(file)

    return data
def update_memory(data):

    memory_file = (
        PROJECT_ROOT /
        "memory" /
        "project_memory.yaml"
    )

    with open(
        memory_file,
        "w",
        encoding="utf-8"
    ) as file:

        yaml.safe_dump(
            data,
            file,
            sort_keys=False,
            allow_unicode=True
        )

    return {
        "status": "success",
        "message": "Memória atualizada com sucesso"
    }