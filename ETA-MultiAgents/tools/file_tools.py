from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def list_project():
    items = []

    for item in PROJECT_ROOT.iterdir():
        items.append(item.name)

    return items


from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def list_project():
    items = []

    for item in PROJECT_ROOT.iterdir():
        items.append(item.name)

    return items


def read_file(relative_path: str):

    file_path = PROJECT_ROOT / relative_path

    if not file_path.exists():
        return {
            "status": "error",
            "message": f"Arquivo não encontrado: {relative_path}"
        }

    return {
        "status": "success",
        "content": file_path.read_text(
            encoding="utf-8"
        )
    }
def write_file(
    relative_path: str,
    content: str
):

    file_path = PROJECT_ROOT / relative_path

    file_path.write_text(
        content,
        encoding="utf-8"
    )

    return {
        "status": "success",
        "message": f"{relative_path} criado com sucesso"
    }