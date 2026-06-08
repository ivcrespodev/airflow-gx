import json
from pathlib import Path
import os

from jinja2 import Template


def main():
    """Generates DAG files from a Jinja2 template and JSON config files.

    Usage: python generate_dags.py
    """
    base_dir = Path(__file__).parent

    with open(base_dir / "template.py", "r", encoding="utf-8") as file:
        template_str = file.read()

    folder_configs = base_dir / "dag_configs"
    print(f"folder_configs {folder_configs}")

    dags_dir = base_dir.parent / "dags"

    if not os.path.exists(dags_dir):
        os.mkdir(dags_dir)
    else:
        print(f"The directory {dags_dir} already exists.")

    for path_config in sorted(folder_configs.glob("config_*.json")):
        with open(path_config, "r", encoding="utf-8") as file:
            config = json.load(file)

        filename = dags_dir / f"{config['dag_name']}.py"

        content = Template(template_str).render(config)

        with open(filename, mode="w", encoding="utf-8") as file:
            file.write(content)
            print(f"Created {filename} from config: {path_config.name}...")


if __name__ == "__main__":
    main()
