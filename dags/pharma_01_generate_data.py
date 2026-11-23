
import json
import shutil
from datetime import datetime

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, log_failure


with DAG(
    "pharma_01_generate_data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1},
    tags=["pharma", "generation"],
    on_failure_callback=log_failure
) as dag:

    @task
    def generate(**context):
        from config import settings
        from data_generation.generator import Gen

        cycle = int(
            context["dag_run"].conf.get(
                "cycle",
                context["params"]["cycle"]
            )
        )

        output_folder = settings.GENERATED_DIR / f"cycle_{cycle:02d}"
        manifest_file = output_folder / "manifest.json"

        # i reuse the generated files if this cycle already exists
        if manifest_file.exists():
            return json.loads(manifest_file.read_text())

        return Gen(cycle).run()

    @task
    def register_manifest(manifest):
        from ingestion import db

        connection = db.connect(autocommit=True)
        cursor = connection.cursor()

        try:
            cursor.execute(
                "DELETE FROM meta.synthetic_manifest WHERE cycle_no = %s",
                (manifest["cycle"],)
            )

            for domain, row_count in manifest["rows"].items():
                scenario = None

                if domain in ("master", "iot"):
                    scenario = json.dumps(manifest["scenarios"])

                cursor.execute(
                    """
                    INSERT INTO meta.synthetic_manifest
                        (cycle_no, domain, rows_generated, scenario, seed)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        manifest["cycle"],
                        domain,
                        row_count,
                        scenario,
                        manifest["seed"]
                    )
                )
        finally:
            connection.close()

        return manifest["cycle"]

    @task
    def publish_to_landing(cycle):
        import pandas as pd

        from config import settings
        from ingestion import loader

        source_folder = settings.GENERATED_DIR / f"cycle_{cycle:02d}"
        landing_folder = settings.LANDING_DIR / f"cycle_{cycle:02d}"

        landing_folder.mkdir(parents=True, exist_ok=True)

        for file in sorted(source_folder.glob("*.csv")):
            domain = loader.detect_domain(file)

            # i handle iot files in the streaming dag
            if domain == "iot":
                continue

            if domain == "hospital" and cycle == 2:
                excel_file = landing_folder / f"{file.stem}.xlsx"

                data = pd.read_csv(
                    file,
                    dtype=str,
                    keep_default_na=False
                )

                data.to_excel(excel_file, index=False)

            else:
                destination = landing_folder / file.name

                if not destination.exists():
                    shutil.copy(file, destination)

    publish_to_landing(register_manifest(generate()))
