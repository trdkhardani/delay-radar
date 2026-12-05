from prefect import flow, task
from prefect_shell import ShellOperation

@task(retries=2, log_prints=True, retry_delay_seconds=10)
def run_elt_pipeline():
    script_output = ShellOperation(
        commands=["bash run_pipeline.sh"],
        stream_output=True
    ).run()

    return script_output

@flow(name="DelayRadar ELT Pipeline", log_prints=True)
def elt_flow():
    run_pipeline = run_elt_pipeline()
    print("Done:", run_pipeline)

if __name__ == "__main__":
    elt_flow.serve(
        name="Every 2 Hours - Extract flights schedule data to ClickHouse and transform using dbt",
        cron="0 */2 * * *",
        # timezone="Asia/Jakarta",
    )