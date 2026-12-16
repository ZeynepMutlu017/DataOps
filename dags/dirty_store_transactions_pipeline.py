from datetime import timedelta
import pendulum
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG

REPO_URL = "https://github.com/ZeynepMutlu017/DataOps.git"
REMOTE_DIR = "/home/ssh_train/DataOps"

with DAG(
    dag_id="dirty_store_transactions_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Istanbul"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    deploy_code = SSHOperator(
        task_id="deploy_code",
        ssh_conn_id="spark_ssh_conn",
        command=f"""
set -e
if [ -d {REMOTE_DIR}/.git ]; then
    git -C {REMOTE_DIR} fetch origin main
    git -C {REMOTE_DIR} reset --hard origin/main
else
    git clone --branch main {REPO_URL} {REMOTE_DIR}
fi
git -C {REMOTE_DIR} log -1 --oneline
""",
    )

    install_requirements = SSHOperator(
        task_id="install_requirements",
        ssh_conn_id="spark_ssh_conn",
        cmd_timeout=600,
        command=f"cd {REMOTE_DIR}/app && python3 -m pip install --user -q -r requirements.txt",
    )

    clean_and_load = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id="spark_ssh_conn",
        cmd_timeout=600,
        command=f"""
set -e
export S3_ENDPOINT_URL='{{{{ conn.rustfs_conn.extra_dejson.endpoint_url }}}}'
export S3_ACCESS_KEY='{{{{ conn.rustfs_conn.login }}}}'
export S3_SECRET_KEY='{{{{ conn.rustfs_conn.password }}}}'
export PG_HOST='{{{{ conn.traindb_conn.host }}}}'
export PG_PORT='{{{{ conn.traindb_conn.port }}}}'
export PG_USER='{{{{ conn.traindb_conn.login }}}}'
export PG_PASSWORD='{{{{ conn.traindb_conn.password }}}}'
cd {REMOTE_DIR}/app
python3 clean_transactions.py
""",
    )

    deploy_code >> install_requirements >> clean_and_load