import os
from pathlib import Path

import pyspark
from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_DIR / ".env")

MYSQL_CONNECTOR_JAR = PROJECT_DIR / "mysql-connector-j-8.0.32.jar"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

# MySQL
jdbc_options = {
    "url": os.environ["MYSQL_JDBC_URL"],
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": os.environ["MYSQL_USER"],
    "password": os.environ["MYSQL_PASSWORD"],
}
ATHLETE_BIO_TABLE = "athlete_bio"
EVENT_RESULTS_TABLE = "athlete_event_results"

# Вихідна MySQL для результатів кроку 6 (локальна, з docker-compose.yaml)
output_jdbc_options = {
    # allowPublicKeyRetrieval: потрібен для авторизації в MySQL 8 без SSL
    "url": (
        f"jdbc:mysql://localhost:{os.getenv('OUTPUT_MYSQL_PORT', '3307')}/"
        f"{os.environ['OUTPUT_MYSQL_DATABASE']}?allowPublicKeyRetrieval=true"
    ),
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": os.environ["OUTPUT_MYSQL_USER"],
    "password": os.environ["OUTPUT_MYSQL_PASSWORD"],
}
ENRICHED_AGG_TABLE = "athlete_enriched_agg"

# Чекпоінти стріму: збережені offset-и Kafka і стан агрегації між запусками
CHECKPOINT_DIR = PROJECT_DIR / "checkpoints"

# Kafka (за замовчуванням — локальна з docker-compose.yaml, без авторизації)
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

# Параметри для kafka-python (KafkaAdminClient, KafkaConsumer)
kafka_config = {
    "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS.split(","),
    "security_protocol": KAFKA_SECURITY_PROTOCOL,
}
# Ті самі параметри у форматі Spark (format("kafka"))
spark_kafka_options = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "kafka.security.protocol": KAFKA_SECURITY_PROTOCOL,
}

# Логін і пароль потрібні лише для віддаленої Kafka з SASL
if KAFKA_SECURITY_PROTOCOL.startswith("SASL"):
    kafka_username = os.environ["KAFKA_USERNAME"]
    kafka_password = os.environ["KAFKA_PASSWORD"]
    kafka_sasl_mechanism = os.environ["KAFKA_SASL_MECHANISM"]

    kafka_config.update(
        sasl_mechanism=kafka_sasl_mechanism,
        sasl_plain_username=kafka_username,
        sasl_plain_password=kafka_password,
    )
    spark_kafka_options.update({
        "kafka.sasl.mechanism": kafka_sasl_mechanism,
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{kafka_username}" password="{kafka_password}";'
        ),
    })

TOPIC_PREFIX = "VS"
EVENT_RESULTS_TOPIC = f"{TOPIC_PREFIX}_athlete_event_results"
ENRICHED_AGG_TOPIC = f"{TOPIC_PREFIX}_athlete_enriched_agg"

topics = (EVENT_RESULTS_TOPIC, ENRICHED_AGG_TOPIC)
