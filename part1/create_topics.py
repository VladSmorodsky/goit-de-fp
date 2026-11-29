from kafka.admin import KafkaAdminClient, NewTopic

from configs import kafka_config, topics, TOPIC_PREFIX

NUM_PARTITIONS = 2
REPLICATION_FACTOR = 1

if __name__ == "__main__":
    admin_client = KafkaAdminClient(**kafka_config)

    existing = set(admin_client.list_topics())
    new_topics = [NewTopic(name=name,
                           num_partitions=NUM_PARTITIONS,
                           replication_factor=REPLICATION_FACTOR)
                  for name in topics if name not in existing]

    if new_topics:
        try:
            admin_client.create_topics(new_topics=new_topics, validate_only=False)
            print(f"Created: {[t.name for t in new_topics]}")
        except Exception as e:
            print(f"An error occurred: {e}")

    for topic in admin_client.list_topics():
        if topic.startswith(TOPIC_PREFIX):
            print(topic)

    admin_client.close()
