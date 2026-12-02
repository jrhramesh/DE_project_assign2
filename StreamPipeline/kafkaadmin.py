from kafka.admin import KafkaAdminClient, NewTopic


def delete_topics(admin):
    admin.delete_topics(topics=['flights'])


def create_topics(admin, topic_list):
    admin.create_topics(new_topics=topic_list, validate_only=False)


if __name__ == '__main__':

    admin_client = KafkaAdminClient(bootstrap_servers="104.197.169.130:9092", client_id='flights_admin')
    topic_list = [NewTopic(name="flights", num_partitions=1, replication_factor=1)]

    #delete_topics(admin_client) # used to delete the topic first if it is not the first run of the producer so the day can run from scratch.
    create_topics(admin_client, topic_list)

   

