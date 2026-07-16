Backup and Restore Plan in Local Machine

# Backup

1. Shut down the brokers and then the zookeepers.

2. Take the backup of zookeeper. We can use commands like this: tar -czf zk1-backup.tar.gz -C /Users/mashiur/data-backup-test/zookeeper/zk-1 .

3. Take the backup of broker. We can use commands like this: tar -czf broker1-backup.tar.gz -C /Users/mashiur/data-backup-test/kafka/broker-1 .

# Restore

1. Now restore the zookeepers. Use commands like this: tar -xf zk1-backup.tar.gz -C /Users/mashiur/Desktop/restore/zookeeper/zk-1/

2. Then restore the brokers. Use commands like this: tar -xf broker1-backup.tar.gz -C /Users/mashiur/Desktop/restore/kafka/broker-1/

3. Then start the zookeepers and the brokers.

# Ref Link

https://www.digitalocean.com/community/tutorials/how-to-back-up-import-and-migrate-your-apache-kafka-data-on-ubuntu-18-04