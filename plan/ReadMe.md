Kafka Zookeeper to Kraft Migration Plan

1. At first, we need to take a snapshot of zookeeper metadata and kafka broker's data incase we need to roll back.
2. Our Current Kafka version installed in the broker is 2.5.0. We need to first upgrade the kafka version to 3.8.1 
   according to this link: https://kafka.apache.org/38/operations/kraft/#preparing-for-migration. We need to update the 
   zookeeper also (3.5.8 to 3.8.x). As zookeeper comes with kafkabundle we are going to update kafka 2.5's zookeeper 
   with kafka 3.8 (or 3.9)'s zookeeper. We can follow this link: https://kafka.apache.org/39/getting-started/upgrade/#upgrading-to-381-from-any-version-08x-through-37x
3. Rollback to the snapshot version if there is any problem in step 2.
4. Now we need to wait and check whether the update (2.5 to 3.8) is successful or not. We cannot update from 2.5 to kraft 
   in a single downtime window because kraft contoller does not know IBP (inter.broker.protocol.version) according to 
   this link: https://kafka.apache.org/38/operations/kraft/#migrating-brokers-to-kraft
5. If everything is ok, we are ready to migrate from zookeeper to kraft. Here we need to take the snapshot again to roll back.
6. We can follow this link: https://kafka.apache.org/38/operations/kraft/#zookeeper-to-kraft-migration for zookeepr to 
   kraft migration. 
7. For rollback, we can follow the last section of this link: https://kafka.apache.org/38/operations/kraft/#zookeeper-to-kraft-migration
8. If the rollback strategy described in step 7 does not work, we can always roll back to the snapshot version. 