# login and set the project and region

gcloud auth login
gcloud config set project YOUR-PROJECT-NAME
gcloud config set compute/region asia-south1

# Cretae VPC

gcloud compute networks create kafka-cluster-vpc --subnet-mode custom 

# Create Subnet

gcloud compute networks subnets create db-s --network kafka-cluster-vpc --range 10.10.0.0/24

# We will use the network tag kafka to enable access between kafka and zookeeper nodes. Let's create a firewall rule. This is rather permissive, you might want to open only necessary ports in production.

gcloud compute firewall-rules create kafka-cluster-vpc-allow-kafka-zookeeper \
--description="Allow traffic between Kafka brokers and Zookeeper nodes" \
--direction=INGRESS --priority=1000 --network=kafka-cluster-vpc --action=ALLOW \
--rules=all --source-tags=kafka \
--target-tags=kafka

# If you want to SSH to your VMs via Identity Aware Proxy (which is a good practice), whitelist IaP

gcloud compute firewall-rules create allow-ssh-ingress-from-iap \
--direction=INGRESS \
--action=allow \
--rules=tcp:22 \
--source-ranges=35.235.240.0/20 \
--network=kafka-cluster-vpc

# Configure Zookeeper

Let's provision a VM and configure Zookeeper on it. While launching these VMs, we will assign the network tag kafka so that the firewall rule we created above comes into effect and allows traffic between these VMs.

gcloud compute instances create zk-01 \
--async \
--boot-disk-size 50GB \
--can-ip-forward \
--image-family ubuntu-1804-lts \
--image-project ubuntu-os-cloud \
--machine-type e2-small \
--private-network-ip 10.10.0.10 \
--scopes compute-rw,storage-ro,service-management,service-control,logging-write,monitoring \
--subnet db-sn \
--tags kafka \
--labels=application=zookeeper \
--zone=europe-west1-d

# Verify if the VM is up and running

gcloud compute instances list --filter="tags.items=kafka"

# SSH to this VM. Install and configure Zookeeper.

gcloud beta compute ssh zk-01  --tunnel-through-iap --zone=europe-west1-d



# Reference 

https://gist.github.com/rk-cloudside/4333d8e5a8de29297c21c7dde0dded24