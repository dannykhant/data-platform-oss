# Opensource Data Platform

![Diagram](images/Data_Platform.png)

### System Architecture
The tech stack of the data platform is as below:
- Data Platform
    - Minio for Object Storage
    - Nessie for Catalog
    - Iceberg for Open-table Format
    - Trino as Query Engine for Data Consumer
- ELT Pipeline
    - Airflow for Orchestration
    - dbt for ELT Transformation Using Trino
- Streaming Pipeline
    - Kafka for Event Streaming
    - Flink for Streaming Processing
- User Interface
    - Jupyter Notebook Using SQL

### Thoughts on the System Architecture
The architecture is totally based on open-source technologies and quite suitable for on-premise infrastructure. Kubernetes is also used to support the containerization of the architechure.

Let's think through the architecture layer by layer. Starting with storage solution, Minio which is the best open-source option for storing all types of data objects such as flat files, unstructured data. Storage is getting cheap these days even if we're using pay-as-you-go cloud storage such as s3, gcs. I think Minio can be a good tool to store our data and it will save costs if we already have an infra.

Nessie, the catalog for the object storage (data lake). While the other catelog such as Polaris, Unity Catelog, Nessie remains one of the best by providing Git-like data version control and being able to work well with Iceberg and its REST. But if we need to add data governance to our platform, it will add more complexity: which is required to integrate with OPA or Ranger.

Iceberg is one of the 3 open-table formats. It provides useful features such as schema evolution, time traveling and data compaction. Even though I personally prefer Delta Format, in this case we are integrating with Trino heavily. So, Iceberg is the best choise for this setup. 

I chose the Trino as main query engine because most data consumers are proficient with SQL and we can utilize Trino's federated query feature if required. As Trino is a distributed system, it provides us the ability to do horizontal scaling by taking advantage of its coordinator-workders architecture. In this setup, I used KEDA and Prometheus for the auto-scaling of Trino workers. With proper tuning, it can save us costs massively without affecting on the performance. And addition to it, I want to suggest that we should use aggregated materialized table (updated on daily or as per requirement) for the reporting that allows our data consumers query just ten of thousand of records instead of trillions of records. Almost forgot to mention that Trino now supports AI functions which might be useful for our uses depending on their use-cases.

Even though I used Promethus for only the Trino auto-scaling in this setup. It can be very useful for the oberservability of our K8s cluster.

These are the main reasons of selecting the tools in the proposed architecture. I used Kind (K8s in Docker) for this project. I've added the guidelines on how to setup Kind.

### Prequisites
Below are required to install in your laptop or cloud VPS before starting the project.
- kind
- kubectl
- helm
- docker
- docker-compose
- python

### Kind
Please create a Kind cluster with the name `dp` as below.
```bash
kind create cluster --name dp --config kind-config
```

To view the Kind nodes:
```bash
kubectl get nodes
```

To check the current connected Kind cluster:
```bash
kubectl config current-context
```

## Data Platform
The below are the guidelines on how to setup and deploy the data platform.

### Minio for Storage and Nessie for Catalog
We will start with deploying Minio by applying the K8s manifest. Please go the folder miscellaneous/problem_2_solution/minio_nessie and execute below.
```bash
kubectl apply -f minio-storage.yaml
```

### Trino as Query Engine
Please go to the folder miscellaneous/problem_2_solution/trino_iceberg/trino_custom and run below to build custom Trino image.
```bash
docker build -t trino-custom:v1 .
```

Load the image to Kind registry.
```bash
kind load docker-image trino-custom:v1 --name dp
```

Then, go back to miscellaneous/problem_2_solution/trino_iceberg and let's apply the trino deployment configs.
```bash
kubectl apply -f trino-configmap.yaml
kubectl apply -f trino-deployment.yaml
```

### Prometheus for KEDA trigger
Please install prometheus operator with Helm first.
```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm install kind-prometheus prometheus-community/kube-prometheus-stack --namespace data-platform
```

Go back to miscellaneous/problem_2_solution/trino_iceberg and apply the pod monitoring of Trino workers.
```bash
kubectl apply -f https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/main/example/prometheus-operator-crd/monitoring.coreos.com_podmonitors.yaml
kubectl apply -f monitor.yaml
```

### KEDA to auto-scale Trino workers
KEDA is used for auto-scaling of Trino workers. Please install KEDA operator with Helm first.
```bash
helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm install keda kedacore/keda --namespace data-platform
```

Apply the KEDA auto-scaling to Trino workers.
```bash
kubectl apply -f keda.yaml
```

### Port-forwarding
We will need to port-forward to some service since this is local setup without ingress. It also allows us to connect to Trino via Jupyter notebook.
```bash
kubectl port-forward svc/trino 8080:8080 -n data-platform
kubectl port-forward svc/catalog 19120:19120 -n data-platform
kubectl port-forward svc/storage 9000:9000 -n data-platform
```

I believe the data platform is now up and running. It is also ready for our data consumsers.

## ELT Pipeline
Here is the extract, load, transform pipeline by using PyIceberg, dbt and Airflow. The data we will be fetching NYC Yellow Taxi Trips data from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. The data is refreshed on monthly basis, so the pipeline will be run on 1st day of every month. The source data is in Parquet format and it will be downloaded and stored as PyArrow table first. Then it will be ingested to our data platform's Iceberg table by using its REST service with PyIceberg library.

The ingestion script is available at miscellaneous/problem_2_solution/airflow_dbt/dags/scripts/ingest_nyc_yellow_trips.py.

For the orchestration, I used Airflow since it is gold standard. The DAG for the pipeline is available at miscellaneous/problem_2_solution/airflow_dbt/dags/nyc_yellow_trips_dag.py. 

Once the raw data is loaded into the catalog, we will need to transform it into consumable format for our data consumers. For that case, I used dbt since it can provide reusable DRY princinple and it has a lot of built-in adaptors (I used dbt-trino) and mature eco systems. The Medallion architecture is used for this dataset. The dbt project is available at miscellaneous/problem_2_solution/airflow_dbt/dags/dbt_trino.

### Env Setup
Please go the the folder miscellaneous/problem_2_solution/airflow_dbt to run the pipeline.
To build custom Airflow image:
```bash
docker build -t airflow-kind:v1 .
kind load docker-image airflow-kind:v1 --name dp
```

To install Airflow, run the below commands.
```bash
helm repo add apache-airflow https://airflow.apache.org
helm repo update
helm install airflow-kind apache-airflow/airflow \
  --namespace data-platform \
  --set images.airflow.repository=airflow-kind \
  --set images.airflow.tag=v1
```

To port-forward:
```bash
kubectl port-forward -n data-platform svc/airflow-kind-api-server 9999:8080
```

Once the Airflow pods are up and running, we can browse the Airflow web-UI at http://localhost:9999/ and run the pipeline manually. Please test with any dates in 2025 since they are tested.
- Username: admin
- Password: admin

![Airflow](images/Airflow.png)

## Streaming Pipeline
I prepared for a streaming pipeline with Kafka, Flink and Iceberg on our data platform. The setup is very typical - the sensor data such as temperature will be sent from the Kafka producer to the topic called `sensor-topic`. Then Flink consumer will read the data in the topic and then process with tumbling window (1 min) by sensor-id for average temperature and sink to the Iceberg table on our data platform.

The Flink job is available at miscellaneous/problem_2_solution/kafka_flink/flink_job.py.

### Env Setup
Please go to the folder miscellaneous/problem_2_solution/kafka_flink to set up the instracture for the pipeline.
We can run Kafka cluster on K8s using Strimzi easily, to install Strimzi:
```bash
kubectl create namespace kafka
kubectl create -f strimzi.yaml -n kafka
```

To start the Kafka cluster and create a topic, run the below.
```bash
kubectl apply -f kafka-deployment.yaml
kubectl create -f kafka-topic.yaml
```

To install Flink operator:
```bash
kubectl apply -f https://github.com/jetstack/cert-manager/releases/download/v1.18.2/cert-manager.yaml
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.14.0/
helm install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator --namespace kafka
```

To run Flink, we need to build a custom Flink image first. This will take time because of the large image size.
```bash
docker build -t flink-iceberg:v1 .
kind load docker-image flink-iceberg:v1 --name dp
```

For Flink deployment, run below.
```bash
kubectl apply -f flink-deployment.yaml
```

To run the Kafka producer for IoT sensor traffics, go to the folder miscellaneous/problem_2_solution/kafka_flink/kafka_producer and run the below.
```bash
docker build -t sensor-producer:latest .
kind load docker-image sensor-producer:latest --name dp
kubectl apply -f kafka-producer.yaml
```

Once all these steps are complete, the streaming pipeline is running and we can see the incoming data by querying in our user interface.

To view the Flink-ui, we can port-forward.
```bash
kubectl port-forward -n kafka svc/flink-job-rest 8081:8081
```

![Flink](images/Flink.png)

## User Interface
As far as I experienced, Jupyter notebook is one of the favorite tool of most data consumers. That's why I pick it as main interface since it is intuitive and familiar to most data professionals. 

### Env Setup
Please go to the folder miscellaneous/problem_2_solution/_dev.
Install the required dependencies with uv.
```bash
uv sync
```

Run the Jupyter Lab with below command. It will redirect you to the web page on your browser automatically. 
```bash
uv run --with jupyter jupyter lab
```

Now let's explore our data in the interface: miscellaneous/problem_2_solution/_dev/notebooks/User_Interface.ipynb
We have two sources of data - one came from NYC Taxi Trip dataset and the other came from the sensor data.

#### NYC Yellow Taxi Trip Dataset Exploration
![Query_Interface](images/Query_Interface.png)

![Chart](images/Chart_Interface.png)

#### Sensor Data Exploration
![Query_Streaming](images/Query_Streaming.png)

### Cleaning-up
Even though we can clean up piece by piece, below is the easiest way.
```bash
kind delete cluster --name dp
```
