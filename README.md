# Enterprise Event-Driven CRUD Architecture Order Processing Dashboard

## An enterprise-grade, scalable order processing pipeline demonstrating event-driven microservices, state machine transitions, and real-time dashboard updates. Built with React, Node.js, Apache Kafka, MySQL, and Kubernetes.

### 🚀 Overview

This project simulates a high-throughput e-commerce order processing system. Instead of synchronous, blocking API calls, it utilizes an Event-Driven Architecture (EDA). The Express.js API Gateway handles immediate CRUD operations and database persistence, while delegating heavy business logic (like payment processing and fulfillment) to an asynchronous Apache Kafka background worker.

### 🏗️ Architecture &

Data Flow Client (React 19): Provides a real-time dashboard with metric cards, order creation forms, and an audit ledger.

API Gateway (Express.js): Receives HTTP requests, saves the initial PENDING state to MySQL, and publishes an OrderSubmitted event to Kafka.

Message Broker (Apache Kafka): Acts as the central nervous system, decoupling the web API from background processing.

Consumer Worker (Node.js): Subscribes to the Kafka topic, processes the business logic, and updates the database to FULFILLED or FAILED.

Database (MySQL 8): Maintains the source of truth for current order states and an append-only order_events table for the audit trail.

Orchestration (Kubernetes): Manages the deployment, scaling, and networking of all microservices via internal services and a Nginx ingress/proxy.

### 🛠️ Tech Stack

Frontend: React 19, Vite, CSS Flexbox/Grid

Backend: Node.js, Express.js, KafkaJS

Database: MySQL 8

Message Broker: Apache Kafka & Zookeeper

Infrastructure: Kubernetes, Docker, Nginx

### 🧪 Running Tests

Run the test suite from each service directory:

```bash
cd server && npm ci && npm test
cd ../consumer && npm ci && npm test
cd ../client && npm ci && npm test && npm run build
```

The server and consumer integration suites use real MySQL and Kafka services. Start the test dependencies, run both suites from an in-network Node runner, and stop the services with:

```bash
docker compose -f docker-compose.test.yml up -d --wait
docker compose -f docker-compose.test.yml --profile integration run --rm integration-runner sh -c 'npm --prefix server ci && npm --prefix server run test:integration && npm --prefix consumer ci && npm --prefix consumer run test:integration'
docker compose -f docker-compose.test.yml down
```

Integration suites are skipped unless `INTEGRATION_TESTS=1` is set. To use non-default host ports, set `MYSQL_PORT` and `KAFKA_PORT` when starting Compose; the in-network test runner continues to use the service ports.

### ✨ Key Features

Event-Driven State Machine: Orders transition automatically from PENDING ➔ VALIDATING ➔ PAYMENT_PROCESSED ➔ FULFILLED.

Real-Time Metrics: Color-coded aggregate cards for Total Orders, In Progress, Fulfilled/Revenue, and Failed orders.

Audit Ledger: Every state transition is recorded in an immutable event log, viewable via the UI.

Burst Simulation: A 1-click generator to blast the API with multiple concurrent orders to observe Kafka queueing and processing.

Failure Handling: Built-in simulation for dead-letter queues and failed payment processing.

Full CRUD: Create new orders, Read live statuses, Update details, and Delete/Cancel orders safely.

### 🚦 Getting Started

Prerequisites
Docker Desktop or Docker (with Kubernetes enabled) or Minikube

kubectl CLI installed

### Deployment

Clone the repository:

### Bash

git clone https://github.com/lisagorewitdecker/Enterprise-Event-Driven-CRUD-Architecture.git
cd Enterprise-Event-Driven-CRUD-Architecture
Build the application images using the tags referenced by the manifests. Install Node.js 24 and npm locally to run the client checks; the multi-stage client Dockerfile builds its own production assets:

### Bash

cd client
npm ci
npm run build
cd …
docker build -t my-app/server:v14 ./server
docker build -t my-app/consumer:v15 ./consumer
docker build -t client:latest ./client

For Minikube, load the images into its image cache:

### Bash

minikube image load my-app/server:v14
minikube image load my-app/consumer:v15
minikube image load client:latest

Docker Desktop Kubernetes can use images built by Docker directly. For another cluster, push these tags to a registry accessible to the cluster and update the image references in the corresponding manifests.

For free hosting on Oracle Cloud Always Free with k3s and Tailscale Funnel, see the [Oracle k3s deployment guide](docs/deploy-oracle-k3s.md).

Create the database credential directly in the cluster before deploying. This command generates a random password for a fresh database; when reusing an existing MySQL volume, set `mysql_password` to the database's current root password because changing the Kubernetes secret does not rotate MySQL credentials. Do not commit generated credentials to the repository.

### Bash

mysql_password="$(openssl rand -base64 32)"
kafka_password="$(openssl rand -base64 32)"
kubectl create secret generic app-secrets \
--from-literal=mysql-root-password="$mysql_password" \
--from-literal=kafka-username="Kafka" \
--from-literal=kafka-password="$kafka_password" \
--from-literal=kafka-jaas-config="org.apache.kafka.common.security.plain.PlainLoginModule required username=\"Kafka\" password=\"${kafka_password}\" user_Kafka=\"${kafka_password}\";"

Create a separate API token for order access. Keep it available so you can enter it in the dashboard; the token must contain at least 32 characters. Do not commit generated credentials to the repository.

### Bash

API_TOKEN="$(openssl rand -hex 32)"
kubectl create secret generic app-api-token \
--from-literal=api-token="$API_TOKEN"
printf 'Dashboard API token: %s\n' "$API_TOKEN"

The dashboard prompts for this API token and keeps it in memory only; enter it again after refreshing the page. All order API requests, including requests made directly to the server service, require the token; `/healthz` and `/api/healthz` remain public for Kubernetes probes. Use HTTPS when exposing the dashboard beyond a trusted local environment so the token is protected in transit.

MySQL accepts only TLS connections over TCP (`--require-secure-transport=ON`), and the server and consumer verify the MySQL certificate and the `mysql-service` host name against the CA in `MYSQL_SSL_CA`. Generate a private CA and a server certificate in a temporary directory, store them as the `mysql-tls` secret, and delete the local copies. Do not commit generated keys or certificates to the repository. If you deploy to a namespace other than `default`, replace `default` in the certificate host names.

### Bash

tls_dir="$(mktemp -d)"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=order-platform-mysql-ca" \
-keyout "$tls_dir/ca-key.pem" -out "$tls_dir/ca.pem"
openssl req -newkey rsa:2048 -nodes -subj "/CN=mysql-service" \
-keyout "$tls_dir/server-key.pem" -out "$tls_dir/server.csr"
printf 'subjectAltName=DNS:mysql-service,DNS:mysql-service.default.svc,DNS:mysql-service.default.svc.cluster.local,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > "$tls_dir/server.ext"
openssl x509 -req -days 365 -in "$tls_dir/server.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca-key.pem" \
-CAcreateserial -extfile "$tls_dir/server.ext" -out "$tls_dir/server-cert.pem"
kubectl create secret generic mysql-tls \
--from-file=ca.pem="$tls_dir/ca.pem" \
--from-file=server-cert.pem="$tls_dir/server-cert.pem" \
--from-file=server-key.pem="$tls_dir/server-key.pem"
rm -rf "$tls_dir"

To rotate the certificate, delete the `mysql-tls` secret, repeat these commands, and restart the `mysql`, `server`, and `consumer` deployments.

Deploy the numbered manifests, which are the supported set for this application. Do not apply `k8s/order-platform.yaml` with them. Start the database and broker first:

### Bash

kubectl apply -f k8s/01-mysql.yaml -f k8s/02-kafka.yaml
kubectl rollout status deployment/mysql
kubectl rollout status deployment/kafka

Verify Pods are Running:

### Bash

kubectl exec deployment/mysql -- sh -c '
attempts=0
until mysql --protocol=TCP -h127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD" appdb -e "SELECT 1"; do
attempts=$((attempts + 1))
[ "$attempts" -ge 60 ] && exit 1
sleep 2
done
'
kubectl get pods
Wait for MySQL and Kafka to show Running before continuing.

Initialize the schema from `database/schema.sql` on a fresh database before using the application:

### Bash

kubectl exec -i deployment/mysql -- sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" appdb' < database/schema.sql

For a database whose legacy `orders` table has `item` and `price` columns and no `order_events` table, apply the legacy upgrade before deploying the updated server. It preserves existing orders, maps `price * quantity` to `total_amount`, assigns `LEGACY-<id>` order numbers, and records the existing status as an initial audit event:

### Bash

kubectl exec -i deployment/mysql -- sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" appdb' < database/migrations/002_upgrade_legacy_orders.sql

For an existing database that already has the current order columns and an `order_events` table with the earlier foreign key, apply the event-history migration to permit retaining audit events after an order is deleted:

### Bash

kubectl exec -i deployment/mysql -- sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" appdb' < database/migrations/001_preserve_order_event_history.sql

After initializing or migrating the database, deploy the API, consumer, and dashboard:

### Bash

kubectl apply -f k8s/03-server.yaml -f k8s/04-consumer.yaml -f k8s/05-client.yaml
kubectl rollout status deployment/server
kubectl rollout status deployment/consumer
kubectl rollout status deployment/client

## Access the Application:

Port-forward the client service to your local machine:

### Bash

kubectl port-forward svc/client-service 9090:80
Open your browser and navigate to http://localhost:9090

## 🧪 Usage Instructions

Submit an Order: Use the manual submission form to create a single order.

Simulate Load: Click ⚡ Simulate Burst (5x) to push a batch of orders and watch the Kafka consumer process them asynchronously.

View Audit Trail: Click the Audit button on any order to see its lifecycle ledger and timestamped state transitions.

Test Failures: Check the "Simulate payment failure" box when creating an order to watch it route to the FAILED state.
