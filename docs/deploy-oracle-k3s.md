# Run the application on Oracle Cloud Always Free with k3s

This guide deploys the complete application—MySQL, Kafka, the API, consumer, and dashboard—to one Oracle Cloud Arm VM. It follows the existing numbered Kubernetes manifests without changing them and publishes the dashboard over HTTPS with Tailscale Funnel, so you do not need to own a domain.

```mermaid
graph LR
  Browser[Browser] -->|HTTPS ts.net| Funnel[Tailscale Funnel]
  Funnel -->|tailscaled on VM| Client[client-service nginx]
  Client -->|/api| Server[server-service]
  Server --> MySQL[(MySQL TLS)]
  Server --> Kafka[Kafka SASL]
  Kafka --> Consumer[consumer]
  Consumer --> MySQL
  subgraph VM[Oracle A1 VM - k3s]
    Client
    Server
    MySQL
    Kafka
    Consumer
  end
```

## Before you begin

- Create an Oracle Cloud account and a Tailscale account. Oracle may ask for a payment card to verify your account; keep the VM and storage within the Always Free allowances to avoid charges.
- Create the VM in your tenancy's home region; Always Free compute is available there.
- The Always Free Ampere A1 allowance is up to **2 OCPUs and 12 GB of memory** in total. Arm capacity can be unavailable in your selected availability domain, so instance creation may need to be retried later or in another availability domain.
- Oracle can reclaim Always Free compute instances it considers idle. The idle-reclamation criteria are documented by Oracle; upgrading the tenancy to Pay As You Go prevents idle-instance reclamation, but does not make non-free resources free.
- Have an SSH key pair ready. Upload only the public key to Oracle Cloud; keep the private key on your Mac.
- The Tailscale Funnel URL will be public. The API token is the only protection for order data, so keep it private and use HTTPS as this guide does. Funnel is beta and its bandwidth limits are unpublished.

If you need to create an SSH key, run this on your **Mac** (skip it if you already have a key pair you want to use):

```bash
mkdir -p "$HOME/.ssh"
chmod 700 "$HOME/.ssh"
if [ -e "$HOME/.ssh/oracle-k3s" ] || [ -e "$HOME/.ssh/oracle-k3s.pub" ]; then
  printf 'The oracle-k3s key path already exists; use that pair or choose another filename.\n'
else
  ssh-keygen -t ed25519 -C "oracle-k3s" -f "$HOME/.ssh/oracle-k3s"
fi
```

## 1. Create the VM in the Oracle Cloud console

1. In the Oracle Cloud console, open **Compute → Instances → Create instance** and choose a name such as `order-platform`.
2. Under **Image and shape**, select **Ubuntu 24.04** for the **aarch64/Arm** architecture. Change the shape to **VM.Standard.A1.Flex**, then set **2 OCPUs** and **12 GB** of memory. Confirm the shape is marked Always Free eligible before creating it.
3. Under **Networking**, create or select a VCN with a **public subnet**, assign a public IPv4 address, and ensure the subnet has an Internet Gateway route. Keep the subnet security list limited to SSH ingress (TCP port 22); no inbound application ports are needed for Funnel.
4. Under **SSH keys**, upload the public key you chose above (for example, `~/.ssh/oracle-k3s.pub`). Never upload or share the private key.
5. Set the boot volume to **100–200 GB**, while keeping your account's total block-volume allocation within the Always Free quota. Review the cost estimate and Always Free eligibility, then create the instance.
6. Wait until the instance is **Running**, and copy its public IP address. If Oracle reports **Out of host capacity**, try another availability domain if available or retry later; do not switch to a paid shape just to get past the error.

Connect from your **Mac**, replacing `PUBLIC_IP` with the public IP for your instance and changing the private-key path if you chose a different key:

```bash
ssh -i ~/.ssh/oracle-k3s ubuntu@PUBLIC_IP
```

The commands in the rest of the guide run in this SSH session on the **VM**, unless a step explicitly says otherwise.

## 2. Prepare the Ubuntu host

Update Ubuntu and install the package that saves firewall rules across reboots. Run on the **VM**:

```bash
sudo apt-get update
sudo DEBIAN_FRONTEND=noninteractive apt-get upgrade -y
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y iptables-persistent
```

If the upgrade requires a reboot, reboot now on the **VM**, wait about a minute, and reconnect with the same `ssh` command:

```bash
if [ -f /var/run/reboot-required ]; then
  sudo reboot
fi
```

Oracle's Ubuntu image has a final `REJECT` rule in both the `INPUT` and `FORWARD` chains. Rules appended after it never match, so k3s pods could not reach the Kubernetes API, CoreDNS, or each other. Inspect both chains first on the **VM**:

```bash
sudo iptables -L INPUT -n --line-numbers
sudo iptables -L FORWARD -n --line-numbers
```

Insert accepts for k3s's default pod (`10.42.0.0/16`) and service (`10.43.0.0/16`) CIDRs immediately before the first `REJECT` in each chain. These rules only allow traffic inside the cluster; they do not open any port to the internet, and SSH remains the only inbound port. The block skips rules that already exist, so it is safe to run again. Run on the **VM**:

```bash
allow_before_reject() {
  chain="$1"
  shift
  if sudo iptables -C "$chain" "$@" -j ACCEPT 2>/dev/null; then
    return 0
  fi
  reject_line="$(sudo iptables -L "$chain" -n --line-numbers | awk '$2 == "REJECT" { print $1; exit }')"
  if [ -n "$reject_line" ]; then
    sudo iptables -I "$chain" "$reject_line" "$@" -j ACCEPT
  else
    printf 'No %s REJECT rule found; no insertion needed for %s.\n' "$chain" "$*"
  fi
}
allow_before_reject INPUT -s 10.42.0.0/16
allow_before_reject INPUT -s 10.43.0.0/16
allow_before_reject FORWARD -s 10.42.0.0/16
allow_before_reject FORWARD -d 10.42.0.0/16
sudo iptables -L INPUT -n --line-numbers
sudo iptables -L FORWARD -n --line-numbers
```

Each new `ACCEPT` rule must be listed above the `REJECT` rule in its chain. Save the rules now, **before** installing Docker and k3s, so the saved file contains only Oracle's rules and these accepts, not rules that Docker and k3s create at runtime. Run on the **VM**:

```bash
sudo netfilter-persistent save
```

Do not enable UFW on this image; follow Oracle's host-firewall guidance instead. The CIDRs above are k3s defaults. If you later configure different cluster or service CIDRs, adjust these rules to match.

Now install the tools used by the remaining steps. Ubuntu's `docker.io` package supplies Docker Engine; using `sudo docker` below avoids adding the login user to Docker's root-equivalent group. Run on the **VM**:

```bash
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y ca-certificates curl docker.io git openssl
sudo systemctl enable --now docker
sudo docker version
```

The output should include both a Client and a Server section, with `arm64` as the architecture.

## 3. Install k3s and check the node

Install a single-node k3s server on the **VM**. Traefik and ServiceLB are disabled because this guide publishes the `client-service` with Tailscale Funnel instead. CoreDNS, local-path storage, and the network-policy controller remain enabled.

```bash
curl -sfL https://get.k3s.io | sudo sh -s - --disable traefik --disable servicelb
mkdir -p "$HOME/.kube"
sudo install -o "$USER" -g "$(id -gn)" -m 600 /etc/rancher/k3s/k3s.yaml "$HOME/.kube/config"
kubectl get nodes
```

The node should show `Ready`. This kubeconfig is for use on the VM and points to its local k3s API; do not expose the Kubernetes API port publicly.

Confirm that the system pods are running and that pods can resolve cluster DNS, which proves the firewall rules from section 2 work. Run on the **VM**:

```bash
kubectl -n kube-system rollout status deployment/coredns --timeout=180s
kubectl -n kube-system get pods
kubectl run dnstest --rm -i --restart=Never --image=busybox:1.36 -- nslookup kubernetes.default
```

The `coredns` and `local-path-provisioner` pods should be `Running`, and the DNS test should print an address beginning with `10.43.`. If it times out, see the first troubleshooting entry in section 10 before continuing.

### References for this step

- [Oracle Always Free resources](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm), [Ubuntu 24.04 image catalog](https://docs.oracle.com/iaas/images/ubuntu-2404/index.htm), and [Oracle's Ubuntu network traffic guidance](https://blogs.oracle.com/developers/enabling-network-traffic-to-ubuntu-images-in-oracle-cloud-infrastructure)
- [K3s quick-start guide](https://docs.k3s.io/quick-start) and [K3s networking services](https://docs.k3s.io/networking/networking-services)

## 4. Clone the repository and build the images

Clone the project on the **VM**:

```bash
git clone https://github.com/lisagorewitdecker/Enterprise-Event-Driven-CRUD-Architecture.git
cd Enterprise-Event-Driven-CRUD-Architecture
```

Build the exact tags referenced by the unchanged manifests. Run on the **VM**:

```bash
sudo docker build -t my-app/server:v14 ./server
sudo docker build -t my-app/consumer:v15 ./consumer
sudo docker build -t client:latest ./client
```

Import each image into k3s's containerd. This avoids a registry and keeps the manifest image references unchanged. Run on the **VM**:

```bash
set -o pipefail
sudo docker save my-app/server:v14 | sudo k3s ctr images import -
sudo docker save my-app/consumer:v15 | sudo k3s ctr images import -
sudo docker save client:latest | sudo k3s ctr images import -
sudo k3s ctr images ls | grep -E 'my-app/server:v14|my-app/consumer:v15|client:latest'
```

## 5. Create the Kubernetes secrets

Create the database and Kafka credentials on the **VM**. The generated values are passed directly to Kubernetes and are not printed. For a fresh VM, use this command as written. If you are reusing an existing MySQL volume, set `mysql_password` to that database's current root password; changing the Kubernetes secret does not rotate MySQL's password.

```bash
mysql_password="$(openssl rand -base64 32)"
kafka_password="$(openssl rand -base64 32)"
kubectl create secret generic app-secrets \
  --from-literal=mysql-root-password="$mysql_password" \
  --from-literal=kafka-username="Kafka" \
  --from-literal=kafka-password="$kafka_password" \
  --from-literal=kafka-jaas-config="org.apache.kafka.common.security.plain.PlainLoginModule required username=\"Kafka\" password=\"${kafka_password}\" user_Kafka=\"${kafka_password}\";"
unset mysql_password kafka_password
```

Create the API token secret on the **VM**. The token is not echoed; retrieve it only when you are ready to connect the dashboard (step 9).

```bash
API_TOKEN="$(openssl rand -hex 32)"
kubectl create secret generic app-api-token \
  --from-literal=api-token="$API_TOKEN"
unset API_TOKEN
```

MySQL requires TLS. Generate the CA, server certificate, and key in a temporary directory on the **VM**, create the `mysql-tls` secret, and remove the temporary files even if a command fails:

```bash
(
  set -eu
  tls_dir="$(mktemp -d)"
  trap 'rm -rf "$tls_dir"' EXIT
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
)
```

The generated TLS files are removed when the subshell exits. Do not copy them into the repository. These certificate names match the `default` namespace used by the manifests. For existing database migrations or certificate rotation, follow the authoritative commands in the [README deployment section](../README.md#deployment).

## 6. Deploy the application

Apply MySQL and Kafka first on the **VM**, then wait for their deployments:

```bash
kubectl apply -f k8s/01-mysql.yaml -f k8s/02-kafka.yaml
kubectl rollout status deployment/mysql --timeout=300s
kubectl rollout status deployment/kafka --timeout=300s
```

Wait for MySQL to accept a TCP connection before initializing the schema. Run this readiness loop on the **VM**:

```bash
kubectl exec deployment/mysql -- sh -c '
attempts=0
until mysql --protocol=TCP -h127.0.0.1 -uroot -p"$MYSQL_ROOT_PASSWORD" appdb -e "SELECT 1"; do
  attempts=$((attempts + 1))
  [ "$attempts" -ge 60 ] && exit 1
  sleep 2
done
'
```

Initialize a fresh database from the checked-in schema on the **VM**:

```bash
kubectl exec -i deployment/mysql -- sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" appdb' < database/schema.sql
```

Now apply the API, consumer, and dashboard manifests on the **VM** and wait for each deployment:

```bash
kubectl apply -f k8s/03-server.yaml -f k8s/04-consumer.yaml -f k8s/05-client.yaml
kubectl rollout status deployment/server --timeout=300s
kubectl rollout status deployment/consumer --timeout=300s
kubectl rollout status deployment/client --timeout=300s
kubectl get deployments
kubectl get pods
```

Check that the server connected to Kafka and the consumer connected to both dependencies. Run on the **VM**:

```bash
kubectl logs deployment/server --tail=100
kubectl logs deployment/consumer --tail=100
```

The server log should include `Kafka Producer connected.` and the consumer should include `MySQL connected successfully.` and show that it joined `order-processing-group`. Do not continue to public access until all five deployments are ready and those connections are established.

## 7. Publish the dashboard with Tailscale Funnel

Install Tailscale on the **VM** and connect it to your tailnet:

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up
```

The VM prints an authentication URL. Open it in a browser on your **Mac** and sign in to the Tailscale account you prepared. Check that the VM appears in the Tailscale admin console. Choose a non-sensitive machine name because HTTPS certificate names are recorded in the public Certificate Transparency log.

In the Tailscale admin console:

1. Open **DNS**, enable **MagicDNS**, then enable **HTTPS Certificates** and accept the notice that machine and tailnet DNS names are public.
2. Open **Access controls**, expand the **Funnel** section, and choose **Add Funnel to policy**. This adds the `funnel` node attribute required by Funnel. If the CLI prompts to enable these settings, approve the prompt instead.

The current Tailscale CLI supports HTTP proxy targets at `127.0.0.1`, not a k3s ClusterIP. Run a systemd-managed port-forward on the **VM** so it stays available across disconnects and restarts:

```bash
sudo tee /etc/systemd/system/client-service-port-forward.service >/dev/null <<'EOF'
[Unit]
Description=Forward the k3s client-service to localhost for Tailscale Funnel
Requires=k3s.service
After=network-online.target k3s.service
Wants=network-online.target

[Service]
Type=simple
User=ubuntu
Environment=KUBECONFIG=/home/ubuntu/.kube/config
ExecStart=/usr/local/bin/kubectl port-forward --address 127.0.0.1 svc/client-service 9090:80
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now client-service-port-forward.service
sudo systemctl status client-service-port-forward.service --no-pager
curl -fsS http://127.0.0.1:9090/api/healthz
```

When the local health check works, publish it through Funnel on the **VM**:

```bash
sudo tailscale funnel --bg http://127.0.0.1:9090
sudo tailscale funnel status
```

Use the **Available on the internet** URL shown by the status command. It has the form `https://<vm>.<tailnet>.ts.net`. DNS publication can take several minutes. Only `client-service` is exposed; its Nginx configuration proxies `/api/` to the internal `server-service`.

## 8. Open the dashboard and connect

Open the Funnel URL from step 7 in a browser on your **Mac**. To get the token, run this on the **VM** and paste the printed value into the dashboard's API token box. The command reveals the token only when you explicitly request it:

```bash
kubectl get secret app-api-token -o jsonpath='{.data.api-token}' | base64 --decode
printf '\n'
```

Click **Connect**. The dashboard keeps the token in memory only, so paste it again after refreshing the page.

### Final verification checklist

- [ ] `deployment/mysql`, `deployment/kafka`, `deployment/server`, `deployment/consumer`, and `deployment/client` each report `1/1` ready:

  ```bash
  kubectl get deployments
  ```

  Run on the **VM**.
- [ ] The Funnel URL responds with `{"status":"UP","kafka":true}` at `/api/healthz`. Run on the **VM**, replacing the example URL with the one from `tailscale funnel status`:

  ```bash
  curl -fsS https://order-platform.example-tailnet.ts.net/api/healthz
  ```

- [ ] The dashboard shows **Connected** and loads order data after you enter the API token.

The Funnel URL is publicly reachable; only the API token protects order data. Do not share the token in screenshots, logs, or messages.

## 9. Operate the deployment

### Update after a code change

For each application release, update the image tags in the merged PR's `k8s/03-server.yaml`, `k8s/04-consumer.yaml`, and `k8s/05-client.yaml` to new, unique tags. On the **VM**, pull the merged changes and build the exact tags now written in those manifests. The values below are examples; replace them if the merged manifests use different tags:

```bash
cd "$HOME/Enterprise-Event-Driven-CRUD-Architecture"
git pull --ff-only
SERVER_IMAGE="my-app/server:v15"
CONSUMER_IMAGE="my-app/consumer:v16"
CLIENT_IMAGE="client:v1"
sudo docker build -t "$SERVER_IMAGE" ./server
sudo docker build -t "$CONSUMER_IMAGE" ./consumer
sudo docker build -t "$CLIENT_IMAGE" ./client
sudo docker save "$SERVER_IMAGE" | sudo k3s ctr images import -
sudo docker save "$CONSUMER_IMAGE" | sudo k3s ctr images import -
sudo docker save "$CLIENT_IMAGE" | sudo k3s ctr images import -
kubectl apply -f k8s/03-server.yaml -f k8s/04-consumer.yaml -f k8s/05-client.yaml
kubectl rollout status deployment/server --timeout=300s
kubectl rollout status deployment/consumer --timeout=300s
kubectl rollout status deployment/client --timeout=300s
```

Do not reuse `client:latest` or another existing tag with `imagePullPolicy: IfNotPresent`; Kubernetes may keep using the already imported image. Keep the manifest tags and the image tags you build/import identical. Leave MySQL, Kafka, secrets, and their PVCs in place during an application update.

### Restart after a VM or dependency restart

k3s and the enabled systemd port-forward service start at boot, and the Funnel was created with `--bg` so its configuration persists. If you need to restart the stack manually, restart MySQL and Kafka first, wait for their deployments, and then restart the application deployments on the **VM**:

```bash
kubectl rollout restart deployment/mysql deployment/kafka
kubectl rollout status deployment/mysql --timeout=300s
kubectl rollout status deployment/kafka --timeout=300s
kubectl rollout restart deployment/server deployment/consumer deployment/client
kubectl rollout status deployment/server --timeout=300s
kubectl rollout status deployment/consumer --timeout=300s
kubectl rollout status deployment/client --timeout=300s
```

Use the application for real workloads, but do not assume that occasional requests guarantee the VM will be retained. Oracle's [idle-instance policy](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm) describes its 7-day CPU, network, and (for A1) memory thresholds for reclaiming idle Always Free instances. Upgrading to Pay As You Go prevents this idle-instance reclamation; resources within Always Free limits remain free, but anything beyond those limits can be billed.

To stop public access on the **VM**, turn Funnel off and stop the local proxy:

```bash
sudo tailscale funnel --bg http://127.0.0.1:9090 off
sudo systemctl disable --now client-service-port-forward.service
```

### Optional database backup

Create a restricted backup file on the **VM**:

```bash
umask 077
kubectl exec deployment/mysql -- sh -c 'mysqldump --single-transaction -uroot -p"$MYSQL_ROOT_PASSWORD" appdb' > "$HOME/appdb-backup.sql"
chmod 600 "$HOME/appdb-backup.sql"
```

Copy it to your **Mac** (replace `PUBLIC_IP` with the VM's public IP and change the private-key path if needed):

```bash
scp -i ~/.ssh/oracle-k3s ubuntu@PUBLIC_IP:~/appdb-backup.sql ~/appdb-backup-from-oracle.sql
```

Store the backup somewhere secure and verify the copied file before removing the VM copy. Do not put database backups in the repository.

## 10. Troubleshooting

Run the commands in this section on the **VM** unless a row explicitly says otherwise.

| Symptom | Checks and recovery |
| --- | --- |
| Pods cannot reach the Kubernetes API, DNS, or each other (for example, the section 3 DNS test times out) | Inspect `sudo iptables -L INPUT -n --line-numbers` and `sudo iptables -L FORWARD -n --line-numbers`. The `10.42.0.0/16` and `10.43.0.0/16` accepts must be above the first `REJECT` in each chain; if any are missing, run the section 2 firewall block again. Once Docker and k3s are installed, do not run `sudo netfilter-persistent save`, because it would also save their runtime rules. To keep the fix after a reboot, instead add the missing rules (for example, `-A FORWARD -d 10.42.0.0/16 -j ACCEPT`) to `/etc/iptables/rules.v4` above the matching `REJECT` line. Check CoreDNS with `kubectl -n kube-system get pods` and inspect workload pod events with `kubectl describe pods`. |
| `ImagePullBackOff` | Compare the image shown by `kubectl describe pods` with the manifest tag. Confirm that exact tag appears in `sudo k3s ctr images ls`; rebuild and import it if missing. |
| A PVC remains `Pending` | Check `kubectl get pvc` and `kubectl -n kube-system get pods` for the `local-path-provisioner`. k3s installs local-path storage by default; do not delete a bound PVC to fix an unrelated image or readiness problem. |
| Kafka SASL login errors | Verify `app-secrets` contains `kafka-username`, `kafka-password`, and `kafka-jaas-config`, and that the Kafka JAAS password matches `kafka-password`. Check `kubectl logs deployment/kafka` and `kubectl logs deployment/server` / `deployment/consumer`. |
| MySQL reports `ERROR 3159` or a TLS connection error | Confirm `mysql-tls` has `ca.pem`, `server-cert.pem`, and `server-key.pem` with `kubectl describe secret mysql-tls`. Confirm the server and consumer mount `ca.pem` and that the MySQL service name is `mysql-service`. Keep secure transport enabled; do not bypass certificate verification. |
| Funnel URL is unreachable | Check `sudo tailscale status` and `sudo tailscale funnel status`; verify MagicDNS, HTTPS certificates, and the Funnel node attribute in the admin console. Check `sudo systemctl status client-service-port-forward.service --no-pager` and `curl -fsS http://127.0.0.1:9090/`. |
| `/api` returns 502 | The client Nginx proxy is reachable but the API is not ready. Check `kubectl get pods`, `kubectl logs deployment/server`, and `kubectl logs deployment/consumer`; confirm MySQL schema setup, Kafka SASL credentials, and server readiness before restarting the app deployments. |

### References

- [Tailscale Funnel requirements and setup](https://tailscale.com/kb/1223/funnel)
- [Tailscale Funnel CLI target syntax and `--bg`](https://tailscale.com/kb/1311/funnel-cli)
- [Install Tailscale on Linux](https://tailscale.com/kb/1031/install-linux)