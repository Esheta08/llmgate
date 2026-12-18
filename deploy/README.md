# Deploying to AWS

One ARM server (`t4g.medium`) running everything in Docker, created by a CloudFormation template.

```
internet ─▶ Caddy (HTTPS, ports 80/443) ─▶ gateway ─▶ Groq / Gemini
              only /v1/* and /actuator/health    ├─▶ Redis, Postgres
                                                 └─▶ Ollama (embeddings only)
Session Manager tunnel ─▶ /admin, Grafana (they listen on the server's loopback address only)
```

There is no SSH and no chat model on the server: `llama3.2:1b` is too slow on a small CPU, so the default model here is `auto`. **Cost** in Mumbai: roughly $16 a month for the server, plus disk, a public IPv4 address and traffic. Check the AWS calculator, and set a billing alarm first.

## Steps

1. Push this repository to GitHub as a **public** repository (the server clones it without a login). `.env` is ignored by git; never add it.
2. In AWS Systems Manager → Parameter Store, in the region you will use, create two parameters of type **SecureString**: `/llmgate/groq-api-key` and `/llmgate/gemini-api-key`.
3. In CloudFormation → Create stack, upload `deploy/aws.yaml`, enter the repository URL, and confirm that it may create an IAM role.
4. After about 10 minutes, open `https://<the Url output's host>/actuator/health`. Without a domain of your own the address is a free `<ip>.sslip.io` name; the certificate is automatic either way.

If it isn't up, connect with Session Manager and read `/var/log/cloud-init-output.log`.

## Using it

Connect to the server (EC2 → the instance → Connect → Session Manager) and create an API key. Give it a budget:

```bash
sudo bash -c 'source /opt/llmgate/deploy/.env; curl -s localhost:8080/admin/keys -H "Authorization: Bearer $LLMGATE_ADMIN_KEY" -H "Content-Type: application/json" -d "{\"name\":\"demo\",\"rpm\":20,\"monthlyBudgetUsd\":1}"'
```

Grafana, from your own computer (needs the AWS CLI and its Session Manager plugin), then open http://localhost:3000. The user is `admin`; the password is `GRAFANA_PASSWORD` in `/opt/llmgate/deploy/.env`.

```bash
aws ssm start-session --target <InstanceId> --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["3000"],"localPortNumber":["3000"]}'
```

Update to the latest code (also picks up changed provider keys):

```bash
sudo bash -c 'cd /opt/llmgate && git pull && ./deploy/setup.sh'
```

Deleting the CloudFormation stack removes the server **and its data**, and stops the charges. There are no automatic backups.
