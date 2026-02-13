# Server

Spring Boot WebSocket server implementation.

## Endpoints

- WebSocket: `/chat/{roomId}`
- Health: `GET /health`

## Run Locally

```bash
cd server
mvn spring-boot:run
```

Server starts on `http://localhost:8080`.

## Build

```bash
cd server
mvn -DskipTests package
```

## Deploy to EC2 (Jar)

From local machine:

```bash
cd server
mvn -DskipTests package
scp -i ../chat.pem -o IdentitiesOnly=yes target/chatflow-chat-server-0.0.1-SNAPSHOT.jar ec2-user@<EC2_PUBLIC_IP>:~/chatflow.jar
```

On EC2:

```bash
java -jar ~/chatflow.jar
```

Run in background:

```bash
nohup java -jar ~/chatflow.jar > ~/chatflow.log 2>&1 &
```

## Verify

```bash
curl -i http://localhost:8080/health
```

External check:

```bash
curl -i http://<EC2_PUBLIC_IP>:8080/health
```
