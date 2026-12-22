# Digital Banking System

A backend-focused digital banking platform built with **Java 17, Spring Boot, and a microservices architecture**. The system separates account management, transaction processing, fraud screening, notifications, payment processing, and API access into independent services.

The project is based on the architecture and implementation workflow demonstrated in the [Digital Banking System tutorial](https://www.youtube.com/watch?v=7Upc4iCsSh4), with particular focus on event-driven transaction processing, fraud checks, OTP verification, SAGA-style compensation, payment webhooks, and API gateway rate limiting.

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Services](#services)
- [Key Features](#key-features)
- [Transaction Workflow](#transaction-workflow)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Getting Started](#getting-started)
- [Core API Endpoints](#core-api-endpoints)
- [Example Requests](#example-requests)
- [Testing](#testing)
- [Configuration and Security Notes](#configuration-and-security-notes)
- [Learning References](#learning-references)

## Overview

Traditional banking operations require more than simply moving money between two accounts. A transfer must validate account details, update balances consistently, detect suspicious activity, communicate its status, and recover safely when a step fails.

This project models those responsibilities using independently deployable Spring Boot services. Synchronous service-to-service calls are used where an immediate response is required, while Apache Kafka carries transaction events between services. Redis supports short-lived verification data and fast fraud-check counters. MySQL stores persistent account and transaction records.

## Architecture

```mermaid
flowchart LR
    Client[Client / API Consumer] --> Gateway[API Gateway]
    Gateway --> Account[Account Service]
    Gateway --> Transaction[Transaction Service]
    Gateway --> Payment[Payment Service]

    Transaction <-->|REST / OpenFeign| Account
    Transaction -->|transaction.initiated| Kafka[(Apache Kafka)]
    Kafka --> Fraud[Fraud Detection Service]
    Fraud -->|Risk counters / OTP state| Redis[(Redis)]
    Fraud -->|Verification or clean result| Kafka
    Kafka --> Transaction
    Transaction -->|Completed / refunded events| Kafka
    Kafka --> Notification[Notification Service]
    Kafka --> Account

    Payment <-->|Payment order / webhook| Provider[External Payment Gateway]
    Account --> AccountDB[(MySQL)]
    Transaction --> TransactionDB[(MySQL)]
    Payment --> PaymentDB[(MySQL)]
```

### Architectural approach

- **Microservices:** Business capabilities are split into focused Spring Boot applications.
- **Synchronous communication:** REST APIs and OpenFeign are used for account lookups and balance operations that require an immediate result.
- **Asynchronous communication:** Kafka topics carry transaction lifecycle, fraud, verification, completion, and refund events.
- **Caching and temporary state:** Redis stores time-sensitive OTP data and fraud-detection counters; the API gateway can also use Redis-backed rate limiting.
- **Compensation:** The transaction workflow uses SAGA-style steps so a failed or rejected transfer can trigger a refund instead of leaving the sender's balance reduced.

## Services

| Service | Responsibility |
|---|---|
| **API Gateway** | Single entry point for client requests, service routing, and request rate limiting. |
| **Account Service** | Creates and retrieves bank accounts, returns balances, checks account status, and performs debit, credit, and account-block operations. |
| **Transaction Service** | Initiates transfers, persists transaction state, retrieves transaction details/history, coordinates verification, and manages completion or compensation. |
| **Fraud Detection Service** | Evaluates transactions using velocity, amount-pattern, and balance-percentage checks. |
| **Notification Service** | Consumes events and simulates alerts in application logs; connect an SMS/email provider for actual delivery. |
| **Payment Service** | Creates payment orders and processes payment-gateway webhook outcomes. |

## Key Features

- Account creation with account-holder details, account type, and an initial deposit.
- Account lookup and balance retrieval.
- Deposit/credit and debit operations used by transfer processing.
- Fund transfers between sender and receiver accounts.
- Transaction status tracking and transaction-history retrieval.
- Event-driven processing using Apache Kafka.
- Fraud checks based on transaction frequency, unusual amount patterns, and amount relative to the sender's balance.
- OTP-based verification for transactions flagged for additional review.
- Time-limited OTP storage using Redis.
- SAGA-style compensating actions to refund a sender when verification fails or expires.
- Account blocking and notification workflows for suspicious activity.
- Payment-order creation and webhook handling for successful or failed payments.
- Centralized request entry through an API Gateway with rate limiting.

## Transaction Workflow

1. A client submits a transfer request through the API Gateway.
2. The Transaction Service validates the request and asks the Account Service to debit the sender's account.
3. The transaction is stored with an in-progress status and a `transaction.initiated` event is published to Kafka.
4. The Fraud Detection Service consumes the event and evaluates configured checks, including:
   - **Velocity check:** Detects too many transactions from the same account within a configured time window.
   - **Amount-pattern check:** Flags an amount that is unusually high compared with the account's observed transaction amount.
   - **Balance-percentage check:** Flags a transfer that exceeds a configured percentage of the available balance.
5. A clean transaction proceeds to completion. The completion event allows the receiver's account to be credited and downstream services to react.
6. A suspicious transaction is marked for additional verification. An OTP is generated, stored in Redis with an expiry, and sent through the notification workflow.
7. When the OTP is verified successfully, the transaction can complete. If verification expires or fails, the compensation workflow refunds the sender. A failed verification can also trigger an account-blocking workflow.

The workflow is designed to demonstrate distributed transaction coordination. It is an educational implementation and should not be treated as a production banking ledger without additional reliability, security, audit, and regulatory controls.

## Technology Stack

| Area | Technologies |
|---|---|
| Language | Java 17 |
| Backend framework | Spring Boot, Spring Web MVC |
| Persistence | Spring Data JPA, Hibernate |
| Database | MySQL 8 |
| Inter-service communication | REST APIs, OpenFeign |
| Event streaming | Apache Kafka, ZooKeeper |
| Cache / temporary state | Redis |
| Gateway | Spring Cloud Gateway |
| Validation | Jakarta Bean Validation |
| Build | Maven |
| Containerized infrastructure | Docker, Docker Compose |
| Developer tools | IntelliJ IDEA, Postman, Git, GitHub |

## Repository Structure

```text
BANKING_SYSTEM/
├── Account-service/          # Account creation and balance operations
├── transaction-service/      # Transfer orchestration and transaction history
├── fraud-detection-service/  # Transaction risk checks
├── notification-service/     # OTP and transaction notifications
├── payment-service/           # Payment order and webhook handling
├── api-gateway/               # External API entry point and rate limiting
├── docker-compose.yml         # Redis, MySQL, Kafka, and ZooKeeper
└── README.md
```

## Prerequisites

Install the following before starting the application:

- JDK 17
- Docker Desktop with Docker Compose
- Git
- IntelliJ IDEA or another Java IDE (optional)
- Postman or an equivalent API client

Each service includes a Maven wrapper, so a separate Maven installation is optional.

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/PhoenixRushi/BANKING_SYSTEM.git
cd BANKING_SYSTEM
```

### 2. Start infrastructure dependencies

From the repository root, start the infrastructure defined in `docker-compose.yml`:

```bash
docker compose up -d
```

The Compose file provisions:

- MySQL on port `3306`
- Redis on port `6379`
- Kafka on port `9092`
- ZooKeeper on its internal coordination port

Check container status:

```bash
docker compose ps
```

### 3. Configure the services

Review each service's `src/main/resources/application.yml` or `application.properties` file. Ensure the database, Kafka, Redis, service URLs, and service ports match your local environment. The sample Compose configuration starts local infrastructure only. Spring Boot services run on the host by default and use `localhost` for MySQL, Redis, and Kafka. Override `*_DB_URL`, `DB_USERNAME`, `DB_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`, `REDIS_HOST`, and service URL environment variables when running services in containers or another environment. Set `INTERNAL_API_KEY` to the same long random secret in both Account Service and Transaction Service. Set `RAZORPAY_KEY_ID`, `RAZORPAY_KEY_SECRET`, and `RAZORPAY_WEBHOOK_SECRET` outside source control.

### 4. Run the microservices

Open a separate terminal for each service and run its Maven wrapper from that service's directory.

**Linux / macOS**

```bash
cd Account-service
./mvnw spring-boot:run
```

```bash
cd transaction-service
./mvnw spring-boot:run
```

```bash
cd fraud-detection-service
./mvnw spring-boot:run
```

```bash
cd notification-service
./mvnw spring-boot:run
```

```bash
cd payment-service
./mvnw spring-boot:run
```

```bash
cd api-gateway
./mvnw spring-boot:run
```

On Windows, use `mvnw.cmd spring-boot:run` instead of `./mvnw spring-boot:run`.

> Start infrastructure first. Set the same `INTERNAL_API_KEY` in the Account Service and Transaction Service environments before starting them. For PowerShell, run `$env:INTERNAL_API_KEY="your-long-random-secret"` in each service terminal. Confirm service ports and routes before sending requests through the API Gateway.

### 5. Stop the infrastructure

```bash
docker compose down
```

To also remove the persisted MySQL volume used by the local development setup:

```bash
docker compose down -v
```

This removes local database data. Do not run the volume-removal command when you need to preserve test data.

## Core API Endpoints

The following paths are exposed by the account and transaction controllers. Use the relevant service base URL or the matching route configured in the API Gateway.

### Account Service

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/accounts` | Create an account |
| `GET` | `/api/v1/accounts/{accountNumber}` | Retrieve account details |
| `GET` | `/api/v1/accounts/{accountNumber}/balance` | Retrieve account balance |
| `PUT` | `/api/v1/accounts/{accountNumber}/block` | Internal account block operation; requires `X-Internal-API-Key` |
| `PUT` | `/api/v1/accounts/{accountNumber}/deduct?amount={amount}&operationId={id}` | Internal debit; requires `X-Internal-API-Key` and an idempotency operation ID |
| `PUT` | `/api/v1/accounts/{accountNumber}/credit?amount={amount}&operationId={id}` | Internal credit; requires `X-Internal-API-Key` and an idempotency operation ID |

### Transaction Service

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/transactions` | Initiate a transfer |
| `GET` | `/api/v1/transactions/{transactionId}` | Retrieve transaction details |
| `GET` | `/api/v1/transactions/account/{accountNumber}` | Retrieve transaction history for an account |
| `POST` | `/api/v1/transactions/{transactionId}/verify?otp={otp}` | Verify a transaction OTP |

Payment and gateway routes depend on the corresponding service and gateway configuration.

## Example Requests

### Create an account

```http
POST /api/v1/accounts
Content-Type: application/json
```

```json
{
  "accountHolderName": "Aarav Sharma",
  "email": "aarav@example.com",
  "phone": "9876543210",
  "accountType": "SAVING",
  "initialDeposit": 10000.00
}
```

Supported account types in the account service include `SAVING`, `CURRENT`, and `FIXED_DEPOSIT`.

### Initiate a transfer

```http
POST /api/v1/transactions
Content-Type: application/json
```

```json
{
  "senderAccountNumber": "100000000001",
  "receiverAccountNumber": "100000000002",
  "amount": 1500.00,
  "description": "Monthly transfer"
}
```

The transfer response includes a transaction identifier and its current status. A transaction flagged for verification must complete the OTP verification step before it can be finalized.

## Testing

Use Postman to test the account and transaction APIs. A useful end-to-end test sequence is:

1. Create two accounts with valid initial deposits.
2. Retrieve both accounts and record their account numbers.
3. Submit a transfer from the first account to the second account.
4. Retrieve the transaction and verify its status.
5. Test a normal transaction and a transaction that triggers the configured fraud checks.
6. For a flagged transfer, verify the OTP before expiry.
7. Test expired or incorrect verification and confirm that the compensation workflow restores the sender's balance.
8. Review service logs and Kafka event handling while the workflow runs.

## Configuration and Security Notes

- Keep database passwords, mail credentials, payment-gateway keys, and other secrets outside source control. Use environment variables or a secret manager.
- The values in the local Docker Compose file are development defaults only; do not reuse them in production.
- Use HTTPS and user authentication/authorization before exposing the application publicly. The account debit, credit, and block endpoints require a shared `INTERNAL_API_KEY` header sent by the Transaction Service; this protects internal mutations but does not replace user authentication.
- Balance changes now record unique operation IDs in an account ledger and use pessimistic row locks. Keep the operation IDs stable across retries.
- Razorpay webhook requests must include a valid `X-Razorpay-Signature`; configure the webhook secret with `RAZORPAY_WEBHOOK_SECRET`.
- The notification service currently simulates delivery by logging messages. It does not send real SMS or email.
- User authentication/JWT authorization and role-based access control are not implemented yet. Do not expose account, transaction, or payment APIs publicly until these controls are added. Configure a strong `INTERNAL_API_KEY` in both services; a blank key intentionally makes internal mutation requests unavailable.
- This demo does not implement a transactional outbox or a fully production-grade distributed saga. Add outbox/reconciliation, retries, monitoring, and integration tests before real-money use.
- Add structured audit logs, monitoring, distributed tracing, integration tests, and failure-recovery tests for a production-oriented deployment.
- This project is a learning/demo system. It does not connect to real bank accounts or authorize real-money transfers.

## Learning References

- [Digital Banking System — Spring Boot, Kafka, Redis, SAGA, payment service, and API gateway tutorial](https://www.youtube.com/watch?v=7Upc4iCsSh4)
- [Project source code](https://github.com/PhoenixRushi/BANKING_SYSTEM)
