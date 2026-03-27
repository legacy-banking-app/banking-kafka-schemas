# banking-kafka-schemas

Contract layer between the legacy COBOL banking system and the modern Apache Kafka event streaming platform. This repository defines the canonical Avro schemas and JSON Schemas that govern all messages flowing between the mainframe batch/CICS world and the Java/microservices tier.

## Purpose

The legacy banking application processes account transactions and loan applications inside COBOL programs running on the mainframe. The `banking-java-gateway` service bridges these two worlds by translating COBOL copybook structures into strongly-typed Avro records published to Kafka topics. This repository is the **single source of truth** for those message contracts.

## Repository Structure

```
banking-kafka-schemas/
├── avro/                              # Avro schemas (Kafka serialization)
│   ├── AccountTransactionEvent.avsc
│   ├── BalanceInquiryRequest.avsc
│   ├── BalanceInquiryResponse.avsc
│   ├── LoanApplicationEvent.avsc
│   └── LoanCalculationResult.avsc
├── json-schema/                       # JSON Schemas (REST API validation)
│   ├── account-transaction.json
│   └── loan-application.json
├── topics.yaml                        # Kafka topic definitions
└── README.md
```

## Kafka Topics

| Topic | Schema | Partitions | Retention |
|---|---|---|---|
| `account.transactions` | AccountTransactionEvent | 6 | 7 days |
| `account.balance.requests` | BalanceInquiryRequest | 3 | 5 minutes |
| `account.balance.responses` | BalanceInquiryResponse | 3 | 5 minutes |
| `loan.applications` | LoanApplicationEvent | 6 | 30 days |
| `loan.calculations` | LoanCalculationResult | 3 | 30 days |

## COBOL-to-Avro Field Mapping

### AccountTransactionEvent — source: `TRANSACTION.CPY`, `ACCOUNT.CPY`

| Avro Field | Type | COBOL Field | PIC Clause | Copybook |
|---|---|---|---|---|
| `transactionId` | string | TRANSACTION-ID | PIC 9(12) | TRANSACTION.CPY |
| `accountNumber` | string | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `transactionType` | enum (DEPOSIT, WITHDRAWAL, TRANSFER) | TRANSACTION-TYPE | 88-level (DEP/WDR/TRF) | TRANSACTION.CPY |
| `amount` | decimal (precision 13, scale 2) | TRANSACTION-AMOUNT | PIC S9(9)V99 | TRANSACTION.CPY |
| `currency` | string (default USD) | — | — | — |
| `timestampEpochMs` | timestamp-millis | — | — | — |
| `status` | enum (PENDING, COMPLETED, REJECTED) | TRANSACTION-STATUS | 88-level (P/C/R) | TRANSACTION.CPY |
| `sourceSystem` | string (default COBOL-ACCTPROC) | — | — | — |

### LoanApplicationEvent — source: `LOAN.CPY`

| Avro Field | Type | COBOL Field | PIC Clause | Copybook |
|---|---|---|---|---|
| `loanId` | string | LOAN-ID | PIC 9(12) | LOAN.CPY |
| `accountNumber` | string | LOAN-ACCOUNT-NUMBER | PIC 9(10) | LOAN.CPY |
| `loanType` | enum (PERSONAL, MORTGAGE, AUTO) | LOAN-TYPE | 88-level (PERS/MORT/AUTO) | LOAN.CPY |
| `principalAmount` | decimal (precision 13, scale 2) | PRINCIPAL-AMOUNT | PIC S9(11)V99 | LOAN.CPY |
| `interestRate` | double | INTEREST-RATE | PIC 9(3)V99 | LOAN.CPY |
| `termMonths` | int | LOAN-TERM-MONTHS | PIC 9(4) | LOAN.CPY |
| `applicationDate` | date | APPLICATION-DATE | — | LOAN.CPY |
| `status` | string | — | — | — |
| `sourceSystem` | string (default COBOL-LOANPROC) | — | — | — |

### BalanceInquiryRequest — source: `ACCOUNT.CPY`, `INQUIRY.CPY`

| Avro Field | Type | COBOL Field | PIC Clause | Copybook |
|---|---|---|---|---|
| `requestId` | string | INQUIRY-ID | PIC X(36) | INQUIRY.CPY |
| `accountNumber` | string | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `requestTimestampMs` | timestamp-millis | INQUIRY-TIMESTAMP | PIC 9(18) | INQUIRY.CPY |

### BalanceInquiryResponse — source: `ACCOUNT.CPY`

| Avro Field | Type | COBOL Field | PIC Clause | Copybook |
|---|---|---|---|---|
| `requestId` | string | INQUIRY-ID | PIC X(36) | INQUIRY.CPY |
| `accountNumber` | string | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `balance` | decimal (precision 13, scale 2) | ACCOUNT-BALANCE | PIC S9(11)V99 | ACCOUNT.CPY |
| `currency` | string (default USD) | CURRENCY-CODE | PIC X(3) | ACCOUNT.CPY |
| `accountStatus` | string | ACCOUNT-STATUS | PIC X(10) | ACCOUNT.CPY |
| `responseTimestampMs` | timestamp-millis | RESPONSE-TIMESTAMP | PIC 9(18) | ACCOUNT.CPY |

### LoanCalculationResult — source: `LOAN.CPY`

| Avro Field | Type | COBOL Field | PIC Clause | Copybook |
|---|---|---|---|---|
| `loanId` | string | LOAN-ID | PIC 9(12) | LOAN.CPY |
| `monthlyPayment` | decimal (precision 13, scale 2) | MONTHLY-PAYMENT | PIC S9(11)V99 | LOAN.CPY |
| `totalInterest` | decimal (precision 13, scale 2) | TOTAL-INTEREST | PIC S9(11)V99 | LOAN.CPY |
| `effectiveApr` | double | EFFECTIVE-APR | PIC 9(3)V99 | LOAN.CPY |
| `calculationTimestampMs` | timestamp-millis | CALC-TIMESTAMP | PIC 9(18) | LOAN.CPY |

## COBOL-to-Avro field mapping

Complete mapping of all Avro schema fields to their COBOL source fields:

| Avro field | COBOL field | PIC clause | Source copybook |
|---|---|---|---|
| `transactionId` | TRANSACTION-ID | PIC 9(12) | TRANSACTION.CPY |
| `accountNumber` (AccountTransactionEvent) | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `transactionType` | TRANSACTION-TYPE | 88-level (DEP/WDR/TRF) | TRANSACTION.CPY |
| `amount` | TRANSACTION-AMOUNT | PIC S9(9)V99 | TRANSACTION.CPY |
| `status` (AccountTransactionEvent) | TRANSACTION-STATUS | 88-level (P/C/R) | TRANSACTION.CPY |
| `requestId` | INQUIRY-ID | PIC X(36) | INQUIRY.CPY |
| `accountNumber` (BalanceInquiryRequest) | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `requestTimestampMs` | INQUIRY-TIMESTAMP | PIC 9(18) | INQUIRY.CPY |
| `accountNumber` (BalanceInquiryResponse) | ACCOUNT-NUMBER | PIC 9(10) | ACCOUNT.CPY |
| `balance` | ACCOUNT-BALANCE | PIC S9(11)V99 | ACCOUNT.CPY |
| `accountStatus` | ACCOUNT-STATUS | PIC X(10) | ACCOUNT.CPY |
| `responseTimestampMs` | RESPONSE-TIMESTAMP | PIC 9(18) | ACCOUNT.CPY |
| `loanId` (LoanApplicationEvent) | LOAN-ID | PIC 9(12) | LOAN.CPY |
| `accountNumber` (LoanApplicationEvent) | LOAN-ACCOUNT-NUMBER | PIC 9(10) | LOAN.CPY |
| `loanType` | LOAN-TYPE | 88-level (PERS/MORT/AUTO) | LOAN.CPY |
| `principalAmount` | PRINCIPAL-AMOUNT | PIC S9(11)V99 | LOAN.CPY |
| `interestRate` | INTEREST-RATE | PIC 9(3)V99 | LOAN.CPY |
| `termMonths` | LOAN-TERM-MONTHS | PIC 9(4) | LOAN.CPY |
| `loanId` (LoanCalculationResult) | LOAN-ID | PIC 9(12) | LOAN.CPY |
| `monthlyPayment` | MONTHLY-PAYMENT | PIC S9(11)V99 | LOAN.CPY |
| `totalInterest` | TOTAL-INTEREST | PIC S9(11)V99 | LOAN.CPY |
| `effectiveApr` | EFFECTIVE-APR | PIC 9(3)V99 | LOAN.CPY |
