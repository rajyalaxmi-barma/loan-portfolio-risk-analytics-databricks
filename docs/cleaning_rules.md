# Cleaning and Validation Rules

This document lists every rule the Silver layer applies to the four source files. Each source gets three tables:

| Table | Contents |
|---|---|
| `silver_<source>_validated` | All records with `record_status` (VALID or REJECTED) and `validation_reason` |
| `silver_<source>` | VALID records only |
| `silver_<source>_rejected` | REJECTED records, with `validation_reason` and `rejected_timestamp` |

A record that fails several rules lists all the reason codes in `validation_reason`, separated by semicolons. When a key appears more than once, **every** occurrence is rejected.

---

## 1. Standardization (applied before validation)

| Field | Standardization |
|---|---|
| Text fields | Trim leading and trailing spaces |
| Customer name, city, branch name | Title case |
| Gender, employment type | Uppercase |
| Loan type, loan status | Uppercase |
| Payment mode, repayment status | Uppercase |
| Contact channel, agent ID, contact outcome | Uppercase |
| Dates | Converted with a safe function (`yyyy-MM-dd`); a value that cannot be converted becomes null |
| Amounts, rates, scores, counts | Converted with a safe cast (double or integer); a value that cannot be converted becomes null |

Because bad values become null, the validation rules below reject them instead of the pipeline failing.

---

## 2. Customers (`customers.csv`)

| Validation rule | Reason code |
|---|---|
| `customer_id` must not be empty | MISSING_CUSTOMER_ID |
| `customer_name` must not be empty | MISSING_CUSTOMER_NAME |
| `gender` must be MALE, FEMALE or OTHER | INVALID_GENDER |
| `date_of_birth` must be valid and not in the future | INVALID_DATE_OF_BIRTH |
| `employment_type` must be SALARIED, SELF_EMPLOYED, BUSINESS or RETIRED | INVALID_EMPLOYMENT_TYPE |
| `monthly_income` must be a number and not negative | INVALID_MONTHLY_INCOME |
| `credit_score` must be between 300 and 900 | INVALID_CREDIT_SCORE |
| `registration_date` must be valid | INVALID_REGISTRATION_DATE |
| `customer_id` must be unique | DUPLICATE_CUSTOMER_ID |

## 3. Loans (`loans.csv`)

| Validation rule | Reason code |
|---|---|
| `loan_id` must not be empty | MISSING_LOAN_ID |
| `customer_id` must not be empty | MISSING_CUSTOMER_ID |
| `branch_id` must not be empty | MISSING_BRANCH_ID |
| `loan_type` must be HOME, PERSONAL, AUTO, EDUCATION or BUSINESS | INVALID_LOAN_TYPE |
| `loan_amount` must be greater than zero | INVALID_LOAN_AMOUNT |
| `interest_rate` must be between 1 and 40 | INVALID_INTEREST_RATE |
| `tenure_months` must be greater than zero | INVALID_TENURE |
| `emi_amount` must be greater than zero | INVALID_EMI_AMOUNT |
| `disbursement_date` must be valid | INVALID_DISBURSEMENT_DATE |
| `loan_status` must be ACTIVE, CLOSED or DEFAULTED | INVALID_LOAN_STATUS |
| `loan_id` must be unique | DUPLICATE_LOAN_ID |

## 4. Repayments (`repayments.csv`)

| Validation rule | Reason code |
|---|---|
| `repayment_id` must not be empty | MISSING_REPAYMENT_ID |
| `loan_id` must not be empty | MISSING_LOAN_ID |
| `emi_number` must be greater than zero | INVALID_EMI_NUMBER |
| `due_date` must be valid | INVALID_DUE_DATE |
| `emi_amount` must be greater than zero | INVALID_EMI_AMOUNT |
| `amount_paid` must be a number and not negative | INVALID_PAID_AMOUNT |
| `amount_paid` must not exceed `emi_amount` | AMOUNT_EXCEEDS_EMI |
| `repayment_status` must be PAID, LATE, PARTIAL or OVERDUE | INVALID_REPAYMENT_STATUS |
| The status must match the dates and amounts (table below) | REPAYMENT_STATUS_MISMATCH |
| `repayment_id` must be unique | DUPLICATE_REPAYMENT_ID |

**Status must match dates and amounts**

| Status | Required dates and amounts |
|---|---|
| PAID | `payment_date` exists and is on or before `due_date`; `amount_paid` equals `emi_amount` |
| LATE | `payment_date` exists and is after `due_date`; `amount_paid` equals `emi_amount` |
| PARTIAL | `payment_date` exists; `amount_paid` is above zero and below `emi_amount` |
| OVERDUE | `payment_date` is empty; `amount_paid` is zero |

An empty `payment_date` is valid only for OVERDUE EMIs.

## 5. Collections (`collections.csv`)

| Validation rule | Reason code |
|---|---|
| `collection_id` must not be empty | MISSING_COLLECTION_ID |
| `loan_id` must not be empty | MISSING_LOAN_ID |
| `contact_date` must be valid and not in the future | INVALID_CONTACT_DATE |
| `contact_channel` must be CALL, SMS, EMAIL or VISIT | INVALID_CONTACT_CHANNEL |
| `agent_id` must not be empty | MISSING_AGENT_ID |
| `contact_outcome` must be PAID, PROMISE_TO_PAY, NO_RESPONSE, DISPUTE or WRONG_NUMBER | INVALID_CONTACT_OUTCOME |
| `collection_id` must be unique | DUPLICATE_COLLECTION_ID |

---

## 6. Results

| Source | Bronze | Valid | Rejected |
|---|---|---|---|
| customers | 610 | 568 | 42 |
| loans | 685 | 640 | 45 |
| repayments | 4,241 | 4,162 | 79 |
| collections | 507 | 479 | 28 |

Bronze = Valid + Rejected for every source.

**Expected rejection reasons with the supplied dataset** (from the project documentation)

| Source | Reason code | Records |
|---|---|---|
| customers | DUPLICATE_CUSTOMER_ID | 23 |
| customers | INVALID_CREDIT_SCORE | 5 |
| customers | INVALID_DATE_OF_BIRTH | 4 |
| customers | MISSING_CUSTOMER_NAME | 4 |
| customers | INVALID_MONTHLY_INCOME | 3 |
| customers | INVALID_REGISTRATION_DATE | 3 |
| customers | INVALID_EMPLOYMENT_TYPE | 3 |
| customers | MISSING_CUSTOMER_ID | 3 |
| loans | DUPLICATE_LOAN_ID | 19 |
| loans | MISSING_CUSTOMER_ID | 4 |
| loans | INVALID_LOAN_AMOUNT | 4 |
| loans | INVALID_INTEREST_RATE | 4 |
| loans | INVALID_LOAN_STATUS | 3 |
| loans | INVALID_TENURE | 3 |
| loans | INVALID_LOAN_TYPE | 3 |
| loans | INVALID_DISBURSEMENT_DATE | 3 |
| loans | MISSING_LOAN_ID | 3 |
| loans | MISSING_BRANCH_ID | 3 |
| repayments | REPAYMENT_STATUS_MISMATCH | 45 |
| repayments | DUPLICATE_REPAYMENT_ID | 24 |
| repayments | AMOUNT_EXCEEDS_EMI | 15 |
| repayments | INVALID_REPAYMENT_STATUS | 6 |
| repayments | MISSING_LOAN_ID | 5 |
| repayments | INVALID_EMI_NUMBER | 5 |
| repayments | INVALID_EMI_AMOUNT | 5 |
| repayments | INVALID_DUE_DATE | 4 |
| collections | DUPLICATE_COLLECTION_ID | 12 |
| collections | INVALID_CONTACT_DATE | 5 |
| collections | INVALID_CONTACT_OUTCOME | 4 |
| collections | INVALID_CONTACT_CHANNEL | 3 |
| collections | MISSING_AGENT_ID | 3 |
| collections | MISSING_LOAN_ID | 3 |

A record can fail more than one rule, so the reason counts can add up to more than the number of rejected records. For example, a repayment that pays more than the EMI is also a status mismatch.

## 7. Query to review rejection reasons

```sql
SELECT validation_reason, COUNT(*) AS rejected_records
FROM banking.default.silver_repayments_rejected
GROUP BY validation_reason
ORDER BY rejected_records DESC;
```
