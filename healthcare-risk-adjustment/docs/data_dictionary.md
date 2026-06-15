# CMS SynPUF Data Dictionary

## Beneficiary Summary File

| Field | Description | Values |
|---|---|---|
| DESYNPUF_ID | Synthetic beneficiary ID (primary key) | Alphanumeric |
| BENE_BIRTH_DT | Date of birth (yyyyMMdd) | Date string |
| BENE_DEATH_DT | Date of death if deceased (yyyyMMdd) | Date string / null |
| BENE_SEX_IDENT_CD | Gender code | 1=Male, 2=Female |
| BENE_RACE_CD | Race code | 1=White, 2=Black, 3=Others, 5=Hispanic |
| BENE_ESRD_IND | End-stage renal disease indicator | Y / 0 |
| SP_STATE_CODE | State FIPS code | 01–56 |
| SP_ALZHDMTA | Alzheimer's disease indicator | 1=Yes, 2=No |
| SP_CHF | Congestive Heart Failure indicator | 1=Yes, 2=No |
| SP_CHRNKIDN | Chronic Kidney Disease indicator | 1=Yes, 2=No |
| SP_CNCR | Cancer indicator | 1=Yes, 2=No |
| SP_COPD | COPD indicator | 1=Yes, 2=No |
| SP_DEPRESSN | Depression indicator | 1=Yes, 2=No |
| SP_DIABETES | Diabetes indicator | 1=Yes, 2=No |
| SP_ISCHMCHT | Ischemic Heart Disease indicator | 1=Yes, 2=No |
| SP_OSTEOPRS | Osteoporosis indicator | 1=Yes, 2=No |
| SP_RA_OA | Rheumatoid Arthritis / Osteoarthritis | 1=Yes, 2=No |
| SP_STRKETIA | Stroke / Transient Ischemic Attack | 1=Yes, 2=No |
| MEDREIMB_IP | Medicare reimbursement (inpatient) | USD |
| MEDREIMB_OP | Medicare reimbursement (outpatient) | USD |
| MEDREIMB_CAR | Medicare reimbursement (carrier/Part B) | USD |

---

## Inpatient Claims File

| Field | Description | Values |
|---|---|---|
| DESYNPUF_ID | Beneficiary ID (foreign key) | Alphanumeric |
| CLM_ID | Claim ID (primary key) | Alphanumeric |
| CLM_FROM_DT | Claim start date (yyyyMMdd) | Date string |
| CLM_THRU_DT | Claim end date (yyyyMMdd) | Date string |
| PRVDR_NUM | Provider number | Alphanumeric |
| CLM_PMT_AMT | Claim payment amount | USD |
| ICD9_DGNS_CD_1–10 | ICD-9 diagnosis codes (up to 10) | ICD-9 code |
| ICD9_PRCDR_CD_1–6 | ICD-9 procedure codes (up to 6) | ICD-9 code |
| CLM_DRG_CD | Diagnosis-Related Group code | DRG code |
| NCH_BENE_DSCHRG_DT | Discharge date | Date string |

---

## Derived Fields (Silver / Gold Layer)

| Field | Layer | Description |
|---|---|---|
| hcc_category | Silver | HCC category code (e.g. HCC85 = CHF) |
| hcc_description | Silver | Human-readable HCC description |
| raf_weight | Silver | RAF weight for this HCC from CMS-22 model |
| is_hcc_mapped | Silver | 1 if ICD code maps to a known HCC, else 0 |
| age_band | Silver | CMS age band (65-69, 70-74, etc.) |
| chronic_condition_count | Silver | Count of SP_ condition flags = 1 |
| disease_raf | Gold | Sum of all HCC RAF weights for beneficiary |
| demographic_raf | Gold | Age/gender base RAF factor |
| total_raf_score | Gold | disease_raf + demographic_raf |
| risk_tier | Gold | Low / Medium / High / Very High |
| is_high_risk | Gold | 1 if total_raf_score ≥ 2.5 |
