# HCC Mapping Guide — CMS-22 Model

## What is Risk Adjustment?

CMS (Centers for Medicare & Medicaid Services) uses risk adjustment to account for the health status of Medicare Advantage plan members. Plans caring for sicker patients receive higher payments to ensure financial viability and prevent adverse selection.

## How HCC Scoring Works

### Step 1: Diagnosis Code Collection
ICD-10 (or ICD-9 in older SynPUF data) diagnosis codes are collected from all Medicare claims (inpatient, outpatient, Part B).

### Step 2: ICD → HCC Mapping
Each ICD code is mapped to an HCC category using the CMS crosswalk file. Not all ICD codes map to an HCC — only those representing significant chronic conditions are included.

### Step 3: RAF Weight Assignment
Each HCC has a published RAF (Risk Adjustment Factor) weight. The CMS-22 Community model weights used in this project are:

| HCC | Condition | RAF Weight |
|---|---|---|
| HCC19 | Diabetes without Complication | 0.118 |
| HCC18 | Diabetes with Acute Complication | 0.302 |
| HCC85 | Congestive Heart Failure | 0.331 |
| HCC136 | Chronic Kidney Disease, Stage 1-2 | 0.069 |
| HCC137 | Chronic Kidney Disease, Stage 3 | 0.118 |
| HCC138 | Chronic Kidney Disease, Stage 4 | 0.289 |
| HCC139 | Chronic Kidney Disease, Stage 5 | 0.418 |
| HCC111 | COPD | 0.335 |
| HCC12 | Cancer | 0.674 |
| HCC100 | Ischemic Stroke | 0.350 |
| HCC51 | Dementia | 0.346 |
| HCC59 | Major Depressive Disorder | 0.309 |

### Step 4: Demographic Adjustment
A base demographic RAF is added based on the beneficiary's age and gender, using the CMS-22 Community (non-Medicaid, aged) factors.

### Step 5: Total RAF Score
`Total RAF = Demographic RAF + Sum of all applicable HCC RAF weights`

A community average score is **1.0**. Scores above this indicate above-average disease burden.

---

## Risk Tiers Used in This Project

| Tier | RAF Range | Interpretation |
|---|---|---|
| Low | < 0.9 | Below average disease burden |
| Medium | 0.9 – 1.49 | Average to moderately complex |
| High | 1.5 – 2.49 | High complexity, likely multiple chronic conditions |
| Very High | ≥ 2.5 | Very high complexity — priority for care management |

---

## Important Notes

- Each HCC is counted **once** per beneficiary per year, even if multiple claims support it.
- HCCs are **hierarchical**: for conditions with multiple severity levels (e.g. CKD), only the highest applicable HCC is used.
- The CMS-22 model has 86 HCC categories. This project implements the most clinically significant subset relevant to the SynPUF dataset.
- Full CMS crosswalk files are available at: https://www.cms.gov/medicare/payment/medicare-advantage-rates-statistics/risk-adjustment

---

## References

- CMS Risk Adjustment Model: https://www.cms.gov/medicare/payment/medicare-advantage-rates-statistics/risk-adjustment
- CMS SynPUF Documentation: https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs
- ICD-10-CM Browser: https://www.icd10data.com
