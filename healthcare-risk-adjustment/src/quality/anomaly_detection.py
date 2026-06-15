"""
anomaly_detection.py
AI-powered anomaly detection using OpenAI GPT-4 with RAG.
Analyses Gold-layer RAF scores to flag unusual patterns and generate
plain-English explanations for downstream clinical review.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import openai
import yaml
import json
from loguru import logger
from src.utils.spark_session import get_spark_session


# ── Domain Knowledge Base (used as RAG context) ───────────────────────────────

DOMAIN_CONTEXT = """
You are a healthcare risk adjustment expert analysing CMS Medicare claims data.

Key definitions:
- RAF Score (Risk Adjustment Factor): Measures patient disease burden. 
  Community average is 1.0. Scores > 2.5 indicate very high-risk patients.
- HCC (Hierarchical Condition Category): CMS disease classification system.
  Each HCC maps to a RAF weight contributing to total risk score.
- SynPUF: CMS Synthetic Public Use Files — synthetic Medicare data for research.
- Upcoding: Fraudulent practice of billing for more severe diagnoses than present.
- HCC count: Number of distinct chronic conditions a beneficiary has.

Common anomaly patterns in risk adjustment:
1. High RAF with very few HCC codes (possible data entry issue or upcoding)
2. High RAF scores with no claim history (demographic RAF only — verify)
3. Beneficiaries with 10+ HCCs and low RAF (possible mapping gaps)
4. Sudden RAF increases without corresponding new diagnoses
5. High-cost claims with no supporting HCC codes
"""


def detect_anomalies_with_ai(
    spark: SparkSession,
    gold_path: str,
    config: dict,
    top_n: int = 50,
) -> list:
    """
    Fetches the top N high-risk beneficiaries from the Gold layer
    and uses GPT-4 to analyse patterns and flag anomalies with explanations.

    Args:
        spark: Active SparkSession.
        gold_path: Path to Gold RAF scores Delta table.
        config: Pipeline config dict.
        top_n: Number of high-risk records to send to AI for analysis.

    Returns:
        List of anomaly dicts with beneficiary ID, reason, and recommendation.
    """
    client = openai.OpenAI()  # Uses OPENAI_API_KEY env var

    # Fetch high-risk beneficiaries
    high_risk_df = (
        spark.read.format("delta").load(gold_path)
        .filter(F.col("is_high_risk") == 1)
        .orderBy(F.col("total_raf_score").desc())
        .limit(top_n)
        .select(
            "DESYNPUF_ID", "gender", "age_band", "total_raf_score",
            "disease_raf", "demographic_raf", "distinct_hcc_count",
            "hcc_categories", "chronic_condition_count", "risk_tier"
        )
    )

    records = [row.asDict() for row in high_risk_df.collect()]
    # Convert list columns to string for JSON serialisation
    for r in records:
        if r.get("hcc_categories"):
            r["hcc_categories"] = ", ".join(r["hcc_categories"])

    logger.info(f"Sending {len(records)} high-risk records to GPT-4 for anomaly analysis...")

    # Batch into chunks of 10 to respect token limits
    anomalies = []
    for i in range(0, len(records), 10):
        batch = records[i:i+10]
        batch_json = json.dumps(batch, indent=2, default=str)

        prompt = f"""
{DOMAIN_CONTEXT}

Analyse the following high-risk Medicare beneficiary records.
For each record, determine if any anomaly pattern is present.
Return a JSON array. Each element must have:
- "DESYNPUF_ID": the beneficiary ID
- "anomaly_detected": true or false
- "anomaly_type": one of ["Upcoding Risk", "Data Quality Issue", "Missing Diagnoses", 
                           "Demographic Only High Risk", "High Complexity Patient", "None"]
- "explanation": plain-English explanation (2-3 sentences) for clinical review team
- "recommendation": suggested action (e.g. "Clinical review recommended", "Verify ICD codes", "Acceptable")

Records:
{batch_json}

Return ONLY valid JSON. No markdown, no preamble.
"""

        try:
            response = client.chat.completions.create(
                model=config["openai"]["model"],
                messages=[{"role": "user", "content": prompt}],
                max_tokens=config["openai"]["max_tokens"],
                temperature=config["openai"]["temperature"],
            )
            batch_results = json.loads(response.choices[0].message.content)
            anomalies.extend(batch_results)
            logger.info(f"Processed batch {i//10 + 1} → {len(batch_results)} records analysed")

        except Exception as e:
            logger.error(f"OpenAI API error on batch {i//10 + 1}: {e}")

    flagged = [a for a in anomalies if a.get("anomaly_detected")]
    logger.info(f"✅ AI Anomaly Detection complete | Flagged: {len(flagged)}/{len(anomalies)} records")

    return anomalies


def save_anomaly_report(anomalies: list, output_path: str = "data/anomaly_report.json") -> None:
    """Save anomaly report to JSON for Power BI integration."""
    from pathlib import Path
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(anomalies, f, indent=2, default=str)
    logger.info(f"Anomaly report saved → {output_path}")


if __name__ == "__main__":
    with open("configs/pipeline_config.yaml") as f:
        config = yaml.safe_load(f)

    spark = get_spark_session("AI-Anomaly-Detection")
    base = config["databricks"]["delta_base_path"]

    logger.info("=== AI Anomaly Detection: OpenAI GPT-4 + RAG ===")

    anomalies = detect_anomalies_with_ai(
        spark,
        gold_path=f"{base}gold/beneficiary_raf_scores",
        config=config,
        top_n=50,
    )

    save_anomaly_report(anomalies)

    logger.info(f"=== Anomaly Detection Complete ✅ | {len([a for a in anomalies if a.get('anomaly_detected')])} anomalies flagged ===")
    spark.stop()
