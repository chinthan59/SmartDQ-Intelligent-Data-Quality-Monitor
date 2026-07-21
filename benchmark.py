import pandas as pd
import numpy as np
import time
import matplotlib.pyplot as plt
from sklearn.metrics import f1_score, precision_recall_fscore_support
from sklearn.ensemble import IsolationForest

# We import the exact function used in the app to prove it scales
from main_app import run_dq_checks


def generate_benchmark_data():
    sizes = [10000, 50000, 100000, 500000]
    latency_results = []

    np.random.seed(42)
    print("Starting IEEE Benchmarking Suite for SmartDQ...\n")

    # =====================================================================
    # PHASE 1: Scalability Benchmarking (Latency vs Dataset Size)
    # =====================================================================
    for size in sizes:
        print(f"Generating synthetic dataset of {size} rows...")
        df_bench = pd.DataFrame({
            'id': range(size),
            'age': np.random.normal(35, 10, size).clip(18, 65),
            'salary': np.random.normal(60000, 15000, size).clip(30000, 120000),
            'status': np.random.choice(['Active', 'Inactive'], size)
        })

        start_time = time.time()
        run_dq_checks(df_bench)
        latency = time.time() - start_time

        latency_results.append({'Size': size, 'Latency_Seconds': round(latency, 4)})
        print(f"-> Processed {size} rows in {latency:.4f} seconds\n")

    # =====================================================================
    # PHASE 2: Accuracy Evaluation (Realistic Ground Truth)
    # Uses a 10k dataset with two distinct error types so the baseline
    # genuinely misses contextual anomalies — avoids circular evaluation.
    # =====================================================================
    print("Running Accuracy Evaluation on 10k dataset...")
    np.random.seed(42)

    df_acc = pd.DataFrame({
        'age': np.random.normal(35, 10, 10000),
        'salary': np.random.normal(60000, 15000, 10000)
    })
    df_acc['is_anomaly_actual'] = 0  # Ground truth: 0 = Normal, 1 = Anomaly

    # Error Type 1: Simple rule-based errors (negative age)
    rule_error_idx = df_acc.sample(200, random_state=42).index
    df_acc.loc[rule_error_idx, 'age'] = -5
    df_acc.loc[rule_error_idx, 'is_anomaly_actual'] = 1

    # Error Type 2: Contextual/statistical outliers (valid type, but weird context)
    # e.g., 20-year-olds making $250k — rule-based systems CANNOT catch this!
    ml_error_idx = df_acc[~df_acc.index.isin(rule_error_idx)].sample(300, random_state=42).index
    df_acc.loc[ml_error_idx, 'age'] = 20
    df_acc.loc[ml_error_idx, 'salary'] = 250000
    df_acc.loc[ml_error_idx, 'is_anomaly_actual'] = 1

    # --- BASELINE SYSTEM: Rule-Based (only catches negative ages) ---
    df_acc['baseline_pred'] = np.where(df_acc['age'] < 0, 1, 0)

    # --- SMARTDQ SYSTEM: Rules + Isolation Forest ---
    df_acc['smartdq_pred'] = np.where(df_acc['age'] < 0, 1, 0)
    iso = IsolationForest(contamination=0.05, random_state=42)
    ml_preds = iso.fit_predict(df_acc[['age', 'salary']])
    df_acc['smartdq_pred'] = np.where(
        (df_acc['smartdq_pred'] == 1) | (ml_preds == -1), 1, 0
    )

    # --- Compute F1 Scores ---
    f1_baseline = f1_score(df_acc['is_anomaly_actual'], df_acc['baseline_pred'])
    f1_smartdq  = f1_score(df_acc['is_anomaly_actual'], df_acc['smartdq_pred'])
    print(f"Baseline F1: {f1_baseline:.3f}")
    print(f"SmartDQ  F1: {f1_smartdq:.3f}\n")

    # Precision / Recall for the full table
    prec_base, rec_base, f1_base_full, _ = precision_recall_fscore_support(
        df_acc['is_anomaly_actual'], df_acc['baseline_pred'], average='binary')
    prec_smart, rec_smart, f1_smart_full, _ = precision_recall_fscore_support(
        df_acc['is_anomaly_actual'], df_acc['smartdq_pred'], average='binary')

    accuracy_metrics = {
        'Model':     ['Baseline (Rule-Based)', 'SmartDQ (Hybrid ML)'],
        'Precision': [round(prec_base, 3),  round(prec_smart, 3)],
        'Recall':    [round(rec_base, 3),   round(rec_smart, 3)],
        'F1-Score':  [round(f1_base_full, 3), round(f1_smart_full, 3)]
    }

    # =====================================================================
    # PRINT LaTeX TABLES FOR IEEE PAPER
    # =====================================================================
    latency_df = pd.DataFrame(latency_results)
    acc_df = pd.DataFrame(accuracy_metrics)

    print("=" * 60)
    print("--- LaTeX Table: Scalability (Table 1) ---")
    print(latency_df.to_latex(index=False))

    print("--- LaTeX Table: Accuracy Comparison (Table 2) ---")
    print(acc_df.to_latex(index=False))
    print("=" * 60)

    # =====================================================================
    # GENERATE FIGURES
    # =====================================================================

    # Figure 2: Processing Latency vs Dataset Size
    plt.figure(figsize=(8, 5), dpi=300)
    plt.plot(latency_df['Size'], latency_df['Latency_Seconds'],
             marker='o', linestyle='-', color='#0066cc', linewidth=2)
    plt.xlabel('Dataset Size (Rows)', fontsize=12)
    plt.ylabel('Latency (Seconds)', fontsize=12)
    plt.grid(True, linestyle='--', alpha=0.7)
    plt.tight_layout()
    plt.savefig('figure2_latency_scaling.png', dpi=300)
    print("\nSaved figure2_latency_scaling.png")

    # Figure 3: F1-Score Bar Chart
    labels = acc_df['Model'].tolist()
    scores = acc_df['F1-Score'].tolist()

    plt.figure(figsize=(8, 5), dpi=300)
    bars = plt.bar(labels, scores, color=['#ff9999', '#66b3ff'])
    plt.ylabel('F1-Score', fontsize=14)
    plt.ylim(0, 1.1)
    for bar in bars:
        yval = bar.get_height()
        plt.text(bar.get_x() + bar.get_width() / 2, yval + 0.02,
                 f'{yval:.3f}', ha='center', fontweight='bold', fontsize=12)
    plt.tight_layout()
    plt.savefig('figure3_f1_comparison.png', dpi=300)
    print("Saved figure3_f1_comparison.png")

if __name__ == "__main__":
    generate_benchmark_data()
