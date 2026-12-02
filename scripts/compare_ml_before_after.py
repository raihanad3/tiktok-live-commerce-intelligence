"""
TikPulse - Perbandingan Akurasi ML Sebelum vs Sesudah TikTok Batch Harvester
Membandingkan model yang dilatih hanya dengan 32 kalimat baseline vs model
yang dilatih dengan korpus nyata hasil TikTok Live Batch Harvester pada test set nyata yang sama.
"""

import os
import sys
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.naive_bayes import MultinomialNB
from sklearn.ensemble import RandomForestClassifier
from sklearn.pipeline import Pipeline
from sklearn.metrics import accuracy_score, f1_score

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))
from ml.train_intent_model import get_training_dataset


def _make_models():
    return {
        "LogisticRegression": Pipeline([
            ("tfidf", TfidfVectorizer(ngram_range=(1, 2))),
            ("clf", LogisticRegression(random_state=42, max_iter=300, class_weight="balanced")),
        ]),
        "MultinomialNB": Pipeline([
            ("tfidf", TfidfVectorizer(ngram_range=(1, 2))),
            ("clf", MultinomialNB(alpha=0.5)),
        ]),
        "RandomForest": Pipeline([
            ("tfidf", TfidfVectorizer(ngram_range=(1, 2))),
            ("clf", RandomForestClassifier(n_estimators=40, n_jobs=-1, random_state=42, class_weight="balanced")),
        ]),
    }


def main():
    df = get_training_dataset()
    df_base = df[df["source"] == "curated_baseline"].copy()
    df_harv = df[df["source"] == "tiktok_harvest_batch"].copy()

    print("\n============================================================")
    print("PERBANDINGAN AKURASI ML: SEBELUM vs SESUDAH HARVESTER")
    print("============================================================")
    print(f"Dataset Baseline (Sebelum) : {len(df_base)} kalimat")
    print(f"Dataset Harvester (Tambahan): {len(df_harv)} komentar nyata TikTok")
    print(f"Total Dataset Unik         : {len(df)} baris")

    if len(df_harv) < 12:
        print("[INFO] Data harvester masih sedikit (< 12). Jalankan tiktok_batch_harvester.py terlebih dahulu.")
        return

    # Pastikan stratify tidak gagal jika ada kelas langka (mis. hanya 1 sampel) di korpus harvest
    label_counts = df_harv["label"].value_counts()
    rare_labels = label_counts[label_counts < 2].index
    df_harv_strat = df_harv[~df_harv["label"].isin(rare_labels)]
    df_harv_rare = df_harv[df_harv["label"].isin(rare_labels)]

    X_h_train, X_real_test, y_h_train, y_real_test = train_test_split(
        df_harv_strat["text"],
        df_harv_strat["label"],
        test_size=0.25,
        random_state=42,
        stratify=df_harv_strat["label"] if df_harv_strat["label"].nunique() > 1 else None,
    )
    if not df_harv_rare.empty:
        X_h_train = pd.concat([X_h_train, df_harv_rare["text"]], ignore_index=True)
        y_h_train = pd.concat([y_h_train, df_harv_rare["label"]], ignore_index=True)

    print(f"\n[UJI APPLE-TO-APPLE pada {len(X_real_test)} Komentar TikTok Nyata]")
    print("1) SEBELUM HARVESTER (Train hanya 32 kalimat baseline):")
    before_scores = {}
    for name, pipe in _make_models().items():
        pipe.fit(df_base["text"], df_base["label"])
        pred = pipe.predict(X_real_test)
        acc = accuracy_score(y_real_test, pred)
        f1 = f1_score(y_real_test, pred, average="weighted", zero_division=0)
        before_scores[name] = acc
        print(f"   - {name:20s}: Accuracy = {acc*100:5.2f}% | F1 = {f1:.4f}")

    X_comb = pd.concat([df_base["text"], X_h_train], ignore_index=True)
    y_comb = pd.concat([df_base["label"], y_h_train], ignore_index=True)

    print(f"\n2) SESUDAH HARVESTER (Train {len(X_comb)} data: baseline + {len(X_h_train)} harvest):")
    for name, pipe in _make_models().items():
        pipe.fit(X_comb, y_comb)
        pred = pipe.predict(X_real_test)
        acc = accuracy_score(y_real_test, pred)
        f1 = f1_score(y_real_test, pred, average="weighted", zero_division=0)
        delta = (acc - before_scores[name]) * 100
        print(f"   - {name:20s}: Accuracy = {acc*100:5.2f}% | F1 = {f1:.4f} (+{delta:.2f}%)")
    print("============================================================\n")


if __name__ == "__main__":
    main()
