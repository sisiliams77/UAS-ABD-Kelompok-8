"""Membuat semua grafik dari hasil Spark (CSV di folder data/). Jalankan: python visualisasi.py"""
import glob
import os
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

os.makedirs("hasil", exist_ok=True)

def baca(folder):
    return pd.read_csv(glob.glob(f"data/{folder}/part-*.csv")[0])

# 1. Penjualan per departemen
d = baca("penjualan_departemen_csv").sort_values("total_penjualan")
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(d["department"], d["total_penjualan"] / 1e6, color="#2a6f97")
ax.set_xlabel("Total penjualan (juta USD)")
ax.set_title("10 departemen dengan penjualan tertinggi")
for i, v in enumerate(d["total_penjualan"] / 1e6):
    ax.text(v, i, f" {v:.2f}", va="center", fontsize=8)
plt.tight_layout()
plt.savefig("hasil/1_penjualan_departemen.png", dpi=150)
plt.close()

# 2. Pola jam belanja
j = baca("pola_jam_csv").sort_values("jam")
fig, ax = plt.subplots(figsize=(9, 5))
ax.bar(j["jam"], j["jml_keranjang"], color="#61a5c2")
ax.set_xlabel("Jam (0-23)")
ax.set_ylabel("Jumlah keranjang belanja")
ax.set_xticks(range(0, 24))
ax.set_title("Pola jam belanja")
plt.tight_layout()
plt.savefig("hasil/2_pola_jam.png", dpi=150)
plt.close()

# 3. Kupon vs nilai keranjang
k = baca("kupon_vs_keranjang_csv")
k["label"] = k["pakai_kupon"].map({True: "Pakai kupon", False: "Tanpa kupon"})
k = k.sort_values("pakai_kupon")
fig, ax = plt.subplots(figsize=(6, 5))
ax.bar(k["label"], k["rata_rata_keranjang"], color=["#8d99ae", "#2a6f97"])
for i, (v, n) in enumerate(zip(k["rata_rata_keranjang"], k["jml_keranjang"])):
    ax.text(i, v, f"{v:.2f}\n(n={n:,})", ha="center", va="bottom", fontsize=9)
ax.set_ylabel("Rata-rata nilai keranjang (USD)")
ax.set_title("Nilai keranjang: pakai kupon vs tanpa kupon")
ax.set_ylim(0, k["rata_rata_keranjang"].max() * 1.2)
plt.tight_layout()
plt.savefig("hasil/3_kupon_vs_keranjang.png", dpi=150)
plt.close()

# 4 dan 5. Segmen RFM (nama segmen otomatis dari urutan rata-rata belanja)
s = baca("segmen_rfm_csv").sort_values("rata_monetary", ascending=False).reset_index(drop=True)
daftar_nama = ["VIP", "Loyal", "Reguler", "Tidak aktif"]
if len(s) == len(daftar_nama):
    s["segmen"] = daftar_nama
else:
    s["segmen"] = "Klaster " + s["klaster"].astype(str)
print(s[["klaster", "segmen", "jml_rumah_tangga", "rata_recency", "rata_frequency", "rata_monetary"]])

fig, axes = plt.subplots(1, 3, figsize=(13, 4))
for ax, kol, jdl in zip(axes,
        ["rata_recency", "rata_frequency", "rata_monetary"],
        ["Rata-rata recency (hari)", "Rata-rata frequency (keranjang)", "Rata-rata monetary (USD)"]):
    ax.bar(s["segmen"], s[kol], color="#2a6f97")
    ax.set_title(jdl, fontsize=10)
    ax.tick_params(axis="x", labelrotation=20)
plt.suptitle("Profil segmen rumah tangga (KMeans RFM)")
plt.tight_layout()
plt.savefig("hasil/4_profil_segmen_rfm.png", dpi=150)
plt.close()

s["pct_rt"] = s["jml_rumah_tangga"] / s["jml_rumah_tangga"].sum() * 100
s["pct_jual"] = s["total_monetary"] / s["total_monetary"].sum() * 100
x = list(range(len(s)))
fig, ax = plt.subplots(figsize=(8, 5))
ax.bar([i - 0.2 for i in x], s["pct_rt"], width=0.4, label="% rumah tangga", color="#8d99ae")
ax.bar([i + 0.2 for i in x], s["pct_jual"], width=0.4, label="% penjualan", color="#2a6f97")
for i in x:
    ax.text(i - 0.2, s["pct_rt"][i], f"{s['pct_rt'][i]:.1f}", ha="center", va="bottom", fontsize=8)
    ax.text(i + 0.2, s["pct_jual"][i], f"{s['pct_jual'][i]:.1f}", ha="center", va="bottom", fontsize=8)
ax.set_xticks(x)
ax.set_xticklabels(s["segmen"])
ax.set_ylabel("Persen (%)")
ax.set_title("Proporsi rumah tangga vs kontribusi penjualan per segmen")
ax.legend()
plt.tight_layout()
plt.savefig("hasil/5_proporsi_segmen.png", dpi=150)
plt.close()

print("Selesai. Grafik ada di folder hasil/")
