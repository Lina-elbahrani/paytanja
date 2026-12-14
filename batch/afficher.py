"""Affiche le contenu des tables Gold (pour verifier le batch et le mettre dans le rapport)."""
from commun import get_spark, t

if __name__ == "__main__":
    s = get_spark("afficher")
    s.table(t("gold.kpi_ville")).orderBy("jour", "ville").show(50, truncate=False)
    s.table(t("gold.alertes_regle")).orderBy("jour", "ville", "regle").show(50, truncate=False)
    print("cartes dans gold.moyenne_carte:", s.table(t("gold.moyenne_carte")).count())
