"""crunch - 4 jobs sur les pages vues de Wikipedia FR (API RDD).

Soumission au cluster (local[*] interdit) :
    spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
"""

import sys

from pyspark import SparkContext


def garder(ligne):
    """'projet page vues octets' -> (page, vues), ou None si on jette la ligne."""
    champs = ligne.split(" ")
    if len(champs) != 4:
        return None
    projet, page, vues, _ = champs
    if projet not in ("fr", "fr.m"):   # Wikipedia FR : desktop (fr) + mobile (fr.m)
        return None
    if page == "-" or ":" in page:
        return None
    return (page, int(vues))


jour = sys.argv[1]
# Master du cluster (local[*] interdit).
sc = SparkContext(master="spark://spark-master:7077", appName="pages_fr " + jour)
sc.setLogLevel("WARN")

# (page, vues) filtrees. Reutilisees par les 4 questions -> on les garde en memoire.
pages = sc.textFile("/work/data/pageviews/" + jour) \
          .map(garder) \
          .filter(lambda x: x is not None) \
          .cache()

# Q1 : combien de pages distinctes.
q1 = pages.keys().distinct().count()

# Q2 : total des vues.
q2 = pages.values().sum()

# Q3 : les 10 articles les plus vus (desktop + mobile + toutes les heures).
q3 = pages.reduceByKey(lambda a, b: a + b) \
          .takeOrdered(10, key=lambda x: -x[1])

# Q4 : vues par nombre de mots du titre (mots separes par "_").
q4 = pages.map(lambda x: (x[0].count("_") + 1, x[1])) \
          .reduceByKey(lambda a, b: a + b) \
          .sortByKey() \
          .collect()

print("Q1 - pages distinctes :", q1)
print("Q2 - total des vues   :", q2)
print("Q3 - top 10 des articles les plus vus :")
for page, vues in q3:
    print("    ", vues, page)
print("Q4 - vues par nombre de mots du titre :")
for mots, vues in q4:
    print("    ", mots, "mot(s) :", vues)

sc.stop()
