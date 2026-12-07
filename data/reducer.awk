BEGIN { FS = "\t" }
{ total[$1] += $2 }
END { for (k in total) printf "%s\t%.2f\n", k, total[k] }
