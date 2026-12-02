#!/bin/sh
# Muestrea la memoria residente (VmRSS) y el pico (VmHWM) de cada proceso logpulse.
# Uso: sh scripts/medir_rss.sh [segundos]     (con logpulse ya en ejecucion en otra terminal)
SEG=${1:-30}
mkdir -p pruebas
echo "t_s,pid,vmrss_kb,vmhwm_kb" > pruebas/rss.csv
INICIO=$(date +%s.%N)
FIN=$(( $(date +%s) + SEG ))
while [ "$(date +%s)" -lt "$FIN" ]; do
  for p in $(pgrep -x logpulse); do
    r=$(awk '/VmRSS/{print $2}' /proc/$p/status 2>/dev/null)
    h=$(awk '/VmHWM/{print $2}' /proc/$p/status 2>/dev/null)
    [ -n "$r" ] && echo "$(echo "$(date +%s.%N) $INICIO" | awk '{printf "%.1f", $1-$2}'),$p,$r,$h" >> pruebas/rss.csv
  done
  sleep 0.2
done
echo "Resumen por proceso (MB):"
awk -F, 'NR>1{ if($3>mx[$2])mx[$2]=$3; if($4>pk[$2])pk[$2]=$4; s[$2]+=$3; n[$2]++ }
  END{ for(p in mx) printf "pid %s: promedio %.1f  maximo %.1f  pico(VmHWM) %.1f\n", p, s[p]/n[p]/1024, mx[p]/1024, pk[p]/1024 }' pruebas/rss.csv
