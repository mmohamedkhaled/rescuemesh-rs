pid=$(cat /root/rm/data-sim/node${1:-3}/pid)
echo pid $pid
top -H -b -n1 -p $pid | head -25
for t in /proc/$pid/task/*; do echo "$(cat $t/comm) $(cat $t/wchan 2>/dev/null) $(awk '{print $3}' $t/stat)"; done | sort | uniq -c | sort -rn | head -20
which gdb eu-stack pstack 2>/dev/null
