. /root/env6.sh
target/release/rm-ctl --nodes $NODES status
for i in 1 2 3; do echo "--- stderr node$i"; tail -5 data-sim/node$i/stderr.log; done
echo; target/release/rm-ctl --nodes $NODES json | python3 -c "
import sys,json
d=json.load(sys.stdin); d=d if isinstance(d,list) else d.get('nodes',d)
for n in d:
    if n: print({k:n.get(k) for k in ('id','chosen_upto','applied','max_slot_seen','base_index','ready','silent','amnesic','eligible','slots_lost','gap_fills')})
"
python3 tools/events.py data-sim 3 3 | grep -vE "reassigned" | cut -c1-170 | tail -50
