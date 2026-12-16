#!/usr/bin/env bash
# Failover before/after: baseline 61b5c37 against the candidate, alternating, 5 runs each.
S=${S:?a work folder}
NEW=${NEW:?the candidate tree}
OUT=$S/ab; rm -rf $OUT; mkdir -p $OUT
cp -r $NEW/target/release/rm-node $NEW/target/release/rm-load $NEW/target/release/rm-ctl $OUT/ 2>/dev/null
mkdir -p $OUT/new $OUT/old; mv $OUT/rm-* $OUT/new/
cp ${OLD:?the baseline tree}/target/release/{rm-node,rm-load,rm-ctl} $OUT/old/
cd $NEW
export RM_BASE_PORT=23001
N=127.0.0.1:23001,127.0.0.1:23002,127.0.0.1:23003
for r in 1 2 3 4 5; do for b in old new; do
  export RM_BIN=$OUT/$b RM_DATA=$OUT/data
  scripts/cluster.sh clean >/dev/null 2>&1; scripts/cluster.sh start --resources directory >/dev/null 2>&1
  sleep 5
  $OUT/new/../$b/rm-load --nodes $N run --resource-clients 2000 --users 16 --think-ms 50 --duration 20 --warmup 3 --seed $((r+1)) --silence-at 6 --silence-node worker --silence-ms 5000 --label $b --run $r --out $OUT/$b-r$r > $OUT/$b-r$r.txt 2>&1
  scripts/cluster.sh clean >/dev/null 2>&1
done; done
echo done > $OUT/finished
